defmodule Malachi.Retention.BacklogQuota do
  @moduledoc """
  The backlog quota of a storage policy (`backlog_max_bytes`): whether a topic takes another append, given
  how many sealed bytes the slowest consumer group its policy lists has still to read.

  Every node runs one of these beside its broker. Once an interval it reads the policies from this node's
  replica, asks the broker for a compact view of the topics bound to a policy with a quota
  (`Malachi.BrokerServer.backlog_views/2`), and publishes the topics over their quota to an ETS table. The
  append path asks `check/1`, one lookup, and answers `backlog_full` at the append's sequence
  (`Malachi.ProducerStreams`). While no policy sets a quota a pass is the policy read alone.

  ## What counts

  The backlog of a topic is its slowest counted group's. A group counts once it opened or committed on the
  topic, until `retention.max_pin_age_ms` after it was last seen there, so a group that died stops holding
  producers back by itself. A group the control plane holds no time for (one that only a build from before
  those times existed wrote) does not count until it commits again. Bytes are of sealed segments: the
  active one has no size yet. After a split, a range the group has not committed in counts its own
  records, and what came before it from where the group stopped (`:own` in `Malachi.Retention.ConsumerMarks`).

  ## It errs towards taking the write

  The verdict trails the topic by up to an interval and the metadata's own refresh, so producers can go past
  the quota by what they write in that time and by one active segment per range: a quota slows producers
  down before the pin's caps delete unread data, it is not a hard limit on disk. Each node measures for
  itself, so for that long two nodes can answer differently for the ranges of one topic.

  A topic with no verdict is open, and so is one whose verdict rests on metadata read more than a minute ago
  (or three intervals, when those are longer), counted from the read and not from the pass: a worker that
  died, or a node that cannot read the topic's vnode, must not leave it refusing writes over a backlog that may
  be gone.

  ## Cost

  A pass reads every sealed segment of the topics under a quota once inside the broker, and once more per
  counted group in this process. It was measured with 16,000 segments and one group
  (`benchmark/consumer_retention_ab.sh`), not beyond.
  """

  use GenServer

  require Logger

  alias Malachi.BrokerServer
  alias Malachi.Cluster.PeriodicWorker
  alias Malachi.Cluster.PolicyStore
  alias Malachi.DataPlaneRouter
  alias Malachi.I18n
  alias Malachi.Metadata
  alias Malachi.Retention.ConsumerMarks
  alias Malachi.Telemetry

  @table :malachi_backlog_quota
  @default_interval 5_000
  @least_verdict_ms 60_000

  @typedoc "The quotas to apply, by policy name: the groups that count, for how long, and the limit in bytes."
  @type quotas :: %{
          Metadata.policy_name() => %{groups: [Metadata.group()], max_age_ms: pos_integer(), limit: pos_integer()}
        }

  @typedoc "A topic's backlog against its quota, and the group that is furthest behind (`nil` when none counts)."
  @type backlog :: %{bytes: non_neg_integer(), limit: pos_integer(), group: Metadata.group() | nil}

  @doc """
  Starts the worker. Options, each with a default: `:interval` in ms, `:policies` (as
  `Malachi.Cluster.PolicyStore.fetch_all/0`), `:views` (groups by policy name to a list of
  `t:Malachi.Metadata.backlog_view/0` with their `age_ms`, from every broker of this node), `:clock` in epoch ms, `:table` (the
  ETS table to own) and `:name`.
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    {gen_server_opts, opts} = Keyword.split(opts, [:name])
    GenServer.start_link(__MODULE__, opts, gen_server_opts)
  end

  @doc "Runs one pass now and answers the backlog of every topic under a quota."
  @spec run_now(GenServer.server()) :: %{Metadata.topic_name() => backlog()}
  def run_now(server), do: GenServer.call(server, :run_now)

  @doc "Whether `topic` takes another append. Open when nothing says otherwise (see the module doc)."
  @spec check(Metadata.topic_name(), atom()) :: :ok | {:error, :backlog_full}
  def check(topic, table \\ @table) do
    case :ets.lookup(table, topic) do
      [] -> :ok
      [{_topic, until}] -> if now() < until, do: {:error, :backlog_full}, else: :ok
    end
  rescue
    # No table: the worker is not running (a measurement without one, or between a crash and its restart).
    ArgumentError -> :ok
  end

  @doc """
  The quotas `policies` set: a policy whose quota, groups and pin age are all on (the policy store takes a
  quota with no less).

      iex> retention = %{max_pin_age_ms: 60_000, max_pin_bytes: 5}
      iex> full = %{consumer_groups: ["g"], backlog_max_bytes: 9, retention: retention}
      iex> Malachi.Retention.BacklogQuota.quotas(%{"a" => full, "b" => %{full | backlog_max_bytes: nil}, "c" => %{}})
      %{"a" => %{groups: ["g"], max_age_ms: 60_000, limit: 9}}
  """
  @spec quotas(%{Metadata.policy_name() => Malachi.Cluster.Policy.t()}) :: quotas()
  def quotas(policies) do
    for {name, %{backlog_max_bytes: limit, consumer_groups: [_ | _] = groups, retention: %{max_pin_age_ms: age}}} <-
          policies,
        is_integer(limit) and is_integer(age),
        into: %{},
        do: {name, %{groups: groups, max_age_ms: age, limit: limit}}
  end

  @doc "The backlog of one topic at `now_ms`, from its view and the quota of the policy it is bound to."
  @spec backlog(
          Metadata.backlog_view(),
          %{:max_age_ms => pos_integer(), :limit => pos_integer(), optional(any()) => any()},
          non_neg_integer()
        ) :: backlog()
  def backlog(view, %{max_age_ms: max_age_ms, limit: limit}, now_ms) do
    marks_view = marks_view(view)

    {bytes, group} =
      for %{active_at: at} = group when is_integer(at) <- view.groups, now_ms - at <= max_age_ms, reduce: {0, nil} do
        slowest ->
          unread = ConsumerMarks.unread(marks_view, ConsumerMarks.marks(marks_view, group.stopped_at, :own))
          furthest(slowest, {ConsumerMarks.total_bytes(unread), group.name})
      end

    %{bytes: bytes, limit: limit, group: group}
  end

  defp furthest({bytes, _group} = slowest, {more, _other} = other), do: if(more > bytes, do: other, else: slowest)

  # The broker sends each segment as a tuple, to keep what it copies small. The stretches its seal declared lost
  # go along, or a reader whose mark sits in one would hold the backlog up for records nobody can read.
  defp marks_view(%{ranges: ranges, sealed: sealed}) do
    sealed =
      Map.new(sealed, fn {range_id, segments} ->
        {range_id,
         for(
           {start, length, bytes, lost} <- segments,
           do: %{state: :sealed, start_offset: start, length: length, stored_bytes: bytes, lost: lost}
         )}
      end)

    ConsumerMarks.view(ranges, sealed)
  end

  @impl true
  def init(opts) do
    table = :ets.new(Keyword.get(opts, :table, @table), [:named_table, :protected, :set, read_concurrency: true])

    state =
      Map.merge(PeriodicWorker.new(opts, :backlog_quota, @default_interval, :backlog_interval_ms), %{
        table: table,
        policies: Keyword.get(opts, :policies, &PolicyStore.fetch_all/0),
        views: Keyword.get(opts, :views, &broker_views/1),
        clock: Keyword.get(opts, :clock, fn -> System.system_time(:millisecond) end),
        # the topics the last pass found over their quota, so each crossing is logged once
        full: MapSet.new()
      })

    PeriodicWorker.schedule(state)
    {:ok, state}
  end

  @impl true
  def handle_call(:run_now, _from, state) do
    {backlogs, state} = run(state)
    {:reply, backlogs, state}
  end

  def handle_call(message, _from, state), do: PeriodicWorker.unknown_call(state, message)

  @impl true
  def handle_cast(message, state), do: PeriodicWorker.unknown_cast(state, message)

  @impl true
  def handle_info(:tick, state), do: PeriodicWorker.tick(state, &(&1 |> run() |> elem(1)))
  def handle_info(message, state), do: PeriodicWorker.unknown_info(state, message)

  # A pass that cannot read the policies or a broker publishes nothing: the verdicts it had stand until they
  # are too old to act on (`check/2`).
  defp run(state) do
    with {:policies, {:ok, policies}} <- {:policies, state.policies.()},
         quotas = quotas(policies),
         {:views, {:ok, views}} <- {:views, views(state, quotas)} do
      now_ms = state.clock.()
      backlogs = Map.new(views, &{&1.topic, backlog(&1, Map.fetch!(quotas, &1.policy), now_ms)})
      {backlogs, state |> publish(backlogs, Map.new(views, &{&1.topic, &1.age_ms})) |> PeriodicWorker.resume()}
    else
      {:policies, {:error, reason}} -> {%{}, PeriodicWorker.skip(state, :backlog_policies_unreadable, reason)}
      {:views, {:error, reason}} -> {%{}, PeriodicWorker.skip(state, :backlog_views_unavailable, reason)}
    end
  end

  defp views(_state, quotas) when quotas == %{}, do: {:ok, []}

  defp views(state, quotas) do
    groups = Map.new(quotas, fn {name, quota} -> {name, quota.groups} end)
    PeriodicWorker.ask(fn -> state.views.(groups) end)
  end

  # Every broker of this node: one, or one per data plane shard, each holding its own topics.
  defp broker_views(groups) do
    Enum.flat_map(0..(DataPlaneRouter.shard_count() - 1), fn index ->
      BrokerServer.backlog_views(DataPlaneRouter.shard_name(index), groups)
    end)
  end

  defp publish(state, backlogs, ages) do
    lasts_ms = max(@least_verdict_ms, 3 * state.interval)

    full =
      for {topic, %{bytes: bytes, limit: limit}} <- backlogs,
          bytes > limit and Map.fetch!(ages, topic) < lasts_ms,
          into: MapSet.new(),
          do: topic

    # Written before the stale ones go, so a topic still over its quota never reads as open in between.
    now = now()
    :ets.insert(state.table, Enum.map(full, &{&1, now + lasts_ms - Map.fetch!(ages, &1)}))
    for {topic, _until} <- :ets.tab2list(state.table), topic not in full, do: :ets.delete(state.table, topic)

    Telemetry.backlog(backlogs)
    for topic <- full |> MapSet.difference(state.full) |> Enum.sort(), do: warn(topic, Map.fetch!(backlogs, topic))
    %{state | full: full}
  end

  defp warn(topic, %{bytes: bytes, limit: limit, group: group}),
    do: Logger.warning(I18n.t(:backlog_full, topic: topic, group: group, bytes: bytes, limit: limit))

  defp now, do: System.monotonic_time(:millisecond)
end
