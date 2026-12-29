defmodule Malachi.Cluster.RetentionCoordinator do
  @moduledoc """
  Periodically expires sealed segments that exceed the retention policy, using the pure
  `Malachi.Cluster.Retention` decision and executing it through injected seams, so it is testable
  in-process and wired to the real broker/replication later without change:

    * `:metadata_source` - `(-> Malachi.Metadata.t())`, the current control-plane metadata;
    * `:expire_segment` - `(Malachi.Metadata.segment_meta(), Malachi.Cluster.Retention.cause() ->
      :ok | {:error, term()})`, removes one expired segment from the control plane **and** deletes its stored data on the replicas, and
      answers what the control plane answered (labeled by `Malachi.Cluster.Retention.reply_label/1`);
    * `:policy` - a `Malachi.Cluster.Retention.policy()` (`:max_age_ms` / `:max_bytes`; `nil` = off); a
      record count comes only from a topic's policy, never from here;
    * `:policies` - `(-> {:ok, %{name => Malachi.Cluster.Policy.t()}} | {:error, term()})`, the
      cluster's policy definitions, resolved ONCE per sweep (default
      `Malachi.Cluster.PolicyStore.fetch_all/0`). A topic's own metadata says which name it points at;
      the definitions are an administrative object of the cluster. An error skips the sweep entirely,
      for the reason `Malachi.Cluster.PolicyStore` gives: expiring under the global limits because the
      policy could not be read deletes exactly what the policy existed to keep;
    * `:unresolved_policy_max_age_ms` - the backstop for a topic pointing at a name that does not
      resolve (default none, meaning nothing expires for it). Off by default because a bound nobody
      stated is not one this code gets to invent, and the counter below is what makes the case visible;
    * `:roll_segments` - `([Malachi.Metadata.segment_meta()] -> any())`, asks for the given active segments
      to be sealed (default none). Each sweep hands it what `Malachi.Cluster.SegmentRoll.due/5` finds: the
      active segments older than their topic's `:segment_max_age_ms`. A request, answered asynchronously
      by the fence path (`Malachi.BrokerServer.request_rolls/2`), so the sweep neither waits for it nor
      counts it; the seal lands before a later sweep, which is the one that can expire the segment;
    * `:clock` - `(-> non_neg_integer())` epoch ms (default `System.system_time/1`);
    * `:interval` - the sweep period in ms (default 60_000);
    * `:leader?` - `(-> boolean())`, whether this node should sweep (default always). Only the cluster's
      membership leader sweeps, so N nodes do not redo the same work (1C); a non-leader still ticks but
      skips the sweep.

  Each sweep asks `Retention.plan/5` which sealed segments to drop, resolves each to its metadata
  (for its replica set), and calls `expire_segment` on it. When that fails for a segment whose messages all have a
  TTL, the rest of its range waits for the next sweep. Then it asks `SegmentRoll.due/5` which
  active segments are old enough to roll, from the same metadata and policies, and hands them to
  `roll_segments`. `run_now/1` runs one sweep synchronously,
  ignoring `:leader?` (it is a manual trigger).

  Every segment it tries emits `[:malachi, :retention, :expire]` and every sweep that runs emits
  `[:malachi, :retention, :sweep]` (see `Malachi.Telemetry`), so an operator can tell whether the sweep
  runs, how much it deleted and whether the control plane refused any of it. Every completed sweep also
  emits `[:malachi, :retention, :held]` with what each topic under a legal hold kept from it, and a tick
  where this coordinator does not lead emits it empty, so the disk a hold keeps is visible. A sweep skipped
  because the policies or the metadata could not be read emits nothing: the last report stands until a
  sweep completes.

  `[:malachi, :retention, :group_lag]` is reported the same way, with how far behind each consumer group that a
  policy lists is (`t:Malachi.Cluster.Retention.lag/0`). A group whose oldest unread segment enters the last
  fifth of the time the age rule gives it is also logged, once per crossing.

  `[:malachi, :retention, :pinned]` is reported the same way too, with what each of those groups keeps past the
  other rules, and `[:malachi, :retention, :pin_override]` counts what the sweep deleted because a cap of the pin
  released it although a group had not read it: a delete the control plane refused is not in it. A group nearing
  `max_pin_bytes` in a range, and a topic one of whose caps starts deleting unread data, are each logged once
  per crossing.
  """

  use GenServer

  require Logger

  alias Malachi.Cluster.PeriodicWorker
  alias Malachi.Cluster.PolicyStore
  alias Malachi.Cluster.Retention
  alias Malachi.Cluster.SegmentRoll
  alias Malachi.I18n
  alias Malachi.Metadata
  alias Malachi.Telemetry

  @default_interval 60_000

  @doc "Starts the coordinator. See the module doc for required options."
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    {gen_server_opts, opts} = Keyword.split(opts, [:name])
    GenServer.start_link(__MODULE__, opts, gen_server_opts)
  end

  @doc "Runs one retention sweep synchronously; returns the ids of the segments it tried to expire."
  @spec run_now(GenServer.server()) :: [Metadata.segment_id()]
  def run_now(server), do: GenServer.call(server, :run_now)

  @impl true
  def init(opts) do
    state =
      Map.merge(PeriodicWorker.new(opts, :retention, @default_interval, :retention_interval_ms), %{
        metadata_source: Keyword.fetch!(opts, :metadata_source),
        expire_segment: Keyword.fetch!(opts, :expire_segment),
        roll_segments: Keyword.get(opts, :roll_segments, fn _segments -> :ok end),
        policy: Keyword.fetch!(opts, :policy),
        policies: Keyword.get(opts, :policies, &PolicyStore.fetch_all/0),
        unresolved_policy_max_age_ms: Keyword.get(opts, :unresolved_policy_max_age_ms),
        clock: Keyword.get(opts, :clock, fn -> System.system_time(:millisecond) end),
        leader?: Keyword.get(opts, :leader?, fn -> true end),
        # what the last completed sweep warned about (`warn/2`), so each crossing is logged once
        warned: MapSet.new()
      })

    PeriodicWorker.schedule(state)
    {:ok, state}
  end

  @impl true
  def handle_call(:run_now, _from, state) do
    {expired_ids, state} = run(state)
    {:reply, expired_ids, state}
  end

  def handle_call(message, _from, state), do: PeriodicWorker.unknown_call(state, message)

  # Nothing casts to this server; without this clause, `use GenServer` would stop it on the first cast.
  @impl true
  def handle_cast(message, state), do: PeriodicWorker.unknown_cast(state, message)

  @impl true
  def handle_info(:tick, state), do: PeriodicWorker.tick(state, &sweep_if_leader/1)

  def handle_info(message, state), do: PeriodicWorker.unknown_info(state, message)

  # The gate belongs to the tick alone: `run_now/1` is a manual trigger and ignores it.
  defp sweep_if_leader(state) do
    if state.leader?.() do
      state |> run() |> elem(1)
    else
      # Only the leader sweeps, so only the leader knows what a hold keeps and how far behind a group is. A
      # coordinator that is not (or no longer) the leader reports nothing of either, so the rows it set while
      # it led do not go stale. `Malachi.Metrics` keeps each coordinator's rows apart, so this clears only
      # its own.
      Telemetry.retention_held(%{})
      Telemetry.retention_group_lag(%{})
      Telemetry.retention_pinned(%{})
      %{state | warned: MapSet.new()}
    end
  end

  defp run(state) do
    case state.policies.() do
      {:ok, policies} -> sweep(state, policies)
      {:error, reason} -> skip(state, :retention_policies_unreadable, reason)
    end
  end

  # A sweep that could not read the policies is a sweep that does not happen. It emits no sweep event
  # on purpose: `malachi_retention_sweep_duration_seconds`'s count is what an operator alerts on to
  # know a sweep is running at all, and a skipped sweep is exactly the thing that alert exists to
  # surface. Logged once per cause (`PeriodicWorker.skip/3`), so a store that stays down says it once
  # rather than every minute.
  #
  # A metadata read the broker cannot answer in time skips the sweep the same way, as the scrubber does (see
  # `PeriodicWorker.ask/1`): a broker busy while other nodes restart is the ordinary case, and the exit would
  # take this coordinator down with it.
  defp skip(state, message, reason), do: {[], PeriodicWorker.skip(state, message, reason)}

  defp sweep(state, policies) do
    case PeriodicWorker.ask(state.metadata_source) do
      {:ok, metadata} -> sweep(state, policies, metadata)
      {:error, reason} -> skip(state, :retention_metadata_unavailable, reason)
    end
  end

  defp sweep(state, policies, metadata) do
    started = System.monotonic_time()
    now_ms = state.clock.()

    %{expired: expired_ids, held: held, lags: lags} =
      plan =
      Retention.plan(metadata, now_ms, state.policy, policies, state.unresolved_policy_max_age_ms)

    Telemetry.retention_held(held)
    Telemetry.retention_group_lag(lags)
    Telemetry.retention_pinned(plan.pinned)

    for topic <- Retention.unresolved_policies(metadata, policies), do: Telemetry.retention_unresolved_policy(topic)

    ttl = MapSet.new(plan.ttl)
    cause = fn id -> if id in ttl, do: :ttl, else: :retention end

    segments = for id <- expired_ids, segment = Metadata.get_segment(metadata, id), do: segment
    replies = expire_all(state, segments, cause)
    labels = Enum.map(replies, &elem(&1, 1))

    overridden = deleted(plan.overridden, replies)
    for {{topic, cap}, segments} <- overridden, do: Telemetry.retention_pin_override(topic, cap, segments)
    state = warn(state, %{plan | overridden: overridden})

    # After the expiry, from the same read: a segment this asks to seal is still active, so it cannot be
    # among what was just expired, and it becomes expirable only once its seal has landed.
    _ =
      state.roll_segments.(
        SegmentRoll.due(metadata, now_ms, state.policy, policies, state.unresolved_policy_max_age_ms)
      )

    duration_us = System.convert_time_unit(System.monotonic_time() - started, :native, :microsecond)
    Telemetry.retention_sweep(duration_us, Enum.count(labels, &(&1 == :ok)), Enum.count(labels, &failed?/1))
    left = MapSet.new(segments, & &1.id) |> MapSet.difference(MapSet.new(replies, &elem(&1, 0)))
    {Enum.reject(expired_ids, &(&1 in left)), PeriodicWorker.resume(state)}
  end

  # Expires `segments` in order. Once a removal failed on a segment the TTL can remove, now or in a later sweep, the
  # rest of its range waits for the next sweep: the range remembers what the TTL removed as if nothing past it had
  # gone for another reason before it (`Malachi.Metadata`), and a removal that overtakes it would hide that loss from
  # a reader. `:last_segment` holds nothing back, since nothing sealed follows that segment.
  defp expire_all(state, segments, cause) do
    {replies, _stopped} =
      Enum.reduce(segments, {[], MapSet.new()}, fn segment, {replies, stopped} ->
        if segment.range_id in stopped do
          {replies, stopped}
        else
          label = expire(state, segment, cause.(segment.id))
          stop? = match?({:all, _latest}, Metadata.expiry(segment)) and label != :last_segment and failed?(label)
          {[{segment.id, label} | replies], if(stop?, do: MapSet.put(stopped, segment.range_id), else: stopped)}
        end
      end)

    Enum.reverse(replies)
  end

  # How many of the segments each cap released this sweep deleted. A refused one is released again by the next
  # sweep, and counts when its delete is confirmed. One whose answer was lost may have landed, and the next sweep
  # then no longer sees it, so it never counts here (it is among the sweep's failures).
  defp deleted(overridden, replies) do
    deleted = for {id, :ok} <- replies, into: MapSet.new(), do: id

    for {key, ids} <- overridden, count = Enum.count(ids, &(&1 in deleted)), count > 0, into: %{}, do: {key, count}
  end

  # One line when a condition starts, not one per sweep: the gauges say how far it is. A condition that ended
  # is logged again if it comes back.
  defp warn(state, plan) do
    now =
      for({key, %{near_expiry: true}} <- plan.lags, do: {:near_expiry, key}) ++
        for({key, %{near_cap: true}} <- plan.pinned, do: {:near_cap, key}) ++
        for {key, _segments} <- plan.overridden, do: {:overridden, key}

    now = MapSet.new(now)
    for started <- now |> MapSet.difference(state.warned) |> Enum.sort(), do: log_started(started, plan)
    %{state | warned: now}
  end

  defp log_started({:near_expiry, {group, topic} = key}, %{lags: lags}) do
    %{unread_bytes: bytes, headroom_ms: left} = Map.fetch!(lags, key)
    seconds = div(left, 1000)
    Logger.warning(I18n.t(:retention_group_near_expiry, group: group, topic: topic, bytes: bytes, seconds: seconds))
  end

  defp log_started({:near_cap, {group, topic} = key}, %{pinned: pinned}) do
    bytes = Map.fetch!(pinned, key).bytes
    Logger.warning(I18n.t(:retention_group_near_pin_cap, group: group, topic: topic, bytes: bytes))
  end

  defp log_started({:overridden, {topic, cap} = key}, %{overridden: overridden}) do
    segments = Map.fetch!(overridden, key)
    Logger.warning(I18n.t(:retention_pin_overridden, topic: topic, cap: cap_field(cap), segments: segments))
  end

  defp cap_field(:age), do: "retention.max_pin_age_ms"
  defp cap_field(:bytes), do: "retention.max_pin_bytes"

  defp expire(state, segment, cause) do
    label = segment |> state.expire_segment.(cause) |> Retention.reply_label()
    Telemetry.retention_expire(elem(segment.range_id, 0), segment.id, segment.byte_size || 0, label, cause)
    label
  end

  # A segment already gone was deleted by an earlier sweep: not this sweep's expiry, and not a failure.
  defp failed?(label), do: label not in [:ok, :no_such_segment]
end
