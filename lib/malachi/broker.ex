defmodule Malachi.Broker do
  @moduledoc """
  The control-plane **router** on a single node: it owns `Malachi.Metadata` (the source of truth
  for topics, ranges and segments) and decides *where* each record goes, but it no longer stores
  anything itself. Storage and replication of a segment's records live in
  `Malachi.Cluster.ReplicationServer`; the broker drives them through **injected effect functions**
  so its routing/lifecycle logic stays pure and testable with in-memory fakes.

  `Malachi.Metadata` is the source of truth for structure, which topics and ranges exist, their
  keyspace bounds and active/sealed state. Producing routes each record to the active range that
  owns its key (hashed with `Malachi.Keyspace`). Within a range the data is divided into
  **segments**. NorthGuard's unit of replication: each active range has one open segment, whose
  ordered `replica_set` is chosen by `Malachi.Cluster.Placement`. The broker registers segments,
  tallies bytes, and REQUESTS a roll of the active one once it reaches `:segment_max_bytes`. Offsets are
  contiguous *per range* (a segment is a window `[start_offset, ...)` of its range).

  Sealing is the one lifecycle step this module cannot finish on its own, because a sealed length must be
  what closing the segment ANSWERS rather than a number this frontend measured beside a log that is still
  growing. So a threshold crossing only records a `roll` here (`due_rolls/1`); the caller
  (`Malachi.BrokerServer`) fences the segment's store, learns its true end, and hands it back through
  `record_seal/5`, which is what emits the `:seal_segment` command.

  Effects are injected, never performed here:

    * `replicate_fun.(primary, segment_id, replica_set, base_offset, records, format)` →
      `{:ok, last_offset} | {:error, reason}`, appends/replicates a batch to a segment of `format` (e.g.
      `&Malachi.Cluster.ReplicationServer.replicate/6`).
    * `read_fun.(ref, segment_id, offset, max_records)` →
      `{:ok, records} | :eof | {:error, reason}`, reads one segment (e.g.
      `&Malachi.Cluster.ReplicationServer.read/4`).

  The broker is a functional value threaded through calls (no GenServer); `Malachi.BrokerServer`
  wires the real `ReplicationServer`-backed effects and serializes access.
  """

  require Logger

  alias Malachi.Broker.ReadView
  alias Malachi.Broker.Skip
  alias Malachi.Cluster.DSRSM
  alias Malachi.Cluster.MachineVersion
  alias Malachi.Cluster.Placement
  alias Malachi.Cluster.Policy
  alias Malachi.Cluster.PolicyStore
  alias Malachi.Cluster.ReplicaIdentity
  alias Malachi.Cluster.ReplicaTracker
  alias Malachi.Cluster.Retention
  alias Malachi.Cluster.ServingRole
  alias Malachi.I18n
  alias Malachi.Keyspace
  alias Malachi.Log.Expiry
  alias Malachi.Log.Holes
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Position
  alias Malachi.Purge.Points
  alias Malachi.RangeHistory

  # 64 MiB: the active segment asks to roll once it reaches this many encoded bytes (soft threshold,
  # checked at produce-batch boundaries, see `tally_bytes/3`).
  @default_segment_max_bytes 64 * 1024 * 1024

  # How many registrations one produce may try for a range whose opening other frontends keep winning.
  @open_attempts 3

  # When one consume read stops once it meets an expired record (`read_consume_page/5`): after the read of a copy that
  # takes it to this many records, or ten times what was asked for when that is more, or to this many bytes; and the
  # most records it asks a copy for at a time to get across.
  @scan_records 10_000
  @scan_bytes 16 * 1024 * 1024
  @scan_chunk 1_000

  # How many whole expired segments one consume page passes unread. Each costs a walk over the range's segments, so a
  # range that kept thousands of them (a legal hold on a short TTL) would hold a reader for seconds.
  @scan_segments 100

  @typedoc "The broker's view of the open (unsealed) segment of a range."
  @type active_segment :: %{
          id: Metadata.segment_id(),
          start_offset: non_neg_integer(),
          bytes: non_neg_integer(),
          replica_set: [Metadata.broker()]
        }

  @typedoc "Maps a range id to the `{first_offset, last_offset}` a produce placed there."
  @type placements :: %{Metadata.range_id() => {non_neg_integer(), non_neg_integer()}}

  @typedoc """
  A segment whose fence the caller still owes before the control plane can seal it.

  A map of rolls rather than a set of range ids, because `record_seal/5` can fail (an ra timeout) after
  the cached segment is already gone, and the retry needs the segment id, its primary and its start
  offset. A set would lose them. `fence_sent_at` is when its fence was last sent (`fences_to_send/3`), in
  monotonic milliseconds, or `nil` before the first send, and `fence_sends` how many times it was.
  """
  @type roll :: %{
          range_id: Metadata.range_id(),
          segment_id: Metadata.segment_id(),
          primary: Metadata.broker(),
          start_offset: non_neg_integer(),
          fence_sent_at: integer() | nil,
          fence_sends: non_neg_integer()
        }

  @typedoc "Appends/replicates a batch to a segment, returning the last offset stored."
  @type replicate_fun ::
          (Metadata.broker(),
           Metadata.segment_id(),
           [Metadata.broker()],
           non_neg_integer(),
           [Record.t()],
           Malachi.Log.Frames.format() ->
             {:ok, non_neg_integer()} | {:error, term()})

  @typedoc "Reads up to `max_records` of a segment from `offset`."
  @type read_fun ::
          (Metadata.broker(), Metadata.segment_id(), non_neg_integer(), pos_integer() ->
             {:ok, [Record.t()]} | :eof | {:error, term()})

  @typedoc """
  Routes a metadata command to the vnode owning `topic_name` and applies it there, returning
  `{dsrsm, reply}`: the `Malachi.Cluster.DSRSM.command/3` shape. The default `&DSRSM.command/3`
  applies in memory; a Raft-backed variant (see `Malachi.BrokerServer`) injects an authoritative
  apply through `Malachi.Cluster.ReplicatedMetadata` into the routed vnode.
  """
  @type command_fun :: (DSRSM.t(), Metadata.topic_name(), Metadata.command() -> {DSRSM.t(), term()})

  @type t :: %__MODULE__{
          dsrsm: DSRSM.t(),
          command_fun: command_fun(),
          brokers: [Metadata.broker()],
          cluster_size: pos_integer(),
          replication_factor: pos_integer(),
          segment_max_bytes: pos_integer(),
          segment_format: (-> Malachi.Log.Frames.format()),
          segments: %{Metadata.range_id() => active_segment()},
          segment_seq: %{Metadata.range_id() => non_neg_integer()},
          offsets: %{Metadata.range_id() => non_neg_integer()},
          rolling: %{Metadata.range_id() => roll()},
          fencing: %{Metadata.range_id() => %{segment_id: Metadata.segment_id(), sent_at: integer()}},
          unrecovered: %{Metadata.range_id() => true},
          durable: %{Metadata.range_id() => non_neg_integer()},
          horizon_pending: %{Metadata.range_id() => true},
          view_epoch: non_neg_integer(),
          starts_table: :ets.tid() | nil,
          clock: (-> integer())
        }

  defstruct dsrsm: nil,
            command_fun: nil,
            # The logical starts of the ranges an operator purged (#198), published where every reader
            # sees them at once: an ETS table this broker's owner writes and any process reads. A
            # `Malachi.Broker.ReadView` snapshots the starts when it is built, and a consume stream keeps
            # reading from the view it holds until it catches up, so a purge applied after the view was
            # taken would not reach it; every read also looks here (`ReadView.logical_start/2`). `nil` for
            # a broker built without one, which then clamps by the view alone.
            starts_table: nil,
            # Control plane commands this broker applied locally, newest first, since the journal was
            # last taken. `nil` means journaling is off, which is every caller that does not re-seed
            # its cache from elsewhere: in-memory metadata, and the tests that build a broker directly.
            #
            # It exists because a re-seed REPLACES a vnode's metadata (`put_cache/3`), and the value it
            # installs was read before these commands were applied. Replaying them on top is what keeps
            # a re-seed from undoing a local write. See `take_journal/1`.
            journal: nil,
            brokers: nil,
            # How many brokers the cluster is configured with: the `:brokers` this frontend opened with,
            # which `set_brokers/2` never changes, as it does `brokers` with every membership view. A new
            # segment's replica floor (`replica_floor/1`) is measured against it, never against the view.
            cluster_size: 1,
            replication_factor: 1,
            segment_max_bytes: @default_segment_max_bytes,
            # Answers the format this frontend registers new segments with (`Malachi.Metadata.register_command/5`).
            # The control plane records it, and every replica writes the frames it names, so it is asked once per
            # segment, here, and never by a replica. Set by `open/1`: a struct's default cannot hold a function.
            segment_format: nil,
            # Rack/DC-aware placement: `spread_by` is the global attribute key to spread replicas over
            # (nil = off; a topic's storage policy can override it), `broker_attributes` maps each
            # broker to its attributes (refreshed from membership).
            spread_by: nil,
            broker_attributes: %{},
            # How a policy NAME is resolved to its definition. The definitions are an administrative
            # object of the cluster (`Malachi.Cluster.PolicyStore`), not per-vnode state, so this is a
            # local read of the policy store's replica rather than a lookup inside the metadata.
            policy_fun: &PolicyStore.fetch/1,
            # The wall clock that stamps and judges expiry (`Malachi.Log.Expiry`), a parameter for the tests.
            clock: &Expiry.now_ms/0,
            # Failure-domain guarantee: `min_domains` distinct `spread_by` values a segment's replica set
            # must span; `placement_policy` :hard rejects a segment that cannot reach it (produce fails
            # fast), :soft (default) places best-effort. nil min_domains = no requirement.
            min_domains: nil,
            placement_policy: :soft,
            segments: %{},
            segment_seq: %{},
            offsets: %{},
            # Ranges whose active segment crossed `:segment_max_bytes`, or outlived its topic's
            # `:segment_max_age_ms` (`request_rolls/2`), and still owes a fence. A REQUEST,
            # not a barrier: the range keeps taking writes, and whatever lands meanwhile is inside the end
            # the fence eventually reports. See `due_rolls/1` and `record_seal/5`.
            rolling: %{},
            # Fences this frontend has SENT and not yet seen answered, by range. Apart from `rolling` on
            # purpose: a refusal clears the roll (`forget_sealed/4`), and it is exactly then that a produce
            # must still be recognized as racing this frontend's own fence. See `awaiting_fence?/5`.
            fencing: %{},
            # Ranges whose end offset a recovery could not learn (their primary did not answer), so this
            # frontend does not know where their durable data ends. Until a recovery or a produce learns
            # it, a consume of one (`read_consume/5`, the path every consumer takes) refuses instead of
            # serving a page clamped at a guessed horizon: an empty page there is a successful wrong
            # answer. The offset reads (`read/5`, `stream_history/5`) are not gated: no consumer reaches
            # them. See `seed_unrecovered_range/3`.
            unrecovered: %{},
            # Where each range's records are known to be durable: the offset after the last record of a
            # produce this frontend answered as stored (`mark_durable/2`, once every dispatch of it was
            # acknowledged by a replication quorum, or a group commit flushed it), and set to a sealed
            # segment's end when this frontend learns of the seal, or to the end a quorum of replicas
            # reports holding when a recovery probes it (`seed_durable/3`). A primary's local end alone
            # never moves it: it counts records no quorum holds yet. `offsets` runs ahead of it by every
            # batch planned and not yet answered. Consume streams read only up to it (`durable_end/2`), so
            # every record this frontend acknowledged is readable (one another node's frontend acknowledged
            # through `Malachi.BrokerServer.produce/3` becomes readable as `durable_end/2` says) and a
            # failover that seals below an unacknowledged tail cannot hand a consumer an offset that is
            # later reused. It does not keep out a record whose
            # produce was answered with an error: one that timed out but landed is covered by the next
            # acknowledged produce on the range, and a seal or a probe counts what replicas hold.
            durable: %{},
            # Ranges a recovery learned the end of but not yet the horizon: their active segment, led here,
            # holds records past `durable_end/2` that no produce this frontend answered and no replica probe
            # vouched for yet (a restart forgets the horizon). Until a probe, a produce or a seal raises it,
            # a consume of one refuses rather than serve a page that stops short of those records: empty and
            # successful, which a consumer cannot tell from having caught up. See `await_horizon/3`.
            horizon_pending: %{},
            # Moves whenever a `Malachi.Broker.ReadView` built from this broker may differ from one built
            # before, other than in the end of the range it is built for. See `view_epoch/1`.
            view_epoch: 0

  @doc """
  Opens an empty broker.

  ## Options
    * `:brokers` - the broker set segment replicas are placed on (default `[node()]`). Must be
      non-empty.
    * `:replication_factor` - replicas per segment, clamped to the broker count (default `1`).
    * `:segment_max_bytes` - the active segment seals once it reaches this many encoded bytes
      (default 64 MiB).
    * `:segment_format` - `(-> :record | :batch)`, how the next segment frames its records on disk (default
      `:record`). Asked once per segment, when it is registered, and recorded in the control plane.
    * `:command_fun` - how metadata mutations are routed and applied (default `&DSRSM.command/3`, an
      in-memory single vnode); pass a Raft-backed function to make the metadata authoritative.
    * `:clock` - the wall clock in epoch ms that judges message expiry (default `&Malachi.Log.Expiry.now_ms/0`).
    * `:dsrsm` - the initial sharded metadata view (default a single-vnode `DSRSM.single/1`), e.g.
      seeded from a replicated cluster.
  """
  @spec open(keyword()) :: {:ok, t()}
  def open(opts \\ []) do
    brokers = Keyword.get(opts, :brokers, [node()])
    replication_factor = Keyword.get(opts, :replication_factor, 1)
    segment_max_bytes = Keyword.get(opts, :segment_max_bytes, @default_segment_max_bytes)

    validate_policy!(brokers, replication_factor, segment_max_bytes)

    {:ok,
     %__MODULE__{
       dsrsm: Keyword.get(opts, :dsrsm) || DSRSM.single(),
       command_fun: Keyword.get(opts, :command_fun, &DSRSM.command/3),
       brokers: brokers,
       cluster_size: brokers |> Enum.uniq() |> length(),
       replication_factor: replication_factor,
       segment_max_bytes: segment_max_bytes,
       segment_format: Keyword.get(opts, :segment_format, fn -> :record end),
       spread_by: Keyword.get(opts, :spread_by),
       policy_fun: Keyword.get(opts, :policy_fun, &PolicyStore.fetch/1),
       clock: Keyword.get(opts, :clock, &Expiry.now_ms/0),
       broker_attributes: Keyword.get(opts, :broker_attributes, %{}),
       min_domains: Keyword.get(opts, :min_domains),
       placement_policy: Keyword.get(opts, :placement_policy, :soft),
       starts_table: :ets.new(:malachi_logical_starts, [:set, :protected, read_concurrency: true])
     }
     |> publish_starts()}
  end

  defp validate_policy!(brokers, replication_factor, segment_max_bytes) do
    cond do
      not (is_list(brokers) and brokers != []) ->
        raise ArgumentError, ":brokers must be a non-empty list of brokers to place replicas on"

      not (is_integer(replication_factor) and replication_factor >= 1) ->
        raise ArgumentError, ":replication_factor must be a positive integer"

      not (is_integer(segment_max_bytes) and segment_max_bytes >= 1) ->
        raise ArgumentError, ":segment_max_bytes must be a positive integer"

      true ->
        :ok
    end
  end

  @doc """
  Creates a topic (and its root range) in the control plane. Returns the updated broker and
  `{:ok, root_range_id}` or a `Metadata` error.
  """
  @spec create_topic(t(), Metadata.topic_name(), non_neg_integer()) :: {t(), term()}
  def create_topic(%__MODULE__{} = broker, name, keyspace_bits) do
    apply_metadata(broker, {:create_topic, name, keyspace_bits})
  end

  @doc """
  Binds `topic` to the storage policy NAME `policy_name`, or detaches it with `nil`, through the topic's
  own vnode (`{:bind_topic_policy, topic, name}`, machine version 4). Whether a definition backs the
  name is the caller's check (`Malachi.Policies.bind/3`): the vnode cannot read the policy store.
  """
  @spec bind_topic_policy(t(), Metadata.topic_name(), Metadata.policy_name() | nil) :: {t(), term()}
  def bind_topic_policy(%__MODULE__{} = broker, topic, policy_name) do
    apply_metadata(broker, {:bind_topic_policy, topic, policy_name})
  end

  @doc """
  `bind_topic_policy/3` made compare-and-set (machine version 17): it applies only while the topic's
  binding is still `expected` (`t:Malachi.Metadata.binding/0`), and is refused as
  `{:error, :binding_changed}` otherwise.
  """
  @spec bind_topic_policy(t(), Metadata.topic_name(), Metadata.policy_name() | nil, Metadata.binding()) ::
          {t(), term()}
  def bind_topic_policy(%__MODULE__{} = broker, topic, policy_name, expected) do
    apply_metadata(broker, {:bind_topic_policy, topic, policy_name, expected})
  end

  @doc """
  Places a legal hold on `topic` (`request` is `%{reason, actor}`) or releases it (`nil`), through the
  topic's own vnode (`{:set_topic_hold, topic, request}`, machine version 11, #307). The vnode validates
  the request and stamps the hold with the log entry's time.
  """
  @spec set_topic_hold(t(), Metadata.topic_name(), Metadata.hold_request()) :: {t(), term()}
  def set_topic_hold(%__MODULE__{} = broker, topic, request) do
    apply_metadata(broker, {:set_topic_hold, topic, request})
  end

  @doc """
  Deletes `topic` with its ranges, its segments and its groups' positions from the control plane
  (`{:retire_topic, topic, root_seq}`, machine version 20); the replicas' directories are reclaimed afterwards by
  `Malachi.Retention.OrphanSweeper`. A topic created later under the same name is another topic: no range or
  segment id of this one is ever used again. `root_seq` says which topic of that name is meant
  (`Malachi.Metadata.root_seq/1`): with another root it is refused as `{:error, :topic_changed}`. A held topic is refused by the vnode itself
  (`{:error, :legal_hold}`), so no view this frontend holds can get around it.
  """
  @spec delete_topic(t(), Metadata.topic_name(), non_neg_integer()) :: {t(), term()}
  def delete_topic(%__MODULE__{} = broker, topic, root_seq),
    do: apply_metadata(broker, {:retire_topic, topic, root_seq})

  @doc """
  Moves the logical start of ranges of `topic` forward (#198): `starts` maps a range id to the offset no
  reader of it is served below, through the topic's own vnode in one command
  (`{:set_range_starts, topic, starts}`, machine version 9), so the purge is all or nothing.

  The control plane cannot see where a range with an active segment ends, so this checks it first,
  against the durable end this frontend serves reads up to (`durable_end/2`), not the end it planned:
  the planned end counts produces still in flight, and one that fails is sealed below it, so the offsets
  it reserved are handed again to the next produce. A start past the durable end would hide those
  acknowledged records from every reader. No position a read handed out is past it. A range this frontend still waits to
  recover answers `:metadata_unavailable`, which a caller retries. A frontend that has not caught up with
  a range's end refuses (`:start_past_end`) rather than purge on a guess. A range this broker does not
  know is left to the control plane, which refuses it.

  Answers `{:ok, %{range_id => {from, to}}}`, each range's start before and after.
  """
  @spec set_range_starts(t(), Metadata.topic_name(), %{Metadata.range_id() => non_neg_integer()}) :: {t(), term()}
  def set_range_starts(%__MODULE__{} = broker, topic, starts) when is_map(starts) do
    case check_live_ends(broker, starts) do
      :ok -> apply_metadata(broker, {:set_range_starts, topic, starts})
      {:error, _reason} = error -> {broker, error}
    end
  end

  @typedoc """
  What a purge is up to (#198): a time (epoch ms, rounded down to a segment boundary), an opaque
  position token a read handed out, or a consumer group's commit.
  """
  @type purge_point :: {:before, non_neg_integer()} | {:position, binary()} | {:group, Metadata.group()}

  @doc """
  Purges `topic` up to `point`: resolves where each range's logical start moves
  (`Malachi.Purge.Points`) from this frontend's view of the topic, then submits them all in one command
  (`set_range_starts/3`). A point that moves no range submits nothing and answers `{:ok, %{}}`.

  Resolving and submitting in one call of the process that owns the broker leaves no window between
  them on this frontend. A cache behind the control plane resolves from an older commit or fewer seals,
  which only purges less.

  `before_submit` is called with the plan, each range's logical start in this frontend's view and the
  start it is about to be moved to (`%{range_id => {from, to}}`), after the point resolved and before the
  command is submitted (#308), and not at all when nothing moves. It runs inside this call, so the plan is
  the one submitted, with no split able to slip in between; it must not block, since the broker serves
  nothing while it runs, and must not raise (`Malachi.BrokerServer` guards the callback it passes).
  """
  @spec purge(t(), Metadata.topic_name(), purge_point(), (moves -> any())) :: {t(), term()}
        when moves: %{Metadata.range_id() => {non_neg_integer(), non_neg_integer()}}
  def purge(%__MODULE__{} = broker, topic, point, before_submit \\ fn _plan -> :ok end) do
    with {:ok, view} <- purge_view(broker, topic),
         {:ok, starts} <- purge_starts(broker, view, topic, point) do
      if starts == %{} do
        {broker, {:ok, %{}}}
      else
        before_submit.(plan(view, starts))
        set_range_starts(broker, topic, starts)
      end
    else
      {:error, _reason} = error -> {broker, error}
    end
  end

  defp plan(view, starts),
    do: Map.new(starts, fn {range_id, to} -> {range_id, {Metadata.logical_start(view.ranges[range_id]), to}} end)

  # A held topic is refused here, before a point is resolved, so a purge that would move nothing on a held
  # topic is still a refusal rather than an `{:ok, %{}}` that reads as a purge allowed. The vnode refuses
  # the command itself as well (`Malachi.Metadata`), which is the check a stale view cannot get around.
  defp purge_view(broker, topic) do
    case DSRSM.get_topic(broker.dsrsm, topic) do
      nil ->
        {:error, :no_such_topic}

      %{legal_hold: _hold} ->
        {:error, :legal_hold}

      _topic ->
        ranges = broker.dsrsm |> DSRSM.ranges_of_topic(topic) |> Map.new(&{&1.id, &1})
        segments = Map.new(ranges, fn {id, _range} -> {id, DSRSM.segments_of_range(broker.dsrsm, topic, id)} end)
        {:ok, %{ranges: ranges, segments: segments}}
    end
  end

  defp purge_starts(_broker, view, _topic, {:before, time_ms}) when is_integer(time_ms) and time_ms >= 0,
    do: {:ok, Points.before_time(view, time_ms)}

  defp purge_starts(_broker, view, topic, {:position, token}) do
    with {:ok, issuer_id, at} <- Position.resolve(token, topic), do: Points.at_position(view, issuer_id, at)
  end

  defp purge_starts(broker, view, topic, {:group, group}) when is_binary(group) and group != "",
    do: {:ok, Points.floors(view, committed_offsets(broker, group, topic))}

  defp purge_starts(_broker, _view, _topic, _point), do: {:error, :invalid_purge_point}

  defp check_live_ends(broker, starts) do
    starts
    |> Enum.sort()
    |> Enum.find_value(:ok, fn {range_id, offset} -> live_end_refusal(broker, range_id, offset) end)
  end

  defp live_end_refusal(broker, range_id, offset) do
    cond do
      not is_tuple(range_id) or tuple_size(range_id) != 2 or not range_known?(broker, range_id) -> nil
      unrecovered?(broker, range_id) or horizon_pending?(broker, range_id) -> {:error, :metadata_unavailable}
      is_integer(offset) and offset > durable_end(broker, range_id) -> {:error, :start_past_end}
      true -> nil
    end
  end

  @doc "The policy NAME `topic` is bound to (`nil` for none), or `{:error, :no_such_topic}`."
  @spec topic_policy_name(t(), Metadata.topic_name()) :: {:ok, Metadata.policy_name() | nil} | {:error, :no_such_topic}
  def topic_policy_name(%__MODULE__{} = broker, topic) do
    case DSRSM.get_topic(broker.dsrsm, topic) do
      nil -> {:error, :no_such_topic}
      _topic -> {:ok, DSRSM.topic_policy_name(broker.dsrsm, topic)}
    end
  end

  @doc "What judging the backlog of the topics bound to the given policies takes (`Malachi.Metadata.backlog_views/2`)."
  @spec backlog_views(t(), %{Metadata.policy_name() => [Metadata.group()]}) :: [Metadata.backlog_view()]
  def backlog_views(%__MODULE__{} = broker, groups_by_policy),
    do: DSRSM.backlog_views(broker.dsrsm, groups_by_policy)

  @doc """
  Where each range whose active segment is led by a broker `leads?` accepts ends for its readers
  (`durable_end/2`), for the topics some consumer group committed on: one number per range, so a caller that only
  counts what is left to read does not copy the topic's segments, as a `scan_view/2` would. A range whose end
  this frontend has yet to recover (`unrecovered?/2`, `horizon_pending?/2`) is `:unknown`.
  """
  @spec range_ends(t(), (Metadata.broker() -> boolean())) :: %{Metadata.range_id() => non_neg_integer() | :unknown}
  def range_ends(%__MODULE__{} = broker, leads?) do
    for topic <- DSRSM.committed_topics(broker.dsrsm),
        %{id: id} <- DSRSM.ranges_of_topic(broker.dsrsm, topic),
        segment = active_segment(broker, id),
        leads?.(primary(segment)),
        into: %{} do
      unknown? = unrecovered?(broker, id) or horizon_pending?(broker, id)
      {id, if(unknown?, do: :unknown, else: durable_end(broker, id))}
    end
  end

  @doc "Those of `groups` that have neither joined nor committed on `topic`, in the order given."
  @spec unknown_groups(t(), Metadata.topic_name(), [Metadata.group()]) :: [Metadata.group()]
  def unknown_groups(%__MODULE__{} = broker, topic, groups),
    do: Enum.reject(groups, &DSRSM.group_known?(broker.dsrsm, &1, topic))

  @doc "The legal hold on `topic` (`nil` for none), or `{:error, :no_such_topic}`."
  @spec legal_hold(t(), Metadata.topic_name()) :: {:ok, Metadata.legal_hold() | nil} | {:error, :no_such_topic}
  def legal_hold(%__MODULE__{} = broker, topic) do
    case DSRSM.get_topic(broker.dsrsm, topic) do
      nil -> {:error, :no_such_topic}
      topic_meta -> {:ok, Map.get(topic_meta, :legal_hold)}
    end
  end

  @doc "The topics bound to the policy `name`, sorted, across every vnode this broker sees."
  @spec topics_bound_to(t(), Metadata.policy_name()) :: [Metadata.topic_name()]
  def topics_bound_to(%__MODULE__{} = broker, name), do: DSRSM.topics_bound_to(broker.dsrsm, name)

  @doc """
  Routes each record to the active range that owns its key and replicates the batch to that
  range's active segment via `replicate_fun`. Returns `{broker, {:ok, placements}}`, or
  `{broker, {:error, reason}}` (`:no_such_topic`; `{:unroutable, key}`; or a `replicate_fun`
  error). On a `replicate_fun` failure the returned broker reflects the groups that already
  committed (their data is durable); the failing group is not committed.
  """
  @spec produce(t(), Metadata.topic_name(), [Record.t()], replicate_fun()) ::
          {t(), {:ok, placements()} | {:error, term()}}
  def produce(%__MODULE__{} = broker, topic, records, replicate_fun) when is_list(records) do
    case DSRSM.get_topic(broker.dsrsm, topic) do
      nil -> {broker, {:error, :no_such_topic}}
      topic_meta -> route_and_replicate(broker, topic, topic_meta, records, replicate_fun)
    end
  end

  @typedoc """
  One replication call a planned produce still owes: everything `replicate_fun` would get, plus the
  range and expected offsets.
  """
  @type dispatch :: %{
          range_id: Metadata.range_id(),
          primary: term(),
          segment_id: term(),
          replica_set: [Metadata.broker()],
          base_offset: non_neg_integer(),
          format: Malachi.Log.Frames.format(),
          records: [Record.t()],
          first: non_neg_integer(),
          last: non_neg_integer(),
          count: pos_integer()
        }

  @doc """
  Like `produce/4`, but PLANS the replication instead of executing it: routes each record to its range,
  opens segments as needed, commits the offsets optimistically, and returns the replication dispatches
  for the caller to execute (typically asynchronously, so a broker frontend never blocks its loop on
  replication). Returns `{broker, {:ok, placements, dispatches}}` or `{broker, {:error, reason}}`; on
  error NOTHING was dispatched, so the original broker is returned untouched (stronger atomicity than
  the executing variant, which may have committed earlier groups).

  Committing before durability is what makes the frontend non-blocking, and it is safe because no client
  is handed an offset for a produce (an append is answered by its sequence, never an offset) and a reader
  sees only the offsets of records that were stored: a dispatch that later fails burns its offsets, the
  client gets the error and retries, and the local counters stay in lockstep with the primary's log, which
  appended the batch even when its quorum did not close.
  """
  @spec produce_plan(t(), Metadata.topic_name(), [Record.t()]) ::
          {t(), {:ok, placements(), [dispatch()]} | {:error, term()}}
  def produce_plan(%__MODULE__{} = broker, topic, records) when is_list(records) do
    case group_by_range(broker, topic, records) do
      {:error, _reason} = error -> {broker, error}
      {:ok, grouped} -> plan_groups(broker, grouped)
    end
  end

  @doc """
  The primary of the active segment `produce_plan/3` would plan each range's share of `records` into, by
  range: the range's active segment, opened now (placed and registered) for a range that has none,
  exactly as `produce_plan/3` would open it, with no offset reserved and no byte counted. The segments it
  opens stay open in the returned broker, as `stream_segment/2` leaves the one it opens. A producer
  stream asks it before planning an append (`Malachi.BrokerServer`), so that an append is planned only
  into segments its frontend leads. Fails as `produce_plan/3` does before it plans anything: `:no_such_topic`,
  `{:unroutable, key}`, or the reason a segment could not be opened (the segments opened before that one
  stay open).
  """
  @spec produce_primaries(t(), Metadata.topic_name(), [Record.t()]) ::
          {t(), {:ok, %{Metadata.range_id() => term()}} | {:error, term()}}
  def produce_primaries(%__MODULE__{} = broker, topic, records) when is_list(records) do
    case group_by_range(broker, topic, records) do
      {:error, _reason} = error -> {broker, error}
      {:ok, grouped} -> grouped |> Map.keys() |> Enum.reduce_while({broker, {:ok, %{}}}, &primary_into/2)
    end
  end

  defp primary_into(range_id, {broker, {:ok, primaries}}) do
    case ensure_segment(broker, range_id) do
      {:ok, broker, segment} -> {:cont, {broker, {:ok, Map.put(primaries, range_id, primary(segment))}}}
      {:error, reason} -> {:halt, {broker, {:error, reason}}}
    end
  end

  # `records` grouped by the active range of `topic` that owns each one's key, each group in reverse order.
  defp group_by_range(broker, topic, records) do
    case DSRSM.get_topic(broker.dsrsm, topic) do
      nil ->
        {:error, :no_such_topic}

      topic_meta ->
        group_by_owning_range(records, DSRSM.active_ranges_of_topic(broker.dsrsm, topic), topic_meta.keyspace_size)
    end
  end

  defp plan_groups(original, grouped) do
    result =
      Enum.reduce_while(grouped, {original, %{}, []}, fn {range_id, reversed_records},
                                                         {broker, placements, dispatches} ->
        records = Enum.reverse(reversed_records)

        case plan_group(broker, range_id, records, placements, dispatches) do
          {:ok, broker, placements, dispatches} -> {:cont, {broker, placements, dispatches}}
          {:error, reason} -> {:halt, {:error, reason}}
        end
      end)

    case result do
      # Nothing was executed yet, so a failed plan rolls the WHOLE produce back to the original broker.
      {:error, reason} -> {original, {:error, reason}}
      {broker, placements, dispatches} -> {broker, {:ok, placements, Enum.reverse(dispatches)}}
    end
  end

  @doc """
  Seeds a range's recovered bookkeeping after a restart: the next offset to hand out and the floor for
  the segment sequence counter. The in-memory `offsets`/`segment_seq` maps start empty on boot, and
  without seeding every read of pre-restart data would clamp to `:eof` at offset 0 even though the
  records are durable on disk and the metadata survived (the failure the chaos harness caught).
  Both merges are monotone (`max`), so re-seeding never rewinds live state.

  A seeded range is recovered: it leaves the set `seed_unrecovered_range/3` put it in, if it was there.
  """
  @spec seed_range_state(t(), Metadata.range_id(), non_neg_integer(), non_neg_integer()) :: t()
  def seed_range_state(%__MODULE__{} = broker, range_id, next_offset, min_seq) do
    seeded = seed(broker, range_id, next_offset, min_seq)
    views_moved(%{seeded | unrecovered: Map.delete(seeded.unrecovered, range_id)}, broker, range_id)
  end

  @doc """
  Seeds a range whose end offset could not be learned (its primary did not answer the recovery): the
  segment sequence floor, which the metadata alone decides, and an inert zero for the next offset, which
  the monotone merge never lets rewind live state. The range is then UNRECOVERED until a later
  `seed_range_state/4` succeeds, and `read_consume/5` refuses it with `{:error, :metadata_unavailable}`
  rather than serve a page that stops at the zero: that page would be empty and successful, and a
  consumer cannot tell it from having caught up.

  Only a range this frontend has never learned an end for becomes unrecovered. Every reconcile recovers
  again, and a range already serving reads keeps its end when one of those later probes times out: the
  end it holds is real and only moves forward, so refusing its reads then would be an outage with nothing
  to protect.

  Produces are not held back: the primary assigns the real offsets, and `adopt_offsets/4` takes them and
  ends the wait, since what the primary reports is the end. The frontend adopts every answer for this,
  including one that matches what it planned.
  """
  @spec seed_unrecovered_range(t(), Metadata.range_id(), non_neg_integer()) :: t()
  def seed_unrecovered_range(%__MODULE__{} = broker, range_id, min_seq) do
    known_end? = Map.has_key?(broker.offsets, range_id) and not unrecovered?(broker, range_id)
    seeded = seed(broker, range_id, 0, min_seq)
    seeded = if known_end?, do: seeded, else: %{seeded | unrecovered: Map.put(seeded.unrecovered, range_id, true)}
    views_moved(seeded, broker, range_id)
  end

  @doc "Whether `range_id` is waiting for a recovery that learns its end (see `seed_unrecovered_range/3`)."
  @spec unrecovered?(t(), Metadata.range_id()) :: boolean()
  def unrecovered?(%__MODULE__{} = broker, range_id), do: Map.has_key?(broker.unrecovered, range_id)

  defp seed(broker, range_id, next_offset, min_seq) do
    %{
      broker
      | offsets: Map.update(broker.offsets, range_id, next_offset, &max(&1, next_offset)),
        segment_seq: Map.update(broker.segment_seq, range_id, min_seq, &max(&1, min_seq))
    }
  end

  defp raise_durable(durable, range_id, offset), do: Map.update(durable, range_id, offset, &max(&1, offset))

  @doc """
  Marks `range_id`, whose end a recovery just learned (`recovered_end`, as `seed_range_state/4` seeds it)
  and whose active segment this frontend leads, as waiting for its horizon: when that end is past
  `durable_end/2` and no horizon is known, the records in between are on disk but unreadable here until a
  replica probe (`seed_durable/3`), a produce (`mark_durable/2`) or a seal raises the horizon, and a consume
  of the range refuses with `:metadata_unavailable` meanwhile (`horizon_pending?/2`). A range with nothing
  past its horizon, a new one among them, is left readable: an empty page there is the truth, and a reader
  waits on it as on any. The end compared is the one the recovery found, not the range's next offset, which
  also counts the offsets of produces still in flight: those were not found on any disk, and one that
  fails would otherwise leave the range refusing until a later probe.
  """
  @spec await_horizon(t(), Metadata.range_id(), non_neg_integer()) :: t()
  def await_horizon(%__MODULE__{} = broker, range_id, recovered_end) do
    if not Map.has_key?(broker.durable, range_id) and recovered_end > durable_end(broker, range_id),
      do: views_moved(%{broker | horizon_pending: Map.put(broker.horizon_pending, range_id, true)}, broker, range_id),
      else: broker
  end

  @doc "Whether `range_id` waits for a horizon over records a recovery found (see `await_horizon/3`)."
  @spec horizon_pending?(t(), Metadata.range_id()) :: boolean()
  def horizon_pending?(%__MODULE__{} = broker, range_id), do: Map.has_key?(broker.horizon_pending, range_id)

  # Called on every produce, so it moves the view epoch only when a range it names was pending.
  defp horizon_known(broker, range_ids) do
    if Enum.any?(range_ids, &is_map_key(broker.horizon_pending, &1)),
      do: views_changed(%{broker | horizon_pending: Map.drop(broker.horizon_pending, range_ids)}),
      else: broker
  end

  @doc """
  Records the placements of a produce this frontend answered as stored as durable (`durable_end/2`): each
  range's records up to the last one placed are held by a replication quorum, or flushed by a group commit.
  """
  @spec mark_durable(t(), %{Metadata.range_id() => {non_neg_integer(), non_neg_integer()}}) :: t()
  def mark_durable(%__MODULE__{} = broker, placements) do
    durable =
      Enum.reduce(placements, broker.durable, fn {range_id, {_first, last}}, acc ->
        raise_durable(acc, range_id, last + 1)
      end)

    horizon_known(%{broker | durable: durable}, Map.keys(placements))
  end

  @doc """
  The ranges whose durable end this frontend knows from anything but their sealed segments: a produce it
  answered (`mark_durable/2`) or a recovery (`seed_durable/3`).
  """
  @spec durable_ranges(t()) :: MapSet.t(Metadata.range_id())
  def durable_ranges(%__MODULE__{} = broker), do: broker.durable |> Map.keys() |> MapSet.new()

  @doc """
  Seeds `range_id`'s durable end after a restart from what a replication quorum of its active segment
  holds (`offset`, the end at least a quorum of its replicas flushed and report): every record below it is
  held through any failover, since a seal takes the furthest end its seal quorum reports and that quorum
  shares a replica with this one. Monotone, and never past the range's end. A range whose end the recovery
  has not learned (`unrecovered?/2`) is left as it is: clamped to an end it does not know, the horizon would
  be recorded as known at nothing, and never learned again.
  """
  @spec seed_durable(t(), Metadata.range_id(), non_neg_integer()) :: t()
  def seed_durable(%__MODULE__{} = broker, range_id, offset) do
    if unrecovered?(broker, range_id),
      do: broker,
      else:
        horizon_known(
          %{broker | durable: raise_durable(broker.durable, range_id, min(offset, next_offset(broker, range_id)))},
          [range_id]
        )
  end

  @doc """
  The offset below which `range_id`'s records are durable, as this frontend knows it: the produces it
  answered as stored (`mark_durable/2`), the end a replication quorum held when it restarted
  (`seed_durable/3`), and the end of every sealed segment of the range. So records another node's frontend
  wrote into a segment this node leads become readable here once their segment seals, or once this frontend
  answers a later produce on the range (its placement raises the horizon past them). Only the in-process
  `Malachi.BrokerServer.produce/3` writes through a node that does not lead the segment: a producer stream's
  append is planned only into segments its frontend leads, so every record a stream wrote was answered by
  the node that serves the range's reads. After this frontend restarts, the records of an active
  segment it leads become readable once a quorum of the segment's replicas answers the recovery (the first
  reconcile, at boot); while fewer answer, with the next produce it answers there, a later pass, or the seal.
  Never past the range's end.
  """
  @spec durable_end(t(), Metadata.range_id()) :: non_neg_integer()
  def durable_end(%__MODULE__{} = broker, range_id),
    do: durable_end(broker, range_id, range_sealed_end(broker, range_id))

  @doc """
  `durable_end/2` given `sealed`, where the range's last sealed segment ends (`last_sealed_end/1` of its segments,
  as a `Malachi.Broker.ReadView` of the range holds them): for a caller that keeps a view of the range, so
  it does not walk the range's segments again on every produce.
  """
  @spec durable_end(t(), Metadata.range_id(), non_neg_integer()) :: non_neg_integer()
  def durable_end(%__MODULE__{} = broker, range_id, sealed),
    do: broker.durable |> Map.get(range_id, 0) |> max(sealed) |> min(max(next_offset(broker, range_id), sealed))

  @doc "Where the last sealed of a range's `segments` ends, 0 when none is sealed."
  @spec last_sealed_end([Metadata.segment_meta()]) :: non_neg_integer()
  def last_sealed_end(segments) do
    segments
    |> Enum.flat_map(fn
      %{state: :sealed, start_offset: start, length: length} when is_integer(length) -> [start + length]
      _active -> []
    end)
    |> Enum.max(fn -> 0 end)
  end

  # Where the range's last sealed segment ends in the control plane's metadata, 0 before any seals.
  defp range_sealed_end(broker, range_id),
    do: broker.dsrsm |> DSRSM.segments_of_range(topic_of_range(range_id), range_id) |> last_sealed_end()

  @doc """
  A count that moves whenever a `Malachi.Broker.ReadView` built from this broker may differ from one built
  before, other than in the end of the range it is built for (which each wake of a reader sets, see
  `consume_view/2`): the control plane's metadata, the recovery marks, and the ends of a range's ancestors.
  Equal counts mean equal views, so a reader that holds the view of a count is not sent it again. Moving it
  when nothing changed costs a view sent again; a change it missed would leave a reader on a stale view,
  which is why the property test in `Malachi.BrokerTest` checks it against the views themselves.
  """
  @spec view_epoch(t()) :: non_neg_integer()
  def view_epoch(%__MODULE__{view_epoch: epoch}), do: epoch

  defp views_changed(broker), do: %{broker | view_epoch: broker.view_epoch + 1}

  # Moves the view epoch when what a view holds of `range_id` (its end, as an ancestor's view reads it, and
  # its recovery marks) differs between `before` and `broker`.
  defp views_moved(broker, before, range_id) do
    if view_marks(broker, range_id) == view_marks(before, range_id), do: broker, else: views_changed(broker)
  end

  defp view_marks(broker, range_id),
    do:
      {Map.get(broker.offsets, range_id), is_map_key(broker.unrecovered, range_id),
       is_map_key(broker.horizon_pending, range_id)}

  # Installs the control plane's metadata, moving the view epoch unless it is the one already held (matched
  # exactly, see `apply_metadata/2`).
  defp put_dsrsm(broker, dsrsm),
    do: if(dsrsm === broker.dsrsm, do: broker, else: views_changed(%{broker | dsrsm: dsrsm}))

  @doc """
  A `Malachi.Broker.ReadView` of `range_id` whose horizon on the range's own records is `durable_end/2`
  rather than the range's end: what a consume stream and `fetch_range` read through.
  """
  @spec consume_view(t(), Metadata.range_id()) :: ReadView.t()
  def consume_view(%__MODULE__{} = broker, range_id),
    do: broker |> ReadView.new([range_id]) |> ReadView.put_end(range_id, durable_end(broker, range_id))

  @doc """
  A `Malachi.Broker.ReadView` of every range of `topic`, retired ones included, for a record search: one
  view for the whole topic, so a search that reads many ranges takes the topic's segments once rather than
  once per range (a child's view also holds its ancestors' segments, and a hundred children would copy the
  same history a hundred times). An active range's end is its durable end, as a consume view's is, and a
  retired range's at least where its last segment was sealed. `{:error, :no_such_topic}` for a topic with no range.
  """
  @spec scan_view(t(), Metadata.topic_name()) :: {:ok, ReadView.t()} | {:error, :no_such_topic}
  def scan_view(%__MODULE__{} = broker, topic) do
    case DSRSM.ranges_of_topic(broker.dsrsm, topic) do
      [] ->
        {:error, :no_such_topic}

      ranges ->
        view = ReadView.new(broker, Enum.map(ranges, & &1.id))

        {:ok, Enum.reduce(ranges, view, &put_scan_end(broker, &1, &2))}
    end
  end

  defp put_scan_end(broker, %{state: :active, id: id}, view), do: ReadView.put_end(view, id, durable_end(broker, id))

  # A retired range ends where its last segment was sealed: the control plane recorded it. This frontend's
  # own end for it moves only at its next probe pass, so on a node that learned of the split from a
  # reconcile it may still be behind, and reading up to it would take the stored rest for expired.
  defp put_scan_end(_broker, %{id: id}, view) do
    known =
      case ReadView.fetch_end(view, id) do
        {:ok, known} -> known
        :error -> 0
      end

    ReadView.put_end(view, id, max(known, ReadView.sealed_end(view, id)))
  end

  @doc """
  Adopts the primary-assigned end offset of a dispatched batch into the local bookkeeping, when the
  dispatch still describes the range's write head. The range's primary serializes appends and assigns
  the REAL offsets (the NorthGuard invariant), so when several broker frontends produce to the same
  range their interleaving makes a frontend's precomputed offsets diverge from what the primary
  assigned; the frontend then adopts the primary's truth instead of failing. The counter only moves
  forward (`max`), so this frontend's own in-flight batches keep their reservations; a later collision
  just adopts again.

  Guarded on the segment id: an answer that arrives after the range's head was closed describes a
  segment that no longer owns the range's end, and raising the counter past the fenced edge would make
  the next `register_segment` fail with `:segment_overlap` and block the range.
  """
  @spec adopt_offsets(t(), Metadata.range_id(), Metadata.segment_id(), non_neg_integer()) :: t()
  def adopt_offsets(%__MODULE__{} = broker, range_id, segment_id, actual_last) do
    case Map.get(broker.segments, range_id) do
      %{id: ^segment_id} ->
        adopted = %{
          broker
          | offsets: Map.update(broker.offsets, range_id, actual_last + 1, &max(&1, actual_last + 1)),
            unrecovered: Map.delete(broker.unrecovered, range_id)
        }

        # Called on every produce answer. The range's own end is not part of its views (each wake sets it),
        # and a range whose active segment this frontend leads has no descendants whose views hold it, so
        # only a recovery mark lifted here moves the epoch.
        if unrecovered?(broker, range_id), do: views_changed(adopted), else: adopted

      _closed_or_rolled ->
        broker
    end
  end

  defp plan_group(broker, range_id, records, placements, dispatches) do
    case ensure_segment(broker, range_id) do
      {:error, reason} ->
        {:error, reason}

      {:ok, opened, segment} ->
        first = next_offset(opened, range_id)
        count = length(records)
        last = first + count - 1

        # Offsets first, then bytes and the roll threshold: the reservation must be taken from the
        # counter before a roll request can be recorded against the segment it lands in.
        committed =
          opened
          |> reserve_offsets(range_id, count)
          |> tally_bytes(range_id, batch_bytes(records))

        dispatch = %{
          range_id: range_id,
          primary: primary(segment),
          segment_id: segment.id,
          replica_set: segment.replica_set,
          base_offset: segment.start_offset,
          format: segment_format(segment),
          records: records,
          first: first,
          last: last,
          count: count
        }

        {:ok, committed, Map.put(placements, range_id, {first, last}), [dispatch | dispatches]}
    end
  end

  @doc """
  Reads up to `max_records` records from `range_id` starting at `offset`, via `read_fun`, from the owning
  segment's primary, or, for a sealed segment, from the first of its copies that serves it, the head first.
  Returns `:eof` past the range's end (or if nothing was produced to it).

  This is a PHYSICAL read: it serves what is stored at `offset` and is not clamped by the range's
  logical start, so it returns records a purge (#198) removed from every consumer, and those whose TTL has
  passed. No client request reaches it; consumers read through `read_consume/5` and `stream_history/5`, which are clamped.
  """
  @spec read(t(), Metadata.range_id(), non_neg_integer(), pos_integer(), read_fun()) ::
          {:ok, [Record.t()]} | :eof | {:error, term()}
  def read(%__MODULE__{} = broker, range_id, offset, max_records, read_fun) do
    case read_located(ReadView.new(broker, [range_id]), range_id, offset, max_records, read_fun) do
      {:ok, records, _start} -> {:ok, records}
      other -> other
    end
  end

  # The read behind `read/5`, also answering the offset it really started at, which is above `offset`
  # when `locate_segment/3` stepped over a hole. The consume path subtracts the two to learn how much
  # it skipped: from segment boundaries, never from the gaps between record offsets, which a segment may
  # have by design.
  defp read_located(view, range_id, offset, max_records, read_fun) do
    case locate_segment(view, range_id, offset) do
      :eof ->
        :eof

      {:ok, segment} ->
        read_in(view, range_id, segment, offset, max_records, read_fun)
    end
  end

  # `read_located/5` in the segment it located.
  defp read_in(view, range_id, segment, offset, max_records, read_fun) do
    # Never below the segment's base: `locate_segment/3` steps up when the requested offset falls
    # in a hole, and asking a segment for an offset it never held is not a question it can answer.
    start = max(offset, segment.start_offset)

    case read_budget(view, range_id, segment, start, max_records) do
      :eof -> :eof
      budget -> segment |> read_segment(start, budget, read_fun) |> with_start(start)
    end
  end

  # A sealed segment holds every offset below its sealed end, and the read only asks for those (see
  # `read_budget/5`). So nothing from one is not the end of anything: it is a copy that is gone (retention
  # or a heal deleted it after the view that routed this read was taken) or short (a damaged replica). It
  # fails the read rather than answering :eof, because the consume path takes :eof from an ancestor as
  # "drained" and moves the reader to the next source, past whatever the ancestor's later segments still
  # hold, and nothing reports it. Failed, nothing moves; the next read rebuilds its view, and a segment
  # really deleted is then stepped over and reported as a skip. An active segment answering nothing is the
  # ordinary tail (records not yet durable are not served), and stays :eof.
  #
  # A sealed segment takes no more appends, so every copy that holds an offset holds the same record there:
  # the read goes to the head of the replica set and, when that copy does not serve it (its broker died, and
  # this segment is not the one a failover moved a live copy to the head of; or it is cut short, damaged or
  # gone), to the next copy in turn. A copy with records answers the read. Without one, a copy that refused
  # fails it (nothing moves, and the next read asks again), so a copy that could not answer never passes for
  # a drained one; an empty page stands when a copy answered one and none refused, and when every copy asked
  # answered :eof the read is failed as unreadable.
  #
  # The copies after the head are asked only on a node this one is connected to (or its own): a call to a
  # node it is not connected to costs a connect attempt and a call timeout, on the loop that serves reads,
  # for a copy that cannot answer. The head is asked whatever its node, as it always was.
  defp read_segment(%{length: length} = segment, start, budget, read_fun) when is_integer(length) do
    copies = readable_copies(segment.replica_set)
    read_sealed(copies, segment.id, start, budget, read_fun, %{empty: false, refused: nil})
  end

  defp read_segment(segment, start, budget, read_fun), do: read_fun.(primary(segment), segment.id, start, budget)

  @doc """
  The copies a read of a sealed segment asks, in order, from its replica set: the head whatever its node, then
  the others on a node this one is connected to, since asking one on a node it is not connected to costs a
  connect attempt and a call timeout for a copy that cannot answer. A record search reorders the replica set
  before reading, and asks this which copy is its last chance.
  """
  @spec readable_copies([Metadata.broker()]) :: [Metadata.broker()]
  def readable_copies([head | others]), do: [head | Enum.filter(others, &connected?/1)]

  defp connected?({_name, node}) when is_atom(node), do: node == node() or node in Node.list()
  defp connected?(_local_ref), do: true

  defp read_sealed([], _segment_id, _start, _budget, _read_fun, %{refused: {:error, _reason} = refused}), do: refused
  defp read_sealed([], _segment_id, _start, _budget, _read_fun, %{empty: true}), do: {:ok, []}
  defp read_sealed([], _segment_id, _start, _budget, _read_fun, _seen), do: {:error, :sealed_segment_unreadable}

  defp read_sealed([copy | others], segment_id, start, budget, read_fun, seen) do
    case read_fun.(copy, segment_id, start, budget) do
      {:ok, [_ | _]} = read ->
        read

      {:ok, []} ->
        read_sealed(others, segment_id, start, budget, read_fun, %{seen | empty: true})

      {:error, _reason} = refused ->
        read_sealed(others, segment_id, start, budget, read_fun, %{seen | refused: refused})

      :eof ->
        read_sealed(others, segment_id, start, budget, read_fun, seen)
    end
  end

  defp with_start({:ok, records}, start), do: {:ok, records, start}
  defp with_start(other, _start), do: other

  # How many records a read starting at `start` may take from `segment`.
  #
  # An active segment is the write head: nothing above its start belongs to anyone else, so the
  # caller's budget stands. A sealed segment's length is the control plane's truth about it, and the
  # store can hold more: a stale frontend keeps appending through a primary that never heard of the
  # seal, so the log grows past the offset where the NEXT segment was opened. Serving that surplus
  # hands out offsets the next segment owns, and since the consume cursor moves to the last offset
  # served plus one, it lands past the next segment's head without ever delivering it. The surplus
  # itself sits at the top of the page, where the cursor never comes back for it. So the read is
  # capped at the sealed edge: records a store holds beyond the sealed length are, by contract, not
  # part of the log, and the fence on the write side is what keeps them from being acknowledged.
  defp read_budget(_view, _range_id, %{length: length} = segment, start, max_records) when is_integer(length) do
    remaining = sealed_end(segment) - start

    # A non-positive remainder means the read starts at or above the sealed edge, which for a segment
    # `locate_segment/3` handed back can only be a zero-length seal reached through
    # `next_segment_above/2` (which steps over a hole without asking `serves?/2`). An ordinary outcome:
    # a split or a failover can close a segment that was registered and never written. Kept as :eof
    # rather than a zero or negative budget, because a read_fun given one would answer with whatever it
    # holds and undo the cap.
    if remaining > 0, do: min(max_records, remaining), else: :eof
  end

  # An active segment is capped at where the range ends in the view. Records produced after the view was
  # taken are read by the next push (a produce wakes it), so the cap loses nothing; what it rules out is
  # reading through a view taken before a seal reached it, which still shows the segment as active and
  # would otherwise read past the sealed edge into the surplus described above.
  defp read_budget(view, range_id, _active_segment, start, max_records) do
    remaining = view_end(view, range_id) - start
    if remaining > 0, do: min(max_records, remaining), else: :eof
  end

  @doc """
  Splits a range: the control plane seals the parent and creates two children. Returns
  `{broker, {:ok, left_id, right_id}}` or a `Metadata` error.

  Metadata only. The caller must FENCE the parent's active segment and record its seal (through
  `active_roll/2` and `record_seal/5`) BEFORE calling, because a segment's sealed length has to be what
  closing it answered: sealing it here, from this frontend's counter, is the guess this design removes.
  Fencing first is also what closes the write half of the split gap, since a node that has not seen the
  split can no longer get a record into the parent once its store is fenced.
  """
  @spec split_range(t(), Metadata.range_id()) :: {t(), term()}
  def split_range(%__MODULE__{} = broker, range_id) do
    case apply_metadata(broker, {:split_range, range_id}) do
      {applied, {:ok, _left, _right} = reply} ->
        {applied, reply}

      {_applied, {:error, _reason} = error} ->
        {broker, error}
    end
  end

  @doc """
  Merges two buddy ranges: the control plane seals both and creates a child. Returns
  `{broker, {:ok, child_id}}` or a `Metadata` error.

  Metadata only, for the same reason as `split_range/2`: the caller fences and records both parents'
  active segments first.
  """
  @spec merge_ranges(t(), Metadata.range_id(), Metadata.range_id()) :: {t(), term()}
  def merge_ranges(%__MODULE__{} = broker, range_id_a, range_id_b) do
    case apply_metadata(broker, {:merge_ranges, range_id_a, range_id_b}) do
      {applied, {:ok, _child} = reply} ->
        {applied, reply}

      {_applied, {:error, _reason} = error} ->
        {broker, error}
    end
  end

  @doc "The ids of a topic's active ranges (those that currently tile the keyspace)."
  @spec active_range_ids(t(), Metadata.topic_name()) :: [Metadata.range_id()]
  def active_range_ids(%__MODULE__{} = broker, topic) do
    broker.dsrsm |> DSRSM.active_ranges_of_topic(topic) |> Enum.map(& &1.id)
  end

  @doc """
  Applies control-plane `:set_segment_replicas` `commands` (from `Malachi.Cluster.SelfHealing`
  healing sealed segments, or `Malachi.Cluster.Failover` moving the replica that holds a sealed
  segment's end to the head of its set). Each command updates the metadata; when it targets a range's
  **active** segment, the broker's active-segment cache is updated too, so the next produce routes to
  the new replica set.
  """
  @spec apply_heal(t(), [Metadata.command()]) :: t()
  def apply_heal(%__MODULE__{} = broker, commands) do
    {broker, _reply} = apply_heal_reply(broker, commands)
    broker
  end

  @doc """
  As `apply_heal/2`, and also answers what the control plane said: `:ok` when every command took, or the
  first error it gave back (a refusal, or a submit that failed). Every command is still applied, so the
  cache ends up exactly as `apply_heal/2` leaves it. A caller that acts on the answer, such as the scrubber
  before it deletes a copy, needs this; the discarded reply of `apply_heal/2` cannot tell it anything.
  """
  @spec apply_heal_reply(t(), [Metadata.command()]) :: {t(), :ok | {:error, term()}}
  def apply_heal_reply(%__MODULE__{} = broker, commands) do
    Enum.reduce(commands, {broker, :ok}, fn command, {broker, reply} ->
      {broker, command_reply} = apply_replica_command(command, broker)
      {broker, first_failure(reply, command_reply)}
    end)
  end

  defp first_failure(:ok, command_reply), do: command_answer(command_reply)
  defp first_failure({:error, _reason} = failure, _command_reply), do: failure

  defp command_answer(:ok), do: :ok
  defp command_answer({:ok, _value}), do: :ok
  defp command_answer({:error, _reason} = error), do: error
  defp command_answer(other), do: {:error, other}

  defp apply_replica_command({:set_segment_replicas, segment_id, replica_set} = command, broker),
    do: set_replicas(command, segment_id, replica_set, broker)

  defp apply_replica_command({:set_segment_replicas, segment_id, replica_set, _expected} = command, broker),
    do: set_replicas(command, segment_id, replica_set, broker)

  # Failover seals an active segment whose primary died (`Malachi.Cluster.Failover`), so the cached
  # entry must go with it: the store refuses an append to a fenced segment, and a broker still holding
  # it in `segments` would keep routing produces at a segment that can no longer take them.
  #
  # The counter is seated from the length the metadata ended up with (not from the command's, which a
  # conflicting re-seal can reject), and any roll this frontend owed for the same segment is cleared.
  # That is how a failover seal performed on another node unblocks a frontend caught mid-roll: without
  # it the frontend keeps re-fencing a segment somebody else already closed. Every seal shape takes this
  # path, the one that declares lost offsets included (`Metadata.sealed_segment_id/1`).
  defp apply_replica_command(command, broker) do
    case Metadata.sealed_segment_id(command) do
      nil -> apply_metadata(broker, command)
      segment_id -> apply_seal_command(segment_id, command, broker)
    end
  end

  defp apply_seal_command(segment_id, command, broker) do
    {broker, reply} = apply_seal(broker, command)
    {range_id, _seq} = segment_id

    broker =
      case DSRSM.get_segment(broker.dsrsm, topic_of_segment(segment_id), segment_id) do
        %{state: :sealed, start_offset: start_offset, length: length} when is_integer(length) ->
          forget_sealed(broker, range_id, segment_id, start_offset + length)

        # The segment is gone or the seal did not land: there is no edge to seat the counter at, so only
        # the cache eviction (which is safe on its own) happens.
        _no_sealed_extent ->
          forget_active_segment(broker, segment_id)
      end

    {broker, reply}
  end

  # A refused command (a compare-and-swap that found the set moved, or a failed submit) left the control plane's
  # replica set as it was, so the cache keeps the set it had: a produce must not route to a head the control
  # plane never recorded.
  defp set_replicas(command, segment_id, replica_set, broker) do
    {broker, reply} = apply_metadata(broker, command)

    if command_answer(reply) == :ok do
      {update_active_replica_set(broker, segment_id, replica_set), reply}
    else
      {broker, reply}
    end
  end

  # Drops the range's cached active segment when the seal targets exactly it. Guarded on the id, so a
  # seal of some older segment of the same range (a late command, a retry) cannot evict the segment
  # that is currently open and take writes down with it.
  defp forget_active_segment(broker, {range_id, _seq} = segment_id) do
    case Map.get(broker.segments, range_id) do
      %{id: ^segment_id} -> %{broker | segments: Map.delete(broker.segments, range_id)}
      _other -> broker
    end
  end

  defp update_active_replica_set(broker, {range_id, _seq} = segment_id, replica_set) do
    case Map.get(broker.segments, range_id) do
      %{id: ^segment_id} = active ->
        %{broker | segments: Map.put(broker.segments, range_id, %{active | replica_set: replica_set})}

      _other ->
        broker
    end
  end

  @doc """
  The fences this broker owes: ranges whose active segment crossed `:segment_max_bytes`, or that the
  retention sweep found older than their topic's `:segment_max_age_ms` (`request_rolls/2`).

  The caller fences each one's primary and hands the answer back through `record_seal/5`. Until it
  does, the range stays writable and the segment simply overshoots its soft threshold.
  """
  @spec due_rolls(t()) :: [roll()]
  def due_rolls(%__MODULE__{rolling: rolling}), do: Map.values(rolling)

  @doc """
  The owed rolls whose fence the caller should send now, marked as sent at `now_ms`: each roll whose fence
  has not been sent yet, and each whose last send is at least `retry_after_ms` old (a fence that went
  unanswered, from a primary that is slow, mute or gone). Pure; the caller sends the fences and hands each
  answer to `record_fence/5`.

  The mark is what keeps a busy range from fanning out a fence per produce while one is in flight, and
  the window is what keeps a lost fence from leaving the roll owed forever.

  A roll is never sealed without its fence. It used to be, from this frontend's counter, and a frontend
  that had not yet seen that seal kept appending to the segment through a primary that knew nothing of it:
  acknowledged records landed above the recorded edge, stored and unreachable.
  """
  @spec fences_to_send(t(), integer(), non_neg_integer()) :: {t(), [roll()]}
  def fences_to_send(%__MODULE__{} = broker, now_ms, retry_after_ms) do
    {broker, due} =
      Enum.reduce(broker.rolling, {broker, []}, fn {range_id, roll}, {acc, due} ->
        if roll.fence_sent_at == nil or now_ms - roll.fence_sent_at >= retry_after_ms do
          sent = %{roll | fence_sent_at: now_ms, fence_sends: roll.fence_sends + 1}
          fencing = Map.put(acc.fencing, range_id, %{segment_id: roll.segment_id, sent_at: now_ms})
          {%{acc | rolling: Map.put(acc.rolling, range_id, sent), fencing: fencing}, [sent | due]}
        else
          {acc, due}
        end
      end)

    {broker, Enum.reverse(due)}
  end

  @doc """
  Records the answer to a produce roll's fence: `end_offset` and `byte_size` are what closing the segment
  answered, so they become its sealed length (`record_seal/5`).

  Applied while the control plane still calls the segment ACTIVE, and applied then even if this frontend
  no longer owes the roll. That second half matters: a produce this frontend sent after the fence is
  refused with `{:sealed, end_offset}`, which clears the roll (`forget_sealed/4`) before the fence's own
  answer arrives, and dropping the answer then would leave the store fenced under a segment the metadata
  still calls active, refusing every write to the range until a heal pass reconciled it. It is safe for the
  same reason it is needed: while the segment is active its range has no successor, so nothing can have
  been written above the end this seats the counter at.

  Once the segment is sealed (a failover, or another frontend's roll, closed it first), its length is not
  this answer's to say, and the roll is only cleared.

  A segment this frontend's view does not hold at all is the control plane's to judge, not the view's: an
  age roll (`request_rolls/2`) is fenced by the sweeping leader, whose cache may never have seen a head
  another frontend opened, and dropping the answer there would leave the store fenced under a segment
  the control plane still calls active. So the seal is sent anyway. It is safe for the reason a retry is:
  the control plane answers an already sealed segment with its own length (`record_seal/5` converges on
  it), and one that is gone (expired by retention) with `:no_such_segment`, which only clears the roll.
  """
  @spec record_fence(t(), roll(), non_neg_integer(), non_neg_integer(), non_neg_integer()) ::
          {t(), :ok | {:error, term()}}
  def record_fence(%__MODULE__{} = broker, roll, end_offset, byte_size, sealed_at) do
    case DSRSM.get_segment(broker.dsrsm, topic_of_segment(roll.segment_id), roll.segment_id) do
      %{state: :active} ->
        record_seal(broker, roll, end_offset, byte_size, sealed_at)

      nil ->
        case record_seal(broker, roll, end_offset, byte_size, sealed_at) do
          {_unchanged, {:error, :no_such_segment}} -> {settle_unrecorded(broker, roll, :no_such_segment), :ok}
          recorded -> recorded
        end

      _sealed ->
        {settle_unrecorded(broker, roll, :already_sealed_here), :ok}
    end
  end

  # The fence landed and no seal is recorded for it here, because this frontend's metadata says there is
  # nothing to record. Right when the metadata is right; when it is behind the control plane's, the store is
  # fenced while the control plane still calls the segment active, which is an orphaned fence, so the case
  # is said rather than cleared in silence.
  defp settle_unrecorded(broker, roll, why) do
    Logger.warning(I18n.t(:roll_fence_unrecorded, segment_id: inspect(roll.segment_id), why: why))
    settle_cleared(broker, roll)
  end

  defp settle_cleared(broker, roll),
    do: broker |> clear_roll(roll.range_id, roll.segment_id) |> clear_fencing(roll.range_id, roll.segment_id)

  @doc """
  Stops awaiting the fence of `roll` after it FAILED. The roll stays owed (`fences_to_send/3` resends it),
  but a produce refused meanwhile is no longer taken for this frontend's own roll overtaking it.
  """
  @spec forget_fence(t(), roll()) :: t()
  def forget_fence(%__MODULE__{} = broker, roll), do: clear_fencing(broker, roll.range_id, roll.segment_id)

  @doc """
  Whether this frontend sent the fence of `segment_id`, the write head of `range_id`, less than `window_ms`
  ago and has not recorded its answer yet.

  A `{:sealed, _}` refusal for that segment is then this frontend's own roll overtaking one of its
  produces: the primary applied the fence (the refusal proves it) and the answer is on its way. The caller
  can hold the produce until that answer opens the successor instead of failing it. The window bounds the
  wait for an answer that was lost.
  """
  @spec awaiting_fence?(t(), Metadata.range_id(), Metadata.segment_id(), integer(), non_neg_integer()) :: boolean()
  def awaiting_fence?(%__MODULE__{fencing: fencing}, range_id, segment_id, now_ms, window_ms) do
    case Map.get(fencing, range_id) do
      %{segment_id: ^segment_id, sent_at: sent_at} -> now_ms - sent_at < window_ms
      _other -> false
    end
  end

  @doc """
  A range of `topic` whose fence this frontend is still waiting on (see `awaiting_fence?/5`), or `nil`: for a
  caller that learns only that a produce to `topic` was refused, not which of its segments refused it. The
  lowest such range, so the answer is deterministic.
  """
  @spec range_awaiting_fence(t(), Metadata.topic_name(), integer(), non_neg_integer()) ::
          Metadata.range_id() | nil
  def range_awaiting_fence(%__MODULE__{fencing: fencing}, topic, now_ms, window_ms) do
    fencing
    |> Enum.filter(fn {range_id, %{sent_at: sent_at}} ->
      topic_of_range(range_id) == topic and now_ms - sent_at < window_ms
    end)
    |> Enum.map(&elem(&1, 0))
    |> Enum.min(fn -> nil end)
  end

  @doc """
  The roll for one range's write head, on demand (a split or a merge retiring the range), or `:none`
  when the range has none. Does not mutate: the caller fences and records in one step, so nothing is
  owed if it never gets that far.

  The head comes from the CONTROL PLANE, and falls back to this frontend's cache only when the metadata
  has nothing to say. Reading it from the cache instead was issue #41: a split is performed on whichever
  node the operator reached, which is usually NOT the node producing to the range, so a fence
  conditional on the caller having written there fences nothing on exactly the node where it matters,
  and reports success. What that leaves behind is not a bounded window: the split seals the RANGE and
  not its segments, and nothing else ever closes an active segment on a sealed range (failover only
  seals segments whose primary is dead, retention and healing only touch sealed ones), so every
  frontend still caching it keeps appending to the parent forever, and a child reads those records
  ahead of its own.
  """
  @spec active_roll(t(), Metadata.range_id()) :: roll() | :none
  def active_roll(%__MODULE__{} = broker, range_id) do
    case registered_active_segment(broker, range_id) || Map.get(broker.segments, range_id) do
      nil -> :none
      active -> roll_of(range_id, active)
    end
  end

  @doc """
  The segment a producer stream on `range_id` appends to, and its primary: the range's active segment,
  opened now (placed and registered) when the range has none, exactly as its first produce would.
  `{:error, :no_such_range}` for a range the metadata does not hold, `{:error, :range_sealed}` for one a
  split or merge retired.
  """
  @spec stream_segment(t(), Metadata.range_id()) ::
          {t(), {:ok, Metadata.segment_id(), term()} | {:error, term()}}
  def stream_segment(%__MODULE__{} = broker, range_id) do
    case DSRSM.get_range(broker.dsrsm, topic_of_range(range_id), range_id) do
      nil ->
        {broker, {:error, :no_such_range}}

      %{state: :sealed} ->
        {broker, {:error, :range_sealed}}

      _active ->
        case ensure_segment(broker, range_id) do
          {:ok, broker, segment} -> {broker, {:ok, segment.id, primary(segment)}}
          {:error, reason} -> {broker, {:error, reason}}
        end
    end
  end

  @doc """
  Where a producer stream bound to `range_id` belongs now: the range's active segment and its primary,
  `:none` while the range has no active segment (its last one sealed and the next is opened by the next
  append), or `{:retired, ranges}` once a split or merge retired it, naming the active ranges that took
  over its keyspace.
  """
  @spec stream_target(t(), Metadata.range_id()) ::
          {:active, Metadata.segment_id(), term()} | :none | {:retired, [Metadata.range_id()]}
  def stream_target(%__MODULE__{} = broker, range_id) do
    topic = topic_of_range(range_id)

    case DSRSM.get_range(broker.dsrsm, topic, range_id) do
      %{state: :active} ->
        case active_segment(broker, range_id) do
          nil -> :none
          segment -> {:active, segment.id, primary(segment)}
        end

      _sealed_or_gone ->
        successors =
          for %{id: id, parents: parents} <- DSRSM.active_ranges_of_topic(broker.dsrsm, topic),
              range_id in parents,
              do: id

        {:retired, Enum.sort_by(successors, &elem(&1, 1))}
    end
  end

  @doc """
  Whether every record's key falls inside `range_id`'s slice of its topic's keyspace. A range that holds
  the whole keyspace (every topic's first one) holds every key, so its records are not hashed, as the
  produce plan does not hash them for a topic with that one range.
  """
  @spec keys_in_range?(t(), Metadata.range_id(), [Record.t()]) :: boolean()
  def keys_in_range?(%__MODULE__{} = broker, range_id, records) do
    topic = topic_of_range(range_id)

    case {DSRSM.get_topic(broker.dsrsm, topic), DSRSM.get_range(broker.dsrsm, topic, range_id)} do
      {%{keyspace_size: size}, %{key_start: 0, key_end: size}} ->
        true

      {%{keyspace_size: size}, %{key_start: key_start, key_end: key_end}} ->
        Enum.all?(records, fn record ->
          position = Keyspace.position_of(record.key, size)
          position >= key_start and position < key_end
        end)

      _unknown ->
        false
    end
  end

  # The segment a range takes appends in as this frontend writes it, or as the control plane has it.
  defp active_segment(broker, range_id),
    do: Map.get(broker.segments, range_id) || registered_active_segment(broker, range_id)

  # The range's write head as the metadata records it. A segment with an empty replica set is skipped
  # rather than returned: there is no primary to fence, and `primary/1` would raise inside the broker
  # loop. Shared with `adopt_active_segment/2` so the fence and the adopt cannot disagree about which
  # segment a range's writes belong to.
  @spec registered_active_segment(t(), Metadata.range_id()) :: map() | nil
  defp registered_active_segment(%__MODULE__{} = broker, range_id) do
    broker.dsrsm
    |> DSRSM.segments_of_range(topic_of_range(range_id), range_id)
    |> Enum.find(&match?(%{state: :active, replica_set: [_ | _]}, &1))
  end

  @doc """
  Records a fenced seal. `end_offset` and `byte_size` are what the fence ANSWERED, so the sealed length
  is a consequence of closing the segment rather than a measurement racing it.

  All or nothing: on `:ok` the metadata command landed, the cached active segment is dropped, the roll
  is cleared, and the range's next offset is SET to exactly `end_offset`; on any other reply the broker
  is returned untouched and the roll stays owed, so the next pass re-fences (idempotent, the same
  numbers) and re-issues the same command.

  Set, not `max`. A batch the fence refused, or one that never reached the primary at all, burned
  reserved offsets, so the local counter can sit ABOVE the fence's end; opening the next segment there
  would be rejected by the tiling rule and the range would wedge. The rewind is invisible to clients,
  because a reader sees only the offsets of records that were stored and every burned offset belonged to
  a produce that returned an error. It is safe precisely because the fence is a latch: after it, nothing
  can land in this segment.

  A `{:already_sealed, existing}` conflict (a roll fence racing a failover seal) converges on the
  winner rather than wedging: this broker adopts `existing` as the length and reports `:ok`.
  """
  @spec record_seal(t(), roll(), non_neg_integer(), Metadata.sizes(), non_neg_integer()) ::
          {t(), :ok | {:error, term()}}
  def record_seal(%__MODULE__{} = broker, roll, end_offset, sizes, sealed_at) do
    segment = recorded_segment(broker, roll)
    start_offset = segment.start_offset

    case apply_seal(broker, Metadata.seal_command(segment, end_offset, sizes, sealed_at)) do
      {applied, :ok} ->
        {settle_roll(applied, roll, end_offset), :ok}

      {applied, {:error, {:already_sealed, existing}}} ->
        {settle_roll(applied, roll, start_offset + existing), :ok}

      {_applied, {:error, _reason} = error} ->
        {broker, error}

      {_applied, other} ->
        {broker, {:error, {:unexpected_seal_reply, other}}}
    end
  end

  # Every seal goes through here. One that says when its messages expire is refused, with the state unchanged, by a
  # control plane not finalized on its version, and then goes in the shape without it: the segment is only never
  # reclaimed by TTL, while a segment left open would stop its range.
  defp apply_seal(broker, command) do
    {applied, reply} = apply_metadata(broker, command)
    narrower = Metadata.without_expiry(command)

    if narrower != nil and MachineVersion.refusal?(reply),
      do: apply_metadata(applied, narrower),
      else: {applied, reply}
  end

  # The control plane's own start offset for the segment, which is what the successor's registration
  # will be checked against. `roll.start_offset` is the fallback for a segment the metadata no longer
  # carries (retention dropped it between the fence and the command).
  # The segment as the control plane recorded it, so the seal carries its format: a batch segment's seal records
  # its stored size beside its logical one, which retention counts (`Malachi.Metadata.seal_command/4`). A segment
  # the cache does not hold is described by the roll, which records no format: the active segment's, or record.
  defp recorded_segment(broker, roll) do
    case DSRSM.get_segment(broker.dsrsm, topic_of_segment(roll.segment_id), roll.segment_id) do
      %{start_offset: _start_offset} = segment ->
        segment

      nil ->
        %{id: roll.segment_id, start_offset: roll.start_offset, format: active_format(broker, roll)}
    end
  end

  defp active_format(broker, roll) do
    case Map.get(broker.segments, roll.range_id) do
      %{id: id} = active when id == roll.segment_id -> segment_format(active)
      _other -> :record
    end
  end

  # Drops the cached segment (guarded on the id, so a late seal cannot evict a newer one), clears the
  # roll and seats the range at the sealed edge.
  defp settle_roll(broker, roll, end_offset) do
    broker
    |> forget_active_segment(roll.segment_id)
    |> clear_roll(roll.range_id, roll.segment_id)
    |> clear_fencing(roll.range_id, roll.segment_id)
    |> put_offset(roll.range_id, end_offset)
  end

  @doc """
  Seats this frontend behind a seal somebody else performed (a `{:sealed, end_offset}` refusal): drops
  the cached active segment for `segment_id`, clears any roll naming it, and moves the range's next
  offset to `end_offset`, so the retry opens or adopts the successor exactly where this segment closed
  instead of racing `:segment_overlap`.

  Guarded on the id, like the seal command's own cache eviction: a refusal naming an older segment must
  not evict the one currently open.
  """
  @spec forget_sealed(t(), Metadata.range_id(), Metadata.segment_id(), non_neg_integer()) :: t()
  def forget_sealed(%__MODULE__{} = broker, range_id, segment_id, end_offset) do
    if names_range_head?(broker, range_id, segment_id) do
      broker
      |> forget_active_segment(segment_id)
      |> clear_roll(range_id, segment_id)
      |> put_offset(range_id, end_offset)
    else
      broker
    end
  end

  @doc """
  Drops cached active segments the control plane has already sealed, seating each range's next offset
  at the sealed edge. Called on every metadata refresh, right after `put_cache/3`.

  Only `apply_heal/2`, on the node running the heal coordinator, used to evict such a segment, so every
  other frontend kept routing produces at a segment the metadata had sealed and only learned otherwise
  when the store refused a batch. This makes the convergence level-triggered on every node instead,
  bounded by the reconcile interval.

  A cached segment the control plane still calls active takes the replica set the control plane holds for
  it. Only the node that applied a replica change (`apply_heal/2`, or a command answered on this loop)
  updated its own cache, so a healing pass that replaced a replica on another node left this frontend
  with the old set: a primary the control plane no longer names, which this node's streams were then
  told to follow (`stream_target/2`) while the routes sent them back here, for as long as the segment
  stayed open.

  An owed roll whose segment is not cached here (an age roll the sweep asked for, `request_rolls/2`) is
  dropped too once the control plane has moved past it: the segment is sealed, or the range's head is
  now a LATER segment (a higher sequence). The sequence grows for as long as the range keeps a segment
  in the control plane: one whose segments retention has all expired lists nothing to seed a frontend's
  counter from, so the next head may start again at 0, and a roll owed for an older sequence is then
  kept until its fence answers (and the control plane says the segment is gone), a later head's sequence
  passes it, or the node restarts. Its fence may never be answered (a primary that died and was
  replaced), and since a range owes one roll at a time, a roll left behind would swallow every later roll
  of the range on this node. A segment the refreshed view does not hold at all, with no later head beside
  it, keeps its roll: that is a head this view has not caught up with (an older head still listed is just
  as behind), the very case the age roll exists for.
  """
  @spec drop_stale_active_segments(t()) :: t()
  def drop_stale_active_segments(%__MODULE__{} = broker) do
    broker =
      Enum.reduce(broker.segments, broker, fn {range_id, active}, acc ->
        case DSRSM.get_segment(acc.dsrsm, topic_of_segment(active.id), active.id) do
          %{state: :sealed, start_offset: start_offset, length: length} when is_integer(length) ->
            forget_sealed(acc, range_id, active.id, start_offset + length)

          %{state: :active, replica_set: [_ | _] = replica_set} ->
            acc |> update_active_replica_set(active.id, replica_set) |> drop_if_range_retired(range_id)

          _unknown ->
            drop_if_range_retired(acc, range_id)
        end
      end)

    Enum.reduce(broker.rolling, broker, fn {range_id, roll}, acc ->
      if superseded_roll?(acc, range_id, roll), do: settle_cleared(acc, roll), else: acc
    end)
  end

  defp superseded_roll?(broker, range_id, roll) do
    case DSRSM.get_segment(broker.dsrsm, topic_of_segment(roll.segment_id), roll.segment_id) do
      %{state: :sealed} -> true
      %{state: :active} -> false
      nil -> later_head?(registered_active_segment(broker, range_id), roll.segment_id)
    end
  end

  defp later_head?(%{id: {_range, head_seq}}, {_range_id, roll_seq}), do: head_seq > roll_seq
  defp later_head?(_no_head, _segment_id), do: false

  # Defence in depth for a fence that never happened: a segment the metadata still calls ACTIVE whose
  # RANGE has been retired by a split or a merge. That state should be unreachable, since the control
  # plane now refuses to retire a range with a write head, but if it is ever reached the segment is
  # never closed by anything (failover only seals segments whose primary is dead, retention and healing
  # only touch sealed ones), so a frontend caching it would append to a range that is already history
  # for as long as it lived. Dropping the cache bounds that to one refresh: the next produce routes to
  # the children, and any attempt to register on the retired range is refused authoritatively.
  #
  # A plain eviction, NOT `forget_sealed/4`: that segment's end is precisely what nobody knows here, and
  # moving the range's offset counter to a guess is the class of mistake the sealed length exists to
  # avoid.
  defp drop_if_range_retired(broker, range_id) do
    case DSRSM.get_range(broker.dsrsm, topic_of_range(range_id), range_id) do
      %{state: :sealed} -> %{broker | segments: Map.delete(broker.segments, range_id)}
      _active_or_unknown -> broker
    end
  end

  # Whether `segment_id` is what this frontend currently treats as the range's write head: the cached
  # active segment, or the segment a pending roll names when the cache is already gone.
  defp names_range_head?(broker, range_id, segment_id) do
    case {Map.get(broker.segments, range_id), Map.get(broker.rolling, range_id)} do
      {%{id: ^segment_id}, _roll} -> true
      {_cached, %{segment_id: ^segment_id}} -> true
      _other -> false
    end
  end

  defp clear_roll(broker, range_id, segment_id) do
    case Map.get(broker.rolling, range_id) do
      %{segment_id: ^segment_id} -> %{broker | rolling: Map.delete(broker.rolling, range_id)}
      _other -> broker
    end
  end

  # Guarded on the id like `clear_roll/3`: an answer for an older segment must not forget a newer fence.
  defp clear_fencing(broker, range_id, segment_id) do
    case Map.get(broker.fencing, range_id) do
      %{segment_id: ^segment_id} -> %{broker | fencing: Map.delete(broker.fencing, range_id)}
      _other -> broker
    end
  end

  # Seats a range's next offset at a sealed edge: every record below it is durable, and none above it is
  # yet, since the next segment starts there.
  defp put_offset(broker, range_id, offset),
    do:
      views_changed(%{
        broker
        | offsets: Map.put(broker.offsets, range_id, offset),
          durable: Map.put(broker.durable, range_id, offset),
          horizon_pending: Map.delete(broker.horizon_pending, range_id)
      })

  @doc """
  The current metadata as one flat view: the union of the sharded vnodes (see
  `Malachi.Cluster.DSRSM.merged_metadata/1`), for whole-cluster consumers like retention and healing.
  """
  @spec metadata(t()) :: Metadata.t()
  def metadata(%__MODULE__{} = broker), do: DSRSM.merged_metadata(broker.dsrsm)

  @doc "The metadata of each vnode as this broker has it, for a caller that compares two moments of it."
  @spec vnodes(t()) :: %{DSRSM.vnode_id() => Metadata.t()}
  def vnodes(%__MODULE__{} = broker), do: broker.dsrsm.vnodes

  @doc """
  Per-topic count of segments whose replica set spans fewer than `min_domains` failure domains
  (`Malachi.Cluster.Placement.domain_violations/3`), keyed by topic. The domains are the ones the topic's segments are
  placed over: the attribute its storage policy sets, else the broker's `spread_by`, and distinct brokers with neither.
  Empty when `min_domains` is unset (nothing to check). This surfaces the HA degradation a `:soft` policy allows (under-diversified placements are kept, not rejected), for
  metrics/alerting.
  """
  @spec domain_violations(t()) :: violations()
  def domain_violations(%__MODULE__{} = broker), do: domain_violations_of(metadata(broker), failure_domains(broker))

  @typedoc "How many segments span too few failure domains, by topic, or why that could not be counted."
  @type violations :: {:ok, %{String.t() => non_neg_integer()}} | {:error, term()}

  @typedoc "What `domain_violations_of/2` counts by."
  @type failure_domains :: %{
          spread_by: String.t() | nil,
          min_domains: pos_integer(),
          broker_attributes: %{Metadata.broker() => map()},
          placement_policy: :soft | :hard,
          policy_fun: (Metadata.policy_name() | nil -> {:ok, Policy.t() | nil} | {:error, term()})
        }

  @doc """
  What a caller needs to compute `domain_violations_of/2` itself, away from the process that holds the broker:
  the placement settings, and how to read a storage policy by name. `nil` when there is nothing to check.
  """
  @spec failure_domains(t()) :: failure_domains() | nil
  def failure_domains(%__MODULE__{min_domains: nil}), do: nil

  def failure_domains(%__MODULE__{} = broker),
    do: Map.take(broker, [:spread_by, :min_domains, :broker_attributes, :placement_policy, :policy_fun])

  @doc """
  The violations of `metadata` by topic, given what `failure_domains/1` answered, or the error when a storage policy a
  topic is bound to could not be read. A placement goes on without the policy; a count made without it would be of
  other domains than the topic's, and could say 0 where there are some.
  """
  @spec domain_violations_of(Metadata.t(), failure_domains() | nil) :: violations()
  def domain_violations_of(%Metadata{}, nil), do: {:ok, %{}}

  def domain_violations_of(%Metadata{} = metadata, %{min_domains: min} = domains) do
    topics = metadata.segments |> Map.keys() |> MapSet.new(&topic_of_segment/1)
    names = Map.new(topics, &{&1, Metadata.topic_policy_name(metadata, &1)})

    with {:ok, opts} <- names |> Map.values() |> Enum.uniq() |> placement_opts_by_policy(domains) do
      {:ok,
       metadata
       |> Placement.domain_violations(min, &opts[names[topic_of_segment(&1)]])
       |> Enum.frequencies_by(&topic_of_segment/1)}
    end
  end

  # One read for each policy, however many topics are bound to it, and none after one that failed.
  defp placement_opts_by_policy(policy_names, domains) do
    Enum.reduce_while(policy_names, {:ok, %{}}, fn name, {:ok, opts} ->
      case domains.policy_fun.(name) do
        {:ok, policy} -> {:cont, {:ok, Map.put(opts, name, Placement.segment_opts(policy, domains))}}
        {:error, _reason} = error -> {:halt, error}
      end
    end)
  end

  @doc """
  Durably records a group member's committed position (`offsets`, per range) for `topic`, taken at
  `generation`, through the control plane (Raft-backed when configured). The control plane refuses it
  whole with `{:error, :stale_generation}` when a range in it was committed at a higher generation (see
  `Malachi.Metadata`'s group fence). Returns `{broker, reply}`.
  """
  @spec commit_offset(t(), Metadata.group(), Metadata.topic_name(), Metadata.offsets(), non_neg_integer()) ::
          {t(), term()}
  def commit_offset(%__MODULE__{} = broker, group, topic, offsets, generation) do
    apply_metadata(broker, {:commit_offset, group, topic, offsets, generation})
  end

  @typedoc """
  A position as a client sent it back (`Malachi.Position`): the range whose read handed it out (its issuer)
  and the position in that range's history.
  """
  @type issued_position :: {Metadata.range_id(), {non_neg_integer(), non_neg_integer()}}

  @doc """
  `commit_offset/5` for positions as clients send them back (`positions`, per range, each with its issuer):
  every one must pass `position_lineage/4` on its range, or the commit is refused whole with `{broker,
  {:error, :invalid_position}}` and nothing goes to the control plane. The control plane is handed the
  bare `{source_index, offset}` positions, the shape `commit_offset/5` has always stored.
  """
  @spec commit_positions(
          t(),
          Metadata.group(),
          Metadata.topic_name(),
          %{Metadata.range_id() => issued_position()},
          non_neg_integer()
        ) :: {t(), term()}
  def commit_positions(%__MODULE__{} = broker, group, topic, positions, generation) do
    if Enum.all?(positions, fn {range_id, {issuer, at}} -> position_lineage(broker, range_id, issuer, at) == :ok end) do
      offsets = Map.new(positions, fn {range_id, {_issuer, at}} -> {range_id, at} end)
      commit_offset(broker, group, topic, offsets, generation)
    else
      {broker, {:error, :invalid_position}}
    end
  end

  @doc """
  Whether a position the read of `issuer` handed out names a place in `range_id`'s history: always when
  `issuer` is the range itself (`consume_start/3` then checks it against the range's end); otherwise when
  both ranges are known, the range's history starts with the issuer's (its `parents` begin with the
  issuer's, then the issuer), its keyspace slice lies inside the issuer's, and the position is in one of
  the sources the two share (`source_index` at most the issuer's own). So a split's child, a merge back
  into exactly the issuer's block and their descendants go on from the issuer's position; a buddy, a
  sibling or an unrelated range does not, nor a position past the issuer's own history.
  `{:error, :invalid_position}` when it does not.
  """
  @spec position_lineage(t(), Metadata.range_id(), Metadata.range_id(), {non_neg_integer(), non_neg_integer()}) ::
          :ok | {:error, :invalid_position}
  def position_lineage(%__MODULE__{}, range_id, range_id, _at), do: :ok

  def position_lineage(%__MODULE__{} = broker, range_id, issuer_id, at) do
    range = DSRSM.get_range(broker.dsrsm, topic_of_range(range_id), range_id)
    issuer = DSRSM.get_range(broker.dsrsm, topic_of_range(issuer_id), issuer_id)
    if descends_at?(range, issuer, at), do: :ok, else: {:error, :invalid_position}
  end

  defp descends_at?(nil, _issuer, _at), do: false
  defp descends_at?(_range, nil, _at), do: false

  defp descends_at?(range, issuer, {index, _offset}) do
    RangeHistory.continues?(range, issuer) and index <= RangeHistory.own_index(issuer) and
      issuer.key_start <= range.key_start and range.key_end <= issuer.key_end
  end

  @doc """
  Opens consumer `group` of `topic` for a group coordinator through the control plane: `{broker, {:ok,
  epoch}}`, the group's next epoch, above every epoch an earlier coordinator of the group was given.
  """
  @spec open_group(t(), Metadata.group(), Metadata.topic_name()) :: {t(), term()}
  def open_group(%__MODULE__{} = broker, group, topic), do: apply_metadata(broker, {:open_group, group, topic})

  @doc """
  Removes a sealed `segment_id` from the control plane (retention), through the control plane
  (Raft-backed when configured). Returns `{broker, reply}` (`:ok`, or a `Metadata` error such as
  `:segment_active`/`:no_such_segment`). `cause` is `:ttl` for one removed because its messages are all past their
  TTL, which the control plane remembers so that no reader is told it lost them.
  """
  @spec delete_segment(t(), Metadata.segment_id(), Retention.cause()) :: {t(), term()}
  def delete_segment(broker, segment_id, cause \\ :retention)

  def delete_segment(%__MODULE__{} = broker, segment_id, :retention),
    do: apply_metadata(broker, {:delete_segment, segment_id})

  def delete_segment(%__MODULE__{} = broker, segment_id, :ttl),
    do: apply_metadata(broker, {:delete_segment, segment_id, :ttl})

  @doc "A consumer group's committed offsets for `topic` (empty if it never committed)."
  @spec committed_offsets(t(), Metadata.group(), Metadata.topic_name()) :: Metadata.offsets()
  def committed_offsets(%__MODULE__{} = broker, group, topic) do
    DSRSM.committed_offsets(broker.dsrsm, group, topic)
  end

  @doc """
  Replaces the broker set new segments are placed on (e.g. refreshed from live membership), so
  freshly opened segments land on currently-alive brokers. Must be non-empty.
  """
  @spec set_brokers(t(), [Metadata.broker()]) :: t()
  def set_brokers(%__MODULE__{} = broker, [_ | _] = brokers), do: %{broker | brokers: brokers}

  @doc """
  The fewest replicas a new active segment may be placed on, or `nil` when there is no floor.

  The replication factor a segment can actually get is `min(replication_factor, cluster_size)`, the
  configured broker count rather than the live view, so a single node with the default factor of 3 has
  an effective factor of 1. From an effective factor of 3 up, a new segment needs the acknowledgement
  quorum of it (2 of 3): a set below that cannot acknowledge a write on a majority of the factor, and the
  next stop of one of its brokers leaves the range with no replica to seal it on. The view a broker
  places by can be briefly wrong (a peer suspected while another one stops), so placing by it alone is
  how such a set is born. Below an effective factor of 3 a smaller set stays allowed, as it always was:
  with 2 brokers the quorum is both of them, and refusing would stop every write while one is down.
  """
  @spec replica_floor(t()) :: pos_integer() | nil
  def replica_floor(%__MODULE__{} = broker),
    do: ReplicaTracker.replica_floor(broker.replication_factor, broker.cluster_size)

  @doc """
  Whether `brokers`, a membership view, is too small for a new active segment (`replica_floor/1`): a
  segment the frontend opens while it holds this view is refused `:insufficient_replicas`.
  """
  @spec below_replica_floor?(t(), [Metadata.broker()]) :: boolean()
  def below_replica_floor?(%__MODULE__{} = broker, brokers) do
    case replica_floor(broker) do
      nil -> false
      floor -> brokers |> Enum.uniq() |> length() < floor
    end
  end

  @doc """
  Replaces the per-broker attributes used for rack/DC-aware placement (refreshed from membership).
  New segments spread over `spread_by` using these; a broker absent here has no attributes.
  """
  @spec set_broker_attributes(t(), %{Metadata.broker() => map()}) :: t()
  def set_broker_attributes(%__MODULE__{} = broker, attributes) when is_map(attributes) do
    %{broker | broker_attributes: attributes}
  end

  @doc """
  Replaces the broker's local metadata cache, e.g. re-seeded from the authoritative ra clusters by a
  periodic refresh, which fills in vnodes not yet ready at boot and picks up writes made through other
  nodes. The ra log is the source of truth, so a refresh only ever moves the cache forward.

  `unreachable` names the vnodes the refresh could not read; those keep whatever view this broker
  already held, because the refresh represents them with an empty `Metadata` and installing it would
  delete live topics from the cache. See `Malachi.Cluster.DSRSM.retain_vnodes/3`.

  It does not publish the logical starts (#198): the read it installs predates the commands this broker
  applied since, so publishing it would take a purge among them back out of the live table, and a reader
  holding a view from before that purge would be served what it removed until the table was published
  again. `replay_journal/2`, which always follows it, publishes once, from the cache with those commands
  applied, so the table never goes back.
  """
  @spec put_cache(t(), DSRSM.t(), [DSRSM.vnode_id()]) :: t()
  def put_cache(%__MODULE__{} = broker, %DSRSM{} = dsrsm, unreachable \\ []) do
    put_dsrsm(broker, DSRSM.retain_vnodes(dsrsm, broker.dsrsm, unreachable))
  end

  @typedoc """
  One command in the journal. A create and a delete of a topic carry which topic it was, by its root range, and the
  opening of a group the epoch the log gave it: the name alone may stand for another topic in the read they are
  replayed over.
  """
  @type journal_entry ::
          Metadata.command()
          | {:created, Metadata.command(), Metadata.range_id()}
          | {:retired, Metadata.topic_name(), root_seq :: non_neg_integer()}
          | {:learned, Metadata.topic_name(), [Metadata.segment_meta()]}
          | {:opened, Metadata.group(), Metadata.topic_name(), epoch :: pos_integer()}

  @doc """
  Turns the command journal on, so `take_journal/1` can report what this broker applied locally.

  Only a broker that re-seeds its cache from somewhere else needs it: with in-memory metadata the local
  cache is the only copy and nothing ever replaces it, so journaling would only grow a list nobody reads.
  """
  @spec journal(t()) :: t()
  def journal(%__MODULE__{} = broker), do: %{broker | journal: broker.journal || []}

  @doc """
  What was applied locally since the last call, **oldest first** (`t:journal_entry/0`), and a broker whose
  journal is empty again. `[]` when journaling is off.

  Taken immediately before `put_cache/3` and handed to `replay_journal/2` immediately after: the value
  a re-seed installs was read before these commands, so installing it alone would undo them.
  """
  @spec take_journal(t()) :: {[journal_entry()], t()}
  def take_journal(%__MODULE__{journal: nil} = broker), do: {[], broker}
  def take_journal(%__MODULE__{} = broker), do: {Enum.reverse(broker.journal), %{broker | journal: []}}

  @doc """
  Re-applies `commands` to the **local cache only**, in order, ignoring whatever each one answers.

  They are already in the Raft log, so this is not a second write: it is how a cache re-seeded from a
  read taken before them ends up agreeing with them again. A command the read already carries answers
  an error (`:segment_exists`, `{:already_sealed, _}`) and leaves the state alone, which is why the replies
  are dropped rather than surfaced. Neither does a create or a delete of a topic the read carries change
  anything: each is replayed only for the topic it was about (`Malachi.Metadata.follow_create/4`,
  `Malachi.Metadata.follow_retire/3`).

  Then publishes the logical starts of the resulting cache (#198), even with no command to replay: it is
  the one publish of a re-seed (`put_cache/3` makes none), done once the cache agrees with every command
  this broker applied, so the live table never holds less than a purge this broker already answered.
  """
  @spec replay_journal(t(), [journal_entry()]) :: t()
  def replay_journal(%__MODULE__{} = broker, []), do: publish_starts(broker)

  def replay_journal(%__MODULE__{} = broker, commands) do
    dsrsm =
      commands
      # against the read itself: a delete among the commands raises the floor of the whole vnode
      |> Enum.reject(&opened_before?(&1, broker.dsrsm))
      |> Enum.reduce(broker.dsrsm, &replay_command/2)

    broker |> put_dsrsm(dsrsm) |> publish_starts()
  end

  # Whether a group was opened of a topic that `read` says was deleted since. A delete leaves the floor of its vnode
  # above every epoch of the topic's groups. A read taken before the group's first opening has a floor below that
  # opening's epoch, and so below every later one's.
  defp opened_before?({:opened, _group, topic, epoch}, read) do
    case DSRSM.vnode_for(read, topic) do
      {:ok, vnode_id} -> epoch <= Map.fetch!(read.vnodes, vnode_id).group_epoch_floor
      {:error, :empty} -> false
    end
  end

  defp opened_before?(_entry, _read), do: false

  defp replay_command(entry, dsrsm) do
    topic = entry_topic(entry)

    case DSRSM.vnode_for(dsrsm, topic) do
      # An empty ring routes nowhere, and a command whose topic no longer routes anywhere has no vnode
      # to be replayed into. Both leave the cache as the read left it.
      {:error, :empty} ->
        dsrsm

      {:ok, _vnode_id} ->
        {dsrsm, _reply} = DSRSM.update_vnode(dsrsm, topic, &replay_apply(&1, entry))
        dsrsm
    end
  end

  defp entry_topic({:created, command, _root_id}), do: Metadata.command_target_topic(command)
  defp entry_topic({:retired, topic, _root_seq}), do: topic
  defp entry_topic({:learned, topic, _segments}), do: topic
  defp entry_topic({:opened, _group, topic, _epoch}), do: topic
  defp entry_topic(command), do: Metadata.command_target_topic(command)

  # `commit_offset` merges per range in the machine, last write winning, which is correct for the Raft log,
  # where the order of application IS the order of truth. A replay inverts that order by construction:
  # the read being replayed onto was taken BEFORE this command, and may already carry a higher position
  # that another node committed meanwhile. Re-applying blind would move the group backwards, which is
  # the duplicate delivery this replay exists to prevent, so the higher of the two wins per range. The
  # fence still holds: a read that already carries a higher generation for one of its ranges refuses the
  # commit, which leaves the read as it was.
  #
  # The cost is narrow and self-correcting: a deliberate backwards seek made inside the same window is
  # held back by one refresh, after which the log's own value (the seek) is what the cache reads.
  defp replay_apply(metadata, {:commit_offset, group, topic, offsets, generation}) do
    merged =
      metadata
      |> Metadata.committed_offsets(group, topic)
      |> Map.take(Map.keys(offsets))
      |> Map.merge(offsets, fn _range_id, read, journaled -> max(read, journaled) end)

    Metadata.apply(metadata, {:commit_offset, group, topic, merged, generation}, System.system_time(:millisecond))
  end

  # A read that knows the group is left as it is: opening it again would hand the cache an epoch the log never gave
  # anyone, and the epoch is only read from the log's own reply. One taken before the group's first opening does not
  # know it, and a cache left that way would let a retention sweep expire what the group has yet to read. Opened there
  # once, its epoch is at most the one the log gave, unless a delete replayed before it raised the floor. A topic the
  # read does not hold is gone, and its groups with it; one that another has replaced is left out before this
  # (`opened_before?/2`).
  defp replay_apply(metadata, {:opened, group, topic, _epoch}) do
    if is_map_key(metadata.topics, topic) and not Metadata.group_known?(metadata, group, topic),
      do: Metadata.apply(metadata, {:open_group, group, topic}, System.system_time(:millisecond)),
      else: {metadata, :ok}
  end

  defp replay_apply(metadata, {:created, command, root_id}),
    do: {Metadata.follow_create(metadata, command, root_id, System.system_time(:millisecond)), :ok}

  defp replay_apply(metadata, {:retired, topic, root_seq}), do: {Metadata.follow_retire(metadata, topic, root_seq), :ok}
  defp replay_apply(metadata, {:learned, _topic, segments}), do: {Metadata.learn_segments(metadata, segments), :ok}

  # A replayed registration stamps this node's clock as its `opened_at`, as the cache did when it first
  # applied it (`Malachi.Cluster.ReplicatedMetadata`); the next re-seed installs the replicated value.
  defp replay_apply(metadata, command), do: Metadata.apply(metadata, command, System.system_time(:millisecond))

  @typedoc "Opaque cursor for `stream_history/5`: `:start`, an internal position, or `:done`."
  @type history_cursor :: :start | {non_neg_integer(), non_neg_integer()} | :done

  @typedoc """
  Opaque per-range consume position for `read_consume/5`: `:start`, or an internal
  `{source_index, source_offset}`. Unlike `history_cursor`, it has no `:done`: the active range is
  tailed, so consumption never terminates.
  """
  @type consume_cursor :: :start | {non_neg_integer(), non_neg_integer()}

  @doc """
  Streams one bounded page of a range's **cross-epoch** history: records its sealed ancestors
  hold for this range's keyspace slice (oldest first, in happens-before order), then the range's
  own records. The lineage comes from the control plane (`Metadata` `parents`); ancestor records
  are filtered to the range's slice via `Keyspace`, and segments are read through `read_fun`.

  Returns `{:ok, records, next_cursor}`; call again with `next_cursor` until it is `:done`. A page
  may be empty while `next_cursor` is not `:done`. `{:error, :no_such_range}` if the range is
  unknown.
  """
  @spec stream_history(t(), Metadata.range_id(), history_cursor(), pos_integer(), read_fun()) ::
          {:ok, [Record.t()], history_cursor()} | {:error, term()}
  def stream_history(broker, range_id, cursor, max_records, read_fun)

  def stream_history(%__MODULE__{}, _range_id, :done, _max_records, _read_fun), do: {:ok, [], :done}

  def stream_history(%__MODULE__{} = broker, range_id, cursor, max_records, read_fun)
      when is_integer(max_records) and max_records > 0 do
    case DSRSM.get_range(broker.dsrsm, topic_of_range(range_id), range_id) do
      nil ->
        {:error, :no_such_range}

      range ->
        sources = history_sources(range_id, range)
        {source_index, source_offset} = RangeHistory.normalize(cursor)
        view = ReadView.new(broker, [range_id])
        read_history_page(view, sources, source_index, source_offset, max_records, read_fun)
    end
  end

  @doc """
  Convenience that pages `stream_history/5` to the end and returns every record as one ordered
  list. Loads the whole history into memory, for bounded/administrative use.
  """
  @spec read_history(t(), Metadata.range_id(), read_fun()) ::
          {:ok, [Record.t()]} | {:error, term()}
  def read_history(%__MODULE__{} = broker, range_id, read_fun) do
    drain_history(broker, range_id, :start, [], read_fun)
  end

  @doc """
  Reads up to `max_records` of `range_id`'s **cross-epoch** stream for live consumption: first the
  records its sealed ancestors hold for this range's keyspace slice (oldest first, in
  happens-before order), then the range's own records, and it **tails** the active range. Unlike
  `stream_history/5`, the self source never terminates: when the range is caught up it returns an
  empty page whose cursor stays on the self source, so records produced later are delivered on a
  later call. This is what lets a consumer drain a range's full history across splits/merges (the
  pre-split records live in the now-sealed parent's segments) without ever seeing partition/offset.

  Returns `{:ok, records, next_cursor, skips}` (call again with `next_cursor`), `{:error,
  :no_such_range}` if the range is unknown, or `{:error, :metadata_unavailable}` while the range waits
  for a recovery that learns its end (`seed_unrecovered_range/3`).

  `skips` lists every stretch of history this page moved the cursor past because it was no longer
  stored (see `Malachi.Broker.Skip`), oldest first, and is empty on an ordinary page. The page still
  steps over missing data exactly as before, so a consumer is never wedged on a hole; the list is what
  lets the layers above say so. A skip is reported only when the cursor this call returns has moved
  past it: a page that stepped over a hole and then read nothing leaves the cursor where it was, and the
  page that finally delivers reports it.

  Records whose TTL has passed are left out (`read_consume_page/5`), so an empty page whose cursor moved is not the
  end of anything: only one that leaves the cursor where it was has caught up.
  """
  @spec read_consume(t(), Metadata.range_id(), consume_cursor(), pos_integer(), read_fun()) ::
          {:ok, [Record.t()], consume_cursor(), [Skip.t()]} | {:error, term()}
  def read_consume(%__MODULE__{} = broker, range_id, cursor, max_records, read_fun)
      when is_integer(max_records) and max_records > 0 do
    read_consume_view(ReadView.new(broker, [range_id]), range_id, cursor, max_records, read_fun)
  end

  @doc """
  `read_consume/5` through a `Malachi.Broker.ReadView` instead of the broker: the same read, run by
  whoever holds the view. The view must hold `range_id` (`ReadView.new/2` with it among the ranges).
  """
  @spec read_consume_view(ReadView.t(), Metadata.range_id(), consume_cursor(), pos_integer(), read_fun()) ::
          {:ok, [Record.t()], consume_cursor(), [Skip.t()]} | {:error, term()}
  def read_consume_view(%ReadView{} = view, range_id, cursor, max_records, read_fun) do
    with {:ok, positioned, next, skips} <- read_consume_positioned(view, range_id, cursor, max_records, read_fun) do
      {:ok, Enum.map(positioned, &elem(&1, 1)), next, skips}
    end
  end

  @doc """
  `read_consume_view/5` with each record's position beside it, `{source_index, offset}` in the range's
  history (the position a consumer that read it acknowledges, see `Malachi.Wire`).
  """
  @spec read_consume_positioned(ReadView.t(), Metadata.range_id(), consume_cursor(), pos_integer(), read_fun()) ::
          {:ok, [{Metadata.position(), Record.t()}], consume_cursor(), [Skip.t()]} | {:error, term()}
  def read_consume_positioned(%ReadView{} = view, range_id, cursor, max_records, read_fun) do
    with {:ok, page} <- read_consume_page(view, range_id, cursor, max_records, read_fun),
         do: {:ok, page.records, page.next, page.skips}
  end

  @typedoc """
  A page `read_consume_page/5` read: its records with their positions, where the next page starts, what it skipped,
  and

    * `more?` - whether the view may still hold records past `next`. A page with none can have stopped only because it
      had walked over enough expired ones; the reader goes on from `next` instead of waiting for a produce.
    * `dropped` - the expired records it left out, newest first, as `{position, how_many}` from that position on.
  """
  @type consume_page :: %{
          records: [{Metadata.position(), Record.t()}],
          next: consume_cursor(),
          skips: [Skip.t()],
          more?: boolean(),
          dropped: [{Metadata.position(), pos_integer()}]
        }

  @doc """
  The page behind `read_consume_positioned/5`.

  A record whose TTL has passed (`Malachi.Log.Expiry`, by the clock of the view) is left out and the page goes on past
  it. A sealed segment whose records have all expired is passed without being read, and one with no TTL in it is not
  looked at. From the first expired record on, a call stops once it has walked over ten times `max_records` records (at
  least #{@scan_records}) or #{div(@scan_bytes, 1_048_576)} MiB, and it passes at most #{@scan_segments} whole segments,
  so a long expired stretch costs several short pages, with `next` moved, rather than one long read.

  Both limits are looked at between reads of a copy, so the last read can pass them. One read asks for up to
  #{@scan_chunk} records (or `max_records`, when that is more), fewer when records of the size met so far would pass
  the byte limit: large records right after small expired ones are read, and mostly dropped, past it.
  """
  @spec read_consume_page(ReadView.t(), Metadata.range_id(), consume_cursor(), pos_integer(), read_fun()) ::
          {:ok, consume_page()} | {:error, term()}
  def read_consume_page(%ReadView{} = view, range_id, cursor, max_records, read_fun)
      when is_integer(max_records) and max_records > 0 do
    range = ReadView.range(view, range_id)

    cond do
      is_nil(range) ->
        {:error, :no_such_range}

      ReadView.unrecovered?(view, range_id) or ReadView.horizon_pending?(view, range_id) ->
        {:error, :metadata_unavailable}

      true ->
        {index, offset} = RangeHistory.normalize(cursor)

        page = %{
          view: view,
          range_id: range_id,
          sources: history_sources(range_id, range),
          max_records: max_records,
          read_fun: read_fun,
          origin: cursor_origin(cursor),
          now_ms: ReadView.now_ms(view)
        }

        read = %{acc: [], count: 0, skips: [], dropped: [], chunk: max_records, walked: nil, passed: 0}
        consume_page(page, index, offset, read)
    end
  end

  @doc """
  `page` of `range_id` cut to its first `keep` records: it ends right after the last one kept, and says only what the
  reader passed on the way there. The rest is the next page's to say.
  """
  @spec cut_consume_page(ReadView.t(), Metadata.range_id(), consume_page(), pos_integer()) :: consume_page()
  def cut_consume_page(%ReadView{} = view, range_id, page, keep) do
    records = Enum.take(page.records, keep)
    {{index, offset} = last, _record} = List.last(records)
    sources = view |> ReadView.range(range_id) |> RangeHistory.sources()
    source_index = fn skip -> Enum.find_index(sources, &(&1 == skip.source_range_id)) end

    %{
      records: records,
      next: {index, offset + 1},
      skips: Enum.filter(page.skips, &({source_index.(&1), &1.from} < last)),
      more?: true,
      dropped: Enum.filter(page.dropped, fn {position, _count} -> position < last end)
    }
  end

  @typedoc """
  A page of one physical range for a record search (`read_source/5`, `read_source_before/5`): its records in
  reading order, where the range now stands, the stretches the read stepped over because they are no longer
  served, and what the read says of the range's end. `:caught_up` is an active range read to its end, which
  records produced later extend; `:end` is a retired range read to its sealed end, or a backward read that
  reached the range's first served offset.
  """
  @type source_page :: %{
          records: [Record.t()],
          next: non_neg_integer(),
          skips: [Skip.t()],
          status: :more | :caught_up | :end
        }

  @doc """
  A page of `range_id`'s own records from `offset` forwards, through `view`, for a record search: one
  physical range, with no keyspace filter and no step into another range, unlike a consume read
  (`read_consume_positioned/5`), which goes on reading its ancestors until its page is full, with no bound
  on bytes when most of an ancestor belongs to a sibling.

  The read is clamped to what the range still serves (its oldest segment and its logical start), and every
  stretch it steps over for that, for a segment missing between two, or for a stretch declared lost when
  its segment sealed (cause `:lost`), is a skip. A retired range ends at
  its sealed end, which a read reaches with or without records, never on an empty page: an empty page
  below the sealed end is a copy that could not serve it, and fails the read. An active range is caught up
  at the end of `view`, its durable end when the view is a consume view.
  """
  @spec read_source(ReadView.t(), Metadata.range_id(), non_neg_integer(), pos_integer(), read_fun()) ::
          {:ok, source_page()} | {:error, term()}
  def read_source(%ReadView{} = view, range_id, offset, max_records, read_fun)
      when is_integer(offset) and offset >= 0 and is_integer(max_records) and max_records > 0 do
    with {:ok, range} <- source_range(view, range_id) do
      page = %{range_id: range_id, origin: :cursor}
      stored = clamp_to_stored(view, range_id, offset)
      gone = gone(view, range_id)
      range_end = source_end(view, range_id, range)

      case locate_source(view, range_id, stored) do
        # The stretch holding `stored` was declared lost when its segment sealed: the page steps over exactly
        # that stretch and says so, as a consume read does, and the next page reads the records past it.
        {:lost, past, bound} ->
          skips =
            []
            |> add_step_skips(page, range_id, :self, offset, stored, gone)
            |> add_skip(page, range_id, :self, stored, past - stored, :lost, bound)
            |> Enum.reverse()

          {:ok, %{records: [], next: past, skips: skips, status: source_status(range, past, range_end)}}

        {:ok, segment} ->
          start = max(stored, segment.start_offset)
          skips = [] |> add_step_skips(page, range_id, :self, offset, start, gone) |> Enum.reverse()
          read_source_segment(view, range, segment, start, max_records, read_fun, range_end, skips)

        :eof ->
          # Nothing at or past the floor: the range is read to its end. A retired range whose tail is gone
          # owed what lies between the floor and its end, as a consume read reports it.
          to = if range.state == :active, do: stored, else: max(stored, range_end)
          skips = [] |> add_step_skips(page, range_id, :self, offset, to, gone) |> Enum.reverse()
          {:ok, %{records: [], next: to, skips: skips, status: source_status(range, to, range_end)}}
      end
    end
  end

  defp read_source_segment(view, range, segment, start, max_records, read_fun, range_end, skips) do
    case read_budget(view, range.id, segment, start, max_records) do
      :eof ->
        {:ok, %{records: [], next: start, skips: skips, status: source_status(range, start, range_end)}}

      budget ->
        case read_segment(segment, start, budget, read_fun) do
          {:ok, [_ | _] = records} ->
            next = last_offset(records, start) + 1
            {:ok, %{records: records, next: next, skips: skips, status: source_status(range, next, range_end)}}

          {:ok, []} when is_integer(segment.length) ->
            {:error, :sealed_segment_unreadable}

          {:error, _reason} = error ->
            error

          # The active segment answered nothing: what lies above `start` is not durable yet.
          _eof_or_empty ->
            {:ok, %{records: [], next: start, skips: skips, status: :caught_up}}
        end
    end
  end

  @doc """
  A page of `range_id`'s own records just below `before`, newest first, through `view`: what a backward
  record search reads. The page lies inside one segment, so `next` is where it began, and the next page
  ends there. It reaches `:end` at the first offset the range still serves. A segment missing between two,
  and a stretch declared lost when its segment sealed, are stepped over downwards and reported as skips
  (the second with cause `:lost`), and a page never spans one; the part of the range retention or a purge removed below
  its first served offset is where a backward search stops, and is not a skip.
  """
  @spec read_source_before(ReadView.t(), Metadata.range_id(), non_neg_integer(), pos_integer(), read_fun()) ::
          {:ok, source_page()} | {:error, term()}
  def read_source_before(%ReadView{} = view, range_id, before, max_records, read_fun)
      when is_integer(before) and before >= 0 and is_integer(max_records) and max_records > 0 do
    with {:ok, range} <- source_range(view, range_id) do
      floor = earliest_offset(view, range_id)
      top = min(before, source_end(view, range_id, range))

      if top <= floor do
        {:ok, %{records: [], next: min(before, floor), skips: [], status: :end}}
      else
        segments = ReadView.segments(view, range_id)
        read_source_below(range, segments, floor, top, max_records, read_fun)
      end
    end
  end

  defp read_source_below(range, segments, floor, top, max_records, read_fun) do
    case Enum.find(segments, &(&1.start_offset < top and serves?(&1, top - 1))) do
      nil ->
        step_down_hole(range, segments, floor, top)

      segment ->
        case lost_holding(segment, top - 1) do
          nil -> read_segment_below(segment, floor, top, max_records, read_fun)
          {from, _count, bound} -> step_down_lost(range, floor, top, from, bound)
        end
    end
  end

  # The stretch of `segment` declared lost that holds `offset`, if one does.
  defp lost_holding(segment, offset) do
    Enum.find(Metadata.lost(segment), fn {from, count, _bound} -> offset >= from and offset < from + count end)
  end

  # `top - 1` lies in a stretch declared lost when its segment sealed: step down to where that stretch begins
  # (or the floor, if retention reached into it) and say so, as a forward read does.
  defp step_down_lost(range, floor, top, from, bound) do
    to = max(from, floor)
    skips = add_skip([], %{range_id: range.id, origin: :cursor}, range.id, :self, to, top - to, :lost, bound)
    {:ok, %{records: [], next: to, skips: skips, status: below_status(to, floor)}}
  end

  # `top - 1` lies in a hole: step down to the end of the nearest segment below it. There is one: `top` is
  # above the floor, so some segment starts below `top`, and one that does not serve `top - 1` is sealed (an
  # active segment serves everything from its start).
  defp step_down_hole(range, segments, floor, top) do
    below =
      segments
      |> Enum.filter(&(&1.start_offset < top and is_integer(&1.length)))
      |> Enum.map(&sealed_end/1)
      |> Enum.max()

    to = max(below, floor)
    page = %{range_id: range.id, origin: :cursor}
    skips = add_gone_skips([], page, range.id, :self, to, top, Metadata.ttl_span(range))
    {:ok, %{records: [], next: to, skips: skips, status: below_status(to, floor)}}
  end

  # The page never reaches below a stretch declared lost under `top`: a read from inside one finds nothing,
  # and the records below it are the next page's, which steps over the stretch first.
  defp read_segment_below(segment, floor, top, max_records, read_fun) do
    start = Enum.max([floor, segment.start_offset, top - max_records, lost_end_below(segment, top)])
    sealed? = is_integer(segment.length)

    case read_span(segment, start, top, read_fun, []) do
      {:ok, []} when sealed? ->
        {:error, :sealed_segment_unreadable}

      {:ok, records} ->
        {:ok, %{records: records, next: start, skips: [], status: below_status(start, floor)}}

      {:error, _reason} = error ->
        error
    end
  end

  defp lost_end_below(segment, top) do
    segment
    |> Metadata.lost()
    |> Enum.map(fn {from, count, _bound} -> from + count end)
    |> Enum.filter(&(&1 <= top))
    |> Enum.max(fn -> 0 end)
  end

  # Every stored record of `[from, top)`, newest first. A copy answers from the one file of its log that
  # holds `from` and stops at that file's end, so a page that spans a file boundary comes back short: the
  # read goes on from past the last record until it reaches `top` or the copy has nothing more. A page
  # handed back with `next` at its start must hold everything above it, or what it left out is never read.
  defp read_span(_segment, from, top, _read_fun, acc) when from >= top, do: {:ok, acc}

  defp read_span(segment, from, top, read_fun, acc) do
    case read_segment(segment, from, top - from, read_fun) do
      {:ok, records} ->
        case Enum.filter(records, &(&1.offset < top)) do
          [] -> {:ok, acc}
          kept -> read_span(segment, List.last(kept).offset + 1, top, read_fun, Enum.reverse(kept, acc))
        end

      :eof ->
        {:ok, acc}

      {:error, _reason} = error ->
        error
    end
  end

  defp below_status(at, floor) when at <= floor, do: :end
  defp below_status(_at, _floor), do: :more

  defp source_range(view, range_id) do
    cond do
      ReadView.range(view, range_id) == nil ->
        {:error, :no_such_range}

      ReadView.unrecovered?(view, range_id) or ReadView.horizon_pending?(view, range_id) ->
        {:error, :metadata_unavailable}

      true ->
        {:ok, ReadView.range(view, range_id)}
    end
  end

  # Where a range's records end: the view's end for it, and for a retired range at least its sealed end,
  # which the control plane recorded when it sealed the range.
  defp source_end(view, range_id, %{state: :active}), do: view_end(view, range_id)

  defp source_end(view, range_id, _retired) do
    sealed =
      view
      |> ReadView.segments(range_id)
      |> Enum.filter(&is_integer(&1.length))
      |> Enum.map(&sealed_end/1)
      |> Enum.max(fn -> 0 end)

    max(view_end(view, range_id), sealed)
  end

  defp source_status(%{state: :active}, next, range_end) when next >= range_end, do: :caught_up
  defp source_status(_retired, next, range_end) when next >= range_end, do: :end
  defp source_status(_range, _next, _range_end), do: :more

  @doc """
  Where a consumer of `range_id` starts, as a position in the range's history: `:earliest` its first
  source's start (a read clamps it to what retention left), `:latest` the end of the range's own durable
  records (`durable_end/2`), `{:position, position}` that position when it names one of the range's
  sources and does not lie past the range's end as this frontend knows it, `{:position, issuer, position}`
  a position the read of range `issuer` handed out, which must pass `position_lineage/4` first and is then
  held to the rules of `{:position, position}`, and `{:committed, group}` the group's checkpoint for the
  range, held to the same rules as a position, or the start when the group has none.
  `{:error, :invalid_position}` for a position (or a checkpoint) past the range's sources or its end, or
  one whose issuer's history the range does not extend; `{:error, :metadata_unavailable}` for one on the
  range's own records while its end is not known yet (a recovery could not learn it).
  """
  @spec consume_start(t(), Metadata.range_id(), term()) ::
          {:ok, {non_neg_integer(), non_neg_integer()}}
          | {:error, :no_such_range | :invalid_position | :metadata_unavailable}
  def consume_start(%__MODULE__{} = broker, range_id, start) do
    topic = topic_of_range(range_id)

    case DSRSM.get_range(broker.dsrsm, topic, range_id) do
      nil ->
        {:error, :no_such_range}

      range ->
        own = RangeHistory.own_index(range)

        case start do
          :earliest ->
            {:ok, {0, 0}}

          # the latest a reader can start at is the horizon, which a range waiting for one does not know yet
          :latest ->
            if horizon_pending?(broker, range_id),
              do: {:error, :metadata_unavailable},
              else: {:ok, {own, durable_end(broker, range_id)}}

          {:position, {index, offset}} when index < own ->
            {:ok, {index, offset}}

          {:position, {^own, offset}} ->
            own_position(broker, range_id, own, offset)

          {:position, _past_the_sources} ->
            {:error, :invalid_position}

          {:position, issuer, at} ->
            issued_start(broker, range_id, issuer, at)

          {:committed, group} ->
            committed_start(broker, group, topic, range_id)
        end
    end
  end

  @doc """
  Whether a reader of `range_id` at `position` has records to read now: one still in an ancestor always
  has (an ancestor is sealed, so it reads to its end), one on the range's own records has when the range
  ends past its offset. A range the control plane does not know has none.
  """
  @spec consume_ready?(t(), Metadata.range_id(), {non_neg_integer(), non_neg_integer()}) :: boolean()
  def consume_ready?(%__MODULE__{} = broker, range_id, position) do
    case own_source(broker, range_id) do
      nil -> false
      own -> ready_at?(position, own, durable_end(broker, range_id))
    end
  end

  @doc """
  `consume_ready?/3` from what it needs: the index of the range's own records in its history
  (`own_source/2`) and its `durable_end/2`, so a caller checking many positions on one range computes them once.
  """
  @spec ready_at?({non_neg_integer(), non_neg_integer()}, non_neg_integer(), non_neg_integer()) :: boolean()
  def ready_at?({index, offset}, own, durable_end), do: index < own or offset < durable_end

  @doc "The index of `range_id`'s own records in its history (the number of its ancestors), nil when unknown."
  @spec own_source(t(), Metadata.range_id()) :: non_neg_integer() | nil
  def own_source(%__MODULE__{} = broker, range_id) do
    case DSRSM.get_range(broker.dsrsm, topic_of_range(range_id), range_id) do
      nil -> nil
      range -> RangeHistory.own_index(range)
    end
  end

  @doc "Whether the control plane knows `range_id`, active or retired."
  @spec range_known?(t(), Metadata.range_id()) :: boolean()
  def range_known?(%__MODULE__{} = broker, range_id),
    do: DSRSM.get_range(broker.dsrsm, topic_of_range(range_id), range_id) != nil

  @doc "Where `range_id` ends on this frontend: the offset its next record takes, 0 before it knows one."
  @spec range_end(t(), Metadata.range_id()) :: non_neg_integer()
  def range_end(%__MODULE__{} = broker, range_id), do: next_offset(broker, range_id)

  # A position on the range's own records is valid up to the range's end as this frontend knows it (what it
  # planned, what a recovery learned, or where its last sealed segment ends), so a cursor handed out before a
  # restart is still taken. A read from it waits for the durable horizon to reach it (`durable_end/2`): it
  # never serves the records in between before a quorum holds them. A range whose end a recovery could not
  # learn yet answers `:metadata_unavailable`, which a client retries, rather than a refusal it cannot tell
  # from a bad cursor. A stream already open at a position a later seal falls below is not checked again:
  # the broker never hands out a position past the durable horizon, so only a client's own made-up cursor
  # can be there.
  defp own_position(broker, range_id, own, offset) do
    cond do
      unrecovered?(broker, range_id) -> {:error, :metadata_unavailable}
      offset <= known_end(broker, range_id) -> {:ok, {own, offset}}
      true -> {:error, :invalid_position}
    end
  end

  # A checkpoint is a position a member sent (`Malachi.Wire` 34), or one the retired data keys committed
  # before them and a log still holds, so it is checked as one: a checkpoint past the range's history must
  # not start a reader where it reads nothing forever.
  defp issued_start(broker, range_id, issuer, at) do
    with :ok <- position_lineage(broker, range_id, issuer, at), do: consume_start(broker, range_id, {:position, at})
  end

  defp committed_start(broker, group, topic, range_id) do
    case Map.get(committed_offsets(broker, group, topic), range_id, :start) do
      :start -> {:ok, {0, 0}}
      position -> consume_start(broker, range_id, {:position, position})
    end
  end

  @doc """
  How many records `range_id` still holds past `position`, as `view` sees it, none below a source's
  logical start (#198), which no reader is served: exact on the range's own records, and an upper bound while `position` is in an ancestor, whose records are counted whole although
  only the range's slice of them is read.
  """
  @spec consume_backlog(ReadView.t(), Metadata.range_id(), {non_neg_integer(), non_neg_integer()}) ::
          non_neg_integer()
  def consume_backlog(%ReadView{} = view, range_id, {index, offset}) do
    case ReadView.range(view, range_id) do
      nil ->
        0

      range ->
        range
        |> RangeHistory.sources()
        |> Enum.with_index()
        |> Enum.drop(index)
        |> Enum.map(fn
          {source_id, ^index} -> unread_in(view, source_id, max(offset, ReadView.logical_start(view, source_id)))
          {source_id, _later} -> unread_in(view, source_id, ReadView.logical_start(view, source_id))
        end)
        |> Enum.sum()
    end
  end

  # The offsets of `source_id` from `from` to its end that a reader will still be served: the stretches its
  # sealed segments declared lost are never read, so they are not backlog.
  defp unread_in(view, source_id, from) do
    to = view_end(view, source_id)

    lost =
      view
      |> ReadView.segments(source_id)
      |> Enum.reduce(0, fn segment, acc -> acc + Holes.lost_between(from, to, Metadata.lost(segment)) end)

    max(to - from - lost, 0)
  end

  # --- routing & replication ---

  defp route_and_replicate(broker, topic, topic_meta, records, replicate_fun) do
    active_ranges = DSRSM.active_ranges_of_topic(broker.dsrsm, topic)

    case group_by_owning_range(records, active_ranges, topic_meta.keyspace_size) do
      {:error, _reason} = error -> {broker, error}
      {:ok, grouped} -> replicate_groups(broker, grouped, replicate_fun)
    end
  end

  # Groups records by the active range that owns each key, or errors if any key is uncovered.
  #
  # Fast path: a topic with exactly ONE active range covering the whole keyspace (every topic starts
  # this way, and it is the dominant shape under load) needs no per-record work at all: every key lands
  # in that range, so the hash + linear range scan + map update per record are skipped. Under a
  # produce-heavy profile that per-record routing was about a third of the broker's CPU (eprof:
  # owning_range_id, Keyspace.position_of, find_value). The group's records are stored reversed, the
  # same shape the scanning path builds and the callers re-reverse.
  # An empty produce groups to nothing (and so places nothing), on every path.
  defp group_by_owning_range([], _active_ranges, _keyspace_size), do: {:ok, %{}}

  defp group_by_owning_range(records, [range] = active_ranges, keyspace_size) do
    if range.key_start == 0 and range.key_end == keyspace_size do
      {:ok, %{range.id => Enum.reverse(records)}}
    else
      scan_by_owning_range(records, active_ranges, keyspace_size)
    end
  end

  defp group_by_owning_range(records, active_ranges, keyspace_size) do
    scan_by_owning_range(records, active_ranges, keyspace_size)
  end

  # The linear per-record range scan below is DELIBERATE, not an oversight. Measured (compiled):
  # 33/48/56/72/105 ns per record for 1/2/4/8/16 active ranges, under 1 percent of one core at the
  # current peak rates, and the single-range fast path above already skips it for the dominant shape.
  # An O(1) buddy-block router was prototyped (a `{block_size, block_start} => range_id` map probed
  # once per distinct block size; buddy partitions have few sizes) and measured 67.5 ns per record:
  # it only beats the scan from R >= 16 active ranges. Revisit if split-heavy topics ever run with
  # R >= 16 under high produce load; until then the scan is simpler and just as fast.
  defp scan_by_owning_range(records, active_ranges, keyspace_size) do
    Enum.reduce_while(records, {:ok, %{}}, fn record, {:ok, groups} ->
      case owning_range_id(active_ranges, keyspace_size, record.key) do
        nil -> {:halt, {:error, {:unroutable, record.key}}}
        range_id -> {:cont, {:ok, Map.update(groups, range_id, [record], &[record | &1])}}
      end
    end)
  end

  defp owning_range_id(active_ranges, keyspace_size, key) do
    position = Keyspace.position_of(key, keyspace_size)

    Enum.find_value(active_ranges, fn range ->
      if Keyspace.within?(position, range.key_start, range.key_end), do: range.id
    end)
  end

  defp replicate_groups(broker, grouped, replicate_fun) do
    result =
      Enum.reduce_while(grouped, {broker, %{}}, fn {range_id, reversed_records}, {broker, placements} ->
        records = Enum.reverse(reversed_records)
        replicate_group(broker, range_id, records, placements, replicate_fun)
      end)

    case result do
      {:error, reason, broker} -> {broker, {:error, reason}}
      {broker, placements} -> {broker, {:ok, placements}}
    end
  end

  defp replicate_group(broker, range_id, records, placements, replicate_fun) do
    case ensure_segment(broker, range_id) do
      # Opening the segment (its register_segment command) failed, abort this group, keeping the
      # pre-open broker (no phantom segment); a retry re-places.
      {:error, reason} ->
        {:halt, {:error, reason, broker}}

      {:ok, opened, segment} ->
        replicate_to_segment(broker, opened, segment, range_id, records, placements, replicate_fun)
    end
  end

  defp replicate_to_segment(broker, opened, segment, range_id, records, placements, replicate_fun) do
    count = length(records)

    case replicate_fun.(
           primary(segment),
           segment.id,
           segment.replica_set,
           segment.start_offset,
           records,
           segment_format(segment)
         ) do
      # The primary serializes appends and assigns the REAL offsets (the NorthGuard invariant), so the
      # counter follows its answer rather than a local reservation. A matching answer and an interleaved
      # one were always the same case: adopting an answer that agrees is a no-op.
      {:ok, actual} ->
        committed =
          opened
          |> adopt_offsets(range_id, segment.id, actual)
          |> tally_bytes(range_id, batch_bytes(records))

        {:cont, {committed, Map.put(placements, range_id, {actual - count + 1, actual})}}

      # The write head moved under us (another frontend, or a failover, closed this segment). Seat this
      # frontend at the fenced end so the retry opens the successor instead of racing :segment_overlap.
      {:error, {:sealed, end_offset}} ->
        {:halt, {:error, {:sealed, end_offset}, forget_sealed(broker, range_id, segment.id, end_offset)}}

      # On failure, discard the just-opened segment by returning the pre-open broker (immutable
      # value = free rollback), so a failed produce leaves no phantom segment and a retry re-places.
      {:error, reason} ->
        {:halt, {:error, reason, broker}}
    end
  end

  # --- segment lifecycle (logical spans over per-segment replicated storage) ---

  defp ensure_segment(broker, range_id) do
    case Map.fetch(broker.segments, range_id) do
      {:ok, segment} ->
        {:ok, broker, segment}

      :error ->
        # Another frontend may have already registered this range's active segment in the shared
        # metadata: adopt it instead of racing a duplicate registration (which the metadata rejects
        # with :segment_exists, and which used to fail every produce from the losing frontends).
        case adopt_active_segment(broker, range_id) do
          {:ok, broker, segment} ->
            {:ok, broker, segment}

          :none ->
            case open_segment(broker, range_id, next_offset(broker, range_id)) do
              {:ok, broker} -> {:ok, broker, Map.fetch!(broker.segments, range_id)}
              {:error, reason} -> {:error, reason}
            end
        end
    end
  end

  # Adopts the range's active segment from the (shared) metadata into the local cache: id, replica set
  # and start offset come from the registrant; the byte tally restarts at zero (it only steers this
  # frontend's roll pressure, never the sealed length, which is the fence's answer). The seq counter
  # jumps past the adopted id so a later local roll never reuses it, and the offset counter jumps to at
  # least the segment's start (the primary-assigned results correct it further on the first produce).
  defp adopt_active_segment(broker, range_id) do
    case registered_active_segment(broker, range_id) do
      nil ->
        :none

      meta ->
        active = %{
          id: meta.id,
          start_offset: meta.start_offset,
          bytes: 0,
          replica_set: meta.replica_set,
          format: Metadata.segment_format(meta)
        }

        broker =
          views_changed(%{
            broker
            | segments: Map.put(broker.segments, range_id, active),
              offsets: Map.update(broker.offsets, range_id, meta.start_offset, &max(&1, meta.start_offset))
          })

        {:ok, seq_past(broker, range_id, meta.id), active}
    end
  end

  # Registers a new segment for `range_id` starting at `start_offset`, choosing its replica set
  # via the placement policy. The id `{range_id, seq}` is globally unique (range ids are) and the
  # per-range `seq` counter persists across seals, so a sealed segment's id is never reused.
  #
  # `attempts` bounds how many times a lost race is tried again (`after_lost_race/5`), each one a control-plane command.
  defp open_segment(broker, range_id, start_offset, attempts \\ @open_attempts) do
    seq = Map.get(broker.segment_seq, range_id, 0)
    segment_id = {range_id, seq}

    # Under a :hard placement policy, a segment that cannot span :min_domains failure domains is rejected;
    # surface it so the produce fails fast instead of silently placing a non-HA replica set.
    # Below the replica floor the segment is refused rather than placed on what the view holds: it stored
    # nothing, so the client sends it again, by when the view has usually caught up.
    # The head of the set leads the segment, so it is a broker that serves (`Placement.place_led/5`).
    with {:ok, replica_set} <-
           Placement.place_led(
             segment_id,
             broker.brokers,
             broker.replication_factor,
             place_opts(broker, range_id),
             &serving_broker?(broker, &1)
           ),
         :ok <- check_replica_floor(broker, replica_set) do
      case register_segment(broker, range_id, segment_id, replica_set, start_offset, seq) do
        {:behind, broker, reason, segments} -> after_lost_race(broker, range_id, segments, reason, attempts - 1)
        answer -> answer
      end
    end
  end

  # Another frontend registered first: by id (`:segment_exists`), by offset (`:segment_overlap`, this frontend derived a
  # start below where the range already ends, typically because a failover sealed the previous segment elsewhere), or
  # because the range already has a write head (`:active_segment_exists`, the rival's segment is the one to write to).
  # All three say this view was stale, and the refusal brought what it lacked. A segment the range has open is adopted.
  # With every one of them sealed, the range waits for its next segment, which this frontend opens where they end.
  defp after_lost_race(broker, range_id, segments, reason, attempts) do
    case adopt_active_segment(broker, range_id) do
      {:ok, broker, _segment} ->
        {:ok, broker}

      :none when attempts > 0 ->
        broker = Enum.reduce(segments, broker, &count_past(&2, range_id, &1))
        open_segment(broker, range_id, next_offset(broker, range_id), attempts)

      :none ->
        {:error, reason}
    end
  end

  defp count_past(broker, range_id, %{state: :sealed, id: {_range, seq}, start_offset: start_offset, length: length}),
    do: seed(broker, range_id, start_offset + length, seq + 1)

  defp count_past(broker, _range_id, _open), do: broker

  defp check_replica_floor(broker, replica_set) do
    if below_replica_floor?(broker, replica_set) do
      Malachi.Metrics.increment_segment_refused_insufficient_replicas()
      {:error, :insufficient_replicas}
    else
      :ok
    end
  end

  defp register_segment(broker, range_id, segment_id, replica_set, start_offset, seq) do
    # The register command can fail when the metadata is Raft-backed (e.g. an ra timeout); surface
    # it so the produce aborts cleanly instead of crashing. The cache/seq are advanced only on :ok.
    # The format is asked for once and travels with the segment from here: a flag that moves between two readings
    # would have the replicas write another format than the control plane recorded.
    commands = register_commands(broker, range_id, segment_id, replica_set, start_offset, broker.segment_format.())

    case apply_registration(broker, commands) do
      {applied, :ok, format} ->
        active = %{
          id: segment_id,
          start_offset: start_offset,
          bytes: 0,
          replica_set: replica_set,
          format: format
        }

        broker = %{
          applied
          | segments: Map.put(applied.segments, range_id, active),
            segment_seq: Map.put(applied.segment_seq, range_id, seq + 1)
        }

        {:ok, broker}

      {applied, {:error, {:range_ahead, reason, segments}}, _format} ->
        {:behind, applied, reason, segments}

      # A control plane not finalized on version 18 refuses a lost race with the bare reason: the produce fails, and
      # one after the periodic metadata refresh adopts the winner's segment.
      {_applied, {:error, reason}, _format} ->
        {:error, reason}

      {_applied, other, _format} ->
        {:error, {:unexpected_register_reply, other}}
    end
  end

  # Naming the primary's process takes a wider command, which a control plane not finalized on its version refuses with
  # the state unchanged. The segment is then registered without it: a rolling upgrade must not stop a range from
  # opening one, and it loses a proof (`Malachi.Cluster.ReplicaIdentity`) and what the winner of a race did.
  #
  # So is a batch segment by a vnode's group that cannot take one. The flag is only switched on once every group can
  # (`Malachi.Flags`), but a group formed after that, by a split, starts below that version and reaches it a moment
  # later. The range gets a record segment meanwhile, and its next one is a batch segment.
  defp apply_registration(broker, [{format, command} | fallbacks]) do
    {applied, reply} = apply_metadata(broker, command)

    if fallbacks != [] and MachineVersion.refusal?(reply),
      do: apply_registration(applied, fallbacks),
      else: {applied, reply, format}
  end

  # The registrations to try, each with the format it opens the segment in.
  defp register_commands(broker, range_id, segment_id, replica_set, start_offset, format) do
    named =
      Metadata.register_command(
        range_id,
        segment_id,
        replica_set,
        start_offset,
        format,
        opened_by(broker, replica_set)
      )

    plain =
      for format <- Enum.uniq([format, :record]),
          do: {format, Metadata.register_command(range_id, segment_id, replica_set, start_offset, format)}

    [{format, named} | plain]
  end

  defp opened_by(broker, [primary | _followers]),
    do: broker.broker_attributes |> Map.get(primary, %{}) |> ReplicaIdentity.of()

  # Reserves `count` offsets for a batch. Optimistic on the plan path (`produce_plan/3` needs a first
  # offset for the next group before the primary has answered); on the executing path the primary's
  # answer is adopted instead and this is not used, which is why the two are separate steps.
  defp reserve_offsets(broker, range_id, count) do
    %{broker | offsets: Map.put(broker.offsets, range_id, next_offset(broker, range_id) + count)}
  end

  # Advances the active segment's byte tally and REQUESTS a roll once it crosses the soft threshold.
  # The request does not close the segment: the range keeps taking writes, and whatever lands before
  # the fence answers is inside the end the fence reports. Sealing on the decision instead would have
  # to guess a length, which is the defect this design exists to remove.
  defp tally_bytes(broker, range_id, bytes) do
    active = Map.fetch!(broker.segments, range_id)
    active = %{active | bytes: active.bytes + bytes}
    broker = %{broker | segments: Map.put(broker.segments, range_id, active)}

    if active.bytes >= broker.segment_max_bytes, do: request_roll(broker, range_id), else: broker
  end

  defp request_roll(broker, range_id) do
    case Map.fetch(broker.segments, range_id) do
      :error -> broker
      {:ok, active} -> owe_roll(broker, range_id, active)
    end
  end

  @doc """
  Owes a roll for each of `segments`, active segments the retention sweep found older than their
  topic's `:segment_max_age_ms` (`Malachi.Cluster.SegmentRoll.due/5`). The caller sends the fences
  (`fences_to_send/3`), exactly as for a roll requested by size.

  Built from the segment's control-plane metadata rather than from this frontend's cache, because the
  sweep runs on the leader and the leader is usually not where the range is produced to: a quiet
  topic's head is in no frontend's cache at all after a restart. That is the split path's reasoning too
  (`active_roll/2`). A segment that is no longer active, or has no replica to fence, is skipped; one
  whose seal this view has not seen yet is fenced anyway, which answers the end it already has and is
  then only cleared (`record_fence/5`).

  The range's segment sequence is raised past the rolled segment's, as `adopt_active_segment/2` does:
  this frontend may never have opened or adopted it, and the next produce here would otherwise try to
  register a successor under the very id the roll is closing.
  """
  @spec request_rolls(t(), [Metadata.segment_meta()]) :: t()
  def request_rolls(%__MODULE__{} = broker, segments) do
    Enum.reduce(segments, broker, fn
      %{state: :active, replica_set: [_ | _]} = segment, acc ->
        acc |> owe_roll(segment.range_id, segment) |> seq_past(segment.range_id, segment.id)

      _sealed_or_unplaced, acc ->
        acc
    end)
  end

  defp seq_past(broker, range_id, {_range, seq}),
    do: %{broker | segment_seq: Map.update(broker.segment_seq, range_id, seq + 1, &max(&1, seq + 1))}

  # `Map.put_new`: a range whose fence has not answered yet must keep the roll it already owes, not a
  # fresh one built from a segment that may since have been rolled out of the cache. The one place a
  # roll becomes owed, whether by size or by age, so the two cannot disagree on what a roll is.
  defp owe_roll(broker, range_id, active),
    do: %{broker | rolling: Map.put_new(broker.rolling, range_id, roll_of(range_id, active))}

  defp roll_of(range_id, active) do
    %{
      range_id: range_id,
      segment_id: active.id,
      primary: primary(active),
      start_offset: active.start_offset,
      fence_sent_at: nil,
      fence_sends: 0
    }
  end

  # Applies a metadata mutation via the configured command function (in-memory by default, or
  # Raft-backed), routing it to the vnode owning the command's topic and threading the sharded cache
  # so multiple mutations in one operation see each other. Returns `{dsrsm, reply}`.
  # Routes each control-plane command to the vnode owning its topic, which every such command names
  # directly or embeds in its range id (`{topic, seq}`) or segment id (`{range_id, seq}`). The routing
  # layer rejects a command whose target topic disagrees with where it was routed (`:range_topic_mismatch`).
  # Returns `{broker, reply}`. The broker carries the new cache AND the journal entry, so a caller that
  # discards the broker on an error discards the entry with it, which is right: a command that did not
  # apply has nothing to replay.
  defp apply_metadata(broker, command) do
    {dsrsm, reply} = broker.command_fun.(broker.dsrsm, Metadata.command_target_topic(command), command)
    applied = %{broker | dsrsm: dsrsm, journal: journal_put(broker.journal, command, reply, dsrsm, broker.dsrsm)}
    # matched exactly, as `journal_put/5` matches by identity: a seal changes one entry of the vnode's segments,
    # and loose equality would walk every other entry of the map before it found the one that differs
    applied = if(view_neutral?(command) or dsrsm === broker.dsrsm, do: applied, else: views_changed(applied))
    {publish_command_starts(applied, command, dsrsm !== broker.dsrsm), reply}
  end

  # Publishes the starts a purge just moved. A topic deleted, or moved away by a vnode split, reaches this
  # broker through a re-seed (`put_cache/3`), which publishes the whole table again.
  defp publish_command_starts(%{starts_table: table} = broker, {:set_range_starts, topic, _starts}, true)
       when table != nil,
       do: publish_topic_starts(broker, topic)

  defp publish_command_starts(broker, _command, _changed?), do: broker

  # The table made to hold exactly the starts of `topic` the cache now has: one each for its purged ranges,
  # none for a topic it no longer holds.
  defp publish_topic_starts(broker, topic) do
    purged =
      for range <- DSRSM.ranges_of_topic(broker.dsrsm, topic),
          (start = Metadata.logical_start(range)) > 0,
          do: {range.id, start}

    put_starts(broker.starts_table, purged, fn {range_topic, _seq} -> range_topic == topic end)
    broker
  end

  # The table made to hold exactly the starts of every purged range the cache holds, after a re-seed
  # replaced it. New entries go in before stale ones come out, so no reader ever finds the table emptied.
  defp publish_starts(%{starts_table: nil} = broker), do: broker

  defp publish_starts(broker) do
    purged =
      for {_vnode, metadata} <- broker.dsrsm.vnodes,
          {range_id, range} <- metadata.ranges,
          (start = Metadata.logical_start(range)) > 0,
          do: {range_id, start}

    put_starts(broker.starts_table, purged, fn _range_id -> true end)
    broker
  end

  defp put_starts(table, purged, in_scope?) do
    :ets.insert(table, purged)
    kept = MapSet.new(purged, &elem(&1, 0))

    for {range_id, _start} <- :ets.tab2list(table),
        in_scope?.(range_id),
        not MapSet.member?(kept, range_id),
        do: :ets.delete(table, range_id)

    :ok
  end

  # The commands that change nothing a `Malachi.Broker.ReadView` holds (no range, no segment): a group's
  # offsets and membership, and a topic's policy binding. Every other command moves the view epoch, so a
  # new command is counted as changing views until it is listed here.
  defp view_neutral?(command), do: elem(command, 0) in [:commit_offset, :open_group, :bind_topic_policy]

  defp journal_put(nil, _command, _reply, _applied, _previous), do: nil

  # Journaled even when the cache did not hold the topic: a read taken before the delete does, and would bring it back.
  defp journal_put(journal, {:retire_topic, topic, root_seq}, :ok, _applied, _previous),
    do: journal_retired(journal, topic, root_seq)

  # A command the control plane refused, or never answered at all, comes back with the cache UNCHANGED:
  # `Malachi.Cluster.ReplicatedMetadata.apply_command/3` returns the metadata it was given on an error,
  # and the deterministic apply returns it unchanged on a refusal. Journaling such a command would have
  # the replay put into the cache something the log may never have taken, which is a worse failure than
  # the stale read the replay exists to repair: a `create_topic` that timed out would read as existing,
  # and a `commit_offset` that timed out would advance a group past data it never durably committed.
  #
  # Matched by identity rather than compared: the unchanged paths return the very same term, so this
  # costs nothing on a path that runs on every roll and every group ack.
  defp journal_put(journal, _command, _reply, same, same), do: journal

  # A refusal the cache followed: the log had already lost that topic, to an earlier delete or to this one sent twice.
  # On `:topic_changed` the name is another topic's by now, and what was done to that one through this broker goes too:
  # a binding does not say which of the two it was for. The log keeps it, and the next refresh brings it back.
  defp journal_put(journal, {:retire_topic, topic, root_seq}, _refused, _applied, _previous),
    do: journal_retired(journal, topic, root_seq)

  defp journal_put(journal, {:create_topic, _name, _bits} = command, {:ok, root_id}, _applied, _previous),
    do: [{:created, command, root_id} | journal]

  defp journal_put(journal, {:open_group, group, topic}, {:ok, epoch}, _applied, _previous),
    do: [{:opened, group, topic, epoch} | journal]

  # What a refused registration put in the cache is what the log has, not the segment asked for.
  defp journal_put(journal, command, {:error, {:range_ahead, _reason, segments}}, _applied, _previous),
    do: [{:learned, Metadata.command_target_topic(command), segments} | journal]

  defp journal_put(journal, command, _reply, _applied, _previous), do: [command | journal]

  # What was done to the topic before its delete goes with it: replayed by name, a binding or a seal of the deleted
  # topic would land on one created since. Earlier deletes stay, since the read may be from before any of them.
  defp journal_retired(journal, topic, root_seq),
    do: [{:retired, topic, root_seq} | Enum.reject(journal, &(entry_topic(&1) == topic and elem(&1, 0) != :retired))]

  # Query routing: a range/segment id embeds its topic, which is how a read is dispatched to the owning
  # vnode. The command path uses `Metadata.command_target_topic/1` instead (it takes a whole command).
  defp topic_of_range(range_id), do: elem(range_id, 0)

  # Where a range ends as this frontend knows it: what it planned, what a recovery learned, or where its
  # last sealed segment ends.
  defp known_end(broker, range_id), do: max(next_offset(broker, range_id), range_sealed_end(broker, range_id))
  defp topic_of_segment(segment_id), do: topic_of_range(elem(segment_id, 0))

  # Placement options for a new segment of `range_id`: spread it over the effective attribute
  # (`Malachi.Cluster.Policy.spread_key/2`, the rule healing applies too) using the current broker attributes, else none
  # (plain rendezvous ranking), plus the failure-domain guarantee when one is configured.
  defp place_opts(broker, range_id), do: broker |> topic_policy(range_id) |> Placement.segment_opts(broker)

  # Whether `replica` takes clients, by the attributes membership gossips for it: a joiner that does not serve yet
  # holds replicas, never a primary (`Malachi.Cluster.ServingRole`).
  defp serving_broker?(broker, replica), do: ServingRole.serving?(Map.get(broker.broker_attributes, replica, %{}))

  # The storage policy `range_id`'s topic is bound to, or `nil`. Its `spread_by`, when the policy sets that
  # key (an explicit nil opts the topic out of spreading), overrides the broker's global `spread_by`.
  #
  # Two steps, because the two halves live in different places on purpose: which policy a topic points
  # at is that topic's own state, in its vnode's metadata, and travels with it across a vnode split;
  # what the policy SAYS is one administrative definition for the cluster.
  defp topic_policy(broker, range_id) do
    broker.dsrsm
    |> DSRSM.topic_policy_name(topic_of_range(range_id))
    |> broker.policy_fun.()
    |> case do
      {:ok, policy} -> policy
      # a store that cannot be read does not stop a produce: the segment is placed by the cluster's own settings
      {:error, _reason} -> nil
    end
  end

  defp next_offset(broker, range_id), do: Map.get(broker.offsets, range_id, 0)

  # `next_offset/2` as the view saw it: where the range ends, 0 when the frontend never learned an end.
  defp view_end(view, range_id) do
    case ReadView.fetch_end(view, range_id) do
      {:ok, range_end} -> range_end
      :error -> 0
    end
  end

  # The earliest offset a range still serves: the higher of the smallest segment start_offset (0 if none)
  # and the range's logical start (#198).
  #
  # Retention deletes the oldest segments: a contiguous prefix - so a consumer positioned below the first
  # stored segment has had its data expired. An operator's purge moves the logical start, which can sit
  # inside a segment that is still stored, and a consumer below it is moved past records that are on
  # disk but no longer served. Read callers clamp up to this floor (`clamp_to_stored/3`), and the consume
  # path reports the difference as `Malachi.Broker.Skip`s, split at the logical start
  # (`add_step_skips/7`).
  defp earliest_offset(view, range_id) do
    stored =
      view
      |> ReadView.segments(range_id)
      |> Enum.map(& &1.start_offset)
      |> Enum.min(fn -> 0 end)

    max(stored, ReadView.logical_start(view, range_id))
  end

  defp primary(%{replica_set: [primary | _]}), do: primary

  # The format the active segment was registered with; a cache entry built before formats existed is a
  # record segment.
  defp segment_format(segment), do: Map.get(segment, :format, :record)

  defp batch_bytes(records), do: Enum.reduce(records, 0, fn record, acc -> acc + Record.encoded_size(record) end)

  # The segment of `range_id` serving `offset` (range-relative), or `:eof` past the range's end.
  #
  # Segments are meant to tile the offset space, and the control plane enforces it on registration, so
  # normally this is just the last segment starting at or below `offset`. It does not assume it,
  # because a hole can appear after the fact: retention expires by `sealed_at`, and clocks that
  # disagree across nodes can expire a segment while its neighbours on both sides survive; an operator
  # can delete one directly. Landing in a hole and answering with the segment BEFORE it would return
  # :eof, and the consume cursor stops on :eof rather than advancing, so a single hole wedges every
  # consumer of the range permanently. Stepping up to the next segment instead loses only what is
  # already gone. Callers read the records' own offsets rather than counting from the one they asked
  # for, so a step forward stays consistent.
  defp locate_segment(view, range_id, offset) do
    if offset < 0 or offset >= view_end(view, range_id) do
      :eof
    else
      segments = ReadView.segments(view, range_id)

      below =
        segments
        |> Enum.filter(&(&1.start_offset <= offset))
        |> Enum.sort_by(& &1.start_offset, :desc)

      # Among the segments starting at or below `offset`, the one that actually SERVES it. Checking only
      # the greatest start misses a zero-length seal sharing a start with its successor: the zero-length
      # one can win the sort, serves nothing, and `next_segment_above/2` (strictly greater) cannot see
      # the successor, so the read answers :eof and the range's consumers wedge there permanently.
      case Enum.find(below, &serves?(&1, offset)) do
        nil -> next_segment_above(segments, offset)
        segment -> {:ok, segment}
      end
    end
  end

  # One offset past the last one a sealed segment owns. The read budget and `serves?/2` both fence
  # on this edge, so they share the arithmetic rather than each encoding it.
  defp sealed_end(%{start_offset: start, length: length}) when is_integer(length), do: start + length

  # Whether a segment's own extent covers `offset`. An active segment has no recorded length: it is
  # the write head, so everything from its start upward is its to serve.
  defp serves?(%{length: length} = segment, offset) when is_integer(length) do
    offset < sealed_end(segment)
  end

  defp serves?(_active_segment, _offset), do: true

  # The last record's assigned offset, falling back to counting from `start` when the store did not
  # assign them (a test store, or any reader that predates the assignment). `start` must be where the
  # read began, which is above the offset asked for when the read stepped over a hole: counting from the
  # offset asked for puts the cursor back inside the hole.
  defp last_offset(records, start) do
    case List.last(records) do
      %{offset: offset} when is_integer(offset) -> offset
      _unassigned -> start + length(records) - 1
    end
  end

  # The nearest segment starting above `offset`, for a read that landed in a hole (or below the
  # earliest segment still stored, after retention dropped the front of the range).
  defp next_segment_above(segments, offset) do
    case segments |> Enum.filter(&(&1.start_offset > offset)) |> Enum.min_by(& &1.start_offset, fn -> nil end) do
      nil -> :eof
      segment -> {:ok, segment}
    end
  end

  # --- cross-epoch history ---

  # The ordered sources for a range's history: each sealed ancestor (its records filtered to the
  # target range's slice), then the range itself (no filter).
  defp history_sources(range_id, range) do
    Enum.map(RangeHistory.sources(range), fn
      ^range_id -> {range_id, nil}
      ancestor_id -> {ancestor_id, range}
    end)
  end

  # Whether a reader began without a position (`:start`: a new group, or a child range after a split,
  # which starts over its ancestors) or resumed from one it held. `RangeHistory.normalize/1` erases the
  # difference, and only the second kind of reader can have fallen behind retention.
  defp cursor_origin(:start), do: :start
  defp cursor_origin({_source_index, _source_offset}), do: :cursor

  # Never read below the earliest offset a source still serves. Retention deletes the oldest segments and
  # a purge moves the logical start, so a position under that floor points at data that is gone or no
  # longer served; both readers clamp through here, and the consume path reports the difference as
  # skipped.
  defp clamp_to_stored(view, range_id, offset), do: max(offset, earliest_offset(view, range_id))

  defp read_history_page(view, sources, source_index, source_offset, max_records, read_fun) do
    case Enum.at(sources, source_index) do
      nil ->
        {:ok, [], :done}

      {source_range_id, filter_range} ->
        source_offset = clamp_to_stored(view, source_range_id, source_offset)
        now_ms = ReadView.now_ms(view)

        # The history read keeps its shape: it has no production caller that could act on a skip, so
        # it steps over missing data exactly as the consume path does and says nothing about it.
        case read_located(view, source_range_id, source_offset, max_records, read_fun) do
          {:ok, [_ | _] = records, start} ->
            # From the records' own offsets, not from the offset asked for, mirroring `consume_page/6`.
            # The read can start ABOVE the request when `locate_segment/3` steps over a hole (a segment
            # dropped by retention or by an operator), and counting from the request puts the cursor
            # behind where the read ended, so records already returned are delivered again. A store that
            # assigns no offsets is counted from `start`, where the read began, for the same reason.
            next = {source_index, last_offset(records, start) + 1}
            {:ok, Enum.filter(records, &(in_page?(&1, filter_range) and not Expiry.expired?(&1, now_ms))), next}

          # Before the catch-all, or a read error is silently taken for the end of a source: a failed
          # read is not an empty log, which is the mistake this whole area has already made once.
          {:error, _reason} = error ->
            error

          # `:eof` and an empty page are the same thing here: this source has nothing more to give at
          # this position. The empty case used to fall into the first clause, which returned the cursor
          # unchanged, and `drain_history/5` then asked the identical question forever. The trade is
          # explicit: an administrative history read now ends early on a transient empty page rather
          # than hanging, which is the same choice `:eof` already made beside it.
          _eof_or_empty ->
            read_history_page(view, sources, source_index + 1, 0, max_records, read_fun)
        end
    end
  end

  defp in_slice?(record, range), do: Keyspace.owns?(range, record.key)

  # What a page takes from one read: the records in the slice (`filter_range`, nil for a range's own
  # records) that have not expired at `now_ms` (nil for a segment with no TTL in it), at most `room` of them, the
  # expired ones left out on the way, and where the cursor goes next. When the read held more records to take
  # than the page has room for, the cursor stops right after the last one taken, so the rest
  # are the next page's. Otherwise it moves past everything the read returned, from the records' own
  # offsets, not from the offset that was asked for: the read can start ABOVE the request when it steps
  # over a hole left by retention or an operator, and counting from the request would put the cursor
  # back inside that hole, re-delivering what was already returned and never getting past it. `start` is
  # where the read began, which a store that assigns no offsets counts from.
  defp take_page(records, filter_range, now_ms, room, start) do
    in_slice = for {record, index} <- Enum.with_index(records), in_page?(record, filter_range), do: {record, index}
    {expired, live} = if any_expired?(records, now_ms), do: split_expired(in_slice, now_ms), else: {[], in_slice}

    with_offsets = fn kept ->
      Enum.map(kept, fn {record, index} -> {record, record_offset(record, start, index)} end)
    end

    if length(live) > room do
      taken = Enum.take(live, room)
      {last, last_index} = List.last(taken)
      passed = Enum.take_while(expired, fn {_record, index} -> index < last_index end)
      {with_offsets.(taken), with_offsets.(passed), record_offset(last, start, last_index) + 1}
    else
      {with_offsets.(live), with_offsets.(expired), last_offset(records, start) + 1}
    end
  end

  # Most pages hold nothing expired, and are handed on as they are.
  defp any_expired?(_records, nil), do: false
  defp any_expired?([], _now_ms), do: false
  defp any_expired?([%{headers: []} | rest], now_ms), do: any_expired?(rest, now_ms)
  defp any_expired?([record | rest], now_ms), do: Expiry.expired?(record, now_ms) or any_expired?(rest, now_ms)

  defp split_expired(indexed, now_ms),
    do: Enum.split_with(indexed, fn {record, _index} -> Expiry.expired?(record, now_ms) end)

  defp locate_source(view, range_id, stored) do
    case declared_lost(view, range_id, stored) do
      nil -> locate_segment(view, range_id, stored)
      {past, bound} -> {:lost, past, bound}
    end
  end

  defp in_page?(_record, nil), do: true
  defp in_page?(record, range), do: in_slice?(record, range)

  # A record's assigned offset, or, from a store that assigns none, its position counted from where the
  # read began (the same fallback `last_offset/2` uses).
  defp record_offset(%{offset: offset}, _start, _index) when is_integer(offset), do: offset
  defp record_offset(_record, start, index), do: start + index

  # Like `read_history_page`, but accumulates across sources up to `max_records` and tails the self
  # source (the last one): when self yields :eof it pauses there (no `:done`), so a later produce is
  # picked up on the next call. Ancestors (filtered to the target slice) are drained then skipped.
  # A cursor's source_index past the end (e.g. a forged/stale client cursor) has nothing to read:
  # pause here rather than crash, mirroring how an out-of-range offset yields :eof gracefully.
  #
  # `page` holds what is fixed for the whole call (the read view, sources, budget, read_fun, the clock's reading, and
  # the consumed range and the reader's origin, which label the skips). `read` is what the call gathered so far: the
  # records (`acc`), the skips and the expired records left out (`dropped`), all newest first, the `count` of the
  # records, how many the next read asks for (`chunk`), what was walked over since the first expired record (`walked`,
  # nil before it) and how many whole segments were passed unread (`passed`).
  defp consume_page(%{sources: sources}, index, offset, read) when index >= length(sources),
    do: consumed(read, {index, offset}, false)

  defp consume_page(page, index, offset, read) do
    last_index = length(page.sources) - 1
    {source_range_id, filter_range} = Enum.at(page.sources, index)
    # Skip data retention expired: never read below the range's earliest available offset, so a
    # consumer whose position was deleted advances to the earliest data still stored (at-least-once).
    stored = clamp_to_stored(page.view, source_range_id, offset)

    at = %{
      index: index,
      id: source_range_id,
      slice: filter_range,
      source: if(index == last_index, do: :self, else: :ancestor),
      offset: offset,
      stored: stored,
      gone: gone(page.view, source_range_id)
    }

    case declared_lost(page.view, source_range_id, stored) do
      nil ->
        consume_stored(page, at, read)

      # The stretch holding `stored` was declared lost when its segment sealed: nothing there can be read, so the
      # reader steps over exactly that stretch and is told so, and goes on reading the records past it.
      {past, bound} ->
        read = stepped(read, page, at, stored)
        skips = add_skip(read.skips, page, source_range_id, at.source, stored, past - stored, :lost, bound)
        consume_page(page, index, past, %{read | skips: skips})
    end
  end

  defp consumed(read, next, more?) do
    {:ok,
     %{
       records: Enum.reverse(read.acc),
       next: next,
       skips: Enum.reverse(read.skips),
       more?: more?,
       dropped: read.dropped
     }}
  end

  # The skips of the reader moved from where it asked to read (`at.offset`) to `to`.
  defp stepped(read, page, at, to),
    do: %{read | skips: add_step_skips(read.skips, page, at.id, at.source, at.offset, to, at.gone)}

  defp consume_stored(page, at, read) do
    case locate_segment(page.view, at.id, at.stored) do
      :eof ->
        consume_drained(page, at, read)

      {:ok, segment} ->
        if all_expired?(segment, page.now_ms),
          do: pass_segment(page, at, read, segment),
          else: consume_segment(page, at, read, segment)
    end
  end

  defp all_expired?(segment, now_ms) do
    case Metadata.expiry(segment) do
      {:all, latest} -> latest <= now_ms
      _some_or_none -> false
    end
  end

  # Every record of `segment` has expired, by what its seal says: the reader goes on past it and it is never opened.
  defp pass_segment(page, at, read, segment) do
    start = max(at.stored, segment.start_offset)
    past = sealed_end(segment)
    read = stepped(read, page, at, start)
    read = %{read | dropped: [{{at.index, start}, past - start} | read.dropped], passed: read.passed + 1}

    if read.passed >= @scan_segments,
      do: consumed(read, {at.index, past}, true),
      else: consume_page(page, at.index, past, read)
  end

  # Every read asks for a whole page, not for what is left of this one: on an ancestor most of what a
  # read returns can belong to the sibling slice, and asking for the remainder made each read smaller
  # as the page filled, down to one record per call (a call that can go to a remote primary, and runs
  # in the broker loop for a fetch). What the page takes is cut to what is left of it below.
  defp consume_segment(page, at, read, segment) do
    case read_in(page.view, at.id, segment, at.stored, read.chunk, page.read_fun) do
      {:ok, [_ | _] = records, start} ->
        # `start` is where the read really began: above `offset` by the clamp and by any hole
        # `locate_segment/3` stepped over, both of them missing segments.
        read = stepped(read, page, at, start)
        now_ms = if Metadata.expiry(segment) == :none, do: nil, else: page.now_ms
        {kept, expired, next_offset} = take_page(records, at.slice, now_ms, page.max_records - read.count, start)
        read = read |> took(at.index, kept, expired) |> walked(page, records, length(kept), expired)

        if read.count >= page.max_records or walked_enough?(read.walked, page),
          do: consumed(read, {at.index, next_offset}, true),
          else: consume_page(page, at.index, next_offset, read)

      {:error, _reason} = error ->
        error

      _eof_or_empty ->
        consume_drained(page, at, read)
    end
  end

  defp took(read, index, kept, expired) do
    %{
      read
      | acc: Enum.reverse(Enum.map(kept, fn {record, offset} -> {{index, offset}, record} end)) ++ read.acc,
        count: read.count + length(kept),
        dropped: Enum.reduce(expired, read.dropped, fn {_record, offset}, all -> [{{index, offset}, 1} | all] end)
    }
  end

  # Nothing is measured until a page meets an expired record. From there on, a read that brought nothing to keep makes
  # the next one twice as large, up to `@scan_chunk` records and to what is left of the byte limit by the size of the
  # records met so far (an estimate: the ones ahead can be larger): a page of one record must not cross an expired
  # stretch one read at a time.
  defp walked(%{walked: nil} = read, _page, _records, _kept, []), do: read

  defp walked(read, page, records, kept, _expired) do
    before = read.walked || %{records: 0, bytes: 0}
    walked = %{records: before.records + length(records), bytes: before.bytes + batch_bytes(records)}
    wanted = if kept > 0, do: page.max_records, else: max(read.chunk, min(read.chunk * 2, @scan_chunk))
    average = max(1, div(walked.bytes, walked.records))
    %{read | walked: walked, chunk: max(1, min(wanted, div(@scan_bytes - walked.bytes, average)))}
  end

  defp walked_enough?(nil, _page), do: false

  defp walked_enough?(walked, page),
    do: walked.records >= max(10 * page.max_records, @scan_records) or walked.bytes >= @scan_bytes

  # :eof, or a defensive empty page: this source is drained. Advance to the next ancestor, or
  # pause on the self source so records produced later tail in on a subsequent call.
  #
  # A purge can put an ancestor's floor at its very end, so the clamp itself is a skip here too;
  # what the ancestor still owed past the floor is counted from it.
  defp consume_drained(page, %{source: :ancestor, stored: stored} = at, read) do
    read =
      case unread_remainder(page.view, at.id, stored) do
        :unknown ->
          read = stepped(read, page, at, stored)
          %{read | skips: add_skip(read.skips, page, at.id, at.source, stored, :unknown, :expired)}

        remainder ->
          stepped(read, page, at, stored + remainder)
      end

    consume_page(page, at.index + 1, 0, read)
  end

  # The pause cursor carries the clamp, so a reader whose position expired has moved past it
  # even on a page with no records, and that is a skip it was handed.
  defp consume_drained(page, %{source: :self, stored: stored} = at, read),
    do: read |> stepped(page, at, stored) |> consumed({at.index, stored}, false)

  # What tells why offsets of `range_id` are no longer served: where its operator purged it to, and the stretch
  # retention removed because every message in it was past its TTL.
  defp gone(view, range_id),
    do: %{logical: ReadView.logical_start(view, range_id), ttl_span: ReadView.ttl_span(view, range_id)}

  # The skips for a reader moved from `from` to `to`, split at the source's logical start: what
  # lies below the start is `:purged`, what lies at or above it is `:ttl` or `:expired`
  # (`add_gone_skips/7`). The rule is by position, not by which floor moved the reader: below the
  # start the purge is the cause reported even where retention had already deleted the segments, since
  # the operator purged past them anyway, and a purged stretch stays `:purged` after retention reclaims
  # its segments and the stored floor rises to meet the start. With no purge (a start of 0) and no TTL the
  # whole step is one expired skip, as it always was.
  defp add_step_skips(skips, page, source_range_id, source, from, to, %{logical: logical, ttl_span: ttl_span}) do
    purged_to = min(max(from, logical), to)

    skips
    |> add_skip(page, source_range_id, source, from, purged_to - from, :purged)
    |> add_gone_skips(page, source_range_id, source, purged_to, to, ttl_span)
  end

  # The skips over offsets nothing stores any more: `:ttl` inside the stretch removed for its messages' TTL, and
  # `:expired` around it (data retention or an operator removed, or a hole).
  defp add_gone_skips(skips, page, source_range_id, source, from, to, nil),
    do: add_skip(skips, page, source_range_id, source, from, to - from, :expired)

  defp add_gone_skips(skips, page, source_range_id, source, from, to, {ttl_from, ttl_to}) do
    ttl_from = ttl_from |> max(from) |> min(to)
    ttl_to = ttl_to |> max(ttl_from) |> min(to)

    skips
    |> add_skip(page, source_range_id, source, from, ttl_from - from, :expired)
    |> add_skip(page, source_range_id, source, ttl_from, ttl_to - ttl_from, :ttl)
    |> add_skip(page, source_range_id, source, ttl_to, to - ttl_to, :expired)
  end

  defp add_skip(skips, page, source_range_id, source, from, offsets, cause, bound \\ :exact)

  defp add_skip(skips, _page, _source_range_id, _source, _from, 0, _cause, _bound), do: skips

  defp add_skip(skips, page, source_range_id, source, from, offsets, cause, bound) do
    skip = %Skip{
      range_id: page.range_id,
      source_range_id: source_range_id,
      from: from,
      offsets: offsets,
      origin: page.origin,
      source: source,
      cause: cause,
      bound: bound
    }

    [skip | skips]
  end

  # The end of the stretch a sealed segment of `range_id` declared lost around `offset`, and whether its size is
  # exact, or `nil` when `offset` is not in one.
  defp declared_lost(view, range_id, offset) do
    Enum.find_value(ReadView.segments(view, range_id), fn segment ->
      Enum.find_value(Metadata.lost(segment), fn
        {from, count, bound} when offset >= from and offset < from + count -> {from + count, bound}
        _elsewhere -> nil
      end)
    end)
  end

  # What an exhausted ancestor still owed a reader positioned at `offset`: the offsets between the end
  # of what is stored and the ancestor's end. Zero for an ancestor read to its end, which is how a reader
  # normally leaves one; positive when retention removed its tail or all of it, the way data is skipped
  # that neither clamp sees, because with nothing stored there is no floor to clamp to.
  #
  # The ancestor's end is this frontend's `offsets` entry. After a restart it is seeded from the stored
  # segments, so an ancestor with none left has no entry: a reader that held a position inside it may
  # have lost what was past that position, and `:unknown` says so. A reader starting from offset 0 held
  # no position, and an ancestor that never held a record looks exactly the same, so that is 0. An ancestor whose
  # last segments went for their messages' TTL still says where it ended: nothing else was removed past that stretch,
  # or the control plane would have forgotten it.
  defp unread_remainder(view, range_id, offset) do
    segments = ReadView.segments(view, range_id)

    case ReadView.fetch_end(view, range_id) do
      {:ok, range_end} ->
        # Every segment of an ancestor is sealed: a split or a merge is refused while the range still
        # has an active segment, so each one here has the length its end is computed from.
        stored_end = segments |> Enum.map(&sealed_end/1) |> Enum.max(fn -> 0 end)
        max(0, range_end - max(offset, stored_end))

      :error when segments == [] ->
        case ReadView.ttl_span(view, range_id) do
          {_from, range_end} -> max(0, range_end - offset)
          nil when offset > 0 -> :unknown
          nil -> 0
        end

      :error ->
        0
    end
  end

  defp drain_history(broker, range_id, cursor, pages, read_fun) do
    case stream_history(broker, range_id, cursor, 1000, read_fun) do
      {:ok, records, :done} -> {:ok, [records | pages] |> Enum.reverse() |> List.flatten()}
      {:ok, records, next_cursor} -> drain_history(broker, range_id, next_cursor, [records | pages], read_fun)
      {:error, _reason} = error -> error
    end
  end
end
