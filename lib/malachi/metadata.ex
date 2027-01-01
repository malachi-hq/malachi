defmodule Malachi.Metadata do
  @moduledoc """
  The deterministic state machine behind a NorthGuard vnode/coordinator: the durable,
  replicated source of truth for **metadata** about topics, ranges and segments.

  Unlike the data-plane storage (`Malachi.Broker`/`Log`, which hold open file handles),
  this holds only metadata: it is pure data and a pure transition function. All
  mutations go through `apply/3` (`command -> {new_state, reply}`), exactly the contract a
  Raft machine's `apply` needs, so the `ra` integration replicates this state without
  changing it. This is what makes topic structure durable.

  ## Determinism

  `apply/3` must be deterministic so every replica reaches the same state from the same
  command log: no wall-clock time and no random/process-unique values are generated inside
  it. New range ids come from a counter in the state (`next_range_id`); a seal's time and the
  broker-chosen segment ids are supplied *in the command* by the proposer, and a registered segment's
  `opened_at` is the `at_ms` argument, which inside ra is the timestamp the leader wrote into the log
  entry (see `apply/3`). Bad input returns an error tuple rather than raising (a raise would crash a
  replica).

  Reads are plain functions over the state (`get_topic/2`, `ranges_of_topic/2`, …), not
  commands.
  """

  # We define apply/2 and apply/3 (the Raft-style transition function), which shadow Kernel.apply/2 and
  # Kernel.apply/3.
  import Kernel, except: [apply: 2, apply: 3]

  alias Malachi.Cluster.HashRing
  alias Malachi.Cluster.Policy
  alias Malachi.Keyspace
  alias Malachi.Log.Expiry
  alias Malachi.Log.Holes
  alias Malachi.Text

  @type topic_name :: String.t()
  # Range ids are {topic, seq}: globally unique (topic names are cluster-unique), so a range
  # can migrate between vnodes (vnode split) without its id colliding with another topic's. They are unique
  # in time too: a topic created under the name of a deleted one starts above every seq that one used
  # (`:range_seq_floor`), so nothing that names a range of the old topic reaches the new one.
  @type range_id :: {topic_name(), non_neg_integer()}
  @type segment_id :: term()
  @type broker :: term()

  @typedoc """
  A legal hold on a topic (#307): who placed it, why, and when the control plane committed it
  (`since_ms`, the timestamp the leader wrote into the log entry, so every replica stores the same one).
  """
  @type legal_hold :: %{reason: String.t(), actor: String.t(), since_ms: non_neg_integer()}

  @typedoc "What `{:set_topic_hold, topic, request}` asks for: a hold to place, or `nil` to release one."
  @type hold_request :: %{reason: String.t(), actor: String.t()} | nil

  # A held topic carries `:legal_hold`; one that is not held lacks the key entirely rather than holding
  # `nil`, so a topic never held has exactly the shape it had before holds existed (`legal_hold/2`).
  @type topic_meta :: %{
          optional(:legal_hold) => legal_hold(),
          name: topic_name(),
          keyspace_size: pos_integer(),
          state: :active | :sealed,
          next_range_seq: non_neg_integer(),
          # The name of the storage policy governing this topic's retention/placement (nil = globals).
          policy: policy_name() | nil
        }

  @type range_meta :: %{
          required(:id) => range_id(),
          required(:topic) => topic_name(),
          required(:key_start) => non_neg_integer(),
          required(:key_end) => non_neg_integer(),
          required(:keyspace_size) => pos_integer(),
          required(:state) => :active | :sealed,
          required(:parents) => [range_id()],
          # The range's logical start (#198): no reader is served an offset below it. Absent until an
          # operator first purges the range, which reads as 0 (`logical_start/1`). Set only by
          # `{:set_range_starts, topic, starts}`, and it only moves forward.
          optional(:logical_start) => non_neg_integer(),
          # The offsets `from..to - 1` retention last removed because every message in them was past its TTL
          # (`ttl_span/1`), so a reader that finds them gone is not told it lost data. Absent until the first.
          optional(:ttl_span) => ttl_span()
        }

  @typedoc "A stretch of a range's offsets, from the first to one past the last."
  @type ttl_span :: {non_neg_integer(), non_neg_integer()}

  # `:format` is how the segment's records are framed on disk (`t:Malachi.Log.Frames.format/0`), fixed when it
  # is registered so every replica writes the same frames; `:stored_bytes` is what those frames take on disk
  # (`nil` while active), which retention's size limit counts, since it exists to bound the disk. Only a batch
  # segment carries either: a record segment is what every segment was before formats existed, and its
  # stored size is its logical size (`segment_format/1`, `stored_bytes/1`).
  @type segment_meta :: %{
          required(:id) => segment_id(),
          required(:range_id) => range_id(),
          required(:replica_set) => [broker()],
          required(:state) => :active | :sealed,
          required(:start_offset) => non_neg_integer(),
          required(:length) => non_neg_integer() | nil,
          # Logical byte size of the segment (`nil` while active): what its records weigh in the record
          # frame, whatever format stores them. Set from the seal command, so it is deterministic across
          # replicas; every replica comparison measures against it.
          required(:byte_size) => non_neg_integer() | nil,
          # Epoch ms the segment was sealed (`nil` while active). Set from the seal command, so it is
          # deterministic across replicas; used by retention to expire sealed segments by age.
          required(:sealed_at) => non_neg_integer() | nil,
          # Epoch ms the segment was registered, or `nil` when the apply that registered it had no clock
          # (see `apply/3`). Taken from the timestamp the Raft leader wrote into the log entry, so it is
          # deterministic across replicas and on every replay; used to roll an active segment by age
          # (`Malachi.Cluster.SegmentRoll`).
          required(:opened_at) => non_neg_integer() | nil,
          optional(:format) => Malachi.Log.Frames.format(),
          # Which process of the primary's replication server the segment was registered with
          # (`Malachi.Cluster.ReplicaIdentity`), absent when the registration did not say, and once the topic
          # moved to another vnode (`export_topic/2`).
          optional(:opened_by) => Malachi.Cluster.ReplicaIdentity.t(),
          optional(:stored_bytes) => non_neg_integer() | nil,
          # The stretches of offsets the seal declared lost (`Malachi.Log.Holes`), present only on a segment
          # sealed with any. `length` spans them, so the segment holds `Holes.held(length, lost)` records.
          optional(:lost) => Malachi.Log.Holes.t(),
          # `true` on a segment an operator sealed without the quorum a failover needs (`:seal_blocked_segment`),
          # absent on any other. What its copies hold past the seal was never read by anyone who could vouch for
          # it, so a copy that returns is cut to `readable_end/1`.
          optional(:sealed_blocked) => true,
          # What the seal says of its messages' TTL (`t:Malachi.Log.Expiry.segment/0`), absent on a segment sealed
          # by a command that did not say, which reads as `:some` (`expiry/1`).
          optional(:expiry) => Expiry.segment()
        }

  @typedoc "A consumer group's name."
  @type group :: String.t()

  @typedoc """
  A consumer's per-range stream position. Opaque to the metadata (it only stores/returns it); set
  by the log layer as a `Malachi.Broker.consume_cursor`, `:start` or `{source_index, source_offset}`.
  """
  @type position :: :start | {non_neg_integer(), non_neg_integer()}

  @typedoc "A consumer's position across the ranges of a topic."
  @type offsets :: %{range_id() => position()}

  @typedoc "Identifies a consumer group's position for a topic."
  @type group_topic :: {group(), topic_name()}

  @typedoc """
  What fences a group's checkpoints: how many times a group coordinator has opened the group (`epoch`,
  which a coordinator puts above its rebalance count in every generation it hands out), and the
  generation each range was last committed at, below which a commit of that range is refused.

  Beside them, when the group was last seen (`group_active_at/3`): `opened_at`, when a coordinator first
  opened it, and `last_commit_at`, when it last committed on any range of the topic. Both are the time the
  command was accepted at (see `apply/3`), and both are absent from a fence that a build from before they
  existed wrote. They fence nothing. `last_commit_at` is one time for the group and not one per range: a
  commit prunes what it holds of retired ranges, so a time per range would go with the range a split retired.

  `left_at` is where the group stood in each range a split or a merge retired, once a commit pruned it, until
  the group commits in a range that descends from it (`last_positions/3`). Nothing resumes or fences by it: it
  only tells a group that had read a range from one that never did. Absent while there is nothing to keep.
  """
  @type group_fence :: %{
          required(:epoch) => non_neg_integer(),
          required(:generations) => %{range_id() => non_neg_integer()},
          optional(:opened_at) => non_neg_integer(),
          optional(:last_commit_at) => non_neg_integer(),
          optional(:left_at) => offsets()
        }

  @typedoc "A policy's name. The shape it names lives in `Malachi.Cluster.Policy`."
  @type policy_name :: Policy.name()

  @typedoc """
  What a compare-and-set binding (`{:bind_topic_policy, topic, name, expected}`) checks a topic against:
  its root range seq, which tells it from a topic that had its name before or after it, and the policy
  name it is bound to (`nil` for none).
  """
  @type binding :: %{root: non_neg_integer() | nil, policy: policy_name() | nil}

  @type t :: %__MODULE__{
          topics: %{topic_name() => topic_meta()},
          ranges: %{range_id() => range_meta()},
          segments: %{segment_id() => segment_meta()},
          committed_offsets: %{group_topic() => offsets()},
          group_fences: %{group_topic() => group_fence()},
          # Secondary (reverse) indexes kept in lockstep with `ranges`/`segments` so
          # `ranges_of_topic`/`segments_of_range` can be O(1)+O(k) lookups instead of full scans. Stored
          # as MapSets (O(1) add/remove, dedup); an entry exists iff the key has ≥1 member.
          topic_ranges: %{topic_name() => MapSet.t(range_id())},
          range_segments: %{range_id() => MapSet.t(segment_id())},
          # Topics currently **fenced for migration** (a vnode split copying them to another vnode), a set
          # kept as a `%{name => true}` map: every mutating command targeting one is rejected with
          # `{:error, :migrating}`, so the split's snapshot is not raced. Cleared on extract/`:end_migration`.
          migrating: %{topic_name() => true},
          # The arcs of the ring this vnode gave to another in a split: a command on a topic of one that this
          # vnode does not hold is answered `{:error, :migrating}`, since the topic is, or will be created, on
          # the vnode that took the arc, whatever ring the node that sent it still routes by. One per split
          # of this vnode, kept for good: the ring only grows.
          ceded_arcs: [ceded_arc()],
          # What keeps a topic apart from a deleted one of the same name, whose ranges, segments, files,
          # cursors and group generations may still be named by someone: the seq the next created topic's root
          # range takes, and the epoch a group with no fence is at. `{:retire_topic, name}` raises both past
          # what the topic it deletes used, and they never go down. Two numbers for the vnode, and not one
          # entry per deleted name, so deleting topics never grows the state. Both are 0 until a topic is
          # retired, which only a v14 command does, so an older log replays exactly as it did.
          range_seq_floor: non_neg_integer(),
          group_epoch_floor: non_neg_integer()
        }

  @typedoc """
  An arc of the ring a vnode ceded: `{start_exclusive, end_inclusive, ring_size}`, the bounds as
  `Malachi.Cluster.HashRing.boundaries/2` gives them and the size the positions are hashed into.
  """
  @type ceded_arc :: {non_neg_integer(), non_neg_integer(), pos_integer()}

  @typedoc """
  A topic's complete metadata, extracted for migration between vnodes. `export_format` is the machine
  version whose state shape the export carries (see `export_format/0`); an export logged before the
  key existed has none and counts as 0.
  """
  @type topic_export :: %{
          required(:topic) => topic_meta(),
          required(:ranges) => %{range_id() => range_meta()},
          required(:segments) => %{segment_id() => segment_meta()},
          required(:offsets) => %{group() => offsets()},
          optional(:fences) => %{group() => group_fence()},
          optional(:export_format) => non_neg_integer()
        }

  @type command ::
          {:create_topic, topic_name(), non_neg_integer()}
          | {:seal_topic, topic_name()}
          | {:delete_topic, topic_name()}
          | {:retire_topic, topic_name()}
          | {:retire_topic, topic_name(), root_seq :: non_neg_integer()}
          | {:raise_floors, range_seq :: non_neg_integer(), group_epoch :: non_neg_integer()}
          | {:split_range, range_id()}
          | {:merge_ranges, range_id(), range_id()}
          | {:register_segment, range_id(), segment_id(), [broker()], non_neg_integer()}
          | {:register_segment, range_id(), segment_id(), [broker()], non_neg_integer(), Malachi.Log.Frames.format()}
          | {:register_segment, range_id(), segment_id(), [broker()], non_neg_integer(), Malachi.Log.Frames.format(),
             Malachi.Cluster.ReplicaIdentity.t() | nil}
          | {:seal_segment, segment_id(), non_neg_integer(), non_neg_integer(), non_neg_integer()}
          | {:seal_segment, segment_id(), non_neg_integer(), non_neg_integer(), non_neg_integer(), non_neg_integer()}
          | {:seal_segment, segment_id(), non_neg_integer(), non_neg_integer(), non_neg_integer(), non_neg_integer(),
             Malachi.Log.Holes.t()}
          | {:seal_segment, segment_id(), non_neg_integer(), non_neg_integer(), non_neg_integer(), non_neg_integer(),
             Malachi.Log.Holes.t(), Expiry.segment()}
          | {:seal_blocked_segment, segment_id(), expected :: [broker()], head :: broker(),
             accept_offset :: non_neg_integer(), next_offset :: non_neg_integer(), sizes(), non_neg_integer()}
          | {:seal_blocked_segment, segment_id(), expected :: [broker()], head :: broker(),
             accept_offset :: non_neg_integer(), next_offset :: non_neg_integer(), sizes(), non_neg_integer(),
             Expiry.segment()}
          | {:delete_segment, segment_id()}
          | {:delete_segment, segment_id(), :ttl}
          | {:set_segment_replicas, segment_id(), [broker()]}
          | {:set_segment_replicas, segment_id(), [broker()], [broker()]}
          | {:commit_offset, group(), topic_name(), offsets()}
          | {:commit_offset, group(), topic_name(), offsets(), non_neg_integer()}
          | {:open_group, group(), topic_name()}
          | {:bind_topic_policy, topic_name(), policy_name() | nil}
          | {:bind_topic_policy, topic_name(), policy_name() | nil, binding()}
          | {:set_range_starts, topic_name(), %{range_id() => non_neg_integer()}}
          | {:set_topic_hold, topic_name(), hold_request()}
          | {:extract_topic, topic_name()}
          | {:insert_topic, topic_export()}
          | {:begin_migration, topic_name()}
          | {:end_migration, topic_name()}
          | {:cede_arc, ceded_arc()}
          | {:reclaim_arc, ceded_arc()}

  defstruct topics: %{},
            ranges: %{},
            segments: %{},
            committed_offsets: %{},
            group_fences: %{},
            topic_ranges: %{},
            range_segments: %{},
            migrating: %{},
            ceded_arcs: [],
            range_seq_floor: 0,
            group_epoch_floor: 0

  # The largest size a position is hashed into (`Malachi.Keyspace.size_for_bits/1`).
  @max_ring_size 4_294_967_296

  # Shared empty MapSet returned for an absent index key (no allocation on the miss path).
  @empty_set MapSet.new()

  # The machine version whose topic state shape `export_topic/2` produces. Raise it to the version a
  # change ships in whenever that change adds to or reshapes what a topic export carries, so a vnode
  # whose group has not reached that version refuses the insert instead of storing state it cannot read.
  #
  # 8 adds the groups' fences (`:fences`, see `t:group_fence/0`). An export that carries none is still
  # format 0, which every version reads: a vnode split of a topic no group key ever fenced goes through
  # while an upgrade holds the control plane below 8.
  #
  # 9 adds the ranges' logical starts (`:logical_start` on a range, #198). A member below 9 would store
  # the field and never clamp a reader by it, serving purged records again, so an export carrying one
  # is refused there. An export with no purged range keeps the lower format.
  #
  # 10 adds batch segments (`:format` and `:stored_bytes`, #202). An export is format 10 only when one of its
  # segments is a batch segment, so a topic of record segments still splits while an upgrade holds the
  # control plane below 10.
  #
  # 11 adds the legal hold (`:legal_hold` on a topic, #307). A member below 11 would store the field and
  # never act on it, expiring, purging and deleting a held topic, so an export of a held topic is refused
  # there. An export of a topic that is not held keeps the lower format.
  #
  # 15 adds the stretches a seal declared lost (`:lost` on a segment). A member below 15 would read the segment's
  # length as its record count and its lost offsets as records to serve, so an export carrying one is refused
  # there. An export with no segment sealed with losses keeps the lower format.
  #
  # 18 adds the mark of a segment an operator sealed below the quorum (`:sealed_blocked` on a segment). A member
  # below 18 would leave a returning copy its records past the seal, so an export carrying one is refused there.
  #
  # 21 adds what a seal says of its messages' TTL (`:expiry` on a segment) and the stretch removed for it (`:ttl_span`
  # on a range). A member below 21 would store them and never act on them.
  @export_format 21

  @behaviour Malachi.Cluster.MachineVersion

  @doc "An empty metadata state."
  @spec new() :: t()
  def new, do: %__MODULE__{}

  @doc """
  `state` with every field this build has: one an older build produced (a vnode leader still on it answers
  a read of its whole state during a rolling upgrade, `Malachi.Cluster.MetadataServer.query/3`) lacks the
  fields added since, which read here as their empty defaults.
  """
  @spec normalize(t()) :: t()
  def normalize(%__MODULE__{} = state), do: struct(__MODULE__, Map.from_struct(state))

  @doc """
  `state`, read from a vnode, as a node keeps it in its cache: without the arcs the vnode ceded. Those decide
  whether the log takes a command, and a cache only follows what the log took: one read while a split held an
  arc would otherwise refuse, once the split is undone, a command the log accepted.
  """
  @spec as_cache(t()) :: t()
  def as_cache(%__MODULE__{} = state), do: %{state | ceded_arcs: []}

  @doc """
  The command that raises another vnode's floors to `state`'s: what a vnode split sends the vnode it creates,
  where a topic deleted from this one may be created again.
  """
  @spec floors_command(t()) :: command()
  def floors_command(%__MODULE__{} = state), do: {:raise_floors, state.range_seq_floor, state.group_epoch_floor}

  @doc """
  `cache` once the log answered a `{:create_topic, name, bits}` with `root_id`: holding the topic the log
  created, whatever the cache knew before. A cache behind the log may still hold a topic of that name another
  node retired, or a floor from before it did, and creating by either would leave it with ranges the log does
  not have.

  A cache that has heard of the create already, or of a delete after it, is left as it is. Its numbers say
  which: the topic it holds, or its floor once that topic is gone, counts past `root_id` only from then on.
  So following the same create twice changes nothing.
  """
  @spec follow_create(t(), command(), range_id(), non_neg_integer() | nil) :: t()
  def follow_create(%__MODULE__{} = cache, {:create_topic, name, _bits} = command, {name, root_seq}, at_ms) do
    {held?, next_seq} =
      case cache.topics do
        %{^name => topic} -> {true, topic.next_range_seq}
        _not_held -> {false, cache.range_seq_floor}
      end

    if next_seq > root_seq do
      cache
    else
      cache = if held?, do: retire_topic(cache, name), else: cache
      {cache, _reply} = cache |> raise_floors(root_seq, 0) |> __MODULE__.apply(command, at_ms)
      cache
    end
  end

  @doc """
  `cache` once the log retired the topic `name` whose root range had `root_seq` (`root_seq/1`): without it, and
  without a topic that had the name before it, which a cache behind the log may still hold: the roots under one
  name only rise, so that one is gone from the log as well. A topic of that name with a later root was created
  since, and stays. The log has decided already, so a legal hold or a fence this cache still shows does not keep
  the topic.
  """
  @spec follow_retire(t(), topic_name(), non_neg_integer()) :: t()
  def follow_retire(%__MODULE__{} = cache, name, root_seq) do
    case cache |> ranges_of_topic(name) |> root_seq() do
      held when is_integer(held) and held <= root_seq -> retire_topic(cache, name)
      _later_or_none -> cache
    end
  end

  @doc """
  `cache` with `group` seen committing on `topic` at `at_ms`, its positions left as they are: for a commit the log took
  whose positions the cache holds already. The time only moves forward, since it is what keeps a group's unread segments
  from expiring (`group_active_at/3`).
  """
  @spec follow_commit(t(), group(), topic_name(), non_neg_integer()) :: t()
  def follow_commit(%__MODULE__{} = cache, group, topic, at_ms) do
    fence = cache |> group_fence(group, topic) |> Map.update(:last_commit_at, at_ms, &max(&1, at_ms))
    %{cache | group_fences: Map.put(cache.group_fences, {group, topic}, fence)}
  end

  @doc """
  `cache` with `group`, which it does not know, opened on `topic` at the `epoch` the log answered. Opened by the cache's
  own count, an epoch above the log's would refuse the commits the log takes.
  """
  @spec follow_open(t(), group(), topic_name(), pos_integer(), non_neg_integer()) :: t()
  def follow_open(%__MODULE__{} = cache, group, topic, epoch, at_ms) do
    fence = %{epoch: epoch, generations: %{}, opened_at: at_ms}
    %{cache | group_fences: Map.put(cache.group_fences, {group, topic}, fence)}
  end

  @doc """
  The seq of a topic's root range, from all its `ranges` (`nil` for none): what tells a topic from any other
  that had its name, before or after it.

      iex> Malachi.Metadata.root_seq([%{id: {"t", 4}}, %{id: {"t", 3}}])
      3
      iex> Malachi.Metadata.root_seq([])
      nil
  """
  @spec root_seq([range_meta()]) :: non_neg_integer() | nil
  def root_seq(ranges), do: ranges |> Enum.map(& &1.id) |> root_seq_of_ids()

  @doc """
  `root_seq/1` from the range ids alone, as `topic_ranges` holds them: what a reader that projected only the
  topic index out of a vnode's state can compute.

      iex> Malachi.Metadata.root_seq_of_ids(MapSet.new([{"t", 4}, {"t", 3}]))
      3
      iex> Malachi.Metadata.root_seq_of_ids([])
      nil
  """
  @spec root_seq_of_ids(Enumerable.t(range_id())) :: non_neg_integer() | nil
  def root_seq_of_ids(range_ids), do: range_ids |> Enum.map(&elem(&1, 1)) |> Enum.min(fn -> nil end)

  @doc "Every command shape, mapped to the machine version that introduced it (see `Malachi.Cluster.MachineVersion`)."
  @impl Malachi.Cluster.MachineVersion
  def command_versions do
    %{
      {:create_topic, 3} => 0,
      {:seal_topic, 2} => 0,
      # The delete of before topics had an identity: no build issues it anymore, but a log written then holds
      # it, and replaying that log must apply it as it did, the groups' positions left behind included.
      {:delete_topic, 2} => 0,
      # The delete that keeps a topic created later under the same name apart from this one, and what carries
      # that over to the vnode a split creates. By the name alone no build issues it anymore; a log may hold it.
      {:retire_topic, 2} => 14,
      {:raise_floors, 3} => 14,
      # The delete an operator orders: it applies only while the topic of that name is the one the operator saw,
      # known by its root range.
      {:retire_topic, 3} => 20,
      {:split_range, 2} => 0,
      {:merge_ranges, 3} => 0,
      {:register_segment, 5} => 0,
      {:seal_segment, 5} => 0,
      # The batch storage format (#202): a segment registered with the format its frames take, and a seal
      # that records the bytes they take on disk beside their logical size. Wider tuples, so the next
      # version: an older member refuses them with the state unchanged. Only a batch segment needs either,
      # and none exists before every member applies them, so record segments keep the shapes above.
      {:register_segment, 6} => 10,
      # A registration that names the process of the primary it was made with (`Malachi.Cluster.ReplicaIdentity`).
      {:register_segment, 7} => 18,
      {:seal_segment, 6} => 10,
      # A seal that declares the stretches of offsets a single copy lost to a rotted tail. A member below 15
      # would seal the segment as if every offset were readable, so it refuses the wider tuple.
      {:seal_segment, 7} => 15,
      # A seal that also says when the segment's messages expire (`t:Malachi.Log.Expiry.segment/0`).
      {:seal_segment, 8} => 21,
      # The seal an operator orders for a segment too few replicas are left to seal otherwise. Its own command, not a
      # shape of `:seal_segment`, whose rules are frozen in every log written so far: this one also refuses a held
      # topic and a replica set that is not the one the operator saw, declares a loss on a segment of any number of
      # copies, and marks the segment.
      {:seal_blocked_segment, 8} => 18,
      {:seal_blocked_segment, 9} => 21,
      {:delete_segment, 2} => 0,
      # The removal of a segment because every message in it is past its TTL. A member below 21 has no segment whose
      # seal says so, and would not remember why the offsets went.
      {:delete_segment, 3} => 21,
      {:set_segment_replicas, 3} => 0,
      # The compare-and-swap form (`expected` is the set the write was decided against). A wider tuple is a new
      # command by the rule in `Malachi.Cluster.MachineVersion`: it enters at the next version, so an older member
      # refuses it with the state unchanged instead of guessing, and every command already in a log keeps its meaning.
      {:set_segment_replicas, 4} => 7,
      # The unfenced commit of the retired data keys: no client issues it anymore, but a log written before
      # they were removed still holds it, and replaying that log must apply it as it did.
      {:commit_offset, 4} => 0,
      # The fenced commit and the group epoch the group keys (#275) need: a commit that carries the
      # generation it was taken at, and a coordinator opening a group.
      {:commit_offset, 5} => 8,
      {:open_group, 3} => 8,
      # The binding an operator emits (#194). Policy definitions live in `Malachi.Cluster.PolicyRegistry`.
      {:bind_topic_policy, 3} => 4,
      # The compare-and-set binding the console's mutation contract submits: it applies only while the topic
      # is the one the caller previewed (its root range) and still bound to the name the caller saw.
      {:bind_topic_policy, 4} => 17,
      # The manual purge (#198): moves the logical start of one or more ranges of a topic forward.
      {:set_range_starts, 3} => 9,
      # The legal hold (#307): places or releases a hold that keeps a topic's data from retention, purge
      # and deletion. A member below 11 would store nothing and go on deleting, so it refuses the command.
      {:set_topic_hold, 3} => 11,
      {:extract_topic, 2} => 0,
      {:insert_topic, 2} => 0,
      {:begin_migration, 2} => 0,
      {:end_migration, 2} => 0,
      # The arc a vnode split takes from this vnode, and its return when the split is undone. A member below
      # 13 would go on taking commands for topics that left, so it refuses the command.
      {:cede_arc, 2} => 13,
      {:reclaim_arc, 2} => 13
    }
  end

  @doc "The state shape version a topic export carries (see `t:topic_export/0`)."
  @spec export_format() :: non_neg_integer()
  def export_format, do: @export_format

  @typedoc """
  A sealed segment's sizes: what its records weigh in the record frame (`logical`) and what its frames take
  on disk (`stored`). A plain integer means both, which is what a record segment always is.

  A copy that is asked also says what its messages' TTL is (`expiry`, `t:Malachi.Log.Expiry.segment/0`), which the
  seal carries on. An older release answers without it.
  """
  @type sizes ::
          non_neg_integer()
          | %{
              required(:logical) => non_neg_integer(),
              required(:stored) => non_neg_integer(),
              optional(:expiry) => Expiry.segment()
            }

  @doc "The logical bytes of `sizes` (`t:sizes/0`): what every replica comparison measures."
  @spec logical_bytes(sizes()) :: non_neg_integer()
  def logical_bytes(bytes) when is_integer(bytes), do: bytes
  def logical_bytes(%{logical: logical}), do: logical

  @doc "Whether `sizes` is a well formed `t:sizes/0`."
  @spec sizes?(term()) :: boolean()
  def sizes?(bytes) when is_integer(bytes) and bytes >= 0, do: true
  def sizes?(%{logical: logical, stored: stored}) when is_integer(logical) and is_integer(stored), do: true
  def sizes?(_other), do: false

  @doc "How `segment`'s records are framed on disk: `:record` for a segment registered without a format."
  @spec segment_format(map()) :: Malachi.Log.Frames.format()
  def segment_format(segment), do: Map.get(segment, :format) || :record

  @doc """
  The bytes `segment`'s frames take on disk, for retention: the stored size its seal recorded, or its logical
  size when they are the same (a record segment). `0` while it is active.
  """
  @spec stored_bytes(map()) :: non_neg_integer()
  def stored_bytes(segment), do: Map.get(segment, :stored_bytes) || segment.byte_size || 0

  @doc "The id of the segment a seal command closes, whichever shape it has."
  @spec sealed_segment_id(command()) :: segment_id() | nil
  def sealed_segment_id({:seal_segment, segment_id, _length, _bytes, _at}), do: segment_id
  def sealed_segment_id({:seal_segment, segment_id, _length, _bytes, _stored, _at}), do: segment_id
  def sealed_segment_id({:seal_segment, segment_id, _length, _bytes, _stored, _at, _lost}), do: segment_id

  def sealed_segment_id({:seal_segment, segment_id, _length, _bytes, _stored, _at, _lost, _expiry}), do: segment_id
  def sealed_segment_id(command) when elem(command, 0) == :seal_blocked_segment, do: elem(command, 1)
  def sealed_segment_id(_command), do: nil

  @doc """
  What `segment`'s seal says of its messages' TTL (`t:Malachi.Log.Expiry.segment/0`). `:some` for a segment that is
  active or whose seal did not say: some of its records may expire, and it cannot be told when all of them have.
  """
  @spec expiry(map()) :: Expiry.segment()
  def expiry(segment), do: Map.get(segment, :expiry, :some)

  @doc """
  The seal `command` without what it says of expiry, in the shape every release this one upgrades from applies, or
  `nil` for a command that says nothing of it. A control plane not finalized on the version of the wider shape refuses
  it, and an upgrade must never keep a segment from being sealed.
  """
  @spec without_expiry(command()) :: command() | nil
  def without_expiry({:seal_segment, id, length, bytes, bytes, at, [], _expiry}),
    do: {:seal_segment, id, length, bytes, at}

  def without_expiry({:seal_segment, id, length, logical, stored, at, [], _expiry}),
    do: {:seal_segment, id, length, logical, stored, at}

  def without_expiry({:seal_segment, _id, _length, _logical, _stored, _at, _lost, _expiry} = command),
    do: Tuple.delete_at(command, 7)

  def without_expiry({:seal_blocked_segment, _id, _set, _head, _accept, _next, _sizes, _at, _expiry} = command),
    do: Tuple.delete_at(command, 8)

  def without_expiry(_command), do: nil

  @doc """
  The register command for a segment of `format` in the shapes every release knows: the one that carries a format only
  for a batch segment.
  """
  @spec register_command(range_id(), segment_id(), [broker()], non_neg_integer(), Malachi.Log.Frames.format()) ::
          command()
  def register_command(range_id, segment_id, replica_set, start_offset, :record),
    do: {:register_segment, range_id, segment_id, replica_set, start_offset}

  def register_command(range_id, segment_id, replica_set, start_offset, :batch),
    do: {:register_segment, range_id, segment_id, replica_set, start_offset, :batch}

  @doc """
  The register command that names the process `opened_by` of the primary's replication server
  (`Malachi.Cluster.ReplicaIdentity`), or `nil` when it is not known.

  Refused because the range moved on without the caller (`:segment_exists`, `:segment_overlap` or
  `:active_segment_exists`), it answers `{:error, {:range_ahead, reason, segments}}`, where the older shapes answer
  `{:error, reason}`: the segments the caller did not count on, in offset order, for `learn_segments/2`.
  """
  @spec register_command(
          range_id(),
          segment_id(),
          [broker()],
          non_neg_integer(),
          Malachi.Log.Frames.format(),
          Malachi.Cluster.ReplicaIdentity.t() | nil
        ) :: command()
  def register_command(range_id, segment_id, replica_set, start_offset, format, opened_by),
    do: {:register_segment, range_id, segment_id, replica_set, start_offset, format, opened_by}

  @doc """
  `cache` holding `segments` as the control plane has them, as a refused registration brought them
  (`register_command/6`).

  A segment the cache has already is left alone, unless the cache still has it open and it is sealed: the cache may
  have been read again since, and what it read is then the newer of the two. So is one of a range the cache does not
  hold.
  """
  @spec learn_segments(t(), [segment_meta()]) :: t()
  def learn_segments(%__MODULE__{} = cache, segments), do: Enum.reduce(segments, cache, &learn_segment/2)

  defp learn_segment(%{id: id, range_id: range_id} = segment, cache) do
    known = Map.get(cache.segments, id)
    news? = known == nil or (known.state == :active and segment.state == :sealed)

    if news? and Map.has_key?(cache.ranges, range_id),
      do: index_add_segment(%{cache | segments: Map.put(cache.segments, id, segment)}, range_id, id),
      else: cache
  end

  @doc """
  The seal command for `segment` ending at `end_offset` with `sizes` (`t:sizes/0`), at `at`.

  A record segment's stored size is its logical size, so its seal carries one number; a batch segment's seal
  carries both, the logical size every comparison uses and the stored size retention counts. When `sizes` says what the
  messages' TTL is, the seal is the one shape that carries it, for either format (`without_expiry/1` takes it back).

  One constructor rather than two, because both seal paths (the produce roll in `Malachi.Broker` and
  primary failover in `Malachi.Cluster.Failover`) turn an END OFFSET into a LENGTH the same way, and a
  second copy of that subtraction is a copy that can drift.
  """
  @spec seal_command(
          %{:id => segment_id(), :start_offset => non_neg_integer(), optional(atom()) => any()},
          non_neg_integer(),
          sizes(),
          non_neg_integer()
        ) :: command()
  def seal_command(segment, end_offset, sizes, at), do: seal_command(segment, end_offset, sizes, at, [])

  @doc """
  The seal command for `segment`, as `seal_command/4`, declaring the stretches of offsets in `lost`
  (`Malachi.Log.Holes`). With nothing lost it is the command `seal_command/4` builds; with anything lost it is
  a shape that carries the list, both sizes included whatever the format. Nobody knows when a lost record expired, so
  such a seal never says that every one of them does.
  """
  @spec seal_command(
          %{:id => segment_id(), :start_offset => non_neg_integer(), optional(atom()) => any()},
          non_neg_integer(),
          sizes(),
          non_neg_integer(),
          Malachi.Log.Holes.t()
        ) :: command()
  def seal_command(segment, end_offset, %{logical: logical, stored: stored, expiry: expiry}, at, lost) do
    stored = if segment_format(segment) == :batch, do: stored, else: logical
    length = end_offset - segment.start_offset
    {:seal_segment, segment.id, length, logical, stored, at, lost, over_lost(expiry, lost)}
  end

  def seal_command(segment, end_offset, sizes, at, [_ | _] = lost) do
    {logical, stored} =
      case sizes do
        %{logical: logical, stored: stored} -> {logical, stored}
        bytes when is_integer(bytes) -> {bytes, bytes}
      end

    {:seal_segment, segment.id, end_offset - segment.start_offset, logical, stored, at, lost}
  end

  def seal_command(segment, end_offset, sizes, at, []) do
    length = end_offset - segment.start_offset

    case {segment_format(segment), sizes} do
      {:batch, %{logical: logical, stored: stored}} -> {:seal_segment, segment.id, length, logical, stored, at}
      {:batch, bytes} when is_integer(bytes) -> {:seal_segment, segment.id, length, bytes, bytes, at}
      {:record, %{logical: logical}} -> {:seal_segment, segment.id, length, logical, at}
      {:record, bytes} when is_integer(bytes) -> {:seal_segment, segment.id, length, bytes, at}
    end
  end

  defp over_lost({:all, _at}, [_ | _]), do: :some
  defp over_lost(expiry, _lost), do: expiry

  @doc """
  The seal an operator orders for the blocked `segment`: its records end at `accept`, the range goes on at `next`, and
  `head` is the copy, with its `sizes`, that reads go to.
  """
  @spec seal_blocked_command(
          %{:id => segment_id(), :replica_set => [broker()], optional(atom()) => any()},
          broker(),
          non_neg_integer(),
          non_neg_integer(),
          sizes(),
          non_neg_integer()
        ) :: command()
  def seal_blocked_command(segment, head, accept, next, %{expiry: expiry} = sizes, at) do
    segment
    |> seal_blocked_command(head, accept, next, Map.delete(sizes, :expiry), at)
    |> Tuple.insert_at(8, over_lost(expiry, lost_tail(accept, next)))
  end

  def seal_blocked_command(segment, head, accept, next, sizes, at),
    do: {:seal_blocked_segment, segment.id, segment.replica_set, head, accept, next, sizes, at}

  @doc """
  The topic a command belongs to, for **routing** it to the owning vnode, or `nil` if it names none.

  Structural, no state: a topic command names its topic; a `range_id` is `{topic, seq}` and a
  `segment_id` is `{range_id, seq}`, so the topic is `elem/2` away. The broker uses this to dispatch.
  """
  @spec command_target_topic(command()) :: topic_name() | nil
  def command_target_topic({:create_topic, name, _bits}), do: name
  def command_target_topic({:seal_topic, name}), do: name
  def command_target_topic({:delete_topic, name}), do: name
  def command_target_topic({:retire_topic, name}), do: name
  def command_target_topic({:retire_topic, name, _root_seq}), do: name
  def command_target_topic({:bind_topic_policy, name, _policy}), do: name
  def command_target_topic({:bind_topic_policy, name, _policy, _expected}), do: name
  def command_target_topic({:set_range_starts, name, _starts}), do: name
  def command_target_topic({:set_topic_hold, name, _request}), do: name
  def command_target_topic({:commit_offset, _group, topic, _offsets}), do: topic
  def command_target_topic({:commit_offset, _group, topic, _offsets, _generation}), do: topic
  def command_target_topic({:open_group, _group, topic}), do: topic
  def command_target_topic(command), do: List.first(routed_range_topics(command))

  @doc """
  The topics a range/segment command's ids belong to (structurally), or `[]` for any other command.

  This is the narrower half of `command_target_topic/1`, and the one the routing guard uses: only a
  command carrying a `range_id`/`segment_id` can be pointed at a co-located topic's range, so only these
  can mismatch the topic they were routed by (`:range_topic_mismatch`, in `Malachi.Cluster.DSRSM`). A
  command that names its topic directly (create/seal/delete/commit) targets exactly that topic and is not
  guarded. `merge_ranges` carries **two** range ids and `register_segment` a range id and a segment id,
  so each yields two topics and both must match where it was routed. An id of an unrecognized shape
  drops out (no topic to check) rather than raising.

  Distinct from the private `command_topic/2`, which resolves a range's **stored** topic from the state
  for the migration fence: that one needs the range to exist; this reads the id itself, catching a
  mismatch before any lookup.
  """
  @spec routed_range_topics(command()) :: [topic_name()]
  def routed_range_topics({:split_range, range_id}), do: topics([range_id_topic(range_id)])
  def routed_range_topics({:merge_ranges, a, b}), do: topics([range_id_topic(a), range_id_topic(b)])
  # Both ids: the range the segment joins, and the segment's own routing topic, so a segment id that
  # names another range's topic is refused at routing rather than registered where the owner of its
  # routing topic (the vnode the orphan sweep asks) would never find it.
  def routed_range_topics({:register_segment, range_id, segment_id, _replicas, _off}),
    do: topics([range_id_topic(range_id), segment_routing_topic(segment_id)])

  def routed_range_topics({:register_segment, range_id, segment_id, _replicas, _off, _format}),
    do: topics([range_id_topic(range_id), segment_routing_topic(segment_id)])

  def routed_range_topics({:register_segment, range_id, segment_id, _replicas, _off, _format, _opened_by}),
    do: topics([range_id_topic(range_id), segment_routing_topic(segment_id)])

  def routed_range_topics({:seal_segment, segment_id, _len, _bytes, _at}),
    do: topics([segment_routing_topic(segment_id)])

  def routed_range_topics({:seal_segment, segment_id, _len, _bytes, _stored, _at}),
    do: topics([segment_routing_topic(segment_id)])

  def routed_range_topics({:seal_segment, segment_id, _len, _bytes, _stored, _at, _lost}),
    do: topics([segment_routing_topic(segment_id)])

  def routed_range_topics({:seal_segment, segment_id, _len, _bytes, _stored, _at, _lost, _expiry}),
    do: topics([segment_routing_topic(segment_id)])

  def routed_range_topics(command) when elem(command, 0) == :seal_blocked_segment,
    do: topics([segment_routing_topic(elem(command, 1))])

  def routed_range_topics({:delete_segment, segment_id}), do: topics([segment_routing_topic(segment_id)])
  def routed_range_topics({:delete_segment, segment_id, :ttl}), do: topics([segment_routing_topic(segment_id)])

  def routed_range_topics({:set_segment_replicas, segment_id, _replicas}),
    do: topics([segment_routing_topic(segment_id)])

  def routed_range_topics({:set_segment_replicas, segment_id, _replicas, _expected}),
    do: topics([segment_routing_topic(segment_id)])

  def routed_range_topics(_not_range_scoped), do: []

  defp topics(list), do: Enum.reject(list, &is_nil/1)

  @doc """
  Whether a command carries a range/segment id belonging to a topic other than `topic_name`, the routing
  layer's mismatch check. True when any recognized id's topic differs; false for a command that names its
  topic directly or whose ids all match. Shared by `Malachi.Cluster.DSRSM` and its replicated counterpart.
  """
  @spec routed_to_foreign_topic?(command(), topic_name()) :: boolean()
  def routed_to_foreign_topic?(command, topic_name) do
    Enum.any?(routed_range_topics(command), &(&1 != topic_name))
  end

  # A range id is `{topic, seq}` and a segment id is `{range_id, seq}`. Match those shapes rather than
  # `elem/2` so an id of any other shape yields `nil` (no topic to check) instead of raising: the guard
  # runs on every command, and it must never crash on an id it does not recognize.
  defp range_id_topic({topic, _seq}), do: topic
  defp range_id_topic(_), do: nil

  @doc """
  The topic a segment's metadata is routed by, or `nil` for an id that carries none.

  The one place that decides which vnode owns a segment. The seal, delete and replica commands are
  routed through it (`command_target_topic/1`). `register_segment` is routed by the range it joins, and
  the routing guard refuses one whose segment id this function sends to another topic
  (`routed_range_topics/1`), so a registration lands where this function points. The orphan sweep asks
  the owner through it too (`Malachi.Cluster.ReplicatedDSRSM.known_segments/3`). Today a topic's ranges and segments are
  co-located on the topic's vnode, so this is the topic the id embeds. NorthGuard routes a range by the
  hash of the range itself (see `Malachi.Cluster.DSRSM`); if that sharding lands here, it lands in this
  function, and the sweep follows.
  """
  @spec segment_routing_topic(term()) :: topic_name() | nil
  def segment_routing_topic({{topic, _range_seq}, _seg_seq}), do: topic
  def segment_routing_topic(_), do: nil

  @doc """
  Applies a command, returning `{new_state, reply}`. Deterministic: the same command on the
  same state, at the same `at_ms`, always yields the same result on every replica. On failure the
  state is returned unchanged with an `{:error, reason}` reply.

  `at_ms` is the epoch ms the command was accepted at. `register_segment` reads it as the new segment's
  `opened_at`, `set_topic_hold` as the hold's `since_ms`, and a group's opening and its fenced commit as
  when the group was last seen (`t:group_fence/0`). Inside ra it is the timestamp the leader wrote into the log
  entry (`Malachi.Cluster.MetadataMachine`), so every replica and every replay stamps the same value
  without the command carrying it. A cache applying a command it already submitted passes its own
  clock, and the next re-seed replaces that guess with the replicated value. `nil` (the two argument
  form, for callers with no clock) leaves `opened_at` unset, which `Malachi.Cluster.SegmentRoll`
  treats as already due, leaves a group's times as they were, and refuses a hold with `:invalid_hold`, since no replica could store its time.

  `register_segment` requires the `segment_id` to be **globally unique** across the cluster
  (the broker-assigned contract). Within a vnode this is checked (`:segment_exists`), but
  uniqueness across vnodes is the caller's responsibility: it is what keeps a topic's
  segments safe when it migrates to another vnode (see `insert_topic/2`).
  """
  @spec apply(t(), command(), non_neg_integer() | nil) :: {t(), term()}
  def apply(%__MODULE__{} = state, command, at_ms \\ nil) do
    # migration fence (seal-first, à la NorthGuard's range split): a mutating command targeting a topic
    # that is being migrated to another vnode is rejected, so the split's snapshot is never raced.
    #
    # legal hold (#307): a command that would remove a held topic's data is refused here, beside the
    # migration fence, so it reuses the topic the fence already resolved and every other command pays one
    # tag comparison. Only a v11 command places a hold, so a log written before holds existed replays
    # exactly as it did.
    #
    # ceded arc: a topic a split took from this vnode is not here, and the fence left with it. A node still
    # routing by the ring from before the split sends its commands here all the same, and one that needs no
    # topic to exist (a commit, a group's opening, a create) would be acknowledged where nothing reads it.
    # Only a v13 command cedes an arc, so an older log replays exactly as it did.
    if ceded?(state, command), do: {state, {:error, :migrating}}, else: apply_owned(state, command, at_ms)
  end

  defp ceded?(%__MODULE__{ceded_arcs: []}, _command), do: false

  defp ceded?(%__MODULE__{} = state, command) do
    topic = command_target_topic(command)
    is_binary(topic) and ceded_topic?(state, topic)
  end

  defp in_arc?({from, to, ring_size}, topic),
    do: HashRing.in_arc?({from, to}, Keyspace.position_of(topic, ring_size))

  defp apply_owned(state, command, at_ms) do
    case command_topic(state, command) do
      topic when is_binary(topic) ->
        cond do
          Map.has_key?(state.migrating, topic) -> {state, {:error, :migrating}}
          refused_while_held?(state, command, topic) -> {state, {:error, :legal_hold}}
          true -> apply_unfenced(state, command, at_ms)
        end

      nil ->
        apply_unfenced(state, command, at_ms)
    end
  end

  # The commands that read the clock; every other command is a function of the state alone.
  defp apply_unfenced(state, {:set_topic_hold, topic, request}, at_ms), do: set_topic_hold(state, topic, request, at_ms)

  defp apply_unfenced(state, {:register_segment, range_id, segment_id, replica_set, start_offset}, at_ms),
    do: apply_unfenced(state, {:register_segment, range_id, segment_id, replica_set, start_offset, :record}, at_ms)

  # Registered as the shape below registers it, and only then marked, so the two cannot come to disagree on a rule.
  defp apply_unfenced(state, {:register_segment, range_id, segment_id, set, start_offset, format, opened_by}, at_ms)
       when is_binary(opened_by) or is_nil(opened_by) do
    case apply_unfenced(state, {:register_segment, range_id, segment_id, set, start_offset, format}, at_ms) do
      {state, :ok} when is_nil(opened_by) ->
        {state, :ok}

      {state, :ok} ->
        {put_in(state.segments[segment_id][:opened_by], opened_by), :ok}

      {state, {:error, reason}} ->
        {state, {:error, with_segments_ahead(state, range_id, segment_id, start_offset, reason)}}
    end
  end

  defp apply_unfenced(state, {:register_segment, _range_id, _segment_id, _set, _start, _format, _not_one}, _at_ms),
    do: {state, {:error, :invalid_opened_by}}

  # A format this build does not know is refused, never stored: every replica opens the segment with it, and
  # one that cannot would latch its copy as failed on the first write.
  defp apply_unfenced(state, {:register_segment, _range_id, _segment_id, _replica_set, _start_offset, format}, _at_ms)
       when format not in [:record, :batch],
       do: {state, {:error, {:unknown_format, format}}}

  defp apply_unfenced(state, {:register_segment, range_id, segment_id, replica_set, start_offset, format}, at_ms) do
    # The range is the context, so it is settled first: a range that is unknown or sealed does not
    # accept a segment at any offset, and reporting an offset complaint about it would send the caller
    # off to fix the wrong thing.
    case fetch_active_range(state, range_id) do
      {:error, _reason} = error -> {state, error}
      {:ok, _range} -> register_into_range(state, range_id, {segment_id, format}, replica_set, start_offset, at_ms)
    end
  end

  defp apply_unfenced(state, {:commit_offset, group, topic, offsets, generation}, at_ms),
    do: commit_at_generation(state, {group, topic}, offsets, generation, at_ms)

  defp apply_unfenced(state, {:open_group, group, topic}, at_ms), do: open_group(state, {group, topic}, at_ms)

  defp apply_unfenced(state, command, _at_ms), do: do_apply(state, command)

  # The topic a mutating command would change, or `nil` when the command is not topic-scoped or is a
  # migration/read command that must never be fenced (create_topic, begin/end_migration, extract/insert_topic).
  # Range/segment commands resolve to their owning topic via the state.
  defp command_topic(_state, {:seal_topic, name}), do: name
  defp command_topic(_state, {:delete_topic, name}), do: name
  defp command_topic(_state, {:retire_topic, name}), do: name
  defp command_topic(_state, {:retire_topic, name, _root_seq}), do: name
  defp command_topic(_state, {:bind_topic_policy, name, _policy}), do: name
  defp command_topic(_state, {:bind_topic_policy, name, _policy, _expected}), do: name
  defp command_topic(_state, {:set_range_starts, name, _starts}), do: name
  defp command_topic(_state, {:set_topic_hold, name, _request}), do: name
  defp command_topic(_state, {:commit_offset, _group, topic, _offsets}), do: topic
  defp command_topic(_state, {:commit_offset, _group, topic, _offsets, _generation}), do: topic
  defp command_topic(_state, {:open_group, _group, topic}), do: topic
  defp command_topic(state, {:split_range, range_id}), do: range_topic(state, range_id)
  defp command_topic(state, {:merge_ranges, range_id_a, _range_id_b}), do: range_topic(state, range_id_a)
  defp command_topic(state, {:register_segment, range_id, _seg, _replicas, _off}), do: range_topic(state, range_id)

  defp command_topic(state, {:register_segment, range_id, _seg, _replicas, _off, _format}),
    do: range_topic(state, range_id)

  defp command_topic(state, {:register_segment, range_id, _seg, _replicas, _off, _format, _opened_by}),
    do: range_topic(state, range_id)

  defp command_topic(state, {:seal_segment, segment_id, _len, _bytes, _at}), do: segment_topic(state, segment_id)

  defp command_topic(state, {:seal_segment, segment_id, _len, _bytes, _stored, _at}),
    do: segment_topic(state, segment_id)

  defp command_topic(state, {:seal_segment, segment_id, _len, _bytes, _stored, _at, _lost}),
    do: segment_topic(state, segment_id)

  defp command_topic(state, {:seal_segment, segment_id, _len, _bytes, _stored, _at, _lost, _expiry}),
    do: segment_topic(state, segment_id)

  defp command_topic(state, command) when elem(command, 0) == :seal_blocked_segment,
    do: segment_topic(state, elem(command, 1))

  defp command_topic(state, {:delete_segment, segment_id}), do: segment_topic(state, segment_id)
  defp command_topic(state, {:delete_segment, segment_id, :ttl}), do: segment_topic(state, segment_id)
  defp command_topic(state, {:set_segment_replicas, segment_id, _replicas}), do: segment_topic(state, segment_id)

  defp command_topic(state, {:set_segment_replicas, segment_id, _replicas, _expected}),
    do: segment_topic(state, segment_id)

  defp command_topic(_state, _unfenced), do: nil

  defp range_topic(state, range_id) do
    case Map.fetch(state.ranges, range_id) do
      {:ok, range} -> range.topic
      :error -> nil
    end
  end

  defp segment_topic(state, segment_id) do
    case Map.fetch(state.segments, segment_id) do
      {:ok, segment} -> range_topic(state, segment.range_id)
      :error -> nil
    end
  end

  defp do_apply(%__MODULE__{} = state, {:create_topic, name, keyspace_bits}) do
    cond do
      not valid_topic_name?(name) -> {state, {:error, :invalid_topic_name}}
      Map.has_key?(state.topics, name) -> {state, {:error, :already_exists}}
      true -> create_topic_with_bits(state, name, keyspace_bits)
    end
  end

  defp do_apply(%__MODULE__{} = state, {:seal_topic, name}) do
    case Map.fetch(state.topics, name) do
      :error ->
        {state, {:error, :no_such_topic}}

      {:ok, topic} ->
        topics = Map.put(state.topics, name, %{topic | state: :sealed})
        ranges = seal_topic_ranges(state, name)
        {%{state | topics: topics, ranges: ranges}, :ok}
    end
  end

  defp do_apply(%__MODULE__{} = state, {:delete_topic, name}) do
    if Map.has_key?(state.topics, name),
      do: {drop_topic(state, name), :ok},
      else: {state, {:error, :no_such_topic}}
  end

  defp do_apply(%__MODULE__{} = state, {:retire_topic, name}) do
    if Map.has_key?(state.topics, name),
      do: {retire_topic(state, name), :ok},
      else: {state, {:error, :no_such_topic}}
  end

  defp do_apply(%__MODULE__{} = state, {:retire_topic, name, root_seq}) do
    cond do
      not Map.has_key?(state.topics, name) -> {state, {:error, :no_such_topic}}
      state |> range_ids_of_topic(name) |> root_seq_of_ids() == root_seq -> {retire_topic(state, name), :ok}
      true -> {state, {:error, :topic_changed}}
    end
  end

  defp do_apply(%__MODULE__{} = state, {:raise_floors, range_seq, group_epoch})
       when is_integer(range_seq) and range_seq >= 0 and is_integer(group_epoch) and group_epoch >= 0,
       do: {raise_floors(state, range_seq, group_epoch), :ok}

  defp do_apply(%__MODULE__{} = state, {:split_range, range_id}) do
    case fetch_active_range(state, range_id) do
      {:error, _reason} = error ->
        {state, error}

      {:ok, range} ->
        cond do
          active_segment?(state, range_id) -> {state, {:error, :active_segment_exists}}
          not Keyspace.splittable?(range.key_start, range.key_end) -> {state, {:error, :cannot_split}}
          true -> do_split_range(state, range)
        end
    end
  end

  defp do_apply(%__MODULE__{} = state, {:merge_ranges, range_id_a, range_id_b}) do
    with {:ok, range_a} <- fetch_active_range(state, range_id_a),
         {:ok, range_b} <- fetch_active_range(state, range_id_b),
         :ok <- no_write_head(state, range_id_a),
         :ok <- no_write_head(state, range_id_b),
         :ok <- check_mergeable(range_a, range_b) do
      do_merge_ranges(state, range_a, range_b)
    else
      {:error, _reason} = error -> {state, error}
    end
  end

  defp do_apply(%__MODULE__{} = state, {:seal_segment, segment_id, length, byte_size, sealed_at}),
    do: seal_segment(state, segment_id, length, %{byte_size: byte_size}, sealed_at)

  defp do_apply(%__MODULE__{} = state, {:seal_segment, segment_id, length, byte_size, stored_bytes, sealed_at}),
    do: seal_segment(state, segment_id, length, %{byte_size: byte_size, stored_bytes: stored_bytes}, sealed_at)

  defp do_apply(%__MODULE__{} = state, {:seal_segment, segment_id, length, byte_size, stored_bytes, sealed_at, lost}) do
    sizes = %{byte_size: byte_size, stored_bytes: stored_bytes, lost: lost}

    case Map.fetch(state.segments, segment_id) do
      {:ok, %{state: :active} = segment} ->
        if declarable?(segment, length, lost),
          do: seal_segment(state, segment_id, length, sizes, sealed_at),
          else: {state, {:error, :invalid_lost}}

      _sealed_or_absent ->
        seal_segment(state, segment_id, length, sizes, sealed_at)
    end
  end

  defp do_apply(%__MODULE__{} = state, {:seal_segment, id, length, byte_size, stored_bytes, at, lost, expiry}) do
    sizes = %{byte_size: byte_size, stored_bytes: stored_bytes, expiry: expiry}
    sizes = if lost == [], do: sizes, else: Map.put(sizes, :lost, lost)

    case Map.fetch(state.segments, id) do
      {:ok, %{state: :active} = segment} ->
        cond do
          not expiry_over?(expiry, lost == []) -> {state, {:error, :invalid_expiry}}
          lost != [] and not declarable?(segment, length, lost) -> {state, {:error, :invalid_lost}}
          true -> seal_segment(state, id, length, sizes, at)
        end

      _sealed_or_absent ->
        seal_segment(state, id, length, sizes, at)
    end
  end

  # The mark goes on after the seal the narrower shape makes, so the two cannot come to seal differently.
  defp do_apply(
         %__MODULE__{} = state,
         {:seal_blocked_segment, id, _set, _head, accept, next, _sizes, _at, expiry} = seal
       ) do
    if expiry_over?(expiry, accept == next) do
      was_active? = match?(%{state: :active}, Map.get(state.segments, id))

      case do_apply(state, without_expiry(seal)) do
        {sealed, :ok} when was_active? -> {put_segment(sealed, Map.put(sealed.segments[id], :expiry, expiry)), :ok}
        retried_or_refused -> retried_or_refused
      end
    else
      {state, {:error, :invalid_expiry}}
    end
  end

  defp do_apply(%__MODULE__{} = state, {:seal_blocked_segment, segment_id, set, head, accept, next, sizes, at}) do
    case Map.fetch(state.segments, segment_id) do
      :error ->
        {state, {:error, :no_such_segment}}

      {:ok, %{state: :active, replica_set: ^set} = segment} ->
        if head in set and tail?(segment.start_offset, accept, next) and sizes?(sizes),
          do: {put_segment(state, sealed_blocked(segment, {accept, next}, head, sizes, at)), :ok},
          else: {state, {:error, :invalid_seal}}

      {:ok, %{state: :active}} ->
        {state, {:error, :replica_set_changed}}

      # A retry whose first answer was lost. The replica set is not compared: a heal pass may have moved it since.
      {:ok, segment} ->
        if segment.start_offset + segment.length == next and lost(segment) == lost_tail(accept, next),
          do: {state, :ok},
          else: {state, {:error, {:already_sealed, segment.length}}}
    end
  end

  defp do_apply(%__MODULE__{} = state, {:delete_segment, segment_id}) do
    # Retention removes an expired segment from the control plane. Only sealed segments are
    # deletable: the active segment is still being written and must never be dropped.
    case Map.fetch(state.segments, segment_id) do
      :error ->
        {state, {:error, :no_such_segment}}

      {:ok, %{state: :active}} ->
        {state, {:error, :segment_active}}

      {:ok, sealed} ->
        {state |> forget_ttl_below(sealed) |> forget_segment(sealed), :ok}
    end
  end

  # The state machine has no clock: that the time has come is the sweep's word. What it holds is what no sweep may get
  # wrong however old its view: the seal said every message expires, and the range keeps the offset it goes on from.
  defp do_apply(%__MODULE__{} = state, {:delete_segment, segment_id, :ttl}) do
    case Map.fetch(state.segments, segment_id) do
      :error ->
        {state, {:error, :no_such_segment}}

      {:ok, %{state: :active}} ->
        {state, {:error, :segment_active}}

      {:ok, sealed} ->
        cond do
          not match?({:all, _latest}, expiry(sealed)) -> {state, {:error, :not_all_expire}}
          range_end_holder?(state, sealed) -> {state, {:error, :last_segment}}
          true -> {state |> remember_ttl(sealed) |> forget_segment(sealed), :ok}
        end
    end
  end

  defp do_apply(%__MODULE__{} = state, {:set_segment_replicas, segment_id, replica_set}) do
    update_segment(state, segment_id, fn segment ->
      # A segment led by another replica was not served by one process from its start, whoever leads it later.
      segment =
        if List.first(segment.replica_set) == List.first(replica_set),
          do: segment,
          else: Map.delete(segment, :opened_by)

      %{segment | replica_set: replica_set}
    end)
  end

  # Compare-and-swap: the set is replaced only if it is still the one the write was decided against. A set that
  # moved since (a heal, a failover) is refused, so a write built from an older view cannot revert it.
  defp do_apply(%__MODULE__{} = state, {:set_segment_replicas, segment_id, replica_set, expected}) do
    case Map.fetch(state.segments, segment_id) do
      {:ok, %{replica_set: ^expected}} -> do_apply(state, {:set_segment_replicas, segment_id, replica_set})
      {:ok, _moved} -> {state, {:error, :replica_set_changed}}
      :error -> {state, {:error, :no_such_segment}}
    end
  end

  defp do_apply(%__MODULE__{} = state, {:commit_offset, group, topic, offsets}) do
    # No client issues this command anymore (the data keys that did are retired): it is applied for a log
    # written before then, which replay must apply exactly as it did.
    #
    # A consumer group's durable position, **merged per range** (last commit wins for each range) rather
    # than replaced: with a partitioned group, each member commits only the ranges it owns, and must not
    # clobber the positions of ranges owned by other members. Then **prune** offsets of ranges that are no
    # longer active: a split/merge retires a range whose committed offset can never be consumed again (the
    # active children resume from `:start`), so without this the map would grow one dead key per split.
    # When the topic is not routed yet (an offset committed before `create_topic`) only the ranges no topic
    # can have anymore are pruned (`active_range_filter/2`).
    merged = Map.merge(committed_offsets(state, group, topic), offsets)
    committed = Map.put(state.committed_offsets, {group, topic}, prune_offsets(state, topic, merged))
    {%{state | committed_offsets: committed}, :ok}
  end

  # Binds a topic to a policy NAME. The name is not checked against a definition here, and cannot be:
  # the definitions are an administrative object of the cluster (`Malachi.Cluster.PolicyStore`), and a
  # `ra` state machine may only read its own replicated state, so a vnode has no way to know which names
  # exist. A topic bound to a name nobody defined holds its data (`Malachi.Cluster.Retention.effective/4`).
  # Whoever offers this to an operator checks the name against the store first, so a typo is caught
  # where it can be reported (`Malachi.Policies.bind/3`).
  defp do_apply(%__MODULE__{} = state, {:bind_topic_policy, topic, policy_name}),
    do: bind_policy(state, topic, policy_name)

  # The compare-and-set binding (17): the topic must still be the one the caller previewed, recognised by
  # its root range seq (a topic deleted and created again under the name has another), and still be bound
  # to the name the caller saw. Otherwise `:binding_changed`, with the state untouched.
  defp do_apply(%__MODULE__{} = state, {:bind_topic_policy, topic, policy_name, expected}) do
    cond do
      not Map.has_key?(state.topics, topic) -> {state, {:error, :no_such_topic}}
      binding(state, topic) != expected -> {state, {:error, :binding_changed}}
      true -> bind_policy(state, topic, policy_name)
    end
  end

  # The manual purge (#198), all or nothing: every range is checked before any start moves, so a refused
  # request leaves the topic as it was. A SEALED range accepts it (unlike `register_segment`): a range a
  # split retired still serves its history to its children, and that history is what is being purged.
  defp do_apply(%__MODULE__{} = state, {:set_range_starts, topic, starts}) when is_map(starts) do
    with :ok <- check_topic_exists(state, topic),
         {:ok, moves} <- check_range_starts(state, topic, starts) do
      ranges =
        for {range_id, {from, to}} <- moves, to > from, reduce: state.ranges do
          ranges -> Map.update!(ranges, range_id, &Map.put(&1, :logical_start, to))
        end

      {%{state | ranges: ranges}, {:ok, moves}}
    else
      {:error, _reason} = error -> {state, error}
    end
  end

  # Vnode-split migration (driven through each vnode's Raft log): `:extract_topic` removes a topic's full
  # metadata from the source vnode and returns it as an `export` (the reply), `:insert_topic` restores that
  # export on the destination vnode. Together they relocate a topic, with its ranges, segments and
  # committed offsets: from one vnode to another, keeping the move deterministic and replay-safe.
  defp do_apply(%__MODULE__{} = state, {:extract_topic, name}) do
    extract_topic(state, name)
  end

  defp do_apply(%__MODULE__{} = state, {:insert_topic, export}) do
    {insert_topic(state, export), :ok}
  end

  # Fence a topic for migration (a vnode split copying it away): further mutating commands on it are
  # rejected until `:end_migration` or `:extract_topic`. Idempotent; errors on an absent topic.
  defp do_apply(%__MODULE__{} = state, {:begin_migration, name}) do
    if Map.has_key?(state.topics, name) do
      {%{state | migrating: Map.put(state.migrating, name, true)}, :ok}
    else
      {state, {:error, :no_such_topic}}
    end
  end

  defp do_apply(%__MODULE__{} = state, {:end_migration, name}) do
    {%{state | migrating: Map.delete(state.migrating, name)}, :ok}
  end

  # A vnode split takes `arc` from this vnode (`:cede_arc`), or is undone and gives it back (`:reclaim_arc`).
  # Both are idempotent, since a split that was interrupted is driven again from the start.
  defp do_apply(%__MODULE__{} = state, {:cede_arc, arc}) do
    if arc?(arc),
      do: {%{state | ceded_arcs: Enum.uniq([arc | state.ceded_arcs])}, :ok},
      else: {state, {:error, :invalid_arc}}
  end

  defp do_apply(%__MODULE__{} = state, {:reclaim_arc, arc}),
    do: {%{state | ceded_arcs: List.delete(state.ceded_arcs, arc)}, :ok}

  # Defensive catch-all for callers outside ra (the in-memory `Malachi.Cluster.DSRSM`, tests): an
  # unknown command must not raise. Inside ra, `Malachi.Cluster.MachineVersion` refuses an unknown or
  # not-yet-effective command before it gets here, so an older replica never skips a command that a
  # newer one applies.
  defp do_apply(%__MODULE__{} = state, _unknown_command), do: {state, {:error, :unknown_command}}

  # Retiring a range requires its write head to be closed FIRST, and this is the only place that
  # requirement can be made binding.
  #
  # The caller fences the head in the data plane and records the seal, which is where the sealed length
  # has to come from (`Malachi.Broker.split_range/2` says so in its own doc). But the caller reads which
  # head to fence from a metadata cache, so a stale or raced view makes it fence nothing and split
  # anyway. What that leaves is not a bounded window: the split seals the RANGE and not its segments,
  # and nothing else ever closes an active segment on a sealed range, since failover only seals segments
  # whose primary is dead and retention and healing only touch sealed ones. Every frontend still caching
  # it keeps appending to a range that is already history, and a child reads those records ahead of its
  # own (issue #41).
  #
  # Refusing turns every such staleness into an error the operator retries, which costs a retry on an
  # action nothing in the system takes automatically. It is the same rule `register_segment` already
  # applies to a range that still has a head.
  defp no_write_head(state, range_id) do
    if active_segment?(state, range_id), do: {:error, :active_segment_exists}, else: :ok
  end

  defp register_into_range(state, range_id, {segment_id, format}, replica_set, start_offset, opened_at) do
    cond do
      Map.has_key?(state.segments, segment_id) ->
        {state, {:error, :segment_exists}}

      active_segment?(state, range_id) ->
        # A range has exactly one write head. A second active segment is a second one, and the offset
        # check below cannot catch it: an active segment's end is precisely what the metadata does not
        # know, so it contributes only its start and a rival registering at or above that start looks
        # clean. Two frontends reach here with different `seq` counters, so `:segment_exists` does not
        # fire either, and the result is two segments handing out the same offsets on possibly
        # different replica sets: the divergence sealing a failed primary's segment exists to prevent,
        # arriving through registration instead. The roll path is unaffected because it seals before it
        # registers, which is the whole reason one write head is a rule the system can keep.
        {state, {:error, :active_segment_exists}}

      discontiguous?(state, range_id, start_offset) ->
        # A range's segments must tile its offsets exactly, with no overlap and no gap.
        #
        # Starting BELOW where the range ends claims offsets another segment owns, and two segments
        # handing out the same offsets is how one acknowledged record quietly replaces another.
        #
        # Starting ABOVE is the same defect wearing the other sign, and it is worse than it looks: a
        # read for an offset in the gap resolves to the segment BEFORE it (`Broker.locate_segment/3`
        # takes the greatest start at or below the offset), which answers :eof, and the consume cursor
        # then stops there rather than advancing, so every consumer of the range wedges permanently
        # before the later segment.
        #
        # Either way the caller derived the offset from a view that is not the control plane's, so it
        # is checked rather than trusted: a frontend that is behind gets an error it can retry after
        # refreshing, instead of silently corrupting the range's offset space.
        {state, {:error, :segment_overlap}}

      true ->
        register_new_segment(state, range_id, {segment_id, format}, replica_set, start_offset, opened_at)
    end
  end

  # A seal may declare offsets lost only for a segment with one copy, the case no other replica can fill in: a
  # segment with more copies is sealed on the intact ones (`Malachi.Cluster.Failover`). The list itself is checked
  # whole (`Malachi.Log.Holes.valid?/3`), so every replica refuses the same malformed command.
  defp declarable?(%{replica_set: [_only]} = segment, length, lost),
    do: Holes.valid?(lost, segment.start_offset, length)

  defp declarable?(_segment, _length, _lost), do: false

  # What a seal may say of expiry. Nobody knows when a lost record expired, so a seal that lost any never says that
  # every record does.
  defp expiry_over?({:all, _at} = expiry, whole?), do: whole? and Expiry.segment?(expiry)
  defp expiry_over?(expiry, _whole?), do: Expiry.segment?(expiry)

  defp put_segment(state, segment), do: %{state | segments: Map.put(state.segments, segment.id, segment)}

  defp tail?(start, accept, next),
    do: is_integer(accept) and is_integer(next) and start <= accept and accept <= next

  # Everything the segment could still have issued past the accepted offset is one lost stretch, a ceiling: nobody
  # that answered can say how much of it existed.
  defp lost_tail(accept, accept), do: []
  defp lost_tail(accept, next), do: [{accept, next - accept, :upper_bound}]

  defp sealed_blocked(segment, {accept, next}, head, sizes, at) do
    segment
    |> Map.merge(size_fields(sizes))
    |> Map.merge(%{
      state: :sealed,
      length: next - segment.start_offset,
      lost: lost_tail(accept, next),
      sealed_at: at,
      replica_set: [head | List.delete(segment.replica_set, head)],
      sealed_blocked: true
    })
  end

  defp size_fields(%{logical: logical, stored: stored}), do: %{byte_size: logical, stored_bytes: stored}
  defp size_fields(bytes), do: %{byte_size: bytes}

  @doc "Whether an operator sealed `segment` below the quorum a failover needs (`:seal_blocked_segment`)."
  @spec sealed_blocked?(map()) :: boolean()
  def sealed_blocked?(segment), do: Map.get(segment, :sealed_blocked, false)

  @doc """
  Where the records of a sealed `segment` end on a copy that holds all of them: its end, or the start of the lost
  stretch an operator's seal declared after it.

      iex> Malachi.Metadata.readable_end(%{start_offset: 10, length: 5})
      15
      iex> Malachi.Metadata.readable_end(%{start_offset: 10, length: 50, lost: [{15, 45, :upper_bound}], sealed_blocked: true})
      15
  """
  @spec readable_end(map()) :: non_neg_integer()
  def readable_end(%{sealed_blocked: true, lost: [{from, _count, _bound}]}), do: from
  def readable_end(%{start_offset: start_offset, length: length}), do: start_offset + length

  @doc "The stretches of offsets `segment`'s seal declared lost: `[]` for a segment sealed with none, or active."
  @spec lost(map()) :: Holes.t()
  def lost(segment), do: Map.get(segment, :lost, [])

  defp seal_segment(state, segment_id, length, sizes, sealed_at) do
    case Map.fetch(state.segments, segment_id) do
      :error ->
        {state, {:error, :no_such_segment}}

      # An idempotent retry: the fence that produced this length answers the same number every time, and
      # a caller whose command timed out re-issues it. Nothing is rewritten, so retention's clock
      # (`sealed_at`) does not move on a retry.
      {:ok, %{state: :sealed, length: ^length}} ->
        {state, :ok}

      # Two authorities decided different edges for one segment (a roll fence racing a failover seal).
      # Overwriting would move the sealed edge after a successor may already have registered at the old
      # one, breaking the tiling rule, and under `Malachi.Broker`'s read budget a shrunk length HIDES
      # acknowledged records. The existing length travels back so the loser converges on the winner
      # instead of wedging its range.
      {:ok, %{state: :sealed, length: existing}} ->
        {state, {:error, {:already_sealed, existing}}}

      {:ok, segment} ->
        sealed = Map.merge(segment, Map.merge(sizes, %{state: :sealed, length: length, sealed_at: sealed_at}))
        {%{state | segments: Map.put(state.segments, segment_id, sealed)}, :ok}
    end
  end

  # --- queries ---

  @doc "The topic metadata, or `nil`."
  @spec get_topic(t(), topic_name()) :: topic_meta() | nil
  def get_topic(%__MODULE__{} = state, name), do: Map.get(state.topics, name)

  @doc "The range metadata, or `nil`."
  @spec get_range(t(), range_id()) :: range_meta() | nil
  def get_range(%__MODULE__{} = state, range_id), do: Map.get(state.ranges, range_id)

  @doc "The segment metadata, or `nil`."
  @spec get_segment(t(), segment_id()) :: segment_meta() | nil
  def get_segment(%__MODULE__{} = state, segment_id), do: Map.get(state.segments, segment_id)

  @doc "All ranges of a topic (any state). O(k) via the `topic_ranges` index, see `apply/3`."
  @spec ranges_of_topic(t(), topic_name()) :: [range_meta()]
  def ranges_of_topic(%__MODULE__{} = state, name) do
    state.topic_ranges
    |> Map.get(name, @empty_set)
    |> Enum.map(&Map.fetch!(state.ranges, &1))
  end

  @doc "The active ranges of a topic (the ones that currently tile the keyspace)."
  @spec active_ranges_of_topic(t(), topic_name()) :: [range_meta()]
  def active_ranges_of_topic(%__MODULE__{} = state, name) do
    state |> ranges_of_topic(name) |> Enum.filter(&(&1.state == :active))
  end

  @doc "All segments of a range. O(k) via the `range_segments` index, see `apply/3`."
  @spec segments_of_range(t(), range_id()) :: [segment_meta()]
  def segments_of_range(%__MODULE__{} = state, range_id) do
    state.range_segments
    |> Map.get(range_id, @empty_set)
    |> Enum.map(&Map.fetch!(state.segments, &1))
  end

  @doc """
  A range's logical start (#198): the lowest offset any reader of it is served. 0 for a range no
  operator ever purged.

      iex> Malachi.Metadata.logical_start(%{id: {"t", 0}})
      0
      iex> Malachi.Metadata.logical_start(%{id: {"t", 0}, logical_start: 42})
      42
  """
  @spec logical_start(%{optional(:logical_start) => non_neg_integer(), optional(atom()) => any()}) ::
          non_neg_integer()
  def logical_start(range), do: Map.get(range, :logical_start, 0)

  @doc """
  A consumer group's fence for a topic (`t:group_fence/0`). A group that has none is at no generation and at
  the vnode's epoch floor: 0, or past every epoch a group of a retired topic was given, so a coordinator still
  holding one of those is refused as superseded instead of committing to the topic created after it.
  """
  @spec group_fence(t(), group(), topic_name()) :: group_fence()
  def group_fence(%__MODULE__{} = state, group, topic),
    do: Map.get(state.group_fences, {group, topic}, %{epoch: state.group_epoch_floor, generations: %{}})

  @doc """
  When a consumer group was last seen on a topic, in epoch ms: its last commit on any of the topic's ranges,
  or its first opening while it has never committed. `nil` for a group the control plane does not know, or
  that only a build from before these times existed wrote.
  """
  @spec group_active_at(t(), group(), topic_name()) :: non_neg_integer() | nil
  def group_active_at(%__MODULE__{} = state, group, topic) do
    fence = group_fence(state, group, topic)
    Map.get(fence, :last_commit_at) || Map.get(fence, :opened_at)
  end

  @doc """
  Whether a consumer group exists for a topic: one a coordinator opened, or that committed a position
  (before groups were opened, a commit was all that recorded one).
  """
  @spec group_known?(t(), group(), topic_name()) :: boolean()
  def group_known?(%__MODULE__{} = state, group, topic),
    do: is_map_key(state.group_fences, {group, topic}) or is_map_key(state.committed_offsets, {group, topic})

  @typedoc """
  What judging a topic's backlog takes (`Malachi.Retention.BacklogQuota`), without the rest of its metadata:
  its policy, its ranges, each range's sealed segments as `{start_offset, length, stored_bytes}`, and the
  groups asked about that the topic knows, with where each stopped (`last_positions/3`) and when it was last
  seen. A broker adds how
  long ago it read the topic's vnode (`age_ms`, `Malachi.BrokerServer.backlog_views/2`).
  """
  @type backlog_view :: %{
          required(:topic) => topic_name(),
          required(:policy) => policy_name(),
          required(:ranges) => [range_meta()],
          required(:sealed) => %{
            range_id() => [{non_neg_integer(), non_neg_integer(), non_neg_integer(), Holes.t()}]
          },
          required(:groups) => [%{name: group(), stopped_at: offsets(), active_at: non_neg_integer() | nil}],
          optional(:age_ms) => non_neg_integer()
        }

  @doc """
  The `t:backlog_view/0` of every topic bound to one of the policies `groups_by_policy` names, with the groups it
  lists for that policy.
  """
  @spec backlog_views(t(), %{policy_name() => [group()]}) :: [backlog_view()]
  def backlog_views(%__MODULE__{} = state, groups_by_policy) do
    for {topic, %{policy: policy}} <- state.topics, groups = Map.get(groups_by_policy, policy) do
      ranges = ranges_of_topic(state, topic)

      %{
        topic: topic,
        policy: policy,
        ranges: ranges,
        sealed: Map.new(ranges, &{&1.id, sealed_spans(state, &1.id)}),
        groups:
          for group <- groups, group_known?(state, group, topic) do
            %{
              name: group,
              stopped_at: last_positions(state, group, topic),
              active_at: group_active_at(state, group, topic)
            }
          end
      }
    end
  end

  @typedoc """
  What measuring the lag of a topic's consumer groups takes (`Malachi.Consumer.Lag`): the topic's ranges with
  their sealed segments as spans, the active segment of each range that has one (where it starts and the broker
  that leads it, `nil` for a segment with no replica), and where each group that committed stopped (`last_positions/3`).
  """
  @type lag_view :: %{
          topic: topic_name(),
          ranges: [range_meta()],
          sealed: %{range_id() => [sealed_span()]},
          active: %{range_id() => {non_neg_integer(), broker() | nil}},
          groups: [{group(), offsets()}]
        }

  @doc """
  The `t:lag_view/0` of every topic a consumer group committed on, in no particular order. A group is in it once it
  has a position there, so one that joined and never committed is not.
  """
  @spec lag_views(t()) :: [lag_view()]
  def lag_views(%__MODULE__{} = state) do
    for {topic, groups} <- committed_groups(state), is_map_key(state.topics, topic) do
      Map.put(lag_view(state, topic), :groups, for(group <- groups, do: {group, last_positions(state, group, topic)}))
    end
  end

  @doc "The `t:lag_view/0` of one topic, with no group in it."
  @spec lag_view(t(), topic_name()) :: lag_view()
  def lag_view(%__MODULE__{} = state, topic) do
    ranges = ranges_of_topic(state, topic)

    active =
      for %{id: id} <- ranges, %{state: :active} = segment <- segments_of_range(state, id), into: %{} do
        {id, {segment.start_offset, List.first(segment.replica_set)}}
      end

    %{
      topic: topic,
      ranges: ranges,
      sealed: Map.new(ranges, &{&1.id, sealed_spans(state, &1.id)}),
      active: active,
      groups: []
    }
  end

  # A fence keeps what a group had committed in ranges that split since (`left_at`), so a group whose every
  # position went with a split is still one that committed.
  defp committed_groups(state) do
    committed = for {key, offsets} <- state.committed_offsets, offsets != %{}, do: key
    left = for {key, %{left_at: left}} <- state.group_fences, left != %{}, do: key

    (committed ++ left)
    |> Enum.uniq()
    |> Enum.group_by(&elem(&1, 1), &elem(&1, 0))
  end

  @doc "The topics some consumer group has committed on."
  @spec committed_topics(t()) :: [topic_name()]
  def committed_topics(%__MODULE__{} = state), do: state |> committed_groups() |> Map.keys()

  @typedoc """
  A sealed segment as a tuple, to keep a copy of many small: its start offset, its length, its size on disk
  (`stored_bytes/1`) and the stretches its seal declared lost.
  """
  @type sealed_span :: {non_neg_integer(), non_neg_integer(), non_neg_integer(), Holes.t()}

  defp sealed_spans(state, range_id) do
    for %{state: :sealed} = segment <- segments_of_range(state, range_id),
        do: {segment.start_offset, segment.length, stored_bytes(segment), lost(segment)}
  end

  @doc "A consumer group's committed offsets for a topic, or `%{}` if it has never committed."
  @spec committed_offsets(t(), group(), topic_name()) :: offsets()
  def committed_offsets(%__MODULE__{} = state, group, topic) do
    Map.get(state.committed_offsets, {group, topic}, %{})
  end

  @doc """
  Where a consumer group stopped in each range of a topic: its committed offsets, and what it had committed in
  a range that has split or merged since, until it commits in a range that descends from it. For measuring how
  far behind the group is (`Malachi.Retention.ConsumerMarks`); a reader resumes from `committed_offsets/3`.
  """
  @spec last_positions(t(), group(), topic_name()) :: offsets()
  def last_positions(%__MODULE__{} = state, group, topic) do
    state
    |> group_fence(group, topic)
    |> Map.get(:left_at, %{})
    |> Map.merge(committed_offsets(state, group, topic))
  end

  @doc """
  The stretch of `range` retention last removed because every message in it was past its TTL, or `nil`. Contiguous
  removals extend it; another one replaces it, and what an older one covered is then reported as any expired data is.

      iex> Malachi.Metadata.ttl_span(%{id: {"t", 0}})
      nil
      iex> Malachi.Metadata.ttl_span(%{id: {"t", 0}, ttl_span: {0, 10}})
      {0, 10}
  """
  @spec ttl_span(map()) :: ttl_span() | nil
  def ttl_span(range), do: Map.get(range, :ttl_span)

  @doc """
  Whether `segment`, sealed, is what tells where its active range goes on: nothing else in the range is active or ends
  as far. Such a segment is not removed for its messages' TTL. The range would go on accepting records from
  whatever offset a frontend remembers, and from 0 once none does, below what its consumers already read. An idle range
  therefore keeps one expired segment, whose messages no reader is served.
  """
  @spec range_end_holder?(t(), segment_meta()) :: boolean()
  def range_end_holder?(%__MODULE__{} = state, %{id: id, range_id: range_id} = segment) do
    last = segment.start_offset + segment.length

    match?(%{state: :active}, Map.get(state.ranges, range_id)) and
      not Enum.any?(segments_of_range(state, range_id), fn other ->
        other.id != id and (other.state == :active or other.start_offset + other.length >= last)
      end)
  end

  @doc """
  A read-only, JSON-serializable **summary** of the whole log stack for the ops dashboard: one entry per
  topic (sorted by name) with state, keyspace, policy, range/segment counts, how many segments each storage
  format has (`t:format_counts/0`), total bytes, and the
  consumer groups that have committed a position. Pure. This is the light payload the dashboard streams
  every tick; the per-range/segment drill-down is fetched on demand via `topic_detail/2`.
  """
  @spec overview(t()) :: [map()]
  def overview(%__MODULE__{} = state) do
    state.topics
    |> Map.values()
    |> Enum.sort_by(& &1.name)
    |> Enum.map(&topic_summary(state, &1))
  end

  defp topic_summary(state, topic) do
    ranges = ranges_of_topic(state, topic.name)
    %{formats: formats, bytes: bytes} = ranges |> Enum.flat_map(&segments_of_range(state, &1.id)) |> tally_segments()

    %{
      name: topic.name,
      state: topic.state,
      keyspace_size: topic.keyspace_size,
      policy: topic.policy,
      range_count: length(ranges),
      active_range_count: Enum.count(ranges, &(&1.state == :active)),
      segment_count: formats |> Map.values() |> Enum.map(&(&1.active + &1.sealed)) |> Enum.sum(),
      active_segment_count: formats |> Map.values() |> Enum.map(& &1.active) |> Enum.sum(),
      segment_formats: formats,
      total_bytes: bytes,
      groups: groups_of_topic(state, topic.name)
    }
  end

  # One pass over the segments for everything the summary counts of them: this runs every second for every topic.
  defp tally_segments(segments) do
    Enum.reduce(segments, %{formats: no_segments(), bytes: 0}, fn segment, %{formats: formats, bytes: bytes} ->
      counted =
        Map.update!(formats, segment_format(segment), fn by_state -> Map.update!(by_state, segment.state, &(&1 + 1)) end)

      %{formats: counted, bytes: bytes + (segment.byte_size || 0)}
    end)
  end

  defp no_segments, do: Map.new([:record, :batch], &{&1, %{active: 0, sealed: 0}})

  @typedoc "How many segments each storage format has, by state."
  @type format_counts :: %{Malachi.Log.Frames.format() => %{active: non_neg_integer(), sealed: non_neg_integer()}}

  @doc "The `segment_formats` of several topics of `overview/1`, added up."
  @spec sum_segment_formats([%{segment_formats: format_counts()}]) :: format_counts()
  def sum_segment_formats(topics) do
    Enum.reduce(topics, no_segments(), fn %{segment_formats: formats}, sum ->
      Map.merge(sum, formats, fn _format, a, b -> Map.merge(a, b, fn _state, m, n -> m + n end) end)
    end)
  end

  @doc """
  The JSON-serializable drill-down for a single `name`: its ranges (sorted by seq), each with its
  segments (sorted by start_offset). `nil` if the topic does not exist. Pure: the on-demand counterpart
  to `overview/1`, so the per-second stream stays light and segment detail is fetched only when a topic
  is expanded. `range_id`/`segment_id` tuples are flattened to display fields (`seq`, `start_offset`).
  """
  @spec topic_detail(t(), topic_name()) :: map() | nil
  def topic_detail(%__MODULE__{} = state, name) do
    case Map.get(state.topics, name) do
      nil ->
        nil

      topic ->
        ranges =
          state
          |> ranges_of_topic(name)
          |> Enum.sort_by(&elem(&1.id, 1))
          |> Enum.map(&range_detail(state, &1))

        %{name: topic.name, ranges: ranges}
    end
  end

  defp range_detail(state, range) do
    segments =
      state
      |> segments_of_range(range.id)
      |> Enum.sort_by(& &1.start_offset)
      |> Enum.map(&segment_detail/1)

    %{
      seq: elem(range.id, 1),
      key_start: range.key_start,
      key_end: range.key_end,
      state: range.state,
      parents: length(range.parents),
      segments: segments
    }
  end

  defp segment_detail(segment) do
    segment
    |> Map.take([:state, :start_offset, :length, :byte_size, :sealed_at, :opened_at])
    |> Map.put(:format, segment_format(segment))
    |> Map.put(:lost, lost_detail(segment))
    |> Map.put(:seq, segment_seq(segment.id))
    |> Map.put(:primary, segment.replica_set |> List.first() |> broker_ref_string())
    |> Map.put(:replica_set, Enum.map(segment.replica_set, &broker_ref_string/1))
  end

  @doc """
  The stretches a segment's seal declared lost (`lost/1`), in a shape a JSON encoder takes: `from`, `count`,
  and `bound`, `"exact"` or `"upper_bound"`. Empty for a segment that lost nothing.

      iex> Malachi.Metadata.lost_detail(%{lost: [{2, 1, :exact}, {7, 3, :upper_bound}]})
      [%{from: 2, count: 1, bound: "exact"}, %{from: 7, count: 3, bound: "upper_bound"}]
      iex> Malachi.Metadata.lost_detail(%{state: :active})
      []
  """
  @spec lost_detail(map()) :: [%{from: non_neg_integer(), count: pos_integer(), bound: String.t()}]
  def lost_detail(segment),
    do: for({from, count, bound} <- lost(segment), do: %{from: from, count: count, bound: Atom.to_string(bound)})

  @doc """
  A segment's sequence within its range (the broker's `{range_id, seq}` id shape), which with the
  range's seq names the segment's on-disk directory; `nil` for foreign id shapes.
  """
  @spec segment_seq(segment_id()) :: non_neg_integer() | nil
  def segment_seq({_range_id, seq}) when is_integer(seq), do: seq
  def segment_seq(_id), do: nil

  @doc """
  The display form of a replica reference. The primary is the replica set's head (the same convention
  the broker and replication servers use), so exposing the set exposes ownership: an operator, the chaos
  harness or a routing client can see which node serves a segment. `{name, node}` collapses to the node,
  which is what identifies a broker. A pid, the shape of a single node's unnamed replication server,
  collapses to the node it runs on: an inspected pid such as `#PID<0.807.0>` names nothing an operator or a
  client can act on, and it would not match any node a client is routed to. A bare atom is a registered
  name on this node.

  ## Examples

      iex> Malachi.Metadata.broker_ref_string({Malachi.LogReplication, :"malachi@10.0.0.1"})
      "malachi@10.0.0.1"

      iex> Malachi.Metadata.broker_ref_string(self()) == Atom.to_string(node())
      true

  """
  @spec broker_ref_string(broker() | nil) :: String.t() | nil
  def broker_ref_string(nil), do: nil
  def broker_ref_string({_name, node}) when is_atom(node), do: Atom.to_string(node)
  def broker_ref_string(ref) when is_pid(ref), do: Atom.to_string(node(ref))
  def broker_ref_string(ref) when is_atom(ref), do: Atom.to_string(ref)
  def broker_ref_string(ref), do: inspect(ref)

  defp groups_of_topic(state, topic_name), do: state |> group_names(topic_name) |> Enum.map(&Text.printable/1)

  @doc """
  Whether `topic` is not here because a split took its part of the ring from this vnode: another vnode may hold it,
  so its absence says nothing about whether it exists.
  """
  @spec ceded_topic?(t(), topic_name()) :: boolean()
  def ceded_topic?(%__MODULE__{} = state, topic),
    do: not is_map_key(state.topics, topic) and Enum.any?(state.ceded_arcs, &in_arc?(&1, topic))

  @doc "The consumer groups that committed a position on `topic`, sorted, by the bytes each one named itself with."
  @spec group_names(t(), topic_name()) :: [group()]
  def group_names(%__MODULE__{} = state, topic),
    do: Enum.sort(for {group, ^topic} <- Map.keys(state.committed_offsets), do: group)

  @doc """
  The binding of `topic` (`t:binding/0`) as a compare-and-set bind checks it, or `nil` when no such topic.

      iex> {state, {:ok, _root}} = Malachi.Metadata.apply(Malachi.Metadata.new(), {:create_topic, "t", 0})
      iex> Malachi.Metadata.binding(state, "t")
      %{root: 0, policy: nil}
      iex> Malachi.Metadata.binding(state, "missing")
      nil
  """
  @spec binding(t(), topic_name()) :: binding() | nil
  def binding(%__MODULE__{} = state, topic) do
    case Map.fetch(state.topics, topic) do
      {:ok, record} -> topic_binding(record, Map.get(state.topic_ranges, topic, @empty_set))
      :error -> nil
    end
  end

  @doc """
  `binding/2` from a topic's record and its range ids: what a reader that projected only `topics` and
  `topic_ranges` out of a vnode's state can compute, the same way the vnode does.
  """
  @spec topic_binding(%{policy: policy_name() | nil}, Enumerable.t(range_id())) :: binding()
  def topic_binding(%{} = record, range_ids),
    do: %{root: root_seq_of_ids(range_ids), policy: Map.get(record, :policy)}

  defp bind_policy(state, topic, policy_name) do
    cond do
      not Map.has_key?(state.topics, topic) ->
        {state, {:error, :no_such_topic}}

      policy_name != nil and not Policy.valid_name?(policy_name) ->
        {state, {:error, :invalid_policy}}

      true ->
        topics = Map.update!(state.topics, topic, fn topic -> %{topic | policy: policy_name} end)
        {%{state | topics: topics}, :ok}
    end
  end

  @doc """
  The topics bound to the policy `name`, sorted.

  What an administrator deleting a policy needs to see first: every topic here would stop expiring once
  the name no longer resolves. Sorted explicitly, because `state.topics` iterates in hash order above 32
  keys.
  """
  @spec topics_bound_to(t(), policy_name()) :: [topic_name()]
  def topics_bound_to(%__MODULE__{} = state, name) do
    state.topics |> Map.values() |> Enum.filter(&(&1.policy == name)) |> Enum.map(& &1.name) |> Enum.sort()
  end

  @doc """
  The NAME of the policy `topic` points at, or `nil` if it points at none or the topic is unknown.

  The binding stays here, and only the binding: which policy a topic uses is a fact about that topic,
  so it travels with the topic when a vnode split moves it. `Malachi.Cluster.PolicyStore` resolves the
  name to the definition.
  """
  @spec topic_policy_name(t(), topic_name()) :: policy_name() | nil
  def topic_policy_name(%__MODULE__{} = state, topic) do
    case Map.get(state.topics, topic) do
      %{policy: name} when is_binary(name) -> name
      _topic_without_policy_or_unknown -> nil
    end
  end

  # --- legal hold (#307) ---

  # The commands a hold refuses: every one that removes a held topic's data from the control plane.
  # `:delete_segment` is here although retention never expires a held topic, because a sweep computes
  # its plan from a read that can predate the hold: refusing the delete is what makes a hold the cluster
  # acknowledged keep the data from that moment on, whatever a sweep in flight decided earlier.
  # `:seal_blocked_segment` is here because it gives up whatever the replicas that did not answer hold.
  @refused_while_held [:delete_topic, :retire_topic, :set_range_starts, :delete_segment, :seal_blocked_segment]

  # The longest text a hold stores in its reason or actor, in bytes. Both end up in the audit trail and
  # in log lines; a bound keeps either from carrying a document into every replica's state.
  @max_hold_text_bytes 1024

  @doc """
  The legal hold on `topic`, or `nil` when it is not held or is unknown.

  A held topic's data stays: retention expires none of its segments
  (`Malachi.Cluster.Retention.plan/5`), and the control plane refuses to delete the topic, to delete one
  of its segments or to move its logical start (`{:error, :legal_hold}`) until the hold is released.
  """
  @spec legal_hold(t(), topic_name()) :: legal_hold() | nil
  def legal_hold(%__MODULE__{} = state, topic) do
    case Map.get(state.topics, topic) do
      %{legal_hold: hold} -> hold
      _not_held_or_unknown -> nil
    end
  end

  @doc """
  Whether `text` is acceptable as a hold's reason or actor: valid UTF-8 of 1 to #{@max_hold_text_bytes}
  bytes with no control, format or line/paragraph separator character.

  The text is written verbatim into the audit trail and log lines, so a newline (or any character that
  renders as one, or reorders what follows it) would let a caller forge an entry there.

  ## Examples

      iex> Malachi.Metadata.valid_hold_text?("case 2026-114, retain until released")
      true

      iex> Malachi.Metadata.valid_hold_text?("line one\\nforged line")
      false

      iex> Malachi.Metadata.valid_hold_text?("")
      false

  """
  @spec valid_hold_text?(term()) :: boolean()
  def valid_hold_text?(text) when is_binary(text) and byte_size(text) in 1..@max_hold_text_bytes//1,
    do: String.valid?(text) and not String.match?(text, ~r/[\p{Cc}\p{Cf}\p{Zl}\p{Zp}]/u)

  def valid_hold_text?(_text), do: false

  defp refused_while_held?(state, command, topic),
    do: elem(command, 0) in @refused_while_held and legal_hold(state, topic) != nil

  defp set_topic_hold(state, topic, request, at_ms) do
    with {:ok, current} <- fetch_topic(state, topic),
         {:ok, updated} <- change_hold(current, request, at_ms) do
      {%{state | topics: Map.put(state.topics, topic, updated)}, :ok}
    else
      {:error, _reason} = error -> {state, error}
    end
  end

  defp fetch_topic(state, topic) do
    case Map.fetch(state.topics, topic) do
      {:ok, current} -> {:ok, current}
      :error -> {:error, :no_such_topic}
    end
  end

  # Releasing removes the key, so a released topic is again exactly the shape of one never held.
  defp change_hold(current, nil, _at_ms) do
    if Map.has_key?(current, :legal_hold),
      do: {:ok, Map.delete(current, :legal_hold)},
      else: {:error, :not_held}
  end

  defp change_hold(current, %{reason: reason, actor: actor} = request, at_ms)
       when map_size(request) == 2 and is_integer(at_ms) and at_ms >= 0 do
    cond do
      Map.has_key?(current, :legal_hold) -> {:error, :already_held}
      not (valid_hold_text?(reason) and valid_hold_text?(actor)) -> {:error, :invalid_hold}
      true -> {:ok, Map.put(current, :legal_hold, %{reason: reason, actor: actor, since_ms: at_ms})}
    end
  end

  # No timestamp from the log entry, or a request of any other shape: nothing every replica could store
  # identically, so nothing is stored.
  defp change_hold(_current, _request, _at_ms), do: {:error, :invalid_hold}

  # --- migration (vnode split) ---

  # A part of the ring: equal bounds would be the whole of it, which no split takes.
  defp arc?({from, to, ring_size}) when is_integer(from) and is_integer(to) and is_integer(ring_size),
    do: from != to and from in 0..(ring_size - 1)//1 and to in 0..(ring_size - 1)//1 and ring_size <= @max_ring_size

  defp arc?(_other), do: false

  @doc """
  A **read-only** snapshot of a topic's full metadata: topic + all its ranges/segments + its consumer
  groups' committed offsets (keyed by group, the topic implied): as a `topic_export`, or `nil` if the
  topic is absent. This is what a **copy-first** vnode split reads and `insert_topic/2`s into the new
  vnode *before* `extract_topic/2` removes it from the source, so a failed migration never loses a topic.

  The process each segment was opened with (`:opened_by`) stays behind. This release forgets it when a segment changes
  leader and an older one does not know to, so in a vnode that still has an older member the two would hold different
  states. A segment that is active during the move loses its proof, and waits for a replica or an operator if blocked.
  """
  @spec export_topic(t(), topic_name()) :: topic_export() | nil
  def export_topic(%__MODULE__{} = state, name) do
    case Map.fetch(state.topics, name) do
      :error ->
        nil

      {:ok, topic} ->
        range_ids = for {id, range} <- state.ranges, range.topic == name, into: MapSet.new(), do: id
        ranges = Map.take(state.ranges, MapSet.to_list(range_ids))

        segments =
          for {id, segment} <- state.segments,
              MapSet.member?(range_ids, segment.range_id),
              into: %{},
              do: {id, Map.delete(segment, :opened_by)}

        offsets = for {{group, ^name}, offs} <- state.committed_offsets, into: %{}, do: {group, offs}
        fences = for {{group, ^name}, fence} <- state.group_fences, into: %{}, do: {group, fence}

        export = %{topic: topic, ranges: ranges, segments: segments, offsets: offsets}
        export = if fences == %{}, do: export, else: Map.put(export, :fences, fences)
        Map.put(export, :export_format, topic_export_format(topic, ranges, segments, fences))
    end
  end

  # The lowest format whose reader understands everything this export carries: a member below it would
  # store state it cannot act on (see `@export_format`).
  defp topic_export_format(topic, ranges, segments, fences) do
    cond do
      Enum.any?(segments, fn {_id, segment} -> Map.has_key?(segment, :expiry) end) -> 21
      Enum.any?(ranges, fn {_id, range} -> ttl_span(range) != nil end) -> 21
      Enum.any?(segments, fn {_id, segment} -> sealed_blocked?(segment) end) -> 18
      Enum.any?(segments, fn {_id, segment} -> lost(segment) != [] end) -> 15
      Map.has_key?(topic, :legal_hold) -> 11
      Enum.any?(segments, fn {_id, segment} -> segment_format(segment) == :batch end) -> 10
      Enum.any?(ranges, fn {_id, range} -> logical_start(range) > 0 end) -> 9
      fences != %{} -> 8
      true -> 0
    end
  end

  @doc """
  Removes a topic and all its ranges/segments, and its consumer groups' committed offsets:
  from `state`, returning `{state_without_topic, export}` (or `{state, nil}` if the topic is
  absent). The export can be re-inserted on another vnode with `insert_topic/2`: this is how
  a vnode split migrates a topic's metadata to a new vnode. Offsets ride along (keyed by group,
  the topic implied) so a consumer group keeps its committed position across a split.
  """
  @spec extract_topic(t(), topic_name()) :: {t(), topic_export() | nil}
  def extract_topic(%__MODULE__{} = state, name) do
    case export_topic(state, name) do
      nil ->
        {state, nil}

      export ->
        range_ids = Map.keys(export.ranges)

        remaining =
          %{
            forget_groups(state, name)
            | topics: Map.delete(state.topics, name),
              ranges: Map.drop(state.ranges, range_ids),
              segments: Map.drop(state.segments, Map.keys(export.segments)),
              # the topic is gone, so drop any migration fence it held
              migrating: Map.delete(state.migrating, name)
          }
          |> index_forget_topic(name, range_ids)

        {remaining, export}
    end
  end

  @doc """
  Inserts a topic `export` (from `extract_topic/2`) into `state`. Range ids are globally
  unique (`{topic, seq}`), so merged ranges never collide with another topic's.

  Segment ids, however, are caller-supplied and independent of range ids: this merges them
  by id, so a segment id that already exists in `state` is **overwritten**. Migration is
  therefore safe only if segment ids are globally unique across the cluster (the
  broker-assigned contract, see `register_segment` in `apply/3`).
  """
  @spec insert_topic(t(), topic_export()) :: t()
  def insert_topic(%__MODULE__{} = state, export) do
    name = export.topic.name
    # re-key the exported per-group offsets back to {group, topic}; default `%{}` tolerates an older
    # export (e.g. an :insert_topic command logged before offsets rode along)
    offsets = for {group, offs} <- Map.get(export, :offsets, %{}), into: %{}, do: {{group, name}, offs}
    fences = for {group, fence} <- Map.get(export, :fences, %{}), into: %{}, do: {{group, name}, fence}

    state = %{
      state
      | topics: Map.put(state.topics, name, export.topic),
        ranges: Map.merge(state.ranges, export.ranges),
        segments: Map.merge(state.segments, Map.new(export.segments, fn {id, seg} -> {id, with_opened_at(seg)} end)),
        committed_offsets: Map.merge(state.committed_offsets, offsets),
        group_fences: Map.merge(state.group_fences, fences)
    }

    state = Enum.reduce(export.ranges, state, fn {id, range}, s -> index_add_range(s, range.topic, id) end)
    Enum.reduce(export.segments, state, fn {id, seg}, s -> index_add_segment(s, seg.range_id, id) end)
  end

  # --- internals: group fence ---

  # A group coordinator opening a group of a topic: it starts the group's next epoch, so every generation
  # it hands out is above every generation an earlier coordinator of the group handed out. Only the first
  # opening is timed: a consumer that keeps restarting without ever committing is not one making progress.
  defp open_group(state, {group, topic} = key, at_ms) do
    fence = group_fence(state, group, topic)
    fence = %{fence | epoch: fence.epoch + 1}
    fence = if is_integer(at_ms), do: Map.put_new(fence, :opened_at, at_ms), else: fence
    {%{state | group_fences: Map.put(state.group_fences, key, fence)}, {:ok, fence.epoch}}
  end

  # A group member's commit, taken at `generation`. Its coordinator checked the generation when it was
  # asked, but the commit reaches the log later, and by then the range may have moved to another member
  # that committed it already: a generation names its coordinator's epoch above the rebalance count, and
  # both only grow, so a range committed at a higher generation than this one refuses it whole, here,
  # where every commit is ordered. A generation of an epoch below the group's last opening comes from a
  # coordinator another one has superseded, which is refused apart (`:stale_epoch`) so that coordinator
  # opens the group again. Otherwise the positions merge as the plain commit merges them and each range
  # remembers this generation, pruned alike.
  defp commit_at_generation(state, {group, topic} = key, offsets, generation, at_ms) do
    fence = group_fence(state, group, topic)

    cond do
      Bitwise.bsr(generation, 32) < fence.epoch ->
        {state, {:error, :stale_epoch}}

      Enum.any?(offsets, fn {range_id, _position} -> Map.get(fence.generations, range_id, 0) > generation end) ->
        {state, {:error, :stale_generation}}

      true ->
        fence = if is_integer(at_ms), do: Map.put(fence, :last_commit_at, at_ms), else: fence
        {fenced_commit(state, key, offsets, generation, fence), :ok}
    end
  end

  # Positions and generations are both pruned of retired ranges with one look at the topic's active ranges. What
  # is pruned of the positions stays in the fence as `left_at`.
  defp fenced_commit(state, {group, topic} = key, offsets, generation, fence) do
    keep? = active_range_filter(state, topic)
    {committed, retired} = state |> committed_offsets(group, topic) |> Map.merge(offsets) |> Map.split_with(keep?)
    fence = put_left_at(fence, left_at(state, fence, committed, retired))

    generations =
      fence.generations
      |> Map.merge(Map.new(offsets, fn {range_id, _position} -> {range_id, generation} end))
      |> Map.filter(keep?)

    %{
      state
      | committed_offsets: Map.put(state.committed_offsets, key, committed),
        group_fences: Map.put(state.group_fences, key, %{fence | generations: generations})
    }
  end

  # Where the group stood in the retired ranges it has not moved on from. A commit in a range says what is left
  # of everything that range descends from, so those go, which keeps at most one entry per branch of the topic.
  # So does a range the topic never had, which a commit may name.
  defp left_at(state, fence, committed, retired) do
    case Map.merge(Map.get(fence, :left_at, %{}), retired) do
      none when none == %{} ->
        none

      left ->
        passed =
          for positions <- [committed, left],
              {range_id, _position} <- positions,
              %{parents: parents} <- [Map.get(state.ranges, range_id)],
              id <- parents,
              into: MapSet.new(),
              do: id

        Map.filter(left, fn {range_id, _position} ->
          is_map_key(state.ranges, range_id) and not MapSet.member?(passed, range_id)
        end)
    end
  end

  defp put_left_at(fence, none) when none == %{}, do: Map.delete(fence, :left_at)
  defp put_left_at(fence, left), do: Map.put(fence, :left_at, left)

  # A segment exported before segments carried `opened_at` has no such key. It is completed with `nil`
  # (no known opening time, so the segment is due for an age roll) rather than left out, so every
  # reader can match the field strictly.
  defp with_opened_at(segment), do: Map.put_new(segment, :opened_at, nil)

  # --- internals: topic ---

  @doc """
  Whether `name` is a topic name the control plane accepts: `[A-Za-z0-9._-]+`, never `.` or `..`.
  Topic names are used in file paths (range log directories), so the allowlist prevents path traversal at
  the data plane. `Malachi.AdminCall.check_topic/1` applies the same rule to every administrative request.

      iex> Malachi.Metadata.valid_topic_name?("orders.v2")
      true
      iex> Malachi.Metadata.valid_topic_name?("a/b")
      false
  """
  @spec valid_topic_name?(term()) :: boolean()
  def valid_topic_name?(name) do
    is_binary(name) and name not in ["", ".", ".."] and name =~ ~r/\A[A-Za-z0-9._-]+\z/
  end

  defp create_topic_with_bits(state, name, keyspace_bits) do
    case Keyspace.size_for_bits(keyspace_bits) do
      {:error, :out_of_range} -> {state, {:error, :invalid_keyspace_bits}}
      {:ok, keyspace_size} -> create_topic(state, name, keyspace_size)
    end
  end

  defp create_topic(state, name, keyspace_size) do
    # The root takes the first seq no deleted topic used (0 while none was retired), and the topic counts its
    # own ranges from there.
    root_seq = state.range_seq_floor
    root_id = {name, root_seq}
    topic = %{name: name, keyspace_size: keyspace_size, state: :active, next_range_seq: root_seq + 1, policy: nil}

    root_range = %{
      id: root_id,
      topic: name,
      key_start: 0,
      key_end: keyspace_size,
      keyspace_size: keyspace_size,
      state: :active,
      parents: []
    }

    state = %{
      state
      | topics: Map.put(state.topics, name, topic),
        ranges: Map.put(state.ranges, root_id, root_range)
    }

    {index_add_range(state, name, root_id), {:ok, root_id}}
  end

  # The topic, its ranges and its segments out of the state.
  defp drop_topic(state, name) do
    range_ids = range_ids_of_topic(state, name)
    segment_ids = Enum.flat_map(range_ids, &segment_ids_of_range(state, &1))

    index_forget_topic(
      %{
        state
        | topics: Map.delete(state.topics, name),
          ranges: Map.drop(state.ranges, range_ids),
          segments: Map.drop(state.segments, segment_ids)
      },
      name,
      range_ids
    )
  end

  # `drop_topic/2` with everything that would reach a topic created later under the same name: its groups'
  # positions and fences go, and the floors rise past its range seqs and its groups' epochs.
  defp retire_topic(state, name) do
    past_epoch =
      for {{_group, ^name}, %{epoch: epoch}} <- state.group_fences, reduce: 0, do: (past -> max(past, epoch + 1))

    state
    |> raise_floors(Map.fetch!(state.topics, name).next_range_seq, past_epoch)
    |> drop_topic(name)
    |> forget_groups(name)
  end

  defp raise_floors(state, range_seq, group_epoch) do
    %{
      state
      | range_seq_floor: max(state.range_seq_floor, range_seq),
        group_epoch_floor: max(state.group_epoch_floor, group_epoch)
    }
  end

  defp forget_groups(state, name) do
    other_topic? = fn {{_group, topic}, _value} -> topic != name end

    %{
      state
      | committed_offsets: Map.filter(state.committed_offsets, other_topic?),
        group_fences: Map.filter(state.group_fences, other_topic?)
    }
  end

  # Seals only the topic's ranges (O(k) via the index), returning the updated `ranges` map.
  defp seal_topic_ranges(state, name) do
    state
    |> range_ids_of_topic(name)
    |> Enum.reduce(state.ranges, fn id, ranges -> Map.update!(ranges, id, &%{&1 | state: :sealed}) end)
  end

  # The range ids of a topic / the segment ids of a range, straight from the reverse index (O(1)+O(k)).
  defp range_ids_of_topic(state, name), do: state.topic_ranges |> Map.get(name, @empty_set) |> MapSet.to_list()

  # Drops committed offsets whose range is no longer active (a retired split/merge parent).
  defp prune_offsets(state, topic, offsets), do: Map.filter(offsets, active_range_filter(state, topic))

  # Whether a `{range_id, _}` entry names an active range of `topic`. With no ranges index yet (committed
  # before the topic exists) every entry does but those below the floor: the range of a retired topic, which
  # no topic created from now on has.
  defp active_range_filter(state, topic) do
    if Map.has_key?(state.topic_ranges, topic) do
      active = active_range_id_set(state, topic)
      fn {range_id, _value} -> MapSet.member?(active, range_id) end
    else
      fn
        {{_topic, seq}, _value} when is_integer(seq) -> seq >= state.range_seq_floor
        _entry -> true
      end
    end
  end

  defp active_range_id_set(state, topic) do
    state
    |> range_ids_of_topic(topic)
    |> Enum.filter(fn range_id -> Map.fetch!(state.ranges, range_id).state == :active end)
    |> MapSet.new()
  end

  defp segment_ids_of_range(state, range_id),
    do: state.range_segments |> Map.get(range_id, @empty_set) |> MapSet.to_list()

  # --- internals: secondary index maintenance ---
  # Every membership change to `ranges`/`segments` mirrors into the reverse indexes here, so they stay
  # exactly equal to what a scan would return. An entry is dropped once its set empties, so a missing key
  # reads as "no members" (matching the scan, which returns []).

  defp index_add_range(state, topic, range_id) do
    topic_ranges = Map.update(state.topic_ranges, topic, MapSet.new([range_id]), &MapSet.put(&1, range_id))
    %{state | topic_ranges: topic_ranges}
  end

  defp index_add_segment(state, range_id, segment_id) do
    range_segments = Map.update(state.range_segments, range_id, MapSet.new([segment_id]), &MapSet.put(&1, segment_id))
    %{state | range_segments: range_segments}
  end

  defp index_forget_segment(state, range_id, segment_id) do
    %{state | range_segments: drop_from_index(state.range_segments, range_id, segment_id)}
  end

  # Forgets a whole topic: its `topic_ranges` entry and the `range_segments` entries of all its ranges.
  defp index_forget_topic(state, topic, range_ids) do
    %{
      state
      | topic_ranges: Map.delete(state.topic_ranges, topic),
        range_segments: Map.drop(state.range_segments, range_ids)
    }
  end

  # Removes `member` from the set at `key`, dropping the key entirely once its set is empty.
  defp drop_from_index(index, key, member) do
    case Map.fetch(index, key) do
      :error ->
        index

      {:ok, set} ->
        set = MapSet.delete(set, member)
        if MapSet.size(set) == 0, do: Map.delete(index, key), else: Map.put(index, key, set)
    end
  end

  # --- internals: range split/merge ---

  defp do_split_range(state, range) do
    {state, [left_id, right_id]} = allocate_range_ids(state, range.topic, 2)
    midpoint = Keyspace.split_point(range.key_start, range.key_end)
    parents = range.parents ++ [range.id]

    left = child_range(left_id, range, range.key_start, midpoint, parents)
    right = child_range(right_id, range, midpoint, range.key_end, parents)

    ranges =
      state.ranges
      |> Map.put(range.id, %{range | state: :sealed})
      |> Map.put(left_id, left)
      |> Map.put(right_id, right)

    state =
      %{state | ranges: ranges}
      |> index_add_range(range.topic, left_id)
      |> index_add_range(range.topic, right_id)

    {state, {:ok, left_id, right_id}}
  end

  defp do_merge_ranges(state, range_a, range_b) do
    {state, [child_id]} = allocate_range_ids(state, range_a.topic, 1)
    union_start = min(range_a.key_start, range_b.key_start)
    union_end = max(range_a.key_end, range_b.key_end)
    parents = Enum.uniq(range_a.parents ++ range_b.parents ++ [range_a.id, range_b.id])

    child = child_range(child_id, range_a, union_start, union_end, parents)

    ranges =
      state.ranges
      |> Map.put(range_a.id, %{range_a | state: :sealed})
      |> Map.put(range_b.id, %{range_b | state: :sealed})
      |> Map.put(child_id, child)

    state = index_add_range(%{state | ranges: ranges}, range_a.topic, child_id)
    {state, {:ok, child_id}}
  end

  # Allocates `count` fresh range ids `{topic, seq}` from the topic's per-topic counter,
  # returning the bumped state and the ids in order.
  defp allocate_range_ids(state, topic_name, count) do
    topic = Map.fetch!(state.topics, topic_name)
    first_seq = topic.next_range_seq
    ids = for seq <- first_seq..(first_seq + count - 1)//1, do: {topic_name, seq}
    topics = Map.put(state.topics, topic_name, %{topic | next_range_seq: first_seq + count})
    {%{state | topics: topics}, ids}
  end

  defp child_range(id, parent_range, key_start, key_end, parents) do
    %{
      id: id,
      topic: parent_range.topic,
      key_start: key_start,
      key_end: key_end,
      keyspace_size: parent_range.keyspace_size,
      state: :active,
      parents: parents
    }
  end

  defp check_mergeable(range_a, range_b) do
    cond do
      range_a.topic != range_b.topic -> {:error, :different_topic}
      not buddies?(range_a, range_b) -> {:error, :not_buddies}
      true -> :ok
    end
  end

  defp buddies?(range_a, range_b) do
    range_a.keyspace_size == range_b.keyspace_size and
      Keyspace.buddies?(range_a.key_start, range_a.key_end, range_b.key_start, range_b.key_end)
  end

  # --- internals: lookups / segment update ---

  # Whether the range already has a write head. Checked before the offset bound rather than folded
  # into it, because the two answer different questions: this one is about how many segments may be
  # open at once, the other about where a new one may start.
  defp active_segment?(state, range_id) do
    state |> segments_of_range(range_id) |> Enum.any?(&(&1.state == :active))
  end

  defp forget_segment(state, segment) do
    index_forget_segment(
      %{state | segments: Map.delete(state.segments, segment.id)},
      segment.range_id,
      segment.id
    )
  end

  # A segment removed for its messages' TTL extends the stretch its range remembers when it touches it, on either side
  # (a sweep whose first removal was refused makes it later), and replaces it otherwise.
  defp remember_ttl(state, %{range_id: range_id, start_offset: from, length: length}) do
    to = from + length

    update_range(state, range_id, fn range ->
      span =
        case ttl_span(range) do
          {first, ^from} -> {first, to}
          {^to, last} -> {from, last}
          _apart_or_none -> {from, to}
        end

      Map.put(range, :ttl_span, span)
    end)
  end

  # Records removed for any other reason past that stretch: the range forgets it, so that its end is where the range's
  # records ended whenever nothing is stored any more, and what was lost past it never passes for a TTL.
  defp forget_ttl_below(state, %{range_id: range_id, start_offset: from}) do
    case state.ranges do
      %{^range_id => %{ttl_span: {_first, to}}} when from >= to ->
        update_range(state, range_id, &Map.delete(&1, :ttl_span))

      _none_or_above ->
        state
    end
  end

  defp update_range(state, range_id, update) do
    case state.ranges do
      %{^range_id => range} -> %{state | ranges: Map.put(state.ranges, range_id, update.(range))}
      _unknown -> state
    end
  end

  # Whether `start_offset` would leave the range's segments failing to tile its offsets: either below
  # where they end (overlap) or above it (gap).
  #
  # A range with nothing to be contiguous with imposes nothing. That is not only the first segment: a
  # range whose sealed segments have all been dropped by retention still has a frontend counting from
  # where it left off, and demanding that it restart at zero would break the next produce for good.
  defp discontiguous?(state, range_id, start_offset) do
    case range_end(state, range_id) do
      nil -> false
      offset -> start_offset != offset
    end
  end

  # Where a range's SEALED segments end, or nil when it has none. An active segment is handled by
  # `active_segment?/2` instead, since its end is unknown to the metadata and treating its start as an
  # end would be a bound that quietly admits the overlap it looks like it is checking for.
  defp range_end(state, range_id) do
    state
    |> segments_of_range(range_id)
    |> Enum.filter(&is_integer(&1.length))
    |> Enum.map(&(&1.start_offset + &1.length))
    |> Enum.max(fn -> nil end)
  end

  # Why a registration was refused, with what the caller did not count on when that is the reason. It asked to start
  # where the range ends as far as it knows, so that is every segment that is open or ends there or later: what the
  # range did since the caller's view was read, about a second at most in a healthy cluster.
  defp with_segments_ahead(state, range_id, segment_id, start_offset, reason)
       when reason in [:segment_exists, :segment_overlap, :active_segment_exists] do
    ahead? = &(&1.id == segment_id or &1.state == :active or &1.start_offset + (&1.length || 0) >= start_offset)

    case Enum.filter(segments_of_range(state, range_id), ahead?) do
      [] -> reason
      segments -> {:range_ahead, reason, Enum.sort_by(segments, &{&1.start_offset, &1.id})}
    end
  end

  defp with_segments_ahead(_state, _range_id, _segment_id, _start_offset, reason), do: reason

  # The insert itself. Every precondition (the range accepts writes, the id is free, the range has no
  # write head, the offset is above what is sealed) is settled by the caller.
  # A record segment carries no `:format` and no `:stored_bytes`: it is what every segment was before formats
  # existed, its stored size is its logical size, and `segment_format/1` and `stored_bytes/1` answer for it.
  defp register_new_segment(state, range_id, {segment_id, format}, replica_set, start_offset, opened_at) do
    segment = %{
      id: segment_id,
      range_id: range_id,
      replica_set: replica_set,
      state: :active,
      start_offset: start_offset,
      length: nil,
      byte_size: nil,
      sealed_at: nil,
      opened_at: opened_at
    }

    segment = if format == :batch, do: Map.merge(segment, %{format: :batch, stored_bytes: nil}), else: segment

    state = %{state | segments: Map.put(state.segments, segment_id, segment)}
    {index_add_segment(state, range_id, segment_id), :ok}
  end

  defp check_topic_exists(state, topic),
    do: if(Map.has_key?(state.topics, topic), do: :ok, else: {:error, :no_such_topic})

  # `{:ok, %{range_id => {from, to}}}` for the starts that can all be applied, or the first refusal in
  # range id order (deterministic, so every replica answers the same).
  defp check_range_starts(state, topic, starts) do
    starts
    |> Enum.sort()
    |> Enum.reduce_while({:ok, %{}}, fn {range_id, offset}, {:ok, moves} ->
      case check_range_start(state, topic, range_id, offset) do
        {:ok, move} -> {:cont, {:ok, Map.put(moves, range_id, move)}}
        {:error, _reason} = error -> {:halt, error}
      end
    end)
  end

  # The start only moves forward: an offset at or below the current start moves nothing for that range and
  # answers `{from, from}`, so a purge resolved from a cache that is behind the log (it saw a lower start)
  # still moves the ranges it can rather than being refused whole.
  defp check_range_start(state, topic, range_id, offset) do
    with :ok <- check_offset(offset),
         {:ok, range} <- fetch_topic_range(state, topic, range_id),
         from = logical_start(range),
         to = max(from, offset),
         :ok <- check_within_end(state, range_id, to) do
      {:ok, {from, to}}
    end
  end

  defp check_offset(offset) when is_integer(offset) and offset >= 0, do: :ok
  defp check_offset(_offset), do: {:error, :invalid_offset}

  defp fetch_topic_range(state, topic, range_id) do
    case Map.fetch(state.ranges, range_id) do
      {:ok, %{topic: ^topic} = range} -> {:ok, range}
      {:ok, _other_topic} -> {:error, :range_topic_mismatch}
      :error -> {:error, :no_such_range}
    end
  end

  # The control plane knows a range's end only where it is sealed: with an active segment the end is in
  # the data plane, and the broker that owns the range checks the live end before it submits
  # (`Malachi.Broker.set_range_starts/3`). A range whose sealed segments retention dropped entirely has
  # no known end either, so nothing bounds it here, as `discontiguous?/3` reasons for registration.
  defp check_within_end(state, range_id, offset) do
    if active_segment?(state, range_id),
      do: :ok,
      else: check_within_sealed_end(range_end(state, range_id), offset)
  end

  defp check_within_sealed_end(nil, _offset), do: :ok
  defp check_within_sealed_end(range_end, offset) when offset <= range_end, do: :ok
  defp check_within_sealed_end(_range_end, _offset), do: {:error, :start_past_end}

  defp fetch_active_range(state, range_id) do
    case Map.fetch(state.ranges, range_id) do
      :error -> {:error, :no_such_range}
      {:ok, %{state: :sealed}} -> {:error, :sealed}
      {:ok, range} -> {:ok, range}
    end
  end

  defp update_segment(state, segment_id, fun) do
    case Map.fetch(state.segments, segment_id) do
      :error -> {state, {:error, :no_such_segment}}
      {:ok, segment} -> {%{state | segments: Map.put(state.segments, segment_id, fun.(segment))}, :ok}
    end
  end
end
