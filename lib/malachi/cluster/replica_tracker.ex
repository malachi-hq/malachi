defmodule Malachi.Cluster.ReplicaTracker do
  @moduledoc """
  Pure quorum-commit tracking for the replication of a **single segment**, the deterministic
  core of the data-plane replication mechanism, with no processes or network.

  A segment is replicated across an ordered `replica_set` (chosen by `Malachi.Cluster.Placement`).
  The first broker is the **primary**: it accepts writes and forwards records to the followers.
  Each replica reports the highest offset it has durably stored (its *match offset*); this module
  folds those reports into the segment's **commit offset**: the highest offset present on a
  **quorum** (majority) of replicas, which is the point up to which the data is durable and may be
  acknowledged to producers.

  Quorum (rather than all-replicas) means a write commits once ⌊N/2⌋+1 replicas hold it,
  tolerating ⌊(N-1)/2⌋ failures without blocking on the slowest replica. The commit math does not
  single out the primary, but the primary is not always ahead: under group commit it reports its own
  durable end only on its flush tick, so followers can form the quorum first. A reply to the producer
  therefore also needs the primary's own durable ack, which `acked?/3` answers.

  This is the counterpart, for segment *data*, of the deterministic `Malachi.Metadata` machine for
  *metadata*: the subtle "what is committed" logic lives here, pure and property-tested, before any
  transport (primary → followers over distributed Erlang) is wired on top. Primary failover and
  replica-set changes are a later concern; this models a fixed replica set.
  """

  alias Malachi.Metadata

  @typedoc "The highest contiguous offset a replica has durably stored."
  @type offset :: non_neg_integer()

  @type t :: %__MODULE__{
          replica_set: [Metadata.broker()],
          match: %{Metadata.broker() => offset()}
        }

  defstruct replica_set: [], match: %{}

  # A replica that has acked nothing sorts below any real (non-negative) offset.
  @none -1

  @doc """
  Builds a tracker for a segment replicated across `replica_set` (the first broker is the
  primary). Duplicates are ignored. Raises `ArgumentError` on an empty/invalid replica set:
  `Malachi.Cluster.Placement.place/3` always yields a non-empty, distinct set.
  """
  @spec new([Metadata.broker()]) :: t()
  def new(replica_set) when is_list(replica_set) do
    case Enum.uniq(replica_set) do
      [] -> raise ArgumentError, "replica_set must be a non-empty list of brokers"
      replicas -> %__MODULE__{replica_set: replicas, match: %{}}
    end
  end

  @doc "The primary broker (the first of the replica set), which accepts writes."
  @spec primary(t()) :: Metadata.broker()
  def primary(%__MODULE__{replica_set: [primary | _]}), do: primary

  @doc "The number of replicas that must hold an offset for it to commit (a strict majority)."
  @spec quorum(t()) :: pos_integer()
  def quorum(%__MODULE__{replica_set: replica_set}), do: quorum_size(length(replica_set))

  @doc """
  The acknowledgement quorum for a replica set of `replicas` members: a strict majority. The one place the
  rule lives, since `Malachi.Cluster.Failover` derives from it how many answers a seal needs, and the two
  must move together for a seal never to discard an acknowledged write.

      iex> Enum.map(1..5, &Malachi.Cluster.ReplicaTracker.quorum_size/1)
      [1, 2, 2, 3, 3]
  """
  @spec quorum_size(pos_integer()) :: pos_integer()
  def quorum_size(replicas) when is_integer(replicas) and replicas > 0, do: div(replicas, 2) + 1

  @doc """
  The fewest replicas a new ACTIVE segment may be placed on, or `nil` when there is no floor: the
  acknowledgement quorum of the effective replication factor, which is `replication_factor` capped by the
  number of brokers the cluster is configured with. Only from an effective factor of three: at one or two a
  segment placed on a single broker is what the configuration asks for whenever a broker is out.

  A segment placed below it acknowledges each write from a single broker, so that broker stopping blocks
  its range, which is what the floor exists to prevent (`Malachi.Broker.replica_floor/1` refuses to open
  one, and `Malachi.Cluster.Failover` seals one that exists anyway).

      iex> for rf <- 1..5, do: Malachi.Cluster.ReplicaTracker.replica_floor(rf, 5)
      [nil, nil, 2, 3, 3]
      iex> Malachi.Cluster.ReplicaTracker.replica_floor(3, 2)
      nil
      iex> Malachi.Cluster.ReplicaTracker.replica_floor(5, 3)
      2
  """
  @spec replica_floor(pos_integer(), pos_integer()) :: pos_integer() | nil
  def replica_floor(replication_factor, cluster_size) do
    case min(replication_factor, cluster_size) do
      effective when effective >= 3 -> quorum_size(effective)
      _below_three -> nil
    end
  end

  @doc """
  Records that `broker` has durably stored up to `offset`. Monotonic: a stale report (lower than
  what was already recorded) is ignored. `{:error, :unknown_replica}` if `broker` is not in the
  replica set.
  """
  @spec ack(t(), Metadata.broker(), offset()) :: {:ok, t()} | {:error, :unknown_replica}
  def ack(%__MODULE__{} = tracker, broker, offset) when is_integer(offset) and offset >= 0 do
    if broker in tracker.replica_set do
      match = Map.update(tracker.match, broker, offset, &max(&1, offset))
      {:ok, %{tracker | match: match}}
    else
      {:error, :unknown_replica}
    end
  end

  @doc """
  The segment's commit offset: the highest offset stored on at least `quorum/1` replicas, or
  `:none` if no offset has reached a quorum yet. This is monotonic across `ack/3`s.
  """
  @spec commit_offset(t()) :: offset() | :none
  def commit_offset(%__MODULE__{} = tracker) do
    quorum = quorum(tracker)

    # The q-th largest match offset is, by definition, the highest offset held by at least q
    # replicas. Replicas that have acked nothing contribute @none, which sorts last.
    committed =
      tracker.replica_set
      |> Enum.map(fn broker -> Map.get(tracker.match, broker, @none) end)
      |> Enum.sort(:desc)
      |> Enum.at(quorum - 1)

    if committed >= 0, do: committed, else: :none
  end

  @doc "Whether `offset` is committed (stored on a quorum of replicas)."
  @spec committed?(t(), offset()) :: boolean()
  def committed?(%__MODULE__{} = tracker, offset) when is_integer(offset) and offset >= 0 do
    case commit_offset(tracker) do
      :none -> false
      committed -> committed >= offset
    end
  end

  @doc """
  Whether `broker` has reported `offset` as durably stored. False for a broker that has acked nothing
  and for one outside the replica set. Monotonic across `ack/3`s, like `committed?/2`.

      iex> alias Malachi.Cluster.ReplicaTracker
      iex> {:ok, tracker} = ReplicaTracker.ack(ReplicaTracker.new([:a, :b, :c]), :b, 4)
      iex> {ReplicaTracker.acked?(tracker, :b, 4), ReplicaTracker.acked?(tracker, :b, 5), ReplicaTracker.acked?(tracker, :a, 0)}
      {true, false, false}
  """
  @spec acked?(t(), Metadata.broker(), offset()) :: boolean()
  def acked?(%__MODULE__{} = tracker, broker, offset) when is_integer(offset) and offset >= 0 do
    Map.get(tracker.match, broker, @none) >= offset
  end
end
