defmodule Malachi.Cluster.BlockedRange do
  @moduledoc """
  Pure policy for the ranges that refuse writes because too few replicas of their active segment are left:
  which they are, where an operator may seal one, and what that seal gives up.

  `Malachi.Cluster.Failover` seals a segment on its own once `n - q + 1` of its replicas answer, because that
  many share one with every acknowledgement quorum. Below that, and without a primary that served the whole
  segment, nobody can prove where the acknowledged records end, so the range stays blocked. This module names those ranges, a segment with no replica left at all
  included (which `Malachi.Cluster.Failover.candidates/4` leaves out, having nobody to probe).

  ## Where a blocked segment may be sealed

  At the furthest end among the copies that answered. A lower one would cut records a surviving copy holds, and
  a higher one would promise records no copy can serve. The one exception is a live primary that keeps growing
  while its producers retry: what it wrote past `floor` was never acknowledged (see
  `Malachi.Cluster.ReplicationServer.seal_evidence/4`), so any end from there up is as good, and
  `t:assessment/0` carries the lowest one in `:lowest`.

  ## What it gives up

  `acknowledged_loss` is `:none` only with proof: the primary answers, its process has served the segment since
  before the segment was registered, and no consumer group is past the seal. An acknowledgement always waits for
  the primary's own durable copy, so that log holds every acknowledged record.

  In every other case it is `:unknown`. A record acknowledged by the replicas that are gone leaves no trace on
  the ones that are left, so the seal declares 2^40 offsets lost, up to `lost_end`, and the next
  segment starts there: an offset acknowledged once is never issued again for another record. The stretch is the
  same whatever the configuration. How many offsets the segment did issue depends on the roll size the node that
  led it ran with, which is one of the nodes that may be gone, and offsets cost nothing to skip.

  Consumer group positions are evidence and nothing more: they say records existed, but a consumer can commit
  any offset of its range, so no position moves `lost_end`. A group beyond it is named in `:groups_beyond` for
  the operator to accept.

  NorthGuard describes sealing a segment and moving its producers to a new one. It does not describe a lost
  majority, so sealing by hand and declaring a stretch lost are this project's own rules.
  """

  alias Malachi.Cluster.Failover
  alias Malachi.Metadata
  alias Malachi.RangeHistory

  # How many offsets a seal of unknown loss gives up: 2^40. A segment that rolled at 1 TiB in the smallest records
  # issues some 60 billion, so no roll size in use reaches it. Offsets are 64 bits, and the API's numbers stay exact
  # up to 2^53, which is some 8000 such seals of one range.
  @offset_ceiling 1_099_511_627_776

  # How much earlier than the segment a primary's process must have started to count as having served all of it.
  # The two times come from different clocks: the node's, and the one of the Raft leader that registered it.
  @clock_margin_ms 60_000

  @typedoc """
  What a copy that answered holds: where it ends, whether it is fenced, the lowest end it may be cut to without
  dropping a record its process acknowledged or found on disk (`floor`), and when that process started.
  """
  @type copy :: %{
          end_offset: non_neg_integer(),
          fenced: boolean(),
          floor: non_neg_integer(),
          started_at: integer()
        }

  @typedoc "What was learned of one replica: its copy, or why there is none to speak of."
  @type evidence ::
          {:ok, copy()} | :missing | :failed | :down | :unanswered | :unsupported | :unmeasured | :unavailable

  @typedoc """
  A blocked segment: why, and how many of its copies are still available. `:no_answer` is a segment whose copies count
  as available but that a heal pass could not seal, because too few of them answered it.
  """
  @type blocked :: %{
          segment: Metadata.segment_meta(),
          reason: :primary_dead | :copy_failed | :below_quorum | :no_answer,
          available: non_neg_integer()
        }

  @typedoc "Where each consumer group stands in a range's own records."
  @type positions :: [{Metadata.group(), non_neg_integer()}]

  @typedoc "Where a blocked segment may be sealed and what that gives up (see the moduledoc)."
  @type assessment :: %{
          answered: non_neg_integer(),
          accept: non_neg_integer(),
          lowest: non_neg_integer(),
          acknowledged_loss: :none | :unknown,
          lost_end: non_neg_integer(),
          records: {non_neg_integer(), :eq | :gte},
          groups_ahead: positions(),
          groups_beyond: positions()
        }

  @doc """
  The blocked segments of `metadata`, sorted by id: active, with fewer copies on a `live` broker and not `failed`
  than `Malachi.Cluster.Failover.seal_quorum/1` asks for. `reported` adds the ids of the segments a heal pass left
  without enough answers, whatever the view says of their brokers: a server that hangs on a live node is one.
  """
  @spec blocked(Metadata.t(), MapSet.t(), Failover.failed(), MapSet.t(Metadata.segment_id())) :: [blocked()]
  def blocked(%Metadata{} = metadata, live, failed, reported \\ MapSet.new()) do
    items =
      for {id, %{state: :active} = segment} <- metadata.segments,
          reason = blocked_reason(segment, live, failed) || (id in reported && :no_answer),
          do: %{segment: segment, reason: reason, available: available(segment, live, failed)}

    Enum.sort_by(items, & &1.segment.id)
  end

  defp blocked_reason(segment, live, failed),
    do: if(blocked?(segment, live, failed), do: Failover.candidate_reason(segment, live, failed))

  @doc """
  What an answer of `Malachi.Cluster.ReplicationServer.seal_evidence/4` about one copy, or the call's own failure, says
  of that replica.

      iex> Malachi.Cluster.BlockedRange.evidence({:error, {:storage, :eio}})
      :failed
      iex> Malachi.Cluster.BlockedRange.evidence({:error, :unknown_call})
      :unsupported
  """
  @spec evidence({:ok, copy()} | {:error, term()} | atom()) :: evidence()
  def evidence({:error, {:storage, _reason}}), do: :failed
  def evidence({:error, :unreachable}), do: :unanswered
  def evidence({:error, :unknown_call}), do: :unsupported
  def evidence({:error, _reason}), do: :unavailable
  def evidence(answer), do: answer

  @doc "Whether `segment` is active and too few of its copies are left to seal it without an operator."
  @spec blocked?(Metadata.segment_meta(), MapSet.t(), Failover.failed()) :: boolean()
  def blocked?(%{state: :active, replica_set: [_ | _] = replica_set} = segment, live, failed),
    do: not Failover.seal_quorum?(available(segment, live, failed), replica_set)

  def blocked?(_segment, _live, _failed), do: false

  defp available(segment, live, failed) do
    Enum.count(segment.replica_set, &(MapSet.member?(live, &1) and not MapSet.member?(failed, {segment.id, &1})))
  end

  @doc """
  Where every consumer group stands in the own records of each of `ranges`, in one walk of the committed
  positions, sorted by group. A group still reading a range's ancestors has read none of its own.
  """
  @spec positions(Metadata.t(), [Metadata.range_meta()]) :: %{Metadata.range_id() => positions()}
  def positions(%Metadata{} = metadata, ranges) do
    own = Map.new(ranges, &{&1.id, RangeHistory.own_index(&1)})

    found =
      for {{group, _topic}, offsets} <- metadata.committed_offsets,
          {range_id, position} <- offsets,
          {:ok, own_index} <- [Map.fetch(own, range_id)],
          {^own_index, offset} <- [RangeHistory.normalize(position)],
          do: {range_id, {group, offset}}

    found |> Enum.group_by(&elem(&1, 0), &elem(&1, 1)) |> Map.new(fn {id, list} -> {id, Enum.sort(list)} end)
  end

  @doc """
  What sealing `segment` would mean given the `evidence` of each replica and the group `positions` of its range,
  or `:no_survivor` when no copy answered with an end. `offset` is where the operator seals; without one, the
  furthest end is assumed.
  """
  @spec assess(Metadata.segment_meta(), %{term() => evidence()}, positions(), non_neg_integer() | nil) ::
          {:ok, assessment()} | :no_survivor
  def assess(segment, evidence, positions, offset \\ nil) do
    copies = for replica <- segment.replica_set, {:ok, copy} <- [Map.get(evidence, replica)], do: {replica, copy}

    if copies == [],
      do: :no_survivor,
      else: {:ok, assess_copies(segment, copies, positions, offset)}
  end

  @doc """
  Whether `segment` can be sealed where `primary`, its primary's copy, ends without losing an acknowledged record: the
  `:none` of `assess/4`, for a caller that knows of the followers only where they end (`%{replica => end_offset}`).
  """
  @spec lossless?(Metadata.segment_meta(), copy(), %{Metadata.broker() => non_neg_integer()}, positions()) :: boolean()
  def lossless?(%{replica_set: [primary | _followers]} = segment, copy, follower_ends, positions) do
    evidence =
      Map.new(follower_ends, fn {replica, held} -> {replica, {:ok, %{copy | end_offset: held, floor: held}}} end)

    match?(
      {:ok, %{acknowledged_loss: :none}},
      assess(segment, Map.put(evidence, primary, {:ok, copy}), positions, copy.end_offset)
    )
  end

  defp assess_copies(segment, copies, positions, offset) do
    furthest = copies |> Enum.map(fn {_replica, copy} -> copy.end_offset end) |> Enum.max()
    primary = primary_copy(segment, copies)
    seal_at = offset || furthest
    ahead = Enum.filter(positions, fn {_group, position} -> position > seal_at end)

    if primary != nil and complete?(segment, primary, furthest) and seal_at >= primary.floor and ahead == [] do
      %{
        answered: length(copies),
        accept: furthest,
        lowest: primary.floor,
        acknowledged_loss: :none,
        lost_end: seal_at,
        records: {0, :eq},
        groups_ahead: [],
        groups_beyond: []
      }
    else
      lost_end = seal_at + @offset_ceiling
      reached = ahead |> Enum.map(fn {_group, position} -> min(position, lost_end) end) |> Enum.max(fn -> seal_at end)

      %{
        answered: length(copies),
        accept: furthest,
        lowest: lowest(primary, copies, furthest),
        acknowledged_loss: :unknown,
        lost_end: lost_end,
        records: {reached - seal_at, :gte},
        groups_ahead: ahead,
        groups_beyond: Enum.filter(ahead, fn {_group, position} -> position > lost_end end)
      }
    end
  end

  # A set of one acknowledges on its own copy alone and keeps no commit progress, so nothing of it may be cut.
  defp primary_copy(%{replica_set: [primary | followers]}, [{primary, copy} | _rest]),
    do: if(followers == [], do: %{copy | floor: copy.end_offset}, else: copy)

  defp primary_copy(_segment, _copies), do: nil

  # The primary's log holds every acknowledged record when its process has served the whole life of the segment. A
  # copy that ends past it was written by some other primary process, which contradicts that.
  defp complete?(%{opened_at: opened_at}, primary, furthest) when is_integer(opened_at) do
    primary.started_at + @clock_margin_ms <= opened_at and primary.end_offset == furthest and
      primary.end_offset >= primary.floor
  end

  defp complete?(_segment, _primary, _furthest), do: false

  # What a follower holds may have been acknowledged by an earlier primary process, so it is never cut into. A floor
  # past every end (a primary that lost records it acknowledged) leaves the furthest end as the only choice.
  defp lowest(nil, _copies, furthest), do: furthest

  defp lowest(primary, [_primary | followers], furthest) do
    followers
    |> Enum.reduce(primary.floor, fn {_replica, copy}, lowest -> max(lowest, copy.end_offset) end)
    |> min(furthest)
  end

  @doc "How many offsets a seal of unknown loss declares lost past its own offset."
  @spec offset_ceiling() :: pos_integer()
  def offset_ceiling, do: @offset_ceiling
end
