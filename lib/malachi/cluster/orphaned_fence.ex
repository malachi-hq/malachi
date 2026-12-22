defmodule Malachi.Cluster.OrphanedFence do
  @moduledoc """
  Pure policy for the state where a segment's **store is fenced** while the control plane still calls
  it **active**: the range is closed to writes and nothing reconciles the two halves.

  `Malachi.BrokerServer`'s split and merge path closes the segment on the primary and only then
  records the seal through the control plane. Those two steps cannot be made atomic, and that is not an oversight:
  a fence has no inverse, which is the argument the whole fence design rests on, so a failed metadata
  write cannot be answered by unsealing the store. On a generic error from the second step (an `ra`
  timeout is the ordinary way to get one) `Malachi.Broker.record_seal/5` returns the broker unchanged,
  so no roll is owed and nothing retries.

  What that leaves is a produce loop with no exit: `ensure_segment/2` finds no cached segment, adopts
  the one the metadata still calls active, the store refuses the batch with `{:error, {:sealed, N}}`,
  the cache is dropped, and the next produce adopts the same segment again. A successor is never
  opened. Nothing else rescues it either: `Malachi.Cluster.Failover` takes a segment only when its
  primary is dead, a copy failed, or its live replicas fall below the acknowledgement quorum, and here the
  primary is alive, healthy and among enough replicas, while healing and retention only touch sealed
  segments.

  So this is the level-triggered half. `candidates/2` names the copies to ask about, the caller asks each replica
  which of them are already fenced, and `judge/4` says what each answer calls for: `plan/3` turns a fenced primary
  into a seal command, and a segment with a fenced follower goes to `Malachi.Cluster.Failover.plan/7`.
  Level-triggered rather than a retry at the source, because a retry only converges while the process
  that owed the seal is alive: `Malachi.BrokerServer` seeds offsets and sequence floors on restart, not
  rolls, so a restart loses the debt for good.

  ## What a fenced primary proves

  The primary is ALIVE and its store is fenced, and the end it reports is the very number the fencing node itself
  would have recorded had its metadata write landed. The fence is a latch, so nothing can extend the segment past it.

  That end covers every acknowledged record only if the primary never lost any, and one whose disk was replaced did.
  So the seal waits for the quorum a failover needs (`Malachi.Cluster.Failover.seal_quorum/1`, the primary being one of
  the answers): the other replicas are MEASURED, never fenced, and if one of them ends past the primary the segment is
  sealed the way a failover seals it, at the furthest end.

  Below that quorum the seal needs the other proof there is: the primary is still the process the segment was
  registered with, so its own copy holds every acknowledged record (`Malachi.Cluster.BlockedRange.lossless?/4`).
  With it the segment is sealed at the primary's end, as nothing acknowledged is past it. Without it nothing is
  sealed. The segment is then one an operator may have fenced on the way to sealing it by hand, and sealing it here
  would record it as if nothing had been lost.

  ## A fenced follower

  Only a failover and an operator's seal fence a follower of an active segment, and both do it on the way to a seal.
  A follower found fenced is a seal that never landed, and its primary, fenced or not, can no longer be trusted to
  close a quorum. A fenced primary with writable followers is not that case: every roll, split and merge passes
  through it, and fencing the followers there would refuse writes of a segment that is only changing hands.

  ## Why the pass may not fence

  The probing this policy drives must not seal or fence, which is why it asks
  `Malachi.Cluster.ReplicationServer.fenced_segments/3` (which reports a latch) rather than `seal/4`
  (which sets one). That probe can still latch a copy whose log fails to open, except for a failure that may clear by
  the next request, which is refused and reopened on the next request; see its moduledoc.
  `Malachi.Cluster.HealCoordinator` learned this the hard way on the failover path:
  a pass that fenced while probing closed replicas of segments it then declined to seal, and at
  `replication_factor: 2` that wedged a range permanently, because below a majority nothing was sealed
  and nothing unseals a store. This pass visits EVERY active segment, so the same mistake here would
  be that one multiplied by the whole workload.

  ## Why it acts on the first observation

  A segment can be legitimately fenced and not yet sealed for a moment, during a normal split or merge.
  Acting inside that window is harmless, and deliberately so rather than by luck. The fence is a latch,
  so the end this pass reads is the end the splitting node read; and when the splitter's own
  `record_seal/5` then lands it is answered `{:error, {:already_sealed, existing}}`, which
  `Malachi.Broker` converges on and reports as `:ok`. Both sides agree on the same length and the split
  proceeds. Waiting for a second observation would buy nothing and would cost the coordinator a piece
  of per-segment state that a leadership change resets anyway.
  """

  alias Malachi.Cluster.Failover
  alias Malachi.Metadata

  @typedoc "What a fenced store reports for a segment: where it ended and its size on disk."
  @type answer :: {non_neg_integer(), non_neg_integer()}

  @typedoc "Fence answers per segment: `%{segment_id => answer}`. A segment that is not fenced is absent."
  @type answers :: %{optional(term()) => answer()}

  @typedoc "What a segment with a fenced copy calls for (`judge/4`)."
  @type verdict :: {:orphan, answer()} | {:failover, :fenced_follower | :copy_past_fence} | :wait

  @doc """
  The copies worth asking about, grouped by the replica to ask: `[{replica, [{segment_id, start_offset}]}]`, one entry
  per live replica of the active segments whose primary is live, sorted so a pass is deterministic.

  Grouped rather than flat because the question is asked in one batched call per replica
  (`Malachi.Cluster.ReplicationServer.fenced_segments/3`): this runs over every active segment on every
  pass, so a call per segment would make the poll's cost scale with the number of ranges.

  Only segments whose primary is LIVE. A dead primary is `Malachi.Cluster.Failover`'s case and sealing
  it from here would need that module's seal quorum. The two can still meet on one segment: a failover
  that fences a live primary (a failed copy, or live replicas below the acknowledgement quorum) leaves it
  fenced, and `Malachi.Cluster.HealCoordinator` drops this module's seal for a segment its own pass
  already sealed, so it is neither sealed twice nor counted as an orphaned fence. A segment with an empty replica set has no primary to ask
  and is skipped, as `Malachi.Broker.active_roll/2` skips it for the same reason.
  """
  @spec candidates(Metadata.t(), [Metadata.broker()]) :: [{Metadata.broker(), [{term(), non_neg_integer()}]}]
  def candidates(%Metadata{} = metadata, live_brokers) do
    live = MapSet.new(live_brokers)

    metadata.segments
    |> Map.values()
    |> Enum.filter(&active_primary_live?(&1, live))
    |> Enum.flat_map(fn segment ->
      for replica <- segment.replica_set, replica in live, do: {replica, {segment.id, segment.start_offset}}
    end)
    |> Enum.group_by(&elem(&1, 0), &elem(&1, 1))
    |> Enum.map(fn {replica, segments} -> {replica, Enum.sort(segments)} end)
    |> Enum.sort()
  end

  @doc """
  Whether the primary of `segment` is the only one of its replicas that answered `fenced` (`%{replica => answer}`), so
  `judge/4` needs its followers measured.
  """
  @spec primary_alone?(Metadata.segment_meta(), %{Metadata.broker() => answer()}) :: boolean()
  def primary_alone?(%{replica_set: [primary | followers]}, fenced),
    do: Map.has_key?(fenced, primary) and not Enum.any?(followers, &Map.has_key?(fenced, &1))

  @doc """
  What an active `segment` calls for, given the copies of it that answered `fenced`, where the followers that answered
  end (`measured`, `%{replica => end_offset}`, without fencing them) when `primary_alone?/2`, and whether the primary
  proves that nothing acknowledged is past its end (`lossless?`), which has to be asked only when `needs_proof?/3`:

    * `{:failover, :fenced_follower}` when a follower is fenced, whatever the primary is;
    * `{:orphan, answer}` when the primary is, no copy ends past it, and the seal quorum answered or the primary has
      that proof;
    * `{:failover, :copy_past_fence}` when the quorum answered and a copy does;
    * `:wait` otherwise, or when no replica of the segment's present set is fenced.
  """
  @spec judge(
          Metadata.segment_meta(),
          %{Metadata.broker() => answer()},
          %{Metadata.broker() => non_neg_integer()},
          boolean()
        ) :: verdict()
  def judge(%{replica_set: [primary | followers] = replica_set}, fenced, measured, lossless?) do
    cond do
      Enum.any?(followers, &Map.has_key?(fenced, &1)) -> {:failover, :fenced_follower}
      Map.has_key?(fenced, primary) -> judge_primary(replica_set, Map.fetch!(fenced, primary), measured, lossless?)
      true -> :wait
    end
  end

  @doc "Whether `judge/4` turns on the primary's own proof: it alone is fenced, below the quorum, and no copy ends past it."
  @spec needs_proof?(Metadata.segment_meta(), %{Metadata.broker() => answer()}, %{
          Metadata.broker() => non_neg_integer()
        }) :: boolean()
  def needs_proof?(%{replica_set: [primary | _followers] = replica_set} = segment, fenced, measured) do
    primary_alone?(segment, fenced) and not quorum?(replica_set, measured) and
      not past_fence?(Map.fetch!(fenced, primary), measured)
  end

  defp quorum?(replica_set, measured), do: Failover.seal_quorum?(1 + map_size(measured), replica_set)

  defp past_fence?({end_offset, _sizes}, measured),
    do: Enum.any?(measured, fn {_replica, held} -> held > end_offset end)

  defp judge_primary(replica_set, answer, measured, lossless?) do
    quorum? = quorum?(replica_set, measured)
    past_fence? = past_fence?(answer, measured)

    cond do
      quorum? and past_fence? -> {:failover, :copy_past_fence}
      quorum? -> {:orphan, answer}
      not past_fence? and lossless? -> {:orphan, answer}
      true -> :wait
    end
  end

  @doc """
  The seal commands for the segments whose store answered FENCED, at `now_ms` (passed in so every
  replica applies the same timestamp, as the produce path already does for its own seals). Returns a
  sorted, deterministic list.

  The length comes from the store's answer, never from a counter, which is the rule
  `Malachi.Broker.record_seal/5` already states: a sealed length has to be a consequence of closing the
  segment rather than a measurement racing it.

  No `{:set_segment_replicas, ...}` alongside the seal, unlike `Malachi.Cluster.Failover`: that one
  moves a live holder to the head because the head it seals is a broker that just died. Here the head
  is alive and holds everything the seal promises, so reads already route correctly.

  A segment that is no longer in `metadata` (retention dropped it between the probe and this call) is
  skipped rather than sealed at a start offset nobody can check.
  """
  @spec plan(Metadata.t(), answers(), integer()) :: [Metadata.command()]
  def plan(%Metadata{} = metadata, answers, now_ms) do
    answers
    |> Enum.sort()
    |> Enum.flat_map(&seal(&1, metadata, now_ms))
  end

  defp active_primary_live?(%{state: :active, replica_set: [primary | _]}, live) do
    MapSet.member?(live, primary)
  end

  defp active_primary_live?(_segment, _live), do: false

  defp seal({segment_id, {end_offset, byte_size}}, metadata, now_ms) do
    case Map.get(metadata.segments, segment_id) do
      %{state: :active} = segment -> [Metadata.seal_command(segment, end_offset, byte_size, now_ms)]
      _gone_or_already_sealed -> []
    end
  end
end
