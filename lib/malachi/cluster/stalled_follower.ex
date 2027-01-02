defmodule Malachi.Cluster.StalledFollower do
  @moduledoc """
  Pure policy for a follower of an **active** segment that is behind its primary and that no write will bring up to
  date.

  A follower that missed a push catches up when the next push reaches it past its end
  (`Malachi.Cluster.ReplicationServer`, "automatic catch-up"). That needs a next push. A follower that was restarting
  while the last records of a topic were written stays short, or with no copy at all, for as long as nothing else is
  written: the records are acknowledged by the other replicas and held by fewer than the replication factor says. Once
  the segment is sealed `Malachi.Cluster.SelfHealing` repairs the copy, but a segment nothing writes to is sealed only
  by its age.

  The pass, run by `Malachi.Cluster.HealCoordinator` on every tick:

    1. `candidates/2` names what to ask: where each copy of an active segment ends, of its primary and its live
       followers (`Malachi.Cluster.ReplicationServer.copy_ends/3`, a lookup in memory).
    2. `plan/3` compares each follower with its primary. One that is behind is asked to catch up only when the
       previous pass found it behind at the **same** place. A follower of a topic under load is always a little
       behind, at a different offset each time, and the pushes are already taking care of it.

  The follower then runs the same catch-up a push would have started, in the background and one per segment, so a pass
  never copies anything itself. A copy its server has not opened since it started says nothing about where it ends, and
  counts as behind: the catch-up opens it, and does nothing more when it is whole. A primary in that state is left for
  a later pass: the broker's recovery opens it. A fenced or a failed copy is left to the passes that own them.

  Pure: what to ask, and what the answers mean. The coordinator does the asking.
  """

  alias Malachi.Metadata

  # The most catch-ups one pass asks for, so that a broker back from a long outage is not asked to open and fill every
  # active copy it holds at once. The rest stay behind and are taken by the next passes.
  @per_pass 64

  @typedoc "Where one copy ends, as `Malachi.Cluster.ReplicationServer.copy_ends/3` answers it."
  @type copy_end :: non_neg_integer() | :unopened | :fenced | :failed

  @typedoc "The followers found behind, and where each one was."
  @type behind :: %{{Metadata.segment_id(), Metadata.broker()} => non_neg_integer() | :unopened}

  @doc """
  The copies to ask about, as `%{replica => [segment_id]}`: of every active segment with a live primary and a live
  follower, the primary and its live followers.
  """
  @spec candidates(Metadata.t(), [Metadata.broker()]) :: %{Metadata.broker() => [Metadata.segment_id()]}
  def candidates(%Metadata{segments: segments}, live) do
    live = MapSet.new(live)

    for {id, %{state: :active, replica_set: [primary | followers]}} <- segments,
        primary in live,
        [_ | _] = followers <- [Enum.filter(followers, &(&1 in live))],
        replica <- [primary | followers],
        reduce: %{},
        do: (acc -> Map.update(acc, replica, [id], &[id | &1]))
  end

  @doc """
  The followers to ask to catch up, each with its segment, and every follower found behind, for the next pass's
  `previous`. `ends` is what the copies answered, `%{{segment_id, replica} => copy_end}`: one that did not answer is
  absent, and nothing is concluded about it.
  """
  @spec plan(Metadata.t(), %{{Metadata.segment_id(), Metadata.broker()} => copy_end()}, behind()) ::
          {[{Metadata.broker(), Metadata.segment()}], behind()}
  def plan(%Metadata{segments: segments}, ends, previous) do
    behind =
      for {{id, replica} = copy, copy_end} <- ends,
          %{state: :active, replica_set: [primary | followers]} = segment <- [Map.get(segments, id)],
          replica in followers,
          behind?(copy_end, Map.get(ends, {id, primary}), segment.start_offset),
          into: %{},
          do: {copy, copy_end}

    stalled = for {copy, copy_end} <- behind, Map.get(previous, copy) == copy_end, do: copy

    work =
      for {id, replica} <- stalled |> Enum.sort() |> Enum.take(@per_pass), do: {replica, Map.fetch!(segments, id)}

    {work, behind}
  end

  # A primary that holds nothing yet leaves nothing to be behind of.
  defp behind?(copy_end, primary_end, start) when is_integer(primary_end) and primary_end > start,
    do: copy_end == :unopened or (is_integer(copy_end) and copy_end < primary_end)

  defp behind?(_copy_end, _primary_end, _start), do: false
end
