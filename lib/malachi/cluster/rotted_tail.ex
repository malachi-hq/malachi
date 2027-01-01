defmodule Malachi.Cluster.RottedTail do
  @moduledoc """
  Pure policy for a single-copy segment whose active tail rotted: the copy kept its damaged bytes instead of
  dropping them as a torn write, and refuses to be written to or to report an end
  (`Malachi.Cluster.ReplicationServer` latches it as `:damaged_tail`). With one copy no other replica can say
  where the segment ends, so neither `Malachi.Cluster.Failover` (which seals on intact copies) nor
  `Malachi.Cluster.SelfHealing` (which replaces a copy from another one) has anything to work with, and the
  range takes no write until this pass seals it.

  The pass, run by `Malachi.Cluster.HealCoordinator` on every tick, in three steps that each pass takes as far as
  it can:

    1. `candidates/2` names the copies to ask about: those the failure probe already found latched, of an
       active segment with that copy as its only replica. The coordinator asks only them why they are latched,
       and keeps the ones latched for a damaged tail (`measurements/2`).
    2. Each is MEASURED (`Malachi.Cluster.ReplicationServer.measure_damaged/3`, outside the server's loop), and
       `seal/3` turns the measurement into the seal: at the end past every offset the copy ever assigned,
       declaring the stretches it lost (`Malachi.Log.Holes`). Producers then move to a new segment, as they do
       for any seal.
    3. Every live copy of a segment sealed with lost stretches is RELEASED (`releases/2`,
       `Malachi.Cluster.ReplicationServer.release_damaged/5`): sealed on disk across the stretches the control
       plane recorded, never across a measurement of its own, it serves both sides of every hole again. Asked
       of every copy rather than of the latched ones, because a restart between the seal and the release forgets
       the latch and nothing writes to a sealed segment to latch it again; a copy already released answers from
       memory.

  ## Why the end never hands out an offset twice

  The measurement (`Malachi.Log.measure/2`) reads every frame it can, and steps over a damaged one only to
  where its header says it ends, when a valid frame with the next expected offset starts there. A tail it
  reads to its end cleanly ends at the offset after the last frame, and every offset below it was read or
  stepped over. A tail it cannot step over is counted by its bytes: every offset written there is in a frame
  that starts in those bytes, and no frame is smaller than the format's smallest
  (`Malachi.Log.Record.min_frame_size/0`, `Malachi.Log.BatchFrame.min_frame_size/0`), so the end is a ceiling
  above all of them. The ack waits for the fsync, so nothing acknowledged is past the last byte on disk.

  ## Why only a single copy

  A segment with two or more copies is sealed by `Malachi.Cluster.Failover` on the copies that can vouch for
  themselves, and its damaged copy is replaced. Declaring a loss is the answer only where nothing can answer
  for the lost records, which is why the control plane accepts a seal that declares one only for a segment
  with one replica (`Malachi.Metadata`).

  Pure: what to ask, and what the answers mean. The coordinator does the asking.
  """

  alias Malachi.Log.Holes
  alias Malachi.Metadata

  @typedoc "The work one copy needs this pass."
  @type work ::
          {:measure, Metadata.broker(), Metadata.segment_id()}
          | {:release, Metadata.broker(), Metadata.segment_id(), Holes.t(), non_neg_integer()}

  @typedoc """
  What a seal declares, for the line that reports it: how many offsets were lost exactly and how many as a
  ceiling, in how many stretches, how many readable offsets joining stretches declared lost (`Holes.coalesce/3`),
  and the end.
  """
  @type report :: %{
          end_offset: non_neg_integer(),
          exact: non_neg_integer(),
          ceiling: non_neg_integer(),
          stretches: pos_integer(),
          hidden: non_neg_integer()
        }

  @doc """
  The copies to ask why they are latched, grouped by the replica to ask: `[{replica, [segment_id]}]`, sorted.

  `failed` is the failure probe's answer, `{segment_id, replica}` for each copy latched as failed. A copy
  counts when its segment is active with it as the only replica.
  """
  @spec candidates(Metadata.t(), MapSet.t() | [{Metadata.segment_id(), Metadata.broker()}]) ::
          [{Metadata.broker(), [Metadata.segment_id()]}]
  def candidates(%Metadata{} = metadata, failed) do
    failed
    |> Enum.filter(fn {segment_id, replica} -> candidate?(Map.get(metadata.segments, segment_id), replica) end)
    |> Enum.group_by(fn {_segment_id, replica} -> replica end, fn {segment_id, _replica} -> segment_id end)
    |> Enum.map(fn {replica, segment_ids} -> {replica, Enum.sort(segment_ids)} end)
    |> Enum.sort()
  end

  defp candidate?(%{state: :active, replica_set: [replica]}, replica), do: true
  defp candidate?(_segment, _replica), do: false

  @doc """
  The measurements to ask for, out of `reasons`, `%{replica => %{segment_id => reason}}`: one for each copy
  latched for its damaged tail whose segment is still a candidate. A copy latched for any other reason is a disk
  failing, which declaring a loss does not answer, and a segment sealed or gone since the probe is left alone.
  """
  @spec measurements(Metadata.t(), %{optional(Metadata.broker()) => %{optional(Metadata.segment_id()) => term()}}) ::
          [work()]
  def measurements(%Metadata{} = metadata, reasons) do
    for {replica, by_segment} <- Enum.sort(reasons),
        {segment_id, :damaged_tail} <- Enum.sort(by_segment),
        candidate?(Map.get(metadata.segments, segment_id), replica),
        do: {:measure, replica, segment_id}
  end

  @doc """
  The releases to ask for: one for each live replica of each segment sealed with lost stretches, at the
  stretches and end the control plane recorded, sorted. A segment an operator sealed while it was blocked is left
  out: no copy of it is damaged, and its lost stretch starts where every copy ends.
  """
  @spec releases(Metadata.t(), [Metadata.broker()]) :: [work()]
  def releases(%Metadata{} = metadata, live_brokers) do
    live = MapSet.new(live_brokers)

    for {segment_id, %{state: :sealed} = segment} <- Enum.sort(metadata.segments),
        not Metadata.sealed_blocked?(segment),
        (lost = Metadata.lost(segment)) != [],
        replica <- segment.replica_set,
        MapSet.member?(live, replica),
        do: {:release, replica, segment_id, lost, segment.start_offset + segment.length}
  end

  @doc """
  The seal of `segment` from its copy's `measurement` (`Malachi.Log.measure/2`), at `now_ms`, and what it
  declares (`t:report/0`).

  The lost stretches are joined until they fit what a seal may declare (`Holes.coalesce/3`), never across the
  start of a file of the log. Refused, and nothing is sealed, when the measurement found nothing lost
  (`:nothing_lost`: the copy is latched for a damage it no longer holds, which this pass does not answer), when
  the stretches cannot fit without joining across a file (`:too_many_holes`), and when the end is below the
  segment's start or the stretches do not fit inside it (`:invalid_measurement`).
  """
  @spec seal(Metadata.segment_meta(), map(), integer()) :: {:ok, Metadata.command(), report()} | {:error, atom()}
  def seal(segment, %{end_offset: end_offset, holes: holes, files: files}, now_ms) do
    barriers = files |> Enum.drop(1) |> Enum.map(& &1.base_offset)
    {lost, hidden} = Holes.coalesce(holes, Holes.max(), barriers)
    length = end_offset - segment.start_offset

    cond do
      holes == [] ->
        {:error, :nothing_lost}

      length(lost) > Holes.max() ->
        {:error, :too_many_holes}

      not Holes.valid?(lost, segment.start_offset, length) ->
        {:error, :invalid_measurement}

      true ->
        sizes = %{logical: sum(files, :logical_bytes), stored: sum(files, :stored_bytes)}

        report = %{
          end_offset: end_offset,
          exact: bound_count(lost, :exact),
          ceiling: bound_count(lost, :upper_bound),
          stretches: length(lost),
          hidden: hidden
        }

        {:ok, Metadata.seal_command(segment, end_offset, sizes, now_ms, lost), report}
    end
  end

  defp sum(files, key), do: Enum.reduce(files, 0, &(Map.fetch!(&1, key) + &2))

  defp bound_count(lost, bound), do: for({_from, count, ^bound} <- lost, reduce: 0, do: (acc -> acc + count))
end
