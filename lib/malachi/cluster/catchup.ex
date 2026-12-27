defmodule Malachi.Cluster.Catchup do
  @moduledoc """
  Copies a segment's records from a **source** replica to a **target** replica, offset range
  `[from_offset, to_offset)`. This is the primitive behind two recoveries:

    * a follower that fell behind on the active segment catching the gap back up, and
    * a freshly placed replica (from `Malachi.Cluster.Placement.heal/3`) **backfilling** an entire
      sealed segment so it can carry its share of the replica set.

  It runs as **external orchestration**, in the caller's process, issuing ordinary
  `Malachi.Cluster.ReplicationServer` calls to both servers (`read/4` on the source, `follow/4`
  on the target). Nothing runs inside a server's call while that server is being waited on, so it
  cannot deadlock the primary↔follower path the way an in-line pull would.

  `from_offset` must be the target's current end for the segment (or the segment's base when the
  target holds none of it yet), so the appended records line up; `Malachi.Cluster.ReplicationServer.end_offset/2`
  gives that for an existing replica. The source must hold the records being copied; if it is
  itself behind and runs out before `to_offset`, the copy stops at what the source has and returns
  the offset reached: the caller can check it against the target and pick another source. A source whose
  next frame is damaged ends the copy with `{:error, {:source, reason}}`, and the target keeps what was copied
  before it: the reason is `:unreadable` when copying records, and `{:damaged, offset, why}` when copying frames.
  Records or frames that do not start at the offset asked for, or skip one, are `{:offset_gap, expected, found}`
  either way: the target numbers what it appends from its own end, so they would land under other offsets.

  ## Frames or records

  A copy moves the source's frames byte for byte (`ReplicationServer.read_frames/5` and
  `ReplicationServer.follow_frames/4`) when the segment is in the batch format, or when the cluster flag
  `:verbatim_replication` is on: nothing is decoded or encoded, and the target ends up with the source's own
  frames. A record segment with the flag off is moved as records, which the target encodes again. The question
  is asked once, so one copy never changes its mind.

  A batch segment needs no flag of its own for this: one is only opened once every configured node advertises
  `:batch_format` (`Malachi.Cluster.Capabilities`), which says the node applies frames too.

  A copy made from records can end inside one of the source's batches. Frames cannot start there, so the rest
  of that one batch is copied as records, and the copy goes on with frames.

  ## Holes

  A segment sealed with lost stretches (`Malachi.Metadata.lost/1`, passed as `:lost`) is copied one readable
  stretch at a time, both ways: a read never starts inside a hole nor runs across one, and where the copy
  reaches a hole the target is moved past it (`Malachi.Cluster.ReplicationServer.follow_past/5`), so its next
  file starts where the source's records go on. Only the stretches the control plane recorded are stepped
  over: a source that hands out a gap anywhere else fails the follow, as it always did. A copy whose last
  stretch was lost ends at the start of it, and the copy answers the segment's end all the same
  (`Malachi.Log.Holes.reaches?/3`).
  """

  alias Malachi.Cluster.ClusterFlagsCache
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Log.Holes

  @default_batch_size 1000

  @doc """
  Copies `segment_id` from `source` to `target` over `[from_offset, to_offset)`. Returns
  `{:ok, reached_offset}`: the target's new end, which equals `to_offset` on full catch-up or
  less if the source ran out first, or `{:error, {:source | :target, reason}}`.

  ## Options
    * `:batch_size` - records copied per round trip (default 1000).
    * `:format` - the segment's format (`t:Malachi.Log.Frames.format/0`, `:record` by default), which the
      target creates its copy with when it holds none yet. Frames of another format are refused as a source
      error, before the target sees them.
    * `:verbatim` - whether to copy frames rather than records (default `verbatim?/1` of `:format`).
    * `:lost` - the stretches the segment's seal declared lost (default none). See "Holes".
  """
  @spec run(term(), term(), term(), non_neg_integer(), non_neg_integer(), keyword()) ::
          {:ok, non_neg_integer()} | {:error, {:source | :target, term()}}
  def run(target, source, segment_id, from_offset, to_offset, opts \\ []) do
    batch_size = Keyword.get(opts, :batch_size, @default_batch_size)
    format = Keyword.get(opts, :format, :record)
    verbatim? = Keyword.get_lazy(opts, :verbatim, fn -> verbatim?(format) end)
    settings = {batch_size, format, Keyword.get(opts, :lost, [])}

    if verbatim?,
      do: copy_frames(target, source, segment_id, from_offset, to_offset, settings),
      else: copy(target, source, segment_id, from_offset, to_offset, settings)
  end

  @doc """
  Whether replicas exchange a segment of this format as frames rather than as records: always for a batch
  segment, and for a record one as far as this node has seen the cluster flag.
  """
  @spec verbatim?(Malachi.Log.Frames.format()) :: boolean()
  def verbatim?(:batch), do: true
  def verbatim?(:record), do: ClusterFlagsCache.enabled?(:verbatim_replication)

  defp copy_frames(_target, _source, _segment_id, offset, to_offset, _settings) when offset >= to_offset,
    do: {:ok, offset}

  defp copy_frames(target, source, segment_id, offset, to_offset, settings) do
    case stretch(target, segment_id, offset, to_offset, settings) do
      {:ok, offset, stop} -> copy_frames_in(target, source, segment_id, {offset, stop}, to_offset, settings)
      done_or_error -> done_or_error
    end
  end

  defp copy_frames_in(target, source, segment_id, {offset, stop}, to_offset, {_batch_size, format, _lost} = settings) do
    case ReplicationServer.read_frames(source, segment_id, offset, stop) do
      {:ok, %{format: ^format} = run} ->
        case ReplicationServer.follow_frames(target, segment_id, run) do
          {:ok, last} -> copy_frames(target, source, segment_id, last + 1, to_offset, settings)
          {:error, reason} -> {:error, {:target, reason}}
        end

      # Following would fail the target's copy, which may be the one in the right format.
      {:ok, %{format: other}} ->
        {:error, {:source, {:wrong_format, other}}}

      {:inside, frame_last} ->
        batch_end = min(frame_last + 1, stop)

        case copy(target, source, segment_id, offset, batch_end, settings) do
          {:ok, ^batch_end} -> copy_frames(target, source, segment_id, batch_end, to_offset, settings)
          stopped_short_or_error -> stopped_short_or_error
        end

      :eof ->
        {:ok, offset}

      {:error, reason} ->
        {:error, {:source, reason}}
    end
  end

  defp copy(_target, _source, _segment_id, offset, to_offset, _settings) when offset >= to_offset do
    {:ok, offset}
  end

  defp copy(target, source, segment_id, offset, to_offset, settings) do
    case stretch(target, segment_id, offset, to_offset, settings) do
      {:ok, offset, stop} -> copy_in(target, source, segment_id, {offset, stop}, to_offset, settings)
      done_or_error -> done_or_error
    end
  end

  defp copy_in(target, source, segment_id, {offset, stop}, to_offset, {batch_size, format, _lost} = settings) do
    limit = min(batch_size, stop - offset)

    case ReplicationServer.read(source, segment_id, offset, limit) do
      :eof ->
        {:ok, offset}

      {:error, reason} ->
        {:error, {:source, reason}}

      # The source holds this offset (past its end it answers `:eof`) but decodes nothing there: the frame is
      # damaged. Following with no records would succeed without moving, and ask for the same offset for ever.
      {:ok, []} ->
        {:error, {:source, :unreadable}}

      {:ok, records} ->
        if runs_on?(records, offset) do
          case ReplicationServer.follow(target, segment_id, offset, records, format) do
            {:ok, last} -> copy(target, source, segment_id, last + 1, to_offset, settings)
            {:error, reason} -> {:error, {:target, reason}}
          end
        else
          {:error, {:source, {:offset_gap, offset, hd(records).offset}}}
        end
    end
  end

  # The target numbers what it appends from its own end, so a batch that does not run on from `offset` without a gap
  # would land under other offsets than the source holds it at. A source steps over a hole only where its copy
  # declares one, which a copy given the seal's stretches never reads across.
  defp runs_on?(records, offset) do
    records |> Enum.with_index(offset) |> Enum.all?(fn {record, expected} -> record.offset == expected end)
  end

  # Where the copy reads next and up to where: from `offset`, or past the declared hole it stands at, which the
  # target is moved past too, up to the next hole or `to_offset`. A hole that runs to `to_offset` ends the copy.
  defp stretch(target, segment_id, offset, to_offset, {_batch_size, format, lost}) do
    next = Holes.next_readable(offset, lost)
    stop = min(to_offset, Holes.next_hole(next, lost) || to_offset)

    cond do
      next == offset ->
        {:ok, offset, stop}

      next >= to_offset ->
        {:ok, to_offset}

      true ->
        case ReplicationServer.follow_past(target, segment_id, offset, next, format) do
          {:ok, ^next} -> {:ok, next, stop}
          {:error, reason} -> {:error, {:target, reason}}
        end
    end
  end
end
