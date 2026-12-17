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
  before it: the reason is `:unreadable` when copying records, and `{:damaged, offset, why}` or
  `{:offset_gap, expected, found}` when copying frames.

  ## Frames or records

  A copy moves the source's frames byte for byte (`ReplicationServer.read_frames/5` and
  `ReplicationServer.follow_frames/4`) when the cluster flag `:verbatim_replication` is on: nothing is
  decoded or encoded, and the target ends up with the source's own frames. With the flag off it moves records, which the target
  encodes again. The flag is read once, so one copy never changes its mind.

  A copy made from records can end inside one of the source's batches. Frames cannot start there, so the rest
  of that one batch is copied as records, and the copy goes on with frames.
  """

  alias Malachi.Cluster.ClusterFlagsCache
  alias Malachi.Cluster.ReplicationServer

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
    * `:verbatim` - whether to copy frames rather than records (default `verbatim?/0`).
  """
  @spec run(term(), term(), term(), non_neg_integer(), non_neg_integer(), keyword()) ::
          {:ok, non_neg_integer()} | {:error, {:source | :target, term()}}
  def run(target, source, segment_id, from_offset, to_offset, opts \\ []) do
    batch_size = Keyword.get(opts, :batch_size, @default_batch_size)
    format = Keyword.get(opts, :format, :record)
    verbatim? = Keyword.get_lazy(opts, :verbatim, &verbatim?/0)
    settings = {batch_size, format}

    if verbatim?,
      do: copy_frames(target, source, segment_id, from_offset, to_offset, settings),
      else: copy(target, source, segment_id, from_offset, to_offset, settings)
  end

  @doc "Whether replicas exchange frames rather than records, as far as this node has seen the cluster flag."
  @spec verbatim?() :: boolean()
  def verbatim?, do: ClusterFlagsCache.enabled?(:verbatim_replication)

  defp copy_frames(_target, _source, _segment_id, offset, to_offset, _settings) when offset >= to_offset,
    do: {:ok, offset}

  defp copy_frames(target, source, segment_id, offset, to_offset, {_batch_size, format} = settings) do
    case ReplicationServer.read_frames(source, segment_id, offset, to_offset) do
      {:ok, %{format: ^format} = run} ->
        case ReplicationServer.follow_frames(target, segment_id, run) do
          {:ok, last} -> copy_frames(target, source, segment_id, last + 1, to_offset, settings)
          {:error, reason} -> {:error, {:target, reason}}
        end

      # Following would fail the target's copy, which may be the one in the right format.
      {:ok, %{format: other}} ->
        {:error, {:source, {:wrong_format, other}}}

      {:inside, frame_last} ->
        batch_end = min(frame_last + 1, to_offset)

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

  defp copy(target, source, segment_id, offset, to_offset, {batch_size, format} = settings) do
    limit = min(batch_size, to_offset - offset)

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
        case ReplicationServer.follow(target, segment_id, offset, records, format) do
          {:ok, last} -> copy(target, source, segment_id, last + 1, to_offset, settings)
          {:error, reason} -> {:error, {:target, reason}}
        end
    end
  end
end
