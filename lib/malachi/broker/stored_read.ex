defmodule Malachi.Broker.StoredRead do
  @moduledoc """
  Reads records of a segment from one of its copies as the frames the copy stores, and decodes them in the caller:
  the `t:Malachi.Broker.read_fun/0` of a consumer's connection. The `Malachi.Cluster.ReplicationServer` that holds the
  copy only moves bytes, so decoding for many consumers does not hold back the writes it also serves.

  A batch is decoded from the record asked for to the last one asked for, never whole for the sake of a part.

  ## Large batches

  A batch that is stored in, or inflates to, more than the `max_frame` bytes the caller allows is answered
  `{:error, {:large_batch, bytes}}` with the bytes it needs, when it is the first the caller asked for: the caller
  finds the memory (`Malachi.ConsumeLimits`) and asks again. Past the first, it ends the read before it. The records
  one read inflates never weigh more than `max_frame` together, whatever their frames compress to.

  ## When the frames cannot be read

  Damage, a gap in the offsets, or a server of a release without `read_batches` is answered by
  `Malachi.Cluster.ReplicationServer.read/4`, which serves every record it can vouch for around the damage.
  """

  alias Malachi.Broker.SealedReads
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Log.BatchFrame
  alias Malachi.Log.Frames
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Storage.SegmentStore

  # What one read of a file here takes at most, unless one batch is larger, as the server takes for one it answers.
  @read_bytes 262_144

  @doc """
  `read/5` of `segment`, from the files of this node's own copy when it is sealed and they can be read here
  (`Malachi.Broker.SealedReads`, under `key`), and from the server `copy` otherwise.
  """
  @spec read_segment(
          SealedReads.key(),
          Metadata.segment_meta(),
          term(),
          non_neg_integer(),
          pos_integer(),
          SegmentStore.read_limits()
        ) :: {:ok, [Record.t()]} | :eof | {:error, term()}
  def read_segment(key, segment, copy, offset, max_records, limits) do
    limits = %{limits | max_bytes: min(limits.max_bytes, @read_bytes)}

    case SealedReads.read(key, segment, offset, max_records, limits) do
      {:ok, run} -> decoded_here(run, key, segment, copy, offset, max_records, limits)
      {:large_frame, bytes} -> {:error, {:large_batch, bytes}}
      {:error, _reason} = error -> error
      :server -> read(copy, segment.id, offset, max_records, limits)
    end
  end

  defp decoded_here(run, key, segment, copy, offset, max_records, limits) do
    case records(run.format, run.bytes, offset, max_records, limits.max_frame) do
      {:ok, [_ | _] = records} = read ->
        SealedReads.served(key, List.last(records).offset)
        read

      {:error, {:large_batch, _bytes}} = large ->
        large

      unreadable ->
        SealedReads.fail(key, unreadable)
        read(copy, segment.id, offset, max_records, limits)
    end
  end

  @doc "Reads up to `max_records` records of `segment_id` from `offset`, held by the server `copy`."
  @spec read(term(), term(), non_neg_integer(), pos_integer(), SegmentStore.read_limits()) ::
          {:ok, [Record.t()]} | :eof | {:error, term()}
  def read(copy, segment_id, offset, max_records, limits) do
    case ReplicationServer.read_batches(copy, segment_id, offset, max_records, limits) do
      {:ok, run} ->
        decoded(run, copy, segment_id, offset, max_records, limits.max_frame)

      {:large_frame, bytes} ->
        {:error, {:large_batch, bytes}}

      {:error, :unknown_call} ->
        ReplicationServer.read(copy, segment_id, offset, max_records)

      {:error, {reason, _at, _what}} when reason in [:damaged, :offset_gap] ->
        ReplicationServer.read(copy, segment_id, offset, max_records)

      eof_or_error ->
        eof_or_error
    end
  end

  defp decoded(run, copy, segment_id, offset, max_records, max_frame) do
    case records(run.format, run.bytes, offset, max_records, max_frame) do
      {:ok, [_ | _]} = read -> read
      {:error, {:large_batch, _bytes}} = large -> large
      _nothing_readable -> ReplicationServer.read(copy, segment_id, offset, max_records)
    end
  end

  @doc """
  The records of `bytes`, whole frames of one format, from `offset` on: at most `max_records`, and as many batches as
  inflate to `max_frame` bytes together (see the moduledoc). Stops at the first frame that cannot be read, which is an
  error only when nothing came before it.
  """
  @spec records(Frames.format(), binary(), non_neg_integer(), pos_integer(), pos_integer()) ::
          {:ok, [Record.t()]} | {:error, term()}
  def records(:record, bytes, offset, max_records, _max_frame) do
    {records, _consumed} = Frames.decode_all(:record, bytes)
    {:ok, records |> Enum.drop_while(&(&1.offset < offset)) |> Enum.take(max_records)}
  end

  def records(:batch, bytes, offset, max_records, max_frame), do: batches(bytes, offset, max_records, max_frame, [])

  defp batches(<<>>, _offset, _wanted, _room, read), do: joined(read)
  defp batches(_bytes, _offset, 0, _room, read), do: joined(read)

  defp batches(bytes, offset, wanted, room, read) do
    with {:ok, header, size, rest} <- BatchFrame.split(bytes),
         :ok <- fits(header, size, room),
         {:ok, records} <- BatchFrame.slice(header, max(0, offset - header.base_offset), wanted) do
      batches(rest, offset, wanted - length(records), room - header.inflated_size, [records | read])
    else
      {:error, _reason} = error when read == [] -> error
      stopped when read == [] -> {:error, stopped}
      _stops_the_read -> joined(read)
    end
  end

  defp fits(%{inflated_size: inflated}, _size, room) when inflated <= room, do: :ok
  defp fits(%{inflated_size: inflated}, size, _room), do: {:error, {:large_batch, max(inflated, size)}}

  defp joined(read), do: {:ok, read |> Enum.reverse() |> Enum.concat()}
end
