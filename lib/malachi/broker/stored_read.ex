defmodule Malachi.Broker.StoredRead do
  @moduledoc """
  Reads a segment from one of its copies as the frames the copy stores, for a consumer's connection, which hands them on
  as they are when `Malachi.Broker.ServePath` says it may, and decodes them itself otherwise. The
  `Malachi.Cluster.ReplicationServer` that holds the copy only moves bytes, so serving many consumers does not hold back
  the writes it also serves.

  A batch that is decoded is from the record asked for to the last one asked for, never whole for the sake of a part.

  ## Large batches

  A batch that is stored in, or inflates to, more than the `max_frame` bytes the caller allows is answered
  `{:error, {:large_batch, bytes}}` with the bytes it needs, when it is the first the caller asked for: the caller
  finds the memory (`Malachi.ConsumeLimits`) and asks again. Past the first, it ends the read before it. The records
  one read inflates never weigh more than `max_frame` together, whatever their frames compress to.

  ## When the frames cannot be read

  Damage, a gap in the offsets, or a server of a release without `read_batches` is answered, in records, by
  `Malachi.Cluster.ReplicationServer.read/4`, which serves every record it can vouch for around the damage.
  """

  alias Malachi.Broker.SealedReads
  alias Malachi.Broker.ServePath
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Log.BatchFrame
  alias Malachi.Log.Frames
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Metrics.ConsumeCounters

  # What one read of a file here takes at most, unless one batch is larger, as the server takes for one it answers.
  @read_bytes 262_144

  @typedoc """
  The segment to read and what decides whether its batches may be served as stored (`Malachi.Broker.ServePath`): the
  range read (`reader`), the one of its history the segment is of (`source`), the first offset a purge left (`floor`)
  and where the segment may be read up to (`ceiling`).

  `take` is what the page can still hold: `:any` for one that holds no record yet, `:stored` for one that holds `bytes`
  of whole batches, and `:records` for one that holds records.
  """
  @type offer :: %{
          segment: Metadata.segment_meta(),
          reader: Metadata.range_meta(),
          source: Malachi.Keyspace.slice() | nil,
          floor: non_neg_integer(),
          ceiling: non_neg_integer(),
          take: :any | :stored | :records,
          bytes: non_neg_integer()
        }

  @typedoc "The bytes the consumer asked for, the largest batch there is memory for, and the codecs it accepts."
  @type limits :: %{max_bytes: non_neg_integer(), max_frame: pos_integer(), accept: [atom()]}

  @typedoc """
  What a read brought: records, whole batches as they are stored, or records of batches that could not be served so,
  and why. A page that holds whole batches is answered `{:stored, []}` when the next one is not for it.
  """
  @type answer ::
          {:ok, [Record.t()]}
          | {:stored, [BatchFrame.header()]}
          | {:inflated, ServePath.reason(), [Record.t()]}

  @doc """
  Reads the segment of `offer` from `offset`, about `max_records` records, from the files of this node's own copy when
  it is sealed and they can be read here (`Malachi.Broker.SealedReads`, under `key`), and from the server `copy`
  otherwise. On a node with no file descriptor left, only a `copy` on another node is asked.

  Whole batches come from the one that holds `offset` on. The first of a page comes whatever `max_records` says; the
  others only when they fit in it.
  """
  @spec read_segment(SealedReads.key(), offer(), term(), non_neg_integer(), pos_integer(), limits()) ::
          answer() | :eof | {:error, term()}
  def read_segment(key, %{segment: segment} = offer, copy, offset, max_records, limits) do
    read_limits = %{max_bytes: min(limits.max_bytes, @read_bytes), max_frame: limits.max_frame}

    case SealedReads.read(key, segment, offset, max_records, read_limits) do
      {:ok, run} ->
        case served(run, offer, offset, max_records, limits) do
          {:unreadable, reason} ->
            SealedReads.fail(key, reason)
            read_server(offer, copy, offset, max_records, limits, read_limits)

          answer ->
            tell_served(key, answer)
            answer
        end

      {:large_frame, bytes} ->
        {:error, {:large_batch, bytes}}

      # This node has no descriptor left, which a server here would need too, and one on another node would not.
      {:error, _reason} = error ->
        if here?(copy) do
          error
        else
          ConsumeCounters.add({:sealed_read, :server})
          read_server(offer, copy, offset, max_records, limits, read_limits)
        end

      :server ->
        read_server(offer, copy, offset, max_records, limits, read_limits)
    end
  end

  defp here?(copy), do: ReplicationServer.directory(copy) != :error

  defp tell_served(key, {:stored, [_ | _] = batches}),
    do: SealedReads.served(key, BatchFrame.end_offset(List.last(batches)) - 1)

  defp tell_served(key, {:inflated, _reason, records}), do: SealedReads.served(key, List.last(records).offset)
  defp tell_served(key, {:ok, records}), do: SealedReads.served(key, List.last(records).offset)
  defp tell_served(_key, _nothing_served), do: :ok

  defp read_server(%{segment: %{id: segment_id}} = offer, copy, offset, max_records, limits, read_limits) do
    vouched = fn -> copy |> ReplicationServer.read(segment_id, offset, max_records) |> as_records(offer) end

    case ReplicationServer.read_batches(copy, segment_id, offset, max_records, read_limits) do
      {:ok, run} ->
        case served(run, offer, offset, max_records, limits) do
          {:unreadable, _reason} -> vouched.()
          answer -> answer
        end

      {:large_frame, bytes} ->
        {:error, {:large_batch, bytes}}

      {:error, :unknown_call} ->
        vouched.()

      {:error, {reason, _at, _what}} when reason in [:damaged, :offset_gap] ->
        vouched.()

      eof_or_error ->
        eof_or_error
    end
  end

  # Records the server decoded itself.
  defp as_records({:ok, [_ | _] = records}, %{take: :any}), do: {:inflated, :unknown, records}
  defp as_records({:ok, [_ | _]}, %{take: :stored}), do: {:stored, []}
  defp as_records(answer, _offer), do: answer

  defp served(run, %{take: :records}, offset, max_records, limits), do: inflated(run, offset, max_records, limits)

  defp served(run, offer, offset, max_records, limits) do
    with :stored <- segment_answer(run, offer),
         {:ok, header, _size, rest} <- BatchFrame.split(run.bytes),
         :stored <- ServePath.batch(header, room(offer, limits, offer.bytes)) do
      wanted = max_records - (BatchFrame.end_offset(header) - offset)

      if offer.take == :stored and wanted < 0,
        do: {:stored, []},
        else: {:stored, [header | following(rest, offer, limits, wanted, offer.bytes + ServePath.weight(header))]}
    else
      {:inflate, _reason} when offer.take == :stored ->
        {:stored, []}

      {:inflate, reason} ->
        with {:ok, records} <- inflated(run, offset, max_records, limits), do: {:inflated, reason, records}

      unreadable ->
        {:unreadable, unreadable}
    end
  end

  # The format of the frames is what the copy says it is, whatever the metadata thinks.
  defp segment_answer(%{format: :batch} = run, offer) do
    ServePath.segment(%{
      reader: offer.reader,
      source: offer.source,
      segment: offer.segment,
      unstamped?: Map.get(run, :stamped) == 0,
      rewrite: :none
    })
  end

  defp segment_answer(_run, _offer), do: {:inflate, :record_format}

  defp room(offer, limits, bytes),
    do: %{floor: offer.floor, ceiling: offer.ceiling, accept: limits.accept, max_bytes: limits.max_bytes - bytes}

  defp following(bytes, offer, limits, wanted, taken) do
    with {:ok, %{count: count} = header, _size, rest} when count <= wanted <- BatchFrame.split(bytes),
         :stored <- ServePath.batch(header, room(offer, limits, taken)) do
      [header | following(rest, offer, limits, wanted - count, taken + ServePath.weight(header))]
    else
      _the_next_page_starts_there -> []
    end
  end

  defp inflated(run, offset, max_records, limits) do
    case records(run.format, run.bytes, offset, max_records, limits.max_frame) do
      {:ok, [_ | _]} = read -> read
      {:error, {:large_batch, _bytes}} = large -> large
      nothing_readable -> {:unreadable, nothing_readable}
    end
  end

  @doc """
  The records of `bytes`, whole frames of one format, from `offset` on: at most `max_records`, and as many batches as
  inflate to `max_frame` bytes together (see the moduledoc). Stops at the first frame that cannot be read, which is an
  error only when nothing came before it.
  """
  @spec records(Frames.format(), binary(), non_neg_integer(), pos_integer(), pos_integer()) ::
          {:ok, [Record.t()]} | {:error, term()}
  def records(:record, bytes, offset, max_records, _max_frame),
    do: {:ok, Record.decode_from(bytes, offset, max_records)}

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
