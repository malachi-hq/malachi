defmodule Malachi.Log.FrameRun do
  @moduledoc """
  Consecutive frames of one format, each paired with what a store needs to know to append it
  (`t:framed/0`). Building them is kept apart from appending them so that whoever encodes a batch holds
  the very bytes that reach the disk: a primary encodes once, and the same frames can go anywhere else.
  """

  alias Malachi.BatchCodec
  alias Malachi.BatchCodec.Validated
  alias Malachi.Log.BatchFrame
  alias Malachi.Log.Frames
  alias Malachi.Log.Record

  @typedoc "A frame with its first offset, its size in bytes and its summary (`t:Malachi.Log.Frames.summary/0`)."
  @type framed :: {non_neg_integer(), binary(), pos_integer(), Frames.summary()}

  @typedoc """
  One or more whole frames of one format, back to back in `bytes`, as they travel between replicas: the
  offsets of the first and last record and how many records they hold. `count` is stated rather than derived
  from the offsets, so a run could one day hold fewer records than offsets without changing shape.
  """
  @type run :: %{
          format: Frames.format(),
          first: non_neg_integer(),
          last: non_neg_integer(),
          count: pos_integer(),
          bytes: binary()
        }

  @doc """
  Whether `run` has the shape of `t:run/0`: every key, with a value of its type and bounds. It says nothing
  about the bytes (`check/1`). Extra keys are allowed, so a later release can add one.
  """
  defguard is_run(run)
           when run.format in [:record, :batch] and is_integer(run.first) and run.first >= 0 and
                  is_integer(run.last) and run.last >= run.first and is_integer(run.count) and run.count > 0 and
                  is_binary(run.bytes)

  @doc "The run of consecutive `framed` frames. One frame alone is passed on as it is, not copied."
  @spec new(Frames.format(), [framed(), ...]) :: run()
  def new(format, [{first, frame, _size, _summary} | rest] = framed) do
    count = Enum.reduce(framed, 0, fn {_offset, _frame, _size, summary}, count -> count + summary.count end)
    bytes = if rest == [], do: frame, else: IO.iodata_to_binary(Enum.map(framed, &elem(&1, 1)))

    %{format: format, first: first, last: first + count - 1, count: count, bytes: bytes}
  end

  @doc """
  The frames of a run that came from another node, ready to append, once everything it claims holds: each
  frame's checksum, offsets that follow one another from `first`, and exactly `count` records up to `last`
  with no byte left over. The offsets are checked because a batch frame's base offset is outside its CRC.
  No batch is inflated and no record is built.
  """
  @spec check(run()) :: {:ok, [framed(), ...]} | {:error, term()}
  def check(%{format: format, first: first, last: last, count: count, bytes: bytes} = run) when is_run(run) do
    with {:ok, framed, next_offset} <- split(format, bytes, first, []) do
      if next_offset == last + 1 and count == next_offset - first,
        do: {:ok, framed},
        else: {:error, {:wrong_count, next_offset - first}}
    end
  end

  defp split(_format, <<>>, next_offset, [_ | _] = framed), do: {:ok, Enum.reverse(framed), next_offset}

  defp split(format, bytes, expected, framed) do
    case Frames.summarize_one(format, bytes) do
      {:ok, %{base_offset: ^expected} = summary, size, rest} ->
        split(format, rest, expected + summary.count, [{expected, binary_part(bytes, 0, size), size, summary} | framed])

      {:ok, %{base_offset: found}, _size, _rest} ->
        {:error, {:offset_gap, expected, found}}

      {:error, _reason} = error ->
        error

      incomplete_or_blank ->
        {:error, incomplete_or_blank}
    end
  end

  @doc """
  The frames of `records` in `format`, in order, the first record at `offset`.

  A record segment takes one frame per record. A batch segment takes the records as one batch,
  uncompressed: compressing belongs where the producer's batch is read (the connection process), never in
  the single process that appends, so a compressed batch only ever arrives whole (`frame/2`). Records that
  would inflate past `Malachi.BatchCodec.max_inflated_bytes/0` are cut into several batches.
  """
  @spec build(Frames.format(), [Record.t(), ...], non_neg_integer()) :: [framed(), ...]
  def build(:record, [_ | _] = records, offset) do
    {framed, _next_offset} =
      Enum.map_reduce(records, offset, fn %Record{} = record, offset ->
        {frame_record(record, offset), offset + 1}
      end)

    framed
  end

  def build(:batch, [_ | _] = records, offset) do
    {framed, _next_offset} =
      records
      |> Enum.map(&{&1, false})
      |> batches(BatchCodec.max_inflated_bytes())
      |> Enum.map_reduce(offset, fn validated, offset -> {frame(validated, offset), offset + validated.count} end)

    framed
  end

  @doc "The frame of one batch that was already read and checked, stamped at `offset`."
  @spec frame(Validated.t(), non_neg_integer()) :: framed()
  def frame(%Validated{} = validated, offset) do
    frame = BatchFrame.encode(validated, offset)

    summary = %{
      base_offset: offset,
      count: validated.count,
      logical_bytes: validated.logical_bytes,
      crc: validated.entries_crc,
      crc_size: validated.inflated_size
    }

    {offset, frame, byte_size(frame), summary}
  end

  @doc """
  The frame at the front of `frame`, which must be a batch, cut to its first `keep` records: framed again at
  the same offset, with the same codec. Records are only ever cut inside a batch, since a record frame holds
  one. Two nodes that cut the same batch at the same place get the same records, and the same bytes when
  their codec libraries produce the same output.
  """
  @spec cut(binary(), pos_integer()) :: {:ok, framed()} | {:error, term()}
  def cut(frame, keep) do
    case Frames.batch_entries(frame) do
      {:ok, header, entries} ->
        {:ok, entries |> Enum.take(keep) |> BatchCodec.build(header.codec) |> frame(header.base_offset)}

      {:error, _reason} = error ->
        error

      incomplete_or_blank ->
        {:error, incomplete_or_blank}
    end
  end

  # The summary is read off the frame just encoded: its CRC and the payload length it covers are in the
  # header, so nothing is computed twice.
  defp frame_record(record, offset) do
    <<_magic::16, payload_length::32, crc::32, _payload::binary>> = frame = Record.encode(%{record | offset: offset})
    size = byte_size(frame)

    {offset, frame, size, %{base_offset: offset, count: 1, logical_bytes: size, crc: crc, crc_size: payload_length}}
  end

  # The records cut into batches that each fit `max_inflated`, in order. Halving until each half fits keeps
  # the batches as large as the bound allows without measuring every record twice.
  defp batches(entries, max_inflated) do
    validated = BatchCodec.build(entries, :none)

    cond do
      validated.inflated_size <= max_inflated ->
        [validated]

      match?([_], entries) ->
        # One record past the bound can never be stored as a batch; the wire refuses one before it gets here.
        [validated]

      true ->
        {first, second} = Enum.split(entries, div(length(entries), 2))
        batches(first, max_inflated) ++ batches(second, max_inflated)
    end
  end
end
