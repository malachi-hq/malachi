defmodule Malachi.Log.FrameRun do
  @moduledoc """
  Consecutive frames of one format, each paired with what a store needs to know to append it
  (`t:framed/0`). Building them is kept apart from appending them so that whoever encodes a batch holds
  the very bytes that reach the disk: a primary encodes once, and the same frames can go anywhere else.
  """

  alias Malachi.BatchCodec
  alias Malachi.BatchCodec.Validated
  alias Malachi.Log.BatchFrame
  alias Malachi.Log.Expiry
  alias Malachi.Log.Frames
  alias Malachi.Log.Record

  @typedoc "A frame with its first offset, its size in bytes and its summary (`t:Malachi.Log.Frames.summary/0`)."
  @type framed :: {non_neg_integer(), binary(), pos_integer(), Frames.summary()}

  @typedoc """
  One or more whole frames of one format, back to back in `bytes`, as they travel between replicas: the
  offsets of the first and last record and how many records they hold. `count` is stated rather than derived
  from the offsets, so a run could one day hold fewer records than offsets without changing shape.

  `stamped: 0` says that the sender read these records and none carries an expiry stamp, so the receiver need not
  look. It is the only value ever sent: a run without the key, which is what an older release sends, says nothing.
  """
  @type run :: %{
          optional(:stamped) => 0,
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

    expiry = Enum.reduce(framed, Expiry.empty(), fn framed, tally -> Expiry.merge(tally, elem(framed, 3).expiry) end)

    declare(%{format: format, first: first, last: first + count - 1, count: count, bytes: bytes}, expiry)
  end

  @doc "`run` with what its sender knows of its records' expiry: only that none is stamped is worth saying."
  @spec declare(run(), Expiry.tally()) :: run()
  def declare(run, {0, nil}), do: Map.put(run, :stamped, 0)
  def declare(run, _stamped_or_unknown), do: run

  @doc """
  The frames of a run that came from another node, ready to append, once everything it claims holds: each
  frame's checksum, offsets that follow one another from `first`, and exactly `count` records up to `last`
  with no byte left over. The offsets are checked because a batch frame's base offset is outside its CRC.
  No record is built, except of a batch that may hold an expiry stamp (`Malachi.Log.BatchFrame.expiry/1`), and
  none at all when the sender says there is no stamp.
  """
  @spec check(run()) :: {:ok, [framed(), ...]} | {:error, term()}
  def check(%{format: format, first: first, last: last, count: count, bytes: bytes} = run) when is_run(run) do
    with {:ok, framed, next_offset} <- split({format, trusted_expiry(run)}, bytes, first, []) do
      if next_offset == last + 1 and count == next_offset - first,
        do: {:ok, framed},
        else: {:error, {:wrong_count, next_offset - first}}
    end
  end

  defp trusted_expiry(%{stamped: 0}), do: Expiry.empty()
  defp trusted_expiry(_run), do: nil

  defp summarize({format, nil}, bytes), do: Frames.summarize_one(format, bytes)

  defp summarize({format, expiry}, bytes) do
    with {:ok, summary, size, rest} <- Frames.summarize_one(format, bytes, :skip),
         do: {:ok, %{summary | expiry: expiry}, size, rest}
  end

  defp split(_scan, <<>>, next_offset, [_ | _] = framed), do: {:ok, Enum.reverse(framed), next_offset}

  defp split(scan, bytes, expected, framed) do
    case summarize(scan, bytes) do
      {:ok, %{base_offset: ^expected} = summary, size, rest} ->
        split(scan, rest, expected + summary.count, [{expected, binary_part(bytes, 0, size), size, summary} | framed])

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
      crc_size: validated.inflated_size,
      expiry: validated.expiry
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

    summary = %{
      base_offset: offset,
      count: 1,
      logical_bytes: size,
      crc: crc,
      crc_size: payload_length,
      expiry: Expiry.tally(Expiry.expires_at(record.headers))
    }

    {offset, frame, size, summary}
  end

  # The records cut into batches that each fit `max_inflated`, in order. Halving until each half fits keeps
  # the batches as large as the bound allows without measuring every record twice.
  defp batches(entries, max_inflated) do
    validated = BatchCodec.build(entries, :none)

    cond do
      validated.inflated_size <= max_inflated ->
        [validated]

      match?([_], entries) ->
        # One record cannot be cut. The wire refuses one past the bound, and the expiry the broker stamps after
        # that (`Malachi.Log.Expiry`) can still take it over by a header: it is stored alone.
        [validated]

      true ->
        {first, second} = Enum.split(entries, div(length(entries), 2))
        batches(first, max_inflated) ++ batches(second, max_inflated)
    end
  end
end
