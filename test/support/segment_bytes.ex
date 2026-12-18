defmodule Malachi.Test.SegmentBytes do
  @moduledoc """
  Segment files built byte by byte, for tests that damage frames on purpose: frames of either format, a file
  holding them, the positions they start at, and single-byte flips.
  """

  alias Malachi.BatchCodec
  alias Malachi.Log.BatchFrame
  alias Malachi.Log.Record

  @doc "A record frame at `offset` holding `value`, keyed by its offset, with a fixed timestamp."
  @spec record_frame(non_neg_integer(), binary(), keyword()) :: binary()
  def record_frame(offset, value, opts \\ []),
    do: Record.encode(%{Record.new(value, Keyword.merge([key: "k#{offset}", timestamp: 7], opts)) | offset: offset})

  @doc "An uncompressed batch frame at `base_offset` holding one record per value."
  @spec batch_frame(non_neg_integer(), [binary()], keyword()) :: binary()
  def batch_frame(base_offset, values, opts \\ []) do
    entries = for value <- values, do: {Record.new(value, Keyword.merge([key: "k", timestamp: 7], opts)), false}
    entries |> BatchCodec.build(:none) |> BatchFrame.encode(base_offset)
  end

  @doc "`count` frames of `format` from offset 0, one record each."
  @spec frames(:record | :batch, pos_integer()) :: binary()
  def frames(:record, count), do: for(i <- 0..(count - 1), into: <<>>, do: record_frame(i, "value-#{i}"))
  def frames(:batch, count), do: for(i <- 0..(count - 1), into: <<>>, do: batch_frame(i, ["value-#{i}"]))

  @doc "Writes `bytes` as the segment file `name` in `directory`, followed by zeros up to `prealloc` bytes."
  @spec write_segment(Path.t(), binary(), non_neg_integer(), String.t()) :: Path.t()
  def write_segment(directory, bytes, prealloc, name \\ "segment-0") do
    path = Path.join(directory, name <> ".log")
    padding = max(prealloc - byte_size(bytes), 0)
    File.write!(path, [bytes, :binary.copy(<<0>>, padding)])
    path
  end

  @doc "`bytes` with the byte at `position` xored with `mask`."
  @spec xor(binary(), non_neg_integer(), byte()) :: binary()
  def xor(bytes, position, mask) do
    <<head::binary-size(position), byte, tail::binary>> = bytes
    <<head::binary, Bitwise.bxor(byte, mask), tail::binary>>
  end

  @doc "Where each frame of `format` in `bytes` starts, read from the frames' own headers."
  @spec frame_starts(binary(), :record | :batch) :: [non_neg_integer()]
  def frame_starts(bytes, format), do: walk(bytes, 0, format, [])

  defp walk(bytes, position, _format, acc) when position >= byte_size(bytes), do: Enum.reverse(acc)

  defp walk(bytes, position, :record, acc) do
    <<_::binary-size(position), _magic::16, payload_length::32, _rest::binary>> = bytes
    walk(bytes, position + 10 + payload_length, :record, [position | acc])
  end

  defp walk(bytes, position, :batch, acc) do
    <<_::binary-size(position), _magic::16, _base::64, _crc::32, body_length::32, _rest::binary>> = bytes
    walk(bytes, position + 18 + body_length, :batch, [position | acc])
  end
end
