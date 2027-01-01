defmodule Malachi.Log.RecordTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.Log.Record

  describe "frame sizes" do
    test "the smallest frame is the header and the fixed fields, as an empty record encodes" do
      empty = Record.encode(%{Record.new("", key: nil) | offset: 0})

      assert Record.min_frame_size() == byte_size(empty)
      assert Record.frame_header_size() == 10
    end
  end

  describe "encoded_size/1" do
    test "matches the encoded frame size across key/value/header shapes" do
      records = [
        Record.new("value", key: "key"),
        # nil key (absent) vs empty-binary key: same length here, but exercise both flags
        Record.new("value", key: nil),
        Record.new("value", key: ""),
        Record.new("", key: "k"),
        Record.new("value", key: "k", headers: [{"h1", "v1"}, {"h2", ""}])
      ]

      for record <- records do
        with_offset = %{record | offset: 42}
        assert Record.encoded_size(record) == byte_size(Record.encode(with_offset))
      end
    end

    property "equals byte_size(encode/1) for any record" do
      check all(
              value <- binary(),
              key <- one_of([constant(nil), binary()]),
              headers <- list_of({binary(), binary()}, max_length: 4),
              offset <- integer(0..1_000_000)
            ) do
        record = %{Record.new(value, key: key, headers: headers) | offset: offset}
        assert Record.encoded_size(record) == byte_size(Record.encode(record))
      end
    end
  end

  describe "decode_from/3" do
    property "is what decode_all reads, from the offset on and cut at the count, over damage anywhere" do
      check all(
              values <- list_of(binary(max_length: 20), max_length: 12),
              gap <- integer(1..3),
              from <- integer(0..40),
              max <- integer(0..14),
              damage <- one_of([constant(nil), {integer(0..1_000), integer(1..255)}]),
              cut <- integer(0..30)
            ) do
        frames =
          for {value, i} <- Enum.with_index(values),
              into: <<>>,
              do: Record.encode(%{Record.new(value, key: "k", headers: [{"h", value}], timestamp: i) | offset: i * gap})

        bytes = frames |> damaged(damage) |> binary_part(0, max(0, byte_size(frames) - cut))
        {records, _consumed} = Record.decode_all(bytes)
        wanted = records |> Enum.map(&elem(&1, 0)) |> Enum.drop_while(&(&1.offset < from)) |> Enum.take(max)

        assert Record.decode_from(bytes, from, max) == wanted
      end
    end

    test "stops at a frame whose checksum holds and whose fields do not" do
      good = Record.encode(%{Record.new("v") | offset: 0})
      # a key longer than the payload that says so
      payload = <<1::64, 1::64, 1::8, 999::32, 0::32, 0::32, 0::64>>
      <<magic::binary-size(2), _rest::binary>> = good
      lying = <<magic::binary, byte_size(payload)::32, :erlang.crc32(payload)::32, payload::binary>>

      assert [%Record{offset: 0}] = Record.decode_from(good <> lying <> good, 0, 10)
    end
  end

  defp damaged(<<>>, _damage), do: <<>>
  defp damaged(frames, nil), do: frames

  defp damaged(frames, {at, mask}) do
    at = rem(at, byte_size(frames))
    <<before::binary-size(at), byte, rest::binary>> = frames
    <<before::binary, Bitwise.bxor(byte, mask), rest::binary>>
  end
end
