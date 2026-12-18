defmodule Malachi.Storage.MeasureTest do
  @moduledoc """
  Reading a damaged segment through to its end: the frames that can be read, the stretches that cannot, and
  an end above every offset the segment ever assigned, so a seal there never hands an acknowledged offset to
  another record.
  """
  use ExUnit.Case, async: true
  use ExUnitProperties

  import Malachi.Test.SegmentBytes

  alias Malachi.Log
  alias Malachi.Log.BatchFrame
  alias Malachi.Log.Holes
  alias Malachi.Log.Record
  alias Malachi.Storage.ElixirStore
  alias Malachi.Test.FaultySegmentStore
  alias Malachi.Test.StorageFaults

  @moduletag :tmp_dir

  @prealloc 65_536

  defp measure(directory, format, opts \\ []),
    do: ElixirStore.measure(directory, "segment-0", [format: format, base_offset: 0] ++ opts)

  # `count` frames of `format`, with the byte `at` bytes into frame `index` xored with `mask`.
  defp damaged(format, count, index, at, mask \\ 0x01) do
    bytes = frames(format, count)
    {xor(bytes, Enum.at(frame_starts(bytes, format), index) + at, mask), frame_starts(bytes, format)}
  end

  # A byte inside the CRC of each format, far from every length: the record's timestamp, the batch's first
  # timestamp.
  @inside_crc 20

  describe "a file that reads cleanly" do
    for format <- [:record, :batch], prealloc <- [0, @prealloc] do
      test "ends exactly at its last frame (#{format}, prealloc #{prealloc})", %{tmp_dir: directory} do
        write_segment(directory, frames(unquote(format), 5), unquote(prealloc))

        assert {:ok, %{end_offset: 5, holes: [], records: 5, format: unquote(format)}} =
                 measure(directory, unquote(format))
      end
    end

    test "a file with no frame at all ends at its base", %{tmp_dir: directory} do
      write_segment(directory, <<>>, @prealloc)

      assert {:ok, %{end_offset: 0, holes: [], records: 0, format: :record}} =
               ElixirStore.measure(directory, "segment-0", base_offset: 0)
    end

    test "a missing file is not one", %{tmp_dir: directory} do
      assert measure(directory, :record) == {:error, :enoent}
    end
  end

  describe "a damaged frame with readable frames after it" do
    for format <- [:record, :batch], prealloc <- [0, @prealloc], index <- [0, 2] do
      test "is a hole of exactly its offsets (#{format}, frame #{index}, prealloc #{prealloc})",
           %{tmp_dir: directory} do
        {bytes, starts} = damaged(unquote(format), 5, unquote(index), @inside_crc)
        write_segment(directory, bytes, unquote(prealloc))
        resume = Enum.at(starts, unquote(index) + 1)

        assert {:ok, measured} = measure(directory, unquote(format))
        assert measured.end_offset == 5
        assert measured.records == 4
        assert measured.holes == [%{from: unquote(index), count: 1, bound: :exact, resume: resume}]
      end
    end

    # A batch's base offset is outside its CRC, so a landing takes two frames that chain: two readable frames
    # between the damaged ones for a batch, one for a record.
    for {format, second_index} <- [record: 3, batch: 4] do
      test "two damaged frames are two holes, and the frames between them are read (#{format})",
           %{tmp_dir: directory} do
        bytes = frames(unquote(format), 6)
        starts = frame_starts(bytes, unquote(format))

        bytes =
          bytes
          |> xor(Enum.at(starts, 1) + @inside_crc, 0x01)
          |> xor(Enum.at(starts, unquote(second_index)) + @inside_crc, 0x01)

        write_segment(directory, bytes, 0)

        assert {:ok, %{end_offset: 6, records: 4, holes: [first, second]}} = measure(directory, unquote(format))
        assert {first.from, first.count, first.bound} == {1, 1, :exact}
        assert {second.from, second.count, second.bound} == {unquote(second_index), 1, :exact}
      end
    end

    test "a batch landing with a damaged frame as its second link proves nothing", %{tmp_dir: directory} do
      bytes = frames(:batch, 5)
      starts = frame_starts(bytes, :batch)
      bytes = bytes |> xor(Enum.at(starts, 1) + @inside_crc, 0x01) |> xor(Enum.at(starts, 3) + @inside_crc, 0x01)
      write_segment(directory, bytes, 0)

      assert {:ok, %{records: 1, holes: [%{from: 1, bound: :upper_bound}]}} = measure(directory, :batch)
    end

    test "a batch of several records is a hole of all of them", %{tmp_dir: directory} do
      bytes = batch_frame(0, ["a"]) <> batch_frame(1, ["b", "c", "d"]) <> batch_frame(4, ["e"]) <> batch_frame(5, ["f"])
      [_, second | _] = frame_starts(bytes, :batch)
      write_segment(directory, xor(bytes, second + @inside_crc, 0x01), 0)

      assert {:ok, %{end_offset: 6, records: 3, holes: [%{from: 1, count: 3, bound: :exact}]}} =
               measure(directory, :batch)
    end

    test "a batch before the last one lands on the last, with the end of the data as its second link",
         %{tmp_dir: directory} do
      {bytes, _starts} = damaged(:batch, 3, 1, @inside_crc)
      write_segment(directory, bytes, @prealloc)

      assert {:ok, %{end_offset: 3, records: 2, holes: [%{from: 1, count: 1, bound: :exact}]}} =
               measure(directory, :batch)
    end
  end

  describe "a damaged header" do
    test "a record length that rotted is jumped by the length its fields prove", %{tmp_dir: directory} do
      # The high byte of the payload length: the header now claims far more than the file holds.
      {bytes, _starts} = damaged(:record, 5, 2, 2)
      write_segment(directory, bytes, 0)

      assert {:ok, %{end_offset: 5, records: 4, holes: [%{from: 2, count: 1, bound: :exact}]}} =
               measure(directory, :record)
    end

    test "a batch magic that rotted is jumped by the length its CRC proves", %{tmp_dir: directory} do
      {bytes, _starts} = damaged(:batch, 5, 2, 0)
      write_segment(directory, bytes, 0)

      assert {:ok, %{end_offset: 5, records: 4, holes: [%{from: 2, count: 1, bound: :exact}]}} =
               measure(directory, :batch)
    end

    test "a batch body length that rotted is jumped by the size inside its CRC", %{tmp_dir: directory} do
      {bytes, _starts} = damaged(:batch, 5, 2, 16)
      write_segment(directory, bytes, 0)

      assert {:ok, %{end_offset: 5, records: 4, holes: [%{from: 2, count: 1, bound: :exact}]}} =
               measure(directory, :batch)
    end

    test "a batch base offset that rotted outside its CRC is a hole too", %{tmp_dir: directory} do
      {bytes, _starts} = damaged(:batch, 5, 2, 9)
      write_segment(directory, bytes, 0)

      assert {:ok, %{end_offset: 5, records: 4, holes: [%{from: 2, count: 1, bound: :exact}]}} =
               measure(directory, :batch)
    end

    test "a length and the payload both damaged lose everything past them, counted as a ceiling",
         %{tmp_dir: directory} do
      {bytes, starts} = damaged(:record, 5, 2, 2)
      bytes = xor(bytes, Enum.at(starts, 2) + @inside_crc, 0x01)
      write_segment(directory, bytes, 0)
      lost_bytes = byte_size(bytes) - Enum.at(starts, 2)

      assert {:ok, measured} = measure(directory, :record)
      assert measured.records == 2
      count = ElixirStore.ceiling(:record, lost_bytes)
      assert measured.holes == [%{from: 2, count: count, bound: :upper_bound, resume: byte_size(bytes)}]
      assert measured.end_offset == 2 + count
      assert measured.end_offset >= 5
    end

    test "a ceiling counts the zeros to the physical end of the file", %{tmp_dir: directory} do
      {bytes, starts} = damaged(:record, 5, 2, 2)
      bytes = xor(bytes, Enum.at(starts, 2) + @inside_crc, 0x01)
      write_segment(directory, bytes, @prealloc)

      assert {:ok, %{holes: [%{from: 2, count: count, bound: :upper_bound, resume: @prealloc}]}} =
               measure(directory, :record)

      assert count == ElixirStore.ceiling(:record, @prealloc - Enum.at(starts, 2))
    end
  end

  describe "the last frame damaged" do
    for format <- [:record, :batch], prealloc <- [0, @prealloc] do
      test "is counted from its own bytes, as a ceiling (#{format}, prealloc #{prealloc})", %{tmp_dir: directory} do
        {bytes, starts} = damaged(unquote(format), 5, 4, @inside_crc)
        write_segment(directory, bytes, unquote(prealloc))
        extent = byte_size(bytes) - List.last(starts)
        count = ElixirStore.ceiling(unquote(format), extent)

        assert {:ok, measured} = measure(directory, unquote(format))
        assert measured.records == 4
        assert [%{from: 4, count: ^count, bound: :upper_bound}] = measured.holes
        assert measured.end_offset == 4 + count
      end
    end
  end

  describe "a jump that does not land" do
    test "from a batch header cut short loses the rest, as a ceiling", %{tmp_dir: directory} do
      bytes = frames(:batch, 2) <> binary_part(batch_frame(2, ["c"]), 0, 30)
      write_segment(directory, bytes, 0)

      assert {:ok, %{records: 2, holes: [%{from: 2, count: count, bound: :upper_bound}]}} = measure(directory, :batch)
      assert count == ElixirStore.ceiling(:batch, 30)
    end

    test "on bytes that are not the next frame loses the rest, as a ceiling", %{tmp_dir: directory} do
      # The low byte of the length, so the declared end falls inside the next frame, and the payload too, so
      # neither length is proven.
      {bytes, starts} = damaged(:record, 5, 2, 5, 0x04)
      bytes = xor(bytes, Enum.at(starts, 2) + @inside_crc, 0x01)
      write_segment(directory, bytes, 0)

      assert {:ok, %{records: 2, holes: [%{from: 2, bound: :upper_bound, resume: resume}]}} =
               measure(directory, :record)

      assert resume == byte_size(bytes)
    end

    test "a record whose next frame does not carry the next offset is not a landing", %{tmp_dir: directory} do
      bytes = record_frame(0, "a") <> record_frame(1, "b") <> record_frame(5, "c")
      [_, second, _] = frame_starts(bytes, :record)
      write_segment(directory, xor(bytes, second + @inside_crc, 0x01), 0)

      assert {:ok, %{records: 1, holes: [%{from: 1, bound: :upper_bound}]}} = measure(directory, :record)
    end

    test "a batch whose next frames do not chain is not a landing", %{tmp_dir: directory} do
      bytes = batch_frame(0, ["a"]) <> batch_frame(1, ["b"]) <> batch_frame(2, ["c"]) <> batch_frame(9, ["d"])
      [_, second | _] = frame_starts(bytes, :batch)
      write_segment(directory, xor(bytes, second + @inside_crc, 0x01), 0)

      assert {:ok, %{records: 1, holes: [%{from: 1, bound: :upper_bound}]}} = measure(directory, :batch)
    end
  end

  describe "frames inside a producer's value" do
    test "a record that rotted is never resumed inside its own value", %{tmp_dir: directory} do
      # The value holds a whole frame carrying the next offset, and the length of the damaged record is
      # changed to end where that frame starts. The record's own fields still prove its true end, and that
      # is the only one tried.
      embedded = record_frame(3, "embedded")
      prefix = "value-"

      bytes =
        record_frame(0, "a") <> record_frame(1, "b") <> record_frame(2, prefix <> embedded) <> record_frame(3, "d")

      [_, _, third, _] = frame_starts(bytes, :record)
      <<_::binary-size(third + 2), length::32, _::binary>> = bytes
      # The embedded frame starts after the fixed fields, the key and the prefix.
      shorter = 29 + byte_size("k2") + byte_size(prefix)

      bytes =
        binary_part(bytes, 0, third + 2) <>
          <<shorter::32>> <> binary_part(bytes, third + 6, byte_size(bytes) - third - 6)

      assert shorter < length
      write_segment(directory, bytes, 0)

      assert {:ok, %{end_offset: 4, records: 3, holes: [%{from: 2, count: 1, bound: :exact}]}} =
               measure(directory, :record)
    end
  end

  describe "an internal file of a log" do
    test "ends exactly at the next file's base, past a tail that reads as clean", %{tmp_dir: directory} do
      write_segment(directory, frames(:record, 3), @prealloc)

      assert {:ok, %{end_offset: 7, holes: [%{from: 3, count: 4, bound: :exact}]}} =
               measure(directory, :record, end_limit: 7)
    end

    test "loses exactly up to the next file's base when a jump fails", %{tmp_dir: directory} do
      {bytes, _starts} = damaged(:record, 5, 4, @inside_crc)
      write_segment(directory, bytes, 0)

      assert {:ok, %{end_offset: 9, holes: [%{from: 4, count: 5, bound: :exact}]}} =
               measure(directory, :record, end_limit: 9)
    end

    test "loses nothing when the next file starts where the damage does", %{tmp_dir: directory} do
      {bytes, _starts} = damaged(:record, 5, 4, @inside_crc)
      write_segment(directory, bytes, 0)

      assert {:ok, %{end_offset: 4, holes: []}} = measure(directory, :record, end_limit: 4)
    end
  end

  describe "what is not loss" do
    test "a frame of a newer format is refused", %{tmp_dir: directory} do
      <<head::binary-size(18), version, body::binary>> = batch_frame(1, ["b"])
      newer_body = <<version + 1, body::binary>>
      <<magic::16, base::64, _crc::32, length::32>> = head
      newer = <<magic::16, base::64, :erlang.crc32(newer_body)::32, length::32, newer_body::binary>>
      write_segment(directory, batch_frame(0, ["a"]) <> newer <> batch_frame(2, ["c"]), 0)

      assert measure(directory, :batch) == {:error, {:newer_format, :unknown_version}}
    end

    test "a frame compressed with a codec this release does not know is refused", %{tmp_dir: directory} do
      <<head::binary-size(18), version, attributes::16, _codec, body::binary>> = batch_frame(1, ["b"])
      newer_body = <<version, attributes::16, 99, body::binary>>
      <<magic::16, base::64, _crc::32, length::32>> = head
      newer = <<magic::16, base::64, :erlang.crc32(newer_body)::32, length::32, newer_body::binary>>
      write_segment(directory, batch_frame(0, ["a"]) <> newer <> batch_frame(2, ["c"]), 0)

      assert measure(directory, :batch) == {:error, {:newer_format, {:unknown_codec, 99}}}
    end

    test "a file of the other format is refused", %{tmp_dir: directory} do
      write_segment(directory, frames(:record, 2), 0)

      assert {:error, {:format_mismatch, :record, :batch}} = measure(directory, :batch)
    end
  end

  test "ceiling/2 fits the smallest frame of each format in the bytes, never 0" do
    assert ElixirStore.ceiling(:record, 0) == 1
    assert ElixirStore.ceiling(:record, Record.min_frame_size()) == 1
    assert ElixirStore.ceiling(:record, Record.min_frame_size() + 1) == 2
    assert ElixirStore.ceiling(:batch, BatchFrame.min_frame_size() * 3) == 3 * BatchFrame.max_count()
  end

  describe "Log.measure/2" do
    defp file_name(base_offset), do: String.pad_leading(Integer.to_string(base_offset), 20, "0")

    test "walks every file, each bounded by the next, and joins a stretch that crosses them",
         %{tmp_dir: directory} do
      first = record_frame(0, "a") <> record_frame(1, "b") <> record_frame(2, "c")
      [_, _, last] = frame_starts(first, :record)
      write_segment(directory, xor(first, last + @inside_crc, 0x01), 0, file_name(0))
      second = record_frame(3, "d") <> record_frame(4, "e") <> record_frame(5, "f")
      write_segment(directory, xor(second, @inside_crc, 0x01), 0, file_name(3))

      assert {:ok, measured} = Log.measure(directory)
      assert measured.end_offset == 6
      assert measured.holes == [{2, 2, :exact}]
      assert Enum.map(measured.files, & &1.base_offset) == [0, 3]
      assert Holes.held(6, measured.holes) == 4
    end

    test "a log with no file is not one", %{tmp_dir: directory} do
      assert Log.measure(directory) == {:error, :enoent}
    end

    test "a file that cannot be measured stops the measurement with its error", %{tmp_dir: directory} do
      write_segment(directory, frames(:record, 2), 0, file_name(0))
      on_exit(fn -> FaultySegmentStore.clear(directory) end)
      FaultySegmentStore.fail(directory, :measure, {:error, :eio})

      assert Log.measure(directory, store: FaultySegmentStore) == {:error, :eio}
    end

    test "a directory that cannot be listed is refused", %{tmp_dir: directory} do
      StorageFaults.make_inaccessible!(directory)

      assert {:error, {:segments_unreadable, :eacces}} = Log.measure(directory)
    end
  end

  # Frames of `format`, the last `count` of them, with one byte of one of them xored.
  defp damage_case do
    gen all(
          format <- member_of([:record, :batch]),
          count <- integer(1..12),
          index <- integer(0..(count - 1)),
          at <- integer(0..200),
          mask <- integer(1..255),
          prealloc <- member_of([0, 4_096])
        ) do
      bytes = frames(format, count)
      start = Enum.at(frame_starts(bytes, format), index)
      size = (Enum.at(frame_starts(bytes, format), index + 1) || byte_size(bytes)) - start
      {format, count, xor(bytes, start + rem(at, size), mask), prealloc}
    end
  end

  property "the end is above every offset the file assigned, and a hole is exact only when it is" do
    check all({format, count, bytes, prealloc} <- damage_case(), max_runs: 300) do
      directory = Path.join(System.tmp_dir!(), "measure_#{System.unique_integer([:positive])}")
      File.mkdir_p!(directory)

      try do
        write_segment(directory, bytes, prealloc)

        case measure(directory, format) do
          {:ok, measured} ->
            assert measured.end_offset >= count

            assert Holes.join_touching(Enum.map(measured.holes, &{&1.from, &1.count, &1.bound})) != [] or
                     measured.records == count

            if Enum.all?(measured.holes, &(&1.bound == :exact)) do
              assert measured.end_offset == count
              assert measured.records + Enum.sum(Enum.map(measured.holes, & &1.count)) == count
            end

          # A flip that leaves the CRC whole and names a version or attributes this release does not know.
          {:error, {:newer_format, _reason}} ->
            assert format == :batch
        end
      after
        File.rm_rf!(directory)
      end
    end
  end
end
