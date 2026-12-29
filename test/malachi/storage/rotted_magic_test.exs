defmodule Malachi.Storage.RottedMagicTest do
  @moduledoc """
  The two bytes that open a frame are outside its CRC, and the magics of the two formats differ in one byte: rot there
  can make a frame of one format open as one of the other. It is one damaged frame, like rot in any other byte: never a
  file of the other format, and never a write that did not finish.
  """
  use ExUnit.Case, async: true

  import Malachi.Test.SegmentBytes

  alias Malachi.Log
  alias Malachi.Log.Record
  alias Malachi.Log.SegmentFiles
  alias Malachi.Storage.ElixirStore
  alias Malachi.Storage.FileFormat
  alias Malachi.Test.StorageFaults

  @moduletag :tmp_dir

  # what turns the magic of each format into the other's
  @other_magic Bitwise.bxor(0x51, 0x42)

  defp rot_magic(bytes, start), do: xor(bytes, start + 1, @other_magic)

  for format <- [:record, :batch], prealloc <- [0, 65_536] do
    describe "the first magic of a #{format} file that opens as the other (prealloc #{prealloc})" do
      setup %{tmp_dir: directory} do
        bytes = frames(unquote(format), 5)
        write_segment(directory, rot_magic(bytes, 0), unquote(prealloc))

        %{
          second: Enum.at(frame_starts(bytes, unquote(format)), 1),
          opts: [base_offset: 0, prealloc_bytes: unquote(prealloc)]
        }
      end

      test "is measured as one hole, whether or not the format is known", %{tmp_dir: directory, second: second} = ctx do
        for opts <- [[format: unquote(format)], []] do
          assert {:ok, %{format: unquote(format), end_offset: 5, records: 4, holes: [hole]}} =
                   ElixirStore.measure(directory, "segment-0", opts ++ ctx.opts)

          assert hole == %{from: 0, count: 1, bound: :exact, resume: second}
        end
      end

      test "is kept by a recovery, which takes no append over it", %{tmp_dir: directory} = ctx do
        path = Path.join(directory, "segment-0.log")
        before = File.read!(path)

        for opts <- [[format: unquote(format)], []] do
          assert {:ok, store} = ElixirStore.recover(directory, "segment-0", opts ++ ctx.opts)
          assert ElixirStore.format(store) == unquote(format)
          assert %{reason: :bad_magic, position: 0} = ElixirStore.integrity(store)
          assert ElixirStore.append(store, [Record.new("again")]) == {:error, :damaged_tail}
          :ok = ElixirStore.close(store)
          assert File.read!(path) == before
        end
      end

      test "is reported by the scrub as a bad magic", %{tmp_dir: directory} = ctx do
        assert {:error, %{reason: :bad_magic, position: 0}} =
                 ElixirStore.verify(directory, "segment-0", [format: unquote(format)] ++ ctx.opts)
      end
    end
  end

  for format <- [:record, :batch] do
    test "a #{format} log whose first file opens as the other is still a #{format} log", %{tmp_dir: directory} do
      write_segment(directory, rot_magic(frames(unquote(format), 3), 0), 0, SegmentFiles.id(0))
      assert Log.directory_format(directory) == unquote(format)
    end
  end

  # The record's offset sits where a batch keeps its length, so a short last record past offset 56 seemed to claim more
  # bytes than were written, which is what a write that stopped leaves.
  test "the last record of a preallocated file is not discarded as a torn write", %{tmp_dir: directory} do
    bytes = for i <- 0..199, into: <<>>, do: record_frame(i, "v")
    last = List.last(frame_starts(bytes, :record))
    path = write_segment(directory, rot_magic(bytes, last), 65_536)
    before = File.read!(path)

    {:ok, store} = ElixirStore.recover(directory, "segment-0", format: :record, prealloc_bytes: 65_536)
    assert %{reason: :bad_magic, position: ^last} = ElixirStore.integrity(store)
    assert ElixirStore.next_offset(store) == 199
    assert ElixirStore.append(store, [Record.new("again")]) == {:error, :damaged_tail}
    :ok = ElixirStore.close(store)
    assert File.read!(path) == before
  end

  test "a file that is of the other format is refused, its first frame damaged or not", %{tmp_dir: directory} do
    for {held, asked} <- [record: :batch, batch: :record], damage <- [0, 0x01] do
      write_segment(directory, xor(frames(held, 3), 20, damage), 0)

      assert ElixirStore.recover(directory, "segment-0", format: asked) == {:error, {:format_mismatch, held, asked}}
      assert ElixirStore.measure(directory, "segment-0", format: asked) == {:error, {:format_mismatch, held, asked}}
    end
  end

  describe "FileFormat" do
    test "names no format where the first bytes show none", %{tmp_dir: directory} do
      path = Path.join(directory, "bytes")
      assert FileFormat.of_path(path) == {:ok, nil}

      for bytes <- [<<>>, <<0x4D>>, :binary.copy(<<0>>, 4_096), "not a frame at all, and longer than any header"] do
        File.write!(path, bytes)
        assert FileFormat.of_path(path) == {:ok, nil}
      end
    end

    test "recognizes a first frame whose magic became neither", %{tmp_dir: directory} do
      for format <- [:record, :batch] do
        path = write_segment(directory, xor(frames(format, 2), 0, 0xFF), 0)
        assert FileFormat.of_path(path) == {:ok, format}
      end
    end

    test "answers the error of a file it cannot read", %{tmp_dir: directory} do
      path = write_segment(directory, frames(:record, 1), 0)
      {:ok, fd} = :file.open(path, [:read, :raw, :binary])
      :ok = :file.close(fd)
      assert {:error, _closed} = FileFormat.of(fd)

      StorageFaults.make_inaccessible!(directory)
      assert FileFormat.of_path(path) == {:error, :eacces}
    end
  end
end
