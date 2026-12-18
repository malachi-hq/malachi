defmodule Malachi.Storage.RottedTailRecoveryTest do
  @moduledoc """
  Rot in an acknowledged frame must never be read as a write that did not finish. A torn tail is
  discarded and its offsets are written again by the next append, so calling rot torn drops records
  that were acknowledged and hands their offsets to other records, at any replication factor.

  Two shapes make that mistake today:

    * the last frame's last entry has no headers, so the frame ends in the four zero bytes of the
      header count, and the zeros then seem to start inside the frame, which is the torn signature;
    * a length field rots in the middle of the tail, so the scan runs out of bytes inside a frame that
      claims more than the file holds, which reads as a file that ended mid-write.

  In both, the bytes on disk are a whole frame that is wrong, and recovery has to keep them.
  """
  use ExUnit.Case, async: true

  alias Malachi.Log.{Record, Segment}
  alias Malachi.Storage.ElixirStore

  @moduletag :tmp_dir

  @prealloc 65_536

  defp seed(directory, count, opts) do
    {:ok, store} = ElixirStore.open(directory, "segment-0", opts)

    store =
      Enum.reduce(0..(count - 1), store, fn i, acc ->
        {:ok, acc, _first, _last} = ElixirStore.append(acc, [Record.new("value-#{i}", key: "k#{i}")])
        {:ok, acc} = ElixirStore.sync(acc)
        acc
      end)

    path = Segment.path(store.segment)
    logical_end = store.write_position
    :ok = :file.close(store.file_descriptor)
    {path, logical_end}
  end

  # Where each frame starts, read from the frames' own headers.
  defp frame_starts(path, logical_end, format) do
    bytes = binary_part(File.read!(path), 0, logical_end)
    walk_frames(bytes, 0, format, [])
  end

  defp walk_frames(bytes, position, _format, acc) when position >= byte_size(bytes), do: Enum.reverse(acc)

  defp walk_frames(bytes, position, :record, acc) do
    <<_::binary-size(position), _magic::16, payload_length::32, _rest::binary>> = bytes
    walk_frames(bytes, position + 10 + payload_length, :record, [position | acc])
  end

  defp walk_frames(bytes, position, :batch, acc) do
    <<_::binary-size(position), _magic::16, _base::64, _crc::32, body_length::32, _rest::binary>> = bytes
    walk_frames(bytes, position + 18 + body_length, :batch, [position | acc])
  end

  defp flip(path, position) do
    {:ok, fd} = :file.open(path, [:read, :write, :raw, :binary])
    {:ok, <<byte>>} = :file.pread(fd, position, 1)
    :ok = :file.pwrite(fd, position, <<Bitwise.bxor(byte, 0x01)>>)
    :ok = :file.close(fd)
  end

  for format <- [:record, :batch], prealloc <- [0, @prealloc] do
    @tag :skip
    test "rot in the last #{format} frame whose last entry has no headers is kept (prealloc #{prealloc})",
         %{tmp_dir: directory} do
      opts = [format: unquote(format), prealloc_bytes: unquote(prealloc)]
      {path, logical_end} = seed(directory, 5, opts)
      last = List.last(frame_starts(path, logical_end, unquote(format)))
      # A byte of the timestamp in a record frame, of the first timestamp in a batch frame: both inside
      # the CRC and both far from the zeros the frame ends in.
      flip(path, last + 20)
      written = binary_part(File.read!(path), 0, logical_end)

      {:ok, recovered} = ElixirStore.recover(directory, "segment-0", opts)

      assert %{reason: :bad_crc, position: ^last} = ElixirStore.integrity(recovered)
      assert ElixirStore.next_offset(recovered) == 4
      assert ElixirStore.append(recovered, [Record.new("again")]) == {:error, :damaged_tail}
      :ok = ElixirStore.close(recovered)
      assert binary_part(File.read!(path), 0, logical_end) == written
    end
  end

  for prealloc <- [0, @prealloc] do
    @tag :skip
    test "a rotted length in the middle of the tail keeps every acknowledged frame after it (prealloc #{prealloc})",
         %{tmp_dir: directory} do
      opts = [format: :record, prealloc_bytes: unquote(prealloc)]
      {path, logical_end} = seed(directory, 5, opts)
      third = Enum.at(frame_starts(path, logical_end, :record), 2)
      # The high byte of the third frame's payload length: it now claims far more than the file holds.
      flip(path, third + 2)
      written = binary_part(File.read!(path), 0, logical_end)

      {:ok, recovered} = ElixirStore.recover(directory, "segment-0", opts)

      assert %{position: ^third} = ElixirStore.integrity(recovered)
      refute match?(%{reason: :incomplete}, ElixirStore.integrity(recovered))
      assert ElixirStore.append(recovered, [Record.new("again")]) == {:error, :damaged_tail}
      :ok = ElixirStore.close(recovered)
      assert binary_part(File.read!(path), 0, logical_end) == written
    end
  end
end
