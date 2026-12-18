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

  alias Malachi.BatchCodec
  alias Malachi.Log.{BatchFrame, Record, Segment}
  alias Malachi.Storage.ElixirStore
  alias Malachi.Storage.TailProof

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

  # --- files written byte by byte ---

  defp record_frame(offset, value, opts \\ []),
    do: Record.encode(%{Record.new(value, Keyword.merge([key: "k#{offset}", timestamp: 7], opts)) | offset: offset})

  defp batch_frame(base_offset, values, opts \\ []) do
    entries = for value <- values, do: {Record.new(value, Keyword.merge([key: "k", timestamp: 7], opts)), false}
    entries |> BatchCodec.build(:none) |> BatchFrame.encode(base_offset)
  end

  defp frames(:record, count), do: for(i <- 0..(count - 1), into: <<>>, do: record_frame(i, "value-#{i}"))
  defp frames(:batch, count), do: for(i <- 0..(count - 1), into: <<>>, do: batch_frame(i, ["value-#{i}"]))

  # The segment file holding `bytes`, followed by zeros up to `prealloc` bytes when that is more.
  defp write_segment(directory, bytes, prealloc) do
    padding = max(prealloc - byte_size(bytes), 0)
    File.write!(Path.join(directory, "segment-0.log"), [bytes, :binary.copy(<<0>>, padding)])
  end

  defp recover(directory, format, prealloc),
    do: ElixirStore.recover(directory, "segment-0", format: format, prealloc_bytes: prealloc)

  defp xor(bytes, position, mask) do
    <<head::binary-size(position), byte, tail::binary>> = bytes
    <<head::binary, Bitwise.bxor(byte, mask), tail::binary>>
  end

  # A torn tail is discarded and the segment stays writable; the frame counts only when its bytes, zeros
  # included, happen to be the whole frame.
  defp assert_torn_or_whole(store, before) do
    case ElixirStore.next_offset(store) do
      ^before -> assert %{reason: :incomplete} = ElixirStore.integrity(store)
      next -> assert next == before + 1
    end

    assert {:ok, _store, _first, _last} = ElixirStore.append(store, [Record.new("after")])
  end

  describe "a write that stopped is still discarded" do
    for headers <- [[], [{"h", "x"}]], prealloc <- [0, @prealloc] do
      test "a record frame cut at every byte (headers #{inspect(headers)}, prealloc #{prealloc})",
           %{tmp_dir: directory} do
        last = record_frame(3, "value-3", headers: unquote(headers))

        for cut <- 1..(byte_size(last) - 1) do
          write_segment(directory, frames(:record, 3) <> binary_part(last, 0, cut), unquote(prealloc))
          {:ok, store} = recover(directory, :record, unquote(prealloc))
          assert_torn_or_whole(store, 3)
          :ok = ElixirStore.close(store)
        end
      end
    end

    for format <- [:record, :batch], prealloc <- [0, 524_288] do
      test "a #{format} frame larger than the tail window, cut anywhere (prealloc #{prealloc})",
           %{tmp_dir: directory} do
        value = :binary.copy("v", 200_000)

        last =
          case unquote(format) do
            :record -> record_frame(3, value)
            :batch -> batch_frame(3, [value])
          end

        for cut <- [40, 30_000, 65_546, 70_000, 190_000, byte_size(last) - 5] do
          write_segment(directory, frames(unquote(format), 3) <> binary_part(last, 0, cut), unquote(prealloc))
          {:ok, store} = recover(directory, unquote(format), unquote(prealloc))
          assert ElixirStore.next_offset(store) == 3
          assert %{reason: :incomplete} = ElixirStore.integrity(store)
          :ok = ElixirStore.close(store)
        end
      end
    end

    test "after a large write stopped past the window, smaller appends and another crash leave a blank tail",
         %{tmp_dir: directory} do
      last = record_frame(3, :binary.copy("v", 100_000))
      write_segment(directory, frames(:record, 3) <> binary_part(last, 0, 90_000), 524_288)

      {:ok, store} = recover(directory, :record, 524_288)
      assert ElixirStore.next_offset(store) == 3
      {:ok, store, 3, 3} = ElixirStore.append(store, [Record.new("small")])
      {:ok, store} = ElixirStore.sync(store)
      # A crash: the descriptor goes away with nothing trimmed.
      :ok = :file.close(store.file_descriptor)

      {:ok, again} = recover(directory, :record, 524_288)
      assert ElixirStore.integrity(again) == :ok
      assert ElixirStore.next_offset(again) == 4
      assert {:ok, records} = ElixirStore.read(again, 0, 10)
      assert Enum.map(records, & &1.value) == ["value-0", "value-1", "value-2", "small"]
      :ok = ElixirStore.close(again)
    end

    for prealloc <- [0, 524_288] do
      test "a large last frame that rotted and ends in five or more zeros is still read as torn (known limit, prealloc #{prealloc})",
           %{tmp_dir: directory} do
        # The value ends in a zero byte, and the header count adds four more: with one copy, nothing tells
        # this from a write that stopped five bytes short of the end, so it is discarded.
        last = record_frame(3, :binary.copy("v", 100_000) <> <<0>>)
        rotted = xor(last, 30_000, 0x01)
        write_segment(directory, frames(:record, 3) <> rotted, unquote(prealloc))

        {:ok, store} = recover(directory, :record, unquote(prealloc))
        assert ElixirStore.next_offset(store) == 3
        assert %{reason: :incomplete} = ElixirStore.integrity(store)
        :ok = ElixirStore.close(store)
      end
    end
  end

  describe "rot in the last entry's lengths is kept" do
    # Every byte of the key length, the value length and the header count of a last entry with no
    # headers, flipped one way and the other: the fields that rule 3 reads to tell rot from a stop.
    for prealloc <- [0, @prealloc], mask <- [0x01, 0xFF] do
      test "in a record frame (prealloc #{prealloc}, mask #{mask})", %{tmp_dir: directory} do
        last = record_frame(3, "value-3")
        payload = 10
        key_length = payload + 17
        value_length = key_length + 4 + byte_size("k3")
        header_count = value_length + 4 + byte_size("value-3")

        for position <-
              Enum.concat([key_length..(key_length + 3), value_length..(value_length + 3)]) ++
                Enum.to_list(header_count..(header_count + 3)) do
          write_segment(directory, frames(:record, 3) <> xor(last, position, unquote(mask)), unquote(prealloc))
          {:ok, store} = recover(directory, :record, unquote(prealloc))
          assert ElixirStore.next_offset(store) == 3, "byte #{position}"
          assert ElixirStore.append(store, [Record.new("again")]) == {:error, :damaged_tail}, "byte #{position}"
          :ok = ElixirStore.close(store)
        end
      end

      test "in a batch frame stored without compression (prealloc #{prealloc}, mask #{mask})",
           %{tmp_dir: directory} do
        last = batch_frame(3, ["value-3"])
        # flags(1), key presence(1), key length(4), key "k", value length(4), value, timestamp(8), count(4)
        entry = 62
        key_length = entry + 2
        value_length = key_length + 4 + 1
        header_count = value_length + 4 + byte_size("value-3") + 8

        for position <-
              Enum.concat([key_length..(key_length + 3), value_length..(value_length + 3)]) ++
                Enum.to_list(header_count..(header_count + 3)) do
          write_segment(directory, frames(:batch, 3) <> xor(last, position, unquote(mask)), unquote(prealloc))
          {:ok, store} = recover(directory, :batch, unquote(prealloc))
          assert ElixirStore.next_offset(store) == 3, "byte #{position}"
          assert ElixirStore.append(store, [Record.new("again")]) == {:error, :damaged_tail}, "byte #{position}"
          :ok = ElixirStore.close(store)
        end
      end
    end
  end

  describe "a last frame whose CRC verifies is kept" do
    for prealloc <- [0, @prealloc] do
      test "a batch whose only damage is its base offset (prealloc #{prealloc})", %{tmp_dir: directory} do
        # The base offset is outside the CRC, so the scan refuses the frame as out of place. Its bytes are
        # whole, and the CRC says so.
        write_segment(directory, frames(:batch, 3) <> xor(batch_frame(3, ["value-3"]), 9, 0x40), unquote(prealloc))

        {:ok, store} = recover(directory, :batch, unquote(prealloc))
        assert %{reason: :bad_offset} = ElixirStore.integrity(store)
        assert ElixirStore.append(store, [Record.new("again")]) == {:error, :damaged_tail}
        :ok = ElixirStore.close(store)
      end

      test "a batch in a version this release does not know (prealloc #{prealloc})", %{tmp_dir: directory} do
        <<magic::16, base::64, _crc::32, length::32, _version::8, body::binary>> = batch_frame(3, ["value-3"])
        newer = <<2::8, body::binary>>
        frame = <<magic::16, base::64, :erlang.crc32(newer)::32, length::32, newer::binary>>
        write_segment(directory, frames(:batch, 3) <> frame, unquote(prealloc))

        {:ok, store} = recover(directory, :batch, unquote(prealloc))
        assert %{reason: :unknown_version} = ElixirStore.integrity(store)
        assert ElixirStore.append(store, [Record.new("again")]) == {:error, :damaged_tail}
        :ok = ElixirStore.close(store)
      end
    end
  end

  describe "a rotted length" do
    test "that points at a frame a producer wrote inside a value keeps the tail and serves nothing past it",
         %{tmp_dir: directory} do
      # The fourth record's value holds the bytes of a record frame for offset 4. A flip in the third
      # frame's length sends its declared end into that value: the bytes are kept, and the reader still
      # stops at the damage.
      embedded = record_frame(4, "not-a-record")
      third = record_frame(2, "value-2")
      fourth = record_frame(3, :binary.copy("p", 3) <> embedded)
      shift = byte_size(third) + 10 + 29 + byte_size("k3") + 3 - 10
      <<magic::16, length::32, rest::binary>> = third
      rotted = <<magic::16, length + shift::32, rest::binary>>
      write_segment(directory, frames(:record, 2) <> rotted <> fourth, 0)

      {:ok, store} = recover(directory, :record, 0)
      assert ElixirStore.next_offset(store) == 2
      assert {:ok, records} = ElixirStore.read(store, 0, 10)
      assert Enum.map(records, & &1.value) == ["value-0", "value-1"]
      assert ElixirStore.append(store, [Record.new("again")]) == {:error, :damaged_tail}
      :ok = ElixirStore.close(store)
    end

    test "that claims gigabytes is answered without reading the rest of the file", %{tmp_dir: directory} do
      <<magic::16, _length::32, rest::binary>> = record_frame(1, "value-1")
      huge = <<magic::16, 3_000_000_000::32, rest::binary>>
      write_segment(directory, frames(:record, 1) <> huge <> :binary.copy("x", 32_000_000), 0)

      # Recovery runs under a heap limit that counts the binaries it holds: gathering the file to learn that
      # the frame never ends would take 32 MB and get the process killed.
      parent = self()

      {pid, monitor} =
        spawn_monitor(fn ->
          Process.flag(:max_heap_size, %{size: 1_000_000, kill: true, include_shared_binaries: true})
          {:ok, store} = recover(directory, :record, 0)
          send(parent, {:recovered, ElixirStore.next_offset(store)})
          :ok = ElixirStore.close(store)
        end)

      assert_receive {:recovered, 1}, 10_000
      assert_receive {:DOWN, ^monitor, :process, ^pid, :normal}, 10_000
    end
  end

  describe "a valid frame after the damage" do
    # A value that is mostly zeros puts the zeros inside the frame and lets them fill the tail window,
    # which is what a stopped write looks like. A valid frame at the end the header declares, carrying
    # the next offset, says the frame was written whole.
    defp mostly_zeros, do: "abc" <> :binary.copy(<<0>>, 70_000)

    test "a record frame followed by the next record is kept", %{tmp_dir: directory} do
      rotted = xor(record_frame(2, mostly_zeros()), 38, 0x01)
      write_segment(directory, frames(:record, 2) <> rotted <> record_frame(3, "value-3"), 0)

      {:ok, store} = recover(directory, :record, 0)
      assert %{reason: :bad_crc} = ElixirStore.integrity(store)
      assert ElixirStore.append(store, [Record.new("again")]) == {:error, :damaged_tail}
      :ok = ElixirStore.close(store)
    end

    test "a record frame followed by a record with another offset is not proof", %{tmp_dir: directory} do
      rotted = xor(record_frame(2, mostly_zeros()), 38, 0x01)
      write_segment(directory, frames(:record, 2) <> rotted <> record_frame(9, "value-9"), 0)

      {:ok, store} = recover(directory, :record, 0)
      assert ElixirStore.next_offset(store) == 2
      assert %{reason: :incomplete} = ElixirStore.integrity(store)
      :ok = ElixirStore.close(store)
    end

    for prealloc <- [0, @prealloc * 4] do
      test "a batch frame followed by one batch and the end of the data is kept (prealloc #{prealloc})",
           %{tmp_dir: directory} do
        rotted = xor(batch_frame(2, [mostly_zeros()], headers: [{"h", "x"}]), 74, 0x01)
        write_segment(directory, frames(:batch, 2) <> rotted <> batch_frame(3, ["value-3"]), unquote(prealloc))

        {:ok, store} = recover(directory, :batch, unquote(prealloc))
        assert %{reason: :bad_crc} = ElixirStore.integrity(store)
        assert ElixirStore.append(store, [Record.new("again")]) == {:error, :damaged_tail}
        :ok = ElixirStore.close(store)
      end
    end

    test "a batch frame followed by two batches that chain is kept", %{tmp_dir: directory} do
      rotted = xor(batch_frame(2, [mostly_zeros()], headers: [{"h", "x"}]), 74, 0x01)
      tail = batch_frame(3, ["value-3"]) <> batch_frame(4, ["value-4"])
      write_segment(directory, frames(:batch, 2) <> rotted <> tail, 0)

      {:ok, store} = recover(directory, :batch, 0)
      assert %{reason: :bad_crc} = ElixirStore.integrity(store)
      :ok = ElixirStore.close(store)
    end

    test "a batch frame followed by batches that do not chain is not proof", %{tmp_dir: directory} do
      rotted = xor(batch_frame(2, [mostly_zeros()], headers: [{"h", "x"}]), 74, 0x01)
      tail = batch_frame(3, ["value-3"]) <> batch_frame(9, ["value-9"])
      write_segment(directory, frames(:batch, 2) <> rotted <> tail, 0)

      {:ok, store} = recover(directory, :batch, 0)
      assert ElixirStore.next_offset(store) == 2
      :ok = ElixirStore.close(store)
    end
  end

  describe "batch entries" do
    test "rot in a batch of two entries, the first with no key, the last with no headers, is kept",
         %{tmp_dir: directory} do
      entries = [
        {Record.new("first", key: nil, timestamp: 7), false},
        {Record.new("second", key: "k", timestamp: 7), false}
      ]

      last = entries |> BatchCodec.build(:none) |> BatchFrame.encode(3)
      write_segment(directory, frames(:batch, 3) <> xor(last, 30, 0x01), 0)

      {:ok, store} = recover(directory, :batch, 0)
      assert %{reason: :bad_crc} = ElixirStore.integrity(store)
      assert ElixirStore.append(store, [Record.new("again")]) == {:error, :damaged_tail}
      :ok = ElixirStore.close(store)
    end

    test "a key presence byte that is neither absent nor present proves rot", %{tmp_dir: directory} do
      last = batch_frame(3, ["value-3"])
      # flags(1) then the key's presence byte: 2 names neither, so the lengths cannot be read as an entry.
      <<head::binary-size(63), _presence, rest::binary>> = last
      write_segment(directory, frames(:batch, 3) <> <<head::binary, 2, rest::binary>>, 0)

      {:ok, store} = recover(directory, :batch, 0)
      assert ElixirStore.append(store, [Record.new("again")]) == {:error, :damaged_tail}
      :ok = ElixirStore.close(store)
    end

    test "rot in a batch whose last entry has headers ending in zeros cannot be told from a stop (known limit)",
         %{tmp_dir: directory} do
      last = batch_frame(3, ["value-3"], headers: [{"h", <<"ab", 0, 0>>}])
      write_segment(directory, frames(:batch, 3) <> xor(last, 30, 0x01), 0)

      {:ok, store} = recover(directory, :batch, 0)
      assert ElixirStore.next_offset(store) == 3
      assert %{reason: :incomplete} = ElixirStore.integrity(store)
      :ok = ElixirStore.close(store)
    end

    test "rot in a compressed batch is not read by its entries", %{tmp_dir: directory} do
      entries = [{Record.new("value-3", key: "k", timestamp: 7), false}]
      last = entries |> BatchCodec.build(:zstd) |> BatchFrame.encode(3)
      # Zeros at the end of a compressed payload would be the codec's, not a header count.
      write_segment(directory, frames(:batch, 3) <> xor(last, 30, 0x01) <> <<0, 0>>, 0)

      {:ok, store} = recover(directory, :batch, 0)
      refute ElixirStore.next_offset(store) > 3
      :ok = ElixirStore.close(store)
    end
  end

  describe "TailProof.prove/5 on its own" do
    test "answers torn at the end of the file and on a descriptor it cannot read", %{tmp_dir: directory} do
      path = Path.join(directory, "bytes")
      File.write!(path, record_frame(0, "value-0"))
      {:ok, fd} = :file.open(path, [:read, :raw, :binary])
      size = File.stat!(path).size

      assert TailProof.prove(fd, size, 1, size, :eof) == :torn
      assert TailProof.frame_at(fd, :record, 0, size) == {:ok, %{base_offset: 0, count: 1, size: size}}
      assert TailProof.frame_at(fd, :batch, 0, size) == :none
      :ok = :file.close(fd)

      assert TailProof.prove(fd, 0, 0, size, {:error, :bad_crc}) == :torn
    end
  end
end
