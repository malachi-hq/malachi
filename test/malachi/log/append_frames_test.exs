defmodule Malachi.Log.AppendFramesTest do
  # Frames that were encoded elsewhere enter a log and a store byte for byte, through the same buffer as
  # records, and everything that refuses records refuses them.
  use ExUnit.Case, async: true

  alias Malachi.BatchCodec
  alias Malachi.Log
  alias Malachi.Log.FrameRun
  alias Malachi.Log.Record
  alias Malachi.Log.SegmentFiles
  alias Malachi.Storage.ElixirStore

  @moduletag :tmp_dir

  defp rec(value), do: Record.new(value, key: "k", timestamp: 1)
  defp recs(values), do: Enum.map(values, &rec/1)

  defp file(dir, base), do: File.read!(SegmentFiles.path(dir, SegmentFiles.id(base), :log))

  for format <- [:record, :batch] do
    test "#{format}: frames land as the same bytes the records would have", %{tmp_dir: dir} do
      format = unquote(format)
      [by_records, by_frames] = for name <- ["records", "frames"], do: Path.join(dir, name)

      for {directory, append} <- [
            {by_records, fn log, values -> Log.append(log, recs(values)) end},
            {by_frames,
             fn log, values -> Log.append_frames(log, format, FrameRun.build(format, recs(values), log.next_offset)) end}
          ] do
        {:ok, log} = Log.open(directory, base_offset: 10, format: format)
        {:ok, log, 10, 12} = append.(log, ~w(a b c))
        {:ok, log, 13, 13} = append.(log, ~w(d))
        {:ok, log} = Log.sync(log)
        assert {:ok, records} = Log.read(log, 10, 10)
        assert Enum.map(records, & &1.value) == ~w(a b c d)
        :ok = Log.close(log)
      end

      assert file(by_frames, 10) == file(by_records, 10)
    end
  end

  test "a compressed batch keeps its bytes", %{tmp_dir: dir} do
    entries = for v <- ~w(a b c), do: {rec(String.duplicate(v, 200)), false}
    {0, frame, _size, _summary} = framed = FrameRun.frame(BatchCodec.build(entries, :zstd), 0)

    {:ok, log} = Log.open(dir)
    {:ok, log, 0, 2} = Log.append_frames(log, :batch, [framed])
    {:ok, log} = Log.sync(log)
    # The log had no format; the frames decided it, for the files it rolls to as well.
    assert Log.format(log) == :batch
    :ok = Log.close(log)

    assert file(dir, 0) == frame
  end

  test "frames that do not start at the next offset are refused and nothing is written", %{tmp_dir: dir} do
    {:ok, log} = Log.open(dir, format: :record)
    {:ok, log, 0, 0} = Log.append(log, recs(~w(a)))

    assert Log.append_frames(log, :record, FrameRun.build(:record, recs(~w(b)), 5)) ==
             {:error, {:wrong_offset, 1, 5}}

    assert Log.append_frames(log, :record, FrameRun.build(:record, recs(~w(b)), 0)) ==
             {:error, {:wrong_offset, 1, 0}}

    {:ok, log} = Log.sync(log)
    assert {:ok, [%Record{value: "a"}]} = Log.read(log, 0, 10)
    :ok = Log.close(log)
  end

  test "frames of the other format are refused", %{tmp_dir: dir} do
    {:ok, store} = ElixirStore.open(dir, "s", format: :record)
    framed = FrameRun.build(:batch, recs(~w(a)), 0)

    assert ElixirStore.append_frames(store, :batch, framed) == {:error, {:wrong_format, :record}}
    :ok = ElixirStore.close(store)
  end

  test "a store with no format yet takes the one of its first frames", %{tmp_dir: dir} do
    File.write!(SegmentFiles.path(dir, "undecided", :log), <<>>)
    {:ok, store} = ElixirStore.recover(dir, "undecided", [])
    assert ElixirStore.format(store) == nil

    assert {:ok, store, 0, 0} = ElixirStore.append_frames(store, :batch, FrameRun.build(:batch, recs(~w(a)), 0))
    assert ElixirStore.format(store) == :batch
    :ok = ElixirStore.close(store)
  end

  test "a sealed segment and a segment with a damaged tail refuse frames", %{tmp_dir: dir} do
    framed = FrameRun.build(:record, recs(~w(z)), 1)

    {:ok, store} = ElixirStore.open(dir, "sealed", format: :record)
    {:ok, store, 0, 0} = ElixirStore.append(store, recs(~w(a)))
    {:ok, store} = ElixirStore.seal(store)
    assert ElixirStore.append_frames(store, :record, framed) == {:error, :sealed}
    :ok = ElixirStore.close(store)

    {:ok, store} = ElixirStore.open(dir, "rotted", format: :record)
    {:ok, store, 0, 1} = ElixirStore.append(store, recs(~w(a b)))
    {:ok, store} = ElixirStore.sync(store)
    :ok = ElixirStore.close(store)
    path = SegmentFiles.path(dir, "rotted", :log)
    data = File.read!(path)
    last = byte_size(data) - 1
    <<head::binary-size(last), byte>> = data
    File.write!(path, <<head::binary, Bitwise.bxor(byte, 0xFF)>>)

    {:ok, store} = ElixirStore.recover(dir, "rotted", format: :record)
    assert ElixirStore.append_frames(store, :record, framed) == {:error, :damaged_tail}
    :ok = ElixirStore.close(store)
  end

  test "frames count toward the size and count triggers like records", %{tmp_dir: dir} do
    {:ok, store} = ElixirStore.open(dir, "s", format: :record, flush_count: 2)
    {:ok, store, 0, 0} = ElixirStore.append_frames(store, :record, FrameRun.build(:record, recs(~w(a)), 0))
    assert ElixirStore.pending?(store)
    {:ok, store, 1, 1} = ElixirStore.append_frames(store, :record, FrameRun.build(:record, recs(~w(b)), 1))
    refute ElixirStore.pending?(store)
    :ok = ElixirStore.close(store)
  end
end
