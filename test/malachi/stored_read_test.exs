defmodule Malachi.Broker.StoredReadTest do
  # Not async: call tracing is set for the whole VM (`Malachi.Test.CallTrace`).
  use ExUnit.Case, async: false
  use ExUnitProperties

  alias Malachi.BatchCodec
  alias Malachi.Broker.StoredRead
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Log.FrameRun
  alias Malachi.Log.Frames
  alias Malachi.Log.Record
  alias Malachi.Log.SegmentFiles
  alias Malachi.Storage.ElixirStore
  alias Malachi.Storage.Layout
  alias Malachi.Test.CallTrace
  alias Malachi.Test.TmpDir

  @segment {{"events", 0}, 0}
  @limits %{max_bytes: 262_144, max_frame: 1_048_576}

  defp records(values), do: Enum.map(values, &Record.new(&1, key: "k", timestamp: 1))
  defp batch(values, codec), do: values |> records() |> Enum.map(&{&1, false}) |> BatchCodec.build(codec)

  # A server holding `appends`, lists of values, each one append (one batch, in the batch format).
  defp holding(appends, format, codec \\ :none) do
    directory = TmpDir.path("malachi_stored_read")
    on_exit(fn -> File.rm_rf!(directory) end)
    {:ok, store} = ElixirStore.open(Layout.segment_directory(directory, @segment), SegmentFiles.id(0), format: format)

    store =
      Enum.reduce(appends, store, fn values, store ->
        {:ok, store, _first, _last} =
          if format == :batch,
            do: ElixirStore.append_encoded(store, batch(values, codec)),
            else: ElixirStore.append(store, records(values))

        store
      end)

    {:ok, store} = ElixirStore.sync(store)
    :ok = ElixirStore.close(store)
    name = :"stored_read_#{System.unique_integer([:positive])}"
    pid = start_supervised!({ReplicationServer, name: name, directory: directory}, id: name)
    {{name, node()}, pid, Path.join(Layout.segment_directory(directory, @segment), SegmentFiles.id(0) <> ".log")}
  end

  # A server of a release before `read_batches`.
  defp older(reply) do
    spawn_link(fn -> answer_as_older(reply) end)
  end

  defp answer_as_older(reply) do
    receive do
      {:"$gen_call", from, {:read, @segment, _offset, _max}} -> GenServer.reply(from, reply)
      {:"$gen_call", from, _unknown} -> GenServer.reply(from, {:error, :unknown_call})
    end

    answer_as_older(reply)
  end

  test "the process that holds the copy decodes nothing: the caller does" do
    {ref, server, _path} = holding([~w(a b), ~w(c)], :batch)
    decoders = [{Frames, :decode_all, 2}, {Malachi.Log.BatchFrame, :slice, 3}]

    seen = fn traced ->
      calls =
        CallTrace.calls(decoders, [pids: traced], fn -> send(self(), StoredRead.read(ref, @segment, 1, 9, @limits)) end)

      assert_received {:ok, [%Record{value: "b", offset: 1}, %Record{value: "c", offset: 2}]}
      calls
    end

    assert [{_batch_frame, :slice, _}, {_, :slice, _}] = seen.([server])

    # The read it replaces is decoded by the server, which this trace sees.
    calls = CallTrace.calls(decoders, [pids: [server]], fn -> ReplicationServer.read(ref, @segment, 1, 9) end)
    assert Enum.any?(calls, &match?({Frames, :decode_all, _args}, &1))
  end

  property "answers the records the server's own read answers, up to where a read stops" do
    check all(
            sizes <- list_of(integer(1..9), min_length: 1, max_length: 8),
            {format, codec} <- member_of([{:record, :none}, {:batch, :none}, {:batch, :zstd}]),
            max <- integer(1..20),
            max_bytes <- member_of([1, 200, 262_144]),
            max_runs: 25
          ) do
      total = Enum.sum(sizes)
      {values, []} = Enum.map_reduce(sizes, Enum.map(1..total, &"v#{&1}"), &Enum.split(&2, &1))
      {ref, _server, _path} = holding(values, format, codec)

      for offset <- 0..(total - 1) do
        assert {:ok, [_ | _] = read} = StoredRead.read(ref, @segment, offset, max, %{@limits | max_bytes: max_bytes})
        assert {:ok, expected} = ReplicationServer.read(ref, @segment, offset, max)
        assert read == Enum.take(expected, length(read))
      end

      assert StoredRead.read(ref, @segment, total, max, @limits) == :eof
    end
  end

  test "a server that does not know the call is read as before" do
    [record] = records(["old"])
    assert StoredRead.read(older({:ok, [record]}), @segment, 0, 5, @limits) == {:ok, [record]}
    assert StoredRead.read(older(:eof), @segment, 0, 5, @limits) == :eof
  end

  test "a server that is gone fails the read" do
    assert StoredRead.read({:no_such_server, node()}, @segment, 0, 5, @limits) == {:error, :unreachable}
  end

  test "damage is answered as the server's own read answers it" do
    {ref, _server, path} = holding([~w(a b), ~w(c d)], :batch)
    assert {:ok, [_ | _]} = ReplicationServer.read(ref, @segment, 0, 1)
    {:ok, fd} = :file.open(path, [:read, :write, :raw, :binary])
    {:ok, bytes} = :file.pread(fd, 0, 10_000)
    {:ok, _summary, first, _rest} = Frames.summarize_one(:batch, bytes)
    :ok = :file.pwrite(fd, first + 30, <<0xFFFFFFFF::32>>)
    :ok = :file.close(fd)

    assert {:ok, [%{value: "b"}]} = StoredRead.read(ref, @segment, 1, 9, @limits)
    assert StoredRead.read(ref, @segment, 2, 9, @limits) == ReplicationServer.read(ref, @segment, 2, 9)
  end

  describe "a large batch" do
    test "is answered with its stored size until the caller allows it" do
      {ref, _server, _path} = holding([["a"], [String.duplicate("x", 1_100_000)]], :batch)
      assert {:ok, [%{value: "a"}]} = StoredRead.read(ref, @segment, 0, 9, @limits)
      assert {:error, {:large_batch, bytes}} = StoredRead.read(ref, @segment, 1, 9, @limits)
      assert bytes > 1_100_000
      assert {:ok, [%{offset: 1}]} = StoredRead.read(ref, @segment, 1, 9, %{@limits | max_frame: bytes})
    end

    test "counts what it inflates to" do
      {ref, _server, _path} = holding([[String.duplicate("x", 1_100_000)]], :batch, :zstd)
      assert {:error, {:large_batch, bytes}} = StoredRead.read(ref, @segment, 0, 9, @limits)
      assert bytes > 1_100_000
      assert {:ok, [_record]} = StoredRead.read(ref, @segment, 0, 9, %{@limits | max_frame: bytes})
    end

    test "batches that compress to little stop the read once they inflate to the limit together" do
      {ref, _server, _path} = holding(List.duplicate([String.duplicate("x", 400_000)], 5), :batch, :zstd)
      assert {:ok, [%{offset: 0}, %{offset: 1}]} = StoredRead.read(ref, @segment, 0, 9, @limits)
    end
  end

  test "records/5 stops before a frame it cannot read, and fails when that is the first" do
    [{0, first, _, _}] = [FrameRun.frame(batch(~w(a b), :none), 0)]
    assert {:ok, [%{value: "b"}]} = StoredRead.records(:batch, first <> <<1, 2, 3>>, 1, 9, 1_000)
    assert {:error, _reason} = StoredRead.records(:batch, <<1, 2, 3>>, 0, 9, 1_000)
    assert StoredRead.records(:batch, <<0::800>>, 0, 9, 1_000) == {:error, :blank}
  end
end
