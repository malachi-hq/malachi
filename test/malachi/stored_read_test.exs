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
  @limits %{max_bytes: 262_144, max_frame: 1_048_576, accept: [:none, :zstd]}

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

  # The records of the segment from `offset`, for a page that already holds some.
  defp read(ref, segment_id, offset, max, limits) do
    offer = %{segment: %{id: segment_id, length: nil}, take: :records}
    StoredRead.read_segment(make_ref(), offer, ref, offset, max, limits)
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
        CallTrace.calls(decoders, [pids: traced], fn -> send(self(), read(ref, @segment, 1, 9, @limits)) end)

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
        assert {:ok, [_ | _] = read} = read(ref, @segment, offset, max, %{@limits | max_bytes: max_bytes})
        assert {:ok, expected} = ReplicationServer.read(ref, @segment, offset, max)
        assert read == Enum.take(expected, length(read))
      end

      assert read(ref, @segment, total, max, @limits) == :eof
    end
  end

  test "a server that does not know the call is read as before" do
    [record] = records(["old"])
    assert read(older({:ok, [record]}), @segment, 0, 5, @limits) == {:ok, [record]}
    assert read(older(:eof), @segment, 0, 5, @limits) == :eof
  end

  test "a server that is gone fails the read" do
    assert read({:no_such_server, node()}, @segment, 0, 5, @limits) == {:error, :unreachable}
  end

  test "damage is answered as the server's own read answers it" do
    {ref, _server, path} = holding([~w(a b), ~w(c d)], :batch)
    assert {:ok, [_ | _]} = ReplicationServer.read(ref, @segment, 0, 1)
    {:ok, fd} = :file.open(path, [:read, :write, :raw, :binary])
    {:ok, bytes} = :file.pread(fd, 0, 10_000)
    {:ok, _summary, first, _rest} = Frames.summarize_one(:batch, bytes)
    :ok = :file.pwrite(fd, first + 30, <<0xFFFFFFFF::32>>)
    :ok = :file.close(fd)

    assert {:ok, [%{value: "b"}]} = read(ref, @segment, 1, 9, @limits)
    assert read(ref, @segment, 2, 9, @limits) == ReplicationServer.read(ref, @segment, 2, 9)
  end

  test "a damaged record is never served, whichever frame of the read it is in" do
    {ref, _server, path} = holding([~w(a b c)], :record)
    assert {:ok, [_ | _]} = ReplicationServer.read(ref, @segment, 0, 1)
    {:ok, _summary, first, _rest} = Frames.summarize_one(:record, File.read!(path))
    {:ok, fd} = :file.open(path, [:read, :write, :raw, :binary])
    :ok = :file.pwrite(fd, first + 30, <<0xFFFFFFFF::32>>)
    :ok = :file.close(fd)

    assert {:ok, [%{value: "a"}]} = read(ref, @segment, 0, 9, @limits)
    assert read(ref, @segment, 1, 9, @limits) == ReplicationServer.read(ref, @segment, 1, 9)
  end

  describe "for a page that holds nothing yet" do
    @slice %{key_start: 0, key_end: 16, keyspace_size: 16}

    defp offered(ref, offset, max, changes \\ %{}, limits \\ %{}) do
      offer = %{
        segment: %{id: @segment, state: :sealed, format: :batch, length: nil, expiry: :none},
        reader: @slice,
        source: @slice,
        floor: 0,
        ceiling: 1_000,
        take: :any,
        bytes: 0
      }

      StoredRead.read_segment(make_ref(), Map.merge(offer, changes), ref, offset, max, Map.merge(@limits, limits))
    end

    defp places({:stored, batches}), do: Enum.map(batches, &{&1.base_offset, &1.count})

    test "whole batches are answered from the one holding the offset" do
      {ref, _server, _path} = holding([~w(a b), ~w(c), ~w(d e)], :batch)
      assert places(offered(ref, 1, 9)) == [{0, 2}, {2, 1}, {3, 2}]
      assert places(offered(ref, 1, 2)) == [{0, 2}, {2, 1}]
      assert places(offered(ref, 0, 9, %{ceiling: 4})) == [{0, 2}, {2, 1}]
      assert offered(ref, 5, 9) == :eof
    end

    test "a page that holds batches takes only what still fits whole" do
      {ref, _server, _path} = holding([~w(a b), ~w(c)], :batch)
      held = %{take: :stored, bytes: 100}
      assert places(offered(ref, 0, 2, held)) == [{0, 2}]
      assert offered(ref, 0, 1, held) == {:stored, []}
      assert offered(ref, 0, 9, held, %{max_bytes: 110}) == {:stored, []}
      assert offered(ref, 0, 9, Map.put(held, :source, nil)) == {:stored, []}
      assert offered(older({:ok, records(["old"])}), 0, 9, held) == {:stored, []}
    end

    test "records are answered with what kept their batches from being served" do
      {ref, _server, _path} = holding([~w(a b), ~w(c)], :batch, :zstd)
      assert places(offered(ref, 0, 9)) == [{0, 2}, {2, 1}]
      assert {:inflated, :codec, [_, _, _]} = offered(ref, 0, 9, %{}, %{accept: [:none]})
      assert {:inflated, :boundary, [%{value: "b"}, _]} = offered(ref, 1, 9, %{floor: 1})
      assert {:inflated, :budget, [_ | _]} = offered(ref, 0, 9, %{}, %{max_bytes: 10})
      assert {:inflated, :foreign_keys, [_ | _]} = offered(ref, 0, 9, %{source: nil})

      {ref, _server, _path} = holding([~w(a b)], :record)
      # The copy says how its frames are written, not the metadata.
      assert {:inflated, :record_format, [_, _]} = offered(ref, 0, 9)
      assert {:inflated, :unknown, [%{value: "old"}]} = offered(older({:ok, records(["old"])}), 0, 9)
    end

    test "a compressed batch served whole needs room for its stored size only" do
      {ref, _server, _path} = holding([[String.duplicate("x", 1_100_000)]], :batch, :zstd)
      assert places(offered(ref, 0, 9, %{}, %{max_bytes: 2_000_000})) == [{0, 1}]
      assert {:error, {:large_batch, _bytes}} = offered(ref, 0, 9, %{}, %{max_bytes: 2_000_000, accept: [:none]})
    end
  end

  describe "a large batch" do
    test "is answered with its stored size until the caller allows it" do
      {ref, _server, _path} = holding([["a"], [String.duplicate("x", 1_100_000)]], :batch)
      assert {:ok, [%{value: "a"}]} = read(ref, @segment, 0, 9, @limits)
      assert {:error, {:large_batch, bytes}} = read(ref, @segment, 1, 9, @limits)
      assert bytes > 1_100_000
      assert {:ok, [%{offset: 1}]} = read(ref, @segment, 1, 9, %{@limits | max_frame: bytes})
    end

    test "counts what it inflates to" do
      {ref, _server, _path} = holding([[String.duplicate("x", 1_100_000)]], :batch, :zstd)
      assert {:error, {:large_batch, bytes}} = read(ref, @segment, 0, 9, @limits)
      assert bytes > 1_100_000
      assert {:ok, [_record]} = read(ref, @segment, 0, 9, %{@limits | max_frame: bytes})
    end

    test "batches that compress to little stop the read once they inflate to the limit together" do
      {ref, _server, _path} = holding(List.duplicate([String.duplicate("x", 400_000)], 5), :batch, :zstd)
      assert {:ok, [%{offset: 0}, %{offset: 1}]} = read(ref, @segment, 0, 9, @limits)
    end
  end

  test "records/5 leaves the batches past the count alone, whatever is in them" do
    {_ref, _pid, path} = holding([~w(a b), ~w(c)], :batch)
    bytes = File.read!(path) <> "not a frame"
    assert {:ok, [%{value: "a"}, %{value: "b"}]} = StoredRead.records(:batch, bytes, 0, 2, 1_048_576)
  end

  test "records/5 stops before a frame it cannot read, and fails when that is the first" do
    [{0, first, _, _}] = [FrameRun.frame(batch(~w(a b), :none), 0)]
    assert {:ok, [%{value: "b"}]} = StoredRead.records(:batch, first <> <<1, 2, 3>>, 1, 9, 1_000)
    assert {:error, _reason} = StoredRead.records(:batch, <<1, 2, 3>>, 0, 9, 1_000)
    assert StoredRead.records(:batch, <<0::800>>, 0, 9, 1_000) == {:error, :blank}
  end
end
