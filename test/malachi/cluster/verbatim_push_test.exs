defmodule Malachi.Cluster.VerbatimPushTest do
  # The push that carries the frames the primary wrote: what a follower does with every run it can receive,
  # and that its disk ends up with the primary's own bytes without it encoding anything.
  #
  # Not async: call tracing is set for the whole VM (`Malachi.Test.CallTrace`).
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Malachi.BatchCodec
  alias Malachi.Cluster.Catchup
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Log.FrameRun
  alias Malachi.Log.Record
  alias Malachi.Storage.FormatMarker
  alias Malachi.Storage.Layout
  alias Malachi.Test.CallTrace
  alias Malachi.Test.FaultySegmentStore
  alias Malachi.Test.SegmentFilesHelper
  alias Malachi.Test.TmpDir
  alias Malachi.Test.UnknownMessages

  @segment {{"events", 0}, 0}
  @encoders [{Record, :encode, 1}, {BatchCodec, :build, 2}]

  defp start(opts \\ []) do
    name = :"verbatim_#{System.unique_integer([:positive])}"
    directory = TmpDir.path("malachi_verbatim")
    on_exit(fn -> File.rm_rf!(directory) end)
    opts = Keyword.merge([name: name, directory: directory, verbatim: fn _format -> true end], opts)
    start_supervised!({ReplicationServer, opts}, id: name)
    {name, directory}
  end

  defp records(values), do: for(value <- values, do: Record.new(value, key: value, timestamp: 1))
  defp run(values, offset, format \\ :record), do: FrameRun.new(format, FrameRun.build(format, records(values), offset))

  defp push(server, run, base \\ 0),
    do: GenServer.cast(server, {:replica_append_frames, @segment, base, run, -1, self()})

  defp bytes(directory) do
    directory |> Layout.segment_directory(@segment) |> SegmentFilesHelper.log_files() |> Enum.map(&File.read!/1)
  end

  defp values(server) do
    case ReplicationServer.read(server, @segment, 0, 1000) do
      {:ok, records} -> Enum.map(records, & &1.value)
      :eof -> []
    end
  end

  defp eventually(fun, tries \\ 150) do
    cond do
      fun.() -> true
      tries == 0 -> false
      true -> Process.sleep(20) && eventually(fun, tries - 1)
    end
  end

  defmacrop assert_ack(answer) do
    quote do: assert_receive({:"$gen_cast", {:replica_ack, @segment, _ref, unquote(answer)}}, 2_000)
  end

  describe "between a primary and its followers" do
    for format <- [:record, :batch], group_commit <- [false, true] do
      test "#{format}, group commit #{group_commit}: followers hold the primary's bytes and encode nothing" do
        format = unquote(format)
        opts = [group_commit: unquote(group_commit), group_commit_interval_ms: 5]
        [{p, pd}, {f1, f1d}, {f2, f2d}] = for _ <- 1..3, do: start(opts)
        followers = Enum.map([f1, f2], &Process.whereis/1)

        calls =
          CallTrace.calls(@encoders, [pids: followers], fn ->
            for batch <- [~w(a b c), ~w(d), ~w(e f)] do
              assert {:ok, _last} = ReplicationServer.replicate(p, @segment, [p, f1, f2], 0, records(batch), format)
            end

            assert eventually(fn -> values(f1) == ~w(a b c d e f) and values(f2) == ~w(a b c d e f) end)
          end)

        assert calls == []
        assert [_one_file] = bytes(pd)
        assert bytes(f1d) == bytes(pd)
        assert bytes(f2d) == bytes(pd)
      end
    end

    test "with the flag off the follower encodes, which the same trace sees" do
      [{p, _}, {f, _}] = for _ <- 1..2, do: start(verbatim: fn _format -> false end)

      for {format, expected, segment} <- [{:record, Record, {{"r", 0}, 0}}, {:batch, BatchCodec, {{"b", 0}, 0}}] do
        calls =
          CallTrace.calls(@encoders, [pids: [Process.whereis(f)]], fn ->
            assert {:ok, 1} = ReplicationServer.replicate(p, segment, [p, f], 0, records(~w(a b)), format)
          end)

        assert Enum.any?(calls, &match?({^expected, _function, _args}, &1))
      end
    end

    test "the flag picks the shape of each push, and the other shape keeps its exact tuple" do
      flag = :atomics.new(1, [])
      {p, _} = start(verbatim: fn _format -> :atomics.get(flag, 1) == 1 end)
      primary = {p, node()}
      [first, second, third] = for v <- ~w(a b c), do: records([v])

      replicate = fn records, segment, format ->
        ReplicationServer.replicate_async(p, segment, [p, self()], 0, records, self(), :t, format)
      end

      replicate.(first, @segment, :record)
      assert_receive {:"$gen_cast", {:replica_append, @segment, 0, 0, ^first, -1, ^primary}}

      :atomics.put(flag, 1, 1)
      replicate.(second, @segment, :record)
      expected = run(~w(b), 1)
      assert_receive {:"$gen_cast", {:replica_append_frames, @segment, 0, ^expected, -1, ^primary}}

      batch_segment = {{"events", 1}, 0}
      replicate.(third, batch_segment, :batch)
      expected = run(~w(c), 0, :batch)
      assert_receive {:"$gen_cast", {:replica_append_frames, ^batch_segment, 0, ^expected, -1, ^primary}}

      :atomics.put(flag, 1, 0)
      replicate.(first, batch_segment, :batch)
      assert_receive {:"$gen_cast", {:replica_append, ^batch_segment, 0, 1, ^first, -1, ^primary, :batch}}
    end

    test "pushes queued behind the window before the flag came on are applied in order with the new ones" do
      flag = :atomics.new(1, [])
      {p, pd} = start(verbatim: fn _format -> :atomics.get(flag, 1) == 1 end, replication_window: 1)
      {f, fd} = start()
      follower = Process.whereis(f)
      :sys.suspend(follower)

      for {v, i} <- Enum.with_index(~w(a b c d)) do
        if i == 2, do: :atomics.put(flag, 1, 1)
        :ok = ReplicationServer.replicate_async(p, @segment, [p, f], 0, records([v]), self(), i)
      end

      assert eventually(fn -> :queue.len(Map.get(:sys.get_state(p).pending, @segment, :queue.new())) == 3 end)
      :sys.resume(follower)

      for i <- 0..3, do: assert_receive({:replicate_result, ^i, {:ok, ^i}}, 5_000)
      assert bytes(fd) == bytes(pd)
    end

    test "a primary with no follower never asks for the shape" do
      test = self()
      {p, _} = start(verbatim: fn _format -> send(test, :asked) && true end)

      assert {:ok, 0} = ReplicationServer.replicate(p, @segment, [p], 0, records(~w(a)))
      refute_received :asked
    end

    test "a server started with no option pushes a batch segment as frames, whatever the cluster flag says" do
      {p, pd} = start(verbatim: &Catchup.verbatim?/1)
      {f, fd} = start(verbatim: &Catchup.verbatim?/1)

      calls =
        CallTrace.calls(@encoders, [pids: [Process.whereis(f)]], fn ->
          assert {:ok, 1} = ReplicationServer.replicate(p, @segment, [p, f], 0, records(~w(a b)), :batch)
          assert eventually(fn -> values(f) == ~w(a b) end)
        end)

      assert calls == []
      assert bytes(fd) == bytes(pd)
    end

    test "a server started with no option follows the cluster flag, which is off, for a record segment" do
      {p, _} = start()
      assert :sys.get_state(p).verbatim.(:record)
      {:ok, server} = ReplicationServer.start_link(directory: TmpDir.path("malachi_verbatim_default"))
      refute :sys.get_state(server).verbatim.(:record)
      assert :sys.get_state(server).verbatim.(:batch)
      GenServer.stop(server)
    end
  end

  describe "what a follower answers" do
    for group_commit <- [false, true] do
      test "a run at its end is written, and one it holds whole is acked again (group commit #{group_commit})" do
        {f, fd} = start(group_commit: unquote(group_commit), group_commit_interval_ms: 5)
        push(f, run(~w(a b), 10), 10)
        assert_ack({:ok, 11})
        push(f, run(~w(c), 12), 10)
        assert_ack({:ok, 12})
        push(f, run(~w(a b), 10), 10)
        assert_ack({:ok, 12})

        assert bytes(fd) == [run(~w(a b c), 10).bytes]
      end

      test "a run it holds part of is refused and nothing of it is written (group commit #{group_commit})" do
        {f, fd} = start(group_commit: unquote(group_commit), group_commit_interval_ms: 5)
        push(f, run(~w(a b), 0, :batch))
        assert_ack({:ok, 1})
        push(f, run(~w(b c), 1, :batch))
        assert_ack({:error, :out_of_sync})

        assert bytes(fd) == [run(~w(a b), 0, :batch).bytes]
      end
    end

    test "a list of records it holds part of is still acked, as every release has" do
      {f, _} = start()
      GenServer.cast(f, {:replica_append, @segment, 0, 0, records(~w(a b)), -1, self()})
      assert_ack({:ok, 1})
      GenServer.cast(f, {:replica_append, @segment, 0, 1, records(~w(b c)), -1, self()})
      assert_ack({:ok, 1})
    end

    test "behind the run, it says so and copies what it misses from the source" do
      [{p, pd}, {f, fd}] = [start(), start()]
      assert {:ok, 2} = ReplicationServer.replicate(p, @segment, [p], 0, records(~w(a b c)))

      GenServer.cast(f, {:replica_append_frames, @segment, 0, run(~w(c), 2), -1, p})
      assert eventually(fn -> values(f) == ~w(a b c) end)
      assert bytes(fd) == bytes(pd)
    end

    test "a fenced copy answers sealed, and a failed copy its storage error, whatever the run holds" do
      {f, fd} = start(store: FaultySegmentStore)
      FaultySegmentStore.start()
      push(f, run(~w(a), 0))
      assert_ack({:ok, 0})

      assert {:ok, 1, _sizes} = ReplicationServer.seal(f, @segment, 0)
      push(f, run(~w(b), 1))
      assert_ack({:error, :sealed})

      other = {{"events", 1}, 0}
      FaultySegmentStore.fail(Layout.segment_directory(fd, other), :sync, {:error, :eio})

      capture_log(fn ->
        for _ <- 1..2 do
          GenServer.cast(f, {:replica_append_frames, other, 0, run(~w(a), 0), -1, self()})
          assert_receive {:"$gen_cast", {:replica_ack, ^other, _ref, {:error, {:storage, :eio}}}}, 2_000
        end
      end)
    end

    test "the batch format raises the data directory's marker before the first frame" do
      dir = TmpDir.path("malachi_verbatim_marker")
      on_exit(fn -> File.rm_rf!(dir) end)
      File.mkdir_p!(dir)
      :ok = FormatMarker.enforce(dir)
      {f, _} = start(format_marker_dir: dir)

      push(f, run(~w(a), 0, :batch))
      assert_ack({:ok, 0})
      format = FormatMarker.batch_format()
      assert {:ok, {:ok, %{format: ^format}}} = FormatMarker.read(dir)
    end
  end

  describe "a run that does not verify" do
    defp flip_last_bit(%{bytes: bytes} = run) do
      size = byte_size(bytes) - 1
      <<head::binary-size(size), last>> = bytes
      %{run | bytes: <<head::binary, Bitwise.bxor(last, 1)>>}
    end

    for format <- [:record, :batch] do
      test "#{format}: is refused, nothing is written and the copy stays in service" do
        {f, fd} = start()
        push(f, run(~w(a), 0, unquote(format)))
        assert_ack({:ok, 0})
        before = bytes(fd)

        log =
          capture_log(fn ->
            push(f, flip_last_bit(run(~w(b c), 1, unquote(format))))
            assert_ack({:error, :bad_frames})
          end)

        assert log =~ "bad_crc"
        assert values(f) == ~w(a)
        assert bytes(fd) == before
        assert ReplicationServer.failed_segments(f, [@segment]) == {:ok, MapSet.new()}
      end

      test "#{format}: the records it claimed are copied from the source" do
        [{p, pd}, {f, fd}] = [start(), start()]
        format = unquote(format)
        assert {:ok, 0} = ReplicationServer.replicate(p, @segment, [p, f], 0, records(~w(a)), format)
        assert eventually(fn -> values(f) == ~w(a) end)
        assert {:ok, 2} = ReplicationServer.replicate(p, @segment, [p], 0, records(~w(b c)), format)

        capture_log(fn ->
          damaged = flip_last_bit(run(~w(b c), 1, format))
          GenServer.cast(f, {:replica_append_frames, @segment, 0, damaged, -1, p})
          assert eventually(fn -> values(f) == ~w(a b c) end)
        end)

        assert bytes(fd) == bytes(pd)
      end
    end

    test "never creates a copy, and never adds to a fenced one" do
      {f, fd} = start()
      wrong = %{run(~w(a), 0) | format: :batch}

      capture_log(fn ->
        push(f, wrong)
        assert_ack({:error, :bad_frames})
      end)

      refute File.exists?(Layout.segment_directory(fd, @segment))

      {p, _} = start()
      assert {:ok, 2} = ReplicationServer.replicate(p, @segment, [p], 0, records(~w(a b c)))
      push(f, run(~w(a), 0))
      assert_ack({:ok, 0})
      assert {:ok, 1, _sizes} = ReplicationServer.seal(f, @segment, 0)

      capture_log(fn ->
        GenServer.cast(f, {:replica_append_frames, @segment, 0, wrong, -1, p})
        # Anything the push started would have been asked for before this answer.
        assert :sys.get_state(f).catching_up == MapSet.new()
      end)

      assert values(f) == ~w(a)
    end

    test "a map that is not a run is dropped like any unknown message, and the server goes on" do
      {f, fd} = start()
      pid = Process.whereis(f)
      UnknownMessages.expect_from(pid)
      good = run(~w(a), 0)

      capture_log(fn ->
        for bad <- [
              Map.delete(good, :count),
              %{good | format: :avro},
              %{good | first: -1},
              %{good | first: 5},
              %{good | last: nil},
              %{good | count: 0},
              %{good | bytes: [good.bytes]},
              [:not, :a, :map]
            ] do
          push(f, bad)
        end

        push(f, good, -1)
        assert :sys.get_state(f).logs == %{}
      end)

      refute_received {:"$gen_cast", _ack}
      refute File.exists?(Layout.segment_directory(fd, @segment))
      push(f, good)
      assert_ack({:ok, 0})
      assert Process.whereis(f) == pid
    end
  end
end
