defmodule Malachi.Cluster.VerbatimCopiesTest do
  # Every path that copies a segment, with frames instead of records: the target ends up with the source's own
  # frames and nobody encodes anything. The batches are sized so that they do not line up with the 1000 records a
  # copy of records moves at a time, or cutting them differently would go unnoticed.
  #
  # Not async: call tracing is set for the whole VM (`Malachi.Test.CallTrace`).
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Malachi.BatchCodec
  alias Malachi.Cluster.Catchup
  alias Malachi.Cluster.ClusterFlagsCache
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Cluster.Scrubber
  alias Malachi.Cluster.SelfHealing
  alias Malachi.Log.BatchFrame
  alias Malachi.Log.FrameRun
  alias Malachi.Log.Frames
  alias Malachi.Log.Record
  alias Malachi.Log.SegmentFiles
  alias Malachi.Metadata
  alias Malachi.Storage.ElixirStore
  alias Malachi.Storage.Layout
  alias Malachi.Test.CallTrace
  alias Malachi.Test.FaultySegmentStore
  alias Malachi.Test.SegmentFilesHelper
  alias Malachi.Test.TmpDir

  @segment {{"events", 0}, 0}
  @encoders [{Record, :encode, 1}, {BatchCodec, :build, 2}]
  @contents [:record, :batch, :zstd]
  # 5 batches of 300: 1500 records, with a batch across the thousandth.
  @batches 5
  @per_batch 300
  @total 1500

  defp start(opts \\ []) do
    {directory, opts} = Keyword.pop_lazy(opts, :directory, fn -> TmpDir.path("malachi_verbatim_copy") end)
    name = :"verbatim_copy_#{System.unique_integer([:positive])}"
    on_exit(fn -> File.rm_rf!(directory) end)

    start_supervised!({ReplicationServer, [name: name, directory: directory, verbatim: fn _format -> true end] ++ opts},
      id: name
    )

    {{name, node()}, directory}
  end

  defp records(range), do: for(i <- range, do: Record.new("value-#{i}", key: "k#{rem(i, 7)}", timestamp: i))

  defp batches(count \\ @batches, size \\ @per_batch),
    do: for(b <- 0..(count - 1), do: records((b * size)..((b + 1) * size - 1)))

  # A replica that holds `batches`, one append each. A zstd batch only ever arrives whole from a producer, so that
  # one is written by the store, and the server finds it on disk.
  defp holding(content, batches, opts \\ [])

  defp holding(:zstd, batches, opts),
    do: batches |> Enum.map(&encoded(&1, :zstd)) |> holding_encoded(opts)

  defp holding(content, batches, opts) do
    {ref, _directory} = started = start(opts)

    for batch <- batches,
        do: {:ok, _last} = ReplicationServer.replicate(ref, @segment, [ref], 0, batch, format(content))

    started
  end

  defp encoded(records, codec), do: records |> Enum.map(&{&1, false}) |> BatchCodec.build(codec)

  defp holding_encoded(batches, opts \\ []) do
    directory = TmpDir.path("malachi_verbatim_copy")
    {:ok, store} = ElixirStore.open(Layout.segment_directory(directory, @segment), SegmentFiles.id(0), format: :batch)

    store =
      Enum.reduce(batches, store, fn encoded, store ->
        {:ok, store, _first, _last} = ElixirStore.append_encoded(store, encoded)
        store
      end)

    {:ok, store} = ElixirStore.sync(store)
    :ok = ElixirStore.close(store)
    {ref, _directory} = started = start([directory: directory] ++ opts)
    # Opens it, as the primary of a live segment has it open.
    {:ok, [_first]} = ReplicationServer.read(ref, @segment, 0, 1)
    started
  end

  defp format(:zstd), do: :batch
  defp format(content), do: content

  # The digest of the frames a replica would hand out, which is what must not differ between copies: where a
  # segment's files are cut is each replica's own.
  defp digest(ref, from \\ 0, to \\ @total),
    do: ref |> frames(from, to) |> IO.iodata_to_binary() |> then(&:crypto.hash(:sha256, &1))

  defp frames(_ref, from, to) when from >= to, do: []

  defp frames(ref, from, to) do
    {:ok, run} = ReplicationServer.read_frames(ref, @segment, from, to)
    [run.bytes | frames(ref, run.last + 1, to)]
  end

  defp values(ref, from \\ 0) do
    case ReplicationServer.read(ref, @segment, from, 1000) do
      {:ok, records} -> Enum.map(records, & &1.value) ++ values(ref, from + length(records))
      :eof -> []
    end
  end

  defp encoding_nothing(refs, fun) do
    pids = for {name, _node} <- refs, do: Process.whereis(name)
    assert CallTrace.calls(@encoders, [pids: pids], fun) == []
  end

  defp eventually(fun, tries \\ 250) do
    cond do
      fun.() -> true
      tries == 0 -> false
      true -> Process.sleep(20) && eventually(fun, tries - 1)
    end
  end

  # The metadata of a segment held by `refs` and sealed at `length`.
  defp sealed(refs, content, length, sizes) do
    {metadata, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "events", 4})
    {metadata, :ok} = Metadata.apply(metadata, Metadata.register_command(root, @segment, refs, 0, format(content)), 1)
    segment = Metadata.get_segment(metadata, @segment)
    {metadata, :ok} = Metadata.apply(metadata, Metadata.seal_command(segment, length, sizes, 0))
    metadata
  end

  defp seal_all(refs, content) do
    sizes =
      for ref <- refs do
        {:ok, @total, sizes} = ReplicationServer.seal(ref, @segment, 0)
        sizes
      end

    sealed(refs, content, @total, hd(sizes))
  end

  defp log_file(directory) do
    [file] = directory |> Layout.segment_directory(@segment) |> SegmentFilesHelper.log_files()
    file
  end

  # Flips the last byte of the frame that holds `offset`, under a running server.
  defp rot(directory, content, offset) do
    file = log_file(directory)
    binary = File.read!(file)
    stop = frame_end(format(content), binary, offset, 0)
    <<head::binary-size(stop - 1), byte, tail::binary>> = binary
    {:ok, fd} = :file.open(file, [:read, :write, :raw, :binary])
    :ok = :file.pwrite(fd, 0, <<head::binary, Bitwise.bxor(byte, 1), tail::binary>>)
    :ok = :file.close(fd)
  end

  defp frame_end(format, binary, offset, position) do
    {:ok, summary, size, rest} = Frames.summarize_one(format, binary)

    if summary.base_offset + summary.count > offset,
      do: position + size,
      else: frame_end(format, rest, offset, position + size)
  end

  for content <- @contents do
    describe "#{content}" do
      @describetag content: content

      test "a follower behind a push catches up with the source's frames", %{content: content} do
        {source, _} = holding(content, batches())
        {target, _} = start()
        next = FrameRun.new(format(content), FrameRun.build(format(content), records(@total..@total), @total))

        encoding_nothing([target], fn ->
          GenServer.cast(target, {:replica_append_frames, @segment, 0, next, -1, source})
          assert eventually(fn -> ReplicationServer.end_offset(target, @segment) == @total end)
        end)

        assert digest(target) == digest(source)
      end

      test "healing backfills a new replica, and a copy that lost its tail, with the source's frames", %{
        content: content
      } do
        {source, _} = holding(content, batches())
        {other, _} = holding(content, batches())
        {spare, _} = start()
        {gone, _} = {{:gone, :"gone@127.0.0.1"}, nil}
        metadata = seal_all([source, other], content)
        {metadata, :ok} = Metadata.apply(metadata, {:set_segment_replicas, @segment, [source, other, gone]})

        encoding_nothing([spare], fn ->
          assert %{applied: [_command], failed: []} =
                   SelfHealing.heal_sealed(metadata, [source, other, spare], 3, verbatim: true)
        end)

        assert digest(spare) == digest(source)

        # A copy that holds only the first two batches, on a broker that is alive.
        {short, _} = holding(content, batches(2))
        {metadata, :ok} = Metadata.apply(metadata, {:set_segment_replicas, @segment, [source, other, short]})

        encoding_nothing([short], fn ->
          assert %{repaired: [{@segment, ^short}], failed: []} =
                   SelfHealing.heal_sealed(metadata, [source, other, short], 3, verbatim: true)
        end)

        assert digest(short) == digest(source)
      end

      test "the scrub rebuilds a damaged copy with the peer's frames", %{content: content} do
        {damaged, damaged_dir} = holding(content, batches())
        {peer, peer_dir} = holding(content, batches())
        metadata = seal_all([damaged, peer], content)
        rot(damaged_dir, content, 700)
        scrubber = scrubber(metadata, damaged, damaged_dir, peer, peer_dir, verbatim: fn _format -> true end)

        capture_log(fn ->
          encoding_nothing([damaged], fn -> assert %{repaired: [@segment]} = Scrubber.scrub_now(scrubber) end)
        end)

        assert digest(damaged) == digest(peer)
        assert {:ok, %{@segment => {@total, _sizes}}} = ReplicationServer.fenced_segments(damaged, [{@segment, 0}])
      end

      test "a source past the sealed end is copied only up to it", %{content: content} do
        {source, _} = holding(content, batches())
        {target, _} = start()

        # 1000 falls inside the fourth batch.
        assert {:ok, 1000} = Catchup.run(target, source, @segment, 0, 1000, verbatim: true, format: format(content))
        assert values(target) == for(i <- 0..999, do: "value-#{i}")
        assert digest(target, 0, 900) == digest(source, 0, 900)
      end

      test "a copy that starts and ends inside one source batch stops at its end", %{content: content} do
        {source, _directory} = holding(content, batches())
        {target, _directory} = start()
        {:ok, 99} = ReplicationServer.follow(target, @segment, 0, records(0..99), format(content))

        assert Catchup.run(target, source, @segment, 100, 200, verbatim: true, format: format(content)) == {:ok, 200}
        assert ReplicationServer.end_offset(target, @segment) == 200
        assert values(target) == Enum.map(records(0..199), & &1.value)
      end

      test "a target that ends inside one of the source's batches gets its rest as records, then frames",
           %{content: content} do
        {source, _} = holding(content, batches())
        {target, _} = start()
        format = format(content)
        assert {:ok, 99} = ReplicationServer.follow(target, @segment, 0, records(0..99), format)

        assert {:ok, @total} = Catchup.run(target, source, @segment, 100, @total, verbatim: true, format: format)
        assert values(target) == values(source)
        assert digest(target, 300, @total) == digest(source, 300, @total)
      end

      test "damage on the source is reported after the frames before it, fenced or not, and it keeps serving",
           %{content: content} do
        for fence? <- [false, true] do
          {source, dir} = holding(content, batches())
          if fence?, do: assert({:ok, @total, _sizes} = ReplicationServer.seal(source, @segment, 0))
          rot(dir, content, 700)
          damaged_at = if content == :record, do: 700, else: 600
          {target, _} = start()

          copy =
            Task.async(fn ->
              Catchup.run(target, source, @segment, 0, @total, verbatim: true, format: format(content))
            end)

          assert {:ok, {:error, {:source, {:damaged, ^damaged_at, :bad_crc}}}} =
                   Task.yield(copy, 10_000) || Task.shutdown(copy, :brutal_kill)

          assert ReplicationServer.end_offset(target, @segment) == damaged_at
          assert digest(target, 0, damaged_at) == digest(source, 0, damaged_at)
          assert ReplicationServer.failed_segments(source, [@segment]) == {:ok, MapSet.new()}
          assert {:ok, [%Record{offset: 0}]} = ReplicationServer.read(source, @segment, 0, 1)
        end
      end
    end
  end

  defp scrubber(metadata, ref, directory, _peer, peer_directory, opts) do
    quiet = [apply_command: fn _command -> :ok end, on_result: fn _result -> :ok end, interval: 60_000]
    [peer] = Metadata.get_segment(metadata, @segment).replica_set -- [ref]

    peer_scrubber =
      start_supervised!(
        {Scrubber, quiet ++ [metadata_source: fn -> metadata end, local_ref: peer, directory: peer_directory]},
        id: {:peer_scrubber, System.unique_integer([:positive])}
      )

    start_supervised!(
      {Scrubber,
       quiet ++
         [metadata_source: fn -> metadata end, local_ref: ref, directory: directory] ++
         [peer_scrubber: fn _node -> peer_scrubber end] ++ opts},
      id: {:scrubber, System.unique_integer([:positive])}
    )
  end

  describe "with the cluster flag verbatim_replication off" do
    # The four paths, each as production starts it: a batch segment moves as frames in every one of them.
    setup do
      refute ClusterFlagsCache.enabled?(:verbatim_replication)
      :ok
    end

    test "a batch segment is copied, healed, caught up and rebuilt as frames" do
      {source, source_dir} = holding(:batch, batches())
      {other, other_dir} = holding(:batch, batches())
      {spare, _} = start(verbatim: &Catchup.verbatim?/1)
      {behind, _} = start(verbatim: &Catchup.verbatim?/1)
      {copied, _} = start(verbatim: &Catchup.verbatim?/1)

      next = FrameRun.new(:batch, FrameRun.build(:batch, records(@total..@total), @total))

      encoding_nothing([spare, behind, copied, other], fn ->
        assert {:ok, @total} = Catchup.run(copied, source, @segment, 0, @total, format: :batch)

        GenServer.cast(behind, {:replica_append_frames, @segment, 0, next, -1, source})
        assert eventually(fn -> ReplicationServer.end_offset(behind, @segment) == @total end)

        metadata = seal_all([source, other], :batch)
        gone = {:gone, :"gone@127.0.0.1"}
        {healing, :ok} = Metadata.apply(metadata, {:set_segment_replicas, @segment, [source, other, gone]})
        assert %{applied: [_command], failed: []} = SelfHealing.heal_sealed(healing, [source, other, spare], 3)

        rot(other_dir, :batch, 700)
        scrubber = scrubber(metadata, other, other_dir, source, source_dir, [])
        capture_log(fn -> assert %{repaired: [@segment]} = Scrubber.scrub_now(scrubber) end)
      end)

      assert [same] = [source, other, spare, behind, copied] |> Enum.map(&digest/1) |> Enum.uniq()
      assert is_binary(same)
    end

    test "a record segment is still copied as records" do
      {source, _} = holding(:record, batches(1, 10))
      {target, _} = start(verbatim: &Catchup.verbatim?/1)
      {name, _node} = target

      calls =
        CallTrace.calls(@encoders, [pids: [Process.whereis(name)]], fn ->
          assert {:ok, 10} = Catchup.run(target, source, @segment, 0, 10, format: :record)
        end)

      assert length(calls) == 10
    end
  end

  describe "the copy itself" do
    test "told to move records it does, and the target encodes them" do
      {source, _} = holding(:batch, batches(1, 10))
      {target, _} = start(verbatim: fn _format -> false end)
      {name, _node} = target

      for opts <- [[verbatim: false]] do
        calls =
          CallTrace.calls(
            [{ReplicationServer, :read, 5}, {ReplicationServer, :read_frames, 5} | @encoders],
            [pids: [Process.whereis(name)]],
            fn ->
              assert {:ok, 10} = Catchup.run(target, source, @segment, 0, 10, [format: :batch] ++ opts)
            end
          )

        assert Enum.any?(calls, &match?({ReplicationServer, :read, _args}, &1))
        assert Enum.any?(calls, &match?({BatchCodec, :build, _args}, &1))
        refute Enum.any?(calls, &match?({ReplicationServer, :read_frames, _args}, &1))
        :ok = ReplicationServer.delete(target, @segment)
      end
    end

    test "stops at what a source that is behind holds, and does nothing when there is nothing to copy" do
      {source, _} = holding(:record, batches(1, 10))
      {target, _} = start()
      assert {:ok, 10} = Catchup.run(target, source, @segment, 0, 50, verbatim: true)
      assert {:ok, 10} = Catchup.run(target, source, @segment, 10, 10, verbatim: true)
    end

    test "a source in the other format is a source error, and the target's copy is left alone" do
      {source, _} = holding(:batch, batches(2, 5))
      {target, _} = holding(:record, batches(1, 5))

      assert {:error, {:source, {:wrong_format, :batch}}} =
               Catchup.run(target, source, @segment, 5, 10, verbatim: true, format: :record)

      assert ReplicationServer.failed_segments(target, [@segment]) == {:ok, MapSet.new()}
    end

    test "a target or a source that does not answer is that side's error" do
      {source, _} = holding(:record, batches(1, 10))
      {target, _} = start()
      gone = {:no_such_replication_server, :"nonexistent@127.0.0.1"}

      assert {:error, {:target, :unreachable}} = Catchup.run(gone, source, @segment, 0, 10, verbatim: true)
      assert {:error, {:source, :unreachable}} = Catchup.run(target, gone, @segment, 0, 10, verbatim: true)
    end

    test "a failure while the rest of a batch is copied as records ends the copy with it" do
      {source, dir} = holding(:batch, batches(2, 10))
      {target, _} = start()
      assert {:ok, 4} = ReplicationServer.follow(target, @segment, 0, records(0..4), :batch)
      rot(dir, :batch, 3)

      assert {:error, {:source, {:damaged, 0, :bad_crc}}} =
               Catchup.run(target, source, @segment, 5, 20, verbatim: true, format: :batch)

      # The target refuses the records: it is not where the copy starts.
      {intact, _} = holding(:batch, batches(2, 10))

      assert {:error, {:target, :out_of_sync}} =
               Catchup.run(target, intact, @segment, 6, 20, verbatim: true, format: :batch)
    end
  end

  describe "the two calls" do
    @describetag :tmp_dir

    test "a segment is read cold after a restart, and one never stored is the end" do
      {_source, directory} = holding(:zstd, batches(1, 10))
      {cold, _} = start(directory: directory)

      assert {:ok, %{format: :batch, first: 0, last: 9, count: 10}} =
               ReplicationServer.read_frames(cold, @segment, 0, 10)

      assert ReplicationServer.read_frames(cold, {{"events", 9}, 0}, 0, 10) == :eof
      assert ReplicationServer.read_frames(cold, @segment, 10, 20) == :eof
    end

    test "one read is bounded, however much is asked for" do
      value = String.duplicate("x", 50_000)
      {source, _} = holding(:record, for(_ <- 1..20, do: [Record.new(value, timestamp: 1)]))

      assert {:ok, %{first: 0, last: 4} = run} = ReplicationServer.read_frames(source, @segment, 0, 20)
      assert byte_size(run.bytes) <= 262_144
    end

    test "a read that starts between two index entries walks to it in a small read, not a whole window" do
      {source, directory} = holding(:record, batches())
      pids = [source |> elem(0) |> Process.whereis()]
      size = directory |> log_file() |> File.stat!() |> Map.fetch!(:size)

      calls =
        CallTrace.calls([{:file, :pread, 3}], [pids: pids], fn ->
          assert {:ok, %{first: 700, last: 1499}} = ReplicationServer.read_frames(source, @segment, 700, @total)
        end)

      assert [{:file, :pread, [_, from, walked]}, {:file, :pread, [_, start, read]}] = calls
      assert from < start and start - from < 4096
      assert walked == 4096
      assert start + read == size
    end

    test "a walk with no index to start from still reads whole windows", %{tmp_dir: dir} do
      {:ok, store} = ElixirStore.open(dir, SegmentFiles.id(0), format: :record)
      {:ok, store, 0, 1499} = ElixirStore.append(store, records(0..1499))
      {:ok, store} = ElixirStore.sync(store)

      calls =
        CallTrace.calls([{:file, :pread, 3}], fn ->
          assert {:ok, %{first: 1400}} = ElixirStore.read_frames(%{store | index: :array.new()}, 1400, 1500, 262_144)
        end)

      assert length(calls) == 2
    end

    test "a gap between two batches is reported, and the copy keeps serving" do
      directory = TmpDir.path("malachi_verbatim_copy")
      segment_dir = Layout.segment_directory(directory, @segment)
      File.mkdir_p!(segment_dir)
      [{_, first, _, _}] = FrameRun.build(:batch, records(0..4), 0)
      [{_, second, _, _}] = FrameRun.build(:batch, records(5..9), 5)
      file = SegmentFiles.path(segment_dir, SegmentFiles.id(0), :log)
      File.write!(file, first <> second)
      {source, _} = start(directory: directory)
      assert {:ok, %{last: 9}} = ReplicationServer.read_frames(source, @segment, 0, 10)

      # Only then does the second batch's offset, which its CRC does not cover, change on disk.
      File.write!(file, first <> BatchFrame.stamp(second, 7))
      assert {:ok, %{last: 4}} = ReplicationServer.read_frames(source, @segment, 0, 10)
      assert ReplicationServer.read_frames(source, @segment, 5, 10) == {:error, {:offset_gap, 5, 7}}
      assert ReplicationServer.failed_segments(source, [@segment]) == {:ok, MapSet.new()}
    end

    test "a device that cannot be read takes the copy out of service, as for a record read" do
      FaultySegmentStore.start()
      {source, directory} = holding(:record, batches(1, 10), store: FaultySegmentStore)
      FaultySegmentStore.fail(Layout.segment_directory(directory, @segment), :read, {:error, :eio})

      capture_log(fn ->
        assert ReplicationServer.read_frames(source, @segment, 0, 10) == {:error, {:storage, :eio}}
      end)

      FaultySegmentStore.clear(directory)
      assert ReplicationServer.read_frames(source, @segment, 0, 10) == {:error, {:storage, :eio}}
    end

    test "frames are followed only at the replica's end, into a fenced copy too, and only when they verify" do
      {target, directory} = start()
      run = fn range, offset -> FrameRun.new(:record, FrameRun.build(:record, records(range), offset)) end

      assert {:ok, 1} = ReplicationServer.follow_frames(target, @segment, run.(0..1, 0))
      assert {:error, :out_of_sync} = ReplicationServer.follow_frames(target, @segment, run.(1..2, 1))
      assert {:error, :out_of_sync} = ReplicationServer.follow_frames(target, @segment, run.(5..6, 5))

      assert {:ok, 2, _sizes} = ReplicationServer.seal(target, @segment, 0)
      assert {:ok, 2} = ReplicationServer.follow_frames(target, @segment, run.(2..2, 2))

      held = fn ->
        directory |> Layout.segment_directory(@segment) |> SegmentFilesHelper.log_files() |> Enum.map(&File.read!/1)
      end

      before = held.()

      good = run.(3..3, 3)

      log =
        capture_log(fn ->
          for bad <- [
                %{good | last: 4},
                %{good | format: :batch},
                %{good | bytes: <<0>>},
                Map.delete(good, :first),
                :not_a_run
              ] do
            assert {:error, :bad_frames} = ReplicationServer.follow_frames(target, @segment, bad)
          end
        end)

      assert log =~ "wrong_count"
      assert held.() == before
      assert ReplicationServer.failed_segments(target, [@segment]) == {:ok, MapSet.new()}
      assert {:ok, 3} = ReplicationServer.follow_frames(target, @segment, good)
    end

    test "a copy that failed in storage refuses frames with its error" do
      FaultySegmentStore.start()
      {target, directory} = start(store: FaultySegmentStore)
      FaultySegmentStore.fail(Layout.segment_directory(directory, @segment), :sync, {:error, :enospc})
      run = FrameRun.new(:record, FrameRun.build(:record, records(0..1), 0))

      capture_log(fn ->
        for _ <- 1..2,
            do: assert({:error, {:storage, :enospc}} = ReplicationServer.follow_frames(target, @segment, run))
      end)
    end
  end

  describe "the scrub's confirmation" do
    test "that finds the peer damaged deletes nothing" do
      FaultySegmentStore.start()
      {damaged, damaged_dir} = holding(:record, batches())
      {peer, peer_dir} = holding(:record, batches(), store: FaultySegmentStore)
      metadata = seal_all([damaged, peer], :record)
      rot(damaged_dir, :record, 700)
      kept = File.read!(log_file(damaged_dir))

      FaultySegmentStore.fail_reads_from(
        Layout.segment_directory(peer_dir, @segment),
        0,
        {:error, {:damaged, 0, :bad_crc}}
      )

      scrubber = scrubber(metadata, damaged, damaged_dir, peer, peer_dir, verbatim: fn _format -> true end)

      capture_log(fn ->
        assert %{repaired: [], unrepairable: [{@segment, {:source_read, {:error, {:damaged, 0, :bad_crc}}}}]} =
                 Scrubber.scrub_now(scrubber)
      end)

      assert File.read!(log_file(damaged_dir)) == kept
    end

    # Records of one format read and follow into the other, frames do not: the refetch would refuse this peer, after
    # the copy here was gone.
    test "refuses a peer whose copy is in another format than the segment's, and deletes nothing" do
      {damaged, damaged_dir} = holding(:batch, batches())
      {peer, peer_dir} = holding(:record, batches())
      metadata = seal_all([damaged, peer], :batch)
      rot(damaged_dir, :batch, 700)
      kept = File.read!(log_file(damaged_dir))
      scrubber = scrubber(metadata, damaged, damaged_dir, peer, peer_dir, verbatim: fn _format -> true end)

      capture_log(fn ->
        assert %{repaired: [], unrepairable: [{@segment, {:source_read, {:error, {:wrong_format, :record}}}}]} =
                 Scrubber.scrub_now(scrubber)
      end)

      assert File.read!(log_file(damaged_dir)) == kept
      assert {:ok, [%Record{offset: 0}]} = ReplicationServer.read(damaged, @segment, 0, 1)
    end

    test "refuses a peer whose frames verify and hold records nobody can read, and deletes nothing" do
      [first, second | rest] = Enum.map(batches(), &encoded(&1, :none))
      {damaged, damaged_dir} = holding(:batch, batches())
      # Its frame's checksum is right, and its entries are not the ones its header vouches for.
      {peer, peer_dir} = holding_encoded([first, %{second | entries_crc: second.entries_crc + 1} | rest])
      metadata = seal_all([damaged, peer], :batch)
      rot(damaged_dir, :batch, 700)
      kept = File.read!(log_file(damaged_dir))
      scrubber = scrubber(metadata, damaged, damaged_dir, peer, peer_dir, verbatim: fn _format -> true end)

      capture_log(fn ->
        assert %{repaired: [], unrepairable: [{@segment, {:source_read, {:error, {:undecodable, 300}}}}]} =
                 Scrubber.scrub_now(scrubber)
      end)

      assert File.read!(log_file(damaged_dir)) == kept
    end

    test "by frames is given only the time left in the budget, not a whole read bound" do
      {damaged, damaged_dir} = holding(:batch, batches())
      {peer, peer_dir} = holding(:batch, batches())
      metadata = seal_all([damaged, peer], :batch)
      rot(damaged_dir, :batch, 700)

      # The budget opens at 0 and every later reading of the clock finds 500 ms of it left.
      ticks = :counters.new(1, [])

      clock = fn ->
        :counters.add(ticks, 1, 1)
        if :counters.get(ticks, 1) == 1, do: 0, else: 9_500
      end

      scrubber =
        scrubber(metadata, damaged, damaged_dir, peer, peer_dir,
          verbatim: fn _format -> true end,
          confirm_clock: clock,
          confirm_deadline_ms: 10_000
        )

      capture_log(fn ->
        calls =
          CallTrace.calls([{ReplicationServer, :read_frames, 5}], [pids: [scrubber]], fn ->
            assert %{repaired: [@segment]} = Scrubber.scrub_now(scrubber)
          end)

        # The first is the confirmation; the refetch that follows is not bounded by its budget.
        assert [{ReplicationServer, :read_frames, [^peer, @segment, 0, @total, 500]} | _] = calls
      end)
    end

    test "follows the cluster flag in a scrubber started with no option" do
      {ref, directory} = holding(:record, batches())
      {peer, peer_dir} = holding(:record, batches())
      scrubber = scrubber(seal_all([ref, peer], :record), ref, directory, peer, peer_dir, [])
      assert :sys.get_state(scrubber).verbatim == (&Catchup.verbatim?/1)
    end

    test "starts over, by frames, when the flag comes on between two ticks" do
      flag = :atomics.new(1, [])
      {damaged, damaged_dir} = holding(:batch, batches())
      {peer, peer_dir} = holding(:batch, batches())
      metadata = seal_all([damaged, peer], :batch)
      rot(damaged_dir, :batch, 700)

      # One read per tick on the first one: the budget is spent by the third reading of the clock.
      reads = :counters.new(1, [])

      clock = fn ->
        :counters.add(reads, 1, 1)
        if :counters.get(reads, 1) == 3, do: 10_000, else: 0
      end

      scrubber =
        scrubber(metadata, damaged, damaged_dir, peer, peer_dir,
          verbatim: fn _format -> :atomics.get(flag, 1) == 1 end,
          confirm_clock: clock,
          confirm_deadline_ms: 10_000
        )

      capture_log(fn ->
        assert %{repaired: [], unrepairable: []} = Scrubber.scrub_now(scrubber)
        assert :sys.get_state(scrubber).confirm_progress == %{{@segment, {peer, false}} => 256}
        :atomics.put(flag, 1, 1)

        calls =
          CallTrace.calls(
            [{ReplicationServer, :read, 5}, {ReplicationServer, :read_frames, 5}],
            [pids: [scrubber]],
            fn ->
              assert %{repaired: [@segment]} = Scrubber.scrub_now(scrubber)
            end
          )

        assert [{ReplicationServer, :read_frames, [^peer, @segment, 0, @total, _timeout]} | _] = calls
        refute Enum.any?(calls, &match?({ReplicationServer, :read, _args}, &1))
      end)

      assert digest(damaged) == digest(peer)
    end

    test "that no longer starts at one of the peer's batches is dropped, and confirmed from the start next" do
      {damaged, damaged_dir} = holding(:batch, batches())
      {peer, peer_dir} = holding(:batch, batches())
      metadata = seal_all([damaged, peer], :batch)
      rot(damaged_dir, :batch, 700)
      scrubber = scrubber(metadata, damaged, damaged_dir, peer, peer_dir, verbatim: fn _format -> true end)
      :sys.replace_state(scrubber, &%{&1 | confirm_progress: %{{@segment, {peer, true}} => 256}})

      capture_log(fn ->
        assert %{repaired: [], unrepairable: [{@segment, {:source_read, {:inside, 299}}}]} =
                 Scrubber.scrub_now(scrubber)

        assert %{repaired: [@segment]} = Scrubber.scrub_now(scrubber)
      end)
    end
  end
end
