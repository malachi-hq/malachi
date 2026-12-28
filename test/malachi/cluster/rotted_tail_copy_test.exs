defmodule Malachi.Cluster.RottedTailCopyTest do
  @moduledoc """
  A segment sealed with a lost stretch copied to another replica: by the catch-up a new replica is backfilled
  with, by the heal pass that raises its replication, and by the scrub that rebuilds a damaged copy from a peer,
  each with records and with frames.
  """
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog
  import Malachi.Test.RottedCopy, only: [start_server: 2, start_server: 3, flip_byte: 2]

  alias Malachi.Cluster.Catchup
  alias Malachi.Cluster.HealCoordinator
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Cluster.Scrubber
  alias Malachi.Log
  alias Malachi.Log.Holes
  alias Malachi.Log.Manifest
  alias Malachi.Metadata
  alias Malachi.Storage.Layout
  alias Malachi.Test.FaultySegmentStore
  alias Malachi.Test.RottedCopy
  alias Malachi.Test.SegmentBytes
  alias Malachi.Test.SegmentFilesHelper
  alias Malachi.Test.TmpDir

  defp empty_server do
    name = :"target_#{System.unique_integer([:positive])}"
    directory = TmpDir.path("malachi_hole_target")
    on_exit(fn -> File.rm_rf!(directory) end)
    start_server(name, directory)
    {name, directory}
  end

  defp values(name, segment_id, offset) do
    case ReplicationServer.read(name, segment_id, offset, 100) do
      {:ok, records} -> Enum.map(records, &{&1.offset, &1.value})
      other -> other
    end
  end

  describe "following past a declared stretch" do
    test "moves the end only from exactly where it is, and again is a no-op" do
      {name, _directory} = empty_server()
      segment_id = {{"events", 0}, 0}

      assert ReplicationServer.follow_past(name, segment_id, 0, 3) == {:ok, 3}
      assert ReplicationServer.follow_past(name, segment_id, 0, 3) == {:ok, 3}
      assert ReplicationServer.follow_past(name, segment_id, 1, 4) == {:error, :out_of_sync}
      assert {:ok, 3} = ReplicationServer.follow(name, segment_id, 3, RottedCopy.records(["d"]))
      assert values(name, segment_id, 3) == [{3, "d"}]
    end

    test "a store that fails the roll latches the copy, and a latched copy refuses to move" do
      name = :"faulty_#{System.unique_integer([:positive])}"
      directory = TmpDir.path("malachi_hole_faulty")
      on_exit(fn -> FaultySegmentStore.clear(directory) end)
      on_exit(fn -> File.rm_rf!(directory) end)
      start_server(name, directory, store: FaultySegmentStore)
      segment_id = {{"events", 0}, 0}
      assert {:ok, 0} = ReplicationServer.follow(name, segment_id, 0, RottedCopy.records(["a"]))
      FaultySegmentStore.fail(directory, :seal, {:error, :eio})

      capture_log(fn ->
        assert ReplicationServer.follow_past(name, segment_id, 1, 3) == {:error, {:storage, :eio}}
      end)

      assert ReplicationServer.follow_past(name, segment_id, 1, 3) == {:error, {:storage, :eio}}
      assert ReplicationServer.failed_segment_reasons(name, [segment_id]) == {:ok, %{segment_id => :eio}}
    end

    test "a server that does not answer is unreachable" do
      assert ReplicationServer.follow_past(:"gone_#{System.unique_integer([:positive])}", {{"e", 0}, 0}, 0, 3) ==
               {:error, :unreachable}
    end
  end

  describe "Log.skip_to/2" do
    test "starts the next file past the stretch, and a reopened log ends where its records do" do
      directory = TmpDir.path("malachi_skip_to")
      on_exit(fn -> File.rm_rf!(directory) end)
      {:ok, log} = Log.open(directory)
      {:ok, log, 0, 1} = Log.append(log, RottedCopy.records(~w(a b)))

      assert Log.skip_to(log, 1) == {:error, :below_end}
      assert {:ok, log} = Log.skip_to(log, 4)
      assert {:ok, ^log} = Log.skip_to(log, 4)
      {:ok, log, 4, 4} = Log.append(log, RottedCopy.records(~w(e)))
      {:ok, log} = Log.sync(log)
      :ok = Log.close(log)

      {:ok, log} = Log.recover(directory)
      assert log.next_offset == 5
      assert {:ok, [%{offset: 4, value: "e"}]} = Log.read(log, 4, 10)
      assert {:ok, [%{offset: 0}, %{offset: 1}]} = Log.read(log, 0, 10)
      assert Log.segment_offsets(directory) == {:ok, [0, 4]}
      :ok = Log.close(log)
    end
  end

  for format <- [:record, :batch], verbatim <- [false, true] do
    describe "a #{format} copy made with verbatim #{verbatim}" do
      test "holds both sides of a hole, none of it, and opens as a sealed copy with no hole of its own" do
        {{source, _metadata, segment_id, _log_file, _directory}, lost} = RottedCopy.released(2, unquote(format))
        {target, target_directory} = empty_server()

        assert Catchup.run(target, source, segment_id, 0, 5,
                 lost: lost,
                 verbatim: unquote(verbatim),
                 format: unquote(format)
               ) == {:ok, 5}

        assert {:ok, 5, _bytes} = ReplicationServer.seal(target, segment_id, 0)

        assert values(target, segment_id, 0) == [{0, "a"}, {1, "b"}]
        assert values(target, segment_id, 3) == [{3, "d"}, {4, "e"}]

        directory = Layout.segment_directory(target_directory, segment_id)
        assert {:ok, %{records: 4}} = Log.verify(directory, lost: lost)

        manifests =
          for log_file <- SegmentFilesHelper.log_files(directory),
              {:ok, manifest} <- [Manifest.read(Path.rootname(log_file) <> ".manifest")],
              do: manifest

        assert manifests != []
        assert Enum.all?(manifests, &(&1.holes == []))

        # Reopened, it is a sealed copy like any other: nothing latched, both sides read.
        :ok = stop_supervised(target)
        start_server(target, target_directory)
        assert ReplicationServer.failed_segments(target, [segment_id]) == {:ok, MapSet.new()}
        assert values(target, segment_id, 0) == [{0, "a"}, {1, "b"}]
        assert values(target, segment_id, 3) == [{3, "d"}, {4, "e"}]
      end

      test "picks up past the hole after a restart cut it short at the hole" do
        {{source, _metadata, segment_id, _log_file, _directory}, lost} = RottedCopy.released(2, unquote(format))
        {target, target_directory} = empty_server()
        opts = [lost: lost, verbatim: unquote(verbatim), format: unquote(format)]

        assert Catchup.run(target, source, segment_id, 0, 2, opts) == {:ok, 2}
        :ok = stop_supervised(target)
        start_server(target, target_directory)

        assert Catchup.run(target, source, segment_id, 2, 5, opts) == {:ok, 5}
        assert values(target, segment_id, 3) == [{3, "d"}, {4, "e"}]
      end

      test "ends where a lost last stretch starts, and answers the segment's end" do
        {{source, _metadata, segment_id, _log_file, _directory}, lost} = RottedCopy.released(4, unquote(format))
        [{4, count, :upper_bound}] = lost
        {target, _target_directory} = empty_server()

        assert Catchup.run(target, source, segment_id, 0, 4 + count,
                 lost: lost,
                 verbatim: unquote(verbatim),
                 format: unquote(format)
               ) ==
                 {:ok, 4 + count}

        assert ReplicationServer.end_offset(target, segment_id) == 4
        assert Holes.reaches?(4, 4 + count, lost)
        assert values(target, segment_id, 0) == [{0, "a"}, {1, "b"}, {2, "c"}, {3, "d"}]
      end

      test "without the seal's stretches, stops at the hole rather than renumber what follows" do
        {{source, _metadata, segment_id, _log_file, _directory}, _lost} = RottedCopy.released(2, unquote(format))
        {target, _target_directory} = empty_server()

        assert {:error, {:source, _reason}} =
                 Catchup.run(target, source, segment_id, 0, 5, verbatim: unquote(verbatim), format: unquote(format))

        assert ReplicationServer.end_offset(target, segment_id) == 2
        assert values(target, segment_id, 0) == [{0, "a"}, {1, "b"}]
      end
    end
  end

  # The base offset of a batch is outside its checksum: one that rots on the source after the release leaves the
  # frame readable under another offset. The copy steps over the declared stretch only, so it stops there.
  for verbatim <- [false, true] do
    test "a batch base offset that rots on the source past the hole is never copied under it (verbatim #{verbatim})" do
      {{source, _metadata, segment_id, log_file, directory}, lost} = RottedCopy.released(2, :batch)
      :ok = stop_supervised(source)
      position = log_file |> File.read!() |> SegmentBytes.frame_starts(:batch) |> Enum.at(3)
      :ok = flip_byte(log_file, position + 9)
      start_server(source, directory)
      {target, _target_directory} = empty_server()

      # Short of the end, which the heal pass reports as an incomplete source and never adds to the set.
      opts = [lost: lost, verbatim: unquote(verbatim), format: :batch]
      result = Catchup.run(target, source, segment_id, 0, 5, opts)
      assert match?({:error, _reason}, result) or result in [{:ok, 2}, {:ok, 3}]

      assert values(target, segment_id, 0) == [{0, "a"}, {1, "b"}]
      assert values(target, segment_id, 3) == :eof
    end
  end

  # A metadata store the heal pass reads and writes.
  defp metadata_store(metadata) do
    {:ok, agent} = start_supervised({Agent, fn -> metadata end}, id: {:meta, System.unique_integer([:positive])})
    {fn -> Agent.get(agent, & &1) end, fn command -> Agent.update(agent, &elem(Metadata.apply(&1, command), 0)) end}
  end

  for format <- [:record, :batch], verbatim <- [false, true] do
    test "raising the replication of a segment with a hole gives the new replica both sides (#{format}, verbatim #{verbatim})" do
      {{source, metadata, segment_id, _log_file, _directory}, _lost} = RottedCopy.released(2, unquote(format))
      {target, _target_directory} = empty_server()
      {read, apply} = metadata_store(metadata)

      coordinator =
        start_supervised!(
          {HealCoordinator,
           interval: 60_000,
           replication_factor: 2,
           live_brokers: fn -> [source, target] end,
           metadata_source: read,
           apply_command: apply,
           heal_opts: [verbatim: unquote(verbatim)],
           probe_timeout: 500}
        )

      capture_log(fn -> HealCoordinator.heal_now(coordinator) end)

      assert Metadata.get_segment(read.(), segment_id).replica_set == [source, target]
      assert values(target, segment_id, 0) == [{0, "a"}, {1, "b"}]
      assert values(target, segment_id, 3) == [{3, "d"}, {4, "e"}]
    end

    test "a damaged copy of a segment with a hole is rebuilt from its peer across the hole (#{format}, verbatim #{verbatim})" do
      {{source, metadata, segment_id, _log_file, source_directory}, lost} = RottedCopy.released(2, unquote(format))
      {target, target_directory} = empty_server()
      assert Catchup.run(target, source, segment_id, 0, 5, lost: lost, format: unquote(format)) == {:ok, 5}
      assert {:ok, 5, _bytes} = ReplicationServer.seal(target, segment_id, 0)
      # A scrubber asks a peer only by its address on a node.
      {source_ref, target_ref} = {{source, node()}, {target, node()}}
      {metadata, :ok} = Metadata.apply(metadata, {:set_segment_replicas, segment_id, [source_ref, target_ref]})

      # The target's copy rots past the hole, in the file that starts after it.
      :ok = stop_supervised(target)
      [_before, past] = SegmentFilesHelper.log_files(Layout.segment_directory(target_directory, segment_id))
      :ok = flip_byte(past, byte_size(File.read!(past)) - 1)
      start_server(target, target_directory)

      peer =
        start_supervised!(
          {Scrubber,
           metadata_source: fn -> metadata end,
           local_ref: source_ref,
           directory: source_directory,
           apply_command: fn _command -> :ok end,
           on_result: fn _result -> :ok end,
           interval: 60_000},
          id: :peer_scrubber
        )

      scrubber =
        start_supervised!(
          {Scrubber,
           metadata_source: fn -> metadata end,
           local_ref: target_ref,
           directory: target_directory,
           apply_command: fn _command -> :ok end,
           on_result: fn _result -> :ok end,
           verbatim: fn _format -> unquote(verbatim) end,
           peer_scrubber_for: fn ^source_ref -> peer end,
           interval: 60_000},
          id: :target_scrubber
        )

      {result, _log} = with_log(fn -> Scrubber.scrub_now(scrubber) end)

      assert result.repaired == [segment_id]
      assert values(target, segment_id, 0) == [{0, "a"}, {1, "b"}]
      assert values(target, segment_id, 3) == [{3, "d"}, {4, "e"}]
    end
  end

  for format <- [:record, :batch] do
    test "a read of #{format} frames stops at a hole, starts past it, and refuses to start inside it" do
      {{source, _metadata, segment_id, _log_file, _directory}, _lost} = RottedCopy.released(2, unquote(format))

      assert {:ok, %{first: 0, last: 1}} = ReplicationServer.read_frames(source, segment_id, 0, 5)
      assert {:ok, %{first: 3, last: 4}} = ReplicationServer.read_frames(source, segment_id, 3, 5)
      assert ReplicationServer.read_frames(source, segment_id, 2, 5) == {:error, {:offset_gap, 2, 3}}
      assert ReplicationServer.failed_segments(source, [segment_id]) == {:ok, MapSet.new()}
    end
  end
end
