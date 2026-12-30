defmodule Malachi.Cluster.ReplicationServerDescriptorsTest do
  # A node out of file descriptors refuses what needs one and keeps its copies in service: nothing was found wrong
  # with them, and latching every copy a consumer touched would turn a passing limit into a repair of the node.
  use ExUnit.Case, async: true

  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Log
  alias Malachi.Log.Record
  alias Malachi.Storage.Layout
  alias Malachi.Test.DescriptorLimit
  alias Malachi.Test.FaultySegmentStore
  alias Malachi.Test.TmpDir

  @segment {{"events", 0}, 0}

  defp start_server(opts) do
    name = :"descriptors_#{System.unique_integer([:positive])}"
    directory = Keyword.get_lazy(opts, :directory, fn -> TmpDir.path("malachi_descriptors") end)

    on_exit(fn ->
      FaultySegmentStore.clear(directory)
      File.rm_rf!(directory)
    end)

    opts = Keyword.merge([name: name, directory: directory, store: FaultySegmentStore], opts)
    start_supervised!({ReplicationServer, opts}, id: name)
    {name, directory}
  end

  defp records(values), do: for(value <- values, do: Record.new(value))

  defp values(server, offset \\ 0) do
    {:ok, records} = ReplicationServer.read(server, @segment, offset, 100)
    Enum.map(records, & &1.value)
  end

  defp in_service?(server), do: ReplicationServer.failed_segments(server, [@segment]) == {:ok, MapSet.new()}

  for reason <- [:emfile, :enfile] do
    test "an open refused with #{reason} is asked again by the next request" do
      {server, directory} = start_server([])
      {:ok, 1} = ReplicationServer.replicate(server, @segment, [server], 0, records(["a", "b"]))
      stop_supervised!(server)
      FaultySegmentStore.fail(directory, :recover, {:error, unquote(reason)})
      {server, ^directory} = start_server(directory: directory)

      assert ReplicationServer.read(server, @segment, 0, 10) == {:error, {:storage, unquote(reason)}}

      assert ReplicationServer.replicate(server, @segment, [server], 0, records(["c"])) ==
               {:error, {:storage, unquote(reason)}}

      assert in_service?(server)

      FaultySegmentStore.clear(directory)
      assert values(server) == ["a", "b"]
      assert {:ok, 2} = ReplicationServer.replicate(server, @segment, [server], 0, records(["c"]))
    end

    test "a read of a sealed file refused with #{reason} fails that read only" do
      {server, directory} = start_server(max_bytes: 1)
      {:ok, 0} = ReplicationServer.replicate(server, @segment, [server], 0, records(["a"]))
      {:ok, 1} = ReplicationServer.replicate(server, @segment, [server], 0, records(["b"]))
      FaultySegmentStore.fail(directory, :open_read, {:error, unquote(reason)})

      assert ReplicationServer.read(server, @segment, 0, 10) == {:error, {:storage, unquote(reason)}}
      assert in_service?(server)

      FaultySegmentStore.clear(directory)
      assert values(server) == ["a"]
    end
  end

  test "any other failure of the same read still takes the copy out of service" do
    {server, directory} = start_server(max_bytes: 1)
    {:ok, 0} = ReplicationServer.replicate(server, @segment, [server], 0, records(["a"]))
    FaultySegmentStore.fail(directory, :open_read, {:error, :eio})

    ExUnit.CaptureLog.capture_log(fn ->
      assert ReplicationServer.read(server, @segment, 0, 10) == {:error, {:storage, :eio}}
    end)

    refute in_service?(server)
  end

  describe "a seal with no descriptor left" do
    # A roll: the range takes no write until its segment is closed, and only a copy out of service has the heal pass
    # close it on another replica. A settled copy is of a segment already sealed, and is replaced.
    test "takes the copy out of service when it is a roll or settles a sealed segment" do
      for seal <- [:seal_async, :seal_at] do
        {server, directory} = start_server([])
        {:ok, 1} = ReplicationServer.replicate(server, @segment, [server], 0, records(["a", "b"]))
        FaultySegmentStore.fail(directory, :seal, {:error, :emfile})

        ExUnit.CaptureLog.capture_log(fn ->
          assert sealed_by(seal, server) == {:error, {:storage, :emfile}}
        end)

        refute in_service?(server)
      end
    end

    # The heal pass fences the replicas left by a dead primary with this one, and seals only on a quorum of them: one
    # latched would keep the range closed after its descriptors came back.
    test "leaves a copy a failover fences in service, to be measured and fenced again by the next pass" do
      {server, directory} = start_server([])
      {:ok, 1} = ReplicationServer.replicate(server, @segment, [server], 0, records(["a", "b"]))
      FaultySegmentStore.fail(directory, :seal, {:error, :emfile})

      assert ReplicationServer.seal(server, @segment, 0) == {:error, {:storage, :emfile}}
      assert in_service?(server)

      FaultySegmentStore.clear(directory)
      assert {:ok, 2, sizes} = ReplicationServer.durable_stats(server, @segment, 0)
      assert {:ok, 2, ^sizes} = ReplicationServer.seal(server, @segment, 0)
      assert values(server) == ["a", "b"]
    end

    defp sealed_by(:seal_at, server), do: ReplicationServer.seal_at(server, @segment, 0, 2)

    defp sealed_by(:seal_async, server) do
      :ok = ReplicationServer.seal_async(server, @segment, 0, self(), :roll)
      assert_receive {:seal_result, :roll, answer}, 5_000
      answer
    end
  end

  describe "a seal of a copy no writer waits for, with no descriptor left," do
    test "is refused, leaves the copy writable, and succeeds when asked again" do
      {server, directory} = start_server([])
      {:ok, 1} = ReplicationServer.replicate(server, @segment, [server], 0, records(["a", "b"]))
      FaultySegmentStore.fail(directory, :seal, {:error, :emfile})

      assert ReplicationServer.seal_if(server, @segment, 0, {:exactly, 2}) == {:error, {:storage, :emfile}}
      assert in_service?(server)
      assert {:ok, 2} = ReplicationServer.replicate(server, @segment, [server], 0, records(["c"]))

      FaultySegmentStore.clear(directory)
      assert {:ok, 3, %{logical: bytes}, 0} = ReplicationServer.seal_if(server, @segment, 0, {:exactly, 3})
      assert bytes > 0
      assert values(server) == ["a", "b", "c"]
    end

    # Under group commit the primary acknowledges its own records on the flush tick, through the log it holds. The
    # seal makes them durable and then lets that log go, so without its own acknowledgement the batch would wait for
    # a tick that finds no log, end as `:no_quorum`, and be sent again by its producer.
    test "acknowledges the batches it made durable before it lets the log go" do
      {server, directory} = start_server(group_commit: true, group_commit_interval_ms: 600_000, follow_timeout: 600_000)
      follower = :"gone_#{System.unique_integer([:positive])}"
      replica_set = [server, follower]

      :ok = ReplicationServer.replicate_async(server, @segment, replica_set, 0, records(["a"]), self(), :batch)
      FaultySegmentStore.fail(directory, :seal, {:error, {:seal_marker_unsynced, :emfile}})

      assert {:error, {:storage, {:seal_marker_unsynced, :emfile}}} =
               ReplicationServer.seal_if(server, @segment, 0, {:exactly, 1})

      refute_received {:replicate_result, :batch, _early}

      GenServer.cast(server, {:replica_ack, @segment, {follower, node()}, {:ok, 0}})
      assert_receive {:replicate_result, :batch, {:ok, 0}}, 5_000
      assert in_service?(server)
      assert values(server) == ["a"]
    end

    test "fails the copy when it is the flush that failed" do
      {server, directory} = start_server(group_commit: true, group_commit_interval_ms: 600_000)
      :ok = ReplicationServer.replicate_async(server, @segment, [server], 0, records(["a"]), self(), :batch)
      FaultySegmentStore.fail(directory, :sync, {:error, :emfile})

      ExUnit.CaptureLog.capture_log(fn ->
        assert ReplicationServer.seal_if(server, @segment, 0, {:exactly, 1}) == {:error, {:storage, :emfile}}
        assert_receive {:replicate_result, :batch, {:error, {:storage, :emfile}}}, 5_000
      end)

      refute in_service?(server)
    end

    test "fails the copy for any other reason" do
      {server, directory} = start_server([])
      {:ok, 0} = ReplicationServer.replicate(server, @segment, [server], 0, records(["a"]))
      FaultySegmentStore.fail(directory, :seal, {:error, :enospc})

      ExUnit.CaptureLog.capture_log(fn ->
        assert ReplicationServer.seal_if(server, @segment, 0, {:exactly, 1}) == {:error, {:storage, :enospc}}
      end)

      refute in_service?(server)
    end

    test "on a node really at its limit, closes nothing it cannot open again" do
      directory = TmpDir.path("malachi_descriptors_peer")
      on_exit(fn -> File.rm_rf!(directory) end)
      peer = DescriptorLimit.start_peer()
      opts = [name: :limited, directory: directory]
      {:ok, _pid} = :peer.call(peer, GenServer, :start, [ReplicationServer, opts, [name: :limited]])
      call = fn function, args -> {ReplicationServer, function, [:limited, @segment | args]} end
      now = fn {module, function, args} -> :peer.call(peer, module, function, args) end

      assert {:ok, 1} = now.(call.(:replicate, [[:limited], 0, records(["a", "b"])]))
      assert {:error, {:storage, _reason}} = DescriptorLimit.apply_with(peer, 0, call.(:seal_if, [0, {:exactly, 2}]))
      assert now.({ReplicationServer, :failed_segments, [:limited, [@segment]]}) == {:ok, MapSet.new()}

      assert {:ok, 2, %{logical: bytes}, 0} = now.(call.(:seal_if, [0, {:exactly, 2}]))
      assert bytes > 0

      # Sealed and out of the cache or not, a fence that cannot measure what it closed refuses, and never answers 0.
      assert {:error, {:storage, _reason}} = DescriptorLimit.apply_with(peer, 0, call.(:seal_if, [0, {:exactly, 2}]))
      assert {:ok, 2, %{logical: ^bytes}} = now.(call.(:seal, [0]))

      # The heal pass seals a fenced segment with the sizes it is told, once: a copy it cannot measure is left out.
      fenced = {ReplicationServer, :fenced_segments, [:limited, [{@segment, 0}]]}
      assert DescriptorLimit.apply_with(peer, 0, fenced) == {:ok, %{}}
      assert now.({ReplicationServer, :failed_segments, [:limited, [@segment]]}) == {:ok, MapSet.new()}
      assert {:ok, %{@segment => {2, %{logical: ^bytes}}}} = now.(fenced)
      assert {:ok, [%{value: "a"}, %{value: "b"}]} = now.(call.(:read, [0, 10]))
      assert Log.seal_marker_visible(Layout.segment_directory(directory, @segment)) == {:ok, true}
    end
  end

  # Measuring what the frames take on disk needs no more descriptors than measuring what they weigh, right before it, so
  # only something that takes the last ones in between fails it alone: here the manifest the first one is answered from.
  test "a fenced copy whose size on disk cannot be measured is left out of the fence report" do
    directory = TmpDir.path("malachi_descriptors_stored")
    on_exit(fn -> File.rm_rf!(directory) end)
    peer = DescriptorLimit.start_peer()
    opts = [name: :limited, directory: directory]
    {:ok, _pid} = :peer.call(peer, GenServer, :start, [ReplicationServer, opts, [name: :limited]])
    call = fn function, args -> :peer.call(peer, ReplicationServer, function, [:limited | args]) end

    assert {:ok, 1} = call.(:replicate, [@segment, [:limited], 0, records(["a", "b"]), :batch])
    assert {:ok, 2, %{logical: logical, stored: stored}} = call.(:seal, [@segment, 0])
    assert stored > 0 and stored != logical
    assert {:ok, %{@segment => {2, %{stored: ^stored}}}} = call.(:fenced_segments, [[{@segment, 0}]])

    DescriptorLimit.replace_manifest(peer, """
    :ok = Malachi.Test.DescriptorLimit.exhaust()
    {:ok, %{logical_bytes: #{logical}, expiry: :unknown}}
    """)

    assert call.(:fenced_segments, [[{@segment, 0}]]) == {:ok, %{}}
    assert call.(:failed_segments, [[@segment]]) == {:ok, MapSet.new()}
  end
end
