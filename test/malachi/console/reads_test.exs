defmodule Malachi.Console.ReadsTest do
  use ExUnit.Case, async: false

  alias Malachi.BrokerServer
  alias Malachi.Cluster.ClusterFlagsCache
  alias Malachi.Cluster.MachineVersion
  alias Malachi.Cluster.Membership
  alias Malachi.Console.Access
  alias Malachi.Console.Fanout
  alias Malachi.Console.Reads
  alias Malachi.Console.Sampler
  alias Malachi.Console.Samples
  alias Malachi.Consumer.GroupCoordinator
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.SamplerHelper
  alias Malachi.Test.TmpDir

  test "a node describes itself: uptime, release, format marker and machine versions" do
    info = Reads.node_info()
    assert is_integer(info.uptime_seconds) and info.uptime_seconds >= 0
    assert info.version == :malachi |> Application.spec(:vsn) |> List.to_string()
    assert info.format.state in ["present", "absent", "none", "invalid", "unreadable"]
    assert info.machine_versions == Reads.machine_versions()
  end

  test "a node says which flags it acts on, and what its disk and its groups require" do
    adoption = Reads.flag_adoption()
    assert adoption.read == ClusterFlagsCache.read?()
    assert adoption.enabled == Enum.map(ClusterFlagsCache.enabled(), &Atom.to_string/1)
    assert adoption.paused == Enum.map(ClusterFlagsCache.paused(), &Atom.to_string/1)
    assert adoption.format == Reads.node_info().format
    assert adoption.machine_versions == Reads.machine_versions()
  end

  test "every member this node hosts is named by its machine, sorted, and none is stuck" do
    versions = Reads.machine_versions()
    assert versions == Enum.sort_by(versions, &{&1.machine, &1.member})

    for version <- versions do
      assert version.machine in ~w(metadata ring lease policy cluster_flags user lockout acl)
      assert version.supported == MachineVersion.version()
      assert version.stuck == version.effective > version.supported
    end

    assert Reads.machine_versions(:no_such_ra_system) == []

    # the test node runs the replicated stores
    assert Enum.any?(versions, &(&1.machine == "user" and &1.member == "users"))
  end

  describe "range_ends/1" do
    setup do
      Sampler.clear()
      on_exit(fn -> Sampler.clear() end)
    end

    test "is the end of each range of the topics asked about, once a group committed on them" do
      [topic, other, idle] = for name <- ["a", "b", "c"], do: "ends_#{name}_#{System.unique_integer([:positive])}"

      for name <- [topic, other, idle] do
        {:ok, root} = BrokerServer.create_topic(Malachi.LogBroker, name, 4)
        {:ok, _placements} = BrokerServer.produce(Malachi.LogBroker, name, [Record.new("v", key: "k")])
        if name != idle, do: :ok = BrokerServer.commit_offset(Malachi.LogBroker, "g", name, %{root => {0, 0}}, 0)
      end

      assert Reads.range_ends([topic, idle]) == %{{topic, 0} => 1}
    end

    test "a node whose broker does not answer exits rather than giving the end it read before" do
      original = Application.get_env(:malachi, :console_sample_ms)
      Application.put_env(:malachi, :console_sample_ms, 500)
      on_exit(fn -> Application.put_env(:malachi, :console_sample_ms, original) end)
      failed = fn -> Sampler.fetch(:range_ends, fn -> {:error, :down} end, interval_ms: 0) end

      assert %{} = Reads.range_ends([])
      # the sample is past its interval, and the read that would replace it failed within it
      Process.sleep(510)
      assert {:ok, %{stale: true}} = failed.()
      assert catch_exit(Reads.range_ends([])) == :range_ends_unavailable

      Sampler.clear()
      assert failed.() == {:error, :unavailable}
      assert catch_exit(Reads.range_ends([])) == :range_ends_unavailable
    end

    test "a node that runs no broker leads nothing" do
      broker = Process.whereis(Malachi.LogBroker)
      Process.unregister(Malachi.LogBroker)
      on_exit(fn -> Process.whereis(Malachi.LogBroker) || Process.register(broker, Malachi.LogBroker) end)
      assert Reads.range_ends(["any"]) == %{}
      Process.register(broker, Malachi.LogBroker)
    end
  end

  describe "the format marker" do
    setup do
      original = Application.get_env(:malachi, :log_data_dir)
      on_exit(fn -> Application.put_env(:malachi, :log_data_dir, original) end)
      dir = TmpDir.path("reads_marker")
      File.mkdir_p!(dir)
      on_exit(fn -> File.rm_rf!(dir) end)
      %{dir: dir}
    end

    test "each state a data directory can be in", %{dir: dir} do
      Application.put_env(:malachi, :log_data_dir, nil)
      assert Reads.node_info().format == %{state: "none"}

      Application.put_env(:malachi, :log_data_dir, dir)
      assert Reads.node_info().format == %{state: "absent"}

      File.write!(Path.join(dir, "malachi.format"), "format=2\nwritten_by=0.23.0\nrequires=0.13.0\n")
      assert Reads.node_info().format == %{state: "present", format: 2, written_by: "0.23.0", requires: "0.13.0"}

      File.write!(Path.join(dir, "malachi.format"), "not a marker")
      assert Reads.node_info().format == %{state: "invalid"}

      File.rm!(Path.join(dir, "malachi.format"))
      File.mkdir_p!(Path.join(dir, "malachi.format"))
      assert Reads.node_info().format == %{state: "unreadable"}
    end
  end

  describe "copy health" do
    setup do
      Sampler.clear()
      Application.put_env(:malachi, :console_sample_ms, 600_000)

      on_exit(fn ->
        Application.delete_env(:malachi, :console_sample_ms)
        Sampler.clear()
      end)
    end

    test "the failed and damaged copies this node holds, from their samples" do
      SamplerHelper.seed!(:metadata, Metadata.new())
      SamplerHelper.seed_failed!(MapSet.new([:seg]))
      SamplerHelper.seed!(:damaged, [:other])

      health = Reads.copy_health()
      assert health.failed == [:seg]
      assert health.damaged in [[:other], :not_scrubbed]

      # what a healer here could not seal, for the blocked ranges listing
      {:ok, healer} = Agent.start_link(fn -> :ok end)
      Agent.get(healer, fn _state -> Malachi.Telemetry.blocked_ranges([:stuck]) end)
      assert :stuck in Reads.copy_health().blocked
      Agent.get(healer, fn _state -> Malachi.Telemetry.blocked_ranges(nil) end)
      refute :stuck in Reads.copy_health().blocked
    end

    test "the copies of a topic produced on this node are asked of its replication server, and none failed" do
      topic = "reads_health_#{System.unique_integer([:positive])}"
      {:ok, _root} = BrokerServer.create_topic(Malachi.LogBroker, topic, 4)
      {:ok, _placements} = BrokerServer.produce(Malachi.LogBroker, topic, [Record.new("v", key: "k")])

      assert {:ok, %{value: failed}} = Samples.failed()
      assert MapSet.size(failed) == 0
      assert Reads.copy_health().failed == []
    end

    test "a failure latch that could not be read again is unknown, though an older list is kept" do
      Application.put_env(:malachi, :console_sample_ms, 50)
      {state, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "stale_health", 4})
      ref = {:no_such_replication_server, node()}
      {state, :ok} = Metadata.apply(state, {:register_segment, root, {root, 0}, [ref], 0})
      SamplerHelper.seed!(:metadata, state)
      SamplerHelper.seed_failed!(MapSet.new())
      Process.sleep(60)
      SamplerHelper.seed!(:metadata, state)

      # the latch read now fails (its server does not exist): the empty list from before is not current
      assert Reads.copy_health().failed == :unknown
    end

    # A replication server stand-in that answers every failure latch question with all of them failed.
    defp all_failed_server do
      pid =
        spawn(fn ->
          receive_loop = fn loop ->
            receive do
              {:"$gen_call", from, {:failed_segments, ids}} ->
                GenServer.reply(from, {:ok, MapSet.new(ids)})
                loop.(loop)
            end
          end

          receive_loop.(receive_loop)
        end)

      on_exit(fn -> Process.exit(pid, :kill) end)
      pid
    end

    defp metadata_with_segment_on(ref) do
      {state, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "newer", 4})
      {state, :ok} = Metadata.apply(state, {:register_segment, root, {root, 0}, [ref], 0})
      {state, {root, 0}}
    end

    test "a list built from older metadata is taken again once the metadata is newer" do
      # the list was taken over metadata that knew no segment
      SamplerHelper.seed!(:metadata, Metadata.new())
      SamplerHelper.seed_failed!([])

      # then a segment is registered, its copy here has failed, and the metadata sample is taken again
      Process.sleep(2)
      {metadata, segment} = metadata_with_segment_on(all_failed_server())
      SamplerHelper.seed!(:metadata, metadata)

      assert Reads.copy_health().failed == [segment]
    end

    test "a list taken over stale metadata is not current either" do
      Application.put_env(:malachi, :console_sample_ms, 50)
      {metadata, _segment} = metadata_with_segment_on(all_failed_server())
      SamplerHelper.seed!(:metadata, metadata)
      Process.sleep(60)
      # the broker does not answer: the metadata sample is kept, and stale
      :ok = :sys.suspend(Malachi.LogBroker)

      try do
        assert {:ok, %{stale: true}} = Samples.failed()
        assert Reads.copy_health().failed == :unknown
      after
        :sys.resume(Malachi.LogBroker)
      end
    end

    # A replication server stand-in that never answers, counting the latch questions it receives.
    defp silent_server do
      pid = spawn(fn -> count_questions(0) end)
      on_exit(fn -> Process.exit(pid, :kill) end)
      pid
    end

    defp count_questions(count) do
      receive do
        {:"$gen_call", _from, {:failed_segments, _ids}} ->
          count_questions(count + 1)

        {:count, to} ->
          send(to, {:count, count})
          count_questions(count)
      end
    end

    test "a stalled replication server is asked once per interval, not once per request, and the list stays unknown" do
      Application.put_env(:malachi, :console_sample_ms, 60_000)
      SamplerHelper.seed!(:metadata, Metadata.new())
      SamplerHelper.seed_failed!([])

      # newer metadata with a segment on a replication server that does not answer
      Process.sleep(2)
      server = silent_server()
      {metadata, _segment} = metadata_with_segment_on(server)
      SamplerHelper.seed!(:metadata, metadata)

      for _request <- 1..5 do
        assert {:ok, %{stale: true}} = Samples.failed()
      end

      send(server, {:count, self()})
      assert_receive {:count, 1}
      assert Reads.copy_health().failed == :unknown
    end

    test "a request that joins a read built from older metadata gets it as stale, not as current" do
      Application.put_env(:malachi, :console_sample_ms, 60_000)
      SamplerHelper.seed!(:metadata, Metadata.new())
      # a list built from metadata this node no longer holds
      SamplerHelper.seed!(:failed, {MapSet.new(), :older_metadata})
      parent = self()

      # another caller's read, still built from the older metadata, is in flight
      slow =
        Task.async(fn ->
          Sampler.fetch(
            :failed,
            fn ->
              send(parent, :slow_read_started)
              Process.sleep(300)
              {:ok, {MapSet.new(), :older_metadata}}
            end,
            interval_ms: 0
          )
        end)

      assert_receive :slow_read_started
      assert {:ok, %{value: failed, stale: true}} = Samples.failed()
      assert failed == MapSet.new()
      Task.await(slow)
    end

    test "a failure latch that cannot be read is unknown, not empty" do
      # with no sample yet and a metadata whose replica on this node does not answer
      {state, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "health", 4})
      ref = {:no_such_replication_server, node()}
      {state, :ok} = Metadata.apply(state, {:register_segment, root, {root, 0}, [ref], 0})
      SamplerHelper.seed!(:metadata, state)

      assert Reads.copy_health().failed == :unknown
    end
  end

  describe "groups" do
    # The join asks the node's own group coordinator, which refuses with `:not_owner` under a router
    # topology a sharded broker of another test left behind.
    setup {Malachi.Test.RouterTopology, :clear}

    setup do
      Sampler.clear()
      on_exit(fn -> Sampler.clear() end)
    end

    test "the groups the node-wide coordinator holds" do
      topic = "reads_groups_#{System.unique_integer([:positive])}"
      {:ok, _root} = BrokerServer.create_topic(Malachi.LogBroker, topic, 4)
      {:ok, _} = GroupCoordinator.join_group(Malachi.LogGroupCoordinator, "reads-group", topic, "m")
      on_exit(fn -> GroupCoordinator.leave(Malachi.LogGroupCoordinator, "reads-group", topic, "m") end)

      assert %{groups: groups, unanswered: 0} = Reads.groups()
      assert Enum.any?(groups, &match?(%{group: "reads-group", topic: ^topic, members: [%{member: "m"}]}, &1))
    end

    test "a slow coordinator answers through the fan-out with its last sample, not as an unanswered node" do
      Application.put_env(:malachi, :console_sample_ms, 50)
      on_exit(fn -> Application.delete_env(:malachi, :console_sample_ms) end)
      held = [%{group: "held", topic: "t", generation: 1, members: []}]
      SamplerHelper.seed!({:group_coordinator, Malachi.LogGroupCoordinator}, held)
      Process.sleep(60)
      :ok = :sys.suspend(Malachi.LogGroupCoordinator)

      try do
        result = Fanout.call(:groups, [], nodes: [node()])
        assert result.unanswered == []
        assert [{_node, %{groups: groups, unanswered: 0}}] = result.answers
        assert Enum.any?(groups, &(&1.group == "held"))
      after
        :sys.resume(Malachi.LogGroupCoordinator)
      end
    end

    test "every coordinator is read at once, however many more there are than schedulers" do
      Application.put_env(:malachi, :console_sample_ms, 50)
      on_exit(fn -> Application.delete_env(:malachi, :console_sample_ms) end)
      count = 2 * System.schedulers_online() + 1

      # vnode coordinators that never answer a call, each with a sample older than the interval
      names =
        for n <- 1..count do
          name = String.to_atom("Elixir.Malachi.LogGroupCoordinator.reads_test_#{n}")
          pid = spawn(fn -> Process.sleep(:infinity) end)
          Process.register(pid, name)
          on_exit(fn -> Process.exit(pid, :kill) end)
          SamplerHelper.seed!({:group_coordinator, name}, [])
          name
        end

      Process.sleep(60)
      {micros, result} = :timer.tc(fn -> Reads.groups() end)

      # each answers with its last sample after one read bound, all of them together: about one second,
      # not one per wave of schedulers
      assert micros < 2_000_000, "took #{div(micros, 1000)} ms for #{length(names)} coordinators"
      assert result.unanswered == 0
    end

    test "a coordinator that does not answer is counted, not waited for" do
      :ok = :sys.suspend(Malachi.LogGroupCoordinator)

      try do
        assert %{unanswered: unanswered} = Reads.groups()
        assert unanswered >= 1
      after
        :sys.resume(Malachi.LogGroupCoordinator)
      end
    end
  end

  test "sessions are named by their digest and the node that holds them, never by their token" do
    token = AccessHelper.account!("reads_session", [], :viewer)
    digest = Access.session_digest(token)

    assert [session] = Enum.filter(Reads.sessions(), &(&1.session == digest))
    assert %{username: "reads_session", node: node_name} = session
    assert node_name == Atom.to_string(node())
    refute Map.has_key?(session, :token_prefix)
    refute inspect(session) =~ token
  end

  test "the nodes a fan-out asks come from the membership's sample, not a call into the gossip loop per request" do
    Sampler.clear()
    Application.put_env(:malachi, :console_sample_ms, 60_000)

    on_exit(fn ->
      Application.delete_env(:malachi, :console_sample_ms)
      Sampler.clear()
    end)

    view = %Membership{
      self: {Malachi.LogMembership, node()},
      members: %{
        {Malachi.LogMembership, node()} => %{status: :alive, incarnation: 1, attributes: %{}},
        {Malachi.LogMembership, :sampled@h} => %{status: :alive, incarnation: 1, attributes: %{}},
        {Malachi.LogMembership, :dead@h} => %{status: :dead, incarnation: 1, attributes: %{}}
      }
    }

    # the test node runs a membership; its real view does not know :sampled@h, the sample does
    assert Process.whereis(Malachi.LogMembership)
    SamplerHelper.seed!(:membership, view)
    assert Enum.sort(Fanout.alive_nodes()) == Enum.sort([node(), :sampled@h])
  end

  test "a membership that could not be read leaves this node alone, and the fan-out says it is partial" do
    Sampler.clear()
    Application.put_env(:malachi, :console_sample_ms, 60_000)

    on_exit(fn ->
      Application.delete_env(:malachi, :console_sample_ms)
      Sampler.clear()
    end)

    # a first read that fails leaves no sample, and none is tried again within the interval
    assert Sampler.fetch(:membership, fn -> {:error, :down} end, interval_ms: 0) == {:error, :unavailable}

    assert Fanout.nodes_to_ask() == {[node()], true}
    result = Fanout.call(:node_info, [])
    assert result.membership_unavailable
    assert Fanout.partial?(result)
    assert Fanout.members(result)["membership"] == %{"state" => "unavailable"}
  end

  describe "whether this node runs a membership" do
    setup do
      original = Application.get_env(:malachi, :log_cluster)
      on_exit(fn -> Application.put_env(:malachi, :log_cluster, original) end)
      Sampler.clear()
      on_exit(fn -> Sampler.clear() end)
      %{original: original}
    end

    test "a node with no control plane is alone, and a fan-out that asks it alone is complete" do
      Application.put_env(:malachi, :log_cluster, nil)

      assert Samples.membership() == :none
      assert Fanout.nodes_to_ask() == {[node()], false}
      result = Fanout.call(:node_info, [])
      refute Fanout.partial?(result)
      refute Map.has_key?(Fanout.members(result), "membership")
    end

    test "a node with a control plane whose membership is not registered is unavailable, not alone", %{
      original: original
    } do
      assert original != nil
      pid = Process.whereis(Malachi.LogMembership)
      Process.unregister(Malachi.LogMembership)

      try do
        assert Samples.membership() == {:error, :unavailable}
        assert Fanout.nodes_to_ask() == {[node()], true}
      after
        Process.register(pid, Malachi.LogMembership)
      end
    end
  end
end
