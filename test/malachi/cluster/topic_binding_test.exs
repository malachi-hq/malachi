defmodule Malachi.Cluster.TopicBindingTest do
  # async: false: ra is global and stateful.
  @moduledoc """
  What a compare and set on a topic's binding is planned from: the binding as the vnode that holds the topic's
  record has it, read linearizably, never from a node's cached copy of the metadata.
  """
  use ExUnit.Case, async: false

  alias Malachi.Application, as: App
  alias Malachi.BrokerServer
  alias Malachi.Cluster.HashRing
  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.ReplicatedDSRSM
  alias Malachi.Cluster.RingTopology
  alias Malachi.DataPlaneRouter
  alias Malachi.LogApi
  alias Malachi.Metadata
  alias Malachi.Test.AppChildren
  alias Malachi.Test.SilentRaMember

  @timeout 500

  defp start_vnodes do
    suffix = System.unique_integer([:positive])
    a = :"tb_a_#{suffix}"
    b = :"tb_b_#{suffix}"
    {:ok, state} = ReplicatedDSRSM.new(ring_bits: 4) |> ReplicatedDSRSM.add_vnode(a, 4)
    {:ok, state} = ReplicatedDSRSM.add_vnode(state, b, 12)
    on_exit(fn -> ReplicatedDSRSM.delete(state) end)
    {state, RingTopology.new(state.ring, %{a => [node()], b => [node()]}), a, b}
  end

  defp topic_on(ring, vnode, prefix) do
    Enum.find(Stream.map(0..500, &"#{prefix}_#{&1}"), &(HashRing.route(ring, &1) == {:ok, vnode}))
  end

  # Creates the topic directly on `server_id`, bound to `policy`, the way another node's write lands.
  defp create!(server_id, topic, policy) do
    {:ok, {:ok, _root}} = MetadataServer.command(server_id, {:create_topic, topic, 4})
    if policy, do: {:ok, :ok} = MetadataServer.command(server_id, {:bind_topic_policy, topic, policy})
    topic
  end

  # The binding as the vnode's own state computes it, to compare the projection with.
  defp binding_of(server_id, topic) do
    {:ok, binding} = MetadataServer.query(server_id, &Metadata.binding(&1, topic))
    binding
  end

  describe "ReplicatedDSRSM.topic_binding/3" do
    test "reads the binding from the topic's owner, the same the vnode computes" do
      {state, topology, a, _b} = start_vnodes()
      owner = ReplicatedDSRSM.server_for(state, a)
      topic = create!(owner, topic_on(state.ring, a, "own"), "keep")

      assert {:ok, %{root: root, policy: "keep"} = binding} = ReplicatedDSRSM.topic_binding(topology, topic, @timeout)
      assert is_integer(root)
      assert binding == binding_of(owner, topic)
    end

    test "an unbound topic has its root and no policy" do
      {state, topology, a, _b} = start_vnodes()
      topic = create!(ReplicatedDSRSM.server_for(state, a), topic_on(state.ring, a, "free"), nil)

      assert {:ok, %{policy: nil, root: root}} = ReplicatedDSRSM.topic_binding(topology, topic, @timeout)
      assert is_integer(root)
    end

    test "a topic on a vnode the ring does not route it to is not found, as the bind routed to the owner finds it" do
      {state, topology, a, b} = start_vnodes()
      misplaced = create!(ReplicatedDSRSM.server_for(state, b), topic_on(state.ring, a, "mis"), "keep")

      assert ReplicatedDSRSM.topic_binding(topology, misplaced, @timeout) == {:ok, nil}

      assert {:ok, {:error, :no_such_topic}} =
               MetadataServer.command(
                 ReplicatedDSRSM.server_for(state, a),
                 {:bind_topic_policy, misplaced, "other", %{root: 0, policy: "keep"}}
               )
    end

    test "a topic no vnode holds is nil" do
      {state, topology, a, _b} = start_vnodes()
      assert ReplicatedDSRSM.topic_binding(topology, topic_on(state.ring, a, "ghost"), @timeout) == {:ok, nil}
    end

    test "a topic deleted and created again has another root" do
      {state, topology, a, _b} = start_vnodes()
      owner = ReplicatedDSRSM.server_for(state, a)
      topic = create!(owner, topic_on(state.ring, a, "again"), nil)
      {:ok, %{root: before}} = ReplicatedDSRSM.topic_binding(topology, topic, @timeout)

      {:ok, :ok} = MetadataServer.command(owner, {:retire_topic, topic})
      create!(owner, topic, nil)

      assert {:ok, %{root: later}} = ReplicatedDSRSM.topic_binding(topology, topic, @timeout)
      assert later != before
    end

    test "a silent owner fails the read, and a silent vnode that does not own the topic does not" do
      {_state, topology, a, _b} = start_vnodes()
      silent = :"tb_mute_#{System.unique_integer([:positive])}"
      {:ok, _pid} = SilentRaMember.start_link(silent)
      on_exit(fn -> SilentRaMember.stop(silent) end)

      {:ok, ring} = HashRing.add_vnode(topology.ring, silent, 8)
      topology = RingTopology.new(ring, Map.put(topology.placements, silent, [node()]))

      on_silent = topic_on(ring, silent, "mute")
      assert ReplicatedDSRSM.topic_binding(topology, on_silent, 200) == {:error, {:vnodes_unreachable, [silent]}}

      absent = topic_on(ring, a, "nowhere")
      assert ReplicatedDSRSM.topic_binding(topology, absent, 200) == {:ok, nil}
    end

    test "a pending split is refused, and without a ring there is nothing to ask" do
      {_state, topology, _a, _b} = start_vnodes()
      pending = %{topology | pending: %{new_vnode: :tb_new, token: 8, nodes: [node()]}}

      assert ReplicatedDSRSM.topic_binding(pending, "t", @timeout) == {:error, :split_in_progress}
      assert ReplicatedDSRSM.topic_binding(nil, "t", @timeout) == {:error, :no_topology}
    end
  end

  describe "ReplicatedDSRSM.topic_binding_stable/3" do
    test "answers over a topology that did not move, and refuses one that did" do
      {state, topology, a, _b} = start_vnodes()
      topic = create!(ReplicatedDSRSM.server_for(state, a), topic_on(state.ring, a, "st"), "keep")
      assert {:ok, %{policy: "keep"}} = ReplicatedDSRSM.topic_binding_stable(fn -> {:ok, topology} end, topic, @timeout)

      reads = :counters.new(1, [])

      read_topology = fn ->
        :counters.add(reads, 1, 1)
        {:ok, %{topology | version: :counters.get(reads, 1)}}
      end

      assert ReplicatedDSRSM.topic_binding_stable(read_topology, topic, @timeout) == {:error, {:topology_changed, 1, 2}}
      assert ReplicatedDSRSM.topic_binding_stable(fn -> {:error, :down} end, topic, @timeout) == {:error, :down}
    end
  end

  describe "Malachi.Application.topic_binding/1" do
    test "on a single node, reads the broker that owns the topic" do
      topic = "tb-local-#{System.unique_integer([:positive])}"
      :ok = LogApi.create_topic(DataPlaneRouter.shard_for(topic), topic)
      :ok = BrokerServer.bind_topic_policy(DataPlaneRouter.shard_for(topic), topic, "tb_local")

      assert {:ok, %{policy: "tb_local", root: root}} = App.topic_binding(topic)
      assert is_integer(root)
      assert App.topic_binding("tb-absent-#{System.unique_integer([:positive])}") == {:ok, nil}
    end

    test "a shard that does not answer is an error, never an exit" do
      for {key, value} <- [data_shards: 2, log_cluster: nil] do
        previous = Application.fetch_env(:malachi, key)
        Application.put_env(:malachi, key, value)

        on_exit(fn ->
          case previous do
            {:ok, value} -> Application.put_env(:malachi, key, value)
            :error -> Application.delete_env(:malachi, key)
          end
        end)
      end

      topic = Enum.find(Stream.map(0..500, &"tb-routed-#{&1}"), &(DataPlaneRouter.shard_for(&1) != Malachi.LogBroker))
      assert {:error, {:shard_unavailable, _shard}} = App.topic_binding(topic)
    end
  end

  describe "Malachi.Application.topic_binding/1 with a control plane" do
    setup do
      AppChildren.borrow_ring()

      previous = Application.fetch_env(:malachi, :log_cluster)
      Application.put_env(:malachi, :log_cluster, :"tb_cluster_#{System.unique_integer([:positive])}")

      on_exit(fn ->
        case previous do
          {:ok, value} -> Application.put_env(:malachi, :log_cluster, value)
          :error -> Application.delete_env(:malachi, :log_cluster)
        end
      end)
    end

    test "an unsharded control plane asks its one metadata cluster" do
      cluster = Application.fetch_env!(:malachi, :log_cluster)
      {:ok, server_id} = MetadataServer.start(cluster, [node()])
      on_exit(fn -> MetadataServer.delete(server_id) end)
      AppChildren.start_ring!(nil)
      topic = create!(server_id, "single_bound", "keep")

      assert {:ok, %{policy: "keep"}} = App.topic_binding(topic)
    end

    test "a sharded control plane asks the vnodes by the topology of record, never the broker cache" do
      {state, topology, _a, b} = start_vnodes()
      topic = create!(ReplicatedDSRSM.server_for(state, b), topic_on(state.ring, b, "durable"), "keep")
      AppChildren.start_ring!(topology)

      assert {:ok, %{policy: "keep"}} = App.topic_binding(topic)
    end

    test "a ring store that cannot be read refuses the read" do
      assert {:error, {:topology_unavailable, _reason}} = App.topic_binding("t")
    end
  end

  describe "ReplicatedDSRSM.topic_vnode/2 and Application.topic_vnode/1" do
    test "name the vnode the ring routes a topic to, and a leader is found there" do
      {_state, topology, a, b} = start_vnodes()

      for vnode <- [a, b] do
        topic = topic_on(topology.ring, vnode, "routed")
        assert {:ok, {^vnode, location}} = ReplicatedDSRSM.topic_vnode(topology, topic)
        assert RaCluster.leader(location, @timeout) == {:ok, {vnode, node()}}
      end
    end

    test "refuse a pending split and a missing topology" do
      {_state, topology, _a, _b} = start_vnodes()
      splitting = %{topology | pending: %{new_vnode: :new, token: 1, nodes: [node()]}}
      assert ReplicatedDSRSM.topic_vnode(splitting, "t") == {:error, :split_in_progress}
      assert ReplicatedDSRSM.topic_vnode(nil, "t") == {:error, :no_topology}
    end

    test "the application's own control plane owns every topic, and the measurement mode has none" do
      assert {:ok, {vnode, location}} = App.topic_vnode("anything")
      assert {:ok, {^vnode, _node}} = RaCluster.leader(location, 2_000)

      cluster = Application.get_env(:malachi, :log_cluster)
      Application.put_env(:malachi, :log_cluster, nil)
      on_exit(fn -> Application.put_env(:malachi, :log_cluster, cluster) end)
      assert App.topic_vnode("anything") == {:error, :no_topology}
    end

    test "a server that is gone, and one that hangs, leave time to ask the next" do
      {_state, topology, vnode, _b} = start_vnodes()
      {:ok, {^vnode, _location}} = ReplicatedDSRSM.topic_vnode(topology, topic_on(topology.ring, vnode, "asked"))
      led = {vnode, node()}
      silent = :"silent_#{System.unique_integer([:positive])}"
      start_supervised!(%{id: silent, start: {SilentRaMember, :start_link, [silent]}})

      assert RaCluster.leader([{vnode, :"gone@127.0.0.1"}, led], 1_000) == {:ok, led}
      assert RaCluster.leader([{silent, node()}, led], 1_000) == {:ok, led}
    end

    test "a cluster nobody hosts has no leader, whatever is left of the time" do
      assert RaCluster.leader({:no_such_cluster, node()}, 200) == {:error, :no_leader}
      assert RaCluster.leader([{:no_such_cluster, node()}, {:nor_this, node()}], 0) == {:error, :no_leader}
    end
  end
end
