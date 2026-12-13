defmodule Malachi.Consumer.CoordinatorRouterTest do
  use ExUnit.Case, async: true

  alias Malachi.Cluster.HashRing
  alias Malachi.Consumer.CoordinatorRouter, as: Router
  alias Malachi.Test.SilentRaMember

  @name Malachi.LogGroupCoordinator

  # A one-vnode ring: every topic routes to :v1 (deterministic, so tests can fix that vnode's leader).
  defp single_vnode_ring do
    {:ok, ring} = HashRing.add_vnode(HashRing.new(), :v1, 0)
    ring
  end

  # The seed in the given order, as `VnodeLocation.resolve/2` would with no member and no live node known.
  defp seed_order(vnode_id, seed), do: Enum.map(seed, &{vnode_id, &1})

  describe "location/5 (pure routing decision)" do
    test "no topology (single-node/in-memory) is local, and never queries leadership" do
      assert Router.location("t", nil, :n1@h, fn _ -> flunk("leader_fn must not run") end) == :local
    end

    test "a control plane that is one Raft group routes every topic to that group's leader" do
      topo = %{leader_of: {:log_meta, :member@h}}
      assert Router.location("t", topo, :owner@h, fn {:log_meta, _} -> :owner@h end) == :local
      assert Router.location("other", topo, :me@h, fn {:log_meta, _} -> :owner@h end) == {:remote, :owner@h}
      assert Router.location("t", topo, :me@h, fn _ -> nil end) == :local
    end

    test "an empty ring falls back to local" do
      topo = %{ring: HashRing.new(), seeds: %{}}
      assert Router.location("t", topo, :n1@h, fn _ -> :n2@h end, &seed_order/2) == :local
    end

    test "this node leading the topic's vnode is local" do
      topo = %{ring: single_vnode_ring(), seeds: %{v1: [:owner@h]}}
      assert Router.location("t", topo, :owner@h, fn [{:v1, :owner@h}] -> :owner@h end, &seed_order/2) == :local
    end

    test "another node leading the topic's vnode is remote" do
      topo = %{ring: single_vnode_ring(), seeds: %{v1: [:owner@h]}}

      assert Router.location("t", topo, :me@h, fn [{:v1, :owner@h}] -> :owner@h end, &seed_order/2) ==
               {:remote, :owner@h}
    end

    test "the leader is asked through the nodes the seed resolves to, not the seed itself" do
      # the vnode moved off its seed: the resolution, not the seed, says where to ask
      topo = %{ring: single_vnode_ring(), seeds: %{v1: [:gone@h]}}
      moved = fn :v1, [:gone@h] -> [{:v1, :member@h}, {:v1, :gone@h}] end
      leader = fn [{:v1, :member@h} | _] -> :member@h end
      assert Router.location("t", topo, :me@h, leader, moved) == {:remote, :member@h}
    end

    test "the routed vnode absent from the seed map falls back to local" do
      topo = %{ring: single_vnode_ring(), seeds: %{}}
      assert Router.location("t", topo, :me@h, fn _ -> flunk("leader_fn must not run") end, &seed_order/2) == :local
    end

    test "an unresolved leader (nil) falls back to local" do
      topo = %{ring: single_vnode_ring(), seeds: %{v1: [:owner@h]}}
      assert Router.location("t", topo, :me@h, fn _ -> nil end, &seed_order/2) == :local
    end
  end

  describe "owns?/4 (local view only)" do
    test "with no topology this node owns everything" do
      assert Router.owns?("t", nil, :me@h, fn _ -> flunk("must not look up") end)
    end

    test "a sharded topology is owned only by the leader this node's ra view names" do
      topo = %{ring: single_vnode_ring(), seeds: %{v1: [:other@h]}}
      assert Router.owns?("t", topo, :me@h, fn :v1 -> {:v1, :me@h} end)
      refute Router.owns?("t", topo, :me@h, fn :v1 -> {:v1, :other@h} end)
    end

    test "a leader this node does not know is not ownership" do
      topo = %{ring: single_vnode_ring(), seeds: %{v1: [:me@h]}}
      refute Router.owns?("t", topo, :me@h, fn :v1 -> :undefined end)
    end

    test "a vnode the topology does not know, or a ring that cannot route, is not ownership" do
      refute Router.owns?("t", %{ring: single_vnode_ring(), seeds: %{}}, :me@h, fn _ -> {:v1, :me@h} end)
      refute Router.owns?("t", %{ring: HashRing.new(), seeds: %{}}, :me@h, fn _ -> {:v1, :me@h} end)
    end

    test "a vnode the seed does not mention is still owned by the leader ra names" do
      topo = %{ring: single_vnode_ring(), seeds: %{v1: [:seed_a@h, :seed_b@h]}}
      assert Router.owns?("t", topo, :me@h, fn :v1 -> {:v1, :me@h} end)
    end

    test "one Raft group for the whole metadata answers as location/5 does" do
      # an unknown leader falls back to the local coordinator there, exactly as before
      topo = %{leader_of: {:"router_unknown_#{System.unique_integer([:positive])}", :member@nowhere}}
      assert Router.owns?("t", topo, :me@h, fn _ -> flunk("must not look up a vnode") end)
    end
  end

  describe "ref/2" do
    test "a local decision resolves to the bare coordinator name" do
      assert Router.ref(:local, @name) == @name
    end

    test "a remote decision resolves to {name, owner_node} (a cross-node GenServer ref)" do
      assert Router.ref({:remote, :n2@h}, @name) == {@name, :n2@h}
    end
  end

  # The topology is node-wide (`:persistent_term`) and the running application published its own at boot:
  # a test that replaces it puts that one back, so suites run after it still see the boot topology.
  defp restore_topology_on_exit do
    key = {Malachi.Consumer.CoordinatorRouter, :topology}
    previous = :persistent_term.get(key, nil)

    on_exit(fn ->
      if previous, do: :persistent_term.put(key, previous), else: :persistent_term.erase(key)
    end)
  end

  describe "topology persistence" do
    test "put_topology/topology round-trips; teardown restores what was there" do
      restore_topology_on_exit()
      ring = single_vnode_ring()
      :ok = Router.put_topology(ring, %{v1: [node()]})
      assert %{ring: ^ring, seeds: %{v1: [_]}} = Router.topology()
    end

    test "a vnode published as its seed resolves to the leader ra knows of" do
      # The shape a sharded node publishes (`RingTopology.seeds/1`): the seed, resolved on each call.
      restore_topology_on_exit()
      vnode = :"router_list_#{System.unique_integer([:positive])}"
      members = [{vnode, :first@nowhere}, {vnode, :second@nowhere}]
      :ok = :ra_leaderboard.record(vnode, {vnode, :second@nowhere}, members)
      on_exit(fn -> :ra_leaderboard.clear(vnode) end)
      {:ok, ring} = HashRing.add_vnode(HashRing.new(), vnode, 0)
      :ok = Router.put_topology(ring, %{vnode => [:first@nowhere, :second@nowhere]})

      assert Router.resolve(@name, "t") == {Router.coordinator_name(@name, vnode), :second@nowhere}
      refute Router.owns?("t")
    end

    test "a leader that has to be asked of another node is asked briefly, and unanswered means local" do
      restore_topology_on_exit()
      # a member that never answers: this node hosts no member of the cluster, so its leader is not in ra's
      # local table and is asked over the wire, where it would cost ra's default 5 s
      silent = :"router_mute_#{System.unique_integer([:positive])}"
      {:ok, _pid} = SilentRaMember.start_link(silent)
      on_exit(fn -> SilentRaMember.stop(silent) end)
      :ok = Router.put_leader({silent, node()})

      {elapsed_us, owns?} = :timer.tc(fn -> Router.owns?("t") end)
      assert owns?
      assert elapsed_us < 1_000_000, "waited #{div(elapsed_us, 1000)} ms"
    end
  end

  describe "coordinator_name/2" do
    test "derives a stable per-vnode name from the base name and vnode id" do
      assert Router.coordinator_name(@name, :cluster_vn_3) == :"Elixir.Malachi.LogGroupCoordinator.cluster_vn_3"
      # routing and the boot wiring must agree, so the derivation is a pure function of its inputs
      assert Router.coordinator_name(@name, :cluster_vn_3) == Router.coordinator_name(@name, :cluster_vn_3)
    end
  end
end
