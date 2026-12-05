defmodule Malachi.Cluster.RebalanceMultinodeTest do
  # Real multi-node rebalancing: spins up peer BEAM nodes and moves a vnode's ra membership across them.
  # async: false and tagged so it can be excluded where multi-node networking is unavailable.
  use ExUnit.Case, async: false

  @moduletag :multinode

  alias Malachi.Cluster.LeaseHolder
  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.Rebalance
  alias Malachi.Metadata
  alias Malachi.Test.Distribution
  alias Malachi.Test.TmpDir

  setup_all do
    :ok = Distribution.ensure_started()

    {:ok, _} = Application.ensure_all_started(:ra)
    :ok
  end

  defp start_peer do
    {peer, node, name} = Distribution.start_peer("rebal")
    {:ok, _} = :erpc.call(node, :application, :ensure_all_started, [:ra])
    data_dir = String.to_charlist(TmpDir.path("malachi_ra_rebal_#{name}"))
    {:ok, _} = :erpc.call(node, :ra, :start_in, [data_dir])

    {peer, node}
  end

  # After a membership/leadership change ra needs a moment; retry until the fun returns {:ok, _}.
  defp retry(fun, remaining_ms \\ 5_000) do
    case fun.() do
      {:ok, _value} = ok -> ok
      _other when remaining_ms > 0 -> Process.sleep(100) && retry(fun, remaining_ms - 100)
      other -> other
    end
  end

  test "ra_add_member grows a vnode onto a new node (ra transfers its state), ra_remove_member shrinks it" do
    {_peer_a, node_a} = start_peer()
    {_peer_b, node_b} = start_peer()

    vnode = :"vn_#{System.unique_integer([:positive])}"

    # a single-node vnode living on node_a, populated with a topic
    {:ok, _server} = :erpc.call(node_a, MetadataServer, :start, [vnode, [node_a]])
    {:ok, {:ok, _root}} = retry(fn -> MetadataServer.command({vnode, node_a}, {:create_topic, "t", 4}) end)

    # grow it onto node_b
    assert Rebalance.ra_add_member(vnode, node_b, [node_a]) == :ok

    # node_b is a member now, and ra replicated the vnode's state to it
    assert {:ok, members, _leader} = :ra.members({vnode, node_a})
    assert {vnode, node_b} in members

    {:ok, state} = retry(fn -> MetadataServer.query({vnode, node_b}, &Function.identity/1) end)
    assert Metadata.get_topic(state, "t").name == "t"

    # idempotent: adding node_b again is a no-op
    assert Rebalance.ra_add_member(vnode, node_b, [node_a]) == :ok

    # shrink it back off node_b
    assert Rebalance.ra_remove_member(vnode, node_b, [node_a, node_b]) == :ok
    assert {:ok, members_after, _} = :ra.members({vnode, node_a})
    refute {vnode, node_b} in members_after

    # and gone from node_b altogether, not just stopped: a stopped member stays registered, and a node that
    # comes back resumes its registered vnode members (Malachi.Application.resume_local_vnodes/3)
    assert :erpc.call(node_b, :ra_directory, :uid_of, [:default, vnode]) == :undefined

    # idempotent: removing node_b again is a no-op
    assert Rebalance.ra_remove_member(vnode, node_b, [node_a]) == :ok
  end

  # A peer that is up but cannot host a ra server: ra is loaded but its system was never started, so
  # `:ra.start_server` fails there, as it would on a node whose data directory cannot be opened.
  defp start_peer_without_ra_system do
    {peer, node, _name} = Distribution.start_peer("rebal")
    {peer, node}
  end

  # A vnode on node_a, node_b and node_c, populated with a topic, whose node_c is then stopped: the dead
  # member a rebalance exists to replace.
  defp vnode_with_dead_member do
    {_peer_a, node_a} = start_peer()
    {_peer_b, node_b} = start_peer()
    {peer_c, node_c} = start_peer()
    vnode = :"vn_#{System.unique_integer([:positive])}"

    {:ok, _server} = :erpc.call(node_a, MetadataServer, :start, [vnode, [node_a, node_b, node_c]])
    {:ok, {:ok, _root}} = retry(fn -> MetadataServer.command({vnode, node_a}, {:create_topic, "t", 4}) end)

    :peer.stop(peer_c)
    {vnode, node_a, node_b, node_c}
  end

  # The topic as `node`'s own replica holds it. A local query, never a consistent one: a consistent query is
  # redirected to the leader and answers the leader's state, which says nothing about what `node` applied.
  defp local_topic(vnode, node, name) do
    case RaCluster.local_query({vnode, node}, &Function.identity/1) do
      {:ok, state} ->
        case Metadata.get_topic(Metadata.normalize(state), name) do
          nil -> {:error, :not_applied_yet}
          topic -> {:ok, topic}
        end

      error ->
        error
    end
  end

  defp members(vnode, node) do
    {:ok, members} =
      retry(fn ->
        case :ra.members({vnode, node}) do
          {:ok, members, _leader} -> {:ok, members}
          other -> other
        end
      end)

    members
  end

  test "a replacement member that fails to start leaves the vnode with a dead member committing" do
    {vnode, node_a, node_b, node_c} = vnode_with_dead_member()
    {_peer_d, node_d} = start_peer_without_ra_system()

    assert {:error, _reason} = Rebalance.ra_add_member(vnode, node_d, [node_a, node_b, node_c])

    # Nothing was announced: the group is still the three members it had, so its quorum is two, and the
    # two that are alive commit. Announcing node_d first would have made it four, quorum three, with two
    # alive, and this command could never commit.
    refute {vnode, node_d} in members(vnode, node_a)

    assert {:ok, {:ok, _root}} =
             retry(fn -> MetadataServer.command({vnode, node_a}, {:create_topic, "after", 4}) end)
  end

  test "a dead node's member is replaced: the new one starts, joins, takes the state, and the dead one leaves" do
    {vnode, node_a, node_b, node_c} = vnode_with_dead_member()
    {_peer_d, node_d} = start_peer()

    assert Rebalance.ra_add_member(vnode, node_d, [node_a, node_b, node_c]) == :ok
    assert {vnode, node_d} in members(vnode, node_a)

    assert {:ok, %{name: "t"}} = retry(fn -> local_topic(vnode, node_d, "t") end)

    assert Rebalance.ra_remove_member(vnode, node_c, [node_a, node_b, node_c, node_d]) == :ok
    assert Enum.sort(members(vnode, node_a)) == Enum.sort([{vnode, node_a}, {vnode, node_b}, {vnode, node_d}])

    assert {:ok, {:ok, _root}} =
             retry(fn -> MetadataServer.command({vnode, node_a}, {:create_topic, "after", 4}) end)
  end

  test "adding a member the group already counts but that has no server starts it, and it takes the state" do
    # Idempotency, called directly: a planner that already counts the member never asks for this add.
    {_peer_a, node_a} = start_peer()
    {_peer_b, node_b} = start_peer()
    {_peer_d, node_d} = start_peer()
    vnode = :"vn_#{System.unique_integer([:positive])}"

    {:ok, _server} = :erpc.call(node_a, MetadataServer, :start, [vnode, [node_a, node_b]])
    {:ok, {:ok, _root}} = retry(fn -> MetadataServer.command({vnode, node_a}, {:create_topic, "t", 4}) end)

    # Announced without a server, the order this module used to follow. With node_a and node_b alive the
    # group of three still has its quorum.
    {:ok, _reply, _leader} = :ra.add_member([{vnode, node_a}, {vnode, node_b}], {vnode, node_d})
    assert :erpc.call(node_d, Process, :whereis, [vnode]) == nil

    assert Rebalance.ra_add_member(vnode, node_d, [node_a, node_b]) == :ok

    assert {:ok, %{name: "t"}} = retry(fn -> local_topic(vnode, node_d, "t") end)
  end

  test "ra_remove_member takes a dead node's member out of the group, which is how a lost replica is replaced" do
    {_peer_a, node_a} = start_peer()
    {_peer_b, node_b} = start_peer()
    {peer_c, node_c} = start_peer()
    vnode = :"vn_#{System.unique_integer([:positive])}"

    {:ok, _server} = :erpc.call(node_a, MetadataServer, :start, [vnode, [node_a, node_b, node_c]])
    {:ok, {:ok, _root}} = retry(fn -> MetadataServer.command({vnode, node_a}, {:create_topic, "t", 4}) end)

    # The node is gone, so ra can commit the leave through the other two and cannot delete anything on it.
    :peer.stop(peer_c)

    assert Rebalance.ra_remove_member(vnode, node_c, [node_a, node_b, node_c]) == :ok
    assert {:ok, members, _leader} = :ra.members({vnode, node_a})
    refute {vnode, node_c} in members
  end

  # A real holder whose renewals answer whatever `renew` holds; its timer never fires, so only tick_now/1
  # moves it. Its clock is the real one: the run is cut by losing the lease, not by its deadline.
  defp start_holder(renew) do
    name = :"rebal_lease_holder_#{System.unique_integer([:positive])}"

    {:ok, _pid} =
      LeaseHolder.start_link(
        name: name,
        renew: fn -> Agent.get(renew, & &1) end,
        retry_period_ms: 600_000,
        renew_deadline_ms: 10_000
      )

    name
  end

  test "a holder that loses the lease while a replacement member starts announces nothing, and the next holder completes the move" do
    {_peer_a, node_a} = start_peer()
    {_peer_b, node_b} = start_peer()
    {_peer_c, node_c} = start_peer()
    {_peer_d, node_d} = start_peer()
    vnode = :"vn_#{System.unique_integer([:positive])}"

    {:ok, _server} = :erpc.call(node_a, MetadataServer, :start, [vnode, [node_a, node_b, node_c]])
    {:ok, {:ok, _root}} = retry(fn -> MetadataServer.command({vnode, node_a}, {:create_topic, "t", 4}) end)

    {:ok, renew} = Agent.start_link(fn -> {:ok, 1} end)
    holder = start_holder(renew)
    assert LeaseHolder.tick_now(holder) == {:leader, 1}
    lease = fn -> LeaseHolder.lease_deadline(holder) end

    # The replacement's start takes a while (a large snapshot to open, a slow disk): it waits for the test
    # to let it go, and the test takes the lease away from this holder in the meantime.
    test_pid = self()

    slow_start = fn node, module, fun, args, timeout ->
      send(test_pid, {:starting, self()})

      receive do
        :go -> :erpc.call(node, module, fun, args, timeout)
      end
    end

    add = fn vnode_id, node, budget ->
      Rebalance.ra_add_member(vnode_id, node, [node_a, node_b, node_c], erpc: slow_start, budget: budget)
    end

    remove = fn vnode_id, node, budget ->
      Rebalance.ra_remove_member(vnode_id, node, [node_a, node_b, node_c, node_d], budget: budget)
    end

    plan = [%{vnode_id: vnode, add: [node_d], remove: [node_c]}]
    commit = Task.async(fn -> Rebalance.apply_plan(plan, add, remove, lease, 1) end)

    assert_receive {:starting, starter}, 5_000
    # another node holds the lease now, and this holder's next renewal hears it
    Agent.update(renew, fn _ -> {:error, :held} end)
    assert LeaseHolder.tick_now(holder) == {:follower, nil}
    send(starter, :go)

    assert Task.await(commit, 30_000) == {:error, {[], {:lost_lease, {:add, vnode, node_d}}}}

    # The start went through, but node_d was never announced: the group is still the three it had, and the
    # remove that would have followed was never attempted.
    assert Enum.sort(members(vnode, node_a)) == Enum.sort([{vnode, node_a}, {vnode, node_b}, {vnode, node_c}])

    # The lease comes back (to this node, under a new fence), and the same plan, re-run, resumes the move:
    # the server already started is reused, joined, and node_c leaves.
    Agent.update(renew, fn _ -> {:ok, 2} end)
    assert LeaseHolder.tick_now(holder) == {:leader, 2}

    add_now = fn vnode_id, node, budget ->
      Rebalance.ra_add_member(vnode_id, node, [node_a, node_b, node_c], budget: budget)
    end

    assert Rebalance.apply_plan(plan, add_now, remove, lease, 2) == {:ok, [vnode]}
    assert Enum.sort(members(vnode, node_a)) == Enum.sort([{vnode, node_a}, {vnode, node_b}, {vnode, node_d}])
    assert {:ok, %{name: "t"}} = retry(fn -> local_topic(vnode, node_d, "t") end)
  end
end
