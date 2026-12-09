defmodule Malachi.Cluster.SplitCoordinatorTest do
  use ExUnit.Case, async: true

  import Malachi.Test.TeardownHelper

  alias Malachi.Cluster.HashRing
  alias Malachi.Cluster.LeaseWork
  alias Malachi.Cluster.MembershipServer
  alias Malachi.Cluster.Rebalance
  alias Malachi.Cluster.RingTopology
  alias Malachi.Cluster.SplitCoordinator
  alias Malachi.Cluster.TopologyPublisher
  alias Malachi.Cluster.VnodeSplit

  defp start_coordinator(lease, membership, lease_work \\ []) do
    {:ok, pid} =
      SplitCoordinator.start_link(
        membership: membership,
        publish: TopologyPublisher.gossip_only(membership),
        lease: lease,
        lease_work: lease_work
      )

    on_exit(fn -> stop_quietly(pid) end)
    pid
  end

  defp held(fence \\ 0), do: fn -> {:ok, fence, :infinity} end
  defp lost, do: fn -> :error end

  # a lone membership server (no gossip ticks); the split reads/publishes its topology
  defp start_membership(topology \\ nil) do
    name = :"sc_ms_#{System.unique_integer([:positive])}"
    {:ok, pid} = MembershipServer.start_link(name: name, peers: [], topology: topology, protocol_period: 3_600_000)
    on_exit(fn -> stop_quietly(pid) end)
    name
  end

  test "refuses to split unless this node holds the lease" do
    coord = start_coordinator(lost(), start_membership())
    assert SplitCoordinator.split(coord, :v1, 100, [node()]) == {:error, :not_leader}
  end

  test "as the lease holder, delegates to VnodeSplit: no baseline topology yields :no_topology" do
    coord = start_coordinator(held(), start_membership())
    assert SplitCoordinator.split(coord, :v1, 100, [node()]) == {:error, :no_topology}
  end

  test "reconcile is a no-op (leaves the topology untouched) when no split is pending" do
    {:ok, ring} = HashRing.add_vnode(HashRing.new(), :v0, 0)
    membership = start_membership(RingTopology.new(ring, %{v0: [node()]}))

    assert VnodeSplit.reconcile(membership, publish: TopologyPublisher.gossip_only(membership), lease: held()) == :ok
    topo = MembershipServer.topology(membership)
    assert topo.version == 0
    assert topo.pending == nil
  end

  test "reconcile refuses when this node does not hold the lease" do
    assert VnodeSplit.reconcile(start_membership(), publish: fn _t, _v, _f -> :ok end, lease: lost()) ==
             {:error, :not_leader}
  end

  test "the coordinator reconciles on start and on cast, staying healthy when nothing is pending" do
    coord = start_coordinator(held(), start_membership())

    # init already cast a reconcile; another explicit cast is also a no-op with no pending split
    assert SplitCoordinator.reconcile(coord) == :ok
    # the coordinator survived both reconciles and still serves splits (mailbox-ordered after the cast)
    assert SplitCoordinator.split(coord, :v1, 100, [node()]) == {:error, :no_topology}
  end

  describe "as lease work" do
    defp marker do
      key = {__MODULE__, make_ref()}
      on_exit(fn -> :persistent_term.erase(key) end)
      LeaseWork.init(key: key)
    end

    defp lease_seeing(ref) do
      test_pid = self()

      fn ->
        send(test_pid, {:in_flight_at_lease_read, :atomics.get(ref, 1)})
        {:ok, 0, :infinity}
      end
    end

    test "a split runs as lease work, from before it reads the lease until it is done" do
      ref = marker()
      coord = start_coordinator(lease_seeing(ref), start_membership(), ref: ref)
      # init's own reconcile reads the lease first: take its reading, and date its end long ago, so what
      # follows is the split's alone
      assert_receive {:in_flight_at_lease_read, 1}
      # the reconcile is over (its end dated) once the coordinator answers
      _ = :sys.get_state(coord)
      :atomics.put(ref, 2, System.monotonic_time(:millisecond) - 10 * Rebalance.request_tail_ms())
      assert LeaseWork.release_allowed?(ref: ref)

      assert SplitCoordinator.split(coord, :v1, 100, [node()]) == {:error, :no_topology}
      assert_received {:in_flight_at_lease_read, 1}
      refute_received {:in_flight_at_lease_read, _other}
      assert :atomics.get(ref, 1) == 0
      refute LeaseWork.release_allowed?(ref: ref)
    end

    test "a reconcile runs as lease work too" do
      ref = marker()
      # init casts a reconcile: it reads the lease inside the coordinator, as lease work
      _coord = start_coordinator(lease_seeing(ref), start_membership(), ref: ref)

      assert_receive {:in_flight_at_lease_read, 1}
    end
  end
end
