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

  defp start_coordinator(lease, membership, lease_work \\ [], retry \\ []) do
    {:ok, pid} =
      SplitCoordinator.start_link(
        [
          membership: membership,
          publish: TopologyPublisher.gossip_only(membership),
          lease: lease,
          lease_work: lease_work
        ] ++ retry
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

  describe "retrying a split left pending" do
    # A topology whose pending split names no nodes: reconcile has nothing it can complete, so the intent
    # stays pending for as long as the test wants, with no ra behind it.
    defp pending_topology do
      {:ok, ring} = HashRing.add_vnode(HashRing.new(), :v0, 0)
      RingTopology.begin_split(RingTopology.new(ring, %{v0: [node()]}), :v1, 100, [])
    end

    defp counting_lease(counter, answer) do
      fn ->
        Agent.update(counter, &(&1 + 1))
        answer
      end
    end

    defp eventually(check, attempts \\ 200) do
      cond do
        check.() -> :ok
        attempts == 0 -> flunk("the condition never held")
        true -> Process.sleep(10) && eventually(check, attempts - 1)
      end
    end

    test "the lease holder keeps reconciling while a split stays pending, backing off up to the cap" do
      {:ok, reads} = Agent.start_link(fn -> 0 end)
      membership = start_membership(pending_topology())

      coord =
        start_coordinator(counting_lease(reads, {:ok, 0, :infinity}), membership, [], retry_ms: 5, max_retry_ms: 20)

      # each retry reads the lease again; the wait has doubled to its cap and one retry is always scheduled
      eventually(fn -> Agent.get(reads, & &1) > 12 end)
      state = :sys.get_state(coord)
      assert state.retry_delay_ms == 20
      assert is_reference(state.retry_timer)
    end

    test "each retry waits twice as long as the one before" do
      membership = start_membership(pending_topology())
      coord = start_coordinator(held(), membership, [], retry_ms: 50, max_retry_ms: 10_000)

      # init's reconcile scheduled the first retry in 50 ms, so the next would wait 100; once that first
      # retry has run, 200
      assert :sys.get_state(coord).retry_delay_ms == 100
      eventually(fn -> :sys.get_state(coord).retry_delay_ms == 200 end)
    end

    test "once nothing is pending the retries stop and the wait starts over" do
      membership = start_membership(pending_topology())
      coord = start_coordinator(held(), membership, [], retry_ms: 5, max_retry_ms: 20)
      eventually(fn -> :sys.get_state(coord).retry_delay_ms == 20 end)

      # the split completes elsewhere (here: its intent is cleared): the next retry schedules no other
      pending = MembershipServer.topology(membership)
      :ok = TopologyPublisher.gossip_only(membership).(RingTopology.clear_pending(pending), pending.version, 0)

      eventually(fn -> :sys.get_state(coord).retry_timer == nil end)
      assert :sys.get_state(coord).retry_delay_ms == 5
    end

    test "a node that does not hold the lease schedules no retry, pending split or not" do
      {:ok, reads} = Agent.start_link(fn -> 0 end)
      coord = start_coordinator(counting_lease(reads, :error), start_membership(pending_topology()), [], retry_ms: 5)

      # init's reconcile and its retry check each read the lease once, and nothing follows
      _ = :sys.get_state(coord)
      Process.sleep(50)
      assert Agent.get(reads, & &1) == 2
      assert :sys.get_state(coord).retry_timer == nil
    end

    test "with nothing pending, neither a split nor a reconcile schedules a retry" do
      coord = start_coordinator(held(), start_membership(), [], retry_ms: 5)

      assert SplitCoordinator.split(coord, :v1, 100, [node()]) == {:error, :no_topology}
      assert SplitCoordinator.reconcile(coord) == :ok
      assert :sys.get_state(coord).retry_timer == nil
    end

    test "a split refused for the pending one leaves the single scheduled retry in place" do
      membership = start_membership(pending_topology())
      coord = start_coordinator(held(), membership, [], retry_ms: 60_000)
      timer = :sys.get_state(coord).retry_timer
      assert is_reference(timer)

      assert SplitCoordinator.split(coord, :v2, 200, [node()]) == {:error, {:split_pending, :v1}}
      assert :sys.get_state(coord).retry_timer == timer
    end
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
      # init's own reconcile reads the lease first, then again to check for a split left pending: take
      # its readings, and date its end long ago, so what follows is the split's alone
      assert_receive {:in_flight_at_lease_read, 1}
      # the reconcile is over (its end dated) once the coordinator answers
      _ = :sys.get_state(coord)
      assert_received {:in_flight_at_lease_read, 1}
      :atomics.put(ref, 2, System.monotonic_time(:millisecond) - 10 * Rebalance.request_tail_ms())
      assert LeaseWork.release_allowed?(ref: ref)

      # the split reads it the same two ways, both inside the run
      assert SplitCoordinator.split(coord, :v1, 100, [node()]) == {:error, :no_topology}
      assert_received {:in_flight_at_lease_read, 1}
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
