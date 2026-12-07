defmodule Malachi.Cluster.RebalanceCoordinatorTest do
  use ExUnit.Case, async: true

  alias Malachi.Cluster.LeaseWork
  alias Malachi.Cluster.RebalanceCoordinator, as: Coordinator

  @plan [%{vnode_id: :vn_0, add: [:d@h], remove: [:a@h]}]

  defp start(opts) do
    test_pid = self()

    defaults = [
      plan_fun: fn -> @plan end,
      add_member: fn vnode_id, node, _budget -> send(test_pid, {:add, vnode_id, node}) && :ok end,
      remove_member: fn vnode_id, node, _budget -> send(test_pid, {:remove, vnode_id, node}) && :ok end,
      lease: fn -> {:ok, 1, 8_000} end
    ]

    {:ok, coordinator} = Coordinator.start_link(Keyword.merge(defaults, opts))
    coordinator
  end

  test "plan/1 returns the current plan without moving anything" do
    coordinator = start([])
    assert Coordinator.plan(coordinator) == @plan
    refute_received {:add, _, _}
    refute_received {:remove, _, _}
  end

  test "commit/1 applies the plan (add-before-remove) when this node holds the lease" do
    coordinator = start([])
    assert Coordinator.commit(coordinator) == {:ok, [:vn_0]}
    assert_received {:add, :vn_0, :d@h}
    assert_received {:remove, :vn_0, :a@h}
  end

  test "commit/1 refuses and moves nothing when this node does not hold the lease" do
    test_pid = self()
    plan_fun = fn -> send(test_pid, :planned) && @plan end
    coordinator = start(lease: fn -> :error end, plan_fun: plan_fun)
    assert Coordinator.commit(coordinator) == {:error, :not_leader}
    refute_received {:add, _, _}
    refute_received {:remove, _, _}
    # nor does it compute a plan it may not apply
    refute_received :planned
  end

  test "commit/1 stops where the lease ran out, before the remove, without undoing the add" do
    {:ok, held?} = Agent.start_link(fn -> true end)
    test_pid = self()

    add_member = fn vnode_id, node, _budget ->
      send(test_pid, {:add, vnode_id, node})
      Agent.update(held?, fn _ -> false end)
      :ok
    end

    lease = fn -> if Agent.get(held?, & &1), do: {:ok, 1, 8_000}, else: :error end
    coordinator = start(add_member: add_member, lease: lease)

    assert Coordinator.commit(coordinator) == {:error, {[], {:lost_lease, {:remove, :vn_0, :a@h}}}}
    assert_received {:add, :vn_0, :d@h}
    refute_received {:remove, _, _}
  end

  test "commit/1 refuses a plan once the lease has changed token since the plan was computed" do
    # the lease is read at fence 1 before the plan; by the time the plan is computed it is held at fence 2,
    # after a gap in which another holder may have moved members
    {:ok, reads} = Agent.start_link(fn -> [{:ok, 1, 8_000}, {:ok, 2, 8_000}] end)

    lease = fn ->
      Agent.get_and_update(reads, fn
        [last] -> {last, [last]}
        [next | rest] -> {next, rest}
      end)
    end

    coordinator = start(lease: lease)
    assert Coordinator.commit(coordinator) == {:error, :not_leader}
    refute_received {:add, _, _}
    refute_received {:remove, _, _}
  end

  test "commit/1 surfaces a failed change fail-fast" do
    coordinator = start(add_member: fn _vnode_id, _node, _budget -> {:error, :boom} end)
    assert Coordinator.commit(coordinator) == {:error, {[], {:add, :vn_0, :d@h, :boom}}}
  end

  test "commit/1 runs as lease work, from before it reads the lease until it is done" do
    key = {__MODULE__, make_ref()}
    on_exit(fn -> :persistent_term.erase(key) end)
    ref = LeaseWork.init(key: key)
    test_pid = self()

    lease = fn ->
      send(test_pid, {:in_flight_at_lease_read, :atomics.get(ref, 1)})
      {:ok, 1, 8_000}
    end

    coordinator = start(lease: lease, lease_work: [ref: ref])
    assert Coordinator.commit(coordinator) == {:ok, [:vn_0]}

    assert_received {:in_flight_at_lease_read, 1}
    assert :atomics.get(ref, 1) == 0
    refute LeaseWork.release_allowed?(ref: ref)
  end

  describe "repair/1" do
    defp repairing(opts) do
      test_pid = self()

      start(
        Keyword.merge(
          [
            repair_plan_fun: fn -> send(test_pid, :listed) && [{:vn_0, :c@h}, {:vn_1, :d@h}] end,
            repair_member: fn vnode_id, node, _budget -> send(test_pid, {:repair, vnode_id, node}) && :ok end
          ],
          opts
        )
      )
    end

    test "repairs each listed member under the lease" do
      assert Coordinator.repair(repairing([])) == {:ok, %{repaired: [{:vn_0, :c@h}, {:vn_1, :d@h}], failed: []}}
      assert_received {:repair, :vn_0, :c@h}
      assert_received {:repair, :vn_1, :d@h}
    end

    test "refuses, without listing anything, when this node does not hold the lease" do
      assert Coordinator.repair(repairing(lease: fn -> :error end)) == {:error, :not_leader}
      refute_received :listed
      refute_received {:repair, _, _}
    end

    defp lease_work_marker do
      key = {__MODULE__, make_ref()}
      on_exit(fn -> :persistent_term.erase(key) end)
      LeaseWork.init(key: key)
    end

    test "applies the repairs as lease work, like a commit, and dates its end" do
      ref = lease_work_marker()
      assert LeaseWork.release_allowed?(ref: ref)
      test_pid = self()

      repair_member = fn _vnode_id, _node, _budget ->
        send(test_pid, {:in_flight_at_repair, :atomics.get(ref, 1)})
        :ok
      end

      assert {:ok, _report} =
               Coordinator.repair(repairing(repair_member: repair_member, lease_work: [ref: ref]))

      assert_received {:in_flight_at_repair, 1}
      assert :atomics.get(ref, 1) == 0
      refute LeaseWork.release_allowed?(ref: ref)
    end

    test "a pass with nothing to repair is not lease work, so the lease can still be handed back" do
      ref = lease_work_marker()
      test_pid = self()

      plan = fn ->
        send(test_pid, {:in_flight_at_listing, :atomics.get(ref, 1)})
        []
      end

      assert Coordinator.repair(repairing(repair_plan_fun: plan, lease_work: [ref: ref])) ==
               {:ok, %{repaired: [], failed: []}}

      assert_received {:in_flight_at_listing, 0}
      assert LeaseWork.release_allowed?(ref: ref)
    end

    test "with no repair seam, a listed member is taken as repaired" do
      coordinator = start(repair_plan_fun: fn -> [{:vn_0, :c@h}] end)
      assert Coordinator.repair(coordinator) == {:ok, %{repaired: [{:vn_0, :c@h}], failed: []}}
    end

    test "with no repair seams, has nothing to repair" do
      assert Coordinator.repair(start([])) == {:ok, %{repaired: [], failed: []}}
    end
  end
end
