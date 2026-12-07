defmodule Malachi.Cluster.RebalanceTest do
  use ExUnit.Case, async: true

  alias Malachi.Cluster.Rebalance

  # A recording seam: each call appends {op, vnode_id, node} to the agent and returns the programmed
  # result for that node (default :ok). `fails` maps a node to {:error, reason}.
  defp recorder(agent, op, fails \\ %{}) do
    fn vnode_id, node, _budget ->
      Agent.update(agent, &[{op, vnode_id, node} | &1])
      Map.get(fails, node, :ok)
    end
  end

  defp calls(agent), do: agent |> Agent.get(& &1) |> Enum.reverse()

  # A lease held at fence 1 with plenty of time left, and the budget of a run under it.
  defp held, do: fn -> {:ok, 1, 8_000} end
  defp open_budget, do: fn -> {:ok, 8_000} end

  # A lease whose successive reads answer `answers` in order, then keep answering the last one.
  defp lease_answering(answers) do
    {:ok, agent} = Agent.start_link(fn -> answers end)

    fn ->
      Agent.get_and_update(agent, fn
        [last] -> {last, [last]}
        [next | rest] -> {next, rest}
      end)
    end
  end

  describe "apply_change/3" do
    test "adds every joining member before removing any leaving one" do
      {:ok, log} = Agent.start_link(fn -> [] end)
      change = %{vnode_id: :vn_0, add: [:d@h, :e@h], remove: [:a@h, :b@h]}

      assert Rebalance.apply_change(change, recorder(log, :add), recorder(log, :remove), open_budget()) == :ok

      assert calls(log) == [
               {:add, :vn_0, :d@h},
               {:add, :vn_0, :e@h},
               {:remove, :vn_0, :a@h},
               {:remove, :vn_0, :b@h}
             ]
    end

    test "a failing add stops the change before any remove (protecting quorum)" do
      {:ok, log} = Agent.start_link(fn -> [] end)
      change = %{vnode_id: :vn_0, add: [:d@h], remove: [:a@h]}
      add = recorder(log, :add, %{d@h: {:error, :boom}})

      assert Rebalance.apply_change(change, add, recorder(log, :remove), open_budget()) ==
               {:error, {:add, :vn_0, :d@h, :boom}}

      # the remove was never attempted
      assert calls(log) == [{:add, :vn_0, :d@h}]
    end

    test "a failing remove is reported after the adds succeeded" do
      {:ok, log} = Agent.start_link(fn -> [] end)
      change = %{vnode_id: :vn_0, add: [:d@h], remove: [:a@h]}
      remove = recorder(log, :remove, %{a@h: {:error, :nope}})

      assert Rebalance.apply_change(change, recorder(log, :add), remove, open_budget()) ==
               {:error, {:remove, :vn_0, :a@h, :nope}}

      assert calls(log) == [{:add, :vn_0, :d@h}, {:remove, :vn_0, :a@h}]
    end

    test "idempotent seams (already-present add / already-gone remove return :ok) yield :ok" do
      {:ok, log} = Agent.start_link(fn -> [] end)
      change = %{vnode_id: :vn_0, add: [:d@h], remove: [:a@h]}
      assert Rebalance.apply_change(change, recorder(log, :add), recorder(log, :remove), open_budget()) == :ok
    end
  end

  describe "apply_plan/4" do
    test "applies every change and returns the applied vnode ids in order" do
      {:ok, log} = Agent.start_link(fn -> [] end)

      plan = [
        %{vnode_id: :vn_0, add: [:d@h], remove: [:a@h]},
        %{vnode_id: :vn_1, add: [:e@h], remove: [:b@h]}
      ]

      assert Rebalance.apply_plan(plan, recorder(log, :add), recorder(log, :remove), held(), 1) ==
               {:ok, [:vn_0, :vn_1]}
    end

    test "fail-fast: stops at the first failing change, returning what was applied" do
      {:ok, log} = Agent.start_link(fn -> [] end)

      plan = [
        %{vnode_id: :vn_0, add: [:d@h], remove: [:a@h]},
        %{vnode_id: :vn_1, add: [:e@h], remove: [:b@h]},
        %{vnode_id: :vn_2, add: [:f@h], remove: [:c@h]}
      ]

      add = recorder(log, :add, %{e@h: {:error, :boom}})

      assert Rebalance.apply_plan(plan, add, recorder(log, :remove), held(), 1) ==
               {:error, {[:vn_0], {:add, :vn_1, :e@h, :boom}}}

      # vn_2 was never touched
      refute Enum.any?(calls(log), fn {_op, vnode_id, _node} -> vnode_id == :vn_2 end)
    end

    test "refuses to start without the lease, touching nothing" do
      {:ok, log} = Agent.start_link(fn -> [] end)
      plan = [%{vnode_id: :vn_0, add: [:d@h], remove: [:a@h]}]

      for not_held <- [fn -> :error end, fn -> {:ok, 1, 0} end] do
        assert Rebalance.apply_plan(plan, recorder(log, :add), recorder(log, :remove), not_held, 1) ==
                 {:error, :not_leader}
      end

      assert calls(log) == []
    end

    test "refuses a plan computed under another token than the lease is held at now" do
      {:ok, log} = Agent.start_link(fn -> [] end)
      plan = [%{vnode_id: :vn_0, add: [:d@h], remove: [:a@h]}]

      # computed at fence 1; the lease was lost and taken back since, so another holder may have moved
      # members in between and the plan's removes would act on a membership that is gone
      reacquired = fn -> {:ok, 2, 8_000} end

      assert Rebalance.apply_plan(plan, recorder(log, :add), recorder(log, :remove), reacquired, 1) ==
               {:error, :not_leader}

      assert calls(log) == []
    end

    test "stops when the lease is lost mid-commit, before touching the next change" do
      {:ok, log} = Agent.start_link(fn -> [] end)
      # held for the start and the two steps of vn_0, lost from then on
      lease = lease_answering([{:ok, 1, 8_000}, {:ok, 1, 8_000}, {:ok, 1, 8_000}, :error])

      plan = [
        %{vnode_id: :vn_0, add: [:d@h], remove: [:a@h]},
        %{vnode_id: :vn_1, add: [:e@h], remove: [:b@h]}
      ]

      assert Rebalance.apply_plan(plan, recorder(log, :add), recorder(log, :remove), lease, 1) ==
               {:error, {[:vn_0], {:lost_lease, {:add, :vn_1, :e@h}}}}

      # vn_1 was never touched once the lease was lost
      refute Enum.any?(calls(log), fn {_op, vnode_id, _node} -> vnode_id == :vn_1 end)
    end

    test "a lease lost during a slow add stops the change before its remove" do
      {:ok, log} = Agent.start_link(fn -> [] end)
      {:ok, held?} = Agent.start_link(fn -> true end)
      lease = fn -> if Agent.get(held?, & &1), do: {:ok, 1, 8_000}, else: :error end

      # the add goes through, but the lease lapses while it runs
      add = fn vnode_id, node, budget ->
        :ok = recorder(log, :add).(vnode_id, node, budget)
        Agent.update(held?, fn _ -> false end)
        :ok
      end

      plan = [%{vnode_id: :vn_0, add: [:d@h], remove: [:a@h]}]

      assert Rebalance.apply_plan(plan, add, recorder(log, :remove), lease, 1) ==
               {:error, {[], {:lost_lease, {:remove, :vn_0, :a@h}}}}

      # nothing is undone: the vnode keeps the member it gained, and the remove waits for the next holder
      assert calls(log) == [{:add, :vn_0, :d@h}]
    end

    test "a lease re-acquired under a new fence does not let the run go on" do
      {:ok, log} = Agent.start_link(fn -> [] end)
      # lost and taken back in between: another holder may have acted in the gap
      lease = lease_answering([{:ok, 1, 8_000}, {:ok, 2, 8_000}])
      plan = [%{vnode_id: :vn_0, add: [:d@h], remove: []}]

      assert Rebalance.apply_plan(plan, recorder(log, :add), recorder(log, :remove), lease, 1) ==
               {:error, {[], {:lost_lease, {:add, :vn_0, :d@h}}}}

      assert calls(log) == []
    end

    test "an op that finds the budget spent inside it reports the lease lost at that step" do
      plan = [%{vnode_id: :vn_0, add: [:d@h], remove: [:a@h]}]
      add = fn _vnode_id, _node, _budget -> {:error, :lease_expired} end

      assert Rebalance.apply_plan(plan, add, fn _, _, _ -> flunk("must not remove") end, held(), 1) ==
               {:error, {[], {:lost_lease, {:add, :vn_0, :d@h}}}}
    end

    test "every op is handed the run's budget, which answers the time left under the starting fence" do
      test_pid = self()
      lease = lease_answering([{:ok, 3, 9_000}, {:ok, 3, 7_000}, {:ok, 3, 6_000}, {:ok, 4, 5_000}])

      add = fn :vn_0, :d@h, budget ->
        send(test_pid, {:budget_reads, budget.(), budget.()})
        :ok
      end

      plan = [%{vnode_id: :vn_0, add: [:d@h], remove: []}]
      assert Rebalance.apply_plan(plan, add, fn _, _, _ -> :ok end, lease, 3) == {:ok, [:vn_0]}
      assert_received {:budget_reads, {:ok, 6_000}, :expired}
    end
  end

  describe "the member operations it delegates to VnodeMember" do
    test "answer what VnodeMember answers" do
      budget = fn -> {:ok, 300} end

      assert Rebalance.no_budget() == {:ok, :infinity}
      assert Rebalance.request_timeout(budget, 5_000) == {:ok, 300}
      assert Rebalance.capped_budget(budget, System.monotonic_time(:millisecond) + 60_000).() == {:ok, 300}

      members_info = fn _server_id, _timeout -> {:error, :noproc} end
      assert Rebalance.member_roles([{:vn_0, :a@h}], budget, members_info: members_info) == {:error, :noproc}

      assert Rebalance.ra_add_member(:vn_0, :d@h, [:a@h], budget: fn -> :expired end) ==
               {:error, :lease_expired}

      assert Rebalance.ra_remove_member(:vn_0, :d@h, [:a@h], budget: fn -> :expired end) ==
               {:error, :lease_expired}

      ra = [uid_of: fn :vn_0 -> :undefined end]

      assert Rebalance.start_local_member(:resume_only, {:vn_0, :d@h}, nil, nil, [], 100, ra) ==
               {:error, :unregistered}
    end
  end

  describe "apply_repairs/4" do
    defp repairer(fails \\ %{}) do
      test_pid = self()

      fn vnode_id, node, _budget ->
        send(test_pid, {:repair, vnode_id, node})
        Map.get(fails, {vnode_id, node}, :ok)
      end
    end

    test "repairs every member in order, and a failure does not stop the others" do
      repairs = [{:vn_0, :a@h}, {:vn_1, :b@h}, {:vn_2, :c@h}]
      op = repairer(%{{:vn_1, :b@h} => {:error, {:not_counted, :b@h}}})

      assert Rebalance.apply_repairs(repairs, op, held(), 1) ==
               {:ok, %{repaired: [{:vn_0, :a@h}, {:vn_2, :c@h}], failed: [{:vn_1, :b@h, {:not_counted, :b@h}}]}}

      for {vnode_id, node} <- repairs, do: assert_received({:repair, ^vnode_id, ^node})
    end

    test "stops where the lease ran out, read before a repair or inside one" do
      lease = lease_answering([{:ok, 1, 8_000}, {:ok, 1, 8_000}, :error])
      repairs = [{:vn_0, :a@h}, {:vn_1, :b@h}]

      assert Rebalance.apply_repairs(repairs, repairer(), lease, 1) ==
               {:error, {:lost_lease, %{repaired: [{:vn_0, :a@h}], failed: []}}}

      refute_received {:repair, :vn_1, _}

      expired_inside = repairer(%{{:vn_0, :a@h} => {:error, :lease_expired}})

      assert Rebalance.apply_repairs(repairs, expired_inside, held(), 1) ==
               {:error, {:lost_lease, %{repaired: [], failed: []}}}
    end

    test "refuses to start without the lease at the fence given" do
      assert Rebalance.apply_repairs([{:vn_0, :a@h}], repairer(), fn -> {:ok, 2, 8_000} end, 1) == {:error, :not_leader}
      assert Rebalance.apply_repairs([{:vn_0, :a@h}], repairer(), fn -> :error end, 1) == {:error, :not_leader}
      refute_received {:repair, _, _}
    end
  end
end
