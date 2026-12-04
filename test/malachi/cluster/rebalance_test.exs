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

  describe "ra_add_member/4 (start before join)" do
    # Records every seam call in order, so a test can tell the start ran before the join, and that a failed
    # start never reached the join.
    defp adding(start_answer, join_answer, opts \\ []) do
      test_pid = self()

      erpc = fn node, module, fun, args, timeout ->
        send(test_pid, {:erpc, node, module, fun, args, timeout})
        start_answer.()
      end

      join = fn server_id, new_server, timeout ->
        send(test_pid, {:join, server_id, new_server, timeout})
        join_answer.()
      end

      Rebalance.ra_add_member(:vn_0, :d@h, [:a@h, :b@h], [erpc: erpc, join: join] ++ opts)
    end

    defp flush_seam_calls do
      receive do
        {:join, _, _, _} -> flush_seam_calls()
        {:erpc, _, _, _, _, _} -> flush_seam_calls()
      after
        0 -> :ok
      end
    end

    test "starts the member's server on its node, then announces it to the group" do
      assert adding(fn -> :ok end, fn -> {:ok, :joined, {:vn_0, :a@h}} end) == :ok

      # In this order, and once each: the start, then the join.
      assert {:messages, [start, join]} = Process.info(self(), :messages)

      assert start ==
               {:erpc, :d@h, :ra, :start_server,
                [
                  :default,
                  :vn_0,
                  {:vn_0, :d@h},
                  {:module, Malachi.Cluster.MetadataMachine, %{}},
                  [{:vn_0, :a@h}, {:vn_0, :b@h}]
                ], 10_000}

      assert join == {:join, {:vn_0, :a@h}, {:vn_0, :d@h}, 5_000}
    end

    test "a start that fails announces nothing, so the group's quorum is untouched" do
      assert adding(fn -> {:error, :system_not_started} end, fn -> flunk("must not join") end) ==
               {:error, :system_not_started}

      refute_received {:join, _server_id, _new_server, _timeout}
    end

    test "a start whose node cannot be reached, or that times out, is an error and announces nothing" do
      unreachable = fn -> :erlang.error({:erpc, :noconnection}) end
      timed_out = fn -> :erlang.error({:erpc, :timeout}) end
      exited = fn -> exit(:boom) end
      never = fn -> flunk("must not join") end

      assert adding(unreachable, never) == {:error, {:error, {:erpc, :noconnection}}}
      assert adding(timed_out, never) == {:error, {:error, {:erpc, :timeout}}}
      assert adding(exited, never) == {:error, {:exit, :boom}}
    end

    test "an already running server, bare or inside a supervisor start failure, goes on to the join" do
      pid = self()
      bare = {:error, {:already_started, pid}}
      nested = {:error, {:shutdown, {:failed_to_start_child, :vn_0, {:already_started, pid}}}}

      assert adding(fn -> bare end, fn -> {:ok, :joined, {:vn_0, :a@h}} end) == :ok
      assert_received {:join, _server_id, {:vn_0, :d@h}, _timeout}

      assert adding(fn -> nested end, fn -> {:ok, :joined, {:vn_0, :a@h}} end) == :ok
      assert_received {:join, _server_id, {:vn_0, :d@h}, _timeout}
    end

    test "a member the group already has counts as added" do
      assert adding(fn -> :ok end, fn -> {:error, :already_member} end) == :ok
    end

    test "a join that fails answers its error, with no seam called after the join" do
      # What is checked: the error comes back, and the start and the join are the only seam calls. That no
      # other cleanup runs on the started server rests on ra_add_member/4 having no such call, which this
      # test cannot see.
      assert adding(fn -> :ok end, fn -> {:error, :not_leader} end) == {:error, :not_leader}

      assert {:messages, [{:erpc, :d@h, :ra, :start_server, _, _}, {:join, {:vn_0, :a@h}, _, _}]} =
               Process.info(self(), :messages)
    end

    test "a join the member it was sent to could not take goes to the next member, as ra would" do
      for answer <- [
            {:timeout, {:vn_0, :a@h}},
            {:error, :noproc},
            {:error, :nodedown},
            {:error, :shutdown},
            {:error, :system_not_started}
          ] do
        {:ok, answers} = Agent.start_link(fn -> [answer, {:ok, :joined, {:vn_0, :b@h}}] end)
        join = fn -> Agent.get_and_update(answers, fn [next | rest] -> {next, rest} end) end

        assert adding(fn -> :ok end, join) == :ok

        assert {:messages, [_start, {:join, {:vn_0, :a@h}, _, _}, {:join, {:vn_0, :b@h}, _, _}]} =
                 Process.info(self(), :messages)

        flush_seam_calls()
      end
    end

    test "a join no member could take answers the last member's error" do
      assert adding(fn -> :ok end, fn -> {:error, :noproc} end) == {:error, :noproc}
      flush_seam_calls()
      assert adding(fn -> :ok end, fn -> {:timeout, {:vn_0, :b@h}} end) == {:error, :timeout}
    end

    test "a join refused while an earlier membership change settles is retried until it is let through" do
      {:ok, refusals} = Agent.start_link(fn -> 2 end)

      join = fn ->
        case Agent.get_and_update(refusals, &{&1, &1 - 1}) do
          0 -> {:ok, :joined, {:vn_0, :a@h}}
          _left -> {:error, :cluster_change_not_permitted}
        end
      end

      assert adding(fn -> :ok end, join) == :ok
      assert Agent.get(refusals, & &1) == -1
    end

    test "the bound on the remote start reaches the erpc" do
      assert adding(fn -> :ok end, fn -> {:ok, :joined, {:vn_0, :a@h}} end, start_timeout_ms: 250) == :ok
      assert_received {:erpc, :d@h, :ra, :start_server, _args, 250}
    end

    test "the start and the join are each bounded by the budget when it is shorter than their own bound" do
      budget = fn -> {:ok, 1_200} end
      assert adding(fn -> :ok end, fn -> {:ok, :joined, {:vn_0, :a@h}} end, budget: budget) == :ok
      assert_received {:erpc, :d@h, :ra, :start_server, _args, 1_200}
      assert_received {:join, {:vn_0, :a@h}, {:vn_0, :d@h}, 1_200}

      # and never by more than their own
      assert adding(fn -> :ok end, fn -> {:ok, :joined, {:vn_0, :a@h}} end, budget: fn -> {:ok, 60_000} end) == :ok
      assert_received {:erpc, :d@h, :ra, :start_server, _args, 10_000}
      assert_received {:join, {:vn_0, :a@h}, {:vn_0, :d@h}, 5_000}
    end

    test "a spent budget starts nothing" do
      assert adding(fn -> flunk("must not start") end, fn -> flunk("must not join") end, budget: fn -> :expired end) ==
               {:error, :lease_expired}
    end

    test "a start that outlives the budget announces nothing" do
      # the start itself takes the rest of the lease
      {:ok, budget} = Agent.start_link(fn -> {:ok, 500} end)

      start = fn ->
        Agent.update(budget, fn _ -> :expired end)
        :ok
      end

      assert adding(start, fn -> flunk("must not join") end, budget: fn -> Agent.get(budget, & &1) end) ==
               {:error, :lease_expired}
    end

    test "a join is not sent to the next member once the budget has run out" do
      {:ok, budget} = Agent.start_link(fn -> {:ok, 5_000} end)

      # the first member times out, and with it the rest of the lease
      join = fn ->
        Agent.update(budget, fn _ -> :expired end)
        {:timeout, {:vn_0, :a@h}}
      end

      assert adding(fn -> :ok end, join, budget: fn -> Agent.get(budget, & &1) end) == {:error, :lease_expired}

      assert {:messages, [_start, {:join, {:vn_0, :a@h}, _, _}]} = Process.info(self(), :messages)
    end

    test "a join refused while an earlier change settles is not retried past the budget" do
      {:ok, budget} = Agent.start_link(fn -> {:ok, 5_000} end)

      join = fn ->
        Agent.update(budget, fn _ -> :expired end)
        {:error, :cluster_change_not_permitted}
      end

      assert adding(fn -> :ok end, join, budget: fn -> Agent.get(budget, & &1) end) == {:error, :lease_expired}
      assert {:messages, [_start, {:join, _, _, _}]} = Process.info(self(), :messages)
    end

    test "a join refused while an earlier change settles is retried for at most five seconds" do
      {:ok, attempts} = Agent.start_link(fn -> 0 end)

      refused = fn ->
        Agent.update(attempts, &(&1 + 1))
        {:error, :cluster_change_not_permitted}
      end

      assert adding(fn -> :ok end, refused) == {:error, :cluster_change_not_permitted}
      # the first send, then one retry every 100 ms over the five seconds
      assert Agent.get(attempts, & &1) == 51
    end

    test "a vnode with no members to ask answers an error rather than crashing" do
      erpc = fn _node, _module, _fun, _args, _timeout -> :ok end
      join = fn _server_id, _new_server, _timeout -> flunk("no member to send to") end
      assert Rebalance.ra_add_member(:vn_0, :d@h, [], erpc: erpc, join: join) == {:error, :no_members}
    end
  end

  describe "ra_remove_member/4 (what the leave-and-delete answers)" do
    # ra deletes a member only once its leave has committed, through rpcs to the member's node; the leave
    # itself never answers a badrpc nor exits. So everything below that can come only from the delete means
    # the group has already let the member go.
    defp removing(answer, stop \\ fn _system, _server -> flunk("must not stop here") end) do
      test_pid = self()

      leave = fn :default, server_id, {:vn_0, :b@h}, timeout ->
        send(test_pid, {:leave, server_id, timeout})
        answer.()
      end

      Rebalance.ra_remove_member(:vn_0, :b@h, [:a@h, :b@h], leave: leave, stop: stop)
    end

    test "the leave committed and the member is gone" do
      assert removing(fn -> :ok end) == :ok
    end

    test "the leave committed and the member's node was down for the delete, as when a dead node's replica is replaced" do
      assert removing(fn -> {:error, {:badrpc, :nodedown}} end) == :ok
      assert removing(fn -> {:badrpc, :nodedown} end) == :ok
      assert removing(fn -> {:error, :system_not_started} end) == :ok
      assert removing(fn -> {:error, :not_found} end) == :ok
    end

    test "the leave committed and the member's node went away in the middle of the delete" do
      assert removing(fn -> exit({{:nodedown, :b@h}, {:gen_server, :call, [:sup, :terminate]}}) end) == :ok
    end

    test "a member the group no longer has is stopped, never deleted" do
      # Within one call, the leave ra retried after a timeout commits and is heard as not_member, and ra
      # deleted nothing: the member would keep running. But not_member comes from whichever server believes
      # it leads, and ra has no check-quorum, so an isolated old leader answers it from an old membership.
      # Stopping is what is safe either way: a member its group still counts is resumed by its own node.
      test_pid = self()

      stop = fn :default, server ->
        send(test_pid, {:stopped, server})
        :ok
      end

      assert removing(fn -> {:error, :not_member} end, stop) == :ok
      assert_received {:stopped, {:vn_0, :b@h}}
    end

    test "a member the group no longer has counts as removed even when its node cannot be reached" do
      assert removing(fn -> {:error, :not_member} end, fn _system, _server -> {:error, :nodedown} end) == :ok
      assert removing(fn -> {:error, :not_member} end, fn _system, _server -> exit(:nodedown) end) == :ok
    end

    test "a leave that did not commit is an error, and nothing is deleted" do
      assert removing(fn -> :timeout end) == {:error, :timeout}
      assert removing(fn -> {:error, :noproc} end) == {:error, :noproc}
      assert removing(fn -> {:error, :nodedown} end) == {:error, :nodedown}
    end

    test "a leave the member it was sent to could not take goes to the next member" do
      for answer <- [:timeout, {:error, :noproc}, {:error, :nodedown}, {:error, :shutdown}] do
        {:ok, answers} = Agent.start_link(fn -> [answer, :ok] end)
        assert removing(fn -> Agent.get_and_update(answers, fn [next | rest] -> {next, rest} end) end) == :ok
        assert_received {:leave, {:vn_0, :a@h}, 5_000}
        assert_received {:leave, {:vn_0, :b@h}, 5_000}
      end
    end

    test "a leave answered system_not_started is not sent again, since the delete alone may have answered it" do
      assert removing(fn -> {:error, :system_not_started} end) == :ok
      assert_received {:leave, {:vn_0, :a@h}, _timeout}
      refute_received {:leave, {:vn_0, :b@h}, _timeout}
    end

    test "a leave is bounded by the budget and not sent once it has run out" do
      leave = fn :default, server_id, _target, timeout ->
        send(self(), {:leave, server_id, timeout})
        :ok
      end

      opts = [leave: leave, stop: fn _, _ -> flunk("must not stop") end]

      assert Rebalance.ra_remove_member(:vn_0, :b@h, [:a@h, :b@h], [budget: fn -> {:ok, 700} end] ++ opts) == :ok
      assert_received {:leave, {:vn_0, :a@h}, 700}

      assert Rebalance.ra_remove_member(:vn_0, :b@h, [:a@h, :b@h], [budget: fn -> :expired end] ++ opts) ==
               {:error, :lease_expired}

      refute_received {:leave, _, _}
    end
  end
end
