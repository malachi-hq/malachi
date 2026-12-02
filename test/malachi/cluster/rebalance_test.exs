defmodule Malachi.Cluster.RebalanceTest do
  use ExUnit.Case, async: true

  alias Malachi.Cluster.Rebalance

  # A recording seam: each call appends {op, vnode_id, node} to the agent and returns the programmed
  # result for that node (default :ok). `fails` maps a node to {:error, reason}.
  defp recorder(agent, op, fails \\ %{}) do
    fn vnode_id, node ->
      Agent.update(agent, &[{op, vnode_id, node} | &1])
      Map.get(fails, node, :ok)
    end
  end

  defp calls(agent), do: agent |> Agent.get(& &1) |> Enum.reverse()

  describe "apply_change/3" do
    test "adds every joining member before removing any leaving one" do
      {:ok, log} = Agent.start_link(fn -> [] end)
      change = %{vnode_id: :vn_0, add: [:d@h, :e@h], remove: [:a@h, :b@h]}

      assert Rebalance.apply_change(change, recorder(log, :add), recorder(log, :remove)) == :ok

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

      assert Rebalance.apply_change(change, add, recorder(log, :remove)) ==
               {:error, {:add, :vn_0, :d@h, :boom}}

      # the remove was never attempted
      assert calls(log) == [{:add, :vn_0, :d@h}]
    end

    test "a failing remove is reported after the adds succeeded" do
      {:ok, log} = Agent.start_link(fn -> [] end)
      change = %{vnode_id: :vn_0, add: [:d@h], remove: [:a@h]}
      remove = recorder(log, :remove, %{a@h: {:error, :nope}})

      assert Rebalance.apply_change(change, recorder(log, :add), remove) ==
               {:error, {:remove, :vn_0, :a@h, :nope}}

      assert calls(log) == [{:add, :vn_0, :d@h}, {:remove, :vn_0, :a@h}]
    end

    test "idempotent seams (already-present add / already-gone remove return :ok) yield :ok" do
      {:ok, log} = Agent.start_link(fn -> [] end)
      change = %{vnode_id: :vn_0, add: [:d@h], remove: [:a@h]}
      assert Rebalance.apply_change(change, recorder(log, :add), recorder(log, :remove)) == :ok
    end
  end

  describe "apply_plan/4" do
    test "applies every change and returns the applied vnode ids in order" do
      {:ok, log} = Agent.start_link(fn -> [] end)

      plan = [
        %{vnode_id: :vn_0, add: [:d@h], remove: [:a@h]},
        %{vnode_id: :vn_1, add: [:e@h], remove: [:b@h]}
      ]

      assert Rebalance.apply_plan(plan, recorder(log, :add), recorder(log, :remove)) ==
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

      assert Rebalance.apply_plan(plan, add, recorder(log, :remove)) ==
               {:error, {[:vn_0], {:add, :vn_1, :e@h, :boom}}}

      # vn_2 was never touched
      refute Enum.any?(calls(log), fn {_op, vnode_id, _node} -> vnode_id == :vn_2 end)
    end

    test "stops when leadership is lost mid-commit, before touching the next change" do
      {:ok, log} = Agent.start_link(fn -> [] end)
      # leader on the first check, not on the second
      {:ok, leader_calls} = Agent.start_link(fn -> 0 end)

      leader? = fn ->
        n = Agent.get_and_update(leader_calls, &{&1, &1 + 1})
        n < 1
      end

      plan = [
        %{vnode_id: :vn_0, add: [:d@h], remove: [:a@h]},
        %{vnode_id: :vn_1, add: [:e@h], remove: [:b@h]}
      ]

      assert Rebalance.apply_plan(plan, recorder(log, :add), recorder(log, :remove), leader?) ==
               {:error, {[:vn_0], :lost_leadership}}

      # vn_1 was never touched once leadership was lost
      refute Enum.any?(calls(log), fn {_op, vnode_id, _node} -> vnode_id == :vn_1 end)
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

      join = fn server_ids, new_server ->
        send(test_pid, {:join, server_ids, new_server})
        join_answer.()
      end

      Rebalance.ra_add_member(:vn_0, :d@h, [:a@h, :b@h], [erpc: erpc, join: join] ++ opts)
    end

    defp flush_seam_calls do
      receive do
        {:join, _, _} -> flush_seam_calls()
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

      assert join == {:join, [{:vn_0, :a@h}, {:vn_0, :b@h}], {:vn_0, :d@h}}
    end

    test "a start that fails announces nothing, so the group's quorum is untouched" do
      assert adding(fn -> {:error, :system_not_started} end, fn -> flunk("must not join") end) ==
               {:error, :system_not_started}

      refute_received {:join, _server_ids, _new_server}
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
      assert_received {:join, _server_ids, {:vn_0, :d@h}}

      assert adding(fn -> nested end, fn -> {:ok, :joined, {:vn_0, :a@h}} end) == :ok
      assert_received {:join, _server_ids, {:vn_0, :d@h}}
    end

    test "a member the group already has counts as added" do
      assert adding(fn -> :ok end, fn -> {:error, :already_member} end) == :ok
    end

    test "a join that fails answers its error, with no seam called after the join" do
      # What is checked: the error comes back, and the start and the join are the only seam calls. That no
      # other cleanup runs on the started server rests on ra_add_member/4 having no such call, which this
      # test cannot see.
      assert adding(fn -> :ok end, fn -> {:error, :noproc} end) == {:error, :noproc}
      assert {:messages, [{:erpc, :d@h, :ra, :start_server, _, _}, {:join, _, _}]} = Process.info(self(), :messages)
      flush_seam_calls()

      assert adding(fn -> :ok end, fn -> {:timeout, {:vn_0, :a@h}} end) == {:error, :timeout}
      assert {:messages, [{:erpc, :d@h, :ra, :start_server, _, _}, {:join, _, _}]} = Process.info(self(), :messages)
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
  end

  describe "ra_remove_member/4 (what the leave-and-delete answers)" do
    # ra deletes a member only once its leave has committed, through rpcs to the member's node; the leave
    # itself never answers a badrpc nor exits. So everything below that can come only from the delete means
    # the group has already let the member go.
    defp removing(answer, stop \\ fn _system, _server -> flunk("must not stop here") end) do
      leave = fn :default, [{:vn_0, :a@h}, {:vn_0, :b@h}], {:vn_0, :b@h} -> answer.() end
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
  end
end
