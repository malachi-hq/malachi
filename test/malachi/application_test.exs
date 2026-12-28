defmodule Malachi.ApplicationTest do
  use ExUnit.Case, async: true

  alias Malachi.Application, as: App
  alias Malachi.BrokerServer
  alias Malachi.Cluster.Advertised
  alias Malachi.Cluster.Capabilities
  alias Malachi.Cluster.MemberIncarnation
  alias Malachi.Cluster.Rebalance
  alias Malachi.Cluster.ReplicaIdentity
  alias Malachi.Cluster.ServingRole
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Storage.FormatMarker
  alias Malachi.Test.PollingHelper
  alias Malachi.Test.TmpDir

  doctest Malachi.Application, only: [serving_leader: 1]

  describe "metadata_cluster_opts/2" do
    test "no cluster configured yields no metadata options (single-node in-memory default)" do
      assert App.metadata_cluster_opts(nil, [:"a@127.0.0.1"]) == []
    end

    test "a configured cluster yields the ra-backed control-plane options" do
      opts = App.metadata_cluster_opts(:log_meta, [:"a@127.0.0.1", :"b@127.0.0.1"])

      assert Keyword.fetch!(opts, :metadata_cluster) == :log_meta
      assert Keyword.fetch!(opts, :metadata_nodes) == [:"a@127.0.0.1", :"b@127.0.0.1"]
    end
  end

  describe "sharded_vnodes/2" do
    test "names vnodes from the base and spreads distinct tokens evenly over the 32-bit ring" do
      vnodes = App.sharded_vnodes(:log_meta, 4)
      ring_size = Integer.pow(2, 32)

      assert vnodes == [
               {:log_meta_vn_0, 0},
               {:log_meta_vn_1, div(ring_size, 4)},
               {:log_meta_vn_2, div(ring_size, 2)},
               {:log_meta_vn_3, div(3 * ring_size, 4)}
             ]

      # tokens are distinct and in range (the ring rejects duplicates / out-of-range placement)
      tokens = Enum.map(vnodes, &elem(&1, 1))
      assert length(Enum.uniq(tokens)) == 4
      assert Enum.all?(tokens, &(&1 >= 0 and &1 < ring_size))
    end

    test "a single vnode sits at token 0" do
      assert App.sharded_vnodes(:log_meta, 1) == [{:log_meta_vn_0, 0}]
    end
  end

  describe "place_vnodes/3" do
    test "assigns each vnode replication_factor nodes by HRW, carrying the token" do
      vnodes = App.sharded_vnodes(:log_meta, 4)
      nodes = [:a@h, :b@h, :c@h, :d@h, :e@h]

      placed = App.place_vnodes(vnodes, nodes, 3)

      # every vnode keeps its {id, token} and gains exactly 3 distinct nodes drawn from the set
      assert length(placed) == 4

      for {{vnode_id, token}, {p_id, p_token, chosen}} <- Enum.zip(vnodes, placed) do
        assert {p_id, p_token} == {vnode_id, token}
        assert length(chosen) == 3
        assert length(Enum.uniq(chosen)) == 3
        assert Enum.all?(chosen, &(&1 in nodes))
      end

      # HRW spreads the vnodes' primaries rather than piling them on one node
      primaries = Enum.map(placed, fn {_id, _token, [primary | _]} -> primary end)
      assert length(Enum.uniq(primaries)) > 1, "expected vnode primaries to spread across nodes"
    end

    test "is deterministic: the same inputs yield the same placement" do
      vnodes = App.sharded_vnodes(:log_meta, 3)
      nodes = [:a@h, :b@h, :c@h]
      assert App.place_vnodes(vnodes, nodes, 2) == App.place_vnodes(vnodes, nodes, 2)
    end

    test "clamps the replica count to the number of nodes" do
      vnodes = App.sharded_vnodes(:log_meta, 2)
      nodes = [:a@h, :b@h]

      for {_id, _token, chosen} <- App.place_vnodes(vnodes, nodes, 3) do
        assert Enum.sort(chosen) == [:a@h, :b@h]
      end
    end

    test "with a topology, each vnode's replicas land in distinct racks" do
      vnodes = App.sharded_vnodes(:log_meta, 6)
      nodes = [:a1@h, :a2@h, :b1@h, :b2@h]

      attrs = %{
        :a1@h => %{"rack" => "a"},
        :a2@h => %{"rack" => "a"},
        :b1@h => %{"rack" => "b"},
        :b2@h => %{"rack" => "b"}
      }

      placed = App.place_vnodes(vnodes, nodes, 2, spread: {"rack", attrs})

      # every vnode's 2 replicas span both racks: a whole rack can fail without losing a majority
      for {_id, _token, chosen} <- placed do
        racks = Enum.map(chosen, fn n -> attrs[n]["rack"] end)
        assert Enum.sort(racks) == ["a", "b"]
      end

      # still deterministic
      assert App.place_vnodes(vnodes, nodes, 2, spread: {"rack", attrs}) == placed
    end

    test "with :max_skew, balances vnode replicas across nodes" do
      vnodes = App.sharded_vnodes(:log_meta, 9)
      nodes = [:a@h, :b@h, :c@h]

      placed = App.place_vnodes(vnodes, nodes, 1, max_skew: 1)

      assert length(placed) == 9
      for {_id, _token, chosen} <- placed, do: assert(length(chosen) == 1)

      # evenly spread (3/3/3) instead of HRW's lopsided split, and each vnode keeps its {id, token}
      loads = placed |> Enum.flat_map(fn {_id, _token, ns} -> ns end) |> Enum.frequencies() |> Map.values()
      assert Enum.max(loads) - Enum.min(loads) <= 1

      for {{vnode_id, token}, {p_id, p_token, _ns}} <- Enum.zip(vnodes, placed) do
        assert {p_id, p_token} == {vnode_id, token}
      end
    end
  end

  describe "desired_placement/5" do
    test "places every vnode over the given live nodes, deterministically" do
      nodes = [:a@h, :b@h, :c@h]
      placement = App.desired_placement(:log_meta, 6, nodes, 2)

      assert placement == App.desired_placement(:log_meta, 6, nodes, 2)
      assert length(placement) == 6

      for {_id, _token, chosen} <- placement do
        assert length(chosen) == 2
        assert Enum.all?(chosen, &(&1 in nodes))
      end
    end

    test "adding a node re-places only vnodes that adopt it (minimal movement)" do
      before = App.desired_placement(:log_meta, 12, [:a@h, :b@h, :c@h], 2)
      after_join = App.desired_placement(:log_meta, 12, [:a@h, :b@h, :c@h, :d@h], 2)

      # a vnode's replica set changes only if it took on the new node; everything else stays put
      for {{id, _t, ns_before}, {id, _t2, ns_after}} <- Enum.zip(before, after_join),
          ns_after != ns_before do
        assert :d@h in ns_after
      end

      # and the join is not a no-op: some vnode actually adopts the new node
      assert Enum.any?(after_join, fn {_id, _t, ns} -> :d@h in ns end)
    end

    test "removing a node re-places only vnodes that held it (minimal movement)" do
      before = App.desired_placement(:log_meta, 12, [:a@h, :b@h, :c@h, :d@h], 2)
      after_leave = App.desired_placement(:log_meta, 12, [:a@h, :b@h, :c@h], 2)

      for {{id, _t, ns_before}, {id, _t2, ns_after}} <- Enum.zip(before, after_leave),
          ns_after != ns_before do
        assert :d@h in ns_before
      end

      # the departed node no longer appears anywhere
      refute Enum.any?(after_leave, fn {_id, _t, ns} -> :d@h in ns end)
    end

    test "clamps replicas to the number of live nodes" do
      for {_id, _token, chosen} <- App.desired_placement(:log_meta, 4, [:a@h, :b@h], 3) do
        assert Enum.sort(chosen) == [:a@h, :b@h]
      end
    end
  end

  # Every node a voter of the group's initial membership (no uid), the roles a placement starts from.
  defp voters(nodes), do: Map.new(nodes, &{&1, %{membership: :voter, uid: nil}})

  defp as_roles(placement), do: Enum.map(placement, fn {vnode_id, token, nodes} -> {vnode_id, token, voters(nodes)} end)

  describe "rebalance_plan/2" do
    test "is empty when the current placement already matches the desired one" do
      placement = [{:vn_0, 0, [:a@h, :b@h]}, {:vn_1, 1, [:b@h, :c@h]}]
      assert App.rebalance_plan(as_roles(placement), placement) == []
    end

    test "yields add/remove per changed vnode and omits unchanged ones" do
      current = as_roles([{:vn_0, 0, [:a@h, :b@h]}, {:vn_1, 1, [:b@h, :c@h]}])
      desired = [{:vn_0, 0, [:a@h, :d@h]}, {:vn_1, 1, [:b@h, :c@h]}]

      assert App.rebalance_plan(current, desired) ==
               [%{vnode_id: :vn_0, add: [:d@h], remove: [:b@h]}]
    end

    test "a desired member that is only promotable is still added, so its add waits for the promotion" do
      roles = %{a@h: %{membership: :voter, uid: nil}, d@h: %{membership: :promotable, uid: "D1"}}

      assert App.rebalance_plan([{:vn_0, 0, roles}], [{:vn_0, 0, [:a@h, :d@h]}]) ==
               [%{vnode_id: :vn_0, add: [:d@h], remove: []}]
    end

    test "a promotable member that is not desired is removed, and nothing waits on it" do
      roles = %{
        a@h: %{membership: :voter, uid: nil},
        b@h: %{membership: :voter, uid: nil},
        d@h: %{membership: :promotable, uid: "D1"}
      }

      assert App.rebalance_plan([{:vn_0, 0, roles}], [{:vn_0, 0, [:a@h, :b@h]}]) ==
               [%{vnode_id: :vn_0, add: [], remove: [:d@h]}]
    end

    test "removes in node order, whatever the order of the roles read" do
      roles = voters([:c@h, :a@h, :b@h])

      assert App.rebalance_plan([{:vn_0, 0, roles}], [{:vn_0, 0, [:d@h]}]) ==
               [%{vnode_id: :vn_0, add: [:d@h], remove: [:a@h, :b@h, :c@h]}]
    end

    test "never plans for a vnode with a member whose role is unknown" do
      roles = Map.put(voters([:a@h]), :b@h, %{membership: :unknown, uid: nil})
      assert App.rebalance_plan([{:vn_0, 0, roles}], [{:vn_0, 0, [:a@h, :c@h]}]) == []
    end

    test "vnodes waiting only on promotions go last, each group in the desired order" do
      waiting = %{a@h: %{membership: :voter, uid: nil}, d@h: %{membership: :promotable, uid: "D1"}}

      current = [
        {:vn_0, 0, waiting},
        {:vn_1, 1, voters([:a@h])},
        {:vn_2, 2, waiting},
        {:vn_3, 3, voters([:a@h])}
      ]

      desired = for {vnode_id, token, _roles} <- current, do: {vnode_id, token, [:a@h, :d@h]}

      assert App.rebalance_plan(current, desired) |> Enum.map(& &1.vnode_id) == [:vn_1, :vn_3, :vn_0, :vn_2]
    end

    test "a vnode adding a promotable member and a new one is not counted as only waiting" do
      roles = %{a@h: %{membership: :voter, uid: nil}, d@h: %{membership: :promotable, uid: "D1"}}
      current = [{:vn_0, 0, roles}, {:vn_1, 1, voters([:a@h])}]
      desired = [{:vn_0, 0, [:a@h, :d@h, :e@h]}, {:vn_1, 1, [:a@h, :e@h]}]

      assert App.rebalance_plan(current, desired) |> Enum.map(& &1.vnode_id) == [:vn_0, :vn_1]
    end

    test "a join keeps every vnode's replica count constant (add and remove balance, so add-before-remove never drops below quorum)" do
      current = App.desired_placement(:log_meta, 12, [:a@h, :b@h, :c@h], 2)
      desired = App.desired_placement(:log_meta, 12, [:a@h, :b@h, :c@h, :d@h], 2)
      plan = App.rebalance_plan(as_roles(current), desired)

      refute plan == []
      for %{add: add, remove: remove} <- plan, do: assert(length(add) == length(remove))
    end

    test "a leave plans to add the same node it removes for exactly the vnodes that held the departed node" do
      current = App.desired_placement(:log_meta, 12, [:a@h, :b@h, :c@h, :d@h], 2)
      desired = App.desired_placement(:log_meta, 12, [:a@h, :b@h, :c@h], 2)
      plan = App.rebalance_plan(as_roles(current), desired)

      # every planned vnode is one that held the departed node
      for %{remove: remove} <- plan, do: assert(:d@h in remove)
      # and no planned change re-adds the departed node
      for %{add: add} <- plan, do: refute(:d@h in add)

      changed_ids = Enum.map(plan, & &1.vnode_id)
      assert changed_ids == Enum.uniq(changed_ids)
    end
  end

  describe "readable_placement/3" do
    test "reads each vnode's current roles, omitting ones that cannot be read" do
      configs = [{:vn_0, 0}, {:vn_1, 1}, {:vn_2, 2}]

      members_of = fn
        :vn_0 -> {:ok, voters([:a@h, :b@h])}
        :vn_1 -> {:error, :noproc}
        :vn_2 -> {:ok, voters([:b@h, :c@h])}
      end

      # vn_1 is unreachable, so it is left out of the current placement
      assert App.readable_placement(configs, members_of) ==
               [{:vn_0, 0, voters([:a@h, :b@h])}, {:vn_2, 2, voters([:b@h, :c@h])}]
    end

    test "omits a vnode with an unknown role, and reports every such vnode once, in one call" do
      test_pid = self()
      unknown = Map.put(voters([:a@h]), :b@h, %{membership: :unknown, uid: nil})

      members_of = fn
        :vn_0 -> {:ok, unknown}
        :vn_1 -> {:ok, voters([:a@h])}
        :vn_2 -> {:ok, unknown}
      end

      on_unknown = fn vnode_ids -> send(test_pid, {:unknown, vnode_ids}) end

      assert App.readable_placement([{:vn_0, 0}, {:vn_1, 1}, {:vn_2, 2}], members_of, on_unknown) ==
               [{:vn_1, 1, voters([:a@h])}]

      assert_received {:unknown, [:vn_0, :vn_2]}
      refute_received {:unknown, _}
    end

    test "reports nothing when every role is known" do
      on_unknown = fn _vnode_ids -> flunk("nothing to report") end
      assert App.readable_placement([{:vn_0, 0}], fn _ -> {:ok, voters([:a@h])} end, on_unknown) != []
    end
  end

  describe "alive_first/2" do
    test "puts the live nodes first, each group keeping its order" do
      assert App.alive_first([:a@h, :b@h, :c@h, :d@h], [:d@h, :b@h]) == [:b@h, :d@h, :a@h, :c@h]
    end

    test "keeps the order when every node, or none, is alive" do
      assert App.alive_first([:b@h, :a@h], [:a@h, :b@h]) == [:b@h, :a@h]
      assert App.alive_first([:b@h, :a@h], []) == [:b@h, :a@h]
      assert App.alive_first([], [:a@h]) == []
    end
  end

  describe "rebalance_member_op/4" do
    # A role read through `Rebalance.member_roles/3`, whose every ask is reported to the test and answered
    # from `answers` (entry node => the group's members as voters, or an error).
    defp role_read(answers) do
      test_pid = self()

      members_info = fn {vnode_id, entry} = server_id, timeout ->
        send(test_pid, {:members_asked, vnode_id, entry, timeout})

        case Map.get(answers, entry, {:error, :noproc}) do
          {:ok, nodes} -> {:ok, leader_info(vnode_id, entry, nodes), server_id}
          error -> error
        end
      end

      fn server_ids, budget -> Rebalance.member_roles(server_ids, budget, members_info: members_info) end
    end

    # The shape of a leader's `members_info` answer: its own entry carries `status`.
    defp leader_info(vnode_id, leader, nodes) do
      Map.new(nodes, fn node ->
        peer = %{voter_status: %{membership: :voter}, next_index: 1}
        {{vnode_id, node}, if(node == leader, do: Map.put(peer, :status, :normal), else: peer)}
      end)
    end

    defp recording_op do
      test_pid = self()

      fn vnode_id, node, members, opts ->
        send(test_pid, {:op, vnode_id, node, members, opts})
        :ok
      end
    end

    defp nobody_alive, do: fn -> [] end

    test "reads the roles through the first entry node that answers, then runs the op with the step's budget and those roles" do
      budget = fn -> {:ok, 8_000} end
      read = role_read(%{b@h: {:ok, [:a@h, :b@h, :c@h]}})
      op = App.rebalance_member_op([:a@h, :b@h], recording_op(), read, nobody_alive())

      assert op.(:vn_0, :d@h, budget) == :ok
      assert_received {:members_asked, :vn_0, :a@h, 5_000}
      assert_received {:members_asked, :vn_0, :b@h, 5_000}
      roles = voters([:a@h, :b@h, :c@h])
      # b answered as the group's leader, so it leads the members the op asks
      assert_received {:op, :vn_0, :d@h, [:b@h, :a@h, :c@h], [budget: ^budget, roles: ^roles]}
    end

    test "asks the live entry nodes first, and hands the op the live members first" do
      read = role_read(%{c@h: {:ok, [:a@h, :b@h, :c@h]}})
      op = App.rebalance_member_op([:a@h, :b@h, :c@h], recording_op(), read, fn -> [:c@h, :b@h] end)

      assert op.(:vn_0, :d@h, fn -> {:ok, 8_000} end) == :ok
      # the live entry nodes are asked first, in their order in `nodes`: b (no answer), then c
      assert_received {:members_asked, :vn_0, :b@h, _}
      assert_received {:members_asked, :vn_0, :c@h, _}
      refute_received {:members_asked, :vn_0, :a@h, _}
      # c, the leader that answered, first; then the live members, then the others
      assert_received {:op, :vn_0, :d@h, [:c@h, :b@h, :a@h], _opts}
    end

    test "hands the op the leader that answered the read first, whatever its name sorts as" do
      read = fn _ids, _budget -> {:ok, voters([:a@h, :b@h, :z@h]), {:vn_0, :z@h}} end
      op = App.rebalance_member_op([:a@h], recording_op(), read, fn -> [:a@h, :b@h, :z@h] end)

      assert op.(:vn_0, :d@h, fn -> {:ok, 8_000} end) == :ok
      assert_received {:op, :vn_0, :d@h, [:z@h, :a@h, :b@h], _opts}
    end

    test "a membership server that does not answer only costs the order" do
      read = role_read(%{a@h: {:ok, [:a@h, :b@h]}})
      silent = fn -> exit({:timeout, {GenServer, :call, [Malachi.LogMembership, :alive_members, 5_000]}}) end
      op = App.rebalance_member_op([:a@h, :b@h], recording_op(), read, silent)

      assert op.(:vn_0, :d@h, fn -> {:ok, 8_000} end) == :ok
      assert_received {:op, :vn_0, :d@h, [:a@h, :b@h], _opts}
    end

    test "bounds each role read by what remains of the budget" do
      op = App.rebalance_member_op([:a@h], recording_op(), role_read(%{a@h: {:ok, [:a@h]}}), nobody_alive())

      assert op.(:vn_0, :d@h, fn -> {:ok, 1_300} end) == :ok
      assert_received {:members_asked, :vn_0, :a@h, 1_300}
    end

    test "a spent budget reads nothing and runs nothing" do
      op = App.rebalance_member_op([:a@h, :b@h], recording_op(), role_read(%{a@h: {:ok, [:a@h]}}), nobody_alive())

      assert op.(:vn_0, :d@h, fn -> :expired end) == {:error, :lease_expired}
      refute_received {:members_asked, _, _, _}
      refute_received {:op, _, _, _, _}
    end

    test "a budget that runs out during the reads stops asking and answers it as the lease lost" do
      {:ok, budget_left} = Agent.start_link(fn -> {:ok, 5_000} end)
      test_pid = self()

      # the first entry node takes the rest of the lease and does not answer
      members_info = fn {_vnode_id, entry}, _timeout ->
        send(test_pid, {:members_asked, entry})
        Agent.update(budget_left, fn _ -> :expired end)
        {:error, :noproc}
      end

      read = fn ids, budget -> Rebalance.member_roles(ids, budget, members_info: members_info) end
      op = App.rebalance_member_op([:a@h, :b@h], recording_op(), read, nobody_alive())

      assert op.(:vn_0, :d@h, fn -> Agent.get(budget_left, & &1) end) == {:error, :lease_expired}
      assert_received {:members_asked, :a@h}
      refute_received {:members_asked, :b@h}
      refute_received {:op, _, _, _, _}
    end

    test "no entry node answering within the budget is unreachable, not the lease lost" do
      op = App.rebalance_member_op([:a@h, :b@h], recording_op(), role_read(%{}), nobody_alive())

      assert op.(:vn_0, :d@h, fn -> {:ok, 8_000} end) == {:error, :unreachable}
      refute_received {:op, _, _, _, _}
    end

    test "the budget reaches the real ra ops, which send nothing once it has expired" do
      read = role_read(%{a@h: {:ok, [:a@h, :b@h]}})

      # a budget that holds for the role read and is spent by the time the op reads it
      spent_after_read = fn ->
        {:ok, reads} = Agent.start_link(fn -> [{:ok, 8_000}, :expired] end)

        fn ->
          Agent.get_and_update(reads, fn
            [last] -> {last, [last]}
            [next | rest] -> {next, rest}
          end)
        end
      end

      add = App.rebalance_member_op([:a@h], &Rebalance.ra_add_member/4, read, nobody_alive())
      assert add.(:vn_0, :d@h, spent_after_read.()) == {:error, :lease_expired}

      remove = App.rebalance_member_op([:a@h], &Rebalance.ra_remove_member/4, read, nobody_alive())
      assert remove.(:vn_0, :b@h, spent_after_read.()) == {:error, :lease_expired}
    end
  end

  describe "rebalance_members_of/2" do
    test "reads a vnode's roles through the entries, in order, with no lease bounding them" do
      test_pid = self()

      read = fn server_ids, budget ->
        send(test_pid, {:read, server_ids, budget.()})
        {:ok, voters([:a@h]), {:vn_0, :a@h}}
      end

      assert App.rebalance_members_of([:b@h, :a@h], read).(:vn_0) == {:ok, voters([:a@h])}
      assert_received {:read, [{:vn_0, :b@h}, {:vn_0, :a@h}], {:ok, :infinity}}
    end

    test "answers the read's error" do
      assert App.rebalance_members_of([:a@h], fn _, _ -> {:error, :noproc} end).(:vn_0) == {:error, :noproc}
    end
  end

  describe "warn_unknown_roles/1" do
    import ExUnit.CaptureLog

    test "logs every vnode left out, in one warning" do
      log = capture_log(fn -> assert App.warn_unknown_roles([:vn_a, :vn_b]) == :ok end)
      assert log =~ ~r/ 2 vnode/
      assert log =~ ":vn_a"
      assert log =~ ":vn_b"
    end
  end

  describe "rebalance_plan_now/4" do
    import ExUnit.CaptureLog

    test "places over the live members, reads through the live nodes first, and warns of what it left out" do
      test_pid = self()

      read = fn [{vnode_id, _} | _] = server_ids, budget ->
        send(test_pid, {:read, server_ids, budget.()})

        case vnode_id do
          :vn_0 -> {:ok, %{a@h: %{membership: :unknown, uid: nil}}, {:vn_0, :a@h}}
          :vn_1 -> {:ok, voters([:a@h]), {:vn_1, :a@h}}
        end
      end

      seams = [
        alive: fn -> [:b@h] end,
        configs: fn -> [{:vn_0, 0}, {:vn_1, 1}] end,
        read_roles: read,
        formed: fn -> {:ok, MapSet.new([:vn_0, :vn_1])} end
      ]

      log = capture_log(fn -> send(test_pid, {:plan, App.rebalance_plan_now([:a@h, :b@h], 1, [], seams)}) end)

      assert_received {:plan, [%{vnode_id: :vn_1, add: [:b@h], remove: [:a@h]}]}
      assert_received {:read, [{:vn_0, :b@h}, {:vn_0, :a@h}], {:ok, :infinity}}
      assert log =~ ~r/ 1 vnode/
      assert log =~ ":vn_0"
    end

    # Three vnodes on a@h, each a voter there; b@h is the only live node, so each one would move.
    defp moving_seams(formed) do
      read = fn [{vnode_id, _} | _], _budget -> {:ok, voters([:a@h]), {vnode_id, :a@h}} end

      [
        alive: fn -> [:b@h] end,
        configs: fn -> [{:vn_0, 0}, {:vn_1, 1}, {:vn_2, 2}] end,
        read_roles: read,
        formed: formed
      ]
    end

    defp plan_vnodes(plan), do: plan |> Enum.map(& &1.vnode_id) |> Enum.sort()

    test "a vnode the ring does not mark as formed is left out of the plan, and logged" do
      all =
        App.rebalance_plan_now([:a@h, :b@h], 1, [], moving_seams(fn -> {:ok, MapSet.new([:vn_0, :vn_1, :vn_2])} end))

      assert plan_vnodes(all) == [:vn_0, :vn_1, :vn_2]

      log =
        capture_log(fn ->
          plan = App.rebalance_plan_now([:a@h, :b@h], 1, [], moving_seams(fn -> {:ok, MapSet.new([:vn_0, :vn_2])} end))
          send(self(), {:plan, plan})
        end)

      assert_received {:plan, plan}
      assert plan_vnodes(plan) == [:vn_0, :vn_2]
      # the vnodes still moved move exactly where they would have with nothing left out
      assert Enum.sort(plan) == Enum.sort(Enum.reject(all, &(&1.vnode_id == :vn_1)))
      assert log =~ ":vn_1"
      assert log =~ "does not mark as formed"
    end

    test "with max_skew, leaving a vnode out does not change what the others move to" do
      place = [max_skew: 1]

      all =
        App.rebalance_plan_now([:a@h, :b@h], 1, place, moving_seams(fn -> {:ok, MapSet.new([:vn_0, :vn_1, :vn_2])} end))

      some = App.rebalance_plan_now([:a@h, :b@h], 1, place, moving_seams(fn -> {:ok, MapSet.new([:vn_0])} end))

      assert some == Enum.filter(all, &(&1.vnode_id == :vn_0))
    end

    test "a ring whose marks cannot be read moves nothing" do
      log =
        capture_log(fn ->
          send(self(), {:plan, App.rebalance_plan_now([:a@h, :b@h], 1, [], moving_seams(fn -> :error end))})
        end)

      assert_received {:plan, []}
      assert log =~ "the rebalance moves nothing"
    end

    test "by default the marks are those of the ring this node adopted, and none adopted moves nothing" do
      seams = Keyword.delete(moving_seams(nil), :formed)
      assert capture_log(fn -> assert App.rebalance_plan_now([:a@h, :b@h], 1, [], seams) == [] end) =~ "moves nothing"
    end
  end

  describe "repair_plan_now/2" do
    import ExUnit.CaptureLog

    defp role(membership, uid), do: %{membership: membership, uid: uid}

    # Group roles: vn_0 counts a (initial voter), b (voter U0b) and c (promotable P0c); vn_1 counts a
    # (voter U1a) and d (voter U1d); vn_2 cannot be read; vn_3 has an unknown role on a.
    defp repair_roles do
      fn [{vnode_id, _} | _], _budget ->
        case vnode_id do
          :vn_0 ->
            {:ok, %{a@h: role(:voter, nil), b@h: role(:voter, "U0b"), c@h: role(:promotable, "P0c")}, {:vn_0, :a@h}}

          :vn_1 ->
            {:ok, %{a@h: role(:voter, "U1a"), d@h: role(:voter, "U1d")}, {:vn_1, :a@h}}

          :vn_2 ->
            {:error, :timeout}

          :vn_3 ->
            {:ok, %{a@h: role(:unknown, nil)}, {:vn_3, :a@h}}
        end
      end
    end

    defp repair_seams(probe) do
      [
        alive: fn -> [:a@h, :b@h, :c@h, :d@h] end,
        configs: fn -> [{:vn_0, 0}, {:vn_1, 1}, {:vn_2, 2}, {:vn_3, 3}] end,
        read_roles: repair_roles(),
        probe: probe
      ]
    end

    test "lists the counted members whose node has no server, or one under another uid, sorted" do
      test_pid = self()

      registered = %{
        a@h: %{vn_0: "ANY", vn_1: "U1a"},
        b@h: %{vn_0: :undefined},
        c@h: %{vn_0: "RUNNING"},
        d@h: %{vn_1: "U1d"}
      }

      probe = fn node, vnode_ids ->
        send(test_pid, {:probe, node, Enum.sort(vnode_ids)})
        {:ok, Map.fetch!(registered, node)}
      end

      assert App.repair_plan_now([:a@h, :b@h, :c@h, :d@h], repair_seams(probe)) == [{:vn_0, :b@h}, {:vn_0, :c@h}]

      # every member node is asked once, for all its vnodes
      assert_received {:probe, :a@h, [:vn_0, :vn_1]}
      assert_received {:probe, :b@h, [:vn_0]}
      assert_received {:probe, :d@h, [:vn_1]}
    end

    test "a node that cannot be probed lists nothing, warned about once per reason" do
      probe = fn
        :b@h, _vnode_ids -> {:error, {:error, {:exception, :undef, [:stack]}}}
        _node, vnode_ids -> {:ok, Map.new(vnode_ids, &{&1, :undefined})}
      end

      plan = fn -> App.repair_plan_now([:a@h, :b@h, :c@h, :d@h], repair_seams(probe)) end
      log = capture_log(fn -> send(self(), {:plan, plan.()}) end)

      assert_received {:plan, [{:vn_0, :a@h}, {:vn_0, :c@h}, {:vn_1, :a@h}, {:vn_1, :d@h}]}
      assert log =~ "could not read the servers registered on node :b@h for the repair: :undef"
      refute capture_log(fn -> plan.() end) =~ "could not read"
    end

    test "a probe that does not answer in time lists nothing for its node" do
      probe = fn
        :b@h, _vnode_ids -> Process.sleep(:infinity)
        _node, vnode_ids -> {:ok, Map.new(vnode_ids, &{&1, :undefined})}
      end

      log = capture_log(fn -> send(self(), {:plan, App.repair_plan_now([:a@h, :b@h], repair_seams(probe))}) end)
      assert_received {:plan, plan}
      refute {:vn_0, :b@h} in plan
      assert log =~ "node :b@h"
    end

    test "with the live probe, a node that is not connected lists nothing" do
      seams = repair_seams(nil) |> Keyword.delete(:probe)
      capture_log(fn -> assert App.repair_plan_now([:a@h], seams) == [] end)
    end
  end

  describe "live_rebalance_plan/6" do
    defp roles_from(placement) do
      fn id -> {:ok, placement |> Enum.find(&(elem(&1, 0) == id)) |> elem(2) |> voters()} end
    end

    test "plans the moves from current ra memberships to the placement desired over live members" do
      configs = App.sharded_vnodes(:log_meta, 12)
      # current: every vnode lives on {a,b,c}; desired: recomputed over {a,b,c,d} (d joined)
      current = App.desired_placement(:log_meta, 12, [:a@h, :b@h, :c@h], 2)

      plan = App.live_rebalance_plan(configs, roles_from(current), [:a@h, :b@h, :c@h, :d@h], 2)

      # equivalent to diffing the current against the desired-over-live directly
      desired = App.desired_placement(:log_meta, 12, [:a@h, :b@h, :c@h, :d@h], 2)
      assert plan == App.rebalance_plan(as_roles(current), desired)
      refute plan == []
    end

    test "is empty when the live membership already matches the current placement" do
      configs = App.sharded_vnodes(:log_meta, 6)
      current = App.desired_placement(:log_meta, 6, [:a@h, :b@h, :c@h], 2)

      assert App.live_rebalance_plan(configs, roles_from(current), [:a@h, :b@h, :c@h], 2) == []
    end

    test "never plans for an unreadable vnode (it is excluded from both current and desired)" do
      configs = App.sharded_vnodes(:log_meta, 6)
      # vn 3 is unreadable; every other vnode currently lives on {a,b}
      members_of = fn
        :log_meta_vn_3 -> {:error, :noproc}
        _other -> {:ok, voters([:a@h, :b@h])}
      end

      plan = App.live_rebalance_plan(configs, members_of, [:a@h, :b@h, :c@h, :d@h], 2)

      refute Enum.any?(plan, &(&1.vnode_id == :log_meta_vn_3))
    end

    test "never plans for a vnode with an unknown role, and hands its id to on_unknown" do
      test_pid = self()
      configs = App.sharded_vnodes(:log_meta, 6)

      members_of = fn
        :log_meta_vn_3 -> {:ok, Map.put(voters([:a@h]), :b@h, %{membership: :unknown, uid: nil})}
        _other -> {:ok, voters([:a@h, :b@h])}
      end

      on_unknown = &send(test_pid, {:unknown, &1})
      plan = App.live_rebalance_plan(configs, members_of, [:a@h, :b@h, :c@h, :d@h], 2, [], on_unknown)

      refute Enum.any?(plan, &(&1.vnode_id == :log_meta_vn_3))
      assert_received {:unknown, [:log_meta_vn_3]}
    end
  end

  describe "leading_vnodes/4" do
    test "returns the vnodes this node both hosts and leads, preserving order" do
      this = :n1@h

      vnodes = [
        {:vn_a, 0, [:n1@h, :n2@h]},
        {:vn_b, 1, [:n2@h, :n3@h]},
        {:vn_c, 2, [:n1@h, :n3@h]},
        {:vn_d, 3, [:n1@h]}
      ]

      hosts? = fn server_id -> server_id in [{:vn_a, this}, {:vn_c, this}, {:vn_d, this}] end
      # this node leads its local server for vn_a and vn_d only
      leader? = fn server_id -> server_id in [{:vn_a, this}, {:vn_d, this}] end

      assert App.leading_vnodes(vnodes, this, hosts?, leader?) == [:vn_a, :vn_d]
    end

    test "defaults to this node and to live ra for both predicates" do
      # no ra group exists for this name, so the live default answers "not hosted" and nothing is led
      assert App.leading_vnodes([{:"vn_never_started_#{System.unique_integer([:positive])}", 0, [node()]}]) == []
    end

    test "excludes a vnode this node hosts but does not lead" do
      this = :n1@h
      assert App.leading_vnodes([{:vn_a, 0, [:n1@h, :n2@h]}], this, fn _ -> true end, fn _ -> false end) == []
    end

    test "never even queries leadership for a vnode this node does not host" do
      this = :n1@h
      leader? = fn _ -> flunk("must not query leadership for a non-hosted vnode") end
      assert App.leading_vnodes([{:vn_b, 0, [:n2@h, :n3@h]}], this, fn _ -> false end, leader?) == []
    end

    test "includes a vnode this node hosts that the ring's recorded placement does not mention" do
      # what a rebalance leaves behind: ra made this node a member, the ring still lists the old ones.
      this = :n1@h
      vnodes = [{:vn_b, 0, [:n2@h, :n3@h]}]

      assert App.leading_vnodes(vnodes, this, fn _ -> true end, fn _ -> true end) == [:vn_b]
    end

    test "excludes a vnode the ring's recorded placement still lists this node in" do
      # the other side of the same staleness: ra removed this node, the ring has not caught up.
      this = :n1@h
      leader? = fn _ -> flunk("must not query leadership for a non-hosted vnode") end

      assert App.leading_vnodes([{:vn_a, 0, [:n1@h]}], this, fn _ -> false end, leader?) == []
    end
  end

  describe "resume_local_vnodes/3" do
    # ra does not restart a node's registered servers when the node comes back: something has to, and for
    # every other store it is that store's own reconciler. These pin the rule for the metadata vnodes.
    defp resume_opts(overrides) do
      test_pid = self()

      Keyword.merge(
        [
          peers: [:n1@h, :n2@h, :n3@h],
          running?: fn _server -> false end,
          registered?: fn _server -> true end,
          members: fn _server -> {:ok, [:n1@h, :n2@h, :n3@h]} end,
          resume: fn server ->
            send(test_pid, {:resumed, server})
            :ok
          end,
          # the seed as it is, as `VnodeLocation.resolve/2` with nothing in ra and nothing alive
          location: fn vnode_id, seed -> Enum.map(seed, &{vnode_id, &1}) end
        ],
        overrides
      )
    end

    test "a group is asked through where its seed resolves to, a node the seed does not mention included" do
      test_pid = self()

      members = fn {:vn_a, node} = server ->
        send(test_pid, {:asked, server})
        if node == :moved@h, do: {:ok, [:moved@h, :n3@h]}, else: :error
      end

      # the rebalance moved the group off its seed: n1 and n2 hold nothing, moved@h holds a member
      opts = resume_opts(members: members, peers: [], location: fn v, _seed -> [{v, :moved@h}, {v, :n1@h}] end)

      assert App.resume_local_vnodes([{:vn_a, 0, [:n1@h, :n2@h, :n3@h]}], :n3@h, opts) == [{:vn_a, :ok}]
      assert_received {:asked, {:vn_a, :moved@h}}
    end

    test "resumes this node's stopped member of every vnode the group still counts it in" do
      vnodes = [{:vn_a, 0, [:n1@h, :n2@h, :n3@h]}, {:vn_b, 1, [:n1@h, :n2@h, :n3@h]}]

      assert App.resume_local_vnodes(vnodes, :n3@h, resume_opts([])) == [{:vn_a, :ok}, {:vn_b, :ok}]
      assert_received {:resumed, {:vn_a, :n3@h}}
      assert_received {:resumed, {:vn_b, :n3@h}}
    end

    # Counts the asks in flight at once and keeps the highest count seen: what "at once" means, measured without
    # a clock. Each ask holds long enough for every other one started with it to be counted.
    defp counting_members(answer) do
      in_flight = :atomics.new(2, [])

      members = fn _server ->
        now = :atomics.add_get(in_flight, 1, 1)
        max_seen(in_flight, now)
        Process.sleep(150)
        :atomics.sub(in_flight, 1, 1)
        answer
      end

      {members, fn -> :atomics.get(in_flight, 2) end}
    end

    defp max_seen(in_flight, now) do
      seen = :atomics.get(in_flight, 2)

      if now > seen and :atomics.compare_exchange(in_flight, 2, seen, now) != :ok,
        do: max_seen(in_flight, now)
    end

    test "asks every group through every node at once, so a pass costs one ask, not one per member and node" do
      # A group with no leader holds each ask for its whole timeout. Asked in turn, four stopped members
      # through two nodes each would hold the manager's loop for eight of them.
      {members, most_at_once} = counting_members({:ok, [:n1@h, :n2@h, :n3@h]})
      vnodes = for n <- 1..4, do: {:"vn_#{n}", n, [:n1@h, :n2@h, :n3@h]}

      assert length(App.resume_local_vnodes(vnodes, :n3@h, resume_opts(members: members))) == 4
      assert most_at_once.() == 8
    end

    test "with no leader anywhere, every node of every group is asked at once, not one node after another" do
      # The case the concurrency exists for: each ask holds for its whole timeout and answers nothing. Asked
      # node by node within a group, three nodes would cost three asks; the pass must cost one, whatever the
      # number of groups or of nodes.
      {members, most_at_once} = counting_members(:error)
      vnodes = for n <- 1..4, do: {:"vn_#{n}", n, [:n1@h, :n2@h, :n3@h, :n4@h]}
      opts = resume_opts(peers: [:n1@h, :n2@h, :n3@h, :n4@h], members: members)

      # No group answered, so each counts this node, as the rule says; and all twelve asks were out together.
      assert length(App.resume_local_vnodes(vnodes, :n4@h, opts)) == 4
      assert most_at_once.() == 12
    end

    test "the first node in order that answers decides, as when they were asked in turn" do
      # n1 answers last but first in order, and still counts this node: its answer is the one that decides.
      members = fn
        {:vn_a, :n1@h} ->
          Process.sleep(200)
          {:ok, [:n1@h, :n2@h, :n3@h]}

        {:vn_a, :n2@h} ->
          {:ok, [:n1@h, :n2@h]}
      end

      assert App.resume_local_vnodes([{:vn_a, 0, [:n1@h, :n2@h, :n3@h]}], :n3@h, resume_opts(members: members)) ==
               [{:vn_a, :ok}]
    end

    test "an ask that outlives the bound counts as no answer, and the pass does not wait for it" do
      members = fn
        {:vn_a, :n1@h} ->
          Process.sleep(:infinity)

        {:vn_a, :n2@h} ->
          :error
      end

      {elapsed_us, resumed} =
        :timer.tc(fn ->
          App.resume_local_vnodes([{:vn_a, 0, [:n1@h, :n2@h, :n3@h]}], :n3@h, resume_opts(members: members))
        end)

      assert resumed == [{:vn_a, :ok}]
      assert elapsed_us < 4_000_000, "took #{div(elapsed_us, 1000)} ms"
    end

    test "leaves a member that is running alone, without asking anyone" do
      members = fn _server -> flunk("must not ask the group about a member that is running") end
      opts = resume_opts(running?: fn server -> server == {:vn_a, :n3@h} end, members: members)

      assert App.resume_local_vnodes([{:vn_a, 0, [:n1@h, :n2@h, :n3@h]}], :n3@h, opts) == []
      refute_received {:resumed, _server}
    end

    test "never resumes a member the group removed and that is still registered here" do
      # A rebalance now deletes the member it removes (Malachi.Cluster.Rebalance.ra_remove_member/3); one
      # removed before it did, or whose delete failed, is still registered and stopped.
      opts = resume_opts(members: fn _server -> {:ok, [:n1@h, :n2@h]} end)

      assert App.resume_local_vnodes([{:vn_a, 0, [:n1@h, :n2@h, :n3@h]}], :n3@h, opts) == []
      refute_received {:resumed, _server}
    end

    test "never asks about a vnode this node never hosted" do
      members = fn _server -> flunk("must not ask the group about a vnode this node never hosted") end
      resume = fn _server -> flunk("must not try to resume a vnode this node never hosted") end
      opts = resume_opts(registered?: fn _server -> false end, members: members, resume: resume)

      assert App.resume_local_vnodes([{:vn_a, 0, [:n1@h, :n2@h, :n3@h]}], :n3@h, opts) == []
    end

    test "asks the group through every other node of the cluster, not only the ring's placement" do
      # The ring's placement changes only on a split, never on a rebalance: a vnode moved to other nodes still
      # lists the old ones, whose members are stopped. Only a node of the group as it is now can answer.
      test_pid = self()

      members = fn {:vn_a, node} = server ->
        send(test_pid, {:asked, server})
        if node == :n4@h, do: {:ok, [:n4@h, :n5@h, :n6@h]}, else: :error
      end

      opts = resume_opts(peers: [:n1@h, :n2@h, :n3@h, :n4@h, :n5@h, :n6@h], members: members)

      assert App.resume_local_vnodes([{:vn_a, 0, [:n1@h, :n2@h, :n3@h]}], :n1@h, opts) == []
      assert_received {:asked, {:vn_a, :n4@h}}
      refute_received {:resumed, _server}
    end

    test "asks the group through the other nodes of the placement, never this one" do
      test_pid = self()

      members = fn {:vn_a, node} = server ->
        send(test_pid, {:asked, server})
        if node == :n2@h, do: {:ok, [:n1@h, :n2@h, :n3@h]}, else: :error
      end

      opts = resume_opts(members: members)
      assert App.resume_local_vnodes([{:vn_a, 0, [:n1@h, :n2@h, :n3@h]}], :n3@h, opts) == [{:vn_a, :ok}]
      assert_received {:asked, {:vn_a, :n1@h}}
      assert_received {:asked, {:vn_a, :n2@h}}
      refute_received {:asked, {:vn_a, :n3@h}}
    end

    test "resumes when no other member answers, the only way a cold-restarted group regains a quorum" do
      opts = resume_opts(members: fn _server -> :error end)
      assert App.resume_local_vnodes([{:vn_a, 0, [:n1@h, :n2@h, :n3@h]}], :n3@h, opts) == [{:vn_a, :ok}]
    end

    test "resumes a member a rebalance added, which the ring's recorded placement does not list" do
      opts = resume_opts(members: fn _server -> {:ok, [:n1@h, :n2@h, :n3@h]} end)
      assert App.resume_local_vnodes([{:vn_a, 0, [:n1@h, :n2@h]}], :n3@h, opts) == [{:vn_a, :ok}]
    end

    test "reports a vnode this node never hosted as nothing, and a failed resume as its error" do
      resume = fn
        {:vn_a, _node} -> :not_hosted
        {:vn_b, _node} -> {:error, :corrupt}
      end

      vnodes = [{:vn_a, 0, [:n1@h, :n3@h]}, {:vn_b, 1, [:n1@h, :n3@h]}]

      assert App.resume_local_vnodes(vnodes, :n3@h, resume_opts(resume: resume)) == [{:vn_b, {:error, :corrupt}}]
    end

    test "the default membership read counts a peer that is not running as not answering" do
      # Covers the default `:members` path: ra asked through a node that does not exist answers nothing, so no
      # node answers for the group and this node's own member is resumed.
      test_pid = self()

      resume = fn server ->
        send(test_pid, {:resumed, server})
        :ok
      end

      peer = :"nonexistent@127.0.0.1"
      opts = [peers: [peer], running?: fn _ -> false end, registered?: fn _ -> true end, resume: resume]
      assert App.resume_local_vnodes([{:vn_a, 0, [peer, node()]}], node(), opts) == [{:vn_a, :ok}]
      this = node()
      assert_received {:resumed, {:vn_a, ^this}}
    end

    test "with the live defaults, a vnode no ra server was ever started for is not resumed" do
      vnode = :"vn_never_started_#{System.unique_integer([:positive])}"
      assert App.resume_local_vnodes([{vnode, 0, [node()]}]) == []
    end
  end

  describe "store_reconciler_child/5" do
    test "a clustered store self-joins and watches its machine version" do
      test_pid = self()

      spec =
        App.store_reconciler_child(:my_store_reconciler, Malachi.Auth.UserMachine, :my_store, [:a@h, :b@h], fn ->
          send(test_pid, :reconciled)
        end)

      assert %{id: :my_store_reconciler, start: {Malachi.Cluster.LeaseReconciler, :start_link, [opts]}} = spec
      assert opts[:version_check] == {Malachi.Auth.UserMachine, {:my_store, node()}}
      opts[:reconcile].()
      assert_received :reconciled
    end

    test "a single-node store keeps the watcher and drops the self-join" do
      test_pid = self()

      spec =
        App.store_reconciler_child(:solo_reconciler, Malachi.Auth.UserMachine, :solo_store, [node()], fn ->
          send(test_pid, :reconciled)
        end)

      assert %{start: {Malachi.Cluster.LeaseReconciler, :start_link, [opts]}} = spec
      # The one-member group still reaches a machine version, so the watch stays; there is nobody to join.
      assert opts[:version_check] == {Malachi.Auth.UserMachine, {:solo_store, node()}}
      assert opts[:reconcile].() == :ok
      refute_received :reconciled
    end
  end

  describe "cluster_flags_child/1" do
    test "watches the flag store's machine version on the local member" do
      spec = App.cluster_flags_child([node()])

      assert spec.id == Malachi.LogClusterFlagsReconciler
      assert %{start: {Malachi.Cluster.LeaseReconciler, :start_link, [opts]}} = spec
      assert opts[:version_check] == {Malachi.Cluster.ClusterFlagsMachine, {Malachi.LogClusterFlags, node()}}
      assert opts[:name] == Malachi.LogClusterFlagsReconciler
    end

    test "its tick runs the local flag pass, and tolerates a store it cannot read" do
      # The gate exists only because this child carries it. A store that is not formed must leave the
      # node running: treating "I could not ask" as "no flag is on" is the mistake the ring boot exists
      # to avoid, and here it would let a node serve past a flag it cannot honour.
      spec = App.cluster_flags_child([node()])
      assert %{start: {Malachi.Cluster.LeaseReconciler, :start_link, [opts]}} = spec

      assert opts[:reconcile].() == :ok
    end
  end

  describe "adopt_cluster_flag/1" do
    @describetag :tmp_dir

    setup %{tmp_dir: dir} do
      previous = Application.fetch_env(:malachi, :log_data_dir)
      Application.put_env(:malachi, :log_data_dir, dir)

      on_exit(fn ->
        case previous do
          {:ok, value} -> Application.put_env(:malachi, :log_data_dir, value)
          :error -> Application.delete_env(:malachi, :log_data_dir)
        end
      end)
    end

    test "the batch format records its rollback floor in the data directory, once or many times", %{tmp_dir: dir} do
      activated = FormatMarker.batch_activated_format()
      # What every boot does before anything else touches the directory.
      assert FormatMarker.enforce(dir) == :ok

      assert App.adopt_cluster_flag(:batch_format) == :ok
      assert {:ok, {:ok, %{format: ^activated}}} = FormatMarker.read(dir)
      assert App.adopt_cluster_flag(:batch_format) == :ok
      assert {:ok, {:ok, %{format: ^activated}}} = FormatMarker.read(dir)
    end

    test "a directory it cannot write to is an error, for the next pass to retry", %{tmp_dir: dir} do
      a_file = Path.join(dir, "file")
      File.write!(a_file, "")
      Application.put_env(:malachi, :log_data_dir, a_file)

      assert {:error, _reason} = App.adopt_cluster_flag(:batch_format)
    end

    test "a flag that changes nothing on disk leaves the directory alone", %{tmp_dir: dir} do
      assert App.adopt_cluster_flag(:verbatim_replication) == :ok
      assert File.ls!(dir) == []
    end
  end

  describe "incarnation_opts/1" do
    @describetag :tmp_dir

    test "hands the membership server a reservation function, not reserved values", %{tmp_dir: dir} do
      # A function, because a child spec is built once and reused on every supervisor restart. Reserved
      # values would seed a restarted server at the number the first one started from.
      opts = App.incarnation_opts(dir)

      assert is_function(opts[:reserve], 0)
      assert is_function(opts[:on_ceiling], 1)
      # Seeded from the clock, so the numbers are whatever today is; what the child spec owes the server
      # is a whole block above wherever it starts (`Malachi.Cluster.MemberIncarnation`).
      assert {:ok, %{start: start, ceiling: ceiling}} = opts[:reserve].()
      assert ceiling == start - 1 + MemberIncarnation.block()
    end

    test "every call resumes above the block the previous one took", %{tmp_dir: dir} do
      reserve = App.incarnation_opts(dir)[:reserve]

      assert {:ok, first} = reserve.()
      assert {:ok, second} = reserve.()

      # This is what a supervisor restart of the membership server gets, and why it is a function: the
      # second process starts above everything the first could have announced.
      assert second.start > first.ceiling
    end

    test "raises when no reservation can be made, which stops the node", %{tmp_dir: dir} do
      # Starting anyway would announce a number below what peers remember, and nothing corrects that: a
      # live node is never suspected, so it never refutes, so the peers keep the old record and the old
      # attributes the capability check reads.
      File.write!(MemberIncarnation.path(dir), "not a number")
      reserve = App.incarnation_opts(dir)[:reserve]

      assert_raise RuntimeError, ~r/could not reserve this node's incarnation/, fn -> reserve.() end
    end
  end

  describe "membership_attributes/0" do
    test "gossips this build's capability set alongside the operator's own attributes" do
      attributes = App.membership_attributes()

      assert attributes[Capabilities.key()] == Capabilities.advertised()
    end

    test "is the operator's configured attributes put through the capability merge, with the client address" do
      # The wiring, read rather than driven: :log_attributes is VM-wide application env and this module
      # is async, so setting it would race every other test and every application process that reads it.
      {:ok, address} = App.advertised_address()

      assert App.membership_attributes() ==
               App.parse_attributes(Application.get_env(:malachi, :log_attributes))
               |> Capabilities.attributes()
               |> Map.merge(ReplicaIdentity.announced(Malachi.LogReplication))
               |> Advertised.put(address)
    end

    test "a broker of a cluster registers its segments with the replication server that runs on their primary" do
      # The options a clustered node gives its broker, over the replication and membership servers of this one.
      opts = App.data_plane_opts(:log_meta, [node()]) ++ [brokers_refresh_interval: 10]
      directory = TmpDir.path("opened_by")
      on_exit(fn -> File.rm_rf!(directory) end)
      broker = start_supervised!(%{id: :clustered, start: {BrokerServer, :start_link, [directory, opts]}})
      identity = :sys.get_state(Malachi.LogReplication).identity

      # a segment opened before the broker first asked the membership names nobody
      PollingHelper.wait_until!(fn ->
        topic = "opened_by_#{System.unique_integer([:positive])}"
        {:ok, root} = BrokerServer.create_topic(broker, topic, 1)
        {:ok, _placements} = BrokerServer.produce(broker, topic, [Record.new("v", key: "k")])
        [segment] = broker |> BrokerServer.metadata() |> Metadata.segments_of_range(root)
        segment[:opened_by] == identity
      end)
    end

    test "the operator's attributes survive the merge" do
      attributes = Capabilities.attributes(App.parse_attributes("rack=a,dc=eu"))

      assert attributes["rack"] == "a"
      assert attributes["dc"] == "eu"
      assert attributes[Capabilities.key()] == Capabilities.advertised()
    end
  end

  describe "membership_reads/0" do
    test "without a membership server it answers for the local node only" do
      # An unclustered deployment runs no membership server. Answering for a remote node would be a
      # guess, and a guess in this direction switches a flag on over a node nobody has heard from.
      reads = App.membership_reads()

      assert {:alive, attributes} = reads.(node())
      assert attributes[Capabilities.key()] == Capabilities.advertised()
      assert reads.(:somewhere@else) == {nil, %{}}
    end
  end

  describe "metadata_version_watcher_children/2" do
    test "an unsharded control plane gets a watcher for its single metadata group" do
      assert [spec] = App.metadata_version_watcher_children(:log_cluster, nil)
      assert %{start: {Malachi.Cluster.LeaseReconciler, :start_link, [opts]}} = spec
      assert opts[:version_check] == {Malachi.Cluster.MetadataMachine, {:log_cluster, node()}}
    end

    test "a sharded control plane gets none: the vnode coordinator manager watches its members" do
      assert App.metadata_version_watcher_children(:log_cluster, [{:vn_a, 0, [node()]}]) == []
    end

    test "an unclustered node gets none: it has no metadata group in ra" do
      assert App.metadata_version_watcher_children(nil, nil) == []
    end
  end

  describe "local_vnode_servers/3" do
    test "lists every metadata vnode this node hosts, led or not, as a machine and local server id" do
      vnodes = [{:vn_a, 0, [:n1@h, :n2@h]}, {:vn_b, 1, [:n2@h, :n3@h]}, {:vn_c, 2, [:n3@h, :n1@h]}]
      hosts? = fn {_vnode_id, host} -> host == :n1@h end

      assert App.local_vnode_servers(vnodes, :n1@h, hosts?) == [
               {Malachi.Cluster.MetadataMachine, {:vn_a, :n1@h}},
               {Malachi.Cluster.MetadataMachine, {:vn_b, :n1@h}},
               {Malachi.Cluster.MetadataMachine, {:vn_c, :n1@h}}
             ]

      assert App.local_vnode_servers(vnodes, :n9@h, hosts?) == []
    end

    test "hosting comes from ra, not from the ring's recorded placement" do
      # vn_b is not in the ring's placement for this node (a rebalance added it); vn_a is, but ra says no.
      vnodes = [{:vn_a, 0, [:n1@h]}, {:vn_b, 1, [:n2@h]}]
      hosts? = fn server_id -> server_id == {:vn_b, :n1@h} end

      assert App.local_vnode_servers(vnodes, :n1@h, hosts?) == [
               {Malachi.Cluster.MetadataMachine, {:vn_b, :n1@h}}
             ]
    end

    test "an empty placement yields no members to watch" do
      assert App.local_vnode_servers([], :n1@h, fn _ -> true end) == []
    end
  end

  describe "static_seed/1" do
    test "self is the orchestrator only when it is the lowest-sorted node" do
      higher = :zzzz_higher@h
      lower = :"0000_lower@h"

      assert App.static_seed([node()]).()
      assert App.static_seed([node(), higher]).()
      refute App.static_seed([lower, node()]).()
      # order-independent: still the same seed regardless of input order
      refute App.static_seed([higher, lower, node()]).()
    end
  end

  describe "membership_leader/1" do
    alias Malachi.Test.AliveMembersStub

    test "not the leader when membership is unavailable" do
      # a server that does not exist / does not answer → conservative false (never risk two orchestrators)
      refute App.membership_leader(:no_such_membership_server).()
    end

    test "leader iff this node is the lowest-sorted live member" do
      # alive_members is sorted, so the head is the lowest node
      {:ok, self_lowest} =
        AliveMembersStub.start_link([{Malachi.LogMembership, node()}, {Malachi.LogMembership, :zzzz@h}])

      assert App.membership_leader(self_lowest).()

      {:ok, other_lower} =
        AliveMembersStub.start_link([{Malachi.LogMembership, :"0000@h"}, {Malachi.LogMembership, node()}])

      refute App.membership_leader(other_lower).()

      {:ok, empty} = AliveMembersStub.start_link([])
      refute App.membership_leader(empty).()
    end
  end

  describe "broker_refs/1" do
    test "one named ReplicationServer reference per node" do
      assert App.broker_refs([:"a@127.0.0.1", :"b@127.0.0.1"]) ==
               [{Malachi.LogReplication, :"a@127.0.0.1"}, {Malachi.LogReplication, :"b@127.0.0.1"}]
    end
  end

  describe "data_plane_opts/2" do
    test "no cluster configured yields no data-plane options (local single replica default)" do
      assert App.data_plane_opts(nil, [:"a@127.0.0.1"]) == []
    end

    test "a configured cluster places replicas across every node's ReplicationServer" do
      opts = App.data_plane_opts(:log_meta, [:"a@127.0.0.1", :"b@127.0.0.1"])

      assert Keyword.fetch!(opts, :brokers) ==
               [{Malachi.LogReplication, :"a@127.0.0.1"}, {Malachi.LogReplication, :"b@127.0.0.1"}]

      assert is_integer(Keyword.fetch!(opts, :replication_factor))
      # live_brokers narrows placement to the alive set as membership converges
      assert is_function(Keyword.fetch!(opts, :live_brokers), 0)
    end
  end

  describe "membership_seeds/1" do
    test "seeds with the other nodes' membership servers, excluding self" do
      others = [:"a@127.0.0.1", :"b@127.0.0.1"]

      assert App.membership_seeds([node() | others]) ==
               [{Malachi.LogMembership, :"a@127.0.0.1"}, {Malachi.LogMembership, :"b@127.0.0.1"}]
    end
  end

  describe "live_replication_refs/1" do
    test "maps membership members to their nodes' ReplicationServer references" do
      members = [{Malachi.LogMembership, :"a@127.0.0.1"}, {Malachi.LogMembership, :"b@127.0.0.1"}]

      assert App.live_replication_refs(members) ==
               [{Malachi.LogReplication, :"a@127.0.0.1"}, {Malachi.LogReplication, :"b@127.0.0.1"}]
    end
  end

  describe "broker_attributes_for/1" do
    test "maps members to their ReplicationServer refs with each member's attributes (by node)" do
      members = [
        {{Malachi.LogMembership, :"a@127.0.0.1"}, %{"rack" => "a"}},
        {{Malachi.LogMembership, :"b@127.0.0.1"}, %{}}
      ]

      assert App.broker_attributes_for(members) == %{
               {Malachi.LogReplication, :"a@127.0.0.1"} => %{"rack" => "a"},
               {Malachi.LogReplication, :"b@127.0.0.1"} => %{}
             }
    end
  end

  describe "replica_targets/1" do
    test "every alive member takes replicas but a joiner that has not registered its segment stores" do
      members = [
        {{Malachi.LogMembership, :"old@127.0.0.1"}, %{"rack" => "a"}},
        {{Malachi.LogMembership, :"waiting@127.0.0.1"}, ServingRole.attributes(:waiting)},
        {{Malachi.LogMembership, :"target@127.0.0.1"}, ServingRole.attributes(:target)},
        {{Malachi.LogMembership, :"serving@127.0.0.1"}, ServingRole.attributes(:serving)}
      ]

      assert App.replica_targets(members) == [
               {Malachi.LogReplication, :"old@127.0.0.1"},
               {Malachi.LogReplication, :"target@127.0.0.1"},
               {Malachi.LogReplication, :"serving@127.0.0.1"}
             ]
    end
  end

  describe "serving_leader/1" do
    test "the lowest-sorted member that serves leads: a joiner that sorts first, waiting or a replica target, does not" do
      members = [
        {{Malachi.LogMembership, :"a_waiting@127.0.0.1"}, ServingRole.attributes(:waiting)},
        {{Malachi.LogMembership, :"b_target@127.0.0.1"}, ServingRole.attributes(:target)},
        {{Malachi.LogMembership, :"c_old@127.0.0.1"}, %{"rack" => "a"}},
        {{Malachi.LogMembership, :"d_serving@127.0.0.1"}, ServingRole.attributes(:serving)}
      ]

      assert App.serving_leader(members) == :"c_old@127.0.0.1"
      assert App.serving_leader(Enum.drop(members, 2)) == :"c_old@127.0.0.1"
      assert App.serving_leader(Enum.take(members, 2)) == nil
      assert App.serving_leader([]) == nil
    end

    test "a membership that does not answer leaves no leader" do
      assert App.live_leader(:no_such_membership_server) == nil
      refute App.membership_leader(:no_such_membership_server).()
    end
  end

  describe "parse_attributes/1" do
    test "absent or empty yields no attributes" do
      assert App.parse_attributes(nil) == %{}
      assert App.parse_attributes("") == %{}
    end

    test "parses key=value pairs, trimming whitespace" do
      assert App.parse_attributes("rack=a,dc=east") == %{"rack" => "a", "dc" => "east"}
      assert App.parse_attributes(" rack = a , dc = east ") == %{"rack" => "a", "dc" => "east"}
    end

    test "ignores entries without an = and keeps a value that contains =" do
      assert App.parse_attributes("rack=a,bogus,url=http://x=y") == %{"rack" => "a", "url" => "http://x=y"}
    end
  end

  describe "parse_topology/1" do
    test "absent or empty yields no topology" do
      assert App.parse_topology(nil) == %{}
      assert App.parse_topology("") == %{}
    end

    test "parses node=value pairs into a node => value map, trimming" do
      assert App.parse_topology("n1@h=a,n2@h=b") == %{:n1@h => "a", :n2@h => "b"}
      assert App.parse_topology(" n1@h = a , n2@h = b ") == %{:n1@h => "a", :n2@h => "b"}
    end

    test "ignores entries without an =" do
      assert App.parse_topology("n1@h=a,bogus,n2@h=b") == %{:n1@h => "a", :n2@h => "b"}
    end
  end

  describe "the boot path's sources for the marks and the probe" do
    import ExUnit.CaptureLog

    alias Malachi.Cluster.Membership
    alias Malachi.Cluster.MembershipServer
    alias Malachi.Cluster.RingTopology
    alias Malachi.Test.PollingHelper
    alias Malachi.Test.RingFixtures

    @timings [protocol_period: 15, ack_timeout: 15, suspicion_timeout: 90]

    # A membership whose view holds `ghost`, a node that never answers, once it counts it dead.
    defp membership_with_dead_peer do
      name = :"app_boot_ms_#{System.unique_integer([:positive])}"
      ghost = :"ghost_#{System.unique_integer([:positive])}@127.0.0.1"
      start_supervised!({MembershipServer, [name: name, peers: [{name, ghost}]] ++ @timings}, id: name)

      PollingHelper.wait_until!(fn -> Membership.status(MembershipServer.view(name), {name, ghost}) == :dead end)
      {name, ghost}
    end

    test "a sharded node hands the broker the resolved ring, the live ring and the probe's universe" do
      {membership, ghost} = membership_with_dead_peer()
      resolved = RingFixtures.topology([vn_0: 0], formed: [:vn_0])
      live = RingFixtures.topology([vn_0: 0, vn_1: 1], version: 3)
      :ok = MembershipServer.set_topology(membership, live)
      vnodes = RingTopology.vnode_placement(resolved)

      opts = App.metadata_opts(:cluster, [:cfg@h], vnodes, resolved, membership)

      assert opts[:metadata_vnodes] == vnodes
      assert opts[:metadata_topology] == resolved
      assert opts[:metadata_topology_fn].() == live
      assert is_function(opts[:bootstrap_orchestrator], 0)

      # the configured nodes and every node of the view, a dead one included: a dead node may hold a member
      universe = opts[:bootstrap_universe].()
      assert Enum.sort(universe) == Enum.sort([:cfg@h, node(), ghost])
      refute ghost in MembershipServer.alive_nodes_local(membership)
    end

    test "with no membership to read, the universe is unknown and nothing can be formed from it" do
      opts =
        App.metadata_opts(:cluster, [:cfg@h], [{:vn_0, 0, [node()]}], nil, :"app_boot_none_#{System.unique_integer()}")

      assert opts[:bootstrap_universe].() == :unknown
    end

    test "an unsharded control plane takes none of them" do
      opts = App.metadata_opts(:cluster, [node()], nil, nil)
      refute Keyword.has_key?(opts, :bootstrap_universe)
      refute Keyword.has_key?(opts, :metadata_topology)
    end

    test "the rebalance reads its marks from the ring the membership holds" do
      {membership, _ghost} = membership_with_dead_peer()
      :ok = MembershipServer.set_topology(membership, RingFixtures.topology([vn_0: 0, vn_1: 1], formed: [:vn_1]))

      assert App.current_formed(membership) == {:ok, MapSet.new([:vn_1])}

      seams = moving_seams(fn -> App.current_formed(membership) end)
      log = capture_log(fn -> send(self(), {:plan, App.rebalance_plan_now([:a@h, :b@h], 1, [], seams)}) end)

      assert_received {:plan, plan}
      assert plan_vnodes(plan) == [:vn_1]
      assert log =~ ":vn_0"
    end

    test "a membership that holds no ring, or none at all, gives no marks" do
      {membership, _ghost} = membership_with_dead_peer()
      assert App.current_formed(membership) == :error
      assert App.current_formed(:"app_boot_none_#{System.unique_integer()}") == :error
    end
  end
end

defmodule Malachi.ApplicationLivePlacementTest do
  @moduledoc """
  `Malachi.Application.current_vnodes/0`: the live placement the sharded control plane reconciles
  against, and the reason the vnode coordinator manager no longer closes over the boot list.

  `async: false`: these register the production membership name so the real seam is exercised, and the
  timeout case has to be the only claimant of that name while it runs. The application runs its own
  membership server under that name (a single node is a one-member cluster), so each test takes it out
  of the supervision tree first and puts it back after.
  """
  use ExUnit.Case, async: false

  import Malachi.Test.RingFixtures, only: [topology: 2]

  alias Malachi.Application, as: App
  alias Malachi.Cluster.HashRing
  alias Malachi.Cluster.MembershipServer
  alias Malachi.Test.AppChildren

  setup do
    AppChildren.suspend(Malachi.LogMembership)
  end

  @membership Malachi.LogMembership

  defmodule DeafServer do
    @moduledoc "A server that never answers a call, so the caller's timeout is what decides."
    use GenServer

    def start_link(opts), do: GenServer.start_link(__MODULE__, :ok, opts)

    @impl true
    def init(:ok), do: {:ok, :ok}

    @impl true
    def handle_call(_message, _from, state), do: {:noreply, state}
  end

  defp start_membership(opts \\ []) do
    {:ok, pid} = MembershipServer.start_link([name: @membership, self_ref: {@membership, node()}] ++ opts)
    on_exit(fn -> if Process.alive?(pid), do: GenServer.stop(pid) end)
    pid
  end

  test "reads the vnodes the gossiped ring names, in token order" do
    start_membership(topology: topology([{:vn_b, 900}, {:vn_a, 100}], placements: %{vn_a: [:n1@h], vn_b: [:n2@h]}))

    assert App.current_vnodes() == {:ok, [{:vn_a, 100, [:n1@h]}, {:vn_b, 900, [:n2@h]}]}
  end

  test "a ring change is visible to the very next read" do
    membership = start_membership(topology: topology([{:vn_a, 100}], placements: %{vn_a: [:n1@h]}))
    assert {:ok, [{:vn_a, 100, [:n1@h]}]} = App.current_vnodes()

    # what a split publishes: a higher version carrying the new vnode
    grown = topology([{:vn_a, 100}, {:vn_new, 700}], placements: %{vn_a: [:n1@h], vn_new: [:n2@h]})
    :ok = MembershipServer.set_topology(membership, %{grown | version: 1})

    assert {:ok, [{:vn_a, 100, [:n1@h]}, {:vn_new, 700, [:n2@h]}]} = App.current_vnodes()
  end

  test "a membership with no topology yet answers an empty placement, not an error" do
    start_membership()

    # {:ok, []} is "there is nothing to coordinate", which a caller may act on; :error is "I do not
    # know", which it must not. Collapsing the two would stop every coordinator on a node mid-boot.
    assert App.current_vnodes() == {:ok, []}
  end

  test "a membership that is not running is an error, never an empty placement" do
    refute Process.whereis(@membership)

    assert App.current_vnodes() == :error
  end

  test "a membership too busy to answer in time is an error, never an empty placement" do
    {:ok, pid} = DeafServer.start_link(name: @membership)
    on_exit(fn -> if Process.alive?(pid), do: GenServer.stop(pid) end)

    assert App.current_vnodes() == :error
    # the caller survives the timeout instead of being taken down with the call
    assert Process.alive?(self())
  end

  describe "current_ring/0" do
    test "is the gossiped ring" do
      start_membership(topology: topology([{:vn_a, 100}], placements: %{vn_a: [:n1@h]}))

      assert %HashRing{} = ring = App.current_ring()
      assert {:ok, :vn_a} = HashRing.route(ring, "anything")
    end

    test "is nil with no topology, and nil when the topology cannot be read" do
      start_membership()
      assert App.current_ring() == nil

      # the reshard coordinator refuses to split on a nil ring, which is the right answer for both
      :ok = GenServer.stop(Malachi.LogMembership)
      assert App.current_ring() == nil
    end
  end

  describe "current_vnode_configs/0" do
    test "is the live ring's vnodes and tokens, which is what a rebalancing plan moves" do
      start_membership(topology: topology([{:vn_b, 900}, {:vn_a, 100}], placements: %{vn_a: [:n1@h], vn_b: [:n2@h]}))

      assert App.current_vnode_configs() == [{:vn_a, 100}, {:vn_b, 900}]
    end

    test "is empty when the ring cannot be read, so nothing moves" do
      refute Process.whereis(@membership)

      assert App.current_vnode_configs() == []
    end
  end

  describe "vnode_coordinator_manager_opts/0" do
    test "resolves the placement on every call instead of capturing one" do
      membership = start_membership(topology: topology([{:vn_a, 100}], placements: %{vn_a: [:n1@h]}))
      opts = App.vnode_coordinator_manager_opts()

      assert {:ok, [{:vn_a, 100, [:n1@h]}]} = opts[:placement].()

      grown = topology([{:vn_a, 100}, {:vn_new, 700}], placements: %{vn_a: [:n1@h], vn_new: [:n2@h]})
      :ok = MembershipServer.set_topology(membership, %{grown | version: 1})

      assert {:ok, [{:vn_a, 100, [:n1@h]}, {:vn_new, 700, [:n2@h]}]} = opts[:placement].()
    end

    test "derives both the led vnodes and the watched members from the placement it is given" do
      opts = App.vnode_coordinator_manager_opts()

      # no ra groups exist for these names here, so ra answers "not a member" and both derivations are
      # empty: the point is that each takes the placement as an argument rather than a captured list.
      assert opts[:leading].([{:vn_a, 100, [node()]}]) == []
      assert opts[:version_servers].([{:vn_a, 100, [node()]}]) == []
    end
  end
end

defmodule Malachi.ApplicationAdvertisedAddressTest do
  @moduledoc """
  `Malachi.Application.ensure_advertised_address/2`, the startup gate on the address a node advertises.

  `async: false`: the gate's refusal goes to standard error, and `capture_io(:stderr)` captures the one
  device every process writes to, so a module run alongside it (the suite also prints compiler warnings
  there while it loads files) would land in the output these tests read.
  """
  use ExUnit.Case, async: false

  alias Malachi.Application, as: App

  describe "ensure_advertised_address/2" do
    import ExUnit.CaptureIO
    import ExUnit.CaptureLog

    defp gate(resolved) do
      test = self()
      halt = fn status -> send(test, {:halted, status}) end

      output =
        capture_io(:stderr, fn ->
          capture_log(fn -> send(test, {:result, App.ensure_advertised_address(resolved, halt)}) end)
        end)

      {output, receive(do: ({:result, result} -> result))}
    end

    test "an address to advertise lets the node start" do
      assert {"", :ok} = gate({:ok, %{host: "malachi-0.svc", port: 4040}})
      refute_received {:halted, _status}
    end

    test "a node with peers and no host, or a loopback one, is refused with the startup refusal's status" do
      {missing, _} = gate({:error, :missing_host})
      assert_received {:halted, 78}
      assert missing =~ "MALACHI_ADVERTISED_HOST is not set"

      {loopback, _} = gate({:error, {:loopback_host, "127.0.0.1"}})
      assert_received {:halted, 78}
      assert loopback =~ "MALACHI_ADVERTISED_HOST=127.0.0.1 is a loopback or unspecified address"
    end

    test "this node's own configuration resolves (the suite runs it as a single node)" do
      assert {:ok, %{host: host, port: port}} = App.advertised_address()
      assert is_binary(host) and is_integer(port)
    end
  end
end

defmodule Malachi.ApplicationDistributionSafeTest do
  @moduledoc """
  `Malachi.Application.ensure_distribution_safe/2`, the startup gate on Erlang distribution (#385): each refusal of
  `Malachi.Cluster.DistGuard` stops the node with the startup refusal's status and a message that says what to set.

  `async: false` for the reason `Malachi.ApplicationAdvertisedAddressTest` gives: the refusal goes to standard error.
  """
  use ExUnit.Case, async: false

  import ExUnit.CaptureIO
  import ExUnit.CaptureLog

  alias Malachi.Application, as: App
  alias Malachi.Cluster.DistGuard

  defp gate(checked) do
    test = self()
    halt = fn status -> send(test, {:halted, status}) end

    output =
      capture_io(:stderr, fn ->
        capture_log(fn -> send(test, {:result, App.ensure_distribution_safe(checked, halt)}) end)
      end)

    {output, receive(do: ({:result, result} -> result))}
  end

  test "a safe distribution lets the node start" do
    assert {"", :ok} = gate(:ok)
    refute_received {:halted, _status}
  end

  for {reason, text} <- [
        cookie_baked: "baked into the release",
        cookie_committed: "committed to the Malachi repository",
        cookie_short: "shorter than 20 bytes",
        dist_tls_invalid: "MALACHI_DIST_TLS must be true, false or unset",
        dist_plaintext: "set MALACHI_DIST_TLS=false to accept plaintext distribution",
        dist_tls_no_optfile: "has no options file",
        dist_tls_unreadable: "could not be read",
        dist_tls_unverified: "does not verify its peers",
        dist_ca_shared: "give distribution a CA of its own"
      ] do
    test "#{reason} refuses the start with status 78 and says what to change" do
      {output, _} = gate({:error, unquote(reason)})
      assert_received {:halted, 78}
      assert output =~ "REFUSING TO START"
      assert output =~ unquote(text)
    end
  end

  test "no refusal prints the cookie in effect" do
    cookie = Atom.to_string(Node.get_cookie())

    for reason <- ~w(cookie_baked cookie_committed cookie_short)a do
      {output, _} = gate({:error, reason})
      refute output =~ cookie
    end
  end

  test "the suite's own node is not clustered, so the gate passes it" do
    refute App.clustered?()
    assert App.ensure_distribution_safe() == :ok
  end

  test "a discovery strategy alone makes a node clustered, and the gate then checks it" do
    topology = Application.get_env(:malachi, :cluster_topology)
    tls = System.get_env("MALACHI_DIST_TLS")

    on_exit(fn ->
      Application.put_env(:malachi, :cluster_topology, topology)
      if tls, do: System.put_env("MALACHI_DIST_TLS", tls), else: System.delete_env("MALACHI_DIST_TLS")
    end)

    Application.put_env(:malachi, :cluster_topology, Map.put(topology || %{}, :strategy, :epmd))
    System.delete_env("MALACHI_DIST_TLS")

    assert App.clustered?()
    refute App.peers?()

    # this VM runs plaintext distribution, which a clustered node refuses without the explicit opt-out; the facts
    # carry a valid cookie of the test's own, since the cookie is checked first and this VM's comes from the host
    facts = %{DistGuard.facts(App.clustered?()) | cookie: String.duplicate("c", 32), baked_cookie: nil}
    {output, _} = gate(DistGuard.check(facts))
    assert_received {:halted, 78}
    assert output =~ "does not run over TLS"
  end
end

defmodule Malachi.ApplicationLeaseTimingsTest do
  @moduledoc """
  The rebalancing lease's timings as the application reads them: `lease_timings/0`, the startup gate
  `ensure_lease_timings/2`, the margin warning and the holder's child spec.

  `async: false`: these tests set the application environment the timings are read from, and the gate's
  refusal goes to standard error (see `Malachi.ApplicationAdvertisedAddressTest`).
  """
  use ExUnit.Case, async: false

  import ExUnit.CaptureIO
  import ExUnit.CaptureLog

  alias Malachi.Application, as: App
  alias Malachi.Cluster.LeaseWork
  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.Rebalance
  alias Malachi.Config

  @tail Rebalance.request_tail_ms()

  @keys [:lease_duration_ms, :lease_renew_deadline_ms, :lease_retry_period_ms]

  setup do
    saved = Map.new(@keys, &{&1, Application.fetch_env(:malachi, &1)})

    on_exit(fn ->
      Enum.each(saved, fn
        {key, {:ok, value}} -> Application.put_env(:malachi, key, value)
        {key, :error} -> Application.delete_env(:malachi, key)
      end)
    end)

    Enum.each(@keys, &Application.delete_env(:malachi, &1))
    :ok
  end

  defp put_timings(duration, renew_deadline, retry_period) do
    Application.put_env(:malachi, :lease_duration_ms, duration)
    Application.put_env(:malachi, :lease_renew_deadline_ms, renew_deadline)
    Application.put_env(:malachi, :lease_retry_period_ms, retry_period)
  end

  describe "lease_timings/0" do
    test "falls back to the defaults when nothing is configured" do
      assert App.lease_timings() == Config.default_lease_timings()
    end

    test "reads the configured timings" do
      put_timings(30_000, 20_000, 3_000)
      assert App.lease_timings() == %{duration_ms: 30_000, renew_deadline_ms: 20_000, retry_period_ms: 3_000}
    end

    test "refuses a renew deadline at or above the configured duration" do
      put_timings(15_000, 20_000, 2_000)

      assert_raise RuntimeError, ~r/MALACHI_LEASE_RENEW_DEADLINE_MS \(20000\) must be less than/, fn ->
        App.lease_timings()
      end
    end
  end

  describe "ensure_lease_timings/2" do
    defp gate(timings_fun) do
      test = self()
      halt = fn status -> send(test, {:halted, status}) end

      output =
        capture_io(:stderr, fn ->
          capture_log(fn -> send(test, {:result, App.ensure_lease_timings(timings_fun, halt)}) end)
        end)

      {output, receive(do: ({:result, result} -> result))}
    end

    test "valid timings let the node start and come back as they were read" do
      put_timings(30_000, 20_000, 3_000)
      assert {"", %{renew_deadline_ms: 20_000}} = gate(&App.lease_timings/0)
      refute_received {:halted, _status}
    end

    test "timings that break the triangle refuse the start with the settings named" do
      put_timings(15_000, 20_000, 2_000)
      {output, _} = gate(&App.lease_timings/0)

      assert_received {:halted, 78}
      assert output =~ "REFUSING TO START (exit 78)"
      assert output =~ "MALACHI_LEASE_RENEW_DEADLINE_MS (20000) must be less than MALACHI_LEASE_DURATION_MS (15000)"
    end
  end

  describe "warn_short_lease_margin/1" do
    test "warns when the margin is shorter than one membership request" do
      log =
        capture_log(fn ->
          assert App.warn_short_lease_margin(%{duration_ms: 14_999, renew_deadline_ms: 10_000}) == :warned
        end)

      assert log =~ "leaves 4999 ms, less than one membership request (5000 ms)"
    end

    test "is quiet at exactly one membership request, the defaults' margin" do
      log =
        capture_log(fn ->
          assert App.warn_short_lease_margin(Config.default_lease_timings()) == :ok
        end)

      refute log =~ "membership request"
    end
  end

  describe "lease_holder_child/0" do
    test "hands the holder the checked timings" do
      put_timings(30_000, 20_000, 3_000)
      %{start: {_module, :start_link, [opts]}} = App.lease_holder_child()

      assert opts[:retry_period_ms] == 3_000
      assert opts[:renew_deadline_ms] == 20_000
    end

    test "gives the holder time to finish a renewal in flight and then release, on shutdown" do
      %{renew_ms: renewal, release_ms: release, shutdown_ms: budget} = App.lease_holder_timeouts()
      assert %{shutdown: ^budget} = App.lease_holder_child()

      assert budget >= renewal + release
      # each wait is bounded below ra's default, which a call without its own timeout would get
      assert renewal <= RaCluster.default_timeout()
      assert release < RaCluster.default_timeout()
    end

    test "the release seam hands the lease back with the release timeout, so it fits the shutdown" do
      test_pid = self()

      release = fn server, candidate, fence, timeout ->
        send(test_pid, {:release, server, candidate, fence, timeout})
        {:ok, :ok}
      end

      %{start: {_module, :start_link, [opts]}} = App.lease_holder_child(release: release, lease_work: marker(@tail))

      assert opts[:release].(9) == :released
      %{release_ms: timeout} = App.lease_holder_timeouts()
      assert_received {:release, {Malachi.LogLease, candidate}, candidate, 9, ^timeout}
      assert candidate == node()
    end
  end

  describe "release_lease/3" do
    defp marker(ended_ago_ms) do
      key = {__MODULE__, make_ref()}
      on_exit(fn -> :persistent_term.erase(key) end)
      ref = LeaseWork.init(key: key)
      :atomics.put(ref, 2, System.monotonic_time(:millisecond) - ended_ago_ms)
      [ref: ref]
    end

    test "hands the lease back when no lease work can still land, and logs nothing" do
      test_pid = self()
      release = fn fence -> send(test_pid, {:released, fence}) && {:ok, :ok} end

      log = capture_log(fn -> assert App.release_lease(7, release, marker(@tail)) == :released end)

      assert_received {:released, 7}
      refute log =~ "rebalancing lease"
    end

    test "says so when the release does not go through, which leaves the lease to expire" do
      log =
        capture_log(fn ->
          assert App.release_lease(7, fn _fence -> {:error, :timeout} end, marker(@tail)) == :failed
        end)

      assert log =~ "the rebalancing lease was not handed back at fence 7 ({:error, :timeout})"
    end

    test "does not release when the node has no marker to tell whether lease work may still land" do
      test_pid = self()
      release = fn fence -> send(test_pid, {:released, fence}) && {:ok, :ok} end

      absent = [key: {__MODULE__, make_ref()}]
      log = capture_log([level: :info], fn -> assert App.release_lease(7, release, absent) == :skipped end)

      refute_received {:released, _fence}
      assert log =~ "rebalancing lease not handed back at fence 7"
    end

    test "does not release while lease work of this node may still land" do
      test_pid = self()
      release = fn fence -> send(test_pid, {:released, fence}) && {:ok, :ok} end

      log = capture_log([level: :info], fn -> assert App.release_lease(7, release, marker(0)) == :skipped end)

      refute_received {:released, _fence}
      assert log =~ "rebalancing lease not handed back at fence 7"
    end
  end
end

defmodule Malachi.ApplicationMembershipRestartTest do
  @moduledoc "async: false. It restarts the application's own membership server."
  use ExUnit.Case, async: false

  alias Malachi.Cluster.MembershipServer
  alias Malachi.Cluster.ReplicaIdentity

  @membership Malachi.LogMembership

  test "a membership server that restarts announces the replication server that kept running" do
    :ok = Supervisor.terminate_child(Malachi.Supervisor, @membership)
    {:ok, _pid} = Supervisor.restart_child(Malachi.Supervisor, @membership)

    attributes = MembershipServer.attributes(@membership, {@membership, node()})
    assert ReplicaIdentity.of(attributes) == :sys.get_state(Malachi.LogReplication).identity
  end
end
