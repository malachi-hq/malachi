defmodule Malachi.Cluster.ControlPlaneGrowthTest do
  # async: false: the admission memo is one named table, shared by the whole node.
  use ExUnit.Case, async: false
  use ExUnitProperties

  import ExUnit.CaptureLog

  alias Malachi.Auth.UserMachine
  alias Malachi.Cluster.ControlPlaneGrowth, as: Growth
  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.VnodeMember

  doctest Growth

  @pool [:a@h, :b@h, :c@h, :d@h, :e@h]

  defp nodes, do: StreamData.member_of(@pool)
  defp node_list, do: StreamData.list_of(nodes(), max_length: 6)

  defp verdict do
    StreamData.one_of([
      StreamData.constant(:none),
      StreamData.map(StreamData.nonempty(StreamData.list_of(nodes(), max_length: 3)), &{:registered, &1}),
      StreamData.map(StreamData.nonempty(StreamData.list_of(nodes(), max_length: 3)), &{:silent, &1})
    ])
  end

  describe "formation/1" do
    property "forms only when every node answered and none registers the store" do
      check all(verdict <- verdict()) do
        case {verdict, Growth.formation(verdict)} do
          {:none, :form} -> :ok
          {{:registered, [first | _]}, {:await, member}} -> assert member == first
          {{:silent, _nodes}, :silent} -> :ok
          other -> flunk("unexpected #{inspect(other)}")
        end
      end
    end

    property "silence never forms, and a store registered anywhere is never formed" do
      check all(verdict <- verdict()) do
        if verdict != :none, do: refute(Growth.formation(verdict) == :form)
      end
    end
  end

  describe "former/1" do
    property "one node of the list, the same whatever order each node writes it in" do
      check all(configured <- StreamData.nonempty(node_list())) do
        former = Growth.former(configured)
        assert former in configured
        assert Growth.former(Enum.shuffle(configured ++ configured)) == former
      end
    end
  end

  describe "agreement/2" do
    defp answering(answers) do
      fn peers, Malachi.Application, :configured_nodes, [], timeout when is_integer(timeout) ->
        Enum.map(peers, &Map.fetch!(answers, &1))
      end
    end

    test "every node with the same nodes, in any order and however often repeated, agrees" do
      list = [node(), :b@h, :c@h]
      answers = %{b@h: {:ok, Enum.reverse(list)}, c@h: {:ok, list ++ list}}
      assert Growth.agreement(list, multicall: answering(answers)) == :ok
      assert Growth.agreement([node()]) == :ok
    end

    test "a node with another list is named with it, before one that did not answer" do
      answers = %{b@h: {:ok, [:b@h]}, c@h: {:error, {:erpc, :noconnection}}}
      assert Growth.agreement([node(), :b@h, :c@h], multicall: answering(answers)) == {:differs, %{b@h: [:b@h]}}
    end

    test "silence, a release that cannot answer, and an answer that is not a list are all unknown" do
      undef = {:error, {:exception, :undef, [{Malachi.Application, :configured_nodes, [], []}]}}
      answers = %{b@h: undef, c@h: {:error, {:erpc, :timeout}}, d@h: {:ok, []}}

      assert Growth.agreement([node(), :d@h, :c@h, :b@h], multicall: answering(answers)) ==
               {:unknown, [:b@h, :c@h, :d@h]}
    end
  end

  describe "warn_disagreement/2" do
    test "says each node and its list once, and again when the list changes" do
      name = :"disagree_#{System.unique_integer([:positive])}"
      warn = fn disagreement -> capture_log(fn -> Growth.warn_disagreement(name, [:a@h, :b@h], disagreement) end) end

      # Both lists, since the wrong one may be this node's.
      assert warn.({:differs, %{b@h: [:b@h]}}) =~
               "node :b@h is configured with the nodes [:b@h], and this one (#{inspect(node())}) with [:a@h, :b@h]"

      assert warn.({:differs, %{b@h: [:b@h]}}) == ""
      assert warn.({:differs, %{b@h: [:b@h, :c@h]}}) =~ "[:b@h, :c@h]"
      assert warn.({:unknown, [:c@h]}) =~ ":c@h"
      assert warn.({:unknown, [:c@h]}) == ""
    end
  end

  describe "missing_members/3" do
    property "the configured nodes the group lacks: disjoint from it, without self, sorted, unique" do
      check all(configured <- node_list(), members <- node_list(), self <- nodes()) do
        missing = Growth.missing_members(configured, members, self)

        assert missing == Enum.sort(Enum.uniq(missing))
        refute self in missing
        assert Enum.all?(missing, &(&1 in configured and &1 not in members))
        assert Enum.all?(configured, &(&1 == self or &1 in members or &1 in missing))
      end
    end

    test "uses this node by default" do
      assert Growth.missing_members([node(), :b@h], []) == [:b@h]
    end
  end

  describe "admission/1" do
    defp capabilities, do: StreamData.list_of(StreamData.member_of([:batch_format, :producer_streams, :x]))

    property "never admits a joiner lacking the capability of an enabled flag" do
      check all(flags <- capabilities(), joiner <- capabilities()) do
        facts = %{configured?: true, enabled_flags: flags, joiner_capabilities: joiner}

        case Growth.admission(facts) do
          :admit ->
            assert Enum.all?(flags, &(&1 in joiner))

          {:refuse, {:unsupported, missing}} ->
            assert missing == flags |> Enum.uniq() |> Enum.reject(&(&1 in joiner)) |> Enum.sort()
        end
      end
    end

    property "an unconfigured joiner or a fact that could not be read never admits" do
      check all(
              flags <- StreamData.one_of([capabilities(), StreamData.constant(:unknown)]),
              joiner <- StreamData.one_of([capabilities(), StreamData.constant(:unknown)]),
              configured? <- StreamData.boolean()
            ) do
        facts = %{configured?: configured?, enabled_flags: flags, joiner_capabilities: joiner}

        if not configured? or flags == :unknown or joiner == :unknown do
          assert {:refuse, _reason} = Growth.admission(facts)
        end
      end
    end

    test "names the reason, the configuration first" do
      assert Growth.admission(%{configured?: false, enabled_flags: :unknown, joiner_capabilities: :unknown}) ==
               {:refuse, :not_configured}

      assert Growth.admission(%{configured?: true, enabled_flags: :unknown, joiner_capabilities: []}) ==
               {:refuse, :flags_unknown}

      assert Growth.admission(%{configured?: true, enabled_flags: [], joiner_capabilities: :unknown}) ==
               {:refuse, :capabilities_unknown}

      assert Growth.admission(%{configured?: true, enabled_flags: [], joiner_capabilities: []}) == :admit
    end
  end

  describe "stores/1 and names/1" do
    test "every static store, the metadata ones only for a configured control plane" do
      assert Growth.names(nil) ==
               [Malachi.LogLockouts, Malachi.LogAcls, Malachi.LogPolicies, Malachi.LogUsers, Malachi.LogClusterFlags]

      assert Growth.names(:meta) -- Growth.names(nil) == [Malachi.LogRing, :meta, Malachi.LogLease]
      assert for({name, _machine, true} <- Growth.stores(:meta), do: name) == [Malachi.LogRing, :meta, Malachi.LogLease]

      for {_name, machine, _late?} <- Growth.stores(:meta),
          do: assert(machine in VnodeMember.control_plane_machines())
    end
  end

  describe "probe/4" do
    test "asks this node and every peer once for all the names" do
      test_pid = self()

      probe = fn node, names ->
        send(test_pid, {:probed, node, names})
        if node == :b@h, do: {:ok, %{users: "U", ring: :undefined}}, else: {:ok, %{users: :undefined, ring: :undefined}}
      end

      {verdicts, failed} = Growth.probe([:users, :ring], [:b@h, :b@h], 1_000, probe)

      assert verdicts == %{users: {:registered, [:b@h]}, ring: :none}
      assert failed == %{}
      assert_received {:probed, :b@h, asked}
      assert Enum.sort(asked) == [:ring, :users]
      assert_received {:probed, self, asked} when self == node()
      assert Enum.sort(asked) == [:ring, :users]
      refute_received {:probed, _, _}
    end

    test "a peer that does not answer is silence for every name" do
      probe = fn node, _names -> if node == :b@h, do: {:error, :nodedown}, else: {:ok, %{users: :undefined}} end
      {verdicts, failed} = Growth.probe([:users], [:b@h], 1_000, probe)

      assert verdicts == %{users: {:silent, [:b@h]}}
      assert failed == %{b@h: :nodedown}
    end
  end

  describe "request_repair/4" do
    test "asks the members other than this node in turn, until one takes the repair" do
      test_pid = self()

      erpc = fn member, Growth, :repair_local, [UserMachine, :users, asker], _timeout ->
        send(test_pid, {:asked, member, asker})
        if member == :c@h, do: :running, else: {:error, :not_member}
      end

      assert Growth.request_repair(UserMachine, :users, [:b@h, node(), :c@h, :d@h], erpc: erpc) == :c@h
      assert_received {:asked, :b@h, asker} when asker == node()
      assert_received {:asked, :c@h, _asker}
      refute_received {:asked, :d@h, _asker}
    end

    test "answers nil when no member takes it, a member that cannot be reached included" do
      erpc = fn
        :b@h, _m, _f, _a, _t -> exit({:erpc, :noconnection})
        :c@h, _m, _f, _a, _t -> {:error, {:not_counted, node()}}
      end

      assert Growth.request_repair(UserMachine, :users, [:b@h, :c@h], erpc: erpc) == nil
      assert Growth.request_repair(UserMachine, :users, [node()], erpc: erpc) == nil
    end
  end

  describe "repair_local/4" do
    setup do
      :ets.delete_all_objects(Growth)
      :ok
    end

    defp members_of(nodes), do: fn {:users, _here}, _t -> {:ok, Enum.map(nodes, &{:users, &1}), {:users, hd(nodes)}} end

    test "repairs a counted joiner in a task, through the repair, once per store at a time" do
      test_pid = self()

      repair = fn :users, :c@h, members, opts ->
        send(test_pid, {:repair, members, Keyword.fetch!(opts, :machine)})
        :ok
      end

      opts = [
        members_of: members_of([:a@h, :b@h, :c@h]),
        configured: [:a@h, :b@h, :c@h],
        add_member: repair,
        connected?: fn _ -> true end,
        flags_of: fn -> {:ok, []} end,
        capabilities_of: fn _ -> {:ok, []} end,
        spawn: fn fun -> send(test_pid, {:spawned, fun}) end
      ]

      assert Growth.repair_local(UserMachine, :users, :c@h, opts) == :started
      assert Growth.repair_local(UserMachine, :users, :c@h, opts) == :running
      assert_received {:spawned, fun}

      capture_log(fn -> fun.() end)
      assert_received {:repair, [:a@h, :b@h], UserMachine}
      assert Growth.repair_local(UserMachine, :users, :c@h, Keyword.put(opts, :spawn, fn _ -> :ok end)) == :started
    end

    test "refuses a joiner the group does not count, a store not run here, and a machine not allowed" do
      assert Growth.repair_local(UserMachine, :users, :c@h, members_of: members_of([:a@h, :b@h])) ==
               {:error, {:not_counted, :c@h}}

      assert Growth.repair_local(UserMachine, :users, :c@h, members_of: fn _id, _t -> {:error, :noproc} end) ==
               {:error, :not_member}

      assert Growth.repair_local(Malachi.Log.Record, :users, :c@h, []) ==
               {:error, {:machine_not_allowed, Malachi.Log.Record}}
    end
  end

  describe "join_target/3" do
    test "a group that counts this node is asked to repair it, over the nodes the group counts" do
      members_of = fn {:users, :b@h}, _timeout -> {:ok, [{:users, :b@h}, {:users, node()}], {:users, :b@h}} end

      assert Growth.join_target(:users, {:await, :b@h}, members_of: members_of) == {:repair, [:b@h, node()]}
    end

    test "a group that does not count it, or that cannot be read, is waited for" do
      for answer <- [{:ok, [{:users, :b@h}], {:users, :b@h}}, {:error, :noproc}, {:timeout, {:users, :b@h}}] do
        assert Growth.join_target(:users, {:await, :b@h}, members_of: fn _id, _t -> answer end) == {:await, :b@h}
      end

      raising = fn _id, _t -> raise "down" end
      assert Growth.join_target(:users, {:await, :b@h}, members_of: raising) == {:await, :b@h}
    end

    test "any other formation is answered as is" do
      assert Growth.join_target(:users, :silent) == :silent
      assert Growth.join_target(:users, :form) == :form
    end
  end

  describe "admit_now/6" do
    setup do
      :ets.delete_all_objects(Growth)
      :ok
    end

    # The seams of one admission tick, every add reported to the test.
    defp admit_opts(overrides \\ []) do
      test_pid = self()

      [
        flags_of: fn -> {:ok, [:batch_format]} end,
        capabilities_of: fn _joiner -> {:ok, [:batch_format, :producer_streams]} end,
        connected?: fn _joiner -> true end,
        add_member: fn name, joiner, members, add_opts ->
          send(test_pid, {:add, name, joiner, members, add_opts})
          :ok
        end
      ]
      |> Keyword.merge(overrides)
    end

    test "adds every missing node in turn, the members growing with each, under one budget" do
      log =
        capture_log(fn ->
          results = Growth.admit_now(UserMachine, :users, [:a@h], [:b@h, :c@h], [:a@h, :b@h, :c@h], admit_opts())
          assert results == %{b@h: :ok, c@h: :ok}
        end)

      assert_received {:add, :users, :b@h, [:a@h], add_opts}
      assert add_opts[:machine] == UserMachine
      assert add_opts[:on_foreign] == :refuse
      assert {:ok, left} = add_opts[:budget].()
      assert left <= 20_000
      assert_received {:add, :users, :c@h, [:a@h, :b@h], _add_opts}
      assert log =~ "b@h" and log =~ "c@h"
    end

    test "a joiner outside the configured list is refused and never added" do
      log =
        capture_log(fn ->
          assert Growth.admit_now(UserMachine, :users, [:a@h], [:x@h], [:a@h], admit_opts()) ==
                   %{x@h: {:refused, :not_configured}}
        end)

      refute_received {:add, _, _, _, _}
      assert log =~ "not_configured"
    end

    test "a joiner lacking an enabled flag's capability is refused, and the refusal is logged once" do
      opts = admit_opts(capabilities_of: fn _joiner -> {:ok, [:producer_streams]} end)

      log =
        capture_log(fn ->
          for _tick <- 1..3 do
            assert Growth.admit_now(UserMachine, :users, [:a@h], [:b@h], [:a@h, :b@h], opts) ==
                     %{b@h: {:refused, {:unsupported, [:batch_format]}}}
          end
        end)

      refute_received {:add, _, _, _, _}
      assert length(String.split(log, "batch_format")) == 2
    end

    test "a joiner on an older release, or one that times out, is refused that tick" do
      for answer <- [fn _ -> exit({:exception, :undef}) end, fn _ -> {:error, :timeout} end, fn _ -> :garbage end] do
        :ets.delete_all_objects(Growth)

        capture_log(fn ->
          assert Growth.admit_now(
                   UserMachine,
                   :users,
                   [:a@h],
                   [:b@h],
                   [:a@h, :b@h],
                   admit_opts(capabilities_of: answer)
                 ) ==
                   %{b@h: {:refused, :capabilities_unknown}}
        end)

        refute_received {:add, _, _, _, _}
      end
    end

    test "an unreadable flag store refuses, and is not kept for the next tick" do
      {:ok, reads} = Agent.start_link(fn -> 0 end)

      flags_of = fn ->
        Agent.update(reads, &(&1 + 1))
        {:error, :noproc}
      end

      capture_log(fn ->
        for _tick <- 1..2 do
          assert Growth.admit_now(UserMachine, :users, [:a@h], [:b@h], [:a@h, :b@h], admit_opts(flags_of: flags_of)) ==
                   %{b@h: {:refused, :flags_unknown}}
        end
      end)

      assert Agent.get(reads, & &1) == 2
    end

    test "the facts are read once per tick for every store admitting the same joiner" do
      {:ok, reads} = Agent.start_link(fn -> %{flags: 0, caps: 0} end)

      opts =
        admit_opts(
          flags_of: fn ->
            Agent.update(reads, &Map.update!(&1, :flags, fn n -> n + 1 end))
            {:ok, []}
          end,
          capabilities_of: fn _joiner ->
            Agent.update(reads, &Map.update!(&1, :caps, fn n -> n + 1 end))
            {:ok, []}
          end
        )

      capture_log(fn ->
        for name <- [:users, :acls, :ring], do: Growth.admit_now(UserMachine, name, [:a@h], [:b@h], [:a@h, :b@h], opts)
      end)

      assert Agent.get(reads, & &1) == %{flags: 1, caps: 1}
    end

    test "a joiner that is not connected is skipped without a remote call" do
      opts = admit_opts(connected?: fn _ -> false end, capabilities_of: fn _ -> flunk("asked the joiner") end)

      assert Growth.admit_now(UserMachine, :users, [:a@h], [:b@h], [:a@h, :b@h], opts) ==
               %{b@h: {:skipped, :not_connected}}
    end

    test "a foreign member is refused, logged with the reason, and the next joiners still tried" do
      add = fn
        _name, :b@h, _members, _opts -> {:error, {:foreign_member, "OLD"}}
        _name, :c@h, _members, _opts -> :ok
      end

      log =
        capture_log(fn ->
          assert Growth.admit_now(
                   UserMachine,
                   :users,
                   [:a@h],
                   [:b@h, :c@h],
                   [:a@h, :b@h, :c@h],
                   admit_opts(add_member: add)
                 ) ==
                   %{b@h: {:error, {:foreign_member, "OLD"}}, c@h: :ok}
        end)

      assert log =~ "foreign_member"
    end

    test "an add that raises, or answers something else, is an error of that joiner" do
      for add <- [fn _, _, _, _ -> raise "boom" end, fn _, _, _, _ -> :what end] do
        :ets.delete_all_objects(Growth)

        capture_log(fn ->
          assert %{b@h: {:error, _reason}} =
                   Growth.admit_now(UserMachine, :users, [:a@h], [:b@h], [:a@h, :b@h], admit_opts(add_member: add))
        end)
      end
    end

    test "by default reads the flags by a consistent read here, and the joiner's capabilities from the joiner" do
      test_pid = self()

      add = fn name, joiner, _members, _opts ->
        send(test_pid, {:add, name, joiner})
        :ok
      end

      # This node stands for the joiner: its own build advertises every capability an enabled flag can name.
      capture_log(fn ->
        opts = [add_member: add, connected?: fn _joiner -> true end]

        assert Growth.admit_now(UserMachine, :users, [:a@h], [node()], [:a@h, node()], opts) ==
                 %{node() => :ok}
      end)

      assert_received {:add, :users, joiner} when joiner == node()
    end

    test "a refusal's reason is logged without what changes from one failure to the next" do
      for reason <- [
            {:error, {:exception, :undef, [{:m, :f, 0, []}]}},
            {:exception, :undef, [{:m, :f, 1, []}]},
            {:exit, {{:noproc, :x}, [{:m, :f, 2, []}]}}
          ] do
        :ets.delete_all_objects(Growth)
        add = fn _name, _joiner, _members, _opts -> {:error, reason} end

        log =
          capture_log(fn ->
            Growth.admit_now(UserMachine, :users, [:a@h], [:b@h], [:a@h, :b@h], admit_opts(add_member: add))
          end)

        refute log =~ ":m, :f"
      end
    end

    test "two reasons that alternate are each logged once, not on every change" do
      args = [UserMachine, :users, [:a@h], [:b@h], [:a@h, :b@h]]
      unsupported = admit_opts(capabilities_of: fn _ -> {:ok, []} end)
      unknown = admit_opts(capabilities_of: fn _ -> {:error, :timeout} end)

      log =
        capture_log(fn ->
          for opts <- [unsupported, unknown, unsupported, unknown] do
            :ets.delete(Growth, {:fact, {:capabilities, :b@h}})
            apply(Growth, :admit_now, args ++ [opts])
          end
        end)

      assert length(String.split(log, "unsupported")) == 2
      assert length(String.split(log, "capabilities_unknown")) == 2
    end

    test "an admission after a refusal logs the refusal again if it comes back" do
      refuse = admit_opts(capabilities_of: fn _ -> {:ok, []} end)
      args = [UserMachine, :users, [:a@h], [:b@h], [:a@h, :b@h]]

      log =
        capture_log(fn ->
          apply(Growth, :admit_now, args ++ [refuse])
          :ets.delete(Growth, {:fact, {:capabilities, :b@h}})
          apply(Growth, :admit_now, args ++ [admit_opts(capabilities_of: fn _ -> {:ok, [:batch_format]} end)])
          :ets.delete(Growth, {:fact, {:capabilities, :b@h}})
          apply(Growth, :admit_now, args ++ [refuse])
        end)

      assert length(String.split(log, "unsupported")) == 3
    end
  end

  describe "admit/5" do
    setup do
      :ets.delete_all_objects(Growth)
      :ok
    end

    test "nothing missing starts nothing" do
      assert Growth.admit(UserMachine, :users, [node(), :b@h], [node(), :b@h], spawn: fn _ -> flunk("spawned") end) ==
               :ok
    end

    test "starts one task per store at a time, and the next tick once it is done" do
      test_pid = self()
      spawn = fn fun -> send(test_pid, {:spawned, fun}) end
      opts = [spawn: spawn, connected?: fn _ -> false end]

      assert Growth.admit(UserMachine, :users, [node()], [node(), :b@h], opts) == :started
      assert_received {:spawned, task}
      assert Growth.admit(UserMachine, :users, [node()], [node(), :b@h], opts) == :running
      assert Growth.admit(UserMachine, :acls, [node()], [node(), :b@h], opts) == :started
      assert_received {:spawned, _other}

      assert task.() == %{b@h: {:skipped, :not_connected}}
      assert Growth.admit(UserMachine, :users, [node()], [node(), :b@h], opts) == :started
    end

    test "a task that raises still lets the next tick start" do
      opts = [spawn: fn fun -> catch_error(fun.()) end, connected?: fn _ -> raise "boom" end]

      assert Growth.admit(UserMachine, :users, [node()], [node(), :b@h], opts) == :started
      assert Growth.admit(UserMachine, :users, [node()], [node(), :b@h], opts) == :started
    end

    test "runs on the task supervisor by default" do
      assert Growth.admit(UserMachine, :users, [node()], [node(), :nowhere@h]) == :started
    end

    test "a task that is gone without releasing its store does not hold it, and a live one does" do
      test_pid = self()
      gate = make_ref()

      spawn = fn fun ->
        Task.start(fn ->
          receive do
            ^gate -> fun.()
          end
        end)
      end

      assert Growth.in_task(:users, [spawn: spawn], fn -> send(test_pid, :ran) end) == :started
      [{_key, {pid, _token}}] = :ets.lookup(Growth, {:running, :users})
      assert is_pid(pid)
      assert Growth.in_task(:users, [spawn: spawn], fn -> :ok end) == :running

      # Killed before its `after` ran: the next caller takes the store over.
      ref = Process.monitor(pid)
      Process.exit(pid, :kill)
      assert_receive {:DOWN, ^ref, :process, ^pid, :killed}
      assert Growth.in_task(:users, [spawn: spawn], fn -> send(test_pid, :ran) end) == :started
      [{_key, {next, _token}}] = :ets.lookup(Growth, {:running, :users})
      send(next, gate)
      assert_receive :ran
      refute_received :ran
    end

    # The first caller's task ends before its spawn returns; a second caller claims the store meanwhile. The first
    # caller then records its task, which is gone: that must not land on the second caller's claim.
    test "a caller whose task ended at once never records it over the next caller's claim" do
      test_pid = self()
      long = spawn(fn -> receive(do: (:stop -> :ok)) end)
      on_exit(fn -> send(long, :stop) end)
      second_spawn = fn _fun -> {:ok, long} end

      first_spawn = fn fun ->
        {gone, ref} = spawn_monitor(fun)
        assert_receive {:DOWN, ^ref, :process, ^gone, _reason}
        send(test_pid, {:second, Growth.in_task(:users, [spawn: second_spawn], fn -> :ok end)})
        {:ok, gone}
      end

      assert Growth.in_task(:users, [spawn: first_spawn], fn -> :ok end) == :started
      assert_received {:second, :started}
      assert [{_key, {^long, _token}}] = :ets.lookup(Growth, {:running, :users})
      assert Growth.in_task(:users, [spawn: second_spawn], fn -> flunk("ran twice") end) == :running
    end

    test "a task the supervisor does not start releases its store at once" do
      refused = fn _fun -> {:error, :max_children} end
      assert Growth.in_task(:users, [spawn: refused], fn -> flunk("ran") end) == :started
      assert :ets.lookup(Growth, {:running, :users}) == []
      assert Growth.in_task(:users, [spawn: refused], fn -> flunk("ran") end) == :started
    end
  end

  describe "admit_now/6 and its budget" do
    test "a joiner the budget no longer reaches is left to the next tick, not checked" do
      opts = [
        budget_ms: 0,
        connected?: fn _ -> true end,
        flags_of: fn -> flunk("checked") end,
        capabilities_of: fn _ -> flunk("checked") end
      ]

      assert Growth.admit_now(UserMachine, :users, [node()], [:b@h, :c@h], [node(), :b@h, :c@h], opts) ==
               %{b@h: {:skipped, :budget}, c@h: {:skipped, :budget}}
    end
  end

  describe "foreign_peers/3 and local_groups/1" do
    test "names the peers running a store whose group does not count this node, sorted" do
      groups = %{
        b@h: %{users: {"U", [:b@h]}, ring: :undefined},
        c@h: %{users: {"U", [:c@h, node()]}},
        d@h: %{users: {"U", :unknown}},
        e@h: %{users: :undefined}
      }

      groups_of = fn peer, [:users, :ring] -> Map.fetch!(groups, peer) end

      assert Growth.foreign_peers([:users, :ring], [:e@h, :d@h, :c@h, :b@h, node()], groups_of: groups_of) == [:b@h]
    end

    test "a peer that does not answer, or answers garbage, is not foreign" do
      groups_of = fn
        :b@h, _names -> raise "nodedown"
        :c@h, _names -> :what
      end

      assert Growth.foreign_peers([:users], [:b@h, :c@h], groups_of: groups_of) == []
    end

    test "by default asks each peer over erpc, and an unreachable one is not foreign" do
      assert Growth.foreign_peers([:users], [:nowhere@h]) == []
    end

    test "a member registered here that does not run reports its nodes as unknown" do
      name = :"growth_stopped_#{System.unique_integer([:positive])}"
      {:ok, server_id} = RaCluster.start(Malachi.Cluster.RingMachine, name, [node()])
      on_exit(fn -> RaCluster.delete(name) end)
      :ok = :ra.stop_server(:default, server_id)

      assert {uid, :unknown} = Growth.local_groups([name])[name]
      assert is_binary(uid)
      :ok = :ra.restart_server(:default, server_id)
    end

    test "this node's own groups: unregistered names, and a running member with its nodes" do
      groups = Growth.local_groups([Malachi.LogUsers, :never_registered_here])

      assert groups[:never_registered_here] == :undefined
      assert {uid, nodes} = groups[Malachi.LogUsers]
      assert is_binary(uid)
      assert nodes == [node()]
    end
  end

  describe "nudge/2 and nudge_local/0" do
    test "asks every member but this node once, ignoring failures" do
      test_pid = self()

      erpc = fn member, module, fun, args, _timeout ->
        send(test_pid, {:nudged, member, module, fun, args})
        if member == :c@h, do: raise("undef"), else: :ok
      end

      assert Growth.nudge([:b@h, :c@h, :b@h, node()], erpc: erpc) == :ok
      assert_received {:nudged, :b@h, Growth, :nudge_local, []}
      assert_received {:nudged, :c@h, Growth, :nudge_local, []}
      refute_received {:nudged, _, _, _, _}
    end

    test "by default over erpc, an unreachable member ignored" do
      assert Growth.nudge([:nowhere@h]) == :ok
    end

    test "runs a pass of each local reconciler, in a task, and answers at once" do
      assert Growth.nudge_local() == :ok
    end
  end
end
