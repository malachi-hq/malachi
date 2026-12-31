defmodule Malachi.Cluster.ServingGateTest do
  # async: false: one test starts a real `ra` member, and ra is global and stateful.
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Malachi.Cluster.ControlPlaneGrowth
  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.ServingGate
  alias Malachi.Test.PollingHelper

  @early ControlPlaneGrowth.names(nil)
  # what a node of the unsharded control plane `:meta` runs, and of a sharded one
  @unsharded @early ++ [Malachi.LogRing, :meta]
  @sharded @early ++ [Malachi.LogRing, Malachi.LogLease]
  @peer :b@h

  # A role seam over an Agent holding `name => role`, every name absent being `:unregistered`.
  defp roles(initial) do
    {:ok, agent} = Agent.start_link(fn -> initial end)
    {agent, fn name -> Agent.get(agent, &Map.get(&1, name, :unregistered)) end}
  end

  defp voters(names), do: Map.new(names, &{&1, :voter})

  # A probe seam answering, for `@peer`, the uid it registers for each name in `registered`, and nothing for this
  # node; `silent?` makes `@peer` answer nothing at all.
  defp probe(registered, silent? \\ false) do
    fn
      @peer, _names when silent? -> {:error, :nodedown}
      @peer, names -> {:ok, Map.new(names, &{&1, if(&1 in registered, do: "UID", else: :undefined)})}
      _self, names -> {:ok, Map.new(names, &{&1, :undefined})}
    end
  end

  describe "joiner?/3" do
    test "a node alone never waits" do
      {_agent, role} = roles(%{})
      refute ServingGate.joiner?(:meta, [node()], role: role)
    end

    test "a node with a voter, or a member still starting, of every store its control plane runs passes" do
      for stores <- [@unsharded, @sharded] do
        {_agent, role} = roles(voters(stores))
        refute ServingGate.joiner?(:meta, [node(), @peer], role: role)

        {_agent, role} = roles(Map.new(stores, &{&1, :unknown}))
        refute ServingGate.joiner?(:meta, [node(), @peer], role: role)
      end

      # with no control plane, only the early stores
      {_agent, role} = roles(voters(@early))
      refute ServingGate.joiner?(nil, [node(), @peer], role: role)
    end

    test "a node admitted to the early stores but not yet to the ring or the metadata waits, so it forms neither" do
      {_agent, role} = roles(voters(@early))
      assert ServingGate.joiner?(:meta, [node(), @peer], role: role)

      {_agent, role} = roles(voters(@early ++ [Malachi.LogRing]))
      assert ServingGate.joiner?(:meta, [node(), @peer], role: role)
    end

    test "a node lacking one, or holding a non-voter of one, waits" do
      {_agent, role} = roles(Map.delete(voters(@early), Malachi.LogUsers))
      assert ServingGate.joiner?(:meta, [node(), @peer], role: role)

      {_agent, role} = roles(Map.put(voters(@early), Malachi.LogAcls, :promotable))
      assert ServingGate.joiner?(:meta, [node(), @peer], role: role)
    end
  end

  describe "a member no leader ever wrote to" do
    test "holds the node, unlike one that is still starting" do
      for name <- @unsharded do
        {_agent, role} = roles(Map.put(voters(@unsharded), name, :forming))
        assert ServingGate.joiner?(:meta, [node(), @peer], role: role, served?: fn -> false end)
        refute ServingGate.joiner?(:meta, [node()], role: role, served?: fn -> false end)
      end
    end

    test "does not hold a node that has served, which starts as it did before, except for the ring and the metadata" do
      for name <- @early do
        {_agent, role} = roles(Map.put(voters(@unsharded), name, :forming))
        opts = [role: role, served?: fn -> true end, probe: fn _, _ -> flunk("probed") end]
        refute ServingGate.joiner?(:meta, [node(), @peer], opts)
        assert ServingGate.await(:meta, [node(), @peer], opts) == :ok
      end

      for name <- [Malachi.LogRing, :meta] do
        {_agent, role} = roles(Map.put(voters(@unsharded), name, :forming))
        assert ServingGate.joiner?(:meta, [node(), @peer], role: role, served?: fn -> true end)
      end
    end

    test "is passed once this node is found to have served, even after it began to wait" do
      {_agent, role} = roles(Map.put(voters(@unsharded), Malachi.LogAcls, :forming))
      {:ok, asked} = Agent.start_link(fn -> 0 end)
      served? = fn -> Agent.get_and_update(asked, &{&1 > 4, &1 + 1}) end

      capture_log(fn ->
        assert ServingGate.await(:meta, [node(), @peer],
                 role: role,
                 served?: served?,
                 probe: probe(@unsharded),
                 start: fn _machine, name, _nodes, _verdict -> {:ok, {name, node()}} end,
                 nudge: fn _members -> :ok end,
                 poll_ms: 1
               ) == :ok
      end)
    end

    test "is waited for until it holds something, said once, and is no replica target meanwhile" do
      test_pid = self()

      stores =
        Map.merge(voters(@early), %{Malachi.LogRing => :forming, :meta => :forming, Malachi.LogUsers => :forming})

      {agent, role} = roles(stores)
      {:ok, passes} = Agent.start_link(fn -> 0 end)

      start = fn _machine, name, _nodes, {:registered, [@peer]} ->
        pass = Agent.get_and_update(passes, &{&1, &1 + 1})
        send(test_pid, {:start, name, pass})
        if pass >= 9, do: Agent.update(agent, &Map.put(&1, name, :voter))
        {:ok, {name, node()}}
      end

      on_target = fn -> send(test_pid, {:target, role.(Malachi.LogRing), role.(:meta)}) end

      log =
        capture_log(fn ->
          assert ServingGate.await(:meta, [node(), @peer],
                   role: role,
                   probe: probe(@unsharded),
                   start: start,
                   nudge: fn _members -> :ok end,
                   on_target: on_target,
                   served?: fn -> false end,
                   poll_ms: 1
                 ) == :ok
        end)

      for name <- [Malachi.LogUsers, Malachi.LogRing, :meta],
          do: assert(length(String.split(log, "store #{inspect(name)} never received anything")) == 2)

      refute_received {:target, :forming, _meta}
      refute_received {:target, _ring, :forming}
    end
  end

  describe "await/3" do
    test "passes at once when not a joiner, without probing" do
      {_agent, role} = roles(voters(@unsharded))
      assert ServingGate.await(:meta, [node(), @peer], role: role, probe: fn _, _ -> flunk("probed") end) == :ok
    end

    test "waits until a member adds this node to every store, nudging the members, and logs once per store" do
      test_pid = self()
      {agent, role} = roles(%{})
      registered = @early ++ [Malachi.LogRing, :meta]

      # The admission lands after a few passes: every store this node starts is then a voter.
      {:ok, passes} = Agent.start_link(fn -> 0 end)

      start = fn _machine, name, _nodes, verdict ->
        send(test_pid, {:start, name, verdict})

        if Agent.get_and_update(passes, &{&1, &1 + 1}) >= 2 * length(registered),
          do: Agent.update(agent, &Map.put(&1, name, :voter))

        {:awaiting, {name, @peer}}
      end

      nudge = fn members -> send(test_pid, {:nudged, members}) end

      log =
        capture_log(fn ->
          assert ServingGate.await(:meta, [node(), @peer],
                   role: role,
                   probe: probe(registered),
                   start: start,
                   nudge: nudge,
                   poll_ms: 1,
                   nudge_ms: 0
                 ) == :ok
        end)

      assert_received {:nudged, [@peer]}
      assert_received {:start, Malachi.LogUsers, {:registered, [@peer]}}
      # the lease no node registers is formed later by the boot, never here
      refute_received {:start, Malachi.LogLease, _}
      assert length(String.split(log, "Malachi.LogUsers")) == 2
      assert log =~ "starts serving"
    end

    test "says that it waits for the former when no node registers a store and another node forms it" do
      for {former, expected} <- [{:a@h, "waits for :a@h"}, {:zz@h, "silence never forms"}] do
        {agent, role} = roles(Map.delete(voters(@unsharded), Malachi.LogUsers))

        start = fn _machine, name, _nodes, :none ->
          Process.put(:tries, Process.get(:tries, 0) + 1)
          if rem(Process.get(:tries), 3) == 0, do: Agent.update(agent, &Map.put(&1, name, :voter))
        end

        none = fn _node, names -> {:ok, Map.new(names, &{&1, :undefined})} end

        log =
          capture_log(fn ->
            assert ServingGate.await(:meta, [node(), former], role: role, probe: none, start: start, poll_ms: 1) == :ok
          end)

        assert length(String.split(log, expected)) == 2
      end
    end

    test "becomes a replica target once, when it registers the ring and the metadata, and not before" do
      test_pid = self()
      {agent, role} = roles(voters(@early))
      {:ok, passes} = Agent.start_link(fn -> 0 end)

      # The ring is created here (promotable) on the second pass, the metadata on the fourth; both are voters later.
      start = fn _machine, name, _nodes, _verdict ->
        pass = Agent.get_and_update(passes, &{&1, &1 + 1})
        if name == Malachi.LogRing and pass >= 2, do: Agent.update(agent, &Map.put_new(&1, name, :promotable))
        if name == :meta and pass >= 4, do: Agent.update(agent, &Map.put_new(&1, name, :promotable))
        if pass >= 10, do: Agent.update(agent, &Map.put(&1, name, :voter))
        {:awaiting, {name, @peer}}
      end

      on_target = fn ->
        send(test_pid, {:target, Agent.get(agent, &Map.take(&1, [Malachi.LogRing, :meta]))})
      end

      capture_log(fn ->
        assert ServingGate.await(:meta, [node(), @peer],
                 role: role,
                 probe: probe(@unsharded),
                 start: start,
                 nudge: fn _members -> :ok end,
                 on_target: on_target,
                 poll_ms: 1
               ) == :ok
      end)

      assert_received {:target, held}
      assert Enum.sort(Map.keys(held)) == Enum.sort([Malachi.LogRing, :meta])
      refute_received {:target, _}
    end

    test "a sharded control plane is a replica target with the ring and the lease, not the unsharded metadata" do
      test_pid = self()

      {_agent, role} =
        roles(Map.merge(voters(@early), %{Malachi.LogRing => :promotable, Malachi.LogLease => :promotable}))

      start = fn _machine, name, _nodes, _verdict -> {:awaiting, {name, @peer}} end

      task =
        Task.async(fn ->
          capture_log(fn ->
            ServingGate.await(:meta, [node(), @peer],
              role: role,
              probe: probe(@sharded),
              start: start,
              nudge: fn _members -> :ok end,
              on_target: fn -> send(test_pid, :target) end,
              poll_ms: 1
            )
          end)
        end)

      assert_receive :target, 1_000
      assert Task.shutdown(task, :brutal_kill) == nil
    end

    test "never a replica target while it has not registered the ring" do
      {_agent, role} = roles(Map.put(voters(@early), :meta, :promotable))
      start = fn _machine, name, _nodes, _verdict -> {:awaiting, {name, @peer}} end

      task =
        Task.async(fn ->
          capture_log(fn ->
            ServingGate.await(:meta, [node(), @peer],
              role: role,
              probe: probe(@unsharded),
              start: start,
              nudge: fn _members -> :ok end,
              on_target: fn -> flunk("a replica target without the ring") end,
              poll_ms: 1
            )
          end)
        end)

      assert Task.yield(task, 200) == nil
      Task.shutdown(task, :brutal_kill)
    end

    test "silence is waited for, and never formed" do
      test_pid = self()
      {agent, role} = roles(%{})
      {:ok, rounds} = Agent.start_link(fn -> 0 end)

      # The peer answers nothing for a few rounds, then answers that it registers nothing: every early store forms.
      probe = fn node, names ->
        round = Agent.get_and_update(rounds, &{&1, &1 + 1})
        if node == @peer and round < 6, do: {:error, :nodedown}, else: probe([]).(node, names)
      end

      start = fn _machine, name, _nodes, verdict ->
        send(test_pid, {:start, name, verdict})
        Agent.update(agent, &Map.put(&1, name, :voter))
        {:ok, {name, node()}}
      end

      log =
        capture_log(fn ->
          assert ServingGate.await(:meta, [node(), @peer], role: role, probe: probe, start: start, poll_ms: 1) == :ok
        end)

      for name <- @early, do: assert_received({:start, ^name, :none})
      refute_received {:start, _name, {:silent, _}}
      assert log =~ "silence never forms"
    end

    test "never waits for the lease of an unsharded control plane, nor the metadata of a sharded one" do
      # A peer runs the one, the other is registered nowhere and a third node never answers: the other is not
      # this control plane's, and silence about it must not hold this node.
      third = :c@h

      for {runs, other} <- [{:meta, Malachi.LogLease}, {Malachi.LogLease, :meta}] do
        test_pid = self()
        {agent, role} = roles(voters(@early ++ [Malachi.LogRing]))

        probe = fn
          ^third, _names -> {:error, :nodedown}
          node, names -> probe([runs]).(node, names)
        end

        start = fn _machine, name, _nodes, verdict ->
          send(test_pid, {:start, name, verdict})
          Agent.update(agent, &Map.put(&1, name, :voter))
          {:ok, {name, node()}}
        end

        capture_log(fn ->
          assert ServingGate.await(:meta, [node(), @peer, third], role: role, probe: probe, start: start, poll_ms: 1) ==
                   :ok
        end)

        assert_received {:start, ^runs, {:registered, [@peer]}}
        refute_received {:start, ^other, _}
      end
    end

    test "still waits for both while neither is registered anywhere and a node does not answer" do
      {_agent, role} = roles(voters(@early ++ [Malachi.LogRing]))
      probe = fn node, names -> probe([], node == @peer).(node, names) end

      task =
        Task.async(fn ->
          capture_log(fn -> ServingGate.await(:meta, [node(), @peer], role: role, probe: probe, poll_ms: 1) end)
        end)

      assert Task.yield(task, 200) == nil
      Task.shutdown(task, :brutal_kill)
    end
  end

  describe "boot_verdicts/3" do
    test "nothing to ask for a node alone" do
      assert ServingGate.boot_verdicts(:meta, [node()], probe: fn _, _ -> flunk("probed") end) == %{}
    end

    test "nothing to ask when every early store was started here: each is only resumed" do
      assert ServingGate.boot_verdicts(nil, [node(), @peer], probe: fn _, _ -> flunk("probed") end) ==
               Map.new(ControlPlaneGrowth.names(nil), &{&1, :registered})
    end

    test "asks the early stores this node never started, once, and logs the nodes that did not answer" do
      registered? = &(&1 != Malachi.LogUsers and &1 != Malachi.LogAcls)
      resumed = Map.new(ControlPlaneGrowth.names(nil) -- [Malachi.LogUsers, Malachi.LogAcls], &{&1, :registered})

      assert ServingGate.boot_verdicts(:meta, [node(), @peer],
               probe: probe([Malachi.LogUsers]),
               registered?: registered?
             ) ==
               Map.merge(resumed, %{Malachi.LogUsers => {:registered, [@peer]}, Malachi.LogAcls => :none})

      log =
        capture_log(fn ->
          assert ServingGate.boot_verdicts(:meta, [node(), @peer], probe: probe([], true), registered?: registered?) ==
                   Map.merge(resumed, %{Malachi.LogUsers => {:silent, [@peer]}, Malachi.LogAcls => {:silent, [@peer]}})
        end)

      assert log =~ "b@h"
    end
  end

  describe "local_role/1" do
    test "a store never started here is unregistered, and one running here is a voter" do
      assert ServingGate.local_role(:never_started_here) == :unregistered
      assert ServingGate.local_role(Malachi.LogUsers) == :voter
    end

    test "a voter is forming until its group elects a leader, and a restarted one never is" do
      name = :"gate_forming_#{System.unique_integer([:positive])}"
      server_id = {name, node()}
      machine = {:module, Malachi.Cluster.RingMachine, %{}}
      :ok = :ra.start_server(:default, name, server_id, machine, [server_id])
      on_exit(fn -> RaCluster.delete(name) end)

      PollingHelper.wait_until!(fn -> ServingGate.local_role(name) == :forming end)
      :ok = :ra.trigger_election(server_id)
      PollingHelper.wait_until!(fn -> ServingGate.local_role(name) == :voter end)

      :ok = :ra.stop_server(:default, server_id)
      :ok = :ra.restart_server(:default, server_id)
      seen = for _ <- 1..200, uniq: true, do: ServingGate.local_role(name)
      assert seen -- [:unknown, :voter] == []
    end

    test "a store started here that does not run has an unknown role" do
      name = :"gate_stopped_#{System.unique_integer([:positive])}"
      {:ok, server_id} = RaCluster.start(Malachi.Cluster.RingMachine, name, [node()])
      :ok = :ra.stop_server(:default, server_id)

      assert ServingGate.local_role(name) == :unknown
      :ok = :ra.restart_server(:default, server_id)
      RaCluster.delete(name)
    end
  end
end
