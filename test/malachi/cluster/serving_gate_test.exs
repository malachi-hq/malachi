defmodule Malachi.Cluster.ServingGateTest do
  # async: false: one test starts a real `ra` member, and ra is global and stateful.
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Malachi.Cluster.ControlPlaneGrowth
  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.ServingGate

  @early ControlPlaneGrowth.names(nil)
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

    test "a node with a voter, or a member still starting, of every early store passes" do
      {_agent, role} = roles(voters(@early))
      refute ServingGate.joiner?(:meta, [node(), @peer], role: role)

      {_agent, role} = roles(Map.new(@early, &{&1, :unknown}))
      refute ServingGate.joiner?(:meta, [node(), @peer], role: role)
    end

    test "a node lacking one, or holding a non-voter of one, waits" do
      {_agent, role} = roles(Map.delete(voters(@early), Malachi.LogUsers))
      assert ServingGate.joiner?(:meta, [node(), @peer], role: role)

      {_agent, role} = roles(Map.put(voters(@early), Malachi.LogAcls, :promotable))
      assert ServingGate.joiner?(:meta, [node(), @peer], role: role)
    end
  end

  describe "await/3" do
    test "passes at once when not a joiner, without probing" do
      {_agent, role} = roles(voters(@early))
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
  end

  describe "boot_verdicts/3" do
    test "nothing to ask for a node alone" do
      assert ServingGate.boot_verdicts(:meta, [node()], probe: fn _, _ -> flunk("probed") end) == %{}
    end

    test "nothing to ask when every early store was started here" do
      assert ServingGate.boot_verdicts(nil, [node(), @peer], probe: fn _, _ -> flunk("probed") end) == %{}
    end

    test "asks the early stores this node never started, once, and logs the nodes that did not answer" do
      registered? = &(&1 != Malachi.LogUsers and &1 != Malachi.LogAcls)

      assert ServingGate.boot_verdicts(:meta, [node(), @peer],
               probe: probe([Malachi.LogUsers]),
               registered?: registered?
             ) ==
               %{Malachi.LogUsers => {:registered, [@peer]}, Malachi.LogAcls => :none}

      log =
        capture_log(fn ->
          assert ServingGate.boot_verdicts(:meta, [node(), @peer], probe: probe([], true), registered?: registered?) ==
                   %{Malachi.LogUsers => {:silent, [@peer]}, Malachi.LogAcls => {:silent, [@peer]}}
        end)

      assert log =~ "b@h"
    end
  end

  describe "local_role/1" do
    test "a store never started here is unregistered, and one running here is a voter" do
      assert ServingGate.local_role(:never_started_here) == :unregistered
      assert ServingGate.local_role(Malachi.LogUsers) == :voter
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
