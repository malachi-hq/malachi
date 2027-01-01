defmodule Malachi.Cluster.RaClusterTest do
  # async: false: ra is global and stateful (one data dir, on-disk Raft logs).
  @moduledoc """
  The shared `ra` lifecycle, exercised through `Malachi.Cluster.RingMachine`. The point worth pinning
  is resume-first: a name this node has already started must be **restarted**, never re-formed over,
  which is what keeps a returning member from coming back amnesiac.
  """
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Malachi.Cluster.ControlPlaneGrowth
  alias Malachi.Cluster.HashRing
  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.Ring
  alias Malachi.Cluster.RingMachine
  alias Malachi.Cluster.RingServer
  alias Malachi.Cluster.RingTopology
  alias Malachi.Test.PollingHelper
  alias Malachi.Test.SilentRaMember

  defp start_cluster do
    name = :"racluster_#{System.unique_integer([:positive])}"
    {:ok, server_id} = RaCluster.start(RingMachine, name, [node()])
    on_exit(fn -> RaCluster.delete(name) end)
    {name, server_id}
  end

  defp seed_topology do
    {:ok, ring} = HashRing.add_vnode(HashRing.new(), :vn_a, 0)
    RingTopology.new(ring, %{vn_a: [node()]})
  end

  test "starts a cluster and addresses it through a real member" do
    {name, server_id} = start_cluster()

    assert server_id == {name, node()}
    assert RaCluster.ready?(server_id)
    assert RaCluster.leader?(server_id)
  end

  describe "a location: a cluster's members, in the order to try them" do
    test "a member that is gone passes the command and the read to the next" do
      {name, server_id} = start_cluster()
      location = [{name, :"gone@127.0.0.1"}, server_id]

      assert {:ok, :ok} = RaCluster.command(location, {:init, seed_topology()})
      assert {:ok, %{}} = RaCluster.query(location)
      assert {:ok, %RingTopology{}} = RingServer.topology(server_id)
      assert RaCluster.ready?(location)
    end

    test "with every member gone, the answer is the last one's, as one member's would be" do
      name = :"racluster_none_#{System.unique_integer([:positive])}"
      location = [{name, :"gone1@127.0.0.1"}, {name, :"gone2@127.0.0.1"}]

      assert RaCluster.command(location, :anything) == {:error, :nodedown}
      assert RaCluster.query(location) == {:error, :nodedown}
    end

    test "a timeout ends it: the command may have committed, and must not be sent again" do
      {_name, server_id} = start_cluster()
      silent = :"racluster_silent_#{System.unique_integer([:positive])}"
      {:ok, _pid} = SilentRaMember.start_link(silent)
      on_exit(fn -> SilentRaMember.stop(silent) end)
      location = [{silent, node()}, server_id]

      assert RaCluster.command(location, {:init, seed_topology()}, 100) == {:error, :timeout}
      assert RingServer.topology(server_id) == {:ok, :none}
      assert RaCluster.project(location, {:maps, :with, [[:ring]]}, 100) == {:error, :timeout}
    end

    test "an answer that is a refusal ends it too: only a member that could not take it passes it on" do
      {_name, server_id} = start_cluster()
      {_other, other_id} = start_cluster()
      assert {:ok, :ok} = RaCluster.command(server_id, {:init, seed_topology()})

      assert {:ok, {:error, _already}} = RaCluster.command([server_id, other_id], {:init, seed_topology()})
      assert RingServer.topology(other_id) == {:ok, :none}
    end
  end

  test "member_node/1 prefers the local node, else the first placement node" do
    remote = :"other@127.0.0.1"

    assert RaCluster.member_node([remote, node()]) == node()
    assert RaCluster.member_node([remote]) == remote
  end

  test "commands go through the log and the state reads back linearizably" do
    {_name, server_id} = start_cluster()
    topology = seed_topology()

    assert RaCluster.command(server_id, {:init, topology}) == {:ok, :ok}
    assert {:ok, %Ring{} = state} = RaCluster.query(server_id)
    assert Ring.topology(state) == {:ok, topology}
  end

  test "a machine refusal comes back as a reply, not as an unreachable-cluster error" do
    {_name, server_id} = start_cluster()
    {:ok, :ok} = RaCluster.command(server_id, {:init, seed_topology()})

    assert {:ok, {:error, {:exists, _stored}}} = RaCluster.command(server_id, {:init, seed_topology()})
  end

  test "local_query/2 projects the local replica's state" do
    {_name, server_id} = start_cluster()
    {:ok, :ok} = RaCluster.command(server_id, {:init, seed_topology()})

    assert {:ok, {:ok, _topology}} = RaCluster.local_query(server_id, &Ring.topology/1)
  end

  test "start/3 resumes a member it has already started instead of forming an empty one over it" do
    {name, server_id} = start_cluster()
    {:ok, :ok} = RaCluster.command(server_id, {:init, seed_topology()})

    :ok = :ra.stop_server(:default, server_id)
    assert {:ok, ^server_id} = RaCluster.start(RingMachine, name, [node()])

    assert {:ok, %Ring{} = state} = RaCluster.query(server_id)
    assert match?({:ok, _topology}, Ring.topology(state)), "a resumed member must keep its history"
  end

  test "resume/1 restarts a stopped member from its log, and forms nothing for a name never started here" do
    {_name, server_id} = start_cluster()
    {:ok, :ok} = RaCluster.command(server_id, {:init, seed_topology()})
    :ok = :ra.stop_server(:default, server_id)

    assert RaCluster.resume(server_id) == :ok
    assert {:ok, %Ring{} = state} = RaCluster.query(server_id)
    assert match?({:ok, _topology}, Ring.topology(state)), "a resumed member must keep its history"

    never = {:"never_started_#{System.unique_integer([:positive])}", node()}
    assert RaCluster.resume(never) == :not_hosted
    assert :ra_directory.uid_of(:default, elem(never, 0)) == :undefined
  end

  test "reconcile/3 is a no-op once the local server is up" do
    {name, server_id} = start_cluster()
    {:ok, :ok} = RaCluster.command(server_id, {:init, seed_topology()})

    assert RaCluster.reconcile(RingMachine, name, [node()]) == :ok
    assert {:ok, %Ring{} = state} = RaCluster.query(server_id)
    assert match?({:ok, _topology}, Ring.topology(state))
  end

  test "reconcile/3 forms the cluster when this node has not joined yet" do
    name = :"racluster_join_#{System.unique_integer([:positive])}"
    on_exit(fn -> RaCluster.delete(name) end)

    assert RaCluster.reconcile(RingMachine, name, [node()]) == :ok
    assert RaCluster.ready?({name, node()})
  end

  describe "start_awaited/4" do
    # Answers come off `answers` in order, one per try; the clock moves `step` ms per read.
    defp scripted(answers, step) do
      {:ok, script} = Agent.start_link(fn -> answers end)
      clock = :counters.new(1, [])
      test_pid = self()

      [
        start: fn -> Agent.get_and_update(script, fn [answer | rest] -> {answer, rest} end) end,
        now_ms: fn ->
          :counters.add(clock, 1, step)
          :counters.get(clock, 1)
        end,
        sleep: &send(test_pid, {:slept, &1}),
        retry_ms: 7
      ]
    end

    test "asks again while the member is awaited, and answers once it is local" do
      opts = scripted([{:awaiting, {:meta, :peer@h}}, {:awaiting, :silent}, {:ok, {:meta, node()}}], 1)

      assert RaCluster.start_awaited(RingMachine, :meta, [node()], [timeout_ms: 1_000] ++ opts) ==
               {:ok, {:meta, node()}}

      assert_received {:slept, 7}
      assert_received {:slept, 7}
      refute_received {:slept, _ms}
    end

    test "an answer other than awaited is returned at once" do
      opts = scripted([{:error, :system_not_started}], 1)

      assert RaCluster.start_awaited(RingMachine, :meta, [node()], [timeout_ms: 1_000] ++ opts) ==
               {:error, :system_not_started}

      refute_received {:slept, _ms}
    end

    test "a formation ra undid, or a member whose directory its cleanup already deleted, is asked again" do
      opts = scripted([{:error, :cluster_not_formed}, {:error, :enoent}, {:ok, {:meta, node()}}], 1)

      assert RaCluster.start_awaited(RingMachine, :meta, [node()], [timeout_ms: 1_000] ++ opts) ==
               {:ok, {:meta, node()}}

      assert_received {:slept, 7}
      assert_received {:slept, 7}

      opts = scripted(List.duplicate({:error, :cluster_not_formed}, 10), 40)

      assert RaCluster.start_awaited(RingMachine, :meta, [node()], [timeout_ms: 100] ++ opts) ==
               {:error, :cluster_not_formed}
    end

    # At a first formation, the member a peer's group counts here may be the one its `start_cluster` is creating:
    # the broker's boot only awaits it, and leaves a repair to the store's reconciler.
    test "start/5 with repair: false awaits a member the group counts here, and asks no member to repair it" do
      name = :"racluster_norepair_#{System.unique_integer([:positive])}"
      test_pid = self()
      members_of = fn {^name, :peer@h}, _timeout -> {:ok, [{name, :peer@h}, {name, node()}], {name, :peer@h}} end
      request_repair = fn _machine, ^name, members -> send(test_pid, {:repair, members}) && :peer@h end
      seams = [members_of: members_of, request_repair: request_repair]
      verdict = {:registered, [:peer@h]}

      assert RaCluster.start(RingMachine, name, [node(), :peer@h], verdict, [repair: false] ++ seams) ==
               {:awaiting, {name, :peer@h}}

      refute_received {:repair, _members}

      assert RaCluster.start(RingMachine, name, [node(), :peer@h], verdict, seams) == {:awaiting, {name, :peer@h}}
      assert_received {:repair, _members}
      refute :ra_directory.uid_of(:default, name) != :undefined
    end

    test "past the timeout the last awaited answer is returned" do
      opts = scripted(List.duplicate({:awaiting, :silent}, 10), 40)
      assert RaCluster.start_awaited(RingMachine, :meta, [node()], [timeout_ms: 100] ++ opts) == {:awaiting, :silent}
      assert_received {:slept, 7}
    end
  end

  describe "start/4 and reconcile/3 on a node with peers" do
    defp fresh_name, do: :"racluster_grow_#{System.unique_integer([:positive])}"

    defp registered?(name), do: :ra_directory.uid_of(:default, name) != :undefined

    test "a store another node registers is waited for, never created here" do
      name = fresh_name()

      assert RaCluster.start(RingMachine, name, [node(), :peer@nowhere], {:registered, [:peer@nowhere]}) ==
               {:awaiting, {name, :peer@nowhere}}

      refute registered?(name)
    end

    test "silence neither forms nor waits for a member" do
      name = fresh_name()

      assert RaCluster.start(RingMachine, name, [node(), :peer@nowhere], {:silent, [:peer@nowhere]}) ==
               {:awaiting, :silent}

      refute registered?(name)
    end

    test "a formation decided earlier is probed again, and a peer gone silent since does not form" do
      name = fresh_name()
      # A peer that sorts after this node, which is then the former and probes before it forms.
      assert RaCluster.start(RingMachine, name, [node(), :zz@nowhere], :none) == {:awaiting, :silent}
      refute registered?(name)
    end

    test "a node that is not the former waits for it, without probing" do
      name = fresh_name()
      assert RaCluster.start(RingMachine, name, [node(), :a@nowhere], :none) == {:awaiting, {name, :a@nowhere}}
      refute registered?(name)
    end

    test "the former does not form without agreement on the list, and says which node differs" do
      name = fresh_name()

      for {answer, expected} <- [
            {{:differs, %{zz@nowhere: [:zz@nowhere]}}, ["[:zz@nowhere]", "with #{inspect([node()])}"]},
            {{:unknown, [:zz@nowhere]}, ["zz@nowhere"]}
          ] do
        log =
          capture_log(fn ->
            assert RaCluster.start(RingMachine, name, [node()], :none, agreement: fn _nodes -> answer end) ==
                     {:awaiting, :silent}
          end)

        for text <- expected, do: assert(log =~ text)
      end

      refute registered?(name)
    end

    test "a formation of the same store already running here is awaited, not run twice" do
      name = fresh_name()
      test_pid = self()

      holder =
        Task.async(fn ->
          ControlPlaneGrowth.forming(name, fn ->
            send(test_pid, :held)
            receive do: (:done -> :released)
          end)
        end)

      assert_receive :held
      assert RaCluster.start(RingMachine, name, [node()], :none) == {:awaiting, {name, node()}}
      refute registered?(name)

      send(holder.pid, :done)
      assert Task.await(holder) == :released
    end

    test "a formation every node still agrees on forms" do
      name = fresh_name()
      on_exit(fn -> RaCluster.delete(name) end)

      assert RaCluster.start(RingMachine, name, [node()], :none) == {:ok, {name, node()}}
      assert RaCluster.ready?({name, node()})
    end

    test "a store started here before is resumed, whatever the verdict says" do
      {name, server_id} = start_cluster()
      :ok = :ra.stop_server(:default, server_id)

      assert RaCluster.start(RingMachine, name, [node(), :peer@nowhere], {:silent, [:peer@nowhere]}) ==
               {:ok, server_id}

      assert RaCluster.ready?(server_id)
    end

    test ":probe asks the configured nodes first: a node that cannot hear one never forms the store" do
      name = fresh_name()
      assert RaCluster.start(RingMachine, name, [node(), :peer@nowhere], :probe) == {:awaiting, :silent}
      refute registered?(name)
    end

    test ":probe forms at once for a node alone, and resumes a store started here before" do
      name = fresh_name()
      on_exit(fn -> RaCluster.delete(name) end)
      assert RaCluster.start(RingMachine, name, [node()], :probe) == {:ok, {name, node()}}

      :ok = :ra.stop_server(:default, {name, node()})
      assert RaCluster.start(RingMachine, name, [node(), :peer@nowhere], :probe) == {:ok, {name, node()}}
      assert RaCluster.ready?({name, node()})
    end

    test "reconcile/3 asks the peers in a task, and never creates a server over a cluster this node cannot see" do
      name = fresh_name()
      test_pid = self()
      later = [spawn: fn fun -> send(test_pid, {:spawned, fun}) end]

      assert RaCluster.reconcile(RingMachine, name, [node(), :peer@nowhere], later) == :ok
      assert_received {:spawned, probe}
      refute registered?(name)

      assert probe.() == {:awaiting, :silent}
      refute registered?(name)
    end

    test "reconcile/3 resumes a store started here before without a task, peers or not" do
      {name, server_id} = start_cluster()
      :ok = :ra.stop_server(:default, server_id)
      no_task = [spawn: fn _fun -> flunk("spawned") end]

      assert RaCluster.reconcile(RingMachine, name, [node(), :peer@nowhere], no_task) == :ok
      assert RaCluster.ready?(server_id)
    end

    test "reconcile/3 on the leader admits the configured nodes the group lacks, in a task, and answers at once" do
      {name, _server_id} = start_cluster()
      test_pid = self()
      opts = [spawn: fn fun -> send(test_pid, {:spawned, fun}) end, connected?: fn _ -> false end]

      assert RaCluster.reconcile(RingMachine, name, [node(), :peer@nowhere], opts) == :ok
      assert_received {:spawned, admission}
      assert admission.() == %{peer@nowhere: {:skipped, :not_connected}}
      assert {:ok, [{^name, member}], _leader} = :ra.members({name, node()})
      assert member == node()
    end
  end

  test "query/2 and ready?/2 bound the wait on a member that answers nothing" do
    # The production shape #178 is about: a peer that swallows the call instead of refusing it. The
    # default is ra's 5s, which is what used to be paid inside the broker's own loop; a caller that
    # serves clients passes a bound and reads the timeout as "did not answer".
    name = :"racluster_silent_#{System.unique_integer([:positive])}"
    {:ok, _pid} = SilentRaMember.start_link(name)
    on_exit(fn -> SilentRaMember.stop(name) end)
    server_id = {name, node()}

    {query_us, query_result} = :timer.tc(fn -> RaCluster.query(server_id, 150) end)
    {ready_us, ready_result} = :timer.tc(fn -> RaCluster.ready?(server_id, 150) end)

    assert query_result == {:error, :timeout}
    refute ready_result

    # Generous upper bounds: the point is that neither waited anywhere near ra's 5s default, not that
    # the scheduler hit 150ms on the nose.
    assert query_us < 2_000_000, "query/2 waited #{div(query_us, 1000)}ms with a 150ms bound"
    assert ready_us < 2_000_000, "ready?/2 waited #{div(ready_us, 1000)}ms with a 150ms bound"
  end

  test "ready?/2 over a location asks every server within the one timeout" do
    servers =
      for _ <- 1..3 do
        name = :"racluster_silent_#{System.unique_integer([:positive])}"
        {:ok, _pid} = SilentRaMember.start_link(name)
        on_exit(fn -> SilentRaMember.stop(name) end)
        {name, node()}
      end

    {ready_us, ready_result} = :timer.tc(fn -> RaCluster.ready?(servers, 300) end)

    refute ready_result
    # ra's own walk over a list gives each silent member the whole bound again, 900ms here
    assert ready_us < 600_000, "ready?/2 waited #{div(ready_us, 1000)}ms over three silent members"
  end

  test "ready?/2 over a location answers true from the first server that answers" do
    {name, server_id} = start_cluster()
    assert RaCluster.ready?([{name, :"gone@127.0.0.1"}, server_id], 1_000)
    refute RaCluster.ready?([], 1_000)
  end

  test "the arities without a timeout keep ra's own default" do
    # The 14 existing call sites must not change behaviour, so the default is pinned here rather than
    # left implicit. 5s is ra's `?DEFAULT_TIMEOUT`.
    name = :"racluster_default_#{System.unique_integer([:positive])}"
    {:ok, _pid} = SilentRaMember.start_link(name)
    on_exit(fn -> SilentRaMember.stop(name) end)

    {elapsed_us, result} = :timer.tc(fn -> RaCluster.query({name, node()}) end)

    assert result == {:error, :timeout}
    assert elapsed_us >= 4_000_000, "query/1 gave up after #{div(elapsed_us, 1000)}ms, before ra's 5s default"
  end

  test "command/2 and query/2 report an unreachable cluster rather than blocking" do
    absent = {:"racluster_gone_#{System.unique_integer([:positive])}", node()}

    assert {:error, _reason} = RaCluster.command(absent, {:init, seed_topology()})
    assert {:error, _reason} = RaCluster.query(absent)
    assert {:error, _reason} = RaCluster.local_query(absent, &Ring.topology/1)
  end

  test "delete/1 accepts a bare cluster name as the local member, and reports a cluster that is not there" do
    name = :"racluster_del_#{System.unique_integer([:positive])}"
    {:ok, server_id} = RaCluster.start(RingMachine, name, [node()])
    {:ok, :ok} = RaCluster.command(server_id, {:init, seed_topology()})

    assert RaCluster.delete(name) == :ok
    refute RaCluster.ready?(server_id)

    assert {:error, _reason} = RaCluster.delete(:"racluster_never_#{System.unique_integer([:positive])}")
  end

  test "ready?/2 and leader?/1 answer false for a cluster that does not exist" do
    absent = {:"racluster_absent_#{System.unique_integer([:positive])}", node()}

    refute RaCluster.ready?(absent)
    refute RaCluster.leader?(absent)
  end

  test "leader?/2 honours the timeout it is given" do
    {_name, server_id} = start_cluster()

    assert RaCluster.leader?(server_id, 1_000)
  end

  describe "local_member?/1" do
    test "answers true for a cluster this node hosts a member of" do
      {_name, server_id} = start_cluster()

      assert RaCluster.local_member?(server_id)
    end

    test "answers false for a cluster that was never started here, without raising" do
      absent = {:"racluster_never_started_#{System.unique_integer([:positive])}", node()}

      refute RaCluster.local_member?(absent)
    end

    test "answers false once the member is gone, though ra clears it on the member's own way out" do
      {name, server_id} = start_cluster()
      assert RaCluster.local_member?(server_id)

      :ok = RaCluster.delete(name)

      # `ra` clears the entry from the member process as it terminates, which is asynchronous to the
      # deletion being committed. The lag is harmless to the caller: a vnode that still looks hosted
      # for a moment is asked for leadership (the server is gone, so: no) and checked for a machine
      # version (no counters, so: last status kept, no false alarm).
      assert PollingHelper.wait_until(fn -> not RaCluster.local_member?(server_id) end, timeout: 2_000)
    end

    test "answers false for a member of the same cluster on another node" do
      {name, _server_id} = start_cluster()

      # the question is always "do *I* host it", so the node in the server id is what decides
      refute RaCluster.local_member?({name, :"elsewhere@127.0.0.1"})
    end
  end
end
