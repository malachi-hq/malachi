defmodule Malachi.Cluster.GroupRecoveryMultinodeTest do
  @moduledoc """
  The states a first formation can stop in, built over real `ra` on real BEAM nodes, and what
  `Malachi.Cluster.GroupRecovery` makes of each: a group nothing was ever written to is completed, and a member
  that holds something, or that cannot be read, is left exactly as it was.

  async: false and tagged, like every test that starts peer nodes.
  """
  use ExUnit.Case, async: false

  @moduletag :multinode
  @moduletag timeout: 300_000

  alias Malachi.Cluster.ControlPlaneGrowth
  alias Malachi.Cluster.GroupRecovery
  alias Malachi.Cluster.HashRing
  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.RingMachine
  alias Malachi.Cluster.RingServer
  alias Malachi.Cluster.RingTopology
  alias Malachi.Cluster.ServingGate
  alias Malachi.Cluster.VnodeMember
  alias Malachi.Test.RaPeers
  alias Malachi.Test.TmpDir

  setup do
    :ok = RaPeers.ensure_distribution()
    peers = Enum.sort_by(for(_ <- 1..3, do: RaPeers.start(nil)), & &1.node)
    dir = TmpDir.path("malachi_group_recovery")

    on_exit(fn ->
      File.rm_rf!(dir)

      for peer <- peers do
        RaPeers.stop(peer)
        File.rm_rf!(peer.data_dir)
      end
    end)

    nodes = Enum.map(peers, & &1.node)
    for node <- nodes, do: configure(node, nodes, dir)
    %{peers: peers, nodes: nodes, dir: dir, name: :"recovery_#{System.unique_integer([:positive])}"}
  end

  defp configure(node, nodes, dir) do
    for other <- nodes, do: true = :erpc.call(node, Node, :connect, [other])
    :ok = :erpc.call(node, Application, :put_env, [:malachi, :log_nodes, nodes])
    :ok = :erpc.call(node, Application, :put_env, [:malachi, :log_data_dir, data_dir(dir, node)])
  end

  defp data_dir(dir, node), do: Path.join(dir, Atom.to_string(node))

  # A member of `name` over `nodes` on `node`, as `:ra.start_cluster` creates it, before any election.
  defp create(node, name, nodes, membership \\ :voter) do
    ids = for member <- nodes, do: {name, member}
    config = %{id: {name, node}, uid: :ra.new_uid(Atom.to_string(name)), membership: membership}
    :ok = :erpc.call(node, :ra, :start_server, [:default, name, config, {:module, RingMachine, %{}}, ids])
  end

  # A formed group, `write?` a command to it, then every member but the one on `keep` deleted.
  defp lone_member(name, nodes, keep, write?) do
    {:ok, _member} = RaCluster.start(RingMachine, name, nodes)
    id = {name, keep}
    if write?, do: :ok = RingServer.init(id, topology(keep))
    %{commit_index: committed} = overview(id)
    # What it wrote is on the member kept, not only on a quorum of the others.
    true = RaPeers.eventually(fn -> overview(id).last_applied >= max(committed, 1) end)
    for node <- nodes -- [keep], do: :ok = :ra.force_delete_server(:default, {name, node})
    id
  end

  defp overview(id) do
    {:ok, overview, _leader} = :ra.member_overview(id)
    overview
  end

  defp topology(node) do
    {:ok, ring} = HashRing.add_vnode(HashRing.new(), :vn_a, 0)
    RingTopology.new(ring, %{vn_a: [node]})
  end

  defp uids(nodes, name), do: Map.new(nodes, &{&1, :erpc.call(&1, :ra_directory, :uid_of, [:default, name])})

  defp run(node, name, nodes), do: :erpc.call(node, GroupRecovery, :run_alone, [RingMachine, name, nodes], 60_000)

  defp led?(name, nodes), do: match?({:ok, _}, RaCluster.query(for(n <- nodes, do: {name, n}), 1_000))

  defp settled?(node, name), do: :erpc.call(node, GroupRecovery, :settled?, [name])

  test "a lone member nothing was written to is completed, new or holding elections, running or stopped", ctx do
    [former, other | _] = ctx.nodes

    for {kind, running?, keep} <- [
          {:new, true, other},
          {:new, false, other},
          {:elected, true, other},
          {:elected, false, other},
          {:new, true, former},
          {:elected, false, former}
        ] do
      name = :"#{ctx.name}_#{kind}_#{running?}_#{keep == former}"

      if kind == :new, do: create(keep, name, ctx.nodes), else: lone_member(name, ctx.nodes, keep, false)
      unless running?, do: :ok = :ra.stop_server(:default, {name, keep})
      %{^keep => uid} = uids(ctx.nodes, name)

      assert run(former, name, ctx.nodes) == {:completed, ctx.nodes -- [keep]}
      assert RaPeers.eventually(fn -> led?(name, ctx.nodes) end)

      registered = uids(ctx.nodes, name)
      assert registered[keep] == uid
      refute :undefined in Map.values(registered)

      assert {:ok, info, _leader} = :ra.members_info({name, former})
      assert Enum.sort(for({{_name, node}, _info} <- info, do: node)) == ctx.nodes
      assert RaPeers.eventually(fn -> settled?(former, name) end)
      assert run(former, name, ctx.nodes) == :settled
      assert RingServer.init({name, former}, topology(former)) == :ok
    end
  end

  test "a lone member that holds a command is refused, and keeps its uid and what it holds", ctx do
    [former, other | _] = ctx.nodes

    for running? <- [true, false] do
      name = :"#{ctx.name}_held_#{running?}"
      {_name, _node} = id = lone_member(name, ctx.nodes, other, true)
      held = RaPeers.local_state(other, name)
      before = uids(ctx.nodes, name)
      unless running?, do: :ok = :ra.stop_server(:default, id)

      assert run(former, name, ctx.nodes) == {:refuse, :held, [other], ctx.nodes -- [other]}
      assert uids(ctx.nodes, name) == before
      assert RaPeers.local_state(other, name) == held
    end
  end

  # The former went down after it created the members and before it called the election.
  test "members that all exist and never called an election stay without a leader until one is called", ctx do
    [former | _] = ctx.nodes
    for node <- ctx.nodes, do: create(node, ctx.name, ctx.nodes)
    registered = uids(ctx.nodes, ctx.name)

    # The former is back, its member stopped, and waiting alone elects nobody.
    :ok = :erpc.call(former, :ra, :stop_server, [:default, {ctx.name, former}])
    :ok = :erpc.call(former, RaCluster, :resume, [{ctx.name, former}])
    refute RaPeers.eventually(fn -> led?(ctx.name, ctx.nodes) end, 5_000)

    assert run(former, ctx.name, ctx.nodes) == {:completed, []}
    assert RaPeers.eventually(fn -> led?(ctx.name, ctx.nodes) end)
    assert uids(ctx.nodes, ctx.name) == registered
  end

  test "a former restarted halfway through the formation finds the group and completes it", ctx do
    [former, second, third] = ctx.nodes
    for node <- [former, second], do: create(node, ctx.name, ctx.nodes)
    former_peer = Enum.find(ctx.peers, &(&1.node == former))
    RaPeers.restart(former_peer, nil, [])
    configure(former, ctx.nodes, ctx.dir)

    # Two of three are a quorum: the election is enough, and the third is left to the repair of a counted member.
    assert run(former, ctx.name, ctx.nodes) == {:completed, []}
    assert RaPeers.eventually(fn -> led?(ctx.name, ctx.nodes) end)
    assert uids(ctx.nodes, ctx.name)[third] == :undefined
  end

  test "nothing changes while a node does not answer, or no node registers the store", ctx do
    [former, other | _] = ctx.nodes
    assert run(former, ctx.name, ctx.nodes) == {:wait, :unregistered}

    gone = :"zz_gone@127.0.0.1"
    configured = ctx.nodes ++ [gone]
    create(other, ctx.name, configured)
    before = uids(ctx.nodes, ctx.name)

    assert run(former, ctx.name, configured) == {:wait, {:silent, [gone]}}
    assert uids(ctx.nodes, ctx.name) == before
  end

  test "a member of a group with other nodes, and one that is not a voter, are left alone", ctx do
    [former, other | _] = ctx.nodes
    differs = :"#{ctx.name}_differs"
    create(other, differs, [former, other])
    assert run(former, differs, ctx.nodes) == {:wait, {:group_differs, %{other => [former, other]}}}

    promotable = :"#{ctx.name}_promotable"
    create(other, promotable, ctx.nodes, :promotable)
    assert run(former, promotable, ctx.nodes) == {:wait, {:not_voter, [other]}}
    for name <- [differs, promotable], do: assert(uids(ctx.nodes, name)[former] == :undefined)
  end

  test "a node that holds segments refuses the completion of a group nothing was written to", ctx do
    [former, other, third] = ctx.nodes
    create(other, ctx.name, ctx.nodes)
    File.mkdir_p!(Path.join(data_dir(ctx.dir, third), "events-r0-s0"))

    assert run(former, ctx.name, ctx.nodes) == {:refuse, {:segments, [third]}, [other], [former, third]}
    assert uids(ctx.nodes, ctx.name)[former] == :undefined
  end

  # What a release that went on without such a store leaves: the cluster has served, so there are segments.
  test "members that all exist over segments are led when the store owns none, and refused when it does", ctx do
    [former, _second, third] = ctx.nodes
    File.mkdir_p!(Path.join(data_dir(ctx.dir, third), "events-r0-s0"))

    for name <- [Malachi.LogClusterFlags, Malachi.LogRing], node <- ctx.nodes, do: create(node, name, ctx.nodes)
    registered = uids(ctx.nodes, Malachi.LogClusterFlags)

    assert run(former, Malachi.LogClusterFlags, ctx.nodes) == {:completed, []}
    assert RaPeers.eventually(fn -> led?(Malachi.LogClusterFlags, ctx.nodes) end)
    assert uids(ctx.nodes, Malachi.LogClusterFlags) == registered

    assert run(former, Malachi.LogRing, ctx.nodes) == {:refuse, {:segments, [third]}, ctx.nodes, []}
    refute led?(Malachi.LogRing, ctx.nodes)
  end

  test "the gate does not hold a node that has served for a store that was never led", ctx do
    [node, other | _] = ctx.nodes
    early = ControlPlaneGrowth.names(nil)
    held? = fn -> :erpc.call(node, ServingGate, :joiner?, [nil, ctx.nodes]) end

    for name <- early, member <- ctx.nodes, do: create(member, name, ctx.nodes)
    assert RaPeers.eventually(fn -> :erpc.call(node, ServingGate, :local_role, [hd(early)]) == :forming end)
    assert held?.()

    # A ring member nobody ever wrote to says nothing, neither running nor stopped as the boot finds it.
    for member <- ctx.nodes, do: create(member, Malachi.LogRing, ctx.nodes)
    assert held?.()
    :ok = :ra.stop_server(:default, {Malachi.LogRing, node})
    assert held?.()

    # One that was led does, stopped as it is at that point of the boot.
    :ok = :ra.trigger_election({Malachi.LogRing, other})
    assert RaPeers.eventually(fn -> :erpc.call(node, ServingGate, :local_role, [Malachi.LogRing]) == :voter end)
    :ok = :ra.stop_server(:default, {Malachi.LogRing, node})
    assert RaPeers.eventually(fn -> not held?.() end)

    # So does a segment directory, without any ring.
    without_ring = Enum.at(ctx.nodes, 2)
    :ok = :ra.force_delete_server(:default, {Malachi.LogRing, without_ring})
    assert :erpc.call(without_ring, ServingGate, :joiner?, [nil, ctx.nodes])

    # A data directory that cannot be listed is no proof of one.
    unreadable = data_dir(ctx.dir, without_ring)
    File.rm_rf!(unreadable)
    File.mkdir_p!(Path.dirname(unreadable))
    File.write!(unreadable, "")
    assert :erpc.call(without_ring, ServingGate, :joiner?, [nil, ctx.nodes])
    File.rm!(unreadable)

    File.mkdir_p!(Path.join(data_dir(ctx.dir, without_ring), "events-r0-s0"))
    refute :erpc.call(without_ring, ServingGate, :joiner?, [nil, ctx.nodes])
  end

  test "a member that cannot be created stops the completion, saying which", ctx do
    [former, other | _] = ctx.nodes
    create(other, ctx.name, ctx.nodes)
    args = [__MODULE__, ctx.name, ctx.nodes]

    assert {:error, {:not_created, ^former, {:error, {:machine_not_allowed, __MODULE__}}}} =
             :erpc.call(former, GroupRecovery, :run_alone, args, 60_000)

    refute led?(ctx.name, ctx.nodes)
  end

  # Two members of four are no quorum, and only one of them holds an election: the vote is called on that one. Its
  # node sorts first of the two, so a choice made by name alone would take the other.
  test "the election is called on the member whose log goes furthest", ctx do
    fourth = RaPeers.start(nil)

    on_exit(fn ->
      RaPeers.stop(fourth)
      File.rm_rf!(fourth.data_dir)
    end)

    [former, ahead, behind, _last] = nodes = Enum.sort([fourth.node | ctx.nodes])
    for node <- nodes, do: configure(node, nodes, ctx.dir)

    lone_member(ctx.name, nodes, ahead, false)
    create(behind, ctx.name, nodes)

    assert {:completed, [_, _]} = run(former, ctx.name, nodes)
    assert RaPeers.eventually(fn -> led?(ctx.name, nodes) end)
    assert {:ok, _members, {_name, ^ahead}} = :ra.members({ctx.name, former})
  end

  test "a group with a leader is left alone, whichever node it is on", ctx do
    [former | others] = ctx.nodes
    {:ok, _member} = RaCluster.start(RingMachine, ctx.name, others)
    assert run(former, ctx.name, ctx.nodes) == {:wait, :leader}
  end

  test "a store being formed on this node is not touched", %{nodes: [former | _]} = ctx do
    create(former, ctx.name, ctx.nodes)
    lock = {{ControlPlaneGrowth, :forming, ctx.name}, self()}

    assert :global.set_lock(lock, [former], 0)
    assert run(former, ctx.name, ctx.nodes) == :busy
    :global.del_lock(lock, [former])
    assert {:completed, _created} = run(former, ctx.name, ctx.nodes)
  end

  # Between the proof and the act, another process may have registered a member there.
  test "a voter is never created over a registered member", %{nodes: [_former, other | _]} = ctx do
    id = lone_member(ctx.name, ctx.nodes, other, true)
    %{^other => uid} = uids([other], ctx.name)
    ids = for node <- ctx.nodes, do: {ctx.name, node}
    args = [:create_voter, id, nil, "FRESH", ids, 5_000, RingMachine, []]

    assert {:other, ^uid, {:running, :voter}} = :erpc.call(other, VnodeMember, :start_local_member, args)
    :ok = :ra.stop_server(:default, id)
    assert {:other, ^uid, :stopped} = :erpc.call(other, VnodeMember, :start_local_member, args)
    assert uids([other], ctx.name) == %{other => uid}
  end
end
