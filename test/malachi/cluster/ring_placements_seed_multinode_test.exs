defmodule Malachi.Cluster.RingPlacementsSeedMultinodeTest do
  # A vnode formed on one node and then moved entirely off it by a real membership change, with no ring
  # published afterwards: the seed names a node that holds nothing. Every reader that used to take the seed
  # for where the vnode lives must still reach it, and nothing may form it again over the seed.
  use ExUnit.Case, async: false

  @moduletag :multinode

  alias Malachi.Cluster.HashRing
  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.Rebalance
  alias Malachi.Cluster.ReplicatedDSRSM
  alias Malachi.Cluster.RingTopology
  alias Malachi.Cluster.VnodeLocation
  alias Malachi.Cluster.VnodeRegistrations
  alias Malachi.Consumer.CoordinatorRouter
  alias Malachi.Metadata
  alias Malachi.Test.Distribution
  alias Malachi.Test.TmpDir

  @coord Malachi.LogGroupCoordinator

  setup_all do
    :ok = Distribution.ensure_started()
    {:ok, _} = Application.ensure_all_started(:ra)
    :ok
  end

  defp start_peer do
    {peer, node, name} = Distribution.start_peer("seed")
    {:ok, _} = :erpc.call(node, :application, :ensure_all_started, [:ra])
    {:ok, _} = :erpc.call(node, :ra, :start_in, [String.to_charlist(TmpDir.path("malachi_ra_seed_#{name}"))])
    {peer, node}
  end

  defp eventually(fun, remaining_ms \\ 10_000) do
    case fun.() do
      {:ok, _value} = ok -> ok
      _other when remaining_ms > 0 -> Process.sleep(100) && eventually(fun, remaining_ms - 100)
      other -> other
    end
  end

  defp leader_of(vnode, via) do
    eventually(fn ->
      case :ra.members({vnode, via}) do
        {:ok, _members, {^vnode, leader}} -> {:ok, leader}
        _not_ready -> :not_ready
      end
    end)
  end

  # The vnode formed on `seed`, then moved to `b` and `c` with `seed` removed: what a rebalance does, with
  # no ring published, so the ring still names `seed` alone.
  defp moved_off_seed do
    [{seed_peer, seed}, {_pb, b}, {_pc, c}] = for _ <- 1..3, do: start_peer()
    vnode = :"seed_mv_#{System.unique_integer([:positive])}"

    {:ok, _} = :erpc.call(seed, MetadataServer, :start, [vnode, [seed]])
    assert Rebalance.ra_add_member(vnode, b, [seed]) == :ok
    assert Rebalance.ra_add_member(vnode, c, [seed, b]) == :ok
    assert Rebalance.ra_remove_member(vnode, seed, [seed, b, c]) == :ok
    {:ok, leader} = leader_of(vnode, b)

    {:ok, ring} = HashRing.add_vnode(HashRing.new(), vnode, 0)
    topology = RingTopology.new(ring, %{vnode => [seed]})
    %{vnode: vnode, seed: seed, seed_peer: seed_peer, members: [b, c], leader: leader, ring: ring, topology: topology}
  end

  test "every reader reaches a vnode whose members all left its seed, and nothing forms it again" do
    ctx = moved_off_seed()
    replicated = %ReplicatedDSRSM{ring: ctx.ring, vnodes: RingTopology.seeds(ctx.topology)}

    # a metadata command and a read, from each member: the members its ra knows come before the seed
    for {member, index} <- Enum.with_index(ctx.members) do
      name = "t#{index}"
      assert {:ok, _root} = :erpc.call(member, ReplicatedDSRSM, :command, [replicated, name, {:create_topic, name, 4}])
      # the read function is a capture the peer has loaded; the topic is looked up here
      assert {:ok, metadata} = :erpc.call(member, ReplicatedDSRSM, :query, [replicated, name, &Function.identity/1])
      assert %{name: ^name} = Metadata.get_topic(metadata, name)

      assert {:ok, %{known: _}} =
               :erpc.call(member, ReplicatedDSRSM, :known_segments, [ctx.topology, [{{name, 0}, 1}], 3_000])

      assert {:ok, _bound} = :erpc.call(member, ReplicatedDSRSM, :topics_bound_to, [ctx.topology, name, 3_000])
    end

    # a node hosting no member reaches it through the nodes it counts alive
    location = VnodeLocation.resolve(ctx.vnode, [ctx.seed], alive_fn: fn -> [ctx.seed | ctx.members] end)
    assert {:ok, _meta} = MetadataServer.query(location, &Function.identity/1)

    # the coordinator of its topics is the leader, wherever the ring's seed points
    for node <- [ctx.seed | ctx.members],
        do: :ok = :erpc.call(node, CoordinatorRouter, :put_topology, [ctx.ring, RingTopology.seeds(ctx.topology)])

    coord_name = CoordinatorRouter.coordinator_name(@coord, ctx.vnode)
    assert :erpc.call(ctx.leader, CoordinatorRouter, :owns?, ["t"]) == true
    assert :erpc.call(ctx.leader, CoordinatorRouter, :resolve, [@coord, "t"]) == coord_name

    for follower <- ctx.members -- [ctx.leader] do
      assert :erpc.call(follower, CoordinatorRouter, :owns?, ["t"]) == false
      assert :erpc.call(follower, CoordinatorRouter, :resolve, [@coord, "t"]) == {coord_name, ctx.leader}
    end

    # the seed node is no member: it does not take the vnode's coordination for itself
    assert :erpc.call(ctx.seed, CoordinatorRouter, :owns?, ["t"]) == false

    # the registration probe the boot pass asks sees the members where they are: it never forms over the seed
    {verdicts, failed} = VnodeRegistrations.verdicts([ctx.seed | ctx.members], [ctx.vnode], 3_000)
    assert failed == %{}
    assert {:registered, holders} = verdicts[ctx.vnode]
    assert Enum.sort(holders) == Enum.sort(ctx.members)
    refute MetadataServer.ready?([{ctx.vnode, ctx.seed}], 500)
  end

  test "with the seed's node gone as well, the members still answer and the probe is silent, never empty" do
    ctx = moved_off_seed()
    replicated = %ReplicatedDSRSM{ring: ctx.ring, vnodes: RingTopology.seeds(ctx.topology)}
    :ok = Distribution.stop_peer(ctx.seed_peer)

    [member | _] = ctx.members

    assert {:ok, _root} =
             :erpc.call(member, ReplicatedDSRSM, :command, [replicated, "gone", {:create_topic, "gone", 4}])

    {verdicts, failed} = VnodeRegistrations.verdicts([ctx.seed | ctx.members], [ctx.vnode], 1_000)
    assert Map.has_key?(failed, ctx.seed)
    # a registration elsewhere still wins over the silence of the seed
    assert {:registered, _holders} = verdicts[ctx.vnode]
  end
end
