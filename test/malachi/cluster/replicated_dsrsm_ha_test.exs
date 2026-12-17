defmodule Malachi.Cluster.ReplicatedDSRSMHaTest do
  # Real multi-node Raft for a sharded control plane: spins up peer BEAM nodes, forms a
  # ReplicatedDSRSM whose vnodes are each replicated across every node (HA per vnode, D-b-2), and
  # verifies a vnode still commits after losing a member. Tagged so it can be excluded where
  # multi-node networking is unavailable.
  use ExUnit.Case, async: false

  @moduletag :multinode

  alias Malachi.Cluster.DSRSM
  alias Malachi.Cluster.HashRing
  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.ReplicatedDSRSM
  alias Malachi.Cluster.ReplicatedMetadata
  alias Malachi.Metadata
  alias Malachi.Test.Distribution
  alias Malachi.Test.TmpDir

  setup_all do
    :ok = Distribution.ensure_started()

    {:ok, _} = Application.ensure_all_started(:ra)
    # the local node is itself a cluster member here, so ra must run locally too
    :ok
  end

  defp start_peer do
    {peer, node, name} = Distribution.start_peer("peer")
    {:ok, _} = :erpc.call(node, :application, :ensure_all_started, [:ra])
    data_dir = String.to_charlist(TmpDir.path("malachi_ra_rdsrsm_#{name}"))
    {:ok, _} = :erpc.call(node, :ra, :start_in, [data_dir])

    {peer, node}
  end

  # After an abrupt member loss, ra may need a moment to re-elect; retry until the command lands.
  defp commit(replicated, topic, command, remaining_ms \\ 5_000) do
    case ReplicatedDSRSM.command(replicated, topic, command) do
      {:error, {:raft, _reason}} when remaining_ms > 0 ->
        Process.sleep(100) && commit(replicated, topic, command, remaining_ms - 100)

      reply ->
        reply
    end
  end

  test "a vnode answers any node with the first member of its placement gone" do
    # The node running this test hosts no member, so nothing local stands in: the location starts at the
    # member that dies. Addressed through that one member, the two left would elect a leader and no command
    # or read could reach it: a failover seal then never lands, and every range of the vnode stops taking
    # writes until the member returns.
    peers = for _ <- 1..3, do: start_peer()
    [{first_peer, first} | _] = peers
    members = Enum.map(peers, &elem(&1, 1))
    vnode = :"rd_first_#{System.unique_integer([:positive])}"

    {:ok, ring} = HashRing.add_vnode(HashRing.new(), vnode, 0)
    {:ok, _server_id} = MetadataServer.start(vnode, members)
    location = Enum.map(members, &{vnode, &1})
    replicated = %ReplicatedDSRSM{ring: ring, vnodes: %{vnode => members}}
    assert {vnode, first} in ReplicatedDSRSM.server_for(replicated, vnode)

    assert {:ok, _root} = commit(replicated, "before", {:create_topic, "before", 4})
    :ok = Distribution.stop_peer(first_peer)

    assert {:ok, _root} = commit(replicated, "after", {:create_topic, "after", 4})
    assert {:ok, topics} = ReplicatedDSRSM.query(replicated, "after", &Map.keys(&1.topics))
    assert Enum.sort(topics) == ["after", "before"]
    assert MetadataServer.ready?(location)
  end

  test "each vnode is replicated over the node set and survives losing a member" do
    peers = for _ <- 1..2, do: start_peer()
    peer_nodes = Enum.map(peers, &elem(&1, 1))
    nodes = [node() | peer_nodes]
    peer_by_node = Map.new(peers, fn {peer, node} -> {node, peer} end)

    unique = System.unique_integer([:positive])
    ring_size = Integer.pow(2, 32)
    vnodes = [{:"rd_ha_a_#{unique}", 0}, {:"rd_ha_b_#{unique}", div(ring_size, 2)}]
    on_exit(fn -> Enum.each(vnodes, fn {vnode, _token} -> MetadataServer.delete(vnode) end) end)

    replicated =
      Enum.reduce(vnodes, ReplicatedDSRSM.new(), fn {vnode_id, token}, replicated ->
        {:ok, replicated} = ReplicatedDSRSM.add_vnode(replicated, vnode_id, token, nodes)
        replicated
      end)

    # create enough topics that both vnodes own at least one, and confirm they sharded across vnodes
    names = for i <- 0..9, do: "t#{i}"
    for name <- names, do: assert({:ok, _root} = ReplicatedDSRSM.command(replicated, name, {:create_topic, name, 4}))
    owners = Enum.map(names, fn name -> elem(ReplicatedDSRSM.vnode_for(replicated, name), 1) end)
    assert length(Enum.uniq(owners)) == 2, "expected topics to shard across both vnodes"

    # pick a topic and the vnode that owns it; find that vnode's Raft leader
    victim_topic = "t0"
    {:ok, victim_vnode} = ReplicatedDSRSM.vnode_for(replicated, victim_topic)
    {:ok, _members, {^victim_vnode, leader_node}} = :ra.members(ReplicatedDSRSM.server_for(replicated, victim_vnode))

    # kill one member of that vnode: its leader if the leader is a peer (exercising failover), else a
    # peer follower. Never the local node: it is running the test. Quorum (2/3) is kept either way.
    casualty = if leader_node in peer_nodes, do: leader_node, else: hd(peer_nodes)
    :ok = Distribution.stop_peer(Map.fetch!(peer_by_node, casualty))

    # the owning vnode still commits (its cluster kept quorum / re-elected), and its earlier metadata
    # is intact, while a topic on the other vnode is unaffected too
    assert {:ok, _root} = commit(replicated, victim_topic, {:create_topic, "#{victim_topic}_after", 4})
    {:ok, cache, _unreachable} = ReplicatedDSRSM.snapshot(replicated)
    assert DSRSM.get_topic(cache, victim_topic).name == victim_topic
    assert DSRSM.get_topic(cache, "#{victim_topic}_after").name == "#{victim_topic}_after"

    surviving = Enum.find(names, fn name -> elem(ReplicatedDSRSM.vnode_for(replicated, name), 1) != victim_vnode end)
    assert DSRSM.get_topic(cache, surviving).name == surviving
  end

  test "routes commands and queries cross-node to vnodes placed on disjoint node subsets" do
    peers = for _ <- 1..3, do: start_peer()
    [n0, n1, n2] = Enum.map(peers, &elem(&1, 1))
    # the test node hosts no replica of either vnode, so every command/query must go cross-node
    refute node() in [n0, n1, n2]

    unique = System.unique_integer([:positive])
    vnode_a = :"rd_x_a_#{unique}"
    vnode_b = :"rd_x_b_#{unique}"
    placements = %{vnode_a => [n0, n1], vnode_b => [n1, n2]}
    on_exit(fn -> Enum.each([vnode_a, vnode_b], &MetadataServer.delete/1) end)

    {:ok, replicated} = ReplicatedDSRSM.add_vnode(ReplicatedDSRSM.new(), vnode_a, 0, placements[vnode_a])
    {:ok, replicated} = ReplicatedDSRSM.add_vnode(replicated, vnode_b, div(Integer.pow(2, 32), 2), placements[vnode_b])

    # each vnode is addressed through every node of its placement. The peers are not in this node's
    # membership view, so the placement comes after the nodes it counts alive (this one, which hosts no
    # member and so only hands the call on)
    for {vnode, nodes} <- placements do
      location = ReplicatedDSRSM.server_for(replicated, vnode)
      assert Enum.all?(location, &match?({^vnode, _node}, &1))
      assert nodes -- Enum.map(location, &elem(&1, 1)) == []
      assert List.last(location) in Enum.map(nodes, &{vnode, &1})
    end

    # commit topics through the DS-RSM (routed to the owning vnode's cluster on remote nodes)
    names = for i <- 0..9, do: "x#{i}"
    for name <- names, do: assert({:ok, _root} = commit(replicated, name, {:create_topic, name, 4}))

    # both vnodes actually own some topics (sharded), and each reads back cross-node. The query fun is
    # a named stdlib capture (the remote leader has it loaded) with get_topic applied locally.
    owners = Enum.map(names, fn name -> elem(ReplicatedDSRSM.vnode_for(replicated, name), 1) end)
    assert owners |> Enum.uniq() |> Enum.sort() == Enum.sort([vnode_a, vnode_b])

    for name <- names do
      {:ok, metadata} = ReplicatedDSRSM.query(replicated, name, &Function.identity/1)
      assert Metadata.get_topic(metadata, name).name == name
    end

    # snapshot materializes every vnode's metadata into one local cache, queried cross-node
    {:ok, cache, _unreachable} = ReplicatedDSRSM.snapshot(replicated)
    for name <- names, do: assert(DSRSM.get_topic(cache, name).name == name)
  end

  test "distributed bootstrap: the orchestrator starts a vnode, a non-orchestrator only routes to it" do
    peers = for _ <- 1..2, do: start_peer()
    [n0, n1] = Enum.map(peers, &elem(&1, 1))
    placement = [n0, n1]
    # the test node hosts no replica, so both views must reach the cluster cross-node
    refute node() in placement

    unique = System.unique_integer([:positive])
    vnode = :"rd_boot_#{unique}"
    on_exit(fn -> MetadataServer.delete(vnode) end)

    # orchestrator: starts the vnode's ra cluster across the placement and writes a topic
    {:ok, orchestrator} = ReplicatedDSRSM.add_vnode(ReplicatedDSRSM.new(), vnode, 0, placement)
    assert {:ok, _root} = commit(orchestrator, "events", {:create_topic, "events", 4})

    # non-orchestrator: only routes to a placement member (route_vnode): it never calls start
    {:ok, router} = ReplicatedDSRSM.route_vnode(ReplicatedDSRSM.new(), vnode, 0, [hd(placement)])

    # the router reaches the same remote cluster: it reads the orchestrator's write and commits its own
    {:ok, metadata} = ReplicatedDSRSM.query(router, "events", &Function.identity/1)
    assert Metadata.get_topic(metadata, "events").name == "events"
    assert {:ok, _root2} = commit(router, "events", {:create_topic, "events_via_router", 4})

    {:ok, cache, _unreachable} = ReplicatedDSRSM.snapshot(router)
    assert DSRSM.get_topic(cache, "events").name == "events"
    assert DSRSM.get_topic(cache, "events_via_router").name == "events_via_router"
  end

  test "split_vnode grows the ring and migrates a displaced topic (with its offsets) to the new vnode" do
    unique = System.unique_integer([:positive])
    source = :"rd_split_src_#{unique}"
    dest = :"rd_split_dst_#{unique}"
    on_exit(fn -> Enum.each([source, dest], &MetadataServer.delete/1) end)

    {:ok, replicated} = ReplicatedDSRSM.add_vnode(ReplicatedDSRSM.new(), source, 0, [node()])

    {:ok, root} = commit(replicated, "orders", {:create_topic, "orders", 4})
    :ok = commit(replicated, "orders", {:commit_offset, "workers", "orders", %{root => 500}})

    # place the new vnode exactly at "orders"'s ring position, so the split displaces "orders" to it
    token = :erlang.phash2("orders", Integer.pow(2, 32))
    assert token > 0, "test setup expects a non-zero hash position"

    {:ok, split} = ReplicatedDSRSM.split_vnode(replicated, dest, token, [node()])

    # "orders" now routes to the new vnode, and its topic + committed offsets survive the migration,
    # read back from the new vnode's own raft group
    assert ReplicatedDSRSM.vnode_for(split, "orders") == {:ok, dest}
    {:ok, dest_meta} = ReplicatedDSRSM.query(split, "orders", &Function.identity/1)
    assert Metadata.get_topic(dest_meta, "orders").name == "orders"
    assert Metadata.committed_offsets(dest_meta, "workers", "orders") == %{root => 500}

    # the source vnode no longer holds it (copy-first extract removed it after the insert)
    {:ok, source_meta} = MetadataServer.query(ReplicatedDSRSM.server_for(split, source), &Function.identity/1)
    assert Metadata.get_topic(source_meta, "orders") == nil

    # the migrated topic is writable on the new vnode: the migration fence was lifted by the copy-first
    # extract and never applied to the destination (a fenced topic would answer {:error, :migrating})
    assert :ok = commit(split, "orders", {:commit_offset, "readers", "orders", %{root => 700}})
  end

  test "a split that fails to start the new vnode leaves the source untouched (no fence applied)" do
    unique = System.unique_integer([:positive])
    source = :"rd_nostart_src_#{unique}"
    dest = :"rd_nostart_dst_#{unique}"
    on_exit(fn -> Enum.each([source, dest], &MetadataServer.delete/1) end)

    {:ok, replicated} = ReplicatedDSRSM.add_vnode(ReplicatedDSRSM.new(), source, 0, [node()])
    {:ok, root} = commit(replicated, "orders", {:create_topic, "orders", 4})
    :ok = commit(replicated, "orders", {:commit_offset, "workers", "orders", %{root => 500}})

    # the new vnode's ra cluster can't form on an unreachable node, so split_vnode fails *before* it fences
    # or migrates anything: the source is never mutated
    token = :erlang.phash2("orders", Integer.pow(2, 32))
    assert {:error, _reason} = ReplicatedDSRSM.split_vnode(replicated, dest, token, [:"nonexistent@127.0.0.1"])

    assert ReplicatedDSRSM.vnode_for(replicated, "orders") == {:ok, source}
    {:ok, meta} = ReplicatedDSRSM.query(replicated, "orders", &Function.identity/1)
    assert Metadata.committed_offsets(meta, "workers", "orders") == %{root => 500}
    assert meta.migrating == %{}
    assert commit(replicated, "orders", {:commit_offset, "workers", "orders", %{root => 900}}) == :ok
  end

  test "a split that fails mid-migration rolls back: the migrated topic is restored to its source, un-fenced" do
    unique = System.unique_integer([:positive])
    # ids chosen so the healthy source sorts *before* the down one: migrate_displaced walks sources in id
    # order, migrating "orders" to the new vnode from `source`, then fails on `down` -> triggers rollback
    source = :"rd_rb_a_src_#{unique}"
    down = :"rd_rb_z_down_#{unique}"
    dest = :"rd_rb_dst_#{unique}"
    on_exit(fn -> Enum.each([source, dest], &MetadataServer.delete/1) end)

    {:ok, replicated} = ReplicatedDSRSM.add_vnode(ReplicatedDSRSM.new(), source, 0, [node()])
    {:ok, root} = commit(replicated, "orders", {:create_topic, "orders", 4})
    :ok = commit(replicated, "orders", {:commit_offset, "workers", "orders", %{root => 500}})

    # inject a second source vnode whose ra cluster is down (server on an unreachable node). It is not in
    # the ring: it exists only to make the migration fail *after* `source` has already handed "orders" off
    # to the new vnode, so the rollback's move-back path (new -> source) actually runs.
    broken = %{replicated | vnodes: Map.put(replicated.vnodes, down, [:"nonexistent@127.0.0.1"])}

    token = :erlang.phash2("orders", Integer.pow(2, 32))
    assert {:error, _reason} = ReplicatedDSRSM.split_vnode(broken, dest, token, [node()])

    # rollback moved "orders" back to its source (old ring unchanged), offsets intact, no stuck fence, and
    # it is writable again (a fenced topic would answer {:error, :migrating}, which commit/3 would surface)
    assert ReplicatedDSRSM.vnode_for(replicated, "orders") == {:ok, source}
    {:ok, meta} = ReplicatedDSRSM.query(replicated, "orders", &Function.identity/1)
    assert Metadata.get_topic(meta, "orders").name == "orders"
    assert Metadata.committed_offsets(meta, "workers", "orders") == %{root => 500}
    assert meta.migrating == %{}
    assert commit(replicated, "orders", {:commit_offset, "workers", "orders", %{root => 900}}) == :ok

    # and the new vnode, emptied by the move-back, was deleted: nothing orphaned, and a retry starts afresh
    assert {:error, _deleted} = MetadataServer.query({dest, node()}, &Function.identity/1)
    assert {:ok, grown} = ReplicatedDSRSM.split_vnode(replicated, dest, token, [node()])
    assert ReplicatedDSRSM.vnode_for(grown, "orders") == {:ok, dest}
  end

  test "complete_split runs a split from scratch (via ensure_started), migrating the displaced topic" do
    unique = System.unique_integer([:positive])
    source = :"rd_cs_src_#{unique}"
    dest = :"rd_cs_dst_#{unique}"
    on_exit(fn -> Enum.each([source, dest], &MetadataServer.delete/1) end)

    {:ok, replicated} = ReplicatedDSRSM.add_vnode(ReplicatedDSRSM.new(), source, 0, [node()])
    {:ok, root} = commit(replicated, "orders", {:create_topic, "orders", 4})
    :ok = commit(replicated, "orders", {:commit_offset, "workers", "orders", %{root => 500}})
    token = :erlang.phash2("orders", Integer.pow(2, 32))

    {:ok, grown} = ReplicatedDSRSM.complete_split(replicated, dest, token, [node()])

    # same outcome as a fresh split_vnode: "orders" now lives on the new vnode, with its offsets, writable
    assert ReplicatedDSRSM.vnode_for(grown, "orders") == {:ok, dest}
    {:ok, dest_meta} = ReplicatedDSRSM.query(grown, "orders", &Function.identity/1)
    assert Metadata.get_topic(dest_meta, "orders").name == "orders"
    assert Metadata.committed_offsets(dest_meta, "workers", "orders") == %{root => 500}
    assert :ok = commit(grown, "orders", {:commit_offset, "readers", "orders", %{root => 700}})
  end

  test "complete_split resumes an already-migrated split idempotently (no error, no duplicate)" do
    unique = System.unique_integer([:positive])
    source = :"rd_cs2_src_#{unique}"
    dest = :"rd_cs2_dst_#{unique}"
    on_exit(fn -> Enum.each([source, dest], &MetadataServer.delete/1) end)

    {:ok, replicated} = ReplicatedDSRSM.add_vnode(ReplicatedDSRSM.new(), source, 0, [node()])
    {:ok, root} = commit(replicated, "orders", {:create_topic, "orders", 4})
    :ok = commit(replicated, "orders", {:commit_offset, "workers", "orders", %{root => 500}})
    token = :erlang.phash2("orders", Integer.pow(2, 32))

    # drive the split once (migration done, dest cluster up): like a crash *after* the migration but before
    # advancing the topology, the interrupted state complete_split resumes from the pre-split view
    {:ok, _grown1} = ReplicatedDSRSM.split_vnode(replicated, dest, token, [node()])

    # resuming from the pre-split state finishes idempotently: ensure_started reuses the running dest, and
    # the migration finds nothing left to move ("orders" already off the source), just grows the ring
    {:ok, grown2} = ReplicatedDSRSM.complete_split(replicated, dest, token, [node()])
    assert ReplicatedDSRSM.vnode_for(grown2, "orders") == {:ok, dest}
    {:ok, dest_meta} = ReplicatedDSRSM.query(grown2, "orders", &Function.identity/1)
    assert Metadata.get_topic(dest_meta, "orders").name == "orders"
    assert Metadata.committed_offsets(dest_meta, "workers", "orders") == %{root => 500}

    # the source did not regain a duplicate, and a third drive is still a clean no-op
    {:ok, source_meta} = MetadataServer.query(ReplicatedDSRSM.server_for(grown2, source), &Function.identity/1)
    assert Metadata.get_topic(source_meta, "orders") == nil
    assert {:ok, ^grown2} = ReplicatedDSRSM.complete_split(replicated, dest, token, [node()])
  end

  test "abort_split rolls a migrated split back to its source and removes the orphan (manual abort)" do
    unique = System.unique_integer([:positive])
    source = :"rd_ab_src_#{unique}"
    dest = :"rd_ab_dst_#{unique}"
    on_exit(fn -> Enum.each([source, dest], &MetadataServer.delete/1) end)

    {:ok, replicated} = ReplicatedDSRSM.add_vnode(ReplicatedDSRSM.new(), source, 0, [node()])
    {:ok, root} = commit(replicated, "orders", {:create_topic, "orders", 4})
    :ok = commit(replicated, "orders", {:commit_offset, "workers", "orders", %{root => 500}})
    token = :erlang.phash2("orders", Integer.pow(2, 32))

    # a completed migration (the interrupted-split state): "orders" lives on dest, dest's cluster is up
    {:ok, _grown} = ReplicatedDSRSM.split_vnode(replicated, dest, token, [node()])

    # abort_split is the operator escape hatch (the inverse of reconcile's complete-forward): roll the
    # migrated split back over the old, pre-split ring
    assert :ok = ReplicatedDSRSM.abort_split(replicated, dest, {dest, node()})

    # "orders" is back on the source with offsets, and the orphan dest cluster is gone (retry can recreate)
    assert ReplicatedDSRSM.vnode_for(replicated, "orders") == {:ok, source}
    {:ok, meta} = ReplicatedDSRSM.query(replicated, "orders", &Function.identity/1)
    assert Metadata.get_topic(meta, "orders").name == "orders"
    assert Metadata.committed_offsets(meta, "workers", "orders") == %{root => 500}
    assert {:error, _reason} = MetadataServer.query({dest, node()}, &Function.identity/1)
  end

  test "abort_split leaves the new vnode in place, and reports itself incomplete, when a topic cannot go back" do
    unique = System.unique_integer([:positive])
    source = :"rd_abi_src_#{unique}"
    dest = :"rd_abi_dst_#{unique}"
    on_exit(fn -> Enum.each([source, dest], &MetadataServer.delete/1) end)

    # the source's group refuses every insert, so what reached the new vnode cannot come back
    {:ok, server} = RaCluster.start(Malachi.Test.RefusingInsertMachine, source, [node()])
    {:ok, replicated} = ReplicatedDSRSM.route_vnode(ReplicatedDSRSM.new(), source, 0, [node_of(server)])
    {:ok, _root} = commit(replicated, "orders", {:create_topic, "orders", 4})
    token = :erlang.phash2("orders", Integer.pow(2, 32))
    {:ok, _grown} = ReplicatedDSRSM.split_vnode(replicated, dest, token, [node()])

    assert ReplicatedDSRSM.abort_split(replicated, dest, {dest, node()}) == {:error, :incomplete}

    # deleting the new vnode would have lost "orders": it is still there
    assert {:ok, %{topics: %{"orders" => _topic}}} = MetadataServer.query({dest, node()}, &Function.identity/1)

    # and the source, which does not hold it, keeps the arc ceded rather than take a second "orders"
    assert commit(replicated, "orders", {:create_topic, "orders", 4}) == {:error, :migrating}
  end

  test "abort_split lifts no fence when the new vnode does not answer" do
    unique = System.unique_integer([:positive])
    source = :"rd_abu_src_#{unique}"
    on_exit(fn -> MetadataServer.delete(source) end)

    {:ok, replicated} = ReplicatedDSRSM.add_vnode(ReplicatedDSRSM.new(), source, 0, [node()])
    {:ok, _root} = commit(replicated, "orders", {:create_topic, "orders", 4})
    :ok = commit(replicated, "orders", {:begin_migration, "orders"})

    # without the forward pass's context, any fenced topic may have a copy on the silent new vnode
    unreachable = {:"rd_abu_dst_#{unique}", :"nonexistent@127.0.0.1"}
    assert ReplicatedDSRSM.abort_split(replicated, :rd_abu_dst, unreachable) == {:error, :incomplete}

    {:ok, meta} = MetadataServer.query({source, node()}, &Function.identity/1)
    assert Map.keys(meta.migrating) == ["orders"]
  end

  describe "a rollback bounded by the lease" do
    # A source vnode holding "orders", which a split at its token moves to `dest`, plus a second source on an
    # unreachable node, sorted after the first, so the migration fails only once "orders" reached `dest`.
    # `start_source` starts the first source's group; it answers its server id.
    defp broken_split_setup(prefix, start_source) do
      unique = System.unique_integer([:positive])
      source = :"#{prefix}_a_src_#{unique}"
      down = :"#{prefix}_z_down_#{unique}"
      dest = :"#{prefix}_dst_#{unique}"
      on_exit(fn -> Enum.each([source, dest], &MetadataServer.delete/1) end)

      {:ok, server} = start_source.(source)
      {:ok, replicated} = ReplicatedDSRSM.route_vnode(ReplicatedDSRSM.new(), source, 0, [node_of(server)])
      {:ok, _root} = commit(replicated, "orders", {:create_topic, "orders", 4})

      broken = %{replicated | vnodes: Map.put(replicated.vnodes, down, [:"nonexistent@127.0.0.1"])}
      token = :erlang.phash2("orders", Integer.pow(2, 32))
      %{source: source, dest: dest, replicated: replicated, broken: broken, token: token}
    end

    defp holds_orders?(vnode) do
      match?({:ok, %{name: "orders"}}, MetadataServer.query({vnode, node()}, &Metadata.get_topic(&1, "orders")))
    end

    test "a rollback step that a whole request timeout no longer fits in is not sent: the split is left as is" do
      ctx = broken_split_setup(:rd_rbl, &MetadataServer.start(&1, [node()]))

      # plenty of lease until "orders" leaves the source, then less than one request timeout
      budget = fn -> if holds_orders?(ctx.source), do: {:ok, 60_000}, else: {:ok, 1_000} end

      assert ReplicatedDSRSM.split_vnode(ctx.broken, ctx.dest, ctx.token, [node()], budget) ==
               {:error, {:lost_lease, {:roll_back, :read_new}}}

      # nothing moved back: "orders" stays on the new vnode, unfenced, for the next holder to carry forward
      assert holds_orders?(ctx.dest)
      refute holds_orders?(ctx.source)

      assert {:ok, grown} = ReplicatedDSRSM.complete_split(ctx.replicated, ctx.dest, ctx.token, [node()])
      assert ReplicatedDSRSM.vnode_for(grown, "orders") == {:ok, ctx.dest}
      assert holds_orders?(ctx.dest)
      refute holds_orders?(ctx.source)
    end

    defp ceded_by(vnode) do
      {:ok, meta} = MetadataServer.query({vnode, node()}, &Function.identity/1)
      meta.ceded_arcs
    end

    defp fenced_on(vnode) do
      {:ok, meta} = MetadataServer.query({vnode, node()}, &Function.identity/1)
      meta.migrating |> Map.keys() |> Enum.sort()
    end

    test "a rollback the lease runs out on halfway through a move back leaves the source copy fenced" do
      ctx = broken_split_setup(:rd_rbm, &MetadataServer.start(&1, [node()]))
      {:ok, left} = Agent.start_link(fn -> false end)

      # the lease holds until "orders", once gone from the source, is back on it and fenced there again:
      # the move back's insert and fence landed, its extract from the new vnode is where it runs out
      budget = fn ->
        on_source = holds_orders?(ctx.source)
        unless on_source, do: Agent.update(left, fn _ -> true end)

        if on_source and Agent.get(left, & &1) and fenced_on(ctx.source) == ["orders"],
          do: :expired,
          else: {:ok, 60_000}
      end

      assert ReplicatedDSRSM.split_vnode(ctx.broken, ctx.dest, ctx.token, [node()], budget) ==
               {:error, {:lost_lease, {:roll_back, {:extract, "orders"}}}}

      # both copies, and the source's takes no write the next holder's merging insert would undo: a delete
      # acknowledged there would come back from the new vnode's copy
      assert holds_orders?(ctx.source)
      assert holds_orders?(ctx.dest)
      assert fenced_on(ctx.source) == ["orders"]
      assert commit(ctx.replicated, "orders", {:delete_topic, "orders"}) == {:error, :migrating}

      assert {:ok, grown} = ReplicatedDSRSM.complete_split(ctx.replicated, ctx.dest, ctx.token, [node()])
      assert ReplicatedDSRSM.vnode_for(grown, "orders") == {:ok, ctx.dest}
      assert holds_orders?(ctx.dest)
      refute holds_orders?(ctx.source)
      assert fenced_on(ctx.source) == []
    end

    test "a move back is not inserted unless the fence that follows it still fits in the lease" do
      ctx = broken_split_setup(:rd_rbf, &MetadataServer.start(&1, [node()]))

      # plenty of lease until "orders" leaves the source, then room for one rollback request, not two
      budget = fn -> if holds_orders?(ctx.source), do: {:ok, 60_000}, else: {:ok, 7_000} end

      assert ReplicatedDSRSM.split_vnode(ctx.broken, ctx.dest, ctx.token, [node()], budget) ==
               {:error, {:lost_lease, {:roll_back, {:insert, "orders"}}}}

      # no unfenced copy went back to the source
      refute holds_orders?(ctx.source)
      assert holds_orders?(ctx.dest)
    end

    test "a topic the rollback could not move back keeps its source's fence" do
      # the source refuses both the extract (so the migration fails with "orders" on both vnodes) and the
      # insert back (so the rollback cannot bring the new vnode's copy home)
      ctx = broken_split_setup(:rd_rbk, &RaCluster.start(Malachi.Test.RefusingMoveMachine, &1, [node()]))

      assert {:error, {:rollback_incomplete, {:migrate, "orders", {:refused, :refused}}}} =
               ReplicatedDSRSM.split_vnode(ctx.replicated, ctx.dest, ctx.token, [node()])

      # lifting this fence would let the source take writes the next reconcile's merge would undo
      assert holds_orders?(ctx.source)
      assert holds_orders?(ctx.dest)
      assert fenced_on(ctx.source) == ["orders"]
      assert commit(ctx.replicated, "orders", {:delete_topic, "orders"}) == {:error, :migrating}
    end

    test "a topic moved back whole keeps no fence, even when the new vnode then stops answering" do
      ctx = broken_split_setup(:rd_rbu, &MetadataServer.start(&1, [node()]))
      {:ok, left} = Agent.start_link(fn -> false end)

      # once "orders" is back on its source and gone from the new vnode, the new vnode stops answering: the
      # rollback's read of what is left on it fails
      budget = fn ->
        on_source = holds_orders?(ctx.source)
        unless on_source, do: Agent.update(left, fn _ -> true end)

        if on_source and Agent.get(left, & &1) and fenced_on(ctx.source) == ["orders"] and not holds_orders?(ctx.dest),
          do: :ra.stop_server(:default, {ctx.dest, node()})

        {:ok, 60_000}
      end

      # what the new vnode holds is unknown, so the split is not reported undone
      assert {:error, {:rollback_incomplete, _reason}} =
               ReplicatedDSRSM.split_vnode(ctx.broken, ctx.dest, ctx.token, [node()], budget)

      # but "orders" was moved back whole, so nothing of it can be left there: its fence is lifted
      assert fenced_on(ctx.source) == []
      assert holds_orders?(ctx.source)
    end

    test "a rollback that cannot tell what the new vnode holds keeps only the fence of the topic it may hold" do
      unique = System.unique_integer([:positive])
      source = :"rd_rbw_src_#{unique}"
      dest = :"rd_rbw_dst_#{unique}"
      on_exit(fn -> Enum.each([source, dest], &MetadataServer.delete/1) end)

      {:ok, replicated} = ReplicatedDSRSM.add_vnode(ReplicatedDSRSM.new(), source, 0, [node()])
      names = for index <- 1..16, do: "topic-#{index}"
      for name <- names, do: {:ok, _root} = commit(replicated, name, {:create_topic, name, 4})

      token = Integer.pow(2, 31)
      {:ok, grown_ring} = HashRing.add_vnode(replicated.ring, dest, token)
      # migrated in the source's key order, which for these names is their sorted order
      displaced = for name <- Enum.sort(names), HashRing.route(grown_ring, name) == {:ok, dest}, do: name
      assert [_first, second, third | _rest] = displaced

      # the new vnode stops answering once the first topic reached it: the second's insert fails
      {:ok, stopped} = Agent.start_link(fn -> false end)

      budget = fn ->
        on_dest =
          match?(
            {:ok, %{topics: topics}} when map_size(topics) > 0,
            MetadataServer.query({dest, node()}, &Function.identity/1)
          )

        if on_dest and not Agent.get_and_update(stopped, &{&1, true}),
          do: :ra.stop_server(:default, {dest, node()})

        {:ok, 60_000}
      end

      assert {:error, {:rollback_incomplete, {:migrate, ^second, _reason}}} =
               ReplicatedDSRSM.split_vnode(replicated, dest, token, [node()], budget)

      # only the second may have reached the new vnode; every topic after it was fenced and never sent, so
      # it is writable again, while the second keeps refusing writes for the reconcile
      assert fenced_on(source) == [second]
      assert commit(replicated, second, {:delete_topic, second}) == {:error, :migrating}
      assert commit(replicated, third, {:delete_topic, third}) == :ok
    end

    test "a topic deleted on its source between a move back's insert and its fence stays deleted" do
      ctx = broken_split_setup(:rd_rbg, &MetadataServer.start(&1, [node()]))
      {:ok, phase} = Agent.start_link(fn -> :forward end)

      # once "orders" is back on its source, not yet fenced there, a client deletes it: the ring still routes
      # it to the source, so the delete is acknowledged
      budget = fn ->
        on_source = holds_orders?(ctx.source)

        case Agent.get(phase, & &1) do
          :forward ->
            unless on_source, do: Agent.update(phase, fn _ -> :moved end)

          :moved ->
            if on_source and fenced_on(ctx.source) == [] do
              Agent.update(phase, fn _ -> :deleted end)
              :ok = commit(ctx.replicated, "orders", {:delete_topic, "orders"})
            end

          :deleted ->
            :ok
        end

        {:ok, 60_000}
      end

      assert {:error, _reason} = ReplicatedDSRSM.split_vnode(ctx.broken, ctx.dest, ctx.token, [node()], budget)
      assert Agent.get(phase, & &1) == :deleted

      # the fence found no topic, and the new vnode's copy was extracted anyway: the delete holds, and a
      # reconcile has nothing to bring back
      refute holds_orders?(ctx.source)
      refute holds_orders?(ctx.dest)
      assert {:ok, grown} = ReplicatedDSRSM.complete_split(ctx.replicated, ctx.dest, ctx.token, [node()])
      assert {:ok, nil} = ReplicatedDSRSM.query(grown, "orders", &Metadata.get_topic(&1, "orders"))
    end

    test "a rollback that cannot lift a fence is not reported complete, so the reconcile clears it" do
      ctx = broken_split_setup(:rd_rbj, &RaCluster.start(Malachi.Test.RefusingLiftMachine, &1, [node()]))

      assert {:error, {:rollback_incomplete, _reason}} =
               ReplicatedDSRSM.split_vnode(ctx.broken, ctx.dest, ctx.token, [node()])

      # "orders" was moved back and fenced, and the source refused to lift the fence: the new vnode is kept
      # and the split left for the reconcile, whose forward move clears the fence with its extract
      assert fenced_on(ctx.source) == ["orders"]
      assert {:ok, %{topics: topics}} = MetadataServer.query({ctx.dest, node()}, &Function.identity/1)
      assert topics == %{}

      assert {:ok, grown} = ReplicatedDSRSM.complete_split(ctx.replicated, ctx.dest, ctx.token, [node()])
      assert ReplicatedDSRSM.vnode_for(grown, "orders") == {:ok, ctx.dest}
      assert holds_orders?(ctx.dest)
      refute holds_orders?(ctx.source)
      assert fenced_on(ctx.source) == []
    end

    test "a rollback the lease runs out on when it reads what the new vnode still holds stops there" do
      ctx = broken_split_setup(:rd_rbr, &MetadataServer.start(&1, [node()]))
      {:ok, left} = Agent.start_link(fn -> false end)

      # plenty of lease until "orders" is back on its source, fenced, and gone from the new vnode: the next
      # step is that read
      budget = fn ->
        on_source = holds_orders?(ctx.source)
        unless on_source, do: Agent.update(left, fn _ -> true end)
        moved_back = on_source and Agent.get(left, & &1) and fenced_on(ctx.source) == ["orders"]
        if moved_back and not holds_orders?(ctx.dest), do: {:ok, 1_000}, else: {:ok, 60_000}
      end

      assert ReplicatedDSRSM.split_vnode(ctx.broken, ctx.dest, ctx.token, [node()], budget) ==
               {:error, {:lost_lease, {:roll_back, :read_left}}}

      assert fenced_on(ctx.source) == ["orders"]
    end

    test "a split whose fence is refused rolls back completely: nothing was sent" do
      ctx = broken_split_setup(:rd_rbn, &RaCluster.start(Malachi.Test.RefusingFenceMachine, &1, [node()]))

      assert {:error, {:fence, "orders", {:ok, {:error, :refused}}}} =
               ReplicatedDSRSM.split_vnode(ctx.replicated, ctx.dest, ctx.token, [node()])

      # no topic reached the new vnode, so it was deleted, and "orders" stays where it was, unfenced
      assert {:error, _deleted} = MetadataServer.query({ctx.dest, node()}, &Function.identity/1)
      assert holds_orders?(ctx.source)
      assert fenced_on(ctx.source) == []
    end

    test "a split whose lease runs out before it reads a source stops there" do
      ctx = broken_split_setup(:rd_rbq, &MetadataServer.start(&1, [node()]))

      # held until the new vnode's cluster is up, which is the step before the first source read
      budget = fn ->
        started = match?({:ok, _meta}, MetadataServer.query({ctx.dest, node()}, &Function.identity/1))
        if started, do: :expired, else: {:ok, 60_000}
      end

      assert ReplicatedDSRSM.split_vnode(ctx.replicated, ctx.dest, ctx.token, [node()], budget) ==
               {:error, {:lost_lease, {:read, ctx.source}}}

      assert fenced_on(ctx.source) == []
    end

    test "a resumed split reports a source it cannot read as the plain error" do
      ctx = broken_split_setup(:rd_rbc, &MetadataServer.start(&1, [node()]))

      assert {:error, _unreachable} = ReplicatedDSRSM.complete_split(ctx.broken, ctx.dest, ctx.token, [node()])
      # the readable source's topic moved, and the split stays for the next attempt
      assert holds_orders?(ctx.dest)
    end

    test "a rollback the lease runs out on when it reads a source's fences stops there" do
      ctx = broken_split_setup(:rd_rbs2, &MetadataServer.start(&1, [node()]))
      {:ok, left} = Agent.start_link(fn -> false end)
      {:ok, reads_after} = Agent.start_link(fn -> 0 end)

      # once "orders" is moved back whole the rollback reads what the new vnode holds, then the source's
      # fences: the lease runs short for that second read
      budget = fn ->
        on_source = holds_orders?(ctx.source)
        unless on_source, do: Agent.update(left, fn _ -> true end)
        moved_back = on_source and Agent.get(left, & &1) and not holds_orders?(ctx.dest)

        if moved_back and Agent.get_and_update(reads_after, &{&1 + 1, &1 + 1}) > 1,
          do: {:ok, 1_000},
          else: {:ok, 60_000}
      end

      assert ReplicatedDSRSM.split_vnode(ctx.broken, ctx.dest, ctx.token, [node()], budget) ==
               {:error, {:lost_lease, {:roll_back, {:read, ctx.source}}}}

      assert fenced_on(ctx.source) == ["orders"]
    end

    test "a rollback the lease runs out on while it lifts the fences it left stops there" do
      ctx = broken_split_setup(:rd_rbx, &MetadataServer.start(&1, [node()]))

      # the destination's group is already up and refuses the insert, so the migration fails with "orders"
      # fenced on its source and nothing moved, and the rollback has only that fence to lift
      {:ok, dest_server} = RaCluster.start(Malachi.Test.RefusingInsertMachine, ctx.dest, [node()])
      on_exit(fn -> RaCluster.delete(dest_server) end)

      # nothing observable changes between the fence and its lifting, so the reads are counted from the
      # fence on: the snapshot, the refused insert, then the rollback's reads of the new vnode (twice) and
      # of the source, and the fence to lift, which is where the lease runs out
      {:ok, reads} = Agent.start_link(fn -> 0 end)

      budget = fn ->
        fenced = fenced_on(ctx.source) == ["orders"]
        if fenced and Agent.get_and_update(reads, &{&1 + 1, &1 + 1}) >= 6, do: :expired, else: {:ok, 60_000}
      end

      assert ReplicatedDSRSM.split_vnode(ctx.replicated, ctx.dest, ctx.token, [node()], budget) ==
               {:error, {:lost_lease, {:roll_back, {:lift_fence, "orders"}}}}

      # the fence stays up, on the source the ring still routes "orders" to, for the next holder
      assert fenced_on(ctx.source) == ["orders"]
      assert holds_orders?(ctx.source)
    end

    # Plenty of lease until the rollback has "orders" back on its source, unfenced, and gone from the new vnode,
    # and, with `arc_back?`, the source's arc given back; then less than one request timeout, from the
    # `spare + 1`th step after that.
    defp lease_until_home(ctx, arc_back?, spare) do
      {:ok, left} = Agent.start_link(fn -> false end)
      {:ok, steps_after} = Agent.start_link(fn -> 0 end)

      fn ->
        on_source = holds_orders?(ctx.source)
        unless on_source, do: Agent.update(left, fn _ -> true end)
        home = on_source and Agent.get(left, & &1) and fenced_on(ctx.source) == [] and not holds_orders?(ctx.dest)

        if home and (not arc_back? or ceded_by(ctx.source) == []) and
             Agent.get_and_update(steps_after, &{&1 + 1, &1 + 1}) > spare,
           do: {:ok, 1_000},
           else: {:ok, 60_000}
      end
    end

    test "a complete rollback keeps the emptied new vnode when deleting it would outlive the lease" do
      ctx = broken_split_setup(:rd_rbd, &MetadataServer.start(&1, [node()]))

      # the delete is the first step once the arc is back
      assert ReplicatedDSRSM.split_vnode(ctx.broken, ctx.dest, ctx.token, [node()], lease_until_home(ctx, true, 0)) ==
               {:error, {:lost_lease, {:roll_back, :delete}}}

      # rolled back, and the empty cluster is still there for the next holder's reconcile to complete into
      assert holds_orders?(ctx.source)
      assert {:ok, %{topics: topics}} = MetadataServer.query({ctx.dest, node()}, &Function.identity/1)
      assert topics == %{}

      assert {:ok, grown} = ReplicatedDSRSM.complete_split(ctx.replicated, ctx.dest, ctx.token, [node()])
      assert ReplicatedDSRSM.vnode_for(grown, "orders") == {:ok, ctx.dest}
      assert holds_orders?(ctx.dest)
      refute holds_orders?(ctx.source)
    end

    test "a rollback the lease runs out on before the arc goes back leaves it ceded, for the reconcile" do
      ctx = broken_split_setup(:rd_rba, &MetadataServer.start(&1, [node()]))

      # one read follows the lifted fence, of the unreachable vnode's, and then the arc goes back
      assert ReplicatedDSRSM.split_vnode(ctx.broken, ctx.dest, ctx.token, [node()], lease_until_home(ctx, false, 1)) ==
               {:error, {:lost_lease, {:roll_back, {:reclaim, ctx.source}}}}

      # the topic is home and takes writes: the arc refuses only what the source does not hold
      assert [arc] = ceded_by(ctx.source)
      assert {:ok, 1} = commit(ctx.replicated, "orders", {:open_group, "g", "orders"})

      assert {:ok, _grown} = ReplicatedDSRSM.complete_split(ctx.replicated, ctx.dest, ctx.token, [node()])
      assert holds_orders?(ctx.dest)
      assert ceded_by(ctx.source) == [arc]
    end

    test "each split request waits no longer than what is left of the lease" do
      ctx = broken_split_setup(:rd_rbt, &MetadataServer.start(&1, [node()]))

      # the source stops answering, and 300 ms of lease are left: the read of it must give up then, not
      # after ra's five seconds
      source_pid = Process.whereis(ctx.source)
      :ok = :sys.suspend(source_pid)
      on_exit(fn -> if Process.alive?(source_pid), do: :sys.resume(source_pid) end)

      {elapsed_us, result} =
        :timer.tc(fn ->
          ReplicatedDSRSM.split_vnode(ctx.replicated, ctx.dest, ctx.token, [node()], fn -> {:ok, 300} end)
        end)

      :ok = :sys.resume(source_pid)

      # the read timed out, and with 300 ms left no rollback step is sent either
      assert result == {:error, {:lost_lease, {:roll_back, :read_new}}}
      assert elapsed_us < 4_000_000
    end

    test "a rollback that leaves topics on the new vnode reports itself incomplete" do
      # the source's group refuses every insert, so the move back cannot land there
      ctx = broken_split_setup(:rd_rbi, &RaCluster.start(Malachi.Test.RefusingInsertMachine, &1, [node()]))

      assert {:error, {:rollback_incomplete, :nodedown}} =
               ReplicatedDSRSM.split_vnode(ctx.broken, ctx.dest, ctx.token, [node()])

      assert holds_orders?(ctx.dest)
    end

    test "a resumed split stops before it starts the new vnode once the lease has run out" do
      ctx = broken_split_setup(:rd_rbs, &MetadataServer.start(&1, [node()]))

      # the first step bounded by the lease is the probe of the new vnode's seed
      assert ReplicatedDSRSM.complete_split(ctx.replicated, ctx.dest, ctx.token, [node()], fn -> :expired end) ==
               {:error, {:lost_lease, :probe}}

      assert {:error, _not_started} = MetadataServer.query({ctx.dest, node()}, &Function.identity/1)
      assert holds_orders?(ctx.source)
    end
  end

  describe "the arc a split takes" do
    # A source vnode holding "orders" with group "workers" open and at 5, and the token that displaces it.
    defp arc_setup(prefix, start_source) do
      unique = System.unique_integer([:positive])
      source = :"#{prefix}_src_#{unique}"
      dest = :"#{prefix}_dst_#{unique}"
      on_exit(fn -> Enum.each([source, dest], &MetadataServer.delete/1) end)

      {:ok, server} = start_source.(source)
      {:ok, replicated} = ReplicatedDSRSM.route_vnode(ReplicatedDSRSM.new(), source, 0, [node_of(server)])
      {:ok, root} = commit(replicated, "orders", {:create_topic, "orders", 4})
      {:ok, 1} = commit(replicated, "orders", {:open_group, "workers", "orders"})
      :ok = commit(replicated, "orders", position(root, 5))

      %{source: source, dest: dest, old: replicated, root: root, token: :erlang.phash2("orders", Integer.pow(2, 32))}
    end

    defp position(root, offset),
      do: {:commit_offset, "workers", "orders", %{root => {0, offset}}, Bitwise.bsl(1, 32) + 1}

    defp state_of(vnode) do
      {:ok, meta} = MetadataServer.query({vnode, node()}, &Function.identity/1)
      meta
    end

    test "a node still on the old ring is refused, and what it sends again by the new one is kept" do
      ctx = arc_setup(:rd_arc, &MetadataServer.start(&1, [node()]))
      {:ok, split} = ReplicatedDSRSM.split_vnode(ctx.old, ctx.dest, ctx.token, [node()])
      left = state_of(ctx.source)

      for command <- [
            position(ctx.root, 9),
            {:open_group, "workers", "orders"},
            {:open_group, "new", "orders"},
            {:create_topic, "orders", 4}
          ],
          do: assert(commit(ctx.old, "orders", command) == {:error, :migrating})

      assert state_of(ctx.source) == left

      assert commit(split, "orders", position(ctx.root, 9)) == :ok
      assert Metadata.committed_offsets(state_of(ctx.dest), "workers", "orders") == %{ctx.root => {0, 9}}

      # a resumed split cedes the same arc again and leaves the position alone
      assert {:ok, ^split} = ReplicatedDSRSM.complete_split(ctx.old, ctx.dest, ctx.token, [node()])
      assert state_of(ctx.source) == left
      assert Metadata.committed_offsets(state_of(ctx.dest), "workers", "orders") == %{ctx.root => {0, 9}}
    end

    # A budget that runs `action` at the split's third step, the ceding, and gives that step `timeout_ms`. The
    # two before it are the start of the new vnode and the first read of the source.
    defp at_ceding(action, timeout_ms \\ 60_000) do
      {:ok, steps} = Agent.start_link(fn -> 0 end)

      fn ->
        if Agent.get_and_update(steps, &{&1, &1 + 1}) == 2 do
          action.()
          {:ok, timeout_ms}
        else
          {:ok, 60_000}
        end
      end
    end

    test "a topic created after the source was first read and before it ceded the arc moves with the others" do
      ctx = arc_setup(:rd_arm, &MetadataServer.start(&1, [node()]))
      # the arc is everything up to the position of "orders"
      late = Enum.find(Stream.map(1..1_000, &"late-#{&1}"), &(:erlang.phash2(&1, Integer.pow(2, 32)) < ctx.token))
      budget = at_ceding(fn -> {:ok, _root} = commit(ctx.old, late, {:create_topic, late, 4}) end)

      assert {:ok, split} = ReplicatedDSRSM.split_vnode(ctx.old, ctx.dest, ctx.token, [node()], budget)
      assert ReplicatedDSRSM.vnode_for(split, late) == {:ok, ctx.dest}
      assert Metadata.get_topic(state_of(ctx.dest), late).name == late
      assert Metadata.get_topic(state_of(ctx.source), late) == nil
    end

    # The ceding times out on a source that stops for a moment, and reaches the log after the split gave up on it.
    defp split_with_late_ceding(ctx) do
      source_pid = Process.whereis(ctx.source)
      on_exit(fn -> if Process.alive?(source_pid), do: :sys.resume(source_pid) end)

      budget =
        at_ceding(
          fn ->
            :ok = :sys.suspend(source_pid)
            spawn(fn -> Process.sleep(1_000) && :sys.resume(source_pid) end)
          end,
          200
        )

      ReplicatedDSRSM.split_vnode(ctx.old, ctx.dest, ctx.token, [node()], budget)
    end

    for {name, prefix, machine} <- [
          {"a ceding that timed out and landed late is given back", :rd_art, Malachi.Cluster.MetadataMachine},
          {"a ceding that timed out on a source below its version leaves nothing to give back", :rd_arw,
           Malachi.Test.OlderCedeMachine}
        ] do
      test name do
        ctx = arc_setup(unquote(prefix), &RaCluster.start(unquote(machine), &1, [node()]))

        assert {:error, {:cede, {source, _arc}, {:error, _reason}}} = split_with_late_ceding(ctx)
        assert source == ctx.source
        assert state_of(ctx.source).ceded_arcs == []
        assert commit(ctx.old, "orders", position(ctx.root, 9)) == :ok
      end
    end

    test "a source that stops answering at the return of the arc leaves the rollback incomplete" do
      ctx = broken_split_setup(:rd_arx, &MetadataServer.start(&1, [node()]))
      {:ok, left} = Agent.start_link(fn -> false end)
      {:ok, steps_after} = Agent.start_link(fn -> 0 end)

      # once "orders" is home and unfenced, one read follows, of the unreachable vnode, and then the return
      budget = fn ->
        on_source = holds_orders?(ctx.source)
        unless on_source, do: Agent.update(left, fn _ -> true end)
        home = on_source and Agent.get(left, & &1) and fenced_on(ctx.source) == [] and not holds_orders?(ctx.dest)

        if home and Agent.get_and_update(steps_after, &{&1, &1 + 1}) == 1,
          do: :ra.stop_server(:default, {ctx.source, node()})

        {:ok, 60_000}
      end

      assert {:error, {:rollback_incomplete, _reason}} =
               ReplicatedDSRSM.split_vnode(ctx.broken, ctx.dest, ctx.token, [node()], budget)

      # the new vnode is kept for the split to be completed into once the source is back
      assert {:ok, _meta} = MetadataServer.query({ctx.dest, node()}, &Function.identity/1)
      :ok = :ra.restart_server(:default, {ctx.source, node()})
      assert {:ok, _split} = ReplicatedDSRSM.complete_split(ctx.replicated, ctx.dest, ctx.token, [node()])
      assert holds_orders?(ctx.dest)
    end

    test "a snapshot read while the arc is ceded follows the log once the split is undone" do
      ctx = arc_setup(:rd_ars, &MetadataServer.start(&1, [node()]))
      {:ok, _split} = ReplicatedDSRSM.split_vnode(ctx.old, ctx.dest, ctx.token, [node()])
      {:ok, cache, []} = ReplicatedDSRSM.snapshot(ctx.old)
      assert ReplicatedDSRSM.abort_split(ctx.old, ctx.dest, {ctx.dest, node()}) == :ok
      :ok = commit(ctx.old, "orders", {:delete_topic, "orders"})

      create = &ReplicatedMetadata.apply_command({ctx.source, node()}, &1, {:create_topic, "orders", 4})
      assert {cache, {:ok, _root}} = DSRSM.update_vnode(cache, "orders", create)
      assert DSRSM.get_topic(cache, "orders").name == "orders"
    end

    test "only the vnode the arc is taken from cedes it" do
      ctx = arc_setup(:rd_aro, &MetadataServer.start(&1, [node()]))
      other = :"rd_aro_other_#{System.unique_integer([:positive])}"
      on_exit(fn -> MetadataServer.delete(other) end)

      # the second vnode's arc ends just past the one the split then takes from the first
      {:ok, two} = ReplicatedDSRSM.add_vnode(ctx.old, other, ctx.token + 1, [node()])
      {:ok, _split} = ReplicatedDSRSM.split_vnode(two, ctx.dest, ctx.token, [node()])

      assert state_of(other).ceded_arcs == [{0, ctx.token, Integer.pow(2, 32)}]
      assert state_of(ctx.source).ceded_arcs == []
    end

    test "a split rolled back gives the arc back" do
      ctx = arc_setup(:rd_arb, &MetadataServer.start(&1, [node()]))
      down = :"rd_arb_zz_down_#{System.unique_integer([:positive])}"
      broken = %{ctx.old | vnodes: Map.put(ctx.old.vnodes, down, [:"nonexistent@127.0.0.1"])}

      assert {:error, _reason} = ReplicatedDSRSM.split_vnode(broken, ctx.dest, ctx.token, [node()])
      assert state_of(ctx.source).ceded_arcs == []
      assert commit(ctx.old, "orders", position(ctx.root, 9)) == :ok
    end

    test "a split aborted gives the arc back" do
      ctx = arc_setup(:rd_ara, &MetadataServer.start(&1, [node()]))

      {:ok, _split} = ReplicatedDSRSM.split_vnode(ctx.old, ctx.dest, ctx.token, [node()])
      assert [_arc] = state_of(ctx.source).ceded_arcs
      assert ReplicatedDSRSM.abort_split(ctx.old, ctx.dest, {ctx.dest, node()}) == :ok
      assert state_of(ctx.source).ceded_arcs == []

      # the source owns the arc again: a topic of it can be deleted and created there
      assert commit(ctx.old, "orders", {:delete_topic, "orders"}) == :ok
      assert {:ok, _root} = commit(ctx.old, "orders", {:create_topic, "orders", 4})
    end

    test "an aborted split leaves the arcs of the splits before it ceded" do
      ctx = arc_setup(:rd_arp, &MetadataServer.start(&1, [node()]))
      next = :"rd_arp_next_#{System.unique_integer([:positive])}"
      on_exit(fn -> MetadataServer.delete(next) end)

      {:ok, split} = ReplicatedDSRSM.split_vnode(ctx.old, ctx.dest, ctx.token, [node()])
      first = state_of(ctx.source).ceded_arcs
      {:ok, _twice} = ReplicatedDSRSM.split_vnode(split, next, ctx.token + 1_000, [node()])
      assert length(state_of(ctx.source).ceded_arcs) == 2

      assert ReplicatedDSRSM.abort_split(split, next, {next, node()}) == :ok
      assert state_of(ctx.source).ceded_arcs == first
    end

    test "a ceding the source recorded but did not confirm is undone" do
      ctx = arc_setup(:rd_aru, &RaCluster.start(Malachi.Test.RefusingCedeMachine, &1, [node()]))

      # this source commits the ceding and answers a refusal that is not the version's
      assert {:error, {:cede, {source, _arc}, {:ok, {:error, :refused}}}} =
               ReplicatedDSRSM.split_vnode(ctx.old, ctx.dest, ctx.token, [node()])

      assert source == ctx.source
      assert state_of(ctx.source).ceded_arcs == []
      assert commit(ctx.old, "orders", position(ctx.root, 9)) == :ok
    end

    test "a ceding the source did not confirm is given back even when the source shows no arc" do
      ctx = arc_setup(:rd_arz, &RaCluster.start(Malachi.Test.RefusingArcMachine, &1, [node()]))

      # the return was sent, since it is what this source refused: the ceding may still land before it
      assert {:error, {:rollback_incomplete, {:cede, {_source, _arc}, {:ok, {:error, :refused}}}}} =
               ReplicatedDSRSM.split_vnode(ctx.old, ctx.dest, ctx.token, [node()])
    end

    test "a rollback that cannot give the arc back is not reported complete" do
      ctx = arc_setup(:rd_arn, &RaCluster.start(Malachi.Test.RefusingReclaimMachine, &1, [node()]))
      {:ok, _split} = ReplicatedDSRSM.split_vnode(ctx.old, ctx.dest, ctx.token, [node()])

      assert ReplicatedDSRSM.abort_split(ctx.old, ctx.dest, {ctx.dest, node()}) == {:error, :incomplete}

      # the new vnode is kept, so the split can still be completed forward
      assert {:ok, _split} = ReplicatedDSRSM.complete_split(ctx.old, ctx.dest, ctx.token, [node()])
      assert holds_orders?(ctx.dest)
    end

    test "a topic deleted before the split is another one when created again on the new vnode" do
      ctx = arc_setup(:rd_flo, &MetadataServer.start(&1, [node()]))
      :ok = commit(ctx.old, "orders", {:retire_topic, "orders"})

      {:ok, split} = ReplicatedDSRSM.split_vnode(ctx.old, ctx.dest, ctx.token, [node()])
      assert {:ok, root} = commit(split, "orders", {:create_topic, "orders", 4})
      assert root != ctx.root
      assert state_of(ctx.dest).ranges |> Map.keys() == [root]

      # a consumer group of the deleted topic is refused at the generation it was given there
      assert commit(split, "orders", position(ctx.root, 9)) == {:error, :stale_epoch}
      assert {:ok, 3} = commit(split, "orders", {:open_group, "workers", "orders"})
    end

    test "a split whose new vnode refuses the floors is undone" do
      ctx = arc_setup(:rd_flr, &MetadataServer.start(&1, [node()]))
      {:ok, _other} = commit(ctx.old, "gone", {:create_topic, "gone", 4})
      :ok = commit(ctx.old, "gone", {:retire_topic, "gone"})
      {:ok, _server} = RaCluster.start(Malachi.Test.RefusingFloorsMachine, ctx.dest, [node()])

      assert ReplicatedDSRSM.complete_split(ctx.old, ctx.dest, ctx.token, [node()]) ==
               {:error, {:floors, ctx.source, {:ok, {:error, :refused}}}}

      assert holds_orders?(ctx.source)
      refute holds_orders?(ctx.dest)

      assert ReplicatedDSRSM.abort_split(ctx.old, ctx.dest, {ctx.dest, node()}) == :ok
      assert commit(ctx.old, "orders", position(ctx.root, 9)) == :ok
    end

    test "a split whose lease ran out before the floors sends nothing to the new vnode" do
      ctx = arc_setup(:rd_fll, &MetadataServer.start(&1, [node()]))
      {:ok, _other} = commit(ctx.old, "gone", {:create_topic, "gone", 4})
      :ok = commit(ctx.old, "gone", {:retire_topic, "gone"})
      {:ok, steps} = Agent.start_link(fn -> 0 end)

      # the start, the read, the ceding, the read after it, the fence of "orders" and the read after that
      budget = fn -> if Agent.get_and_update(steps, &{&1, &1 + 1}) < 6, do: {:ok, 60_000}, else: :expired end

      assert ReplicatedDSRSM.split_vnode(ctx.old, ctx.dest, ctx.token, [node()], budget) ==
               {:error, {:lost_lease, {:floors, ctx.source}}}

      assert state_of(ctx.dest).range_seq_floor == 0
      assert {:ok, _split} = ReplicatedDSRSM.complete_split(ctx.old, ctx.dest, ctx.token, [node()])
      assert state_of(ctx.dest).range_seq_floor == 1
    end

    test "a source below the command's version splits without ceding, and says so" do
      ctx = arc_setup(:rd_arv, &RaCluster.start(Malachi.Test.OlderCedeMachine, &1, [node()]))

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {:ok, split} = ReplicatedDSRSM.split_vnode(ctx.old, ctx.dest, ctx.token, [node()])
          assert ReplicatedDSRSM.vnode_for(split, "orders") == {:ok, ctx.dest}
        end)

      assert log =~ Malachi.I18n.t(:split_arc_not_ceded, source: inspect(ctx.source), vnode: inspect(ctx.dest))
      assert holds_orders?(ctx.dest)
      assert ReplicatedDSRSM.abort_split(ctx.old, ctx.dest, {ctx.dest, node()}) == :ok
      assert holds_orders?(ctx.source)
    end

    test "a split whose lease ran out before the ceding sends nothing, and the next one completes it" do
      ctx = arc_setup(:rd_arl, &MetadataServer.start(&1, [node()]))
      {:ok, steps} = Agent.start_link(fn -> 0 end)

      # the start of the new vnode and the read of the source are the first two steps
      budget = fn -> if Agent.get_and_update(steps, &{&1, &1 + 1}) < 2, do: {:ok, 60_000}, else: :expired end

      assert ReplicatedDSRSM.split_vnode(ctx.old, ctx.dest, ctx.token, [node()], budget) ==
               {:error, {:lost_lease, {:cede, ctx.source}}}

      assert state_of(ctx.source).ceded_arcs == []
      assert {:ok, _split} = ReplicatedDSRSM.complete_split(ctx.old, ctx.dest, ctx.token, [node()])
      assert commit(ctx.old, "orders", position(ctx.root, 9)) == {:error, :migrating}
    end
  end

  defp node_of({_name, node}), do: node
end
