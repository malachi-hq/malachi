defmodule Malachi.Cluster.VnodeSplitTest do
  # End-to-end vnode split over real Raft: forms a vnode's ra cluster with a topic and a membership server
  # seeded with the version-0 topology, then VnodeSplit.split migrates the displaced topic and advances +
  # publishes the topology. Tagged so it can be excluded where multi-node networking is unavailable.
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog
  import Malachi.Test.TeardownHelper

  @moduletag :multinode

  alias Malachi.Cluster.HashRing
  alias Malachi.Cluster.MembershipServer
  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.ReplicatedDSRSM
  alias Malachi.Cluster.RingTopology
  alias Malachi.Cluster.SplitCoordinator
  alias Malachi.Cluster.TopologyPublisher
  alias Malachi.Cluster.VnodeSplit
  alias Malachi.Metadata
  alias Malachi.Test.Distribution

  setup_all do
    :ok = Distribution.ensure_started()

    {:ok, _} = Application.ensure_all_started(:ra)
    :ok
  end

  defp start_membership(topology) do
    name = :"vsplit_ms_#{System.unique_integer([:positive])}"
    {:ok, pid} = MembershipServer.start_link(name: name, peers: [], topology: topology, protocol_period: 3_600_000)
    on_exit(fn -> stop_quietly(pid) end)
    name
  end

  # The split machinery's own tests are about the migration, not about durability, so they publish
  # straight to the membership. The durable store is covered by RingServerTest and the restart test.
  defp split_opts(membership, lease \\ fn -> {:ok, 0, :infinity} end) do
    [publish: TopologyPublisher.gossip_only(membership), lease: lease]
  end

  # ra may need a moment to elect after cluster start; retry the command until it lands.
  defp commit(replicated, topic, command, remaining_ms \\ 5_000) do
    case ReplicatedDSRSM.command(replicated, topic, command) do
      {:error, {:raft, _reason}} when remaining_ms > 0 ->
        Process.sleep(100) && commit(replicated, topic, command, remaining_ms - 100)

      reply ->
        reply
    end
  end

  test "split migrates the displaced topic over ra and advances + publishes the topology; refuses when not leader" do
    unique = System.unique_integer([:positive])
    source = :"vsplit_src_#{unique}"
    dest = :"vsplit_dst_#{unique}"
    on_exit(fn -> Enum.each([source, dest], &MetadataServer.delete/1) end)

    # a single-vnode cluster on the local node holding a topic
    {:ok, replicated} = ReplicatedDSRSM.add_vnode(ReplicatedDSRSM.new(), source, 0, [node()])
    {:ok, _root} = commit(replicated, "orders", {:create_topic, "orders", 4})

    # a membership seeded with the version-0 routing topology (the boot baseline a split advances from)
    membership = start_membership(RingTopology.new(replicated.ring, %{source => [node()]}))
    token = :erlang.phash2("orders", Integer.pow(2, 32))

    # a non-leader refuses (only the lease holder splits)
    assert VnodeSplit.split(membership, dest, token, [node()], split_opts(membership, fn -> :error end)) ==
             {:error, :not_leader}

    # the leader splits end to end
    assert :ok = VnodeSplit.split(membership, dest, token, [node()], split_opts(membership))

    # the topology bumped twice: begin_split (v1, intent recorded) then advance (v2, split complete) - and
    # the completed topology has the new vnode with the intent cleared, published back to the membership
    topo = MembershipServer.topology(membership)
    assert topo.version == 2
    assert topo.pending == nil
    assert topo.ring |> HashRing.vnode_ids() |> Enum.sort() == Enum.sort([source, dest])
    assert topo.placements[dest] == [node()]
    assert RingTopology.formed?(topo, dest)

    # and the migration happened over ra: "orders" now lives in the new vnode's cluster
    grown = %ReplicatedDSRSM{ring: topo.ring, vnodes: RingTopology.seeds(topo)}
    assert ReplicatedDSRSM.vnode_for(grown, "orders") == {:ok, dest}
    {:ok, dest_meta} = ReplicatedDSRSM.query(grown, "orders", &Function.identity/1)
    assert Metadata.get_topic(dest_meta, "orders").name == "orders"
  end

  test "a publication the ring store refuses is logged, and the caller's contract is unchanged" do
    unique = System.unique_integer([:positive])
    source = :"vsplit_refused_src_#{unique}"
    dest = :"vsplit_refused_dst_#{unique}"
    on_exit(fn -> Enum.each([source, dest], &MetadataServer.delete/1) end)

    {:ok, replicated} = ReplicatedDSRSM.add_vnode(ReplicatedDSRSM.new(), source, 0, [node()])
    {:ok, _root} = commit(replicated, "orders", {:create_topic, "orders", 4})

    membership = start_membership(RingTopology.new(replicated.ring, %{source => [node()]}))
    token = :erlang.phash2("orders", Integer.pow(2, 32))

    # the intent publishes, the migration then fails (unreachable placement), and the store refuses the
    # clear_pending that follows. That refusal is best-effort by design, so the caller still gets the
    # migration error; what must not happen is it passing unrecorded.
    refuse_clear = fn topology, expected_version, fence ->
      if topology.pending == nil do
        {:error, {:conflict, :stale_writer}}
      else
        TopologyPublisher.gossip_only(membership).(topology, expected_version, fence)
      end
    end

    log =
      capture_log(fn ->
        assert {:error, _migration_reason} =
                 VnodeSplit.split(membership, dest, token, [:"nonexistent@127.0.0.1"],
                   publish: refuse_clear,
                   lease: fn -> {:ok, 0, :infinity} end
                 )
      end)

    assert log =~ "The ring store refused the publication"
    assert log =~ "clearing an aborted split"
    assert log =~ inspect(dest)
    assert log =~ "the intent stays recorded", "the operator has to be told a retry is still coming"
  end

  test "a logical split failure clears the intent and leaves the ring unchanged" do
    unique = System.unique_integer([:positive])
    source = :"vsplit_fail_src_#{unique}"
    dest = :"vsplit_fail_dst_#{unique}"
    on_exit(fn -> Enum.each([source, dest], &MetadataServer.delete/1) end)

    {:ok, replicated} = ReplicatedDSRSM.add_vnode(ReplicatedDSRSM.new(), source, 0, [node()])
    {:ok, _root} = commit(replicated, "orders", {:create_topic, "orders", 4})

    membership = start_membership(RingTopology.new(replicated.ring, %{source => [node()]}))
    token = :erlang.phash2("orders", Integer.pow(2, 32))

    # the new vnode's ra cluster can't form on an unreachable node -> split_vnode fails; do_split records the
    # intent (v1) then, seeing the failure, clears it (v2). No crash happened, so nothing is left pending.
    assert {:error, _reason} =
             VnodeSplit.split(membership, dest, token, [:"nonexistent@127.0.0.1"], split_opts(membership))

    topo = MembershipServer.topology(membership)
    assert topo.version == 2
    assert topo.pending == nil
    # the ring is untouched: the split never took effect, only the source exists
    assert HashRing.vnode_ids(topo.ring) == [source]
  end

  test "reconcile completes a split whose coordinator crashed mid-way (intent pending): topic on the new vnode" do
    unique = System.unique_integer([:positive])
    source = :"vsplit_rec_src_#{unique}"
    dest = :"vsplit_rec_dst_#{unique}"
    on_exit(fn -> Enum.each([source, dest], &MetadataServer.delete/1) end)

    {:ok, replicated} = ReplicatedDSRSM.add_vnode(ReplicatedDSRSM.new(), source, 0, [node()])
    {:ok, root} = commit(replicated, "orders", {:create_topic, "orders", 4})
    :ok = commit(replicated, "orders", {:commit_offset, "workers", "orders", %{root => 500}})
    token = :erlang.phash2("orders", Integer.pow(2, 32))

    # simulate a crash mid-split: the migration ran (so "orders" physically lives on dest and dest's cluster
    # is up), but the coordinator died before advancing the topology, so the membership still carries the
    # *pending intent* over the *old* ring (begin_split, v1), exactly the interrupted state B2-2 leaves.
    {:ok, _grown} = ReplicatedDSRSM.split_vnode(replicated, dest, token, [node()])
    base = RingTopology.new(replicated.ring, %{source => [node()]})
    membership = start_membership(RingTopology.begin_split(base, dest, token, [node()]))

    # a non-leader does not reconcile; the leader drives the interrupted split *forward* to completion
    assert VnodeSplit.reconcile(membership, split_opts(membership, fn -> :error end)) == {:error, :not_leader}
    assert :ok = VnodeSplit.reconcile(membership, split_opts(membership))

    # the completed topology was published: version advanced (v2), intent cleared, ring grown with the new vnode
    topo = MembershipServer.topology(membership)
    assert topo.version == 2
    assert topo.pending == nil
    assert topo.ring |> HashRing.vnode_ids() |> Enum.sort() == Enum.sort([source, dest])
    assert topo.placements[dest] == [node()]
    # the split formed the new vnode, so the ring it publishes marks it as formed
    assert RingTopology.formed?(topo, dest)

    # "orders" now lives on the new vnode with its offsets, writable (the split finished, not rolled back)
    grown = %ReplicatedDSRSM{ring: topo.ring, vnodes: RingTopology.seeds(topo)}
    assert ReplicatedDSRSM.vnode_for(grown, "orders") == {:ok, dest}
    {:ok, dest_meta} = ReplicatedDSRSM.query(grown, "orders", &Function.identity/1)
    assert Metadata.get_topic(dest_meta, "orders").name == "orders"
    assert Metadata.committed_offsets(dest_meta, "workers", "orders") == %{root => 500}
    assert commit(grown, "orders", {:commit_offset, "workers", "orders", %{root => 900}}) == :ok

    # the source no longer holds it (it was migrated forward, not restored)
    {:ok, src_meta} = MetadataServer.query({source, node()}, &Function.identity/1)
    assert Metadata.get_topic(src_meta, "orders") == nil
  end

  test "reconcile keeps the intent pending when the new vnode is unreachable (retry later, no data loss)" do
    unique = System.unique_integer([:positive])
    source = :"vsplit_unreach_src_#{unique}"
    on_exit(fn -> MetadataServer.delete(source) end)

    {:ok, replicated} = ReplicatedDSRSM.add_vnode(ReplicatedDSRSM.new(), source, 0, [node()])
    {:ok, _root} = commit(replicated, "orders", {:create_topic, "orders", 4})
    token = :erlang.phash2("orders", Integer.pow(2, 32))

    # a pending intent whose new vnode lives on an unreachable node: complete_split cannot start that vnode's
    # cluster, so it fails before migrating anything and reconcile must NOT clear the intent (retry later)
    base = RingTopology.new(replicated.ring, %{source => [node()]})
    dest = :"vsplit_unreach_dst_#{unique}"
    pending = RingTopology.begin_split(base, dest, token, [:"nonexistent@127.0.0.1"])
    membership = start_membership(pending)

    # the seed is silent, so whether the new vnode exists cannot be told: it is reported, never formed
    assert VnodeSplit.reconcile(membership, split_opts(membership)) == {:error, {:not_ready, dest}}

    # the intent is still pending (v1, unchanged) for a later reconcile; the source is untouched
    topo = MembershipServer.topology(membership)
    assert topo.version == 1
    assert topo.pending == pending.pending
    {:ok, meta} = ReplicatedDSRSM.query(replicated, "orders", &Function.identity/1)
    assert Metadata.get_topic(meta, "orders").name == "orders"
    assert meta.migrating == %{}
  end

  describe "bounded by the lease" do
    # A source vnode holding 16 topics, of which a split at 2^31 displaces at least three, and a membership
    # carrying the version-0 topology.
    defp split_setup(prefix) do
      unique = System.unique_integer([:positive])
      source = :"#{prefix}_src_#{unique}"
      dest = :"#{prefix}_dst_#{unique}"
      on_exit(fn -> Enum.each([source, dest], &MetadataServer.delete/1) end)

      {:ok, replicated} = ReplicatedDSRSM.add_vnode(ReplicatedDSRSM.new(), source, 0, [node()])
      names = for index <- 1..16, do: "topic-#{index}"
      for name <- names, do: {:ok, _root} = commit(replicated, name, {:create_topic, name, 4})

      token = Integer.pow(2, 31)
      {:ok, grown_ring} = HashRing.add_vnode(replicated.ring, dest, token)
      displaced = for name <- names, HashRing.route(grown_ring, name) == {:ok, dest}, do: name
      assert length(displaced) >= 3

      membership = start_membership(RingTopology.new(replicated.ring, %{source => [node()]}))
      %{source: source, dest: dest, token: token, names: names, displaced: displaced, membership: membership}
    end

    # A lease held at `fence` for as long as `held?` answers true, read on every call.
    defp lease_while(fence, held?), do: fn -> if held?.(), do: {:ok, fence, 60_000}, else: :error end

    defp topics_on(vnode) do
      case MetadataServer.query({vnode, node()}, &Function.identity/1) do
        {:ok, meta} -> meta.topics |> Map.keys() |> Enum.sort()
        {:error, _not_started} -> []
      end
    end

    defp fenced_on(vnode) do
      {:ok, meta} = MetadataServer.query({vnode, node()}, &Function.identity/1)
      meta.migrating |> Map.keys() |> Enum.sort()
    end

    defp split_cut(ctx, lease) do
      capture_log(fn ->
        send(
          self(),
          {:split, VnodeSplit.split(ctx.membership, ctx.dest, ctx.token, [node()], split_opts(ctx.membership, lease))}
        )
      end)
    end

    # The issue's outcome, checked against the published ring: every topic on the one vnode it routes
    # to, none on the other, and no fence left anywhere.
    defp assert_completed(ctx) do
      topo = MembershipServer.topology(ctx.membership)
      assert topo.pending == nil
      assert topo.ring |> HashRing.vnode_ids() |> Enum.sort() == Enum.sort([ctx.source, ctx.dest])

      on_source = topics_on(ctx.source)
      on_dest = topics_on(ctx.dest)

      for name <- ctx.names do
        {:ok, owner} = HashRing.route(topo.ring, name)
        holders = for {vnode, topics} <- [{ctx.source, on_source}, {ctx.dest, on_dest}], name in topics, do: vnode
        assert holders == [owner], "#{name} is on #{inspect(holders)}, the ring routes it to #{owner}"
      end

      assert fenced_on(ctx.source) == []
      assert fenced_on(ctx.dest) == []
      topo
    end

    test "a holder whose lease runs out between a topic's insert and its extract stops there and undoes nothing" do
      ctx = split_setup(:vsplit_cut_ins)

      log = split_cut(ctx, lease_while(0, fn -> topics_on(ctx.dest) == [] end))
      assert_received {:split, {:error, {:lost_lease, {:extract, first}}}}

      # nothing published after the intent: still pending at version 1, the ring not advanced
      topo = MembershipServer.topology(ctx.membership)
      assert topo.version == 1
      assert topo.pending.new_vnode == ctx.dest

      # the topic is on both vnodes, its source copy fenced, and nothing was moved back
      assert first in ctx.displaced
      assert topics_on(ctx.dest) == [first]
      assert topics_on(ctx.source) == Enum.sort(ctx.names)
      assert fenced_on(ctx.source) == Enum.sort(ctx.displaced)

      assert log =~ "The split for vnode"
      assert log =~ "this node's lease ran out"
      assert log =~ inspect(ctx.dest)

      # the next holder completes it forward from that state
      assert :ok = VnodeSplit.reconcile(ctx.membership, split_opts(ctx.membership, fn -> {:ok, 1, :infinity} end))
      assert assert_completed(ctx).version == 2
    end

    test "a holder whose lease runs out after a topic's extract stops before the next insert" do
      ctx = split_setup(:vsplit_cut_ext)

      _log = split_cut(ctx, lease_while(0, fn -> topics_on(ctx.source) == Enum.sort(ctx.names) end))
      assert_received {:split, {:error, {:lost_lease, {:insert, second}}}}

      [first] = topics_on(ctx.dest)
      assert second in ctx.displaced and second != first
      refute first in topics_on(ctx.source)
      assert MembershipServer.topology(ctx.membership).version == 1

      assert :ok = VnodeSplit.reconcile(ctx.membership, split_opts(ctx.membership, fn -> {:ok, 1, :infinity} end))
      assert assert_completed(ctx).version == 2
    end

    test "a holder whose lease runs out while it fences the displaced topics stops before the next fence" do
      ctx = split_setup(:vsplit_cut_fence)

      _log = split_cut(ctx, lease_while(0, fn -> fenced_on(ctx.source) == [] end))
      assert_received {:split, {:error, {:lost_lease, {:fence, second}}}}

      # one topic fenced, none moved
      assert [first] = fenced_on(ctx.source)
      assert second in ctx.displaced and second != first
      assert topics_on(ctx.dest) == []
      assert MembershipServer.topology(ctx.membership).version == 1

      assert :ok = VnodeSplit.reconcile(ctx.membership, split_opts(ctx.membership, fn -> {:ok, 1, :infinity} end))
      assert assert_completed(ctx).version == 2
    end

    test "a reconcile whose lease runs out stops too, and a third holder completes the split" do
      ctx = split_setup(:vsplit_cut_rec)

      _log = split_cut(ctx, lease_while(0, fn -> topics_on(ctx.dest) == [] end))
      assert_received {:split, {:error, {:lost_lease, _step}}}

      # B resumes, moves one more topic, and loses the lease in turn: the intent stays pending
      b_lease = lease_while(1, fn -> length(topics_on(ctx.dest)) < 2 end)

      log =
        capture_log(fn -> assert :ok = VnodeSplit.reconcile(ctx.membership, split_opts(ctx.membership, b_lease)) end)

      assert log =~ "this node's lease ran out"
      assert MembershipServer.topology(ctx.membership).version == 1
      assert length(topics_on(ctx.dest)) == 2

      assert :ok = VnodeSplit.reconcile(ctx.membership, split_opts(ctx.membership, fn -> {:ok, 2, :infinity} end))
      assert assert_completed(ctx).version == 2
    end

    test "a lease held again under another fence counts as lost: the split stops before it starts the new vnode" do
      ctx = split_setup(:vsplit_refenced)
      {:ok, reads} = Agent.start_link(fn -> 0 end)

      # the first read (the split's own) answers fence 1, every later one fence 2: another holder acted
      lease = fn ->
        fence = if Agent.get_and_update(reads, &{&1, &1 + 1}) == 0, do: 1, else: 2
        {:ok, fence, 60_000}
      end

      _log = split_cut(ctx, lease)
      assert_received {:split, {:error, {:lost_lease, :start}}}
      assert MembershipServer.topology(ctx.membership).version == 1
      assert topics_on(ctx.dest) == []
      assert fenced_on(ctx.source) == []

      assert :ok = VnodeSplit.reconcile(ctx.membership, split_opts(ctx.membership, fn -> {:ok, 2, :infinity} end))
      assert assert_completed(ctx).version == 2
    end

    defp eventually(check, attempts \\ 300) do
      cond do
        check.() -> :ok
        attempts == 0 -> flunk("the condition never held")
        true -> Process.sleep(20) && eventually(check, attempts - 1)
      end
    end

    test "a split cut short while this node keeps the lease is completed by the coordinator's own retry" do
      ctx = split_setup(:vsplit_retry)
      {:ok, blip} = Agent.start_link(fn -> :armed end)

      # held at fence 0 throughout, except for one read that misses it, right after the first topic
      # reached the new vnode: no loss and no acquisition follow, so no `on_acquired` reconciles it
      lease = fn ->
        missed? = topics_on(ctx.dest) != [] and Agent.get_and_update(blip, &{&1, :spent}) == :armed
        if missed?, do: :error, else: {:ok, 0, 60_000}
      end

      {:ok, coord} =
        SplitCoordinator.start_link(
          membership: ctx.membership,
          publish: TopologyPublisher.gossip_only(ctx.membership),
          lease: lease,
          retry_ms: 50
        )

      on_exit(fn -> stop_quietly(coord) end)

      log =
        capture_log(fn ->
          send(self(), {:split, SplitCoordinator.split(coord, ctx.dest, ctx.token, [node()])})
          eventually(fn -> MembershipServer.topology(ctx.membership).version == 2 end)
        end)

      assert_received {:split, {:error, {:lost_lease, {:extract, _first}}}}
      # reported as a pause with the lease still held, not as a lease that ran out
      assert log =~ "this node still holds the lease"
      refute log =~ "this node's lease ran out"
      assert_completed(ctx)
      assert :sys.get_state(coord).retry_timer == nil
    end

    test "a split whose rollback leaves topics on the new vnode keeps its intent pending" do
      unique = System.unique_integer([:positive])
      # the source sorts before the unreachable vnode, so "orders" has moved when the migration fails, and
      # its group refuses every insert, so the move back cannot land
      source = :"vsplit_rbi_a_src_#{unique}"
      down = :"vsplit_rbi_z_down_#{unique}"
      dest = :"vsplit_rbi_dst_#{unique}"
      on_exit(fn -> Enum.each([source, dest], &MetadataServer.delete/1) end)

      {:ok, server} = RaCluster.start(Malachi.Test.RefusingInsertMachine, source, [node()])
      {:ok, ring} = HashRing.add_vnode(HashRing.new(), source, Integer.pow(2, 32) - 1)
      {:ok, ring} = HashRing.add_vnode(ring, down, 1)
      {_source, source_node} = server
      replicated = %ReplicatedDSRSM{ring: ring, vnodes: %{source => [source_node]}}
      {:ok, _root} = commit(replicated, "orders", {:create_topic, "orders", 4})

      membership = start_membership(RingTopology.new(ring, %{source => [node()], down => [:"nonexistent@127.0.0.1"]}))
      token = :erlang.phash2("orders", Integer.pow(2, 32))
      assert token > 1

      log =
        capture_log(fn ->
          assert {:error, {:rollback_incomplete, _reason}} =
                   VnodeSplit.split(membership, dest, token, [node()], split_opts(membership))
        end)

      assert log =~ "its rollback left topics on the new vnode"
      topo = MembershipServer.topology(membership)
      assert topo.version == 1
      assert topo.pending.new_vnode == dest
    end

    test "a split is refused while another is pending, leaving the pending one intact" do
      ctx = split_setup(:vsplit_refused)

      _log = split_cut(ctx, lease_while(0, fn -> topics_on(ctx.dest) == [] end))
      assert_received {:split, {:error, {:lost_lease, _step}}}
      pending = MembershipServer.topology(ctx.membership)

      other = :"vsplit_refused_other_#{System.unique_integer([:positive])}"

      assert VnodeSplit.split(ctx.membership, other, 1_000, [node()], split_opts(ctx.membership)) ==
               {:error, {:split_pending, ctx.dest}}

      assert MembershipServer.topology(ctx.membership) == pending
      assert {:error, _not_started} = MetadataServer.query({other, node()}, &Function.identity/1)
    end
  end
end
