defmodule Malachi.Cluster.ReplicatedDSRSMTest do
  # async: false, ra is global/stateful.
  use ExUnit.Case, async: false

  alias Malachi.Cluster.DSRSM
  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.ReplicatedDSRSM
  alias Malachi.Cluster.VnodeMember
  alias Malachi.Consumer.CoordinatorRouter
  alias Malachi.Metadata
  alias Malachi.Routing
  alias Malachi.Test.RouterTopology
  alias Malachi.Test.SilentRaMember

  setup_all do
    :ok
  end

  # Two vnodes at fixed tokens, with unique names per test (ra clusters are global).
  defp start_cluster do
    suffix = System.unique_integer([:positive])
    a = :"rd_a_#{suffix}"
    b = :"rd_b_#{suffix}"
    {:ok, state} = ReplicatedDSRSM.new(ring_bits: 4) |> ReplicatedDSRSM.add_vnode(a, 4)
    {:ok, state} = ReplicatedDSRSM.add_vnode(state, b, 12)
    on_exit(fn -> ReplicatedDSRSM.delete(state) end)
    {state, a, b}
  end

  test "routes commands to the owning vnode's Raft cluster and serves consistent queries" do
    {state, _a, _b} = start_cluster()

    assert {:ok, root_id} = ReplicatedDSRSM.command(state, "events", {:create_topic, "events", 4})

    assert {:ok, %{name: "events", keyspace_size: 16, state: :active}} =
             ReplicatedDSRSM.query(state, "events", &Metadata.get_topic(&1, "events"))

    assert {:ok, left_id, right_id} = ReplicatedDSRSM.command(state, "events", {:split_range, root_id})

    assert {:ok, active} =
             ReplicatedDSRSM.query(state, "events", &Metadata.active_ranges_of_topic(&1, "events"))

    assert Enum.sort(Enum.map(active, & &1.id)) == Enum.sort([left_id, right_id])
  end

  test "shards topics across vnodes (each lives only in the cluster it routes to)" do
    {state, _a, _b} = start_cluster()

    names = for index <- 0..9, do: "topic-#{index}"
    for name <- names, do: assert({:ok, _root} = ReplicatedDSRSM.command(state, name, {:create_topic, name, 4}))

    # every topic is retrievable from the vnode it routes to, and absent from the other
    for name <- names do
      {:ok, owner} = ReplicatedDSRSM.vnode_for(state, name)
      assert {:ok, %{name: ^name}} = ReplicatedDSRSM.query(state, name, &Metadata.get_topic(&1, name))

      for other <- ReplicatedDSRSM.vnode_ids(state) -- [owner] do
        # querying the non-owning vnode directly must not find the topic
        server_id = ReplicatedDSRSM.server_for(state, other)
        assert {:ok, nil} = MetadataServer.query(server_id, &Metadata.get_topic(&1, name))
      end
    end

    # and at least one topic landed on each vnode (real sharding)
    owners = Enum.map(names, fn name -> elem(ReplicatedDSRSM.vnode_for(state, name), 1) end)
    assert length(Enum.uniq(owners)) >= 2
  end

  test "rejected commands return the machine error reply; empty ring reports no vnode" do
    {state, _a, _b} = start_cluster()
    {:ok, _root} = ReplicatedDSRSM.command(state, "events", {:create_topic, "events", 4})
    assert {:error, :already_exists} = ReplicatedDSRSM.command(state, "events", {:create_topic, "events", 4})

    empty = ReplicatedDSRSM.new(ring_bits: 4)
    assert {:error, :no_vnode} = ReplicatedDSRSM.command(empty, "events", {:create_topic, "events", 4})
    assert {:error, :no_vnode} = ReplicatedDSRSM.query(empty, "events", &Metadata.get_topic(&1, "events"))
  end

  test "snapshot names the vnodes it could not read instead of passing their emptiness off as metadata" do
    # route to a server that was never started; snapshot must not fail, only yield empty metadata
    {:ok, state} =
      ReplicatedDSRSM.route_vnode(ReplicatedDSRSM.new(ring_bits: 4), :rd_ghost, 0, [node()])

    assert {:ok, cache, unreachable} = ReplicatedDSRSM.snapshot(state)
    assert DSRSM.get_topic(cache, "anything") == nil

    # The empty metadata alone is indistinguishable from a vnode that genuinely holds no topics, and a
    # reader that installs it deletes live topics from its cache. The id is what makes them different.
    assert unreachable == [:rd_ghost]
  end

  test "snapshot reads the vnodes concurrently and bounds each read" do
    # Three vnodes that answer nothing. Read sequentially with ra's default this costs 15s, which is
    # the shape that used to sit inside the broker's loop (#178). Concurrent and bounded, it costs one
    # timeout for all three, and every one of them is reported unreachable rather than empty.
    suffix = System.unique_integer([:positive])
    names = for i <- 0..2, do: :"rd_silent_#{i}_#{suffix}"

    for name <- names do
      {:ok, _pid} = SilentRaMember.start_link(name)
      on_exit(fn -> SilentRaMember.stop(name) end)
    end

    state =
      names
      |> Enum.with_index()
      |> Enum.reduce(ReplicatedDSRSM.new(ring_bits: 4), fn {name, index}, acc ->
        {:ok, acc} = ReplicatedDSRSM.route_vnode(acc, name, index * 4, [node()])
        acc
      end)

    {elapsed_us, {:ok, cache, unreachable}} =
      :timer.tc(fn -> ReplicatedDSRSM.snapshot(state, timeout: 300) end)

    assert Enum.sort(unreachable) == Enum.sort(names)
    assert DSRSM.get_topic(cache, "anything") == nil

    # One timeout for the set, not one per vnode. The bound is generous: the claim is that three reads
    # overlapped, not that the scheduler hit 300ms exactly.
    assert elapsed_us < 2_000_000, "three bounded reads took #{div(elapsed_us, 1000)}ms; they serialized"
  end

  test "snapshot with no timeout keeps ra's own default" do
    # The call sites that do not pass one must not change behaviour, so the default is pinned here.
    name = :"rd_default_#{System.unique_integer([:positive])}"
    {:ok, _pid} = SilentRaMember.start_link(name)
    on_exit(fn -> SilentRaMember.stop(name) end)

    {:ok, state} = ReplicatedDSRSM.route_vnode(ReplicatedDSRSM.new(ring_bits: 4), name, 0, [node()])

    {elapsed_us, {:ok, _cache, unreachable}} = :timer.tc(fn -> ReplicatedDSRSM.snapshot(state) end)

    assert unreachable == [name]
    assert elapsed_us >= 4_000_000, "gave up after #{div(elapsed_us, 1000)}ms, before ra's 5s default"
  end

  test "snapshot survives members that redirect to each other instead of answering" do
    # `ra` follows a `{redirect, Leader}` reply by calling that leader with a FRESH full timeout, so two
    # members that each name the other cost unbounded time without any single call ever timing out. The
    # per-read bound cannot see that; the bound on the whole read is what ends it, and the vnode comes
    # back as what it is, one that did not answer.
    suffix = System.unique_integer([:positive])
    a = :"rd_ping_#{suffix}"
    b = :"rd_pong_#{suffix}"

    {:ok, _pid} = SilentRaMember.start_redirecting(a, {b, node()}, 20)
    on_exit(fn -> SilentRaMember.stop(a) end)
    {:ok, _pid} = SilentRaMember.start_redirecting(b, {a, node()}, 20)
    on_exit(fn -> SilentRaMember.stop(b) end)

    {:ok, state} = ReplicatedDSRSM.route_vnode(ReplicatedDSRSM.new(ring_bits: 4), a, 0, [node()])

    {elapsed_us, {:ok, _cache, unreachable}} =
      :timer.tc(fn -> ReplicatedDSRSM.snapshot(state, timeout: 300) end)

    assert unreachable == [a]
    assert elapsed_us < 5_000_000, "the redirect loop ran for #{div(elapsed_us, 1000)}ms before it was cut"
  end

  test "snapshot of a ring with no vnodes reads nothing" do
    assert {:ok, cache, []} = ReplicatedDSRSM.snapshot(ReplicatedDSRSM.new(ring_bits: 4), timeout: 50)
    assert DSRSM.get_topic(cache, "anything") == nil
  end

  test "snapshot reports a vnode it did read as reachable" do
    {state, _a, _b} = start_cluster()
    {:ok, _root} = ReplicatedDSRSM.command(state, "events", {:create_topic, "events", 4})

    assert {:ok, cache, []} = ReplicatedDSRSM.snapshot(state)
    assert DSRSM.get_topic(cache, "events").name == "events"
  end

  test "a node with the ring from before a split is told a moved topic is migrating, never that it does not exist" do
    RouterTopology.clear()
    {before, a, b} = start_cluster()
    names = for index <- 0..15, do: "topic-#{index}"
    for name <- names, do: {:ok, _root} = ReplicatedDSRSM.command(before, name, {:create_topic, name, 4})
    {:ok, previous, []} = ReplicatedDSRSM.snapshot(before)
    assert previous.ceded == %{}

    new_vnode = :"rd_new_#{System.unique_integer([:positive])}"
    {:ok, grown} = ReplicatedDSRSM.split_vnode(before, new_vnode, 8)
    on_exit(fn -> RaCluster.delete({new_vnode, node()}) end)
    moved = Enum.filter(names, &(ReplicatedDSRSM.vnode_for(grown, &1) == {:ok, new_vnode}))
    assert moved != []

    :ok = CoordinatorRouter.put_topology(before.ring, %{a => [node()], b => [node()]})

    for name <- names do
      if name in moved do
        assert Routing.read_topic_routes(name) == {:error, :migrating}
        assert Routing.read_topic_metadata(name) == {:error, :migrating}
        assert Routing.read_group_known("g", name) == {:error, :migrating}
      else
        assert {:ok, %{topic: ^name}} = Routing.read_topic_routes(name)
        assert Routing.read_group_known("g", name) == {:ok, false}
      end
    end

    # A name no vnode ever held is still missing where its part of the ring was not given away.
    missing =
      Enum.find(Stream.map(0..1_000, &"missing-#{&1}"), &(ReplicatedDSRSM.vnode_for(grown, &1) != {:ok, new_vnode}))

    assert Routing.read_topic_routes(missing) == {:error, :no_such_topic}

    # The same node's cache: the vnodes answer without the moved topics, and it keeps what it had of them.
    {:ok, fresh, []} = ReplicatedDSRSM.snapshot(before)
    for name <- moved, do: assert(DSRSM.get_topic(fresh, name) == nil)
    kept = DSRSM.retain_ceded(fresh, previous)
    for name <- names, do: assert(DSRSM.get_topic(kept, name) == DSRSM.get_topic(previous, name))

    # With the new ring the topics are found again, and the group is a question the new vnode answers.
    :ok = CoordinatorRouter.put_topology(grown.ring, %{a => [node()], b => [node()], new_vnode => [node()]})
    for name <- names, do: assert({:ok, %{topic: ^name}} = Routing.read_topic_routes(name))
    for name <- moved, do: assert(Routing.read_group_known("g", name) == {:ok, false})
  end

  test "a split whose destination refuses the insert keeps every topic on its source" do
    {state, a, b} = start_cluster()
    names = for index <- 0..15, do: "topic-#{index}"
    for name <- names, do: {:ok, _root} = ReplicatedDSRSM.command(state, name, {:create_topic, name, 4})

    # The destination vnode's group is already up and refuses every export: ra commits the insert, and
    # the machine answers {:error, _}. Only that answer can stop the extract that would follow.
    new_vnode = :"rd_refusing_#{System.unique_integer([:positive])}"
    {:ok, new_server} = RaCluster.start(Malachi.Test.RefusingInsertMachine, new_vnode, [node()])
    on_exit(fn -> RaCluster.delete(new_server) end)

    assert {:error, {:migrate, displaced, {:refused, {:unsupported_export_format, 1, 0}}}} =
             ReplicatedDSRSM.split_vnode(state, new_vnode, 8)

    assert displaced in names

    held =
      for vnode <- [a, b], name <- names, reduce: MapSet.new() do
        acc ->
          case MetadataServer.query(ReplicatedDSRSM.server_for(state, vnode), &Metadata.get_topic(&1, name)) do
            {:ok, %{name: ^name}} -> MapSet.put(acc, name)
            _absent -> acc
          end
      end

    assert held == MapSet.new(names)
  end

  test "route_vnode reaches an already-started vnode without starting it" do
    # one view (the orchestrator) starts the vnode's cluster
    suffix = System.unique_integer([:positive])
    vnode = :"rd_route_#{suffix}"
    {:ok, orchestrator} = ReplicatedDSRSM.new(ring_bits: 4) |> ReplicatedDSRSM.add_vnode(vnode, 0)
    on_exit(fn -> ReplicatedDSRSM.delete(orchestrator) end)
    {:ok, _root} = ReplicatedDSRSM.command(orchestrator, "events", {:create_topic, "events", 4})

    # a second view only routes to it (no start) and still reads/commits through the same cluster
    {:ok, router} = ReplicatedDSRSM.route_vnode(ReplicatedDSRSM.new(ring_bits: 4), vnode, 0, [node()])
    assert {:ok, %{name: "events"}} = ReplicatedDSRSM.query(router, "events", &Metadata.get_topic(&1, "events"))
    assert {:ok, _root2} = ReplicatedDSRSM.command(router, "events", {:create_topic, "events2", 4})

    {:ok, cache, _unreachable} = ReplicatedDSRSM.snapshot(router)
    assert DSRSM.get_topic(cache, "events").name == "events"
    assert DSRSM.get_topic(cache, "events2").name == "events2"
  end

  describe "complete_split/6 with the new vnode registered somewhere" do
    # One source vnode holding "orders", and the token a split moves it at. The new vnode's id is unique.
    defp pending_split do
      suffix = System.unique_integer([:positive])
      source = :"rd_cs_src_#{suffix}"
      dest = :"rd_cs_dst_#{suffix}"
      {:ok, state} = ReplicatedDSRSM.add_vnode(ReplicatedDSRSM.new(), source, 0, [node()])
      on_exit(fn -> Enum.each([source, dest], &MetadataServer.delete/1) end)
      {:ok, _root} = ReplicatedDSRSM.command(state, "orders", {:create_topic, "orders", 4})
      %{state: state, source: source, dest: dest, token: :erlang.phash2("orders", Integer.pow(2, 32))}
    end

    # A pending split whose source has deleted a topic, so it has floors to send.
    defp retired_split do
      ctx = pending_split()
      {:ok, _root} = ReplicatedDSRSM.command(ctx.state, "gone", {:create_topic, "gone", 4})
      :ok = ReplicatedDSRSM.command(ctx.state, "gone", {:retire_topic, "gone"})
      ctx
    end

    defp holds_orders?(location),
      do: match?({:ok, %{name: "orders"}}, MetadataServer.query(location, &Metadata.get_topic(&1, "orders")))

    defp registered(_node, ids), do: {:ok, Map.new(ids, &{&1, "uid"})}
    defp nobody(_node, ids), do: {:ok, Map.new(ids, &{&1, :undefined})}
    defp no_start(_node, _server, _timeout), do: flunk("must not resume")

    test "a member registered and stopped on this node is resumed, never formed again, and the split completes" do
      ctx = pending_split()
      {:ok, _server} = MetadataServer.start(ctx.dest, [node()])
      :ok = :ra.stop_server(:default, {ctx.dest, node()})

      # the default probe and resume: the registration is read, the stopped member restarted in place
      assert {:ok, grown} = ReplicatedDSRSM.complete_split(ctx.state, ctx.dest, ctx.token, [node()])
      assert grown.vnodes[ctx.dest] == [node()]
      assert holds_orders?([{ctx.dest, node()}])
      refute holds_orders?([{ctx.source, node()}])
    end

    test "a resume that fails leaves the split pending with the node and the reason" do
      ctx = pending_split()

      assert ReplicatedDSRSM.complete_split(ctx.state, ctx.dest, ctx.token, [node()], &no_budget/0,
               probe: &registered/2,
               resume: fn _node, _server, _timeout -> {:error, :enoent} end
             ) == {:error, {:resume_failed, node(), :enoent}}

      refute MetadataServer.ready?([{ctx.dest, node()}], 200)
      assert holds_orders?([{ctx.source, node()}])
    end

    test "a group that does not come up after its resumes is not ready, and nothing moves" do
      ctx = pending_split()

      assert ReplicatedDSRSM.complete_split(ctx.state, ctx.dest, ctx.token, [node()], &no_budget/0,
               probe: &registered/2,
               resume: fn _node, _server, _timeout -> :ok end,
               ready: fn _location, _timeout -> false end
             ) == {:error, {:not_ready, ctx.dest}}

      assert holds_orders?([{ctx.source, node()}])
    end

    test "a registration on one node and silence on another resumes, and never forms" do
      ctx = pending_split()
      mute = :"mute@127.0.0.1"

      probe = fn
        ^mute, _ids -> {:error, :nodedown}
        node, ids -> registered(node, ids)
      end

      assert ReplicatedDSRSM.complete_split(ctx.state, ctx.dest, ctx.token, [node(), mute], &no_budget/0,
               probe: probe,
               resume: fn _node, _server, _timeout -> :not_hosted end,
               ready: fn _location, _timeout -> false end
             ) == {:error, {:not_ready, ctx.dest}}

      refute MetadataServer.ready?([{ctx.dest, node()}], 200)
    end

    test "silence everywhere neither forms nor resumes" do
      ctx = pending_split()

      assert ReplicatedDSRSM.complete_split(ctx.state, ctx.dest, ctx.token, [node()], &no_budget/0,
               probe: fn _node, _ids -> {:error, :nodedown} end,
               resume: &no_start/3
             ) == {:error, {:not_ready, ctx.dest}}

      refute MetadataServer.ready?([{ctx.dest, node()}], 200)
    end

    test "nobody registering it, every node answering, forms it as before" do
      ctx = pending_split()

      assert {:ok, _grown} =
               ReplicatedDSRSM.complete_split(ctx.state, ctx.dest, ctx.token, [node()], &no_budget/0,
                 probe: &nobody/2,
                 resume: &no_start/3
               )

      assert holds_orders?([{ctx.dest, node()}])
    end

    test "the migration goes to the location the seed resolves to, not to the seed's first node" do
      ctx = pending_split()
      {:ok, _server} = MetadataServer.start(ctx.dest, [node()])
      gone = :"gone@127.0.0.1"

      # the seed starts at a node with no member; the members ra lists are elsewhere (here: this node)
      locate = fn vnode, _seed -> [{vnode, gone}, {vnode, node()}] end

      assert {:ok, grown} =
               ReplicatedDSRSM.complete_split(ctx.state, ctx.dest, ctx.token, [gone, node()], &no_budget/0,
                 probe: fn
                   ^gone, ids -> nobody(gone, ids)
                   node, ids -> registered(node, ids)
                 end,
                 resume: fn _node, _server, _timeout -> :ok end,
                 location: locate
               )

      assert grown.vnodes[ctx.dest] == [gone, node()]
      assert holds_orders?([{ctx.dest, node()}])
    end

    test "an insert that reaches no member of the new vnode, after it answered ready, is the vnode not ready" do
      ctx = pending_split()

      assert ReplicatedDSRSM.complete_split(ctx.state, ctx.dest, ctx.token, [node()], &no_budget/0,
               probe: &registered/2,
               resume: fn _node, _server, _timeout -> :ok end,
               ready: fn _location, _timeout -> true end,
               location: fn vnode, _seed -> [{vnode, :"gone@127.0.0.1"}] end
             ) == {:error, {:not_ready, ctx.dest}}

      # the topic never left: the source still holds it, under the fence the next pass resumes from
      assert holds_orders?([{ctx.source, node()}])
    end

    test "floors that reach no member of the new vnode are the vnode not ready too" do
      ctx = retired_split()

      assert ReplicatedDSRSM.complete_split(ctx.state, ctx.dest, ctx.token, [node()], &no_budget/0,
               probe: &registered/2,
               resume: fn _node, _server, _timeout -> :ok end,
               ready: fn _location, _timeout -> true end,
               location: fn vnode, _seed -> [{vnode, :"gone@127.0.0.1"}] end
             ) == {:error, {:not_ready, ctx.dest}}

      assert holds_orders?([{ctx.source, node()}])
    end

    test "floors the new vnode is still below the version of are the vnode not ready, until it reaches it" do
      ctx = retired_split()
      {:ok, _server} = RaCluster.start(Malachi.Test.OlderCedeMachine, ctx.dest, [node()])

      assert ReplicatedDSRSM.complete_split(ctx.state, ctx.dest, ctx.token, [node()]) ==
               {:error, {:not_ready, ctx.dest}}

      assert holds_orders?([{ctx.source, node()}])
    end

    test "floors a member took and did not answer in time are a failed pass, not a vnode that is not ready" do
      ctx = retired_split()
      {:ok, _pid} = SilentRaMember.start_link(ctx.dest)
      on_exit(fn -> SilentRaMember.stop(ctx.dest) end)

      assert ReplicatedDSRSM.complete_split(ctx.state, ctx.dest, ctx.token, [node()], fn -> {:ok, 200} end,
               probe: &registered/2,
               resume: fn _node, _server, _timeout -> :ok end,
               ready: fn _location, _timeout -> true end,
               location: fn vnode, _seed -> [{vnode, node()}] end
             ) == {:error, {:floors, ctx.source, {:error, :timeout}}}

      assert holds_orders?([{ctx.source, node()}])
    end
  end

  defp no_budget, do: VnodeMember.no_budget()
end
