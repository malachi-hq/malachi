defmodule Malachi.Cluster.ControlPlaneGrowthMultinodeTest do
  @moduledoc """
  A single node grows into a cluster in place, end to end: peer nodes boot the whole application, the old node
  with the records and new nodes configured with it, over real `ra` and real BEAM nodes.

  The decisions are tested on their own (`Malachi.Cluster.ControlPlaneGrowthTest`,
  `Malachi.Cluster.ServingGateTest`, `Malachi.Storage.DataDirGuardTest`); this holds the boot and the
  reconcilers to them: the new nodes wait, the old node's leaders add them, every store ends with every node a
  voter, and what the old node held is there on the new ones. Shrinking back and two control planes formed
  apart are refused at boot.

  async: false and tagged, like every test that starts peer nodes.
  """
  use ExUnit.Case, async: false

  @moduletag :multinode
  @moduletag timeout: 600_000

  alias Malachi.Auth.AclMachine
  alias Malachi.Auth.UserMachine
  alias Malachi.Auth.UserServer
  alias Malachi.BrokerServer
  alias Malachi.Cluster.ControlPlaneGrowth
  alias Malachi.Cluster.MembershipServer
  alias Malachi.Cluster.MetadataMachine
  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.RingServer
  alias Malachi.Cluster.ServingRole
  alias Malachi.Log.Record
  alias Malachi.Test.BootedPeer
  alias Malachi.Test.Distribution
  alias Malachi.Test.PollingHelper
  alias Malachi.Test.TmpDir

  setup_all do
    :ok = Distribution.ensure_started()
  end

  # A node of the test: its name and its own directories, kept across its restarts.
  defp member(prefix) do
    name = Distribution.peer_name(prefix)
    log_dir = TmpDir.path("malachi_grow_log_#{name}")
    ra_dir = TmpDir.path("malachi_grow_ra_#{name}")
    on_exit(fn -> File.rm_rf!(log_dir) && File.rm_rf!(ra_dir) end)
    %{name: name, node: BootedPeer.node_of(name), log_dir: log_dir, ra_dir: ra_dir}
  end

  defp overrides(nodes), do: [log_nodes: nodes, advertised_host: "grow.test", log_ring_boot_timeout_ms: 30_000]

  defp prepare(member, overrides), do: BootedPeer.prepare(member.name, member.log_dir, member.ra_dir, overrides)

  defp boot(member, overrides) do
    {_node, result} = BootedPeer.boot(member.name, member.log_dir, member.ra_dir, overrides, fn _ -> :ok end, 120_000)
    result
  end

  # A node configured with `nodes` that waits at the gate: its boot runs in a task, linked to the test.
  defp boot_waiting(member, nodes) do
    node = prepare(member, overrides(nodes))
    Task.async(fn -> BootedPeer.start_app(node, 300_000) end)
  end

  defp cluster(node), do: :erpc.call(node, Application, :get_env, [:malachi, :log_cluster])

  defp store_members(node, name) do
    case :erpc.call(node, :ra, :members, [{name, node}]) do
      {:ok, members, _leader} -> members |> Enum.map(&elem(&1, 1)) |> Enum.sort()
      _no_answer -> []
    end
  end

  defp voters?(node, name, nodes) do
    case :erpc.call(node, :ra, :members_info, [{name, node}]) do
      {:ok, info, _leader} ->
        Enum.sort(for({{_n, n}, %{voter_status: %{membership: :voter}}} <- info, do: n)) == Enum.sort(nodes)

      _no_answer ->
        false
    end
  end

  # The unsharded stores of a control plane: the sharded lease is not run here.
  defp unsharded_stores(node), do: ControlPlaneGrowth.names(cluster(node)) -- [Malachi.LogLease]

  defp registered?(node, name), do: :erpc.call(node, :ra_directory, :uid_of, [:default, name]) != :undefined

  # The serving stage `of` advertises, as `seen_from` gossips it: only the two attributes of `ServingRole`.
  defp stage(seen_from, of) do
    attributes =
      :erpc.call(seen_from, MembershipServer, :attributes, [Malachi.LogMembership, {Malachi.LogMembership, of}])

    Map.take(attributes, Map.keys(ServingRole.attributes(:serving)))
  end

  defp write_records(node, topic, count) do
    {:ok, range_id} = :erpc.call(node, BrokerServer, :create_topic, [Malachi.LogBroker, topic, 1])
    records = for n <- 1..count, do: Record.new("v#{n}", key: "k#{n}")
    {:ok, _placements} = :erpc.call(node, BrokerServer, :produce, [Malachi.LogBroker, topic, records], 30_000)
    range_id
  end

  defp expected_values(count), do: for(n <- 1..count, do: "v#{n}")

  defp values(node, range_id) do
    case :erpc.call(node, BrokerServer, :read, [Malachi.LogBroker, range_id, 0, 100]) do
      {:ok, records} -> Enum.map(records, & &1.value)
      other -> other
    end
  end

  defp topics(node) do
    {:ok, metadata} =
      :erpc.call(node, Malachi.Cluster.MetadataServer, :query, [{cluster(node), node}, &Function.identity/1])

    metadata.topics |> Map.keys() |> Enum.sort()
  end

  test "a single node with records grows into three in place, every store and record on every node" do
    a = member("grow_a")
    b = member("grow_b")
    c = member("grow_c")
    all = [a.node, b.node, c.node]

    # The single node, with what it holds: a user and a topic with records.
    assert {:ok, _apps} = boot(a, overrides([]))
    {:ok, :ok} = :erpc.call(a.node, UserServer, :put_user, [{Malachi.LogUsers, a.node}, "grown", "hash", [:read]])
    range_id = write_records(a.node, "grown_topic", 20)
    BootedPeer.stop_gracefully(a.node)

    # The new nodes, configured with all three, wait: none of them forms anything over the old node's stores.
    joining = [boot_waiting(b, all), boot_waiting(c, all)]
    Process.sleep(3_000)
    for node <- [b.node, c.node], name <- [Malachi.LogUsers, Malachi.LogRing], do: refute(registered?(node, name))

    # While they wait they gossip and run their replication servers, advertised as neither serving nor taking
    # replicas: they hold no store a segment directory would belong to, so none is placed on them.
    for node <- [b.node, c.node] do
      PollingHelper.wait_until!(fn -> stage(c.node, node) == ServingRole.attributes(:waiting) end, timeout: 30_000)
      assert is_pid(:erpc.call(node, Process, :whereis, [Malachi.LogReplication]))
    end

    # Polled: the old node, stopped, is seeded alive with no attributes until the membership suspects it.
    PollingHelper.wait_until!(fn -> :erpc.call(c.node, Malachi.Application, :live_brokers, []) == [] end,
      timeout: 30_000
    )

    # The old node restarted with the same list adds them.
    assert {:ok, _apps} = boot(a, overrides(all))
    for task <- joining, do: assert({:ok, _apps} = Task.await(task, 300_000))

    for name <- unsharded_stores(a.node) do
      PollingHelper.wait_until!(fn -> voters?(a.node, name, all) end, timeout: 60_000)
    end

    # Grown, every node serves: each one takes replicas and is in the cluster state clients route by.
    replication = for node <- all, do: {Malachi.LogReplication, node}

    PollingHelper.wait_until!(
      fn -> Enum.sort(:erpc.call(a.node, Malachi.Application, :live_brokers, [])) == Enum.sort(replication) end,
      timeout: 30_000
    )

    PollingHelper.wait_until!(
      fn ->
        {:ok, state} = :erpc.call(a.node, Malachi.Routing, :read_cluster_state, [])
        Enum.sort(for broker <- state.brokers, do: broker.id) == Enum.sort(Enum.map(all, &Atom.to_string/1))
      end,
      timeout: 30_000
    )

    for node <- [b.node, c.node] do
      PollingHelper.wait_until!(
        fn -> match?({:ok, _user}, :erpc.call(node, UserServer, :get_user, [{Malachi.LogUsers, node}, "grown"])) end,
        timeout: 30_000
      )

      PollingHelper.wait_until!(fn -> "grown_topic" in topics(node) end, timeout: 30_000)
      PollingHelper.wait_until!(fn -> values(node, range_id) == expected_values(20) end, timeout: 30_000)
    end

    # A restart of the grown node is a normal restart: it waits for nothing.
    BootedPeer.stop_gracefully(c.node)
    assert {:ok, _apps} = boot(c, overrides(all))
    assert store_members(c.node, Malachi.LogUsers) == Enum.sort(all)

    # A member that lost its ra directory is still counted by every group: once the operator adopts its segments
    # (the boot refuses them otherwise), it starts its servers again under the members they count, as a restart
    # always did, and the leaders replicate their logs to it.
    BootedPeer.stop_gracefully(c.node)
    File.rm_rf!(c.ra_dir)
    assert {:ok, _apps} = boot(c, overrides(all) ++ [adopt_orphaned_log_dir: true])

    PollingHelper.wait_until!(
      fn -> match?({:ok, _user}, :erpc.call(c.node, UserServer, :get_user, [{Malachi.LogUsers, c.node}, "grown"])) end,
      timeout: 30_000
    )

    # Shrinking back is refused, and leaves the node's state alone.
    BootedPeer.stop_gracefully(a.node)
    assert boot(a, overrides([])) == :halted
    assert {:ok, _apps} = boot(a, overrides(all))
  end

  # A cluster's first formation: every node configured with all of them, booted together. Every store forms once,
  # over all three, and every node serves.
  test "a brand new cluster whose nodes boot together forms and serves on every node" do
    members = for prefix <- ["fresh_a", "fresh_b", "fresh_c"], do: member(prefix)
    all = Enum.map(members, & &1.node)

    booting = for m <- members, do: boot_waiting(m, all)
    for task <- booting, do: assert({:ok, _apps} = Task.await(task, 180_000))

    for name <- unsharded_stores(hd(all)),
        do: PollingHelper.wait_until!(fn -> voters?(hd(all), name, all) end, timeout: 60_000)

    # A broker places by the live set it reads as it starts and on every refresh; the first one can come before
    # the membership has heard every peer, and a new segment needs the replica floor.
    replication = Enum.sort(for node <- all, do: {Malachi.LogReplication, node})

    PollingHelper.wait_until!(
      fn -> Enum.sort(:erpc.call(hd(all), :sys, :get_state, [Malachi.LogBroker]).broker.brokers) == replication end,
      timeout: 30_000
    )

    range_id = write_records(hd(all), "fresh_topic", 5)

    for node <- all,
        do: PollingHelper.wait_until!(fn -> values(node, range_id) == expected_values(5) end, timeout: 30_000)
  end

  # `ra` started in the node's own directory for `fun`, and stopped again before the application boots.
  defp with_ra(members, fun) do
    for member <- members do
      {:ok, _apps} = :erpc.call(member.node, Application, :ensure_all_started, [:ra])
      {:ok, _pid} = :erpc.call(member.node, :ra, :start_in, [String.to_charlist(member.ra_dir)])
    end

    fun.()
    for member <- members, do: :ok = :erpc.call(member.node, Application, :stop, [:ra])
  end

  # A member of each of `stores` on each of `on`, over `nodes`, as `:ra.start_cluster` leaves them when the node
  # forming the store goes down before it calls the election.
  defp leave_members(stores, members, on, nodes) do
    with_ra(Enum.filter(members, &(&1.node in on)), fn ->
      for {name, machine} <- stores, node <- on do
        ids = for member <- nodes, do: {name, member}
        server = [:default, name, {name, node}, {:module, machine, %{}}, ids]
        :ok = :erpc.call(node, :ra, :start_server, server)
      end
    end)
  end

  # The same, by a formation that elected a leader before it was undone: the member left holds that election.
  defp leave_elected_member(name, machine, members, holder, nodes) do
    for node <- nodes, other <- nodes, do: true = :erpc.call(node, Node, :connect, [other])

    with_ra(members, fn ->
      {:ok, _member} = :erpc.call(holder, RaCluster, :start, [machine, name, nodes])

      PollingHelper.wait_until!(fn -> :erpc.call(holder, :ra, :key_metrics, [{name, holder}]).last_index > 0 end)
      for node <- nodes -- [holder], do: :ok = :ra.force_delete_server(:default, {name, node})
    end)
  end

  defp boot_together(nodes) do
    booting = for node <- nodes, do: Task.async(fn -> BootedPeer.start_app(node, 300_000) end)
    for task <- booting, do: assert({:ok, _apps} = Task.await(task, 180_000))
  end

  # The metadata is read by the broker, after the gate: a stopped member of it holds no node there.
  test "a new cluster left with one lone, stopped member of the metadata finishes it and serves" do
    members = for prefix <- ["meta_a", "meta_b", "meta_c"], do: member(prefix)
    [former, holder | _] = all = members |> Enum.map(& &1.node) |> Enum.sort()
    for m <- members, do: prepare(m, overrides(all))
    leave_members([{cluster(former), MetadataMachine}], members, [holder], all)

    boot_together(all)
    PollingHelper.wait_until!(fn -> voters?(former, cluster(former), all) end, timeout: 60_000)
    assert {:ok, _root} = :erpc.call(holder, BrokerServer, :create_topic, [Malachi.LogBroker, "after", 1])
  end

  # The users are seeded right after the gate, and the seeding gives up after a few seconds without a leader. With
  # every store registered on every node and none ever led, only their empty logs tell the gate to wait.
  test "a new cluster whose users store never kept a leader ends with its default users" do
    for {prefix, leave} <- [
          {"noelect",
           fn members, _holder, [node | _] = all ->
             stores = for {name, machine, _late?} <- ControlPlaneGrowth.stores(cluster(node)), do: {name, machine}
             leave_members(List.keydelete(stores, Malachi.LogLease, 0), members, all, all)
           end},
          {"noops",
           fn members, holder, all -> leave_elected_member(Malachi.LogUsers, UserMachine, members, holder, all) end}
        ] do
      members = for suffix <- ["a", "b", "c"], do: member("#{prefix}_#{suffix}")
      [former, holder | _] = all = members |> Enum.map(& &1.node) |> Enum.sort()
      for m <- members, do: prepare(m, overrides(all))
      leave.(members, holder, all)

      boot_together(all)

      PollingHelper.wait_until!(
        fn ->
          match?({:ok, _user}, :erpc.call(former, UserServer, :get_user, [{Malachi.LogUsers, former}, "admin"]))
        end,
        timeout: 60_000
      )

      for node <- all, do: BootedPeer.stop_gracefully(node)
    end
  end

  # What a formation interrupted on its first boot used to leave for good: one node with a member that has no
  # quorum, and the others waiting for that member to add them. Sharded, so the lease is formed here and the
  # unsharded metadata, which no node registers, must not be.
  test "a new cluster whose first formation left one lone member of a store finishes it and serves" do
    members = for prefix <- ["lone_a", "lone_b", "lone_c"], do: member(prefix)
    [former, holder | _] = all = members |> Enum.map(& &1.node) |> Enum.sort()
    for m <- members, do: prepare(m, overrides(all) ++ [log_vnodes: 2])
    leave_members([{Malachi.LogAcls, AclMachine}], members, [holder], all)

    boot_together(all)

    for name <- [Malachi.LogAcls, Malachi.LogUsers, Malachi.LogRing, Malachi.LogLease],
        do: PollingHelper.wait_until!(fn -> voters?(former, name, all) end, timeout: 60_000)

    # Nothing was formed that this control plane does not run.
    for node <- all, do: refute(registered?(node, cluster(node)))

    # Everything formed, the watch over the formation is over.
    PollingHelper.wait_until!(
      fn -> :erpc.call(former, Process, :whereis, [Malachi.Cluster.GroupRecoveryWorker]) == nil end,
      timeout: 60_000
    )
  end

  test "the order reversed: the single node restarted with the list first serves alone, and adds each node later" do
    a = member("grow_rev_a")
    b = member("grow_rev_b")
    c = member("grow_rev_c")
    all = [a.node, b.node, c.node]

    assert {:ok, _apps} = boot(a, overrides([]))
    range_id = write_records(a.node, "reversed_topic", 10)
    BootedPeer.stop_gracefully(a.node)

    # None of the new nodes is up: the old node resumes its stores and serves, alone, at once.
    assert {:ok, _apps} = boot(a, overrides(all))
    assert values(a.node, range_id) == expected_values(10)
    assert store_members(a.node, Malachi.LogUsers) == [a.node]

    # Each new node comes up later, one after the other, and is added by the old node's leaders.
    for joiner <- [b, c] do
      assert {:ok, _apps} = Task.await(boot_waiting(joiner, all), 300_000)
    end

    for name <- unsharded_stores(a.node) do
      PollingHelper.wait_until!(fn -> voters?(a.node, name, all) end, timeout: 60_000)
    end

    for node <- [b.node, c.node] do
      PollingHelper.wait_until!(fn -> values(node, range_id) == expected_values(10) end, timeout: 30_000)
    end
  end

  # Admission is one store at a time: a joiner can restart a member of the early stores and of no other. The
  # state is built from a grown cluster, the ring and the metadata taken back from two of its nodes; restarted
  # together, the two would form both stores apart from the old node if they did not wait to be added again.
  test "joiners restarted between two admissions wait again, and never form the ring or the metadata apart" do
    a = member("between_a")
    b = member("between_b")
    c = member("between_c")
    all = [a.node, b.node, c.node]

    assert {:ok, _apps} = boot(a, overrides([]))
    BootedPeer.stop_gracefully(a.node)
    joining = [boot_waiting(b, all), boot_waiting(c, all)]
    assert {:ok, _apps} = boot(a, overrides(all))
    for task <- joining, do: assert({:ok, _apps} = Task.await(task, 300_000))
    late = [Malachi.LogRing, cluster(a.node)]
    for name <- late, do: PollingHelper.wait_until!(fn -> voters?(a.node, name, all) end, timeout: 60_000)

    for node <- [b.node, c.node] do
      :ok = :erpc.call(node, Application, :stop, [:malachi], 60_000)

      for name <- late do
        {:ok, _, _} = :ra.remove_member({name, a.node}, {name, node})
        :ok = :erpc.call(node, :ra, :force_delete_server, [:default, {name, node}])
      end
    end

    for name <- late, do: assert(store_members(a.node, name) == [a.node])

    # What the boot of either would start next, with `ra` up on both: each store is awaited through the old node,
    # and nothing is created on either. Formed over the configured nodes, the two would have made a quorum.
    assert :erpc.call(b.node, RingServer, :start, [Malachi.LogRing, all]) == {:awaiting, {Malachi.LogRing, a.node}}

    assert :erpc.call(b.node, MetadataServer, :start, [cluster(a.node), all, :probe]) ==
             {:awaiting, {cluster(a.node), a.node}}

    for node <- [b.node, c.node], name <- late, do: refute(registered?(node, name))
    for node <- [b.node, c.node], do: BootedPeer.stop_gracefully(node)

    joining = [boot_waiting(b, all), boot_waiting(c, all)]
    for task <- joining, do: assert({:ok, _apps} = Task.await(task, 300_000))

    # The old node's groups count both again: a group formed apart would leave them out of it for good.
    for name <- late, do: PollingHelper.wait_until!(fn -> voters?(a.node, name, all) end, timeout: 60_000)

    for node <- [b.node, c.node], name <- late do
      {:ok, _members, {_name, leader}} = :erpc.call(node, :ra, :members, [{name, node}])
      {:ok, _members, {_name, ^leader}} = :ra.members({name, a.node})
    end
  end

  # A joiner that holds the ring and the metadata, the stores that own segment directories, takes replicas before it
  # serves: a restart finds the stores its replicas belong to. Here it lost one of the early stores, and the only
  # group that could add it back has no quorum while the old node is down, so it stays at that stage.
  test "a joiner that registers the ring and the metadata but not every store takes replicas and does not serve" do
    a = member("target_a")
    b = member("target_b")
    c = member("target_c")
    all = [a.node, b.node, c.node]

    assert {:ok, _apps} = boot(a, overrides([]))
    BootedPeer.stop_gracefully(a.node)
    joining = [boot_waiting(b, all), boot_waiting(c, all)]
    assert {:ok, _apps} = boot(a, overrides(all))
    for task <- joining, do: assert({:ok, _apps} = Task.await(task, 300_000))
    PollingHelper.wait_until!(fn -> voters?(a.node, Malachi.LogUsers, all) end, timeout: 60_000)

    :ok = :erpc.call(b.node, Application, :stop, [:malachi], 60_000)
    {:ok, _, _} = :ra.remove_member({Malachi.LogUsers, a.node}, {Malachi.LogUsers, b.node})
    :ok = :erpc.call(b.node, :ra, :force_delete_server, [:default, {Malachi.LogUsers, b.node}])
    BootedPeer.stop_gracefully(a.node)
    BootedPeer.stop_gracefully(b.node)

    waiting = boot_waiting(b, all)
    PollingHelper.wait_until!(fn -> stage(c.node, b.node) == ServingRole.attributes(:target) end, timeout: 60_000)
    assert {Malachi.LogReplication, b.node} in :erpc.call(c.node, Malachi.Application, :live_brokers, [])

    # The old node back, the users group adds it again, and it serves.
    assert {:ok, _apps} = boot(a, overrides(all))
    assert {:ok, _apps} = Task.await(waiting, 300_000)
    PollingHelper.wait_until!(fn -> stage(c.node, b.node) == ServingRole.attributes(:serving) end, timeout: 30_000)
  end

  # A sharded single node grows its static stores the same way, the rebalancing lease among them; its vnodes'
  # replicas then grow through the rebalance, which is the operator's (or the auto rebalancer's).
  test "a sharded single node grows its static stores, the lease included" do
    a = member("sharded_a")
    b = member("sharded_b")
    both = [a.node, b.node]

    assert {:ok, _apps} = boot(a, overrides([]) ++ [log_vnodes: 2])
    BootedPeer.stop_gracefully(a.node)

    joining = boot_waiting(b, both)
    assert {:ok, _apps} = boot(a, overrides(both) ++ [log_vnodes: 2])
    assert {:ok, _apps} = Task.await(joining, 300_000)

    for name <- [Malachi.LogUsers, Malachi.LogRing, Malachi.LogLease] do
      PollingHelper.wait_until!(fn -> voters?(a.node, name, both) end, timeout: 60_000)
    end

    # The unsharded metadata never ran here, and the joiner did not form it either.
    refute registered?(b.node, cluster(b.node))
  end

  # The healer, retention and the bootstrap orchestrator run on the lowest-sorted live member, and a joiner runs none
  # of them until it serves. A joiner whose name sorts first is seen alive while it waits (here for good: the old node
  # is not configured with it, so it never admits it), and must not take that role from the node that serves.
  test "a waiting joiner whose name sorts first never takes the leader role from the node that serves" do
    old = member("lead_z")
    joiner = member("lead_a")
    assert joiner.node < old.node

    assert {:ok, _apps} = boot(old, overrides([]))
    waiting = boot_waiting(joiner, [old.node, joiner.node])

    PollingHelper.wait_until!(fn -> stage(old.node, joiner.node) == ServingRole.attributes(:waiting) end,
      timeout: 30_000
    )

    assert :erpc.call(old.node, Malachi.Application, :live_leader, [Malachi.LogMembership]) == old.node
    assert :erpc.call(joiner.node, Malachi.Application, :live_leader, [Malachi.LogMembership]) == old.node

    Task.shutdown(waiting, :brutal_kill)
    BootedPeer.stop_gracefully(joiner.node)
  end

  test "the new nodes never form while the old node is down, and are added once it is back" do
    a = member("down_a")
    b = member("down_b")
    c = member("down_c")
    all = [a.node, b.node, c.node]

    assert {:ok, _apps} = boot(a, overrides([]))
    BootedPeer.stop_gracefully(a.node)

    joining = [boot_waiting(b, all), boot_waiting(c, all)]

    # Long enough for several probes and reconcile passes: every store stays unregistered on both.
    Process.sleep(8_000)

    for node <- [b.node, c.node], name <- unsharded_stores(b.node) do
      refute registered?(node, name), "#{inspect(name)} was created on #{node}"
    end

    # A joiner restarted while it waits waits again.
    [b_boot, c_boot] = joining
    assert Task.yield(b_boot, 0) == nil
    Task.shutdown(b_boot, :brutal_kill)
    BootedPeer.stop_gracefully(b.node)
    joining = [boot_waiting(b, all), c_boot]

    assert {:ok, _apps} = boot(a, overrides(all))
    for task <- joining, do: assert({:ok, _apps} = Task.await(task, 300_000))
    PollingHelper.wait_until!(fn -> voters?(a.node, Malachi.LogUsers, all) end, timeout: 60_000)
  end

  test "two nodes each formed alone under the same names refuse to grow over each other" do
    a = member("apart_a")
    b = member("apart_b")
    both = [a.node, b.node]

    assert {:ok, _apps} = boot(a, overrides([]))
    assert {:ok, _apps} = boot(b, overrides([]))
    BootedPeer.stop_gracefully(b.node)

    # The one that boots with the other up refuses, and so does the other once it restarts.
    assert boot(b, overrides(both)) == :halted
    BootedPeer.stop_gracefully(a.node)
    {:ok, _apps} = boot(b, overrides([]))
    assert boot(a, overrides(both)) == :halted

    # Neither lost its own control plane.
    assert store_members(b.node, Malachi.LogUsers) == [b.node]
  end
end
