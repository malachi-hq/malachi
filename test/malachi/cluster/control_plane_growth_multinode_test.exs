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

  alias Malachi.Auth.UserServer
  alias Malachi.BrokerServer
  alias Malachi.Cluster.ControlPlaneGrowth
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

    # The old node restarted with the same list adds them.
    assert {:ok, _apps} = boot(a, overrides(all))
    for task <- joining, do: assert({:ok, _apps} = Task.await(task, 300_000))

    for name <- unsharded_stores(a.node) do
      PollingHelper.wait_until!(fn -> voters?(a.node, name, all) end, timeout: 60_000)
    end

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
