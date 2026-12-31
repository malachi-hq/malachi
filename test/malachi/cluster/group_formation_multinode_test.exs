defmodule Malachi.Cluster.GroupFormationMultinodeTest do
  @moduledoc """
  How the control plane's static stores are first formed, over real `ra` on real BEAM nodes: every node starts
  the store at once, and exactly one of them, the former (`Malachi.Cluster.ControlPlaneGrowth.former/1`), forms
  it, while the others wait for the member it creates on them.

  async: false and tagged, like every test that starts peer nodes.
  """
  use ExUnit.Case, async: false

  @moduletag :multinode
  @moduletag timeout: 300_000

  alias Malachi.Cluster.ControlPlaneGrowth
  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.RingMachine
  alias Malachi.Test.RaPeers

  setup_all do
    :ok = RaPeers.ensure_distribution()
    peers = for _ <- 1..3, do: RaPeers.start(nil)

    on_exit(fn ->
      for peer <- peers do
        RaPeers.stop(peer)
        File.rm_rf!(peer.data_dir)
      end
    end)

    nodes = peers |> Enum.map(& &1.node) |> Enum.sort()
    for node <- nodes, other <- nodes, do: true = :erpc.call(node, Node, :connect, [other])
    %{nodes: nodes}
  end

  setup %{nodes: nodes} do
    for node <- nodes, do: configure(node, nodes)
    %{name: :"formation_#{System.unique_integer([:positive])}"}
  end

  defp configure(node, nodes), do: :ok = :erpc.call(node, Application, :put_env, [:malachi, :log_nodes, nodes])

  defp registered(nodes, name),
    do: Enum.filter(nodes, &(:erpc.call(&1, :ra_directory, :uid_of, [:default, name]) != :undefined))

  defp start_everywhere(nodes, name, timeout_ms) do
    nodes
    |> Enum.map(fn node ->
      Task.async(fn ->
        :erpc.call(node, RaCluster, :start_awaited, [RingMachine, name, nodes, [timeout_ms: timeout_ms]], 90_000)
      end)
    end)
    |> Task.await_many(100_000)
  end

  test "nodes that start a store at the same instant all get their member, and none is refused", ctx do
    for round <- 1..5 do
      name = :"#{ctx.name}_#{round}"
      assert start_everywhere(ctx.nodes, name, 30_000) == Enum.map(ctx.nodes, &{:ok, {name, &1}})
      assert registered(ctx.nodes, name) == ctx.nodes
      assert {:ok, _leader} = RaCluster.leader(Enum.map(ctx.nodes, &{name, &1}))
    end
  end

  test "a node that is not the former never forms, however long it waits", %{nodes: [former | others]} = ctx do
    for node <- others do
      assert :erpc.call(node, RaCluster, :start, [RingMachine, ctx.name, ctx.nodes, :probe]) ==
               {:awaiting, {ctx.name, former}}
    end

    assert registered(ctx.nodes, ctx.name) == []
  end

  # What a member removed by ra's cleanup between the boot's probe and the start leaves behind.
  test "a node whose registered member is gone by the time it starts it asks again, and does not form", ctx do
    [former, other | _] = ctx.nodes

    assert :erpc.call(other, RaCluster, :start, [RingMachine, ctx.name, ctx.nodes, :registered]) ==
             {:awaiting, {ctx.name, former}}

    assert registered(ctx.nodes, ctx.name) == []
  end

  test "nodes configured with different lists never form", %{nodes: [former, other | _]} = ctx do
    :ok = configure(other, [former, other])

    assert :erpc.call(former, ControlPlaneGrowth, :agreement, [ctx.nodes]) == {:differs, %{other => [former, other]}}
    assert :erpc.call(former, RaCluster, :start, [RingMachine, ctx.name, ctx.nodes, :probe]) == {:awaiting, :silent}
    assert registered(ctx.nodes, ctx.name) == []

    # The list corrected, the same start forms.
    :ok = configure(other, Enum.reverse(ctx.nodes))

    assert :erpc.call(former, RaCluster, :start, [RingMachine, ctx.name, ctx.nodes, :probe]) ==
             {:ok, {ctx.name, former}}
  end

  describe "the ring read at boot" do
    setup %{nodes: nodes} do
      on_exit(fn -> for node <- nodes, do: :ra.force_delete_server(:default, {Malachi.LogRing, node}) end)
    end

    defp boot_topology(node, nodes),
      do: :erpc.call(node, Malachi.Application, :boot_topology, [:formation_boot, nodes], 90_000)

    test "a start that could not form the store is tried again", %{nodes: [former, other | _] = nodes} do
      :ok = configure(other, [former, other])
      boot = Task.async(fn -> boot_topology(former, nodes) end)

      refute Task.yield(boot, 3_000)
      assert registered(nodes, Malachi.LogRing) == []

      :ok = configure(other, nodes)
      assert Task.await(boot, 60_000) == {nil, :ok}
      assert registered(nodes, Malachi.LogRing) == nodes
    end
  end
end
