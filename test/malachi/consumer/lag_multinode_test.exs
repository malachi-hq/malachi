defmodule Malachi.Consumer.LagMultinodeTest do
  # The lag of a group whose ranges are led by different nodes: where each active segment ends, and when the
  # first unread record was produced, are known to the node that leads it, which is asked over `:erpc`. Then one of
  # the nodes goes away, and only what it led is unknown.
  #
  # async: false and tagged, like every test that starts peer nodes.
  use ExUnit.Case, async: false

  @moduletag :multinode
  @moduletag timeout: 120_000

  alias Malachi.Broker
  alias Malachi.BrokerServer
  alias Malachi.Console.Sampler
  alias Malachi.Consumer.Lag
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Test.PollingHelper
  alias Malachi.Test.RaPeers
  alias Malachi.Test.StreamCluster

  # The name every node of the application has its broker under, which the reads go to.
  @broker Malachi.LogBroker

  setup_all do
    RaPeers.ensure_distribution()
  end

  setup do
    Sampler.clear()
    cluster = StreamCluster.start(broker: @broker, replication_factor: 1)
    for node <- cluster.nodes, do: :ok = :erpc.call(node, StreamCluster, :start_console_reads, [])
    cluster
  end

  # Appends a record per timestamp of `timestamps` to `range_id`, with its segments on `index`'s node alone.
  defp fill(ctx, range_id, index, timestamps) do
    {node, ref} = {Enum.at(ctx.nodes, index), Enum.at(ctx.refs, index)}

    for node <- ctx.nodes do
      :ok = :erpc.call(node, StreamCluster, :put_live, [[ref]])
      PollingHelper.wait_until!(fn -> :sys.get_state({@broker, node}).broker.brokers == [ref] end)
    end

    broker = :sys.get_state({@broker, node}).broker

    key =
      Enum.find(Stream.map(1..1_000, &"k#{&1}"), &Broker.keys_in_range?(broker, range_id, [Record.new("v", key: &1)]))

    for timestamp <- timestamps do
      record = %{Record.new("r00", key: key) | timestamp: timestamp}
      {:ok, _placements} = BrokerServer.produce({@broker, node}, "events", [record])
    end
  end

  # What the first node's view of the control plane is, once `ready?` accepts it.
  defp metadata(ctx, ready?) do
    read = fn -> BrokerServer.metadata({@broker, hd(ctx.nodes)}) end
    PollingHelper.wait_until!(fn -> ready?.(read.()) end)
    read.()
  end

  defp of_group(metadata, positions) do
    Sampler.clear()
    Lag.of_group(metadata, "g", "events", positions, times: true)
  end

  test "each range is measured by the node that leads it, and a node that went away leaves only its own unknown",
       %{nodes: [first, second, third] = nodes, root: root} = ctx do
    fill(ctx, root, 0, 1_000..1_004)
    {:ok, left, right} = BrokerServer.split_range({@broker, first}, root)

    for node <- nodes do
      PollingHelper.wait_until!(fn -> Metadata.get_range(BrokerServer.metadata({@broker, node}), right) != nil end)
    end

    fill(ctx, left, 1, 2_000..2_001)
    fill(ctx, right, 2, 3_000..3_001)

    # one record short of the end of its own range in the left one, and two short of the end of the one that split
    positions = %{left => {1, 1}, right => {0, 3}}
    :ok = BrokerServer.commit_offset({@broker, first}, "g", "events", positions, 0)

    led? = fn metadata, range_id, node ->
      match?([%{state: :active, replica_set: [{_repl, ^node}]}], Metadata.segments_of_range(metadata, range_id))
    end

    metadata =
      metadata(ctx, fn metadata ->
        led?.(metadata, left, second) and led?.(metadata, right, third) and
          Metadata.committed_offsets(metadata, "g", "events") == positions
      end)

    # a node answers for the topics its own view has a commit on
    lag = fn -> of_group(metadata, positions) end
    PollingHelper.wait_until!(fn -> :unknown not in Map.values(lag.().records) end)

    lag = lag.()
    assert lag.records == %{left => %{count: 1, estimate: false}, right => %{count: 4, estimate: true}}
    assert lag.times == %{left => 2_001, right => 1_003}
    assert lag.missing == %{unanswered: [], unsupported: []}

    # each record once: one, two, and the two left of the range that split
    views = Metadata.lag_views(metadata)
    assert Lag.of_views(views) == %{{"g", "events"} => 5}

    :ok = :erpc.call(third, :init, :stop, [])
    PollingHelper.wait_until!(fn -> Node.ping(third) == :pang end, timeout: 30_000)

    lag = of_group(metadata, positions)
    assert lag.records == %{left => %{count: 1, estimate: false}, right => :unknown}
    # the first node still serves the record the right one's reader is at
    assert lag.times == %{left => 2_001, right => 1_003}
    assert lag.missing == %{unanswered: [third], unsupported: []}
    assert Lag.of_views(views) == %{{"g", "events"} => :unknown}
  end

  test "the leader of the metadata alone measures, and with no quorum left it has nothing to measure by",
       %{nodes: [first | _] = nodes, root: root, control_plane: cluster} do
    :ok = BrokerServer.commit_offset({@broker, first}, "g", "events", %{root => {0, 0}}, 0)
    sources = Map.new(nodes, &{&1, :erpc.call(&1, StreamCluster, :lag_source, [cluster])})
    {:ok, _members, {^cluster, leader}} = :erpc.call(first, :ra, :members, [{cluster, first}])

    assert for({node, {true, _views}} <- sources, do: node) == [leader]
    assert {true, {:ok, [%{topic: "events", groups: [{"g", %{^root => {0, 0}}}]}]}} = sources[leader]

    for node <- nodes -- [leader] do
      :ok = :erpc.call(node, :init, :stop, [])
      PollingHelper.wait_until!(fn -> Node.ping(node) == :pang end, timeout: 30_000)
    end

    # the membership would name the one node left its leader, whatever it was before
    {_leader?, views} = :erpc.call(leader, StreamCluster, :lag_source, [cluster], 30_000)
    assert {:error, {:vnode_metadata_unavailable, ^cluster, _reason}} = views
  end
end
