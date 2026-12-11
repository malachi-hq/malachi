defmodule Malachi.Cluster.ReplicaFloorMultinodeTest do
  @moduledoc """
  A membership view that is briefly wrong must not place a new active segment on too few replicas. Three
  peers over one replicated control plane, with a replication factor of 3. One of them is made to see only
  itself, as a node can for a few seconds while another one stops: it refuses to open the range's segment,
  and the next produce, through a node whose view is whole, opens it on all three. Placed on the one broker
  the wrong view held, the segment would have no replica left to seal it on once that broker stops.
  """
  use ExUnit.Case, async: false

  @moduletag :multinode
  @moduletag timeout: 120_000

  alias Malachi.BrokerServer
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Test.PollingHelper
  alias Malachi.Test.RaPeers
  alias Malachi.Test.StreamCluster

  @broker StreamCluster.broker()
  @repl StreamCluster.repl()

  setup_all do
    RaPeers.ensure_distribution()
  end

  setup do
    StreamCluster.start(replication_factor: 3)
  end

  # Moves `node`'s membership view to `view` and has its broker take it now, rather than at its next refresh.
  defp view(node, view) do
    :ok = :erpc.call(node, StreamCluster, :put_live, [view])
    send({@broker, node}, :refresh_brokers)
    _state = :sys.get_state({@broker, node})
    :ok
  end

  # A produce through `node`, sent again while that node's metadata has not caught up with the topic created
  # on the first one.
  defp produce(node, value, attempts \\ 50) do
    case BrokerServer.produce({@broker, node}, "events", [Record.new(value, key: "k")]) do
      {:error, :no_such_topic} when attempts > 0 -> Process.sleep(100) && produce(node, value, attempts - 1)
      reply -> reply
    end
  end

  test "a node that sees only itself refuses the segment; a node that sees all three opens it on all three", ctx do
    [lonely, whole, _third] = ctx.nodes

    :ok = view(lonely, [{@repl, lonely}])
    assert {:error, :insufficient_replicas} = produce(lonely, "a")
    assert active(whole, ctx.root) == []

    assert {:ok, _placements} = produce(whole, "b")
    [%{replica_set: replicas}] = settled_active(lonely, ctx.root)
    assert Enum.sort(replicas) == Enum.sort(ctx.refs)

    # once its view is whole again, the node that refused writes to the segment the other one opened
    :ok = view(lonely, ctx.refs)
    assert {:ok, _placements} = produce(lonely, "c")
    assert [%{replica_set: ^replicas}] = settled_active(whole, ctx.root)
  end

  # The range's active segments as `node` reads them, read again until it holds one: a node's metadata
  # trails the control plane's.
  defp settled_active(node, root) do
    :ok = PollingHelper.wait_until!(fn -> match?([_], active(node, root)) end, timeout: 10_000)
    active(node, root)
  end

  defp active(node, root) do
    node
    |> StreamCluster.metadata_on()
    |> Metadata.segments_of_range(root)
    |> Enum.filter(&(&1.state == :active))
  end
end
