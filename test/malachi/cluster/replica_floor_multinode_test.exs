defmodule Malachi.Cluster.ReplicaFloorMultinodeTest do
  @moduledoc """
  A membership view that is briefly wrong must not place a new active segment on too few replicas. Three
  peers over one replicated control plane, with a replication factor of 3. One of them is made to see only
  itself, as a node can for a few seconds while another one stops: it refuses to open the range's segment,
  and the next produce, through a node whose view is whole, opens it on all three. Placed on the one broker
  the wrong view held, the segment would have no replica left to seal it on once that broker stops.

  A node of an older release has no floor and opens that segment anyway. A heal pass seals it, and the next
  produce opens the successor at the floor.
  """
  use ExUnit.Case, async: false

  @moduletag :multinode
  @moduletag timeout: 120_000

  alias Malachi.BrokerServer
  alias Malachi.Cluster.HealCoordinator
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

  test "a segment an older node placed on itself alone is sealed by a heal pass, and its successor is at the floor",
       ctx do
    [older, whole, _third] = ctx.nodes

    # What a node with no floor does under a view holding only itself: its broker is set back to a factor
    # whose effective value has no floor, which is the rule the older release followed.
    :ok = view(older, [{@repl, older}])
    :ok = :erpc.call(older, StreamCluster, :set_replication_factor, [2])
    assert {:ok, _placements} = produce(older, "a")
    [%{replica_set: [{@repl, ^older}]} = lonely] = settled_active(whole, ctx.root)

    :ok = :erpc.call(older, StreamCluster, :set_replication_factor, [3])
    :ok = view(older, ctx.refs)

    coordinator_opts = [
      live_brokers: &StreamCluster.live_brokers/0,
      metadata_source: &StreamCluster.metadata/0,
      apply_command: &StreamCluster.apply_heal/1,
      replication_factor: 3,
      replica_floor: 2,
      interval: 60_000,
      probe_timeout: 2_000
    ]

    {:ok, coordinator} = :erpc.call(whole, GenServer, :start, [HealCoordinator, coordinator_opts])
    _report = HealCoordinator.heal_now(coordinator)

    :ok =
      PollingHelper.wait_until!(
        fn -> match?(%{state: :sealed}, Metadata.get_segment(StreamCluster.metadata_on(whole), lonely.id)) end,
        timeout: 10_000
      )

    # the next produce rolls past the sealed segment onto one placed at the floor or above
    assert {:ok, _placements} = produce_past_stale_seq(whole, "b")
    [%{replica_set: successor}] = settled_active(whole, ctx.root)
    assert length(Enum.uniq(successor)) >= 2
  end

  defp produce_past_stale_seq(node, value, attempts \\ 30) do
    case produce(node, value) do
      {:error, :segment_exists} when attempts > 0 ->
        Process.sleep(200) && produce_past_stale_seq(node, value, attempts - 1)

      reply ->
        reply
    end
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
