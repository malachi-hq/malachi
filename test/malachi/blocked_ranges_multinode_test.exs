defmodule Malachi.BlockedRangesMultinodeTest do
  @moduledoc """
  A range that lost the majority of its replicas, from the listing to the first write after the seal, on real nodes.
  The requests go through the console's HTTP API on this node, which asks the peers as any node of a cluster would.

  What a seal reports as discarded is compared with what the dead replicas held on disk, which only a test can read.
  """
  use ExUnit.Case, async: false

  @moduletag :multinode
  @moduletag :capture_log
  @moduletag timeout: 240_000

  alias Malachi.AuditLog
  alias Malachi.Broker.Skip
  alias Malachi.BrokerServer
  alias Malachi.Cluster.HealCoordinator
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Console.Sampler
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.PollingHelper
  alias Malachi.Test.RaPeers
  alias Malachi.Test.ReadBack
  alias Malachi.Test.SamplerHelper
  alias Malachi.Test.StreamCluster
  alias Malachi.Test.TmpDir

  @broker Malachi.LogBroker
  @repl StreamCluster.repl()

  setup_all do
    RaPeers.ensure_distribution()
  end

  setup do
    Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)

    on_exit(fn ->
      for key <- [:blocked_ranges, :console_fanout, :console_sample_ms], do: Application.delete_env(:malachi, key)
      Sampler.clear()
    end)

    %{token: AccessHelper.account!("blocked_multinode", [], :admin)}
  end

  defp start_cluster(nodes) do
    cluster = StreamCluster.start(broker: @broker, nodes: nodes, replication_factor: 3, segment_max_bytes: 1_000_000)

    for node <- cluster.nodes do
      PollingHelper.wait_until!(fn -> Metadata.get_topic(metadata(node), "events") != nil end, timeout: 30_000)
      :ok = :erpc.call(node, StreamCluster, :start_console_reads, [])
      :ok = :erpc.call(node, StreamCluster, :start_audit_log, [])
    end

    cluster
  end

  defp produce(node, values) do
    for value <- values do
      {:ok, _placements} = BrokerServer.produce({@broker, node}, "events", [Record.new(value, key: "k")])
    end
  end

  defp active(ctx, node) do
    segments = node |> metadata() |> Metadata.segments_of_range(ctx.root)
    Enum.find(segments, &(&1.state == :active))
  end

  defp metadata(node), do: BrokerServer.metadata({@broker, node})

  defp end_of(ref, segment) do
    {:ok, evidence, []} = ReplicationServer.seal_evidence(ref, [{segment.id, segment.start_offset}])
    Map.fetch!(evidence, segment.id)
  end

  # Power off: nothing on the node gets to say goodbye.
  defp kill(ctx, nodes) do
    for node <- nodes do
      :erpc.cast(node, :erlang, :halt, [137, [flush: false]])
      PollingHelper.wait_until!(fn -> Node.ping(node) == :pang end, timeout: 30_000)
    end

    left = ctx.nodes -- nodes
    live(left, Enum.map(left, &{@repl, &1}))
    left
  end

  defp live(nodes, refs) do
    for node <- nodes do
      :ok = :erpc.call(node, StreamCluster, :put_live, [refs])

      PollingHelper.wait_until!(fn -> Enum.sort(:sys.get_state({@broker, node}).broker.brokers) == Enum.sort(refs) end,
        timeout: 10_000
      )
    end
  end

  # This node's console, over the metadata of a node that is left and asking the nodes that are left.
  defp console(ctx, [first | _rest] = left) do
    location = Enum.map(left, &{ctx.control_plane, &1})
    located = {:ok, {ctx.control_plane, location}}

    Application.put_env(:malachi, :blocked_ranges,
      locate: fn _topic -> located end,
      live_brokers: &StreamCluster.live_brokers/0
    )

    Application.put_env(:malachi, :console_sample_ms, 600_000)
    Application.put_env(:malachi, :console_fanout, nodes: left)
    Sampler.clear()
    SamplerHelper.seed!(:metadata, metadata(first))
  end

  defp get(ctx, path), do: AccessHelper.call(:console, "GET", path, ctx.token, timeout: 20_000)
  defp post(ctx, path, body), do: AccessHelper.call(:console, "POST", path, ctx.token, body: body, timeout: 60_000)

  @seal "/api/v1/topics/events/ranges/0/seal"

  # The first write each node's frontend takes, once its view has the seal.
  defp produce_until_taken(node, value) do
    PollingHelper.wait_until!(
      fn -> match?({:ok, _}, BrokerServer.produce({@broker, node}, "events", [Record.new(value, key: "k")])) end,
      timeout: 30_000
    )
  end

  # Where a copy ends on the disk of a node that is down, read from a copy of its files.
  defp end_on_disk(node, segment) do
    directory = TmpDir.path("malachi_dead_copy")
    File.cp_r!(StreamCluster.replication_directory(node), directory)
    ref = start_supervised!({ReplicationServer, [directory: directory]}, id: {:disk, node})
    {:ok, copy} = end_of(ref, segment)
    stop_supervised!({:disk, node})
    File.rm_rf!(directory)
    copy.end_offset
  end

  # Five nodes, the range on three. One follower missed the last three of eight acknowledged records, a group read
  # them all, and the two replicas that hold them lost power.
  defp lose_majority(ctx) do
    ctx = Map.merge(ctx, start_cluster(5))
    first = hd(ctx.nodes)
    produce(first, ["r0"])
    %{replica_set: [{_, primary}, {_, ahead}, {_, behind}]} = segment = active(ctx, first)
    produce(primary, for(n <- 1..4, do: "r#{n}"))

    PollingHelper.wait_until!(fn -> match?({:ok, %{end_offset: 5}}, end_of({@repl, behind}, segment)) end)
    true = :erpc.call(behind, Process, :exit, [:erpc.call(behind, Process, :whereis, [@repl]), :kill])
    PollingHelper.wait_until!(fn -> :erpc.call(behind, Process, :whereis, [@repl]) == nil end)
    produce(primary, for(n <- 5..7, do: "r#{n}"))
    :ok = BrokerServer.commit_offset({@broker, primary}, "billing", "events", %{ctx.root => {0, 8}}, 0)

    left = kill(ctx, [primary, ahead])
    :ok = StreamCluster.start_replication(behind)

    PollingHelper.wait_until!(
      fn -> Metadata.committed_offsets(metadata(hd(left)), "billing", "events") == %{ctx.root => {0, 8}} end,
      timeout: 30_000
    )

    console(ctx, left)
    Map.merge(ctx, %{segment: segment, primary: primary, ahead: ahead, behind: behind, left: left})
  end

  defp seal!(ctx) do
    assert %{status: 200, json: dry} = post(ctx, @seal <> "/dry_run", %{"offset" => 5})

    body = %{"offset" => 5, "expected" => dry["expected"], "accept_unknown_loss" => true}
    assert %{status: 200, json: applied} = post(ctx, @seal, body)
    {dry, applied}
  end

  defp outcome(ctx, audit_id) do
    events =
      for node <- ctx.left, event <- :erpc.call(node, AuditLog, :get_events_by_user, ["blocked_multinode"]), do: event

    Enum.find(events, &(&1.event_type == :range_sealed and &1.metadata.audit_id == audit_id))
  end

  test "a range that lost its majority is listed, sealed where its survivor ends, and written again", ctx do
    ctx = lose_majority(ctx)

    assert %{status: 200, json: %{"ranges" => [range]}} = get(ctx, "/api/v1/ranges/blocked")
    assert %{"topic" => "events", "state" => "blocked", "accept_offset" => 5, "acknowledged_loss" => "unknown"} = range
    by_node = Map.new(range["replicas"], &{&1["node"], &1})
    assert %{"state" => "ok", "end_offset" => 5} = by_node[Atom.to_string(ctx.behind)]
    for node <- [ctx.primary, ctx.ahead], do: assert(%{"state" => "down"} = by_node[Atom.to_string(node)])

    {dry, applied} = seal!(ctx)
    PollingHelper.wait_until!(fn -> active(ctx, hd(ctx.left)) == nil end, timeout: 30_000)
    console(ctx, ctx.left)
    assert %{status: 200, json: %{"ranges" => []}} = get(ctx, "/api/v1/ranges/blocked")

    # what the dead replicas hold past the seal is what the dry run and the audit said, thanks to the group's position
    on_disk = for node <- [ctx.primary, ctx.ahead], do: end_on_disk(node, ctx.segment) - 5
    assert Enum.max(on_disk) == 3
    assert dry["plan"]["records"] == %{"count" => 3, "relation" => "gte"}
    assert applied["result"]["records"] == %{"count" => 3, "relation" => "gte"}
    assert %{status: :success, metadata: %{offset: 5, records_lost: %{count: 3}}} = outcome(ctx, applied["audit_id"])

    # every node that is left takes writes again, on a segment that issues none of the offsets that may have existed
    for node <- ctx.left, do: produce_until_taken(node, "after-#{node}")
    next = applied["result"]["next_offset"]
    assert %{start_offset: ^next, replica_set: [{_, leader} | _] = set} = active(ctx, hd(ctx.left))
    assert Enum.sort(set) == Enum.sort(Enum.map(ctx.left, &{@repl, &1}))

    # The node that leads the segment learns how far it may be read from the writes it takes itself, so the last one
    # goes through it, as a producer's would.
    produce_until_taken(leader, "last")
    after_seal = Enum.sort(["last" | for(node <- ctx.left, do: "after-#{node}")])

    for node <- ctx.left do
      PollingHelper.wait_until!(
        fn -> length(ReadBack.values({@broker, node}, "events")) == 5 + length(after_seal) end,
        timeout: 15_000
      )

      {before_seal, rest} = {@broker, node} |> ReadBack.values("events") |> Enum.split(5)
      assert before_seal == for(n <- 0..4, do: "r#{n}")
      assert Enum.sort(rest) == after_seal
    end

    # the group that had read what is gone is told so, and goes on with what came after
    {records, skips} = consume(leader, ctx.root, {0, 8})
    assert Enum.any?(skips, &match?(%Skip{cause: :lost, from: 8}, &1))
    assert Enum.sort(Enum.map(records, & &1.value)) == after_seal
  end

  test "the replicas that come back are cut to the seal, and hold nothing past it", ctx do
    ctx = lose_majority(ctx)
    {_dry, _applied} = seal!(ctx)

    returned =
      for peer <- ctx.peers, peer.node in [ctx.primary, ctx.ahead] do
        back = RaPeers.restart(peer, nil, [])
        on_exit(fn -> RaPeers.stop(back) end)
        :ok = StreamCluster.start_replication(back.node)
        back.node
      end

    before = for node <- returned, do: end_of({@repl, node}, ctx.segment)
    assert Enum.all?(before, &match?({:ok, %{fenced: false}}, &1))
    assert Enum.any?(before, &match?({:ok, %{end_offset: 8}}, &1))
    :ok = put_live(ctx)
    PollingHelper.wait_until!(fn -> active(ctx, hd(ctx.left)) == nil end, timeout: 30_000)
    heal(ctx)

    for node <- returned do
      assert {:ok, %{end_offset: 5, fenced: true}} = end_of({@repl, node}, ctx.segment)
    end
  end

  defp put_live(ctx) do
    for node <- ctx.left, do: :ok = :erpc.call(node, StreamCluster, :put_live, [ctx.refs])
    :ok
  end

  defp heal(ctx) do
    healer = hd(ctx.left)

    opts = [
      live_brokers: &StreamCluster.live_brokers/0,
      metadata_source: &StreamCluster.metadata/0,
      apply_command: &StreamCluster.apply_heal/1,
      replication_factor: 3,
      interval: 3_600_000,
      probe_timeout: 2_000
    ]

    {:ok, coordinator} = :erpc.call(healer, GenServer, :start, [HealCoordinator, opts])
    HealCoordinator.heal_now(coordinator)
  end

  # Every record from `cursor` on, as a consumer pages through them, and what it was moved past.
  defp consume(node, range_id, cursor, records \\ [], skips \\ []) do
    {:ok, page, next, passed} = BrokerServer.read_consume({@broker, node}, range_id, cursor, 100)

    if page == [] and next == cursor,
      do: {records, skips ++ passed},
      else: consume(node, range_id, next, records ++ page, skips ++ passed)
  end

  test "a primary left alone is sealed under a producer that never stops, and no acknowledged record goes", ctx do
    ctx = Map.merge(ctx, start_cluster(5))
    first = hd(ctx.nodes)
    produce(first, ["r0"])
    %{replica_set: [{_, primary} | followers]} = segment = active(ctx, first)
    produce(primary, for(n <- 1..4, do: "r#{n}"))
    left = kill(ctx, Enum.map(followers, &elem(&1, 1)))
    ctx = Map.merge(ctx, %{left: left, segment: segment})

    producer =
      Task.async(fn ->
        fn -> BrokerServer.produce({@broker, primary}, "events", [Record.new("retry", key: "k")]) end
        |> Stream.repeatedly()
        |> Enum.find(&match?({:ok, _placements}, &1))
      end)

    PollingHelper.wait_until!(fn -> match?({:ok, %{end_offset: n}} when n > 5, end_of({@repl, primary}, segment)) end,
      timeout: 30_000
    )

    console(ctx, left)
    # the listing's answer is already behind the producer by the time the operator uses it
    assert %{json: %{"ranges" => [%{"accept_offset" => offset}]}} = get(ctx, "/api/v1/ranges/blocked")
    assert %{status: 200, json: dry} = post(ctx, @seal <> "/dry_run", %{"offset" => offset})
    body = %{"offset" => offset, "expected" => dry["expected"], "accept_unknown_loss" => true}
    assert %{status: 200} = post(ctx, @seal, body)

    # the producer's own retry lands on the next segment
    assert {:ok, _placements} = Task.await(producer, 60_000)
    values = ReadBack.values({@broker, primary}, "events")
    assert Enum.take(values, 5) == for(n <- 0..4, do: "r#{n}")
  end

  test "with the control plane's majority gone as well, the seal is refused and nothing is fenced", ctx do
    ctx = Map.merge(ctx, start_cluster(3))
    first = hd(ctx.nodes)
    produce(first, ["r0", "r1"])
    segment = active(ctx, first)
    [survivor | lost] = Enum.reverse(ctx.nodes)
    PollingHelper.wait_until!(fn -> active(ctx, survivor) != nil end, timeout: 30_000)
    PollingHelper.wait_until!(fn -> match?({:ok, %{end_offset: 2}}, end_of({@repl, survivor}, segment)) end)
    left = kill(ctx, lost)
    console(ctx, left)

    assert %{status: 200, json: %{"ranges" => [%{"accept_offset" => 2}]}} = get(ctx, "/api/v1/ranges/blocked")

    assert %{status: 503, json: %{"type" => "errors.cluster.control_plane_unavailable"}} =
             post(ctx, @seal <> "/dry_run", %{"offset" => 2})

    assert {:ok, %{end_offset: 2, fenced: false}} = end_of({@repl, survivor}, segment)
  end

  test "a vnode led by a node of a release without the seal answers that the upgrade is pending", ctx do
    ctx = Map.merge(ctx, start_cluster(3))
    for node <- ctx.nodes, do: load_older_release(node)
    console(ctx, ctx.nodes)

    assert %{status: 409, json: %{"type" => "errors.cluster.upgrade_pending", "introduced" => 18}} =
             post(ctx, @seal <> "/dry_run", %{"offset" => 0})
  end

  # A `Malachi.BlockedRanges` with nothing in it takes the place of the real one on `node`.
  defp load_older_release(node) do
    forms = [{:attribute, 1, :module, Malachi.BlockedRanges}]
    {:ok, module, binary} = :compile.forms(forms)
    {:module, ^module} = :erpc.call(node, :code, :load_binary, [module, ~c"blocked_ranges.beam", binary])
  end
end
