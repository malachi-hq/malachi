defmodule Malachi.SegmentFormatActivationMultinodeTest do
  # The activation of the batch storage format over real nodes: refused while one of them cannot read it, with nothing
  # written in it anywhere, and from the next segment on once every one can. Brokers, flag store, adoption and files
  # are the real ones; only what a node advertises is the test's.
  #
  # async: false and tagged, like every test that starts peer nodes.
  use ExUnit.Case, async: false

  @moduletag :multinode
  @moduletag :capture_log
  @moduletag timeout: 180_000

  alias Malachi.BrokerServer
  alias Malachi.Cluster.Capabilities
  alias Malachi.Cluster.ClusterFlagsCache
  alias Malachi.Cluster.ClusterFlagsMachine
  alias Malachi.Cluster.MachineVersion
  alias Malachi.Cluster.RaCluster
  alias Malachi.Flags
  alias Malachi.Log.Frames
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Storage.FormatMarker
  alias Malachi.Storage.Layout
  alias Malachi.Test.RaPeers
  alias Malachi.Test.SegmentFilesHelper
  alias Malachi.Test.StreamCluster

  @store Malachi.LogClusterFlags
  @floor "0.30.0"

  setup_all do
    RaPeers.ensure_distribution()
  end

  setup do
    ctx = StreamCluster.start(replication_factor: 3)
    {:ok, _member} = RaCluster.start(ClusterFlagsMachine, @store, ctx.nodes)
    for node <- ctx.nodes, do: :ok = start_reconciler(node, ctx.nodes)
    groups = [@store, ctx.control_plane]

    assert RaPeers.eventually(fn ->
             Enum.all?(
               for(node <- ctx.nodes, group <- groups, do: RaPeers.effective(node, group)),
               &(&1 == MachineVersion.code_version())
             )
           end)

    ctx
  end

  defp start_reconciler(node, nodes), do: :erpc.call(node, StreamCluster, :start_flag_reconciler, [nodes])

  defp restart_reconciler(node, nodes) do
    :ok = :erpc.call(node, GenServer, :stop, [Malachi.LogClusterFlagsReconciler])
    start_reconciler(node, nodes)
  end

  # `Malachi.Flags` as the first node would run it, with each node advertising its entry of `lacking` less.
  defp seams(ctx, lacking \\ %{}) do
    first = hd(ctx.nodes)

    reads = fn node ->
      {:alive, Capabilities.attributes(%{}, Capabilities.advertised() -- Map.get(lacking, node, []))}
    end

    [
      server_id: {@store, first},
      nodes: ctx.nodes,
      reads: fn -> reads end,
      sampled_reads: fn -> reads end,
      vnodes: fn -> {:ok, [Atom.to_string(ctx.control_plane)]} end,
      metadata: fn -> {:ok, %{value: StreamCluster.metadata_on(first)}} end,
      adopt: &:erpc.call(first, Malachi.Application, :adopt_cluster_flags_now, [&1, &2])
    ]
  end

  defp change!(action, ctx) do
    {:ok, plan} = Flags.plan(action, "batch_format", seams(ctx))
    assert {:ok, %{adoption: :adopted}} = Flags.change(plan, plan.floor, "multinode", seams(ctx))
  end

  defp adopted?(nodes, active) do
    RaPeers.eventually(fn ->
      Enum.all?(nodes, fn node ->
        :erpc.call(node, ClusterFlagsCache, :enabled?, [:batch_format]) and
          :erpc.call(node, ClusterFlagsCache, :active?, [:batch_format]) == active
      end)
    end)
  end

  defp marker(node) do
    {:ok, {:ok, %{format: format}}} = FormatMarker.read(StreamCluster.data_directory(node))
    format
  end

  # Three records fill a segment, so each call ends one and the next opens another.
  defp fill(ctx) do
    for i <- 1..3 do
      record = Record.new("r0#{i}", key: "k")
      {:ok, _} = BrokerServer.produce({StreamCluster.broker(), hd(ctx.nodes)}, "events", [record])
    end
  end

  defp segments(ctx) do
    hd(ctx.nodes) |> StreamCluster.metadata_on() |> Metadata.segments_of_range(ctx.root) |> Enum.sort_by(& &1.id)
  end

  # The format of every frame each node holds of `segment`, from its files.
  defp on_disk(ctx, segment) do
    for node <- ctx.nodes,
        file <-
          node
          |> StreamCluster.replication_directory()
          |> Layout.segment_directory(segment.id)
          |> SegmentFilesHelper.log_files(),
        do: {node, Frames.detect(File.read!(file))}
  end

  defp written_as?(ctx, segment, format) do
    RaPeers.eventually(fn ->
      Enum.sort(on_disk(ctx, segment)) == Enum.sort(for node <- ctx.nodes, do: {node, format})
    end)
  end

  test "one node that cannot read the format keeps every segment on every node in records", ctx do
    laggard = List.last(ctx.nodes)
    behind = seams(ctx, %{laggard => [:batch_format]})

    assert Flags.plan(:enable, "batch_format", behind) == {:error, {:unsupported, [laggard]}}

    # A plan made while every node could is refused too, when one no longer can.
    {:ok, plan} = Flags.plan(:enable, "batch_format", seams(ctx))
    assert Flags.change(plan, @floor, "multinode", behind) == {:error, {:unsupported, [laggard]}}

    for _ <- 1..2, do: fill(ctx)
    for segment <- segments(ctx), do: assert(written_as?(ctx, segment, :record))
    assert Enum.map(ctx.nodes, &marker/1) == List.duplicate(FormatMarker.baseline_format(), 3)
  end

  test "once every node can, the next segment is in batches on all of them, and a pause ends that", ctx do
    fill(ctx)
    [first] = Enum.take(segments(ctx), 1)

    change!(:enable, ctx)
    assert adopted?(ctx.nodes, true)
    assert Enum.map(ctx.nodes, &marker/1) == List.duplicate(FormatMarker.batch_activated_format(), 3)

    for _ <- 1..2, do: fill(ctx)
    assert written_as?(ctx, first, :record)
    activated = segments(ctx) |> List.last()
    assert Metadata.segment_format(activated) == :batch
    assert written_as?(ctx, activated, :batch)

    assert {:ok, %{rollback_floor: @floor, fanout: fanout, segments: %{batch: %{sealed: sealed, active: active}}}} =
             Flags.overview([fresh: true] ++ seams(ctx))

    assert sealed + active > 0
    assert for({node, %{enabled: ["batch_format"]}} <- fanout.answers, do: node) == Enum.sort(ctx.nodes)

    change!(:pause, ctx)
    assert adopted?(ctx.nodes, false)
    for _ <- 1..2, do: fill(ctx)
    paused = segments(ctx) |> List.last()
    assert Metadata.segment_format(paused) == :record
    assert written_as?(ctx, paused, :record)
    # what is on disk still needs it
    assert Enum.map(ctx.nodes, &marker/1) == List.duplicate(FormatMarker.batch_activated_format(), 3)
  end

  test "a node that comes after the activation adopts the flag and raises its own marker", ctx do
    change!(:enable, ctx)
    assert adopted?(ctx.nodes, true)

    # A fourth node with an empty data directory, added to every node's configured set: the store's leader admits
    # it on its next pass, as it admits any configured node its group lacks, and it waits for that meanwhile.
    late = RaPeers.start(nil)

    on_exit(fn ->
      RaPeers.stop(late)
      File.rm_rf!(Path.dirname(StreamCluster.data_directory(late.node)))
    end)

    all = ctx.nodes ++ [late.node]
    :ok = :erpc.call(late.node, StreamCluster, :start_task_supervisor, [])
    for node <- ctx.nodes, do: :ok = restart_reconciler(node, all)
    :ok = start_reconciler(late.node, all)

    assert RaPeers.eventually(
             fn ->
               match?({:ok, members, _} when length(members) == 4, :ra.members({@store, hd(ctx.nodes)}))
             end,
             60_000
           )

    assert adopted?([late.node], true)
    assert marker(late.node) == FormatMarker.batch_activated_format()
  end
end
