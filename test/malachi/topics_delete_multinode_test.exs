defmodule Malachi.TopicsDeleteMultinodeTest do
  @moduledoc """
  A topic deleted through the console's HTTP API on real nodes: it leaves the control plane whole, every node's view
  within a refresh or so, and every replica's disk once the orphan sweeper has been by. This node serves the request
  and asks the peers, as any node of a cluster would.
  """
  use ExUnit.Case, async: false

  @moduletag :multinode
  @moduletag :capture_log
  @moduletag timeout: 240_000

  alias Malachi.BrokerServer
  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Console.Sampler
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Retention.OrphanSweeper
  alias Malachi.Storage.Layout
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.PollingHelper
  alias Malachi.Test.RaPeers
  alias Malachi.Test.StreamCluster

  @path "/api/v1/topics/events/delete"

  setup_all do
    RaPeers.ensure_distribution()
  end

  setup do
    Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)

    on_exit(fn ->
      Application.delete_env(:malachi, :topic_deletes)
      Sampler.clear()
    end)

    cluster = StreamCluster.start(replication_factor: 3)

    for node <- cluster.nodes do
      PollingHelper.wait_until!(fn -> holds_topic?(node) end, timeout: 30_000)
      :ok = :erpc.call(node, StreamCluster, :start_console_reads, [])
    end

    [first | _others] = cluster.nodes
    location = Enum.map(cluster.nodes, &{cluster.control_plane, &1})

    Application.put_env(:malachi, :topic_deletes,
      locate: fn _topic -> {:ok, {cluster.control_plane, location}} end,
      delete: fn topic, root -> BrokerServer.delete_topic({StreamCluster.broker(), first}, topic, root) end
    )

    # segments roll at three records, so some are sealed and one is active
    for n <- 1..7 do
      {:ok, _placed} =
        BrokerServer.produce({StreamCluster.broker(), first}, "events", [Record.new("r0#{n}", key: "k")])
    end

    # a produce is acknowledged by a majority, so the third replica may still be creating its copy
    segments = %{location: location} |> state() |> Metadata.segments_of_range(cluster.root)

    for node <- cluster.nodes,
        do:
          PollingHelper.wait_until!(fn -> length(directories(node, segments)) == length(segments) end, timeout: 30_000)

    {:ok, :ok} = MetadataServer.command(location, {:commit_offset, "billing", "events", %{cluster.root => {0, 2}}})
    Map.merge(cluster, %{location: location, token: AccessHelper.account!("delete_multinode", [], :admin)})
  end

  defp holds_topic?(node), do: Metadata.get_topic(StreamCluster.metadata_on(node), "events") != nil

  defp post(path, token, body),
    do: AccessHelper.call(:console, "POST", path, token, body: body, timeout: 30_000)

  defp state(ctx) do
    {:ok, state} = MetadataServer.query(ctx.location, & &1)
    state
  end

  defp directories(node, segments) do
    for %{id: id} <- segments,
        path = Layout.segment_directory(StreamCluster.replication_directory(node), id),
        File.dir?(path),
        do: path
  end

  test "it leaves the control plane, every node's view and every replica's disk", ctx do
    segments = ctx |> state() |> Metadata.segments_of_range(ctx.root)
    assert length(segments) > 1

    assert %{status: 200, json: %{"plan" => plan, "expected" => expected}} = post(@path <> "/dry_run", ctx.token, %{})
    assert %{"records" => %{"count" => 7, "relation" => "eq"}, "silent_replicas" => []} = plan
    assert plan["groups"] == %{"count" => 1, "names" => ["billing"]}

    assert %{status: 200, json: %{"result" => %{"views_refresh_ms" => refresh}}} =
             post(@path, ctx.token, %{"expected" => expected})

    after_delete = state(ctx)
    assert {after_delete.topics, after_delete.segments, after_delete.committed_offsets} == {%{}, %{}, %{}}

    # one refresh, and slack for a busy machine
    for node <- ctx.nodes, do: PollingHelper.wait_until!(fn -> not holds_topic?(node) end, timeout: refresh + 10_000)

    for node <- ctx.nodes do
      :ok = :erpc.call(node, StreamCluster, :start_orphan_sweeper, [ctx.control_plane, ctx.nodes])
      # seen once, then removed
      for _sighting <- 1..2, do: OrphanSweeper.sweep_now({OrphanSweeper, node})
      assert directories(node, segments) == []
    end
  end

  test "the records are counted up to the furthest copy, whichever replica has it", ctx do
    active = ctx |> state() |> Metadata.segments_of_range(ctx.root) |> Enum.find(&(&1.state == :active))
    # neither the first nor the last of the replicas in order, and one record past the seven the others hold
    ahead = {StreamCluster.repl(), ctx.nodes |> Enum.sort() |> Enum.at(1)}

    PollingHelper.wait_until!(
      fn -> match?({:ok, 7}, ReplicationServer.follow(ahead, active.id, 7, [Record.new("ahead")])) end,
      timeout: 30_000
    )

    assert %{status: 200, json: %{"plan" => plan}} = post(@path <> "/dry_run", ctx.token, %{})
    assert plan["records"] == %{"count" => 8, "relation" => "eq"}
    assert plan["silent_replicas"] == []
  end

  test "with a node down the records are a floor, the node is named, and the delete goes through", ctx do
    [_first, _second, last] = ctx.peers
    :ok = RaPeers.stop(last)
    gone = Atom.to_string(last.node)

    # the vnode may have to elect another leader first
    PollingHelper.wait_until!(fn -> post(@path <> "/dry_run", ctx.token, %{}).status == 200 end, timeout: 60_000)

    assert %{status: 200, json: %{"plan" => plan, "expected" => expected}} = post(@path <> "/dry_run", ctx.token, %{})
    assert %{"records" => %{"count" => 7, "relation" => "gte"}, "silent_replicas" => [^gone]} = plan

    assert %{status: 200} = post(@path, ctx.token, %{"expected" => expected})
    location = Enum.reject(ctx.location, fn {_name, node} -> node == last.node end)
    assert state(%{ctx | location: location}).topics == %{}
  end
end
