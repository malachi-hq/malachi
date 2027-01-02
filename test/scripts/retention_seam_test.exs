defmodule RetentionSeamTest do
  # The module the retention drill loads into a running node (scripts/retention_seam.exs), against a real broker and a
  # real retention coordinator: what it replaces is private state of that coordinator, and this is what fixes its shape.
  use ExUnit.Case, async: false

  import Malachi.Test.PollingHelper
  import Malachi.Test.TeardownHelper

  alias Malachi.BrokerServer
  alias Malachi.Cluster.HashRing
  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.RetentionCoordinator
  alias Malachi.Log.Record
  alias Malachi.LogApi
  alias Malachi.Metadata
  alias Malachi.Retention.Expirer
  alias Malachi.Retention.SkipReporter
  alias Malachi.Storage.Layout

  @seam ChaosRetentionSeam

  setup_all do
    Code.require_file("scripts/retention_seam.exs")
    :ok
  end

  setup %{tmp_dir: directory} do
    name = :"seam_broker_#{System.unique_integer([:positive])}"
    start_supervised!({SkipReporter, name: SkipReporter.name_for(name)})
    {:ok, broker} = BrokerServer.start_link(directory, name: name, segment_max_bytes: 64)
    on_exit(fn -> stop_quietly(broker) end)

    original = &Malachi.Application.expire_segment(&1, name, &2)

    {:ok, coordinator} =
      RetentionCoordinator.start_link(
        metadata_source: fn -> BrokerServer.metadata(name) end,
        expire_segment: original,
        policy: %{max_bytes: 0},
        policies: fn -> {:ok, %{}} end,
        interval: 3_600_000
      )

    on_exit(fn -> @seam.release(0) end)

    # the node's own expiry, through this test's broker
    expire = fn segment, cause, delete_replica ->
      Expirer.expire(segment, name, cause: cause, delete_replica: delete_replica)
    end

    %{
      name: name,
      directory: directory,
      coordinator: coordinator,
      original: original,
      opts: [coordinators: [coordinator], expire: expire]
    }
  end

  # Records until `count` segments of the topic's only range are sealed.
  defp seal!(name, topic, count) do
    :ok = LogApi.create_topic(name, topic)

    wait_until!(fn ->
      {:ok, _} = BrokerServer.produce(name, topic, [Record.new(String.duplicate("v", 40), key: "k")])
      length(sealed(name, topic)) >= count
    end)
  end

  defp segments(name, topic), do: name |> BrokerServer.metadata() |> Metadata.segments_of_range({topic, 0})
  defp sealed(name, topic), do: for(%{state: :sealed, id: id} <- segments(name, topic), do: id)
  defp on_disk?(directory, id), do: directory |> Layout.segment_directory(id) |> File.dir?()
  defp paused?, do: @seam.status().state == :paused
  defp sweep(coordinator), do: Task.async(fn -> RetentionCoordinator.run_now(coordinator) end)

  @tag :tmp_dir
  test "stops between the control plane's delete and the replicas', once, and goes on when released", ctx do
    seal!(ctx.name, "kill", 2)
    assert {:ok, 1} = @seam.arm("kill", :before_replicas, ctx.opts)
    swept = sweep(ctx.coordinator)
    wait_until!(&paused?/0)

    %{segment: id, replicas: replicas} = @seam.status()
    assert replicas == [node()]
    refute id in Enum.map(segments(ctx.name, "kill"), & &1.id)
    assert on_disk?(ctx.directory, id)

    assert %{state: :done, segment: ^id, reply: :ok} = @seam.release()
    ids = Task.await(swept)
    # the one that stopped and those after it, which did not
    assert id in ids and length(ids) >= 2
    refute Enum.any?(ids, &on_disk?(ctx.directory, &1))
    assert :sys.get_state(ctx.coordinator).expire_segment == ctx.original
    assert @seam.status().state == :idle
  end

  @tag :tmp_dir
  test "stops before the control plane is asked, so a hold placed meanwhile refuses the delete", ctx do
    seal!(ctx.name, "young", 1)
    assert {:ok, 1} = @seam.arm("young", :before_control_plane, ctx.opts)
    swept = sweep(ctx.coordinator)
    wait_until!(&paused?/0)

    %{segment: id} = @seam.status()
    assert id in Enum.map(segments(ctx.name, "young"), & &1.id)
    :ok = BrokerServer.set_topic_hold(ctx.name, "young", %{reason: "drill", actor: "test"})

    assert %{state: :done, reply: {:error, :legal_hold}} = @seam.release()
    Task.await(swept)
    assert id in Enum.map(segments(ctx.name, "young"), & &1.id)
    assert on_disk?(ctx.directory, id)
  end

  @tag :tmp_dir
  test "an expiry the control plane refuses does not use up the arming", ctx do
    seal!(ctx.name, "again", 1)
    refuse = fn _segment, _cause, _delete_replica -> {:error, :legal_hold} end
    {:ok, 1} = @seam.arm("again", :before_replicas, Keyword.put(ctx.opts, :expire, refuse))
    RetentionCoordinator.run_now(ctx.coordinator)
    assert %{state: :armed, segment: nil, replicas: []} = @seam.status()
  end

  @tag :tmp_dir
  test "a topic that is not the one armed expires as if nothing were there", ctx do
    seal!(ctx.name, "other", 1)
    {:ok, 1} = @seam.arm("kill", :before_replicas, ctx.opts)
    [id | _] = RetentionCoordinator.run_now(ctx.coordinator)
    refute on_disk?(ctx.directory, id)
    assert @seam.status().state == :armed
  end

  @tag :tmp_dir
  test "arming again keeps the arming, and another one is refused until it is released", ctx do
    assert {:ok, 1} = @seam.arm("kill", :before_replicas, ctx.opts)
    assert {:ok, 1} = @seam.arm("kill", :before_replicas, ctx.opts)
    assert {:error, :armed_otherwise} = @seam.arm("young", :before_replicas, ctx.opts)
    assert %{state: :armed} = @seam.release()
    assert :sys.get_state(ctx.coordinator).expire_segment == ctx.original
    assert {:ok, 1} = @seam.arm("young", :before_control_plane, ctx.opts)
  end

  @tag :tmp_dir
  test "a coordinator that is gone is not armed, and does not stop the release", ctx do
    gone = spawn(fn -> :ok end)
    assert {:ok, 0} = @seam.arm("kill", :before_replicas, Keyword.put(ctx.opts, :coordinators, [gone]))
    @seam.release()

    assert {:ok, 1} = @seam.arm("kill", :before_replicas, ctx.opts)
    GenServer.stop(ctx.coordinator)
    assert %{state: :armed} = @seam.release()
  end

  @tag :tmp_dir
  test "the node's own coordinators are found and armed, and get their function back", _ctx do
    assert {:ok, armed} = @seam.arm("kill", :before_replicas)
    assert armed >= 1
    pid = Process.whereis(Malachi.LogRetention)
    refute Function.info(:sys.get_state(pid).expire_segment, :module) == {:module, Malachi.Application}
    @seam.release()
    assert Function.info(:sys.get_state(pid).expire_segment, :module) == {:module, Malachi.Application}
  end

  @tag :tmp_dir
  test "a topic's head is registered with nothing written to it", ctx do
    :ok = LogApi.create_topic(ctx.name, "idle")
    assert :ok = @seam.open_head("idle", ctx.name)
    assert [%{state: :active, start_offset: 0}] = segments(ctx.name, "idle")
    assert {:error, _reason} = @seam.open_head("nowhere", ctx.name)
  end

  @tag :tmp_dir
  test "a snapshot names the segments of the topics asked about, from the vnode that holds them" do
    vnode = :"seam_vnode_#{System.unique_integer([:positive])}"
    {:ok, server} = MetadataServer.start(vnode)
    on_exit(fn -> MetadataServer.delete(vnode) end)
    {:ok, {:ok, root}} = MetadataServer.command(server, {:create_topic, "here", 4})
    {:ok, _} = MetadataServer.command(server, {:create_topic, "not_asked", 4})
    {:ok, _} = MetadataServer.command(server, {:register_segment, root, {root, 0}, [{:r, node()}], 0})

    assert [%{topic: "here", vnode: ^vnode, starts: %{0 => 0}, segments: [segment]}] =
             @seam.snapshot(["here", "elsewhere"], [vnode])

    assert %{range: 0, seq: 0, state: :active, start: 0, length: _, sealed_at: nil} = segment
    # a node that leads no vnode says nothing
    assert is_list(@seam.snapshot(["here"]))
  end

  @tag :tmp_dir
  test "the topics a reshard moves are the ones the grown ring routes elsewhere" do
    ring = Enum.reduce(0..3, HashRing.new(), fn i, ring -> elem(HashRing.add_vnode(ring, :"v#{i}", i * 1_000), 1) end)
    topics = for i <- 1..40, do: "t#{i}"
    moved = @seam.moved_by(topics, 6, ring)
    assert moved != [] and length(moved) < 40
    assert @seam.moved_by(topics, 4, ring) == []
  end

  @tag :tmp_dir
  test "the node's directories, counters and clocks" do
    assert is_list(@seam.directories())

    assert %{expired: _, orphans_left: _, orphans_removed: _, skips: _, offsets_skipped: _, refused: _} =
             @seam.counters()

    assert Enum.all?(@seam.counters(), fn {_key, value} -> value >= 0 end)
    assert %{system: system, os: os, file: file, monotonic: _} = @seam.clocks()
    assert abs(system - os) < 1_000 and abs(system - file) < 2_000
  end
end
