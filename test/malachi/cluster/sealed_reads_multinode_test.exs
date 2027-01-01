defmodule Malachi.Cluster.SealedReadsMultinodeTest do
  # A consumer connected to a follower of its segment, over real BEAM nodes: served by the primary until the
  # follower's copy is sealed, from its own files after, and by the primary again when those files are damaged.
  use ExUnit.Case, async: false

  @moduletag :multinode
  @moduletag timeout: 120_000

  alias Malachi.Broker.StoredRead
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Cluster.Scrubber
  alias Malachi.ConsumeLimits
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Metrics.ConsumeCounters
  alias Malachi.Storage.Layout
  alias Malachi.Test.RaPeers
  alias Malachi.Test.SegmentFilesHelper

  @replication :sealed_reads_mn_repl
  @id {{"events", 0}, 0}
  @limits %{max_bytes: 262_144, max_frame: 1_048_576, accept: [:none]}

  setup_all do
    RaPeers.ensure_distribution()
  end

  setup do
    peers = for _ <- 1..2, do: RaPeers.start(nil)
    on_exit(fn -> Enum.each(peers, &RaPeers.stop/1) end)

    for %{node: node} <- peers do
      for app <- [:logger, :telemetry], do: {:ok, _} = :erpc.call(node, :application, :ensure_all_started, [app])
      :ok = :erpc.call(node, Logger, :configure, [[level: :none]])
      :ok = :erpc.call(node, ConsumeCounters, :create, [])
      # Unlinked, or they would die with the short-lived worker that started them.
      {:ok, _pid} = :erpc.call(node, GenServer, :start, [ConsumeLimits, [], [name: ConsumeLimits]])
      opts = [name: @replication, directory: directory(node)]
      on_exit(fn -> File.rm_rf!(directory(node)) end)
      {:ok, _pid} = :erpc.call(node, GenServer, :start, [ReplicationServer, opts, [name: @replication]])
    end

    [primary, follower] = for %{node: node} <- peers, do: {@replication, node}

    for from <- [0, 10] do
      batch = for i <- 1..10, do: Record.new("v#{from + i}", key: "k", timestamp: 1)
      last = from + 9
      assert {:ok, ^last} = ReplicationServer.replicate(primary, @id, [primary, follower], 0, batch, :batch)
    end

    assert RaPeers.eventually(fn -> ReplicationServer.end_offset(follower, @id) == 20 end)
    {:ok, 20, _sizes} = ReplicationServer.seal(primary, @id, 0)

    segment = %{
      id: @id,
      range_id: {"events", 0},
      state: :sealed,
      format: :batch,
      expiry: :none,
      start_offset: 0,
      length: 20,
      byte_size: ReplicationServer.stored_bytes(primary, @id),
      replica_set: [primary, follower]
    }

    %{primary: primary, follower: follower, segment: segment}
  end

  defp directory(node), do: Path.join(System.tmp_dir!(), "sealed_reads_mn_#{node}")

  # What a connection on the follower's node reads, and how many reads its node counted as local and as a server's.
  defp read_there(%{primary: primary, follower: {_name, node}, segment: segment}) do
    before = :erpc.call(node, ConsumeCounters, :snapshot, [])
    answer = :erpc.call(node, StoredRead, :read_segment, [:consumer, offer(segment), primary, 5, 100, @limits])
    now = :erpc.call(node, ConsumeCounters, :snapshot, [])

    {answer, for(path <- [:local, :server], do: now[{:sealed_read, path}] - before[{:sealed_read, path}])}
  end

  # The whole segment, to a reader of its own range whose page holds nothing yet.
  defp offer(segment) do
    slice = %{key_start: 0, key_end: 1_024, keyspace_size: 1_024}
    reader = Map.merge(slice, %{id: segment.range_id, state: :active, parents: [], children: []})
    %{segment: segment, reader: reader, source: slice, floor: 0, ceiling: 20, take: :any, bytes: 0}
  end

  defp seal_open_copies(%{follower: {_name, node} = follower, segment: segment}) do
    metadata = %{Metadata.new() | segments: %{@id => segment}}

    scrubber =
      start_supervised!(
        {Scrubber,
         metadata_source: fn -> metadata end,
         local_ref: follower,
         directory: directory(node),
         apply_command: fn _command -> :ok end}
      )

    Scrubber.seal_open_now(scrubber)
  end

  test "the light pass makes the follower's copy the one its own consumers read", ctx do
    assert {{:stored, from_primary}, [0, 1]} = read_there(ctx)
    assert Enum.map(from_primary, &{&1.base_offset, &1.count}) == [{0, 10}, {10, 10}]

    assert seal_open_copies(ctx) == [@id]
    assert read_there(ctx) == {{:stored, from_primary}, [1, 0]}
  end

  test "a follower's copy cut short is left for the primary's, and nothing is missing", ctx do
    assert seal_open_copies(ctx) == [@id]
    assert {{:stored, whole}, [1, 0]} = read_there(ctx)

    {_name, node} = ctx.follower
    [file] = node |> directory() |> Layout.segment_directory(@id) |> SegmentFilesHelper.log_files()
    File.write!(file, binary_part(File.read!(file), 0, div(File.stat!(file).size, 2)))

    assert read_there(ctx) == {{:stored, whole}, [0, 1]}
  end
end
