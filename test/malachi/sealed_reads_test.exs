defmodule Malachi.Broker.SealedReadsTest do
  # Sealed segments read in the consumer's own process: that the copy's server is not asked, what falls back to it, and
  # when the file is closed. Not async: call tracing, the node's file slots and its counters are the VM's.
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog
  import Malachi.Test.PollingHelper
  import Malachi.Test.TeardownHelper

  alias Malachi.Broker.SealedReads
  alias Malachi.Broker.StoredRead
  alias Malachi.BrokerServer
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.ConsumeLimits
  alias Malachi.ConsumeStreams
  alias Malachi.Log
  alias Malachi.Log.Record
  alias Malachi.Log.SegmentFiles
  alias Malachi.Metadata
  alias Malachi.Metrics.ConsumeCounters
  alias Malachi.Storage.Layout
  alias Malachi.Test.CallTrace
  alias Malachi.Test.DescriptorLimit

  @moduletag :tmp_dir
  @limits %{max_bytes: 262_144, max_frame: 1_048_576}
  @loop_reads [{ReplicationServer, :read, 5}, {ReplicationServer, :read_batches, 6}]

  # A topic whose every append rolls, with three sealed segments of two records and one record in the active one.
  setup %{tmp_dir: directory} do
    {:ok, server} = BrokerServer.start_link(directory, segment_max_bytes: 1, segment_format: fn -> :batch end)
    on_exit(fn -> stop_quietly(server) end)
    {:ok, root} = BrokerServer.create_topic(server, "events", 4)

    for i <- 0..2 do
      {:ok, _} = BrokerServer.produce(server, "events", for(n <- ["a", "b"], do: Record.new("#{n}#{i}", key: "k")))
      wait_until!(fn -> server |> segments(root) |> Enum.count(&(&1.state == :sealed)) == i + 1 end)
    end

    on_exit(fn -> assert ConsumeLimits.in_use().sealed_files == 0 end)
    %{server: server, root: root, sealed: Enum.sort_by(segments(server, root), & &1.start_offset)}
  end

  defp segments(server, root), do: server |> BrokerServer.metadata() |> Metadata.segments_of_range(root)

  defp log_file(ctx, segment), do: file(ctx, segment, :log)

  defp file(ctx, segment, kind) do
    ctx.tmp_dir
    |> Layout.segment_directory(segment.id)
    |> SegmentFiles.path(SegmentFiles.id(segment.start_offset), kind)
  end

  defp page(ctx, offset, max \\ 100) do
    {:ok, view} = BrokerServer.scan_view(ctx.server, "events")
    ConsumeStreams.read_page(view, ctx.root, {0, offset}, max, 1_048_576, nil)
  end

  defp read(key, segment, offset, max \\ 10),
    do:
      StoredRead.read_segment(
        key,
        %{segment: segment, take: :records},
        hd(segment.replica_set),
        offset,
        max,
        Map.put(@limits, :accept, [:none])
      )

  # How many of each path `fun` counted.
  defp counted(fun) do
    before = ConsumeCounters.snapshot()
    fun.()
    now = ConsumeCounters.snapshot()

    {now[{:sealed_read, :local}] - before[{:sealed_read, :local}],
     now[{:sealed_read, :server}] - before[{:sealed_read, :server}]}
  end

  defp open_stream(ctx, opts) do
    {:ok, token, position, pid} = BrokerServer.open_consume(ctx.server, ctx.root, :earliest)

    streams =
      ConsumeStreams.open(
        ConsumeStreams.new(),
        Map.merge(
          %{
            id: 1,
            corr: 20,
            broker: ctx.server,
            broker_pid: pid,
            topic: "events",
            range_id: ctx.root,
            token: token,
            position: position,
            window: 1,
            max: 1,
            max_bytes: 1_048_576,
            accept: [:none],
            allowed: fn -> :ok end
          },
          Map.new(opts)
        )
      )

    assert_receive {:consume_wake, ^token, _view, _reporter} = wake, 3_000
    {streams, wake}
  end

  test "a consumer goes through sealed history without one call to the server of the copy", ctx do
    assert {:ok, view} = BrokerServer.scan_view(ctx.server, "events")

    calls =
      CallTrace.calls(@loop_reads, fn ->
        # a page of whole batches ends where the segment does
        for start <- [0, 2, 4] do
          next = {0, start + 2}
          assert {:ok, %{next: ^next}, 2} = ConsumeStreams.read_page(view, ctx.root, {0, start}, 6, 1_048_576, nil)
        end
      end)

    assert calls == []

    # The same trace sees the calls of a consumer whose copy does not qualify.
    for segment <- ctx.sealed, do: File.rm!(file(ctx, segment, :manifest))

    calls =
      CallTrace.calls(@loop_reads, fn ->
        assert {:ok, _page, 2} = ConsumeStreams.read_page(view, ctx.root, {0, 0}, 6, 1_048_576, nil)
      end)

    assert [_one_read] = calls
  end

  test "each path is counted, and a segment still being written is neither", ctx do
    assert counted(fn -> assert {:ok, _page, 2} = page(ctx, 0, 2) end) == {1, 0}
    File.rm!(file(ctx, hd(ctx.sealed), :manifest))
    assert counted(fn -> assert {:ok, _page, 2} = page(ctx, 0, 2) end) == {0, 1}
    assert SealedReads.read(:k, %{hd(ctx.sealed) | state: :active, length: nil}, 0, 1, @limits) == :server
  end

  describe "a file stays open between pages" do
    test "until the last record of the segment is handed out", ctx do
      [segment | _] = ctx.sealed
      assert {:ok, [%{value: "a0"}]} = read(:k, segment, 0, 1)
      assert ConsumeLimits.in_use().sealed_files == 1

      # Read again through the file already open: the copy's manifest is not looked at.
      File.rm!(file(ctx, segment, :manifest))
      assert {:ok, [%{value: "b0"}]} = read(:k, segment, 1, 1)
      assert ConsumeLimits.in_use().sealed_files == 0
    end

    test "or the reader moves to another segment, or closes", ctx do
      [first, second | _] = ctx.sealed
      assert {:ok, [_record]} = read(:k, first, 0, 1)
      assert {:ok, [%{value: "a1"}]} = read(:k, second, 2, 1)
      assert ConsumeLimits.in_use().sealed_files == 1
      assert SealedReads.close(:k) == :ok
      assert ConsumeLimits.in_use().sealed_files == 0
      assert SealedReads.close(:k) == :ok
    end

    test "or its deadline comes, which only the opening it belongs to answers to", ctx do
      [segment | _] = ctx.sealed
      assert {:ok, [_record]} = read(:k, segment, 0, 1)
      assert SealedReads.expire(:k, make_ref()) == :ok
      assert ConsumeLimits.in_use().sealed_files == 1

      %{due: due} = Process.get({SealedReads, :k})
      # On its way when the file is closed otherwise, it is not left behind.
      send(self(), {:sealed_read_due, :k, due})
      Process.cancel_timer(Process.get({SealedReads, :k}).timer)
      SealedReads.close(:k)
      refute_received {:sealed_read_due, _key, _due}

      # The message is the one the timer was set with, 30 seconds ahead, and not one written here.
      test = self()
      timer = {:erlang, :send_after, 3}
      calls = CallTrace.calls([timer], fn -> assert {:ok, [_record]} = read(:k, segment, 0, 1) end)
      assert [due] = for({:erlang, :send_after, [30_000, ^test, message]} <- calls, do: message)
      assert Process.read_timer(Process.get({SealedReads, :k}).timer) in 1..30_000

      assert {_streams, []} = ConsumeStreams.handle_message(ConsumeStreams.new(), due)
      assert ConsumeLimits.in_use().sealed_files == 0
    end

    test "or its process dies", ctx do
      [segment | _] = ctx.sealed
      {pid, monitor} = spawn_monitor(fn -> {:ok, [_]} = read(:k, segment, 0, 1) end)
      assert_receive {:DOWN, ^monitor, :process, ^pid, :normal}
      # The limits are told of it by a message of their own, in no order with the one above.
      wait_until!(fn -> ConsumeLimits.in_use().sealed_files == 0 end)
    end
  end

  test "a stream closes its file when it is closed, and when it loses its permission", ctx do
    # pages of one record, which leave the batch, and so the segment, unfinished
    {streams, wake} = open_stream(ctx, max_bytes: 1)
    assert {streams, [_pushed]} = ConsumeStreams.handle_message(streams, wake)
    assert ConsumeLimits.in_use().sealed_files == 1
    assert {:ok, _streams} = ConsumeStreams.close(streams, 1)
    assert ConsumeLimits.in_use().sealed_files == 0

    {:ok, allowed} = Agent.start_link(fn -> :ok end)
    {streams, wake} = open_stream(ctx, window: 5, max_bytes: 1, allowed: fn -> Agent.get(allowed, & &1) end)
    assert {streams, [_pushed]} = ConsumeStreams.handle_message(streams, wake)
    assert ConsumeLimits.in_use().sealed_files == 1
    Agent.update(allowed, fn _ok -> {:error, :permission_denied} end)
    assert {_streams, [_refusal]} = ConsumeStreams.handle_message(streams, {:consume_continue, 1})
    assert ConsumeLimits.in_use().sealed_files == 0
  end

  describe "the server is asked instead" do
    test "when there is no slot left, and only until there is", ctx do
      [segment | _] = ctx.sealed
      taken = Stream.repeatedly(&ConsumeLimits.open_file/0) |> Enum.take_while(&(&1 != :refused))
      assert counted(fn -> assert {:ok, [%{value: "a0"}]} = read(:k, segment, 0, 1) end) == {0, 1}
      Enum.each(taken, fn {:ok, hold} -> ConsumeLimits.give_back(hold) end)
      assert counted(fn -> assert {:ok, [_, _]} = read(:k, segment, 0) end) == {1, 0}
    end

    test "when this node holds no copy", ctx do
      [segment | _] = ctx.sealed
      elsewhere = %{segment | replica_set: [{:replication, :"other@127.0.0.1"}, "no reference"]}
      assert SealedReads.read(:k, elsewhere, 0, 1, @limits) == :server
    end

    test "when a read fails, once per segment and stream, with a line in the log", ctx do
      [segment, second | _] = ctx.sealed
      path = log_file(ctx, segment)
      good = File.read!(path)
      # The base offset of the only batch, outside its checksum.
      File.write!(path, binary_part(good, 0, 2) <> <<1::64>> <> binary_part(good, 10, byte_size(good) - 10))

      log = capture_log(fn -> assert SealedReads.read(:k, segment, 0, 1, @limits) == :server end)
      assert log =~ inspect(segment.id) and log =~ "offset_gap"
      assert ConsumeLimits.in_use().sealed_files == 0

      File.write!(path, good)
      refute capture_log(fn -> assert SealedReads.read(:k, segment, 0, 1, @limits) == :server end) =~ "offset_gap"
      assert {:ok, [%{value: "a0"} | _]} = read(:k, segment, 0)
      assert {:ok, _run} = SealedReads.read(:k, second, 2, 1, @limits)
      assert {:ok, _run} = SealedReads.read(:another, segment, 0, 1, @limits)
      Enum.each([:k, :another], &SealedReads.close/1)
    end

    test "when a sealed file cannot be opened", ctx do
      [segment | _] = ctx.sealed
      File.rm!(file(ctx, segment, :index))
      log = capture_log(fn -> assert {:ok, [_, _]} = read(:k, segment, 0) end)
      assert log =~ "enoent"
    end

    test "when a batch passes its checksum and still cannot be decoded", ctx do
      [segment | _] = ctx.sealed
      path = log_file(ctx, segment)
      <<head::binary-size(10), _crc::32, length::32, body::binary>> = File.read!(path)
      # One record more than the batch holds.
      <<before::binary-size(4), count::32, rest::binary>> = body
      body = <<before::binary, count - 1::32, rest::binary>>
      File.write!(path, <<head::binary, :erlang.crc32(body)::32, length::32, body::binary>>)

      log = capture_log(fn -> read(:k, segment, 1) end)
      assert log =~ inspect(segment.id)
      assert ConsumeLimits.in_use().sealed_files == 0
    end
  end

  # A second server on this node, whose copy of everything is damaged where only a checksum shows it: the last byte of
  # each batch. `segment` as this node finds that copy first.
  defp damaged_here(ctx, segment) do
    directory = ctx.tmp_dir <> "_damaged"
    File.cp_r!(ctx.tmp_dir, directory)
    on_exit(fn -> File.rm_rf!(directory) end)
    path = file(%{ctx | tmp_dir: directory}, segment, :log)
    good = File.read!(path)
    kept = byte_size(good) - 1
    <<before::binary-size(kept), last>> = good
    File.write!(path, <<before::binary, Bitwise.bxor(last, 1)>>)

    start_supervised!({ReplicationServer, name: :damaged_copy, directory: directory})
    %{segment | replica_set: [{:damaged_copy, node()} | segment.replica_set]}
  end

  # What a page that may take whole batches offers.
  defp whole_offer(segment, take, bytes \\ 0) do
    slice = %{key_start: 0, key_end: 1_024, keyspace_size: 1_024}
    reader = Map.merge(slice, %{id: segment.range_id, state: :active, parents: [], children: []})
    ceiling = segment.start_offset + segment.length
    %{segment: segment, reader: reader, source: slice, floor: 0, ceiling: ceiling, take: take, bytes: bytes}
  end

  describe "damage only a checksum shows, in the copy read here" do
    for take <- [:any, :records] do
      test "is never served to a page of #{take}: the good copy's server is asked, from then on", ctx do
        [segment | _] = ctx.sealed
        [good] = segment.replica_set
        damaged = damaged_here(ctx, segment)
        limits = Map.put(@limits, :accept, [:none])
        offer = whole_offer(damaged, unquote(take))
        read = fn -> StoredRead.read_segment(:k, offer, good, 0, 10, limits) end
        intact = StoredRead.read_segment(:intact, whole_offer(segment, unquote(take)), good, 0, 10, limits)
        SealedReads.close(:intact)

        log = capture_log(fn -> assert read.() == intact end)
        assert log =~ inspect(segment.id)
        assert ConsumeLimits.in_use().sealed_files == 0
        refute capture_log(fn -> assert counted(fn -> assert read.() == intact end) == {0, 1} end) =~ "events"
      end
    end
  end

  test "a batch there is no memory for is answered with its size, and its file stays open", ctx do
    [segment | _] = ctx.sealed
    limits = %{max_bytes: 10, max_frame: 10, accept: [:none]}
    offer = whole_offer(segment, :any)

    assert counted(fn ->
             assert {:error, {:large_batch, size}} = StoredRead.read_segment(:k, offer, nil, 0, 10, limits)

             assert {:stored, [%{count: 2}]} =
                      StoredRead.read_segment(:k, offer, nil, 0, 10, %{limits | max_frame: size, max_bytes: 100})
           end) == {1, 0}

    SealedReads.close(:k)
  end

  test "a page of whole batches with no room for the next leaves the file open for the page that has", ctx do
    [segment | _] = ctx.sealed
    limits = Map.put(@limits, :accept, [:none])
    offer = whole_offer(segment, :stored, 100)
    assert StoredRead.read_segment(:k, offer, nil, 0, 1, limits) == {:stored, []}
    assert ConsumeLimits.in_use().sealed_files == 1
    # Its deadline came and was answered to: there is no message left to take back.
    Process.cancel_timer(Process.get({SealedReads, :k}).timer)
    assert SealedReads.close(:k) == :ok
  end

  test "a copy whose files cannot be looked at is given up on, with a line in the log", ctx do
    [segment | _] = ctx.sealed
    path = log_file(ctx, segment)
    File.rm!(path)
    File.ln_s!(path <> ".gone", path)
    log = capture_log(fn -> assert SealedReads.read(:k, segment, 0, 1, @limits) == :server end)
    assert log =~ "enoent"
    assert ConsumeLimits.in_use().sealed_files == 0
    refute capture_log(fn -> assert SealedReads.read(:k, segment, 0, 1, @limits) == :server end) =~ "enoent"
  end

  test "a segment retention deleted while it was open is read until the file closes, and then no more", ctx do
    [segment | _] = ctx.sealed
    assert {:ok, [%{value: "a0"}]} = read(:k, segment, 0, 1)
    :ok = BrokerServer.delete_segment(ctx.server, segment.id)
    assert {:ok, [%{value: "b0"}]} = read(:k, segment, 1, 1)
    assert {:ok, %{next: {0, 4}, expired: 2}, 2} = page(ctx, 0)
  end

  test "a node out of descriptors asks only the server of another node, and does not give up on its copy", ctx do
    [segment | _] = ctx.sealed
    peer = DescriptorLimit.start_peer()
    segment = %{segment | replica_set: [:replication]}
    :ok = :peer.call(peer, :persistent_term, :put, [{ReplicationServer, :directory, :replication}, ctx.tmp_dir])
    settings = %{sealed_files: 5, large_frame_bytes: 1}
    {:ok, _pid} = :peer.call(peer, GenServer, :start, [ConsumeLimits, [settings: settings], [name: ConsumeLimits]])
    :peer.call(peer, ConsumeCounters, :create, [])
    server_reads = fn -> :peer.call(peer, ConsumeCounters, :snapshot, [])[{:sealed_read, :server}] end
    read = {SealedReads, :read, [:k, segment, 0, 1, @limits]}

    for spare <- 0..1,
        do: assert({spare, {:error, {:storage, :emfile}}} == {spare, DescriptorLimit.apply_with(peer, spare, read)})

    assert {:ok, %{first: 0, last: 1}} = DescriptorLimit.apply_with(peer, 2, read)

    # The server of a copy on this node would need a descriptor too. One elsewhere is asked: this one answers nothing.
    limits = Map.put(@limits, :accept, [:none])

    page = fn copy ->
      offer = whole_offer(segment, :any)
      DescriptorLimit.apply_with(peer, 0, {StoredRead, :read_segment, [:page, offer, copy, 0, 1, limits]})
    end

    assert page.(:replication) == {:error, {:storage, :emfile}}
    assert server_reads.() == 0
    assert page.({:replication, :"other@127.0.0.1"}) == {:error, :unreachable}
    assert server_reads.() == 1
  end

  test "the directory of a server is known for one on this node only", ctx do
    [%{replica_set: [ref]} | _] = ctx.sealed
    assert ReplicationServer.directory(ref) == {:ok, ctx.tmp_dir}
    assert ReplicationServer.directory(:no_such_server) == :error
    assert ReplicationServer.directory({:no_such_server, node()}) == :error
    assert ReplicationServer.directory({:replication, :"other@127.0.0.1"}) == :error
    assert File.exists?(Log.seal_marker_path(Layout.segment_directory(ctx.tmp_dir, hd(ctx.sealed).id)))
  end
end
