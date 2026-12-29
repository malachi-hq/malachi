defmodule Malachi.StoredBatchesTest do
  # Consume pages that carry batches as they are stored, through a real broker: when they do, when they do not, and how
  # the window counts them. Not async: call tracing and the counters are of the whole VM.
  use ExUnit.Case, async: false
  use ExUnitProperties

  import Malachi.Test.PollingHelper
  import Malachi.Test.TeardownHelper

  alias Malachi.BatchCodec
  alias Malachi.Broker.ReadView
  alias Malachi.BrokerServer
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.ConsumeStreams
  alias Malachi.Keyspace
  alias Malachi.Log.BatchFrame
  alias Malachi.Log.Expiry
  alias Malachi.Log.Frames
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Metrics.ConsumeCounters
  alias Malachi.Position
  alias Malachi.Test.CallTrace
  alias Malachi.Test.Pages
  alias Malachi.Test.TmpDir
  alias Malachi.Wire

  @mib 1_048_576
  @loop_reads [{ReplicationServer, :read, 5}, {ReplicationServer, :read_batches, 6}]
  # every way a stored batch, or a record, is opened, and the one a page is built by
  @record_work [
    {Frames, :decode_all, 2},
    {BatchFrame, :slice, 3},
    {BatchFrame, :entries, 2},
    {BatchCodec, :slice, 4},
    {BatchCodec, :validate, 5},
    {BatchCodec, :decode, 6},
    {BatchCodec, :encode, 3},
    {Record, :decode_all, 1},
    {Record, :encode, 1}
  ]

  setup do
    directory = TmpDir.path("malachi_stored_batches")
    on_exit(fn -> File.rm_rf!(directory) end)
    %{directory: directory}
  end

  defp start(ctx, opts \\ []) do
    directory = Path.join(ctx.directory, "#{System.unique_integer([:positive])}")
    {:ok, server} = BrokerServer.start_link(directory, Keyword.merge([segment_format: fn -> :batch end], opts))
    on_exit(fn -> stop_quietly(server) end)
    {:ok, root} = BrokerServer.create_topic(server, "events", 4)
    %{server: server, root: root}
  end

  # One append, so one batch, of a record per value, keyed by the value unless told otherwise.
  defp produce(server, values, opts \\ []) do
    headers = Keyword.get(opts, :headers, [])
    records = Enum.map(values, &Record.new(&1, key: Keyword.get(opts, :key, &1), headers: headers))
    {:ok, _placements} = BrokerServer.produce(server, "events", records)
  end

  defp view(server) do
    {:ok, view} = BrokerServer.scan_view(server, "events")
    view
  end

  defp page(server, range, position, max \\ 100, opts \\ []) do
    {:ok, page, count} =
      ConsumeStreams.read_page(view(server), range, position, max, Keyword.get(opts, :max_bytes, @mib), nil)

    assert length(Pages.records(page)) == count
    page
  end

  # Every record of `range` a reader gets, page by page, and the layouts of the pages that had any.
  defp drain(server, range, position, max, opts \\ [], records \\ [], layouts \\ []) do
    page = page(server, range, position, max, opts)

    if page.next == position,
      do: {records, Enum.uniq(layouts)},
      else: drain(server, range, page.next, max, opts, records ++ Pages.values(page), layouts ++ layout(page))
  end

  defp layout(%{batches: []}), do: []
  defp layout(page), do: [page.layout]

  defp counted(counter, fun) do
    before = ConsumeCounters.snapshot()
    result = fun.()
    {ConsumeCounters.snapshot()[counter] - before[counter], result}
  end

  defp sealed_segments(server, root) do
    server |> BrokerServer.metadata() |> Metadata.segments_of_range(root) |> Enum.count(&(&1.state == :sealed))
  end

  test "a sealed history is drained without opening one record and without one call to the server", ctx do
    %{server: server, root: root} = start(ctx, segment_max_bytes: 400)
    for batch <- 0..5, do: produce(server, for(i <- 0..4, do: "v#{batch * 5 + i}"))
    wait_until!(fn -> sealed_segments(server, root) >= 2 end)
    view = view(server)
    sealed = Metadata.segments_of_range(BrokerServer.metadata(server), root) |> Enum.filter(&(&1.state == :sealed))
    last = sealed |> Enum.map(&(&1.start_offset + &1.length)) |> Enum.max()
    test = self()

    drained = fn max_bytes ->
      Stream.iterate({0, 0}, fn position ->
        {:ok, page, _count} = ConsumeStreams.read_page(view, root, position, 100, max_bytes, nil)
        send(test, {:page, page})
        page.next
      end)
      |> Enum.find(fn {0, offset} -> offset >= last end)
    end

    assert CallTrace.calls(@loop_reads ++ @record_work, fn -> drained.(@mib) end) == []
    assert_received {:page, %{layout: :stored}}
    # The trace sees a reader whose pages have to be cut: what it answered above was not blindness.
    calls = CallTrace.calls(@loop_reads ++ @record_work, fn -> drained.(1) end)
    assert Enum.any?(calls, &match?({BatchFrame, :slice, _args}, &1))
    assert Enum.any?(calls, &match?({BatchCodec, :encode, _args}, &1))
  end

  describe "a page" do
    test "carries whole batches, starting inside one with what the reader is past", ctx do
      %{server: server, root: root} = start(ctx)
      for values <- [~w(a b c), ~w(d e)], do: produce(server, values)

      {1, page} = counted({:page, :stored}, fn -> page(server, root, {0, 1}) end)
      assert %{layout: :stored, source: 0, skip: 1, next: {0, 5}, records_end: {0, 5}, backlog: 0} = page
      assert [{0, _}, {3, _}] = page.batches
      assert Pages.values(page) == [{{0, 1}, "b"}, {{0, 2}, "c"}, {{0, 3}, "d"}, {{0, 4}, "e"}]
    end

    test "gives the first batch whole past the records asked for, and only those that fit after it", ctx do
      %{server: server, root: root} = start(ctx)
      for values <- [~w(a b c), ~w(d e f), ~w(g)], do: produce(server, values)

      assert %{next: {0, 3}} = page(server, root, {0, 0}, 1)
      assert %{next: {0, 3}, skip: 2} = page(server, root, {0, 2}, 1)
      assert %{next: {0, 3}} = page(server, root, {0, 0}, 5)
      assert %{next: {0, 6}} = page(server, root, {0, 0}, 6)
      assert %{next: {0, 7}} = page(server, root, {0, 0}, 7)
    end

    test "is cut to the bytes asked for: at a batch when one fits, inside it when none does", ctx do
      %{server: server, root: root} = start(ctx)

      for prefix <- ~w(a b c),
          do: produce(server, for(i <- 1..4, do: prefix <> String.duplicate("x", 100) <> "#{i}"), key: "k")

      assert %{layout: :stored, next: {0, 4}} = page(server, root, {0, 0}, 100, max_bytes: 900)
      {1, page} = counted({:inflated, :budget}, fn -> page(server, root, {0, 4}, 100, max_bytes: 300) end)
      assert %{layout: :positioned, next: {0, 6}, skip: 0} = page
    end

    test "reads on past what one read of the files brings", ctx do
      %{server: server, root: root} = start(ctx)
      for i <- 1..8, do: produce(server, ["#{i}" <> String.duplicate("x", 100_000)], key: "k")

      assert %{layout: :stored, next: {0, 8}} = page(server, root, {0, 0})
    end

    test "of records that carry a TTL, or of a segment of single records, is built by the server", ctx do
      %{server: server, root: root} = start(ctx)
      produce(server, ["a"])
      assert %{layout: :stored} = page(server, root, {0, 0})
      produce(server, ["b"], headers: [{Expiry.ttl_header(), "3600000"}])
      {1, page} = counted({:inflated, :ttl}, fn -> page(server, root, {0, 0}) end)
      assert [{{0, 0}, "a"}, {{0, 1}, "b"}] = Pages.values(page)

      %{server: server, root: root} = start(ctx, segment_format: fn -> :record end)
      produce(server, ["a", "b"])
      {1, page} = counted({:inflated, :record_format}, fn -> page(server, root, {0, 0}) end)
      assert %{layout: :positioned, next: {0, 2}} = page
    end

    test "holds nothing a purge removed, though the batch on disk does", ctx do
      %{server: server, root: root} = start(ctx)
      for values <- [~w(purged_1 purged_2 kept_1 kept_2), ~w(kept_3)], do: produce(server, values)
      {:ok, _moved} = BrokerServer.purge(server, "events", {:position, Position.encode(root, {0, 2})})

      {1, page} = counted({:inflated, :boundary}, fn -> page(server, root, {0, 0}) end)
      assert Enum.map(Pages.values(page), &elem(&1, 1)) == ~w(kept_1 kept_2 kept_3)
      refute page.batches |> Enum.map(&elem(&1, 1)) |> IO.iodata_to_binary() =~ "purged"
    end

    test "of a split's child holds no key of its sibling; a merge takes the halves' batches whole", ctx do
      %{server: server, root: root} = start(ctx)
      values = Enum.map(1..40, &"k#{&1}")
      produce(server, values)
      {:ok, left, right} = BrokerServer.split_range(server, root)
      produce(server, values)
      metadata = BrokerServer.metadata(server)

      for child <- [left, right] do
        range = metadata.ranges[child]
        {1, first} = counted({:inflated, :foreign_keys}, fn -> page(server, child, {0, 0}, 10) end)
        assert first.layout == :positioned
        {read, _layouts} = drain(server, child, {0, 0}, 10)
        mine = Enum.filter(values, &Keyspace.owns?(range, &1))
        assert Enum.map(read, &elem(&1, 1)) == mine ++ mine
      end

      {:ok, merged} = BrokerServer.merge_ranges(server, left, right)
      {read, layouts} = drain(server, merged, {1, 0}, 100)
      assert Enum.sort(Enum.map(read, &elem(&1, 1))) == Enum.sort(values)
      assert layouts == [:stored]
      # A page is of one source, so each record's position names the half it was read from.
      for {{source, _offset}, value} <- read,
          do: assert(Keyspace.owns?(metadata.ranges[Enum.at([root, left, right], source)], value))
    end
  end

  property "from any position, with any limits, a reader gets each record once and in order", ctx do
    check all(
            sizes <- list_of(integer(1..12), min_length: 1, max_length: 8),
            segment_max_bytes <- member_of([1, 500, @mib]),
            max <- integer(1..30),
            max_bytes <- member_of([1, 150, 600, @mib]),
            max_runs: 20
          ) do
      %{server: server, root: root} = start(ctx, segment_max_bytes: segment_max_bytes)
      total = Enum.sum(sizes)
      {batches, []} = Enum.map_reduce(sizes, Enum.map(0..(total - 1), &"v#{&1}"), &Enum.split(&2, &1))
      Enum.each(batches, &produce(server, &1))

      for from <- Enum.uniq([0, div(total, 3), total - 1]) do
        {read, _layouts} = drain(server, root, {0, from}, max, max_bytes: max_bytes)
        assert read == for(offset <- from..(total - 1), do: {{0, offset}, "v#{offset}"})
      end

      stop_quietly(server)
    end
  end

  property "a segment that is gone costs its own records and no other, wherever the reader starts", ctx do
    check all(
            sizes <- list_of(integer(1..6), min_length: 4, max_length: 8),
            gone <- integer(0..100),
            max <- integer(1..15),
            max_bytes <- member_of([1, 600, @mib]),
            max_runs: 20
          ) do
      %{server: server, root: root} = start(ctx, segment_max_bytes: 1)
      total = Enum.sum(sizes)
      {batches, []} = Enum.map_reduce(sizes, Enum.map(0..(total - 1), &"v#{&1}"), &Enum.split(&2, &1))
      Enum.each(batches, &produce(server, &1))
      whole = view(server)

      sealed = for %{length: length} = segment when is_integer(length) <- ReadView.segments(whole, root), do: segment
      %{id: id, start_offset: first, length: length} = Enum.at(sealed, rem(gone, length(sealed)))

      view = %{
        whole
        | segments: Map.update!(whole.segments, root, &Enum.reject(&1, fn segment -> segment.id == id end))
      }

      for from <- Enum.uniq([0, first, first + length - 1, total - 1]) do
        read = drain_view(view, root, {0, from}, max, max_bytes, [])
        kept = Enum.reject(from..(total - 1)//1, &(&1 in first..(first + length - 1)))
        assert read == for(offset <- kept, do: {{0, offset}, "v#{offset}"})
      end

      stop_quietly(server)
    end
  end

  defp drain_view(view, range, position, max, max_bytes, records) do
    {:ok, page, _count} = ConsumeStreams.read_page(view, range, position, max, max_bytes, nil)

    if page.next == position,
      do: records,
      else: drain_view(view, range, page.next, max, max_bytes, records ++ Pages.values(page))
  end

  describe "the window of a stream" do
    defp open(ctx, opts) do
      {:ok, token, position, pid} = BrokerServer.open_consume(ctx.server, ctx.root, :earliest)

      stream = %{
        id: 1,
        corr: 20,
        broker: ctx.server,
        broker_pid: pid,
        topic: "events",
        range_id: ctx.root,
        token: token,
        position: position,
        window: Keyword.fetch!(opts, :window),
        max: Keyword.get(opts, :max, 1_000),
        max_bytes: @mib,
        accept: [:none],
        allowed: fn -> :ok end
      }

      assert_receive {:consume_wake, ^token, _view, _reporter} = wake, 3_000
      ConsumeStreams.new() |> ConsumeStreams.open(stream) |> ConsumeStreams.handle_message(wake) |> pushed()
    end

    # Every page the stream pushes until it has nothing left to do by itself.
    defp pushed({streams, frames}, pages \\ []) do
      pages = pages ++ Enum.map(frames, &decoded/1)

      receive do
        {:consume_continue, 1} = message -> streams |> ConsumeStreams.handle_message(message) |> pushed(pages)
      after
        50 -> {streams, pages}
      end
    end

    defp decoded(frame) do
      {:ok, body, <<>>} = Wire.decode_frame(frame)
      {20, 0, payload} = Wire.decode_response(body)
      {:records, page} = Wire.decode_push(payload)
      page
    end

    defp ack(streams, page), do: streams |> ConsumeStreams.ack(1, page.ack, 0) |> pushed()

    test "smaller than a batch gets the batch whole, and the next only once it acked that one", ctx do
      ctx = start(ctx)
      for prefix <- ~w(a b), do: produce(ctx.server, for(i <- 1..1_000, do: "#{prefix}#{i}"))

      {streams, [first]} = open(ctx, window: 100)
      assert %{layout: :stored, skip: 0, ack: {0, 1_000}} = first
      assert Wire.page_count(first) == 1_000
      assert streams.streams[1].in_flight == 1_000

      # An ack inside the page frees none of it.
      {streams, frames} = ConsumeStreams.ack(streams, 1, {0, 999}, 0)
      assert {streams, []} = pushed({streams, frames})
      assert {_streams, [%{ack: {0, 2_000}}]} = ack(streams, first)
    end

    test "with some credit left waits for enough, without reading the batch again at each ack", ctx do
      ctx = start(ctx)
      for {prefix, count} <- [a: 10, b: 10, c: 50], do: produce(ctx.server, for(i <- 1..count, do: "#{prefix}#{i}"))

      {streams, [first, second]} = open(ctx, window: 55, max: 10)
      assert streams.streams[1].needs == 50
      reads = [{ReplicationServer, :read_batches, 6}]
      test = self()

      calls = CallTrace.calls(reads, fn -> send(test, ack(streams, first)) end)
      assert_received {streams, []}
      assert calls == []

      assert {streams, [%{ack: {0, 70}}]} = ack(streams, second)
      assert streams.streams[1].needs == 0
    end

    test "wider than a page keeps several batches on their way", ctx do
      ctx = start(ctx)
      for batch <- 1..5, do: produce(ctx.server, for(i <- 1..100, do: "#{batch}-#{i}"))

      {streams, pages} = open(ctx, window: 10_000, max: 100)
      assert Enum.map(pages, & &1.ack) == for(batch <- 1..5, do: {0, batch * 100})
      assert streams.streams[1].in_flight == 500
    end

    test "still cuts a page the server builds to the credit", ctx do
      ctx = start(ctx, segment_format: fn -> :record end)
      produce(ctx.server, for(i <- 1..20, do: "v#{i}"))
      assert {_streams, [%{layout: :positioned, ack: {0, 5}}]} = open(ctx, window: 5)
    end
  end
end
