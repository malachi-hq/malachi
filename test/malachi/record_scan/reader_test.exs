defmodule Malachi.RecordScan.ReaderTest do
  # async: false: it reads through the application's broker, which other tests also produce to.
  use ExUnit.Case, async: false

  alias Malachi.Broker
  alias Malachi.BrokerServer
  alias Malachi.DataPlaneRouter
  alias Malachi.Log.Record
  alias Malachi.RecordScan.Governor
  alias Malachi.RecordScan.Item
  alias Malachi.RecordScan.Limits
  alias Malachi.RecordScan.Reader
  alias Malachi.Test.FakeSegmentStore
  alias Malachi.Test.PollingHelper

  setup do
    {:ok, clock} = Agent.start_link(fn -> 0 end)
    governor = :"reader_governor_#{System.unique_integer([:positive])}"

    start_supervised!(
      {Governor, name: governor, limits: Limits.new(readers: 2), clock: fn -> Agent.get(clock, & &1) end}
    )

    %{governor: governor, clock: clock}
  end

  defp topic_with(records) do
    topic = "scan_#{System.unique_integer([:positive])}"
    shard = DataPlaneRouter.shard_for(topic)
    {:ok, _root} = BrokerServer.create_topic(shard, topic, 4)
    if records != [], do: {:ok, _placements} = BrokerServer.produce(shard, topic, records)
    topic
  end

  defp start_reader(ctx, topic, opts \\ []) do
    Reader.start(
      Keyword.merge(
        [owner: self(), topic: topic, user: "u", search_id: make_ref(), governor: ctx.governor],
        opts
      )
    )
  end

  # Moves the test governor's clock past any pause and has it look again.
  defp next_turn(ctx) do
    Agent.update(ctx.clock, &(&1 + 10_000))
    send(Process.whereis(ctx.governor), :grant)
  end

  defp page(reader, seq, position) do
    :ok = Reader.read(reader, seq, position)
    assert_receive {:record_scan_page, ^reader, ^seq, reply}, 5_000
    reply
  end

  defp values(%{items: items}), do: Enum.map(items, & &1.value)

  test "reads a range forwards, filtered by key, and is caught up at its end", ctx do
    records = for i <- 0..4, do: Record.new("v#{i}", key: if(rem(i, 2) == 0, do: "even-#{i}", else: "odd-#{i}"))
    topic = topic_with(records)

    {:ok, reader} = start_reader(ctx, topic)
    assert {:ok, page} = page(reader, 0, %{at: 0, seeking: false})
    assert %{at: 5, status: :caught_up, seeking: false, skips: [], expired: nil, scanned: 5} = page
    assert values(page) == ["v0", "v1", "v2", "v3", "v4"]
    assert page.charged >= 512 * 1024
    assert [%Item{offset: 0, key: "even-0", headers: [], value_size: 2} | _] = page.items

    {:ok, exact} = start_reader(ctx, topic, key: {:exact, "odd-3"})
    next_turn(ctx)
    assert {:ok, %{scanned: 5} = page} = page(exact, 0, %{at: 0, seeking: false})
    assert values(page) == ["v3"]

    Reader.stop(exact)
    {:ok, prefix} = start_reader(ctx, topic, key: {:prefix, "even"})
    next_turn(ctx)
    assert {:ok, page} = page(prefix, 0, %{at: 0, seeking: false})
    assert values(page) == ["v0", "v2", "v4"]
  end

  test "a value above the inline limit is kept by size only", ctx do
    topic = topic_with([Record.new(String.duplicate("x", 100), key: "k"), Record.new("small", key: "k")])
    {:ok, reader} = start_reader(ctx, topic, max_inline_bytes: 10)

    assert {:ok, %{items: [big, small]}} = page(reader, 0, %{at: 0, seeking: false})
    assert %Item{value: nil, value_size: 100} = big
    assert %Item{value: "small", value_size: 5} = small
  end

  test "a message past its TTL is read and charged, not answered, in either direction", ctx do
    ttl = fn ms -> [headers: [{"malachi-ttl-ms", ms}]] end
    records = for {v, ms} <- [{"a", "600000"}, {"b", "1"}, {"c", "1"}], do: Record.new(v, [key: "k"] ++ ttl.(ms))
    topic = topic_with(records)
    Process.sleep(10)

    {:ok, forward} = start_reader(ctx, topic)
    assert {:ok, %{at: 3, status: :caught_up, scanned: 3} = page} = page(forward, 0, %{at: 0, seeking: false})
    assert %{expired: 1} = page
    assert values(page) == ["a"]
    Reader.stop(forward)

    {:ok, backward} = start_reader(ctx, topic, direction: :backward)
    next_turn(ctx)
    assert {:ok, %{at: 0, status: :end} = page} = page(backward, 0, %{at: 3, seeking: false})
    assert values(page) == ["a"]
  end

  test "reads backwards, newest first, to the range's first record", ctx do
    topic = topic_with(for i <- 0..2, do: Record.new("v#{i}", key: "k#{i}"))
    {:ok, reader} = start_reader(ctx, topic, direction: :backward)

    assert {:ok, %{at: 0, status: :end} = page} = page(reader, 0, %{at: 3, seeking: false})
    assert values(page) == ["v2", "v1", "v0"]
  end

  test "reads page after page of a sealed segment whose replies are slices of one read window", ctx do
    # 2000 records of 1 KiB: a page of a few hundred of them shares one 256 KiB buffer of the copy
    value = :binary.copy("x", 1_024)
    topic = topic_with(for i <- 1..2_000, do: Record.new(value, key: "k#{i}"))
    {:ok, _left, _right} = BrokerServer.split_range(DataPlaneRouter.shard_for(topic), {topic, 0})

    {:ok, reader} = start_reader(ctx, topic, key: {:prefix, "no key has this prefix"})
    monitor = Process.monitor(reader)

    at =
      Enum.reduce(1..4, 0, fn _turn, at ->
        next_turn(ctx)
        assert {:ok, %{at: next, items: []}} = page(reader, 0, %{at: at, seeking: false})
        assert next > at
        next
      end)

    assert at > 256, "the reader read past one page of a few hundred records"
    refute_received {:DOWN, ^monitor, :process, ^reader, _reason}
  end

  test "a page is cut at 256 KiB, and the next one starts where it was cut, in either direction", ctx do
    big = :binary.copy("x", 100 * 1024)
    topic = topic_with(for i <- 0..3, do: Record.new(big, key: "k#{i}"))
    offsets = fn page -> Enum.map(page.items, & &1.offset) end

    {:ok, forward} = start_reader(ctx, topic, max_inline_bytes: 1_048_576)
    assert {:ok, %{at: 3, status: :more} = page} = page(forward, 0, %{at: 0, seeking: false})
    assert offsets.(page) == [0, 1, 2]
    next_turn(ctx)
    assert {:ok, %{at: 4, status: :caught_up} = page} = page(forward, 0, %{at: 3, seeking: false})
    assert offsets.(page) == [3]

    Reader.stop(forward)
    {:ok, backward} = start_reader(ctx, topic, direction: :backward, max_inline_bytes: 1_048_576)
    next_turn(ctx)
    assert {:ok, %{at: 1, status: :more} = page} = page(backward, 0, %{at: 4, seeking: false})
    assert offsets.(page) == [3, 2, 1]
    next_turn(ctx)
    assert {:ok, %{at: 0, status: :end} = page} = page(backward, 0, %{at: 1, seeking: false})
    assert offsets.(page) == [0]
  end

  test "a timestamp seek keeps the records from the first at or after its time", ctx do
    now = System.system_time(:millisecond)

    records =
      for {value, at} <- [{"a", now + 10_000}, {"b", now + 20_000}, {"c", now + 30_000}],
          do: Record.new(value, key: value, timestamp: at)

    topic = topic_with(records)
    {:ok, reader} = start_reader(ctx, topic, time: now + 15_000)

    assert {:ok, %{seeking: false, at: 3, scanned: 3} = page} = page(reader, 0, %{at: 0, seeking: true})
    assert values(page) == ["b", "c"]

    # a range no longer seeking keeps every record
    next_turn(ctx)
    assert {:ok, page} = page(reader, 0, %{at: 0, seeking: false})
    assert values(page) == ["a", "b", "c"]
  end

  test "a retired parent ends at its sealed end and its children are read on their own", ctx do
    topic = topic_with(for i <- 0..5, do: Record.new("v#{i}", key: "k#{i}"))
    shard = DataPlaneRouter.shard_for(topic)
    {:ok, {_, left}, {_, right}} = BrokerServer.split_range(shard, {topic, 0})
    {:ok, _placements} = BrokerServer.produce(shard, topic, for(i <- 6..9, do: Record.new("v#{i}", key: "k#{i}")))

    {:ok, reader} = start_reader(ctx, topic)
    assert {:ok, %{status: :end, at: 6} = parent} = page(reader, 0, %{at: 0, seeking: false})
    assert length(parent.items) == 6

    children =
      for seq <- [left, right] do
        next_turn(ctx)
        assert {:ok, %{status: :caught_up} = page} = page(reader, seq, %{at: 0, seeking: false})
        values(page)
      end

    assert children |> List.flatten() |> Enum.sort() == Enum.sort(for i <- 6..9, do: "v#{i}")
  end

  test "pages are read one at a time, in the order asked", ctx do
    topic = topic_with([Record.new("a", key: "a")])
    {:ok, reader} = start_reader(ctx, topic)

    :ok = Reader.read(reader, 0, %{at: 0, seeking: false})
    :ok = Reader.read(reader, 0, %{at: 1, seeking: false})
    assert_receive {:record_scan_page, ^reader, 0, {:ok, %{at: 1, items: [_]}}}, 5_000
    # the test governor's clock stands still: the second waits out the first's pause only when it moves
    next_turn(ctx)
    assert_receive {:record_scan_page, ^reader, 0, {:ok, %{at: 1, items: [], status: :caught_up}}}, 5_000
  end

  test "an unknown range or a read error is sent to the search as an error", ctx do
    topic = topic_with([Record.new("a", key: "a")])
    {:ok, reader} = start_reader(ctx, topic)
    assert {:error, :no_such_range} = page(reader, 99, %{at: 0, seeking: false})
  end

  test "a reader that cannot start says why" do
    {result, _log} = ExUnit.CaptureLog.with_log(fn -> Reader.start(topic: "t") end)
    assert {:error, {%KeyError{key: :owner}, _stacktrace}} = result
  end

  test "is refused without a slot, without the topic, and without a broker", ctx do
    topic = topic_with([])
    {:ok, _first} = start_reader(ctx, topic)
    {:ok, _second} = start_reader(ctx, topic, user: "v")
    assert start_reader(ctx, topic, user: "w") == {:error, :busy}

    governor = :"reader_governor_#{System.unique_integer([:positive])}"
    start_supervised!({Governor, name: governor}, id: :other_governor)

    assert start_reader(ctx, "no_such_#{System.unique_integer([:positive])}", governor: governor) ==
             {:error, :no_such_topic}

    assert start_reader(ctx, topic, governor: governor, broker: :no_broker_here) == {:error, :unavailable}
    assert Governor.in_use(governor).reader == 0
  end

  describe "with a deadline" do
    defp in_ms(ms), do: System.monotonic_time(:millisecond) + ms

    test "nothing is asked of a copy once it has passed", ctx do
      topic = topic_with([Record.new("v", key: "k")])
      {:ok, reader} = start_reader(ctx, topic, kind: :lag, deadline: in_ms(300))
      assert {:ok, %{items: [_]}} = page(reader, 0, %{at: 0, seeking: false})
      Process.sleep(310)
      next_turn(ctx)
      assert {:error, _deadline} = page(reader, 0, %{at: 0, seeking: false})
    end

    test "it starts within it or not at all, and keeps no slot", ctx do
      topic = topic_with([])
      shard = DataPlaneRouter.shard_for(topic)
      :ok = :sys.suspend(shard)
      on_exit(fn -> :sys.resume(shard) end)

      {us, refused} = :timer.tc(fn -> start_reader(ctx, topic, kind: :lag, deadline: in_ms(100)) end)
      assert refused == {:error, :unavailable}
      assert us < 2_000_000
      :sys.resume(shard)
      assert Governor.in_use(ctx.governor).lag == 0

      :ok = :sys.suspend(ctx.governor)
      assert start_reader(ctx, topic, kind: :lag, deadline: in_ms(50)) == {:error, :unavailable}
      :ok = :sys.resume(ctx.governor)
      # the slot it was given after it stopped waiting went back with it
      PollingHelper.wait_until!(fn -> Governor.in_use(ctx.governor).lag == 0 end)
    end
  end

  test "a reader nobody claims in time ends and gives its slot back; a claimed one stays", ctx do
    topic = topic_with([])

    # its caller stopped waiting before it was up, so it is never claimed
    {:ok, unclaimed} = start_reader(ctx, topic, claim_ms: 20)
    monitor = Process.monitor(unclaimed)
    assert_receive {:DOWN, ^monitor, :process, ^unclaimed, :normal}, 1_000

    {:ok, claimed} = start_reader(ctx, topic, claim_ms: 20)
    :ok = Reader.claim(claimed)
    send(claimed, :unclaimed)
    assert :sys.get_state(claimed).claimed
    assert Process.alive?(claimed)
    assert Governor.in_use(ctx.governor).reader == 1
  end

  test "ends with the search that started it, giving its slot back", ctx do
    topic = topic_with([])
    test = self()

    owner =
      spawn(fn ->
        send(test, {:started, start_reader(%{ctx | governor: ctx.governor}, topic, owner: self())})
        receive do: (:stop -> :ok)
      end)

    assert_receive {:started, {:ok, reader}}
    monitor = Process.monitor(reader)
    send(owner, :stop)
    assert_receive {:DOWN, ^monitor, :process, ^reader, :normal}
    assert Governor.in_use(ctx.governor).reader == 0
  end

  test "its status shows neither the key nor the records", ctx do
    topic = topic_with([Record.new("secret-value", key: "secret-key")])
    {:ok, reader} = start_reader(ctx, topic, key: {:exact, "secret-key"})
    {:ok, _page} = page(reader, 0, %{at: 0, seeking: false})

    # a message that is no answer it waits for is ignored
    send(reader, :stray)
    {:status, _pid, _module, [_pdict, _sys, _parent, _debug, misc]} = :sys.get_status(reader)
    refute inspect(misc) =~ "secret"
    assert inspect(misc) =~ topic
  end

  describe "copies" do
    # A copy's replication server, as far as a read goes: it answers `{:read, ...}` from the fake store,
    # after the delay the test sets, and counts what it was asked.
    defmodule Copy do
      use GenServer

      def start_link(store), do: GenServer.start_link(__MODULE__, store)
      def init(store), do: {:ok, %{store: store, data: nil, delay: 0, asked: 0}}

      def handle_call({:setup, data, delay}, _from, state), do: {:reply, :ok, %{state | data: data, delay: delay}}
      def handle_call(:asked, _from, state), do: {:reply, state.asked, state}

      def handle_call({:read, segment_id, offset, max}, from, state) do
        state = %{state | asked: state.asked + 1}
        reply = fn -> FakeSegmentStore.read(state.store, state.data, segment_id, offset, max) end

        if state.delay > 0 do
          Process.send_after(self(), {:answer, from, reply}, state.delay)
          {:noreply, state}
        else
          {:reply, reply.(), state}
        end
      end

      def handle_info({:answer, from, reply}, state) do
        GenServer.reply(from, reply.())
        {:noreply, state}
      end
    end

    # A broker server that hands out one view.
    defmodule ViewServer do
      use GenServer
      def init(view), do: {:ok, view}
      def handle_call({:scan_view, _topic}, _from, view), do: {:reply, {:ok, view}, view}
    end

    # A topic whose one range has a sealed segment of three records on two copies.
    defp sealed_on_two_copies do
      {:ok, store} = FakeSegmentStore.start_link()
      {:ok, a} = Copy.start_link(store)
      {:ok, b} = Copy.start_link(store)

      {:ok, broker} = Broker.open(brokers: [a, b], replication_factor: 2)
      {broker, {:ok, root}} = Broker.create_topic(broker, "copies", 4)

      replicate = fn ref, seg, rs, base, recs, _format ->
        FakeSegmentStore.replicate(store, ref, seg, rs, base, recs)
      end

      {broker, {:ok, _placements}} =
        Broker.produce(broker, "copies", for(i <- 0..2, do: Record.new("v#{i}", key: "k#{i}")), replicate)

      roll = Broker.active_roll(broker, root)
      {:ok, end_offset, bytes} = FakeSegmentStore.seal(store, roll.primary, roll.segment_id, roll.start_offset)
      {broker, :ok} = Broker.record_seal(broker, roll, end_offset, bytes, 1_000)

      {:ok, view} = Broker.scan_view(broker, "copies")
      [%{replica_set: [head, other]}] = view.segments[root]
      {:ok, server} = GenServer.start_link(ViewServer, view)
      %{head: head, other: other, primary: roll.primary, server: server}
    end

    test "a copy that does not answer in time is left for the next, and asked nothing more until it answers", ctx do
      copies = sealed_on_two_copies()
      :ok = GenServer.call(copies.head, {:setup, copies.primary, 1_500})
      :ok = GenServer.call(copies.other, {:setup, copies.primary, 0})

      test = self()
      handler = "reader-test-#{System.unique_integer()}"

      :telemetry.attach(
        handler,
        [:malachi, :record_scan, :read],
        fn _event, measures, _meta, _config -> send(test, {:read, measures}) end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler) end)

      {:ok, reader} = start_reader(ctx, "copies", broker: copies.server)

      assert {:ok, page} = page(reader, 0, %{at: 0, seeking: false})
      assert values(page) == ["v0", "v1", "v2"]
      assert_receive {:read, %{duration_ms: duration}}
      assert duration >= 1_250, "a read that left a copy unanswered pauses the node as long as a read may"

      # the head still owes its answer: the next read goes straight to the other copy
      next_turn(ctx)
      assert {:ok, page} = page(reader, 0, %{at: 1, seeking: false})
      assert values(page) == ["v1", "v2"]
      assert GenServer.call(copies.head, :asked) == 1

      # once the late answer is in, the head is asked again
      PollingHelper.wait_until!(fn -> :gen_server.reqids_size(:sys.get_state(reader).pending) == 0 end)
      :ok = GenServer.call(copies.head, {:setup, copies.primary, 0})
      next_turn(ctx)
      assert {:ok, _page} = page(reader, 0, %{at: 2, seeking: false})
      assert GenServer.call(copies.head, :asked) == 2
    end

    test "a copy is waited for no longer than the reader's deadline", ctx do
      copies = sealed_on_two_copies()
      for copy <- [copies.head, copies.other], do: :ok = GenServer.call(copy, {:setup, copies.primary, 5_000})

      deadline = System.monotonic_time(:millisecond) + 300
      {:ok, reader} = start_reader(ctx, "copies", broker: copies.server, kind: :lag, deadline: deadline)
      assert {:error, _unanswered} = page(reader, 0, %{at: 0, seeking: false})

      late = System.monotonic_time(:millisecond) - deadline
      # the first copy would be waited for a second, 700 ms past the deadline
      assert late < 500, "the read held the node's turn for #{late} ms past its deadline"
      assert GenServer.call(copies.head, :asked) == 1
    end

    test "this node's copy is read first, wherever it stands in the replica set", ctx do
      copies = sealed_on_two_copies()
      :ok = GenServer.call(copies.other, {:setup, copies.primary, 0})

      # the head on a node this one is not connected to: it is moved behind the local copy, and not asked
      # and a copy registered under a name on this node that is not running: asked first, it fails the read
      # over to the next
      remote = {:copy, :nowhere@nohost}
      view = :sys.get_state(copies.server)

      view =
        update_in(
          view.segments,
          &Map.new(&1, fn {id, [segment]} -> {id, [%{segment | replica_set: [remote, :no_copy_here, copies.other]}]} end)
        )

      :sys.replace_state(copies.server, fn _view -> view end)

      {:ok, reader} = start_reader(ctx, "copies", broker: copies.server)

      # the copies on this node come first, in their order, and the remote head last: it is never asked
      # while a local copy answers
      assert [%{replica_set: [:no_copy_here, other, ^remote]}] =
               reader
               |> :sys.get_state()
               |> Map.fetch!(:view)
               |> Map.fetch!(:segments)
               |> Map.values()
               |> List.flatten()

      assert other == copies.other
      assert {:ok, page} = page(reader, 0, %{at: 0, seeking: false})
      assert values(page) == ["v0", "v1", "v2"]
      assert GenServer.call(copies.other, :asked) == 1
    end

    test "a copy that is gone is unreachable", ctx do
      copies = sealed_on_two_copies()
      GenServer.stop(copies.head)
      GenServer.stop(copies.other)

      {:ok, reader} = start_reader(ctx, "copies", broker: copies.server)
      assert {:error, :unreachable} = page(reader, 0, %{at: 0, seeking: false})
    end
  end
end
