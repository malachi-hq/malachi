defmodule Malachi.RecordScan.SearchTest do
  # The search loop with readers of the test's own, over the metadata of a real topic: every page, every
  # failure and every check answer is one the test chose. The route itself is tested through the console
  # endpoint in `Malachi.Console.ApiRecordsTest`.
  #
  # async: false: the topics are the application broker's.
  use ExUnit.Case, async: false

  alias Malachi.Broker.Skip
  alias Malachi.BrokerServer
  alias Malachi.DataPlaneRouter
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.RecordScan.Cursor
  alias Malachi.RecordScan.Governor
  alias Malachi.RecordScan.Item
  alias Malachi.RecordScan.Limits
  alias Malachi.RecordScan.Query
  alias Malachi.RecordScan.Reader
  alias Malachi.RecordScan.Search

  # A reader that answers each read with what the test's script says, and tells the test about it.
  defmodule FakeReader do
    use GenServer

    def start(opts, script, test), do: GenServer.start(__MODULE__, {opts[:owner], script, test})

    @impl true
    def init({owner, script, test}), do: {:ok, %{owner: owner, script: script, test: test}}

    @impl true
    def handle_cast({:read, seq, position}, state) do
      send(state.test, {:read, self(), seq, position})

      for reply <- state.script.(seq, position) do
        case reply do
          {:extra, message} -> send(state.owner, message)
          reply -> send(state.owner, {:record_scan_page, self(), seq, reply})
        end
      end

      {:noreply, state}
    end

    def handle_cast(:close, state) do
      send(state.test, {:closed, self()})
      {:stop, :normal, state}
    end
  end

  # A connection whose chunks go to the test, and that is closed after `open` chunks.
  defmodule ChunkAdapter do
    def chunk(%{test: test, open: open} = payload, data) when open > 0 do
      send(test, {:chunk, IO.iodata_to_binary(data)})
      {:ok, nil, %{payload | open: open - 1}}
    end

    def chunk(_payload, _data), do: {:error, :closed}
  end

  setup do
    governor = :"search_governor_#{System.unique_integer([:positive])}"
    start_supervised!({Governor, name: governor, limits: Limits.defaults()})
    %{governor: governor}
  end

  defp topic_with(count) do
    topic = "search_#{System.unique_integer([:positive])}"
    shard = DataPlaneRouter.shard_for(topic)
    {:ok, _root} = BrokerServer.create_topic(shard, topic, 4)
    records = for i <- 0..(count - 1)//1, do: Record.new("v#{i}", key: "k#{i}")
    if records != [], do: {:ok, _} = BrokerServer.produce(shard, topic, records)
    topic
  end

  defp metadata(topic) do
    metadata = BrokerServer.metadata(DataPlaneRouter.shard_for(topic))
    ranges = Metadata.ranges_of_topic(metadata, topic)
    {ranges, Map.new(ranges, &{&1.id, Metadata.segments_of_range(metadata, &1.id)})}
  end

  defp query(pairs) do
    {:ok, query} = Query.parse(pairs, nil)
    query
  end

  defp item(offset),
    do: %Item{offset: offset, timestamp: 1_000 + offset, key: "k", headers: [], value: "v#{offset}", value_size: 2}

  defp page(items, at, status, opts \\ []) do
    {:ok,
     %{
       items: items,
       at: at,
       seeking: false,
       status: status,
       skips: Keyword.get(opts, :skips, []),
       scanned: length(items),
       charged: Keyword.get(opts, :charged, 0)
     }}
  end

  # Runs one search to its end in a process of its own, and answers what it wrote, how it ended, and what
  # was left in its mailbox.
  defp run(ctx, topic, pairs, script, opts \\ []) do
    test = Keyword.get(opts, :test, self())
    {ranges, segments} = metadata(topic)
    check = Keyword.get(opts, :check, fn _kind -> :ok end)
    open_chunks = Keyword.get(opts, :open, 1_000)

    search_opts =
      [governor: ctx.governor, start_reader: fn _node, reader_opts -> FakeReader.start(reader_opts, script, test) end] ++
        Keyword.take(opts, [:limits, :progress_ms, :revalidate_ms])

    task =
      Task.async(fn ->
        request = %{username: "searcher", check: check}

        case Search.open(
               %{query: query([{"topic", topic} | pairs]), ranges: ranges, segments: segments, request: request},
               search_opts
             ) do
          {:ok, state} ->
            conn = %{
              Plug.Test.conn(:get, "/")
              | state: :chunked,
                adapter: {ChunkAdapter, %{test: test, open: open_chunks}}
            }

            Search.stream(conn, state)
            {:ended, Process.info(self(), :messages)}

          {:error, _reason} = error ->
            error
        end
      end)

    {Task.await(task, 10_000), collect([])}
  end

  defp collect(acc) do
    receive do
      {:chunk, data} -> collect([data | acc])
    after
      0 -> acc |> Enum.reverse() |> Enum.join() |> events()
    end
  end

  defp events(body) do
    for block <- String.split(body, "\n\n", trim: true), not String.starts_with?(block, "retry:") do
      for line <- String.split(block, "\n"), [key, value] = String.split(line, ": ", parts: 2), into: %{} do
        if key == "data", do: {key, Jason.decode!(value)}, else: {key, value}
      end
    end
  end

  defp last(events), do: List.last(events)

  defp ended_with(events, type, reason) do
    assert %{"event" => ^type, "id" => "end", "data" => data} = last(events)
    assert data["reason"] == reason or data["type"] == reason
    data
  end

  test "a range the plan took for active that the reader ends is held at its end, not finished", ctx do
    topic = topic_with(2)
    # planned from metadata where range 0 is active; the reader's newer view has it split and sealed at 2
    script = fn 0, %{at: 0} -> [page([item(0), item(1)], 2, :end)] end
    {{:ended, {:messages, []}}, events} = run(ctx, topic, [{"seek", "earliest"}], script)

    refute Enum.any?(events, &(&1["event"] == "seam"))
    assert %{"matching" => 2, "next" => next} = ended_with(events, "done", "lineage_changed")
    assert {:ok, %{positions: %{0 => %{at: 2}}}} = Cursor.decode(next)
  end

  test "pages become data events, a skip becomes a gap, and the end of the data is exhausted", ctx do
    topic = topic_with(2)

    skip = %Skip{
      range_id: {topic, 0},
      source_range_id: {topic, 0},
      from: 0,
      offsets: 3,
      origin: :cursor,
      source: :self,
      cause: :expired
    }

    # the topic's one range is active: caught up at its end is the end of the data
    script = fn 0, %{at: 0} -> [page([item(3), item(4)], 5, :caught_up, skips: [skip], charged: 10)] end
    {{:ended, {:messages, []}}, events} = run(ctx, topic, [{"seek", "earliest"}], script)

    assert [
             %{"event" => "phase", "data" => %{"ranges" => [0], "seeking" => false}},
             %{"event" => "gap", "data" => %{"reason" => "expired", "dropped" => 3}},
             %{"event" => "data"} = data | _
           ] = events

    assert Enum.map(data["data"]["records"], & &1["value"]["data"]) == ["v3", "v4"]
    assert %{"matching" => 2, "scanned" => 2, "consumed_bytes" => 10} = ended_with(events, "done", "exhausted")
    assert_receive {:closed, _reader}, 1_000
  end

  test "the user's right is checked before each page, and a revocation ends the search", ctx do
    topic = topic_with(1)
    script = fn 0, _position -> raise "nothing is read after a revocation" end
    {{:ended, _}, events} = run(ctx, topic, [{"seek", "earliest"}], script, check: fn :page -> :revoked end)

    assert ended_with(events, "done", "revoked")
    refute_received {:read, _, _, _}
  end

  test "a response inlines at most 32 MiB of values, counted across its data events", ctx do
    topic = topic_with(2)
    # sized as the response sees them: two values of 20 MiB do not both fit in 32 MiB
    large = fn offset -> %{item(offset) | value_size: 20 * 1024 * 1024} end

    # one record a page, so each goes out in a data event of its own
    script = fn
      0, %{at: 0} -> [page([large.(0)], 1, :more)]
      0, %{at: 1} -> [page([large.(1)], 2, :caught_up)]
    end

    {{:ended, _}, events} = run(ctx, topic, [{"seek", "earliest"}], script)

    assert [first, second] = for(%{"event" => "data", "data" => %{"records" => [record]}} <- events, do: record)
    assert %{"too_large" => false, "value" => %{"data" => "v0"}} = first
    assert %{"too_large" => true, "value" => nil, "value_url" => "/api/v1/topics/" <> _} = second
  end

  test "the session and the role are checked again once the revalidation interval has passed", ctx do
    topic = topic_with(1)
    test = self()
    script = fn 0, _position -> raise "nothing is read once the session is gone" end

    check = fn kind ->
      send(test, {:checked, kind})
      if kind == :session, do: :revoked, else: :ok
    end

    # the search opened before the interval passed: the check before its first page is the session's
    {{:ended, _}, events} =
      run(ctx, topic, [{"seek", "earliest"}], script, check: check, revalidate_ms: 0)

    assert_received {:checked, :session}
    refute_received {:checked, :page}
    assert ended_with(events, "done", "revoked")
  end

  test "a store that cannot say whether the user may read ends the search with an error", ctx do
    topic = topic_with(1)

    {{:ended, _}, events} =
      run(ctx, topic, [{"seek", "earliest"}], fn _, _ -> [] end, check: fn _ -> {:error, :unavailable} end)

    assert %{"type" => "errors.auth.unavailable", "next" => next} =
             ended_with(events, "error", "errors.auth.unavailable")

    assert is_binary(next)
  end

  test "a reader that dies ends the search as node_unavailable; another process ending is left alone", ctx do
    topic = topic_with(1)
    test = self()

    script = fn 0, _position ->
      send(test, {:holding, self()})
      []
    end

    task = Task.async(fn -> run(ctx, topic, [{"seek", "earliest"}], script) end)
    assert_receive {:holding, reader}, 5_000
    owner = :sys.get_state(reader).owner

    # a stranger's DOWN and a page from a reader of another search are both ignored
    send(owner, {:DOWN, make_ref(), :process, self(), :normal})
    send(owner, {:record_scan_page, self(), 0, page([item(0)], 1, :end)})
    Process.exit(reader, :kill)

    assert {{:ended, {:messages, left}}, events} = Task.await(task, 10_000)
    assert %{"matching" => 0} = ended_with(events, "done", "node_unavailable")
    # the stranger's DOWN is still there for whoever monitored
    assert [{:DOWN, _ref, :process, _pid, :normal}] = left
  end

  test "a node that stops ends its searches with where to go on from, and its connection still hears of it", ctx do
    topic = topic_with(1)
    test = self()

    script = fn 0, _position ->
      send(test, {:holding, self()})
      []
    end

    task = Task.async(fn -> run(ctx, topic, [{"seek", "earliest"}], script) end)
    assert_receive {:holding, reader}, 5_000
    send(:sys.get_state(reader).owner, {:EXIT, test, :shutdown})

    assert {{:ended, {:messages, left}}, events} = Task.await(task, 1_000)
    assert %{"next" => next} = ended_with(events, "done", "node_unavailable")
    assert is_binary(next)
    assert left == [{:EXIT, test, :shutdown}]
  end

  test "page errors: a copy that did not answer is node_unavailable, other failures an error", ctx do
    for {reply, type, reason} <- [
          {{:error, :timeout}, "done", "node_unavailable"},
          {{:error, :copy_busy}, "done", "node_unavailable"},
          {{:error, :metadata_unavailable}, "error", "errors.records.unavailable"},
          {{:error, :sealed_segment_unreadable}, "error", "errors.records.read_failed"}
        ] do
      topic = topic_with(1)
      {{:ended, _}, events} = run(ctx, topic, [{"seek", "earliest"}], fn 0, _ -> [reply] end)
      ended_with(events, type, reason)
    end
  end

  test "a page a reader sends after the search ended is not left for the next request", ctx do
    topic = topic_with(1)
    late = {:record_scan_page, self(), 0, page([], 0, :end)}
    script = fn 0, _ -> [{:error, :timeout}, {:extra, late}] end

    assert {{:ended, {:messages, []}}, events} = run(ctx, topic, [{"seek", "earliest"}], script)
    ended_with(events, "done", "node_unavailable")
  end

  test "a limit stops the search with a next, and the count it still owes is in every event id", ctx do
    topic = topic_with(3)
    script = fn 0, %{at: 0} -> [page([item(0), item(1), item(2)], 3, :caught_up)] end
    {{:ended, _}, events} = run(ctx, topic, [{"seek", "earliest"}, {"limit", "2"}], script)

    assert [%{"event" => "phase"}, %{"event" => "data", "id" => id} | _] = events
    assert String.ends_with?(id, ".0")
    assert %{"matching" => 2, "next" => next} = ended_with(events, "done", "limit")
    assert is_binary(next)
  end

  test "the request's budget and time stop a search only once it moved", ctx do
    topic = topic_with(4)

    script = fn
      0, %{at: at} when at < 4 ->
        Process.sleep(5)
        [page([item(at)], at + 1, :more, charged: 100)]

      0, %{at: 4} ->
        [page([], 4, :caught_up)]
    end

    {{:ended, _}, events} = run(ctx, topic, [{"seek", "earliest"}], script, limits: Limits.new(request_bytes: 150))
    assert %{"matching" => 2, "consumed_bytes" => 200} = ended_with(events, "done", "scan_budget")

    {{:ended, _}, events} = run(ctx, topic, [{"seek", "earliest"}], script, limits: Limits.new(request_ms: 1))
    assert %{"matching" => matching} = ended_with(events, "done", "time_limit")
    assert matching >= 1
  end

  test "a long read sends progress with the next to resume from", ctx do
    topic = topic_with(1)
    test = self()

    script = fn 0, _ ->
      send(test, {:holding, self()})
      []
    end

    task = Task.async(fn -> run(ctx, topic, [{"seek", "earliest"}], script, progress_ms: 20, test: test) end)
    assert_receive {:holding, reader}, 5_000
    assert_receive {:chunk, "event: progress" <> _ = progress}, 2_000
    assert progress =~ ~s("next")
    send(:sys.get_state(reader).owner, {:record_scan_page, reader, 0, page([], 1, :end)})
    {{:ended, _}, _events} = Task.await(task, 10_000)
  end

  test "a client that goes away ends the search at whatever was being written", ctx do
    skip = fn topic ->
      %Skip{
        range_id: {topic, 0},
        source_range_id: {topic, 0},
        from: 0,
        offsets: 1,
        origin: :cursor,
        source: :self,
        cause: :purged
      }
    end

    # open is how many chunks the client takes: the retry, the phase, two gaps, the data, the end
    for open <- 0..5 do
      topic = topic_with(2)
      script = fn 0, _ -> [page([item(1)], 2, :end, skips: [skip.(topic), skip.(topic)])] end
      assert {{:ended, {:messages, []}}, _events} = run(ctx, topic, [{"seek", "earliest"}], script, open: open)
    end

    # the records before a limit, and the end after them
    for open <- [1, 2, 3] do
      topic = topic_with(3)
      script = fn 0, _ -> [page([item(0), item(1)], 2, :more)] end

      assert {{:ended, {:messages, []}}, _} =
               run(ctx, topic, [{"seek", "earliest"}, {"limit", "2"}], script, open: open)
    end

    # the error event
    for open <- [1, 2, 3, 4] do
      topic = topic_with(2)

      script = fn
        0, %{at: 0} -> [page([item(0)], 1, :more)]
        0, _ -> [{:error, :sealed_segment_unreadable}]
      end

      run(ctx, topic, [{"seek", "earliest"}], script, open: open)
    end

    # progress
    topic = topic_with(1)
    test = self()
    script = fn 0, _ -> send(test, :held) && [] end
    assert {{:ended, _}, _} = run(ctx, topic, [{"seek", "earliest"}], script, open: 1, progress_ms: 0)
    # a seam to a client that went away
    split = topic_with(2)
    {:ok, _l, _r} = BrokerServer.split_range(DataPlaneRouter.shard_for(split), {split, 0})

    script = fn
      0, _ -> [page([item(0)], 2, :end)]
      _seq, _ -> [page([], 0, :caught_up)]
    end

    assert {{:ended, _}, _} = run(ctx, split, [{"seek", "earliest"}], script, open: 2)
  end

  test "a search the audit log cannot record reads nothing and gives its slots back", ctx do
    topic = topic_with(1)
    {ranges, segments} = metadata(topic)
    test = self()
    request = %{username: "unaudited", check: fn _ -> :ok end}
    args = %{query: query([{"topic", topic}]), ranges: ranges, segments: segments, request: request}
    start = fn _node, opts -> FakeReader.start(opts, fn _, _ -> raise "read" end, test) end
    pid = Process.whereis(Malachi.AuditLog)
    true = Process.unregister(Malachi.AuditLog)

    try do
      assert {:error, :audit_unavailable} = Search.open(args, governor: ctx.governor, start_reader: start)
    after
      true = Process.register(pid, Malachi.AuditLog)
    end

    assert_receive {:closed, _reader}, 1_000
    refute_received {:read, _, _, _}
    assert %{search: 0} = Governor.in_use(ctx.governor)
  end

  test "starting a reader on a node: one that is gone, and one whose release has no record search" do
    assert {:error, :node_unavailable} = Search.start_remote(:gone@nowhere, [])
    assert {:error, :unsupported_node} = Search.start_remote(node(), [], Malachi.RecordScan.NoSuchReader)
  end

  test "a reader started on a node is claimed, so it outlives the wait for its claim", ctx do
    topic = topic_with(0)
    opts = [owner: self(), topic: topic, user: "u", search_id: make_ref(), governor: ctx.governor]
    {:ok, reader} = Search.start_remote(node(), opts)
    assert :sys.get_state(reader).claimed
    Reader.close(reader)
  end

  test "a refusal gives back every slot already taken", ctx do
    topic = topic_with(1)
    {ranges, segments} = metadata(topic)
    request = %{username: "refused", check: fn _ -> :ok end}
    args = %{query: query([{"topic", topic}]), ranges: ranges, segments: segments, request: request}

    assert {:error, :unsupported_node} =
             Search.open(args, governor: ctx.governor, start_reader: fn _node, _opts -> {:error, :unsupported_node} end)

    assert %{search: 0} = Governor.in_use(ctx.governor)

    assert {:error, :unknown_range} =
             Search.open(%{args | query: query([{"topic", topic}, {"range", "99"}])}, governor: ctx.governor)
  end

  test "a reader on another node is started there: a node that is gone, and one without the module" do
    topic = topic_with(1)
    {ranges, segments} = metadata(topic)
    request = %{username: "remote", check: fn _ -> :ok end}
    args = %{query: query([{"topic", topic}]), ranges: ranges, segments: segments, request: request}
    governor = :"remote_governor_#{System.unique_integer([:positive])}"
    start_supervised!({Governor, name: governor, limits: Limits.defaults()}, id: governor)

    gone = Enum.map(segments, fn {id, list} -> {id, Enum.map(list, &%{&1 | replica_set: [{:repl, :gone@nowhere}]})} end)
    active = Enum.map(ranges, &%{&1 | state: :active})

    assert {:error, :node_unavailable} =
             Search.open(%{args | ranges: active, segments: Map.new(gone)}, governor: governor)
  end
end
