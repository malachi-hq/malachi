# What a record search costs the node that serves it: produce and consume while searches read at their
# budget, against the same node with nobody searching. Driven by record_scan_ab.sh, with the paired protocol
# of store_error_path_ab.exs: arms interleaved by run in a shuffled order, an A-A control, and the verdict
# rule of `support/paired_stats.exs`. Every sample is one fresh node (`mix run --no-start`, then the
# application) with empty data directories.
#
# The cases, and the limit each was given before any number existed:
#
#   routes        produce, nobody searching: the release branch (main arms) against this    within the A-A
#                 tree (branch arm), so the record routes cost nothing while unused        spread
#   quota         the same with publish quotas on, too high to refuse: every append          the same
#                 charges its user, by each tree's own code
#   scan_record   produce and consume while 4 searches read a 64 MiB topic at their        the 95% interval
#                 budget (branch arm) or nobody does (main arms), record segments          up to 5% slower
#   scan_batch    the same with batch segments                                             the same
#   cold          the same after the node restarted over a topic of 8 ranges with          recorded, no
#                 unequal records and a 16 MiB batch, so the first reads scan cold         limit: p999 and
#                 segments; this tree in every arm                                         the longest stall
#   open          this tree alone: opening a search over a topic of 4000 sealed            recorded, no
#                 segments (the metadata sample and the broker's view), the two reads       limit
#                 of a lag pass over it (the metadata, and the range ends), and what
#                 the console's mirror asks of the broker: all of the metadata, what
#                 changed when nothing did and when a segment opened, against a copy
#   group_lag     produce and consume while the consumer group lag is measured every        the 95% interval
#                 second, 15 times as often as it ships (branch arm), or never (main       up to 5% slower
#                 arms), with 50 groups on a topic of 4000 sealed segments and on the
#                 topic produced to; this tree in every arm
#   console       produce and consume while 8 tabs of the console are open (branch         the 95% interval
#                 arm) or none is (main arms): 8 live streams, and in each the topics,     up to 5% slower,
#                 a topic's segments, the consumer groups with 25 in view and the          flushes included
#                 signals, as often as the screens ask, with `/ready` every second,
#                 over the 4000 segments and 100 groups of group_lag; this tree in
#                 every arm, on one node, so it says nothing of the calls a cluster's
#                 nodes make to each other
#   serving       produce and consume while the header's checks of whether this node       the same
#                 takes reads and writes are read every second, 15 times as often as
#                 they ship (branch arm), or never (main arms), with 200 active
#                 segments led here; this tree in every arm
#   console_X     one part of what the tabs of console ask, alone, to tell which part a      the same, to
#                 cost comes from: streams, lists (topics, segments, groups and            find a cost, not
#                 signals), groups (the standing of those in view) or ready                to pass
#
# AB_SEGMENTS changes the 4000 segments of open, group_lag and console, for how a cost grows with them.
#
# The searches use a key prefix nothing matches, so they read every range from the start and hand out
# nothing: the most a search reads for the least it shows. A produce sample is 32 closed-loop producers over
# TCP in the node's own BEAM, so the numbers are relative, not a ceiling. Every produce sample also carries
# the broker's and its replication server's queue lengths, the broker's memory and its garbage collections,
# the p999 and the longest append, how long the segment flushes took, and what the searches read.
#
#   AB_MODE=sample AB_CASE=scan_record AB_ARM=branch mix run --no-start benchmark/record_scan_ab.exs
#   AB_MODE=analyze AB_RESULTS=dir AB_OUT=file mix run --no-start benchmark/record_scan_ab.exs

Code.require_file("support/ab_run.exs", __DIR__)
Code.require_file("support/tcp_producer.exs", __DIR__)

defmodule RecordScanAB do
  alias Malachi.Bench.ABRun
  alias Malachi.Bench.PairedStats
  alias Malachi.Bench.TcpProducer
  alias Malachi.BrokerServer
  alias Malachi.Cluster.MetadataServer
  alias Malachi.Console.Sampler
  alias Malachi.Console.Samples
  alias Malachi.Flags
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.RecordScan.Query
  alias Malachi.RecordScan.Search

  @broker Malachi.LogBroker
  @topic "ab-produce"
  @scan_topic "ab-scan"
  @searches 4
  @lag_groups 50
  @active_topics 200
  @console_parts ~w(streams lists groups ready)
  @console_cases ["console" | Enum.map(@console_parts, &("console_" <> &1))]
  @produce_cases ~w(routes quota scan_record scan_batch cold group_lag serving) ++ @console_cases
  @tabs 8
  # what the screens ask for while they are open, and how often (assets/src/screens): the lists, the segments of a
  # topic's side sheet, and the standing of the 25 groups in view, which a tab asks for four at a time
  @tab_reads [
    {"/api/v1/topics?page_size=1000", 10_000},
    {"/api/v1/topics/#{@scan_topic}/segments?page_size=1000", 10_000},
    {"/api/v1/groups?page_size=1000", 10_000},
    {"/api/v1/signals", 15_000}
  ]
  @tab_groups for i <- 1..25, do: "/api/v1/groups/ab-group-#{i}?topic=#{@scan_topic}"
  @groups_at_once 4
  @tolerance_pct 5

  # --- samples ---

  def sample("open", _arm) do
    start_node()
    preload_sealed()
    sample_open = for _ <- 1..5, do: timed(fn -> fresh_sample() end)
    view = for _ <- 1..5, do: timed(fn -> {:ok, _view} = BrokerServer.scan_view(@broker, @scan_topic) end)
    {:ok, built} = BrokerServer.scan_view(@broker, @scan_topic)
    commit_groups(@scan_topic)

    lag_views =
      for _ <- 1..5, do: timed(fn -> {:ok, [_view]} = MetadataServer.query(control_plane(), &Metadata.lag_views/1) end)

    range_ends = for _ <- 1..5, do: timed(fn -> BrokerServer.range_ends(@broker) end)
    mirrored = mirror_costs()

    ABRun.emit(%{
      p50: PairedStats.median(view),
      p99: Enum.max(view),
      metadata_sample_us: PairedStats.median(sample_open),
      scan_view_us: PairedStats.median(view),
      view_bytes: :erlang.external_size(built),
      lag_views_us: PairedStats.median(lag_views),
      range_ends_us: PairedStats.median(range_ends),
      mirror: mirrored,
      segments: sealed_segments()
    })
  end

  def sample("group_lag", arm) do
    Application.put_env(:malachi, :group_lag_interval_ms, if(arm == "branch", do: 1_000, else: 3_600_000))
    start_node()
    preload_sealed()
    commit_groups(@scan_topic)
    passes = :counters.new(2, [])

    :telemetry.attach(
      "group-lag-ab",
      [:malachi, :consumer, :group_lag],
      fn _event, seen, _metadata, _config ->
        :counters.add(passes, 1, 1)
        :counters.put(passes, 2, seen.groups)
      end,
      nil
    )

    produce_sample(false, fn ->
      [passes, groups] = for slot <- [1, 2], do: :counters.get(passes, slot)
      # a worker that measured nothing would pass for one that costs nothing
      if arm == "branch" and (passes < 5 or groups < 2 * @lag_groups),
        do: raise("the lag worker ran #{passes} passes over #{groups} groups")

      %{lag_passes: passes, lag_groups: groups}
    end)
  end

  def sample("console" <> part = kase, arm) when kase in @console_cases do
    start_node()
    preload_sealed()
    commit_groups(@scan_topic)

    if arm == "branch" do
      parts = if part == "", do: @console_parts, else: [String.trim_leading(part, "_")]
      seen = open_tabs(parts)
      produce_sample(false, fn -> tabs_seen(seen, parts) end)
    else
      produce_sample(false)
    end
  end

  def sample("cold", arm) do
    start_node()
    preload_cold()
    # every segment is cold again: the first read of each scans its file in the process that appends
    :ok = Application.stop(:malachi)
    start_node()
    produce_sample(arm == "branch")
  end

  def sample(kase, arm) when kase in ~w(scan_record scan_batch) do
    start_node()
    if kase == "scan_batch", do: write_batches()
    preload_scan()
    produce_sample(arm == "branch")
  end

  def sample("routes", _arm) do
    start_node()
    produce_sample(false)
  end

  def sample("quota", _arm) do
    start_node()

    # an append that charged nothing would pass for a charge that costs nothing
    for action <- [:publish, :publish_bytes] do
      %{limit: limit} = Malachi.RateLimiter.action_config(action)

      if limit < 1_000_000_000 or not Application.fetch_env!(:malachi, :rate_limit_enabled),
        do: raise("the #{action} quota is not on")
    end

    produce_sample(false)
  end

  def sample("serving", arm) do
    start_node()

    for i <- 1..@active_topics do
      {:ok, _root} = BrokerServer.create_topic(@broker, "ab-active-#{i}", 4)
      {:ok, _placements} = BrokerServer.produce(@broker, "ab-active-#{i}", [Record.new("v", key: "k")])
    end

    if arm == "branch" do
      times = :counters.new(1, [])
      spawn_link(fn -> check_forever(times) end)

      produce_sample(false, fn ->
        # checks that never ran would pass for checks that cost nothing
        checks = :counters.get(times, 1)
        if checks < 5, do: raise("the checks were read #{checks} times")
        %{checks: checks}
      end)
    else
      produce_sample(false)
    end
  end

  # `extra` is what the case itself adds to the sample, taken once the load is over.
  defp produce_sample(searching?, extra \\ fn -> %{} end) do
    {:ok, root} = BrokerServer.create_topic(@broker, @topic, 4)
    if System.get_env("AB_CASE") in ["group_lag" | @console_cases], do: commit_groups(@topic)
    seconds = env("AB_DUR", 12)
    watcher = watch()
    flushes = watch_flushes()
    scan = if searching?, do: start_searches()
    consumer = start_consumer(root)
    latencies = TcpProducer.run(@topic, seconds)
    consumed = stop(consumer)
    read = if scan, do: stop_searches(scan), else: %{reads: 0, charged_bytes: 0, duration_ms_sum: 0}
    sorted = Enum.sort(latencies)

    latencies
    |> PairedStats.summarize()
    |> Map.merge(%{
      p999: PairedStats.pctl(sorted, 99.9),
      max: List.last(sorted),
      records_per_s: length(latencies) * TcpProducer.batch() / seconds,
      consume: PairedStats.summarize(consumed),
      node: stop_watching(watcher),
      flush: PairedStats.summarize(flushes.()),
      scan: read
    })
    |> Map.merge(extra.())
    |> ABRun.emit()
  end

  # --- the data the searches read ---

  # What the broker takes to answer the console's mirror, against handing over all of its metadata. A second apart, as
  # the console samples, so the metadata was read again from the control plane in between, as on every node.
  defp mirror_costs do
    ask = fn since ->
      Process.sleep(1_100)
      started = System.monotonic_time(:microsecond)
      {version, _changes} = BrokerServer.metadata_changes(@broker, since, 30_000)
      {System.monotonic_time(:microsecond) - started, version}
    end

    {first_us, version} = ask.(nil)

    {unchanged, version} = Enum.map_reduce(1..5, version, fn _, since -> ask.(since) end)

    {opened, _version} =
      Enum.map_reduce(1..5, version, fn i, since ->
        {:ok, _root} = BrokerServer.create_topic(@broker, "ab-mirror-#{i}", 4)
        {:ok, _placements} = BrokerServer.produce(@broker, "ab-mirror-#{i}", [Record.new("v", key: "k")])
        ask.(since)
      end)

    copy = for _ <- 1..5, do: timed(fn -> BrokerServer.metadata(@broker) end)

    %{
      first_us: first_us,
      unchanged_us: PairedStats.median(unchanged),
      segment_opened_us: PairedStats.median(opened),
      copy_us: PairedStats.median(copy)
    }
  end

  defp sealed_segments, do: env("AB_SEGMENTS", 4_000)

  # One range with that many sealed segments that exist in the control plane only.
  defp preload_sealed do
    {:ok, root} = BrokerServer.create_topic(@broker, @scan_topic, 4)

    for command <- seal_commands(root, sealed_segments()) do
      {:ok, :ok} = MetadataServer.command(control_plane(), command, 30_000)
    end
  end

  # Every group at the start of the topic's range, as far behind as it can be.
  defp commit_groups(topic) do
    for i <- 1..@lag_groups,
        do: :ok = BrokerServer.commit_offset(@broker, "ab-group-#{i}", topic, %{{topic, 0} => {0, 0}}, 0)
  end

  # 48 MiB in the root, sealed by a split, then 16 MiB more across its two children: the searches read a
  # sealed segment and two active ones.
  defp preload_scan do
    {:ok, root} = BrokerServer.create_topic(@broker, @scan_topic, 4)
    fill(@scan_topic, 48 * 1024, 1_024)
    {:ok, _left, _right} = BrokerServer.split_range(@broker, root)
    fill(@scan_topic, 16 * 1024, 1_024)
  end

  # 8 ranges (three rounds of splits), records from 100 bytes to 64 KiB, and one batch of 16 MiB.
  defp preload_cold do
    {:ok, _root} = BrokerServer.create_topic(@broker, @scan_topic, 4)
    fill(@scan_topic, 8 * 1024, 100)

    split_all = fn ->
      metadata = BrokerServer.metadata(@broker)

      for %{id: id, state: :active} <- Metadata.ranges_of_topic(metadata, @scan_topic),
          do: {:ok, _, _} = BrokerServer.split_range(@broker, id)
    end

    for size <- [4_096, 65_536, 1_024] do
      split_all.()
      fill(@scan_topic, div(16 * 1024 * 1024, size), size)
    end

    big = for i <- 1..16, do: Record.new(:binary.copy(<<i>>, 1024 * 1024), key: "big-#{i}")
    {:ok, _} = BrokerServer.produce(@broker, @scan_topic, big)
  end

  defp fill(topic, count, size) do
    value = :binary.copy(<<7>>, size)

    1..count
    |> Enum.chunk_every(max(1, div(512 * 1024, size)))
    |> Enum.each(fn chunk ->
      {:ok, _} = BrokerServer.produce(@broker, topic, Enum.map(chunk, &Record.new(value, key: "k#{&1}")))
    end)
  end

  # --- the searches ---

  # Searches in a loop, each by a user of its own (a user may hold two), until they are stopped. What they
  # read comes from the governor's telemetry, which every read reports, with how long it took: the node's
  # pause after a read is four times that, so the durations say why the searches read as much as they did.
  defp start_searches do
    {:ok, counter} = Agent.start_link(fn -> %{reads: 0, charged_bytes: 0, durations: [], refused: %{}} end)
    handler = "record-scan-ab-#{System.unique_integer([:positive])}"

    :telemetry.attach(
      handler,
      [:malachi, :record_scan, :read],
      fn _event, measurements, _meta, _config ->
        Agent.update(counter, fn seen ->
          %{
            seen
            | reads: seen.reads + 1,
              charged_bytes: seen.charged_bytes + measurements.charged_bytes,
              durations: [measurements.duration_ms | seen.durations]
          }
        end)
      end,
      nil
    )

    tasks = for i <- 1..@searches, do: Task.async(fn -> search_forever("ab-user-#{i}", counter) end)
    %{tasks: tasks, counter: counter, handler: handler}
  end

  defp search_forever(user, counter) do
    metadata = BrokerServer.metadata(@broker)
    ranges = Metadata.ranges_of_topic(metadata, @scan_topic)
    segments = Map.new(ranges, &{&1.id, Metadata.segments_of_range(metadata, &1.id)})
    pairs = [{"topic", @scan_topic}, {"seek", "earliest"}, {"key_prefix", "no-key-has-this-prefix"}]
    {:ok, query} = Query.parse(pairs, nil)
    request = %{username: user, check: fn _kind -> :ok end}

    case Search.open(%{query: query, ranges: ranges, segments: segments, request: request}) do
      {:ok, state} ->
        conn = %{Plug.Test.conn(:get, "/") | state: :chunked, adapter: {__MODULE__.Discard, nil}}
        Search.stream(conn, state)

      # a busy node is expected at the budget; every refusal is counted, and a run where the searches
      # read nothing fails rather than passing as a run that cost nothing
      {:error, reason} ->
        Agent.update(counter, fn seen ->
          update_in(seen.refused, &Map.update(&1, inspect(reason), 1, fn n -> n + 1 end))
        end)

        Process.sleep(100)
    end

    search_forever(user, counter)
  end

  defmodule Discard do
    @moduledoc false
    def chunk(payload, _data), do: {:ok, nil, payload}
  end

  defp stop_searches(%{tasks: tasks, counter: counter, handler: handler}) do
    Enum.each(tasks, &Task.shutdown(&1, :brutal_kill))
    :telemetry.detach(handler)
    seen = Agent.get(counter, & &1)

    if seen.reads == 0 do
      raise "the searches read nothing; refused: #{inspect(seen.refused)}"
    end

    durations = Enum.sort(seen.durations)

    seen
    |> Map.take([:reads, :charged_bytes])
    |> Map.merge(%{
      duration_ms_sum: Enum.sum(durations),
      duration_ms_p50: PairedStats.pctl(durations, 50),
      duration_ms_max: List.last(durations),
      refused: seen.refused
    })
  end

  # --- the tabs of the console ---

  # Each tab is a session of its own: a stream it keeps reading and the lists it asks for again, over HTTP as a
  # browser does. One more client asks `/ready`, as an orchestrator does. Only the `parts` named are asked.
  defp open_tabs(parts) do
    {:ok, _apps} = Application.ensure_all_started(:inets)
    :ok = :httpc.set_options(max_sessions: 4 * @tabs)
    :ok = Malachi.Auth.add_user("ab-operator", "ab-operator-pass", [:admin])
    {:ok, seen} = Agent.start_link(fn -> %{events: 0, reads: 0, refused: []} end)

    for _tab <- 1..@tabs do
      {:ok, token} = Malachi.Auth.authenticate("ab-operator", "ab-operator-pass", {127, 0, 0, 1})
      if "streams" in parts, do: spawn_link(fn -> follow_stream(token, seen) end)

      for {path, every} <- @tab_reads,
          "lists" in parts,
          do: spawn_link(fn -> ask_forever([path], token, every, seen) end)

      for lane <- 0..(@groups_at_once - 1), "groups" in parts do
        paths = @tab_groups |> Enum.drop(lane) |> Enum.take_every(@groups_at_once)
        spawn_link(fn -> ask_forever(paths, token, 30_000, seen) end)
      end
    end

    if "ready" in parts, do: spawn_link(fn -> ask_forever(["/ready"], nil, 1_000, seen) end)
    seen
  end

  defp follow_stream(token, seen) do
    {:ok, socket} =
      :gen_tcp.connect({127, 0, 0, 1}, Malachi.Console.Endpoint.port(), [:binary, active: false])

    :ok =
      :gen_tcp.send(socket, [
        "GET /api/v1/stream HTTP/1.1\r\nHost: 127.0.0.1\r\nAccept: text/event-stream\r\n",
        "Authorization: Bearer #{token}\r\n\r\n"
      ])

    {:ok, "HTTP/1.1 200 " <> _rest} = :gen_tcp.recv(socket, 0, 10_000)
    read_events(socket, seen)
  end

  # A stream that ends takes the sample down with it: a tab that lost its stream costs less than one that did not.
  defp read_events(socket, seen) do
    {:ok, data} = :gen_tcp.recv(socket, 0, 60_000)
    events = data |> :binary.matches("\nevent:") |> length()
    Agent.update(seen, &%{&1 | events: &1.events + events})
    read_events(socket, seen)
  end

  # The `paths` one after another, and all of them again after `every`.
  defp ask_forever(paths, token, every, seen) do
    Enum.each(paths, &ask(&1, token, seen))
    Process.sleep(every)
    ask_forever(paths, token, every, seen)
  end

  defp ask(path, token, seen) do
    url = ~c"http://127.0.0.1:#{Malachi.Console.Endpoint.port()}#{path}"
    headers = if token, do: [{~c"authorization", ~c"Bearer #{token}"}], else: []

    {:ok, {{_version, status, _reason}, _headers, _body}} =
      :httpc.request(:get, {url, headers}, [timeout: 30_000], body_format: :binary)

    Agent.update(seen, fn counts ->
      counts = %{counts | reads: counts.reads + 1}
      if status == 200, do: counts, else: %{counts | refused: [{path, status} | counts.refused]}
    end)
  end

  # Tabs that read nothing, or were refused, would pass for tabs that cost nothing.
  defp tabs_seen(seen, parts) do
    %{events: events, reads: reads, refused: refused} = Agent.get(seen, & &1)

    least = %{"lists" => @tabs * length(@tab_reads), "groups" => @tabs * length(@tab_groups), "ready" => 5}
    due = least |> Map.take(parts) |> Map.values() |> Enum.sum()

    if ("streams" in parts and events < @tabs) or reads < due or refused != [],
      do: raise("the tabs saw #{events} events and #{reads} answers, refused: #{inspect(Enum.uniq(refused))}")

    %{tab_events: events, tab_reads: reads}
  end

  # Reads the checks again every second, each time from the node: the sample they are kept in is forgotten first.
  # The node serves all along, so one that fails ends the run.
  defp check_forever(times) do
    :ok = Sampler.clear()
    {:ok, %{value: []}} = Samples.serving()
    :counters.add(times, 1, 1)
    Process.sleep(1_000)
    check_forever(times)
  end

  # How long every segment flush took, in us, from here until the function it answers is called.
  defp watch_flushes do
    {:ok, durations} = Agent.start_link(fn -> [] end)
    handler = "record-scan-ab-flushes"

    :telemetry.attach(
      handler,
      [:malachi, :storage, :flush],
      fn _event, %{duration_us: took}, _meta, _config -> Agent.cast(durations, &[took | &1]) end,
      nil
    )

    fn ->
      :telemetry.detach(handler)
      Agent.get(durations, & &1)
    end
  end

  # --- the consumer ---

  # One reader at the produced topic's tail, timing each page it asks the broker for, in us.
  defp start_consumer(root) do
    Task.async(fn -> consume(root, :start, []) end)
  end

  defp consume(root, cursor, latencies) do
    receive do
      :stop -> latencies
    after
      0 ->
        started = System.monotonic_time(:microsecond)
        {:ok, records, next, _skips} = BrokerServer.read_consume(@broker, root, cursor, 100)
        took = System.monotonic_time(:microsecond) - started
        if records == [], do: Process.sleep(1)
        consume(root, next, [took | latencies])
    end
  end

  defp stop(%Task{pid: pid} = task) do
    send(pid, :stop)
    task |> Task.await(:infinity) |> Enum.drop(200)
  end

  # --- the node ---

  defp start_node do
    Application.put_env(:malachi, :scrub_enabled, false)
    {:ok, _apps} = Application.ensure_all_started(:malachi)
    Logger.configure(level: :error)
  end

  # Segments opened from here on are in batches: the change reaches this node before `Flags.change/4` returns.
  defp write_batches do
    {:ok, plan} = Flags.plan(:enable, "batch_format")
    {:ok, %{state: :on, adoption: :adopted}} = Flags.change(plan, plan.floor, "bench")
  end

  defp control_plane, do: {Application.fetch_env!(:malachi, :log_cluster), node()}

  defp fresh_sample do
    Sampler.clear()
    {:ok, _sample} = Samples.metadata()
  end

  defp seal_commands(root, count) do
    now = System.system_time(:millisecond)

    Enum.flat_map(0..(count - 1), fn i ->
      id = {root, i}

      [
        {:register_segment, root, id, [{Malachi.LogReplication, node()}], i * 100},
        {:seal_segment, id, 100, 10_000, now}
      ]
    end)
  end

  # Twice a second: the broker's and its replication server's queues and the broker's memory; and every
  # garbage collection of the broker with how long it took, from the collector's trace.
  defp watch do
    broker = Process.whereis(@broker)
    replication = BrokerServer.replication_ref(@broker)
    parent = self()

    spawn_link(fn ->
      :erlang.trace(broker, true, [:garbage_collection, :monotonic_timestamp])
      :timer.send_interval(500, :sample)
      seen = %{memory: [], broker_queue: [], replication_queue: [], gcs: 0, gc_us: 0, since: nil}
      watching(parent, broker, replication, seen)
    end)
  end

  defp watching(parent, broker, replication, seen) do
    receive do
      {:trace_ts, ^broker, start, _info, at} when start in [:gc_minor_start, :gc_major_start] ->
        watching(parent, broker, replication, %{seen | since: at})

      {:trace_ts, ^broker, stop, _info, at} when stop in [:gc_minor_end, :gc_major_end] ->
        took = if seen.since, do: System.convert_time_unit(at - seen.since, :native, :microsecond), else: 0
        watching(parent, broker, replication, %{seen | gcs: seen.gcs + 1, gc_us: seen.gc_us + took, since: nil})

      :sample ->
        [memory: memory, message_queue_len: queue] = Process.info(broker, [:memory, :message_queue_len])
        replication_queue = if replication, do: elem(Process.info(replication, :message_queue_len), 1), else: 0

        watching(parent, broker, replication, %{
          seen
          | memory: [memory | seen.memory],
            broker_queue: [queue | seen.broker_queue],
            replication_queue: [replication_queue | seen.replication_queue]
        })

      :stop ->
        send(parent, {:watched, seen})
    end
  end

  # The median of the first and last thirds of each series says whether it grows along the run.
  defp stop_watching(watcher) do
    send(watcher, :stop)
    seen = receive(do: ({:watched, seen} -> seen))

    [:memory, :broker_queue, :replication_queue]
    |> Enum.flat_map(fn key ->
      series = seen |> Map.fetch!(key) |> Enum.reverse()
      third = max(1, div(length(series), 3))

      [
        {"#{key}_first_third", series |> Enum.take(third) |> PairedStats.median()},
        {"#{key}_last_third", series |> Enum.take(-third) |> PairedStats.median()},
        {"#{key}_max", Enum.max(series, fn -> 0 end)}
      ]
    end)
    |> Map.new()
    |> Map.merge(%{"gcs" => seen.gcs, "gc_us" => seen.gc_us})
  end

  defp timed(fun) do
    started = System.monotonic_time(:nanosecond)
    fun.()
    (System.monotonic_time(:nanosecond) - started) / 1_000
  end

  defp env(name, default), do: String.to_integer(System.get_env(name) || "#{default}")

  # --- analysis ---

  def analyze(results, out) do
    ran = results |> File.ls!() |> Enum.filter(&File.dir?(Path.join(results, &1))) |> Enum.sort()
    verdicted = Enum.filter(ran, &(&1 in (@produce_cases -- ["cold"])))

    cases =
      Enum.flat_map(verdicted, fn name ->
        tolerance = if name in ["routes", "quota"], do: nil, else: @tolerance_pct

        [
          {name <> " produce", name, &stats/1, tolerance},
          {name <> " us per 1000 records", name, &per_record/1, tolerance},
          {name <> " consume", name, &consume/1, tolerance}
        ] ++ if(name in @console_cases, do: [{name <> " flush", name, &flush/1, tolerance}], else: [])
      end)

    recorded = Map.new(Enum.filter(ran, &(&1 in @produce_cases)), &{&1, recorded(results, &1)})
    # open has one arm, kept apart from the paired cases by the driver
    open =
      with dir when is_binary(dir) <- System.get_env("AB_OPEN"),
           true <- File.dir?(dir),
           do: recorded(dir),
           else: (_ -> %{})

    IO.puts("per arm, medians: " <> inspect(recorded, pretty: true))
    IO.puts("open: " <> inspect(open, pretty: true))
    ABRun.analyze(results, out, Enum.map(cases, &elem(&1, 0)), cases, %{recorded: recorded, open: open})
  end

  defp stats(output) do
    %{"p50" => p50, "p99" => p99} = ABRun.marked(output)
    %{p50: p50, p99: p99}
  end

  defp per_record(output) do
    cost = 1.0e9 / ABRun.marked(output)["records_per_s"]
    %{p50: cost, p99: cost}
  end

  defp consume(output) do
    %{"p50" => p50, "p99" => p99} = ABRun.marked(output)["consume"]
    %{p50: p50, p99: p99}
  end

  defp flush(output) do
    %{"p50" => p50, "p99" => p99} = ABRun.marked(output)["flush"]
    %{p50: p50, p99: p99}
  end

  # Every number a sample carries besides the verdicted ones, as each arm's median.
  defp recorded(results, name), do: recorded(Path.join(results, name))

  defp recorded(dir) do
    Path.join(dir, "*.out")
    |> Path.wildcard()
    |> Enum.reject(&String.starts_with?(Path.basename(&1), "warm"))
    |> Enum.group_by(&(&1 |> Path.basename(".out") |> String.split("-", parts: 2) |> List.last()))
    |> Map.new(fn {arm, paths} ->
      samples = Enum.map(paths, &(&1 |> File.read!() |> ABRun.marked() |> flatten()))
      keys = samples |> Enum.flat_map(&Map.keys/1) |> Enum.uniq()
      {arm, Map.new(keys, fn key -> {key, samples |> Enum.map(&Map.get(&1, key, 0)) |> PairedStats.median()} end)}
    end)
  end

  defp flatten(map, prefix \\ "") do
    Enum.flat_map(map, fn
      {key, %{} = inner} -> flatten(inner, "#{prefix}#{key}.") |> Map.to_list()
      {key, value} when is_number(value) -> [{"#{prefix}#{key}", value}]
      _other -> []
    end)
    |> Map.new()
  end
end

case System.get_env("AB_MODE") do
  "sample" -> RecordScanAB.sample(System.fetch_env!("AB_CASE"), System.fetch_env!("AB_ARM"))
  "analyze" -> RecordScanAB.analyze(System.fetch_env!("AB_RESULTS"), System.get_env("AB_OUT"))
end
