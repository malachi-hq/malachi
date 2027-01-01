# What consumer-aware retention costs: the quota check on every append, the worker behind it, the times a
# commit records, and the sweep. The release branch (baseline tree) against this one, with the paired
# protocol of store_error_path_ab.exs: arms interleaved by run in a shuffled order, an A-A control, and the
# fixed verdict rule of `support/paired_stats.exs`. Driven by consumer_retention_ab.sh.
#
# One sample is one fresh node (`mix run --no-start`, then the application) with empty data directories. The
# cases, and the limit each was given before any number existed:
#
#   off        produce, no policy on any arm                                    within the A-A spread
#   quota      produce; the branch's topic is bound to a policy with a quota    3%, or the A-A spread
#              its group never reaches
#   ballast    the same, with 16000 more sealed segments under the policy; the  5% on p99, or the A-A spread
#              baseline holds the same segments and no policy
#   commit     2000 group commits, one after another                            within the A-A spread
#   sweep      one retention sweep's decision, 100 topics of 1000 sealed        within the A-A spread
#              segments, no policy
#   sweep64    the branch alone: 16000 segments across 16 split topics, 64      1 s
#              listed groups with the pin on
#
# A produce sample is 32 closed-loop producers over TCP, in the node's own BEAM: relative numbers, not a
# ceiling. It also carries the broker process's memory along the run and its garbage collections.
# Read the memory at the end of the run, not its maximum: in `ballast` only the branch binds 17 topics and opens
# 17 groups right before measuring, and the same binds and opens on the baseline raise its maximum as much.
#
#   AB_MODE=sample AB_CASE=quota AB_ARM=branch mix run --no-start benchmark/consumer_retention_ab.exs
#   AB_MODE=analyze AB_RESULTS=dir AB_OUT=file mix run --no-start benchmark/consumer_retention_ab.exs

Code.require_file("support/ab_run.exs", __DIR__)

defmodule ConsumerRetentionAB do
  alias Malachi.Bench.ABRun
  alias Malachi.Bench.PairedStats
  alias Malachi.BrokerServer
  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.Retention
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Wire
  alias Malachi.Wire.Batch

  @broker Malachi.LogBroker
  @topic "ab-produce"
  @group "ab-group"
  @produce_cases ~w(off quota ballast)
  @ballast_topics 16
  @ballast_segments 1_000
  @commits 2_000
  @producers 32
  @batch 10

  def sample("sweep", _arm), do: ABRun.emit(sweep(100, %{}, %{}, 5))
  def sample("sweep64", _arm), do: ABRun.emit(sweep64())

  def sample("commit", _arm) do
    start_node()
    {:ok, root} = BrokerServer.create_topic(@broker, @topic, 4)
    {:ok, epoch} = BrokerServer.open_group(@broker, @group, @topic)
    generation = Bitwise.bsl(epoch, 32)

    latencies =
      for offset <- 1..@commits do
        timed(fn -> :ok = BrokerServer.commit_offset(@broker, @group, @topic, %{root => {0, offset}}, generation) end)
      end

    latencies |> Enum.drop(200) |> PairedStats.summarize() |> ABRun.emit()
  end

  def sample(produce, arm) when produce in @produce_cases do
    start_node()
    {:ok, _root} = BrokerServer.create_topic(@broker, @topic, 4)
    topics = if produce == "ballast", do: [@topic | ballast()], else: [@topic]
    if arm == "branch" and produce != "off", do: quota(topics)
    watcher = watch_broker()

    seconds = env("AB_DUR", 12)
    latencies = produce(seconds)

    latencies
    |> PairedStats.summarize()
    |> Map.merge(%{
      records_per_s: length(latencies) * @batch / seconds,
      broker: stop_watching(watcher),
      measured_topics: measured_topics()
    })
    |> ABRun.emit()
  end

  # --- the producers ---

  # @producers connections, each one stream on the topic's one range, each sending its next append once the
  # last is acknowledged. Their own client rather than the in-tree generator, whose histogram buckets are 9%
  # wide: the limits here are 3% and 5%. Answers the latency of every append sent after the warmup, in us.
  defp produce(seconds) do
    values = for i <- 1..@batch, do: {Record.new(:binary.copy(<<i>>, 256), key: "k#{i}"), false}
    batch = Batch.encode(values, :none)
    # one at a time: the first open places the range's segment, which is a new version of the routes
    streams = for _ <- 1..@producers, socket = connect(), do: {socket, open_stream(socket, routes_version())}

    producers =
      for {socket, id} <- streams do
        Task.async(fn ->
          receive(do: (:go -> :ok))
          from = now_us() + 3_000_000
          append(socket, id, 0, batch, from, from + seconds * 1_000_000, [])
        end)
      end

    Process.sleep(1_000)
    for %{pid: pid} <- producers, do: send(pid, :go)
    producers |> Task.await_many(:infinity) |> Enum.concat()
  end

  defp append(socket, id, sequence, batch, from, until, latencies) do
    started = now_us()

    if started >= until do
      latencies
    else
      frame = Wire.encode_append_req(id, sequence, batch)
      :ok = :gen_tcp.send(socket, Wire.encode_request(Wire.append_key(), 2, IO.iodata_to_binary(frame)))
      # anything but this append's acknowledgement (a refusal, a move) ends the run: no sample has errors
      {:append_ack, %{errors: [], acked_sequence: acked}} = socket |> answer() |> Wire.decode_push()
      true = acked == sequence + 1
      latencies = if started >= from, do: [now_us() - started | latencies], else: latencies
      append(socket, id, sequence + 1, batch, from, until, latencies)
    end
  end

  defp connect do
    {:ok, socket} = :gen_tcp.connect(~c"127.0.0.1", 4040, [:binary, packet: :raw, active: false, nodelay: true])
    _token = request(socket, Wire.auth_key(), Wire.encode_auth_req("admin", "admin123"))
    socket
  end

  defp routes_version do
    connect()
    |> request(Wire.topic_routes_key(), Wire.encode_topic_routes_req(@topic))
    |> Wire.decode_topic_routes_resp()
    |> Map.fetch!(:version)
  end

  defp open_stream(socket, version) do
    req = %{
      topic: @topic,
      range: 0,
      routes_version: version,
      codec: :none,
      window_appends: 4,
      window_bytes: 1_048_576,
      producer_id: nil,
      label: nil
    }

    payload = request(socket, Wire.open_stream_key(), Wire.encode_open_stream_req(req))
    Wire.decode_open_stream_resp(payload).stream_id
  end

  defp request(socket, key, payload) do
    :ok = :gen_tcp.send(socket, Wire.encode_request(key, 1, payload))
    answer(socket)
  end

  defp answer(socket) do
    {:ok, <<size::32>>} = :gen_tcp.recv(socket, 4)
    {:ok, body} = :gen_tcp.recv(socket, size)
    {_corr, 0, payload} = Wire.decode_response(body)
    payload
  end

  defp now_us, do: System.monotonic_time(:microsecond)

  # --- the node ---

  defp start_node do
    Application.put_env(:malachi, :scrub_enabled, false)
    {:ok, _apps} = Application.ensure_all_started(:malachi)
    Logger.configure(level: :error)
  end

  defp control_plane, do: {Application.fetch_env!(:malachi, :log_cluster), node()}

  # Sealed segments that exist in the control plane alone, which is all the quota and the sweep read.
  defp ballast do
    1..@ballast_topics
    |> Task.async_stream(
      fn i ->
        topic = "ballast-#{i}"
        {:ok, root} = BrokerServer.create_topic(@broker, topic, 4)

        for command <- seal_commands(root, @ballast_segments) do
          {:ok, :ok} = MetadataServer.command(control_plane(), command, 30_000)
        end

        topic
      end,
      timeout: :infinity,
      max_concurrency: @ballast_topics
    )
    |> Enum.map(fn {:ok, topic} -> topic end)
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

  # A quota no run reaches, whose group is known on every topic and has read nothing of any of them, so every
  # pass adds up every sealed segment. Built at run time: the baseline tree has no such fields.
  defp quota(topics) do
    policy = %{
      consumer_groups: [@group],
      backlog_max_bytes: 1_000_000_000_000,
      retention: %{max_pin_age_ms: 3_600_000, max_pin_bytes: 1_000_000_000_000}
    }

    :ok = Malachi.Policies.define("ab", policy, "bench")

    for topic <- topics do
      :ok = Malachi.Policies.bind(topic, "ab", "bench")
      {:ok, _epoch} = BrokerServer.open_group(@broker, @group, topic)
    end
  end

  # How many topics this node's quota worker measures, so a sample says the worker had work to do.
  defp measured_topics do
    worker = Malachi.Retention.BacklogQuota

    if Process.whereis(worker), do: map_size(GenServer.call(worker, :run_now)), else: 0
  end

  # --- the broker process ---

  # Its memory twice a second, and every garbage collection with how long it took, from the collector's trace.
  defp watch_broker do
    broker = Process.whereis(@broker)
    parent = self()

    spawn_link(fn ->
      :erlang.trace(broker, true, [:garbage_collection, :monotonic_timestamp])
      :timer.send_interval(500, :memory)
      watch(parent, broker, %{memory: [], gcs: 0, gc_us: 0, since: nil})
    end)
  end

  defp watch(parent, broker, seen) do
    receive do
      {:trace_ts, ^broker, start, _info, at} when start in [:gc_minor_start, :gc_major_start] ->
        watch(parent, broker, %{seen | since: at})

      {:trace_ts, ^broker, stop, _info, at} when stop in [:gc_minor_end, :gc_major_end] ->
        took = if seen.since, do: System.convert_time_unit(at - seen.since, :native, :microsecond), else: 0
        watch(parent, broker, %{seen | gcs: seen.gcs + 1, gc_us: seen.gc_us + took, since: nil})

      :memory ->
        watch(parent, broker, %{seen | memory: [elem(Process.info(broker, :memory), 1) | seen.memory]})

      :stop ->
        send(parent, {:watched, %{seen | memory: Enum.reverse(seen.memory)}})
    end
  end

  # The median of the first and last thirds says whether it grows along the run.
  defp stop_watching(watcher) do
    send(watcher, :stop)
    %{memory: memory, gcs: gcs, gc_us: gc_us} = receive(do: ({:watched, seen} -> seen))
    third = max(1, div(length(memory), 3))

    %{
      memory_first_third: memory |> Enum.take(third) |> PairedStats.median(),
      memory_last_third: memory |> Enum.take(-third) |> PairedStats.median(),
      memory_max: Enum.max(memory),
      gcs: gcs,
      gc_us: gc_us
    }
  end

  # --- the sweep, pure ---

  defp sweep(topics, global, policies, times) do
    metadata = Enum.reduce(1..topics, Metadata.new(), fn i, state -> sealed_topic(state, "t#{i}", 1_000) end)
    time_plan(metadata, Map.merge(%{max_age_ms: 500}, global), policies, times)
  end

  defp sealed_topic(state, topic, count) do
    {state, {:ok, root}} = Metadata.apply(state, {:create_topic, topic, 4})
    seal(state, root, count)
  end

  defp seal(state, range, count) do
    Enum.reduce(0..(count - 1), state, fn i, state ->
      {state, :ok} = Metadata.apply(state, {:register_segment, range, {range, i}, [:b1], i * 10})
      {state, :ok} = Metadata.apply(state, {:seal_segment, {range, i}, 10, 100, i})
      state
    end)
  end

  defp time_plan(metadata, global, policies, times) do
    for(_ <- 1..times, do: timed(fn -> Retention.plan(metadata, 10_000, global, policies) end))
    |> PairedStats.summarize()
  end

  # 16 topics of 1000 segments, each split twice (the root, then one of its children), and 64 groups that each
  # committed at a different place in the other child's history and nowhere else.
  defp sweep64 do
    groups = for i <- 1..64, do: "g#{i}"

    metadata =
      Enum.reduce(1..16, Metadata.new(), fn t, state ->
        topic = "t#{t}"
        {state, {:ok, _root}} = Metadata.apply(state, {:create_topic, topic, 4})
        state = split_tree(state, topic)
        {state, :ok} = Metadata.apply(state, {:bind_topic_policy, topic, "pin"})

        Enum.reduce(Enum.with_index(groups), state, fn {group, i}, state ->
          {state, {:ok, epoch}} = Metadata.apply(state, {:open_group, group, topic}, 1)
          offsets = %{{topic, 1} => {rem(i, 2), i * 10}}
          commit = {:commit_offset, group, topic, offsets, Bitwise.bsl(epoch, 32)}
          {state, :ok} = Metadata.apply(state, commit, 2)
          state
        end)
      end)

    segments = map_size(metadata.segments)
    retention = %{max_age_ms: 0, max_pin_age_ms: 3_600_000, max_pin_bytes: 1_000_000_000}
    policies = %{"pin" => %{consumer_groups: groups, retention: retention}}
    metadata |> time_plan(%{}, policies, 5) |> Map.put(:segments, segments)
  end

  # The root is sealed before it splits, since a split range takes no segment.
  defp split_tree(state, topic) do
    root = {topic, 0}
    state = seal(state, root, 250)
    {state, {:ok, _, _}} = Metadata.apply(state, {:split_range, root})
    state = seal(state, {topic, 2}, 250)
    {state, {:ok, _, _}} = Metadata.apply(state, {:split_range, {topic, 2}})
    state |> seal({topic, 1}, 250) |> seal({topic, 3}, 125) |> seal({topic, 4}, 125)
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
    latency = for name <- ran, do: {name, name, &stats/1}
    throughput = for name <- ran, name in @produce_cases, do: {name <> " us per 1000 records", name, &per_record/1}
    extra = %{broker: Map.new(Enum.filter(ran, &(&1 in @produce_cases)), &{&1, broker(results, &1)})}
    IO.inspect(extra.broker, label: "broker process, medians per arm", pretty: true)
    ABRun.analyze(results, out, Enum.map(latency ++ throughput, &elem(&1, 0)), latency ++ throughput, extra)
  end

  defp stats(output) do
    %{"p50" => p50, "p99" => p99} = ABRun.marked(output)
    %{p50: p50, p99: p99}
  end

  defp per_record(output) do
    cost = 1.0e9 / ABRun.marked(output)["records_per_s"]
    %{p50: cost, p99: cost}
  end

  defp broker(results, name) do
    Path.join([results, name, "*.out"])
    |> Path.wildcard()
    |> Enum.reject(&String.starts_with?(Path.basename(&1), "warm"))
    |> Enum.group_by(&(&1 |> Path.basename(".out") |> String.split("-", parts: 2) |> List.last()))
    |> Map.new(fn {arm, paths} ->
      samples = Enum.map(paths, &(&1 |> File.read!() |> ABRun.marked()))
      keys = ~w(memory_first_third memory_last_third memory_max gcs gc_us)
      of = fn read -> samples |> Enum.map(read) |> PairedStats.median() end

      {arm,
       keys
       |> Map.new(fn key -> {key, of.(& &1["broker"][key])} end)
       |> Map.merge(%{"records_per_s" => of.(& &1["records_per_s"]), "measured_topics" => of.(& &1["measured_topics"])})}
    end)
  end
end

case System.get_env("AB_MODE") do
  "sample" -> ConsumerRetentionAB.sample(System.fetch_env!("AB_CASE"), System.fetch_env!("AB_ARM"))
  "analyze" -> ConsumerRetentionAB.analyze(System.fetch_env!("AB_RESULTS"), System.get_env("AB_OUT"))
end
