# What serving consumers costs a broker: the release branch (main arms) against this tree (branch arm), each with its
# own server and its own client, since the wire between them may change. Driven by serve_batches_ab.sh, with the paired
# protocol of the other harnesses: arms interleaved by run in a shuffled order, an A-A control, and the verdict rule of
# `support/paired_stats.exs`. Every sample is one fresh broker with empty data directories.
#
# The cases, fixed with their measures before any number existed. All of them carry the same producer, one append of
# 100 json records every 5 ms, open loop: its latency counts from when an append was due.
#
#   hist_*   consumers read sealed history from its start to the end of its last sealed segment, while the producer
#            writes to another topic
#   live_*   consumers read, as it is written, the topic the producer writes to: the producer sets the pace, so only
#            CPU and latency say anything
#   *_record, *_batch   the format of the segments; *_c1, *_c5   how many consumers, each reading everything
#   *_b1, *_b1000   history written in batches of 1 or of 1,000 records instead of 100, the second read with the
#            client's default window of 100 records instead of 10,000
#
# The one that decides is hist_batch_c5, by the records per second its consumers read together and the broker's CPU per
# record. The others are there to find a cost.
#
# What is measured, all "lower is better":
#
#   wall      us for 1,000 records to reach the consumers, all of them together (hist only): records/s, inverted
#   cpu       us of the broker's CPU for 1,000 records delivered, less what the producer alone cost it just before
#   produce   p99 of the producer's appends, in us
#   delivery  p99 from an append's sending to its last record's arrival at a consumer, in us (live only)
#   wire      bytes received for 1,000 records
#   memory    the broker's peak resident memory while the consumers read, in kB
#
# The limits of what it says: one node, so every read is of a local copy; the data is in memory (/dev/shm), so no read
# waits for a disk; the client shares the machine, on CPUs of its own, and `client_busy` tells when it, and not the
# broker, was what held the records back. CPU and memory come from the broker's /proc entries.
#
#   AB_MODE=serve AB_CASE=hist_batch_c5 AB_READY=file mix run --no-start benchmark/serve_batches_ab.exs
#   AB_MODE=sample AB_CASE=hist_batch_c5 AB_READY=file mix run --no-start benchmark/serve_batches_ab.exs
#   AB_MODE=analyze AB_RESULTS=dir AB_OUT=file mix run --no-start benchmark/serve_batches_ab.exs

Code.require_file("support/ab_run.exs", __DIR__)

defmodule ServeBatchesAB do
  alias Malachi.Bench.ABRun
  alias Malachi.Bench.PairedStats
  alias Malachi.BrokerServer
  alias Malachi.Flags
  alias Malachi.Loadtest.Conn
  alias Malachi.Loadtest.Consumer
  alias Malachi.Loadtest.Payload
  alias Malachi.Loadtest.Producer
  alias Malachi.Loadtest.Router
  alias Malachi.Metadata

  @broker Malachi.LogBroker
  @history "ab-history"
  @live "ab-live"
  @host "127.0.0.1"
  @port 4040
  @credentials [host: @host, port: @port, user: "admin", pass: "admin123"]

  @history_case %{
    state: :hist,
    format: :batch,
    consumers: 5,
    batch: 100,
    records: 1_000_000,
    window: 10_000,
    max: 1_000
  }
  @cases %{
    "hist_batch_c5" => @history_case,
    "hist_batch_c1" => %{@history_case | consumers: 1},
    "hist_record_c5" => %{@history_case | format: :record},
    "hist_record_c1" => %{@history_case | format: :record, consumers: 1},
    # Fewer records, which take as long to write one by one, in segments small enough for them to fill one.
    "hist_batch_c5_b1" => Map.put(%{@history_case | batch: 1, records: 100_000}, :segment_bytes, 16 * 1_048_576),
    "hist_batch_c5_b1000" => %{@history_case | batch: 1_000, records: 500_000, window: 100, max: 100},
    "live_batch_c5" => %{@history_case | state: :live},
    "live_batch_c1" => %{@history_case | state: :live, consumers: 1},
    "live_record_c5" => %{@history_case | state: :live, format: :record},
    "live_record_c1" => %{@history_case | state: :live, format: :record, consumers: 1}
  }

  @append_records 100
  @append_every_us 5_000
  @settle_ms 2_000
  @background_ms 3_000
  @live_ms 12_000
  # Appends a sample can send at most: ten minutes of them.
  @max_appends 120_000
  @record_size 256

  # --- the broker ---

  def serve(kase, ready) do
    %{format: format, state: state} = kase = Map.fetch!(@cases, kase)
    if bytes = kase[:segment_bytes], do: Application.put_env(:malachi, :segment_max_bytes, bytes)
    {:ok, _apps} = Application.ensure_all_started(:malachi)
    Logger.configure(level: :error)

    if format == :batch do
      {:ok, plan} = Flags.plan(:enable, "batch_format")
      {:ok, %{state: :on, adoption: :adopted}} = Flags.change(plan, plan.floor, "bench")
    end

    {:ok, _root} = BrokerServer.create_topic(@broker, @live, 4)
    described = if state == :hist, do: write_history(kase), else: %{target: 0, segments: 0}
    File.write!(ready <> ".tmp", Jason.encode!(Map.put(described, :pid, System.pid())))
    File.rename!(ready <> ".tmp", ready)
    Process.sleep(:infinity)
  end

  # Written over many processes, for speed: the order of the batches does not matter, their size does.
  defp write_history(%{batch: batch, records: records, format: format}) do
    {:ok, root} = BrokerServer.create_topic(@broker, @history, 4)
    # Shared, or every append below would start with a copy of the whole pool.
    :persistent_term.put(:ab_history, batches(batch))

    1..div(records, batch)
    |> Task.async_stream(
      fn i ->
        pool = :persistent_term.get(:ab_history)
        {:ok, _} = BrokerServer.produce(@broker, @history, elem(pool, rem(i, tuple_size(pool))))
      end,
      max_concurrency: 64,
      ordered: false,
      timeout: 60_000
    )
    |> Stream.run()

    sealed = for %{state: :sealed} = segment <- segments(root), do: segment
    if sealed == [], do: raise("no segment of the history was sealed")
    ^format = Map.get(hd(sealed), :format, format)
    %{target: sealed |> Enum.map(&(&1.start_offset + &1.length)) |> Enum.max(), segments: length(sealed)}
  end

  defp segments(root), do: @broker |> BrokerServer.metadata() |> Metadata.segments_of_range(root)

  defp batches(size) do
    now = System.system_time(:millisecond)

    :json
    |> Payload.record_batches(Payload.default_seed(), @record_size, size, 1_000, 1, 1)
    |> Tuple.to_list()
    |> Enum.map(fn records -> Enum.map(records, &%{&1 | timestamp: now}) end)
    |> List.to_tuple()
  end

  # --- one sample ---

  def sample(name, ready) do
    kase = Map.fetch!(@cases, name)
    %{"pid" => pid, "target" => target, "segments" => segments} = ready |> File.read!() |> Jason.decode!()
    :persistent_term.put(:ab_pool, batches(@append_records))
    router = router()
    sent = :atomics.new(@max_appends, [])
    read = :atomics.new(kase.consumers, [])

    producer = Task.async(fn -> produce(router, sent) end)
    consumers = for i <- 1..kase.consumers, do: Task.async(fn -> consume(router, kase, {sent, read, i}, target) end)
    for %{pid: consumer} <- consumers, do: receive(do: ({:prepared, ^consumer} -> :ok))
    receive(do: (:producing -> :ok))
    Process.sleep(@settle_ms)

    # What the broker spends on the producer alone, to be told from what its consumers cost.
    alone_cpu = cpu_us(pid)
    alone_from = now_us()
    Process.sleep(@background_ms)
    background = (cpu_us(pid) - alone_cpu) / (now_us() - alone_from)

    go = fn -> for %{pid: consumer} <- consumers, do: send(consumer, :go) end

    # A live consumer first catches up with what the producer wrote until now, outside the measure.
    if kase.state == :live do
      go.()
      Process.sleep(@settle_ms)
    end

    File.write!("/proc/#{pid}/clear_refs", "5")
    before = %{at: now_us(), cpu: cpu_us(pid), client: cpu_us("self"), read: total(read, kase.consumers)}

    if kase.state == :hist do
      go.()
    else
      Process.sleep(@live_ms)
    end

    unless kase.state == :hist, do: for(%{pid: consumer} <- consumers, do: send(consumer, :stop))
    ends = Task.await_many(consumers, 600_000)
    until = if kase.state == :hist, do: ends |> Enum.map(& &1.at) |> Enum.max(), else: now_us()
    cpu = cpu_us(pid) - before.cpu
    client = cpu_us("self") - before.client
    peak = peak_kb(pid)
    elapsed = until - before.at
    records = total(read, kase.consumers) - before.read
    send(producer.pid, :stop)
    appends = for {due, latency} <- Task.await(producer, 60_000), due >= before.at and due < until, do: latency
    if appends == [], do: raise("no append was measured")

    deliveries =
      for %{deliveries: seen} <- ends, {sent_at, latency} <- seen, sent_at >= before.at, do: latency

    ABRun.emit(%{
      records: records,
      seconds: elapsed / 1_000_000,
      sealed_segments: segments,
      records_per_s: records * 1_000_000 / elapsed,
      wall: if(kase.state == :hist, do: elapsed * 1_000 / records),
      cpu: (cpu - background * elapsed) * 1_000 / records,
      cpu_with_producer: cpu * 1_000 / records,
      broker_busy: cpu / elapsed,
      client_busy: client / elapsed,
      produce: appends |> Enum.sort() |> PairedStats.pctl(99),
      produce_p50: appends |> Enum.sort() |> PairedStats.pctl(50),
      delivery: if(deliveries != [], do: deliveries |> Enum.sort() |> PairedStats.pctl(99)),
      delivery_p50: if(deliveries != [], do: deliveries |> Enum.sort() |> PairedStats.pctl(50)),
      wire: (ends |> Enum.map(& &1.bytes) |> Enum.sum()) * 1_000 / total(read, kase.consumers),
      memory: peak
    })
  end

  defp router do
    {:ok, conn} = Conn.connect(@credentials)
    {:ok, conn} = Conn.authenticate(conn, @credentials)
    {:ok, router, conn} = Router.bootstrap(Router.new({@host, @port}), conn)
    Conn.close(conn)
    router
  end

  defp total(read, consumers), do: Enum.sum(for i <- 1..consumers, do: :atomics.get(read, i))

  # Every append is due 5 ms after the one before it, whether or not that one was answered.
  defp produce(router, sent) do
    {:ok, producer} =
      router |> Producer.new(@credentials, max_inflight: 256) |> Producer.prepare(@live, 10_000)

    [parent | _] = Process.get(:"$callers")
    send(parent, :producing)
    produce(producer, sent, 0, now_us(), [])
  end

  defp produce(producer, sent, count, start, acked) do
    due = start + count * @append_every_us
    now = now_us()

    if now >= due do
      pool = :persistent_term.get(:ab_pool)
      entries = for record <- elem(pool, rem(count, tuple_size(pool))), do: {due, record}
      :atomics.put(sent, count + 1, now)
      {producer, events} = Producer.produce(producer, @live, entries, mono_ms())
      produce(producer, sent, count + 1, start, acked(events, acked))
    else
      receive do
        :stop ->
          Producer.close(producer)
          acked

        message ->
          case Producer.handle_message(producer, message, mono_ms()) do
            {:ok, producer, events} -> produce(producer, sent, count, start, acked(events, acked))
            :no -> produce(producer, sent, count, start, acked)
          end
      after
        max(1, div(due - now, 1_000)) -> produce(producer, sent, count, start, acked)
      end
    end
  end

  defp acked(events, acked) do
    now = now_us()

    Enum.reduce(events, acked, fn
      {:acked, entries, _latency}, acked ->
        for({due, _record} <- Enum.take_every(entries, @append_records), do: {due, now - due}) ++ acked

      {:failed, _entries, reason}, _acked ->
        raise("an append failed: #{reason}")
    end)
  end

  defp consume(router, kase, count, target) do
    topic = if kase.state == :hist, do: @history, else: @live
    consumer = Consumer.new(router, @credentials, window: kase.window, max: kase.max, on_refusal: :stop)
    {:ok, consumer} = Consumer.prepare(consumer, topic)
    [parent | _] = Process.get(:"$callers")
    send(parent, {:prepared, self()})
    receive(do: (:go -> :ok))
    {consumer, events} = Consumer.start(consumer, topic, mono_ms())
    target = if kase.state == :hist, do: target, else: :infinity
    read_until(consumer, count, target, seen(events, count, []))
  end

  defp read_until(consumer, {_sent, read, i} = count, target, deliveries) do
    if :atomics.get(read, i) >= target do
      consumed(consumer, deliveries)
    else
      receive do
        :stop ->
          consumed(consumer, deliveries)

        message ->
          case Consumer.handle_message(consumer, message, mono_ms()) do
            {:ok, consumer, events} -> read_until(consumer, count, target, seen(events, count, deliveries, target))
            :no -> read_until(consumer, count, target, deliveries)
          end
      end
    end
  end

  defp consumed(consumer, deliveries) do
    at = now_us()

    octets =
      for {_address, %{conn: %{socket: socket}}} <- consumer.conns, do: elem(:inet.getstat(socket, [:recv_oct]), 1)

    Consumer.close(consumer)
    %{at: at, bytes: octets |> Enum.map(& &1[:recv_oct]) |> Enum.sum(), deliveries: deliveries}
  end

  # The producer's appends reach the live topic in order, so how many records a consumer has read says which appends it
  # has whole, without decoding one.
  defp seen(events, {sent, read, i}, deliveries, target \\ :infinity) do
    now = now_us()

    Enum.reduce(events, deliveries, fn
      {:records, _range, records}, deliveries ->
        after_page = :atomics.add_get(read, i, records)

        if target == :infinity do
          whole = div(after_page - records, @append_records)..(div(after_page, @append_records) - 1)//1
          for(append <- whole, at = :atomics.get(sent, append + 1), do: {at, now - at}) ++ deliveries
        else
          deliveries
        end

      {:failed, _range, reason}, _deliveries ->
        raise("a consumer was refused: #{reason}")
    end)
  end

  defp now_us, do: System.monotonic_time(:microsecond)
  defp mono_ms, do: System.monotonic_time(:millisecond)

  # User and system time of the whole process, in clock ticks of 10 ms: fields 14 and 15, counted after the name, which
  # can hold spaces.
  defp cpu_us(pid) do
    [_name, fields] = "/proc/#{pid}/stat" |> File.read!() |> String.split(") ", parts: 2)
    [user, system] = fields |> String.split(" ") |> Enum.slice(11, 2) |> Enum.map(&String.to_integer/1)
    (user + system) * 10_000
  end

  defp peak_kb(pid) do
    [_line, kb] = Regex.run(~r/^VmHWM:\s+(\d+) kB$/m, File.read!("/proc/#{pid}/status"))
    String.to_integer(kb)
  end

  # --- the verdict ---

  @arms ~w(main_a1 main_a2 branch)a
  @measures ~w(wall cpu produce delivery wire memory)
  @shown ~w(records_per_s broker_busy client_busy cpu_with_producer produce_p50 delivery_p50)
  @min_reps 5

  # The rule of `Malachi.Bench.ABRun.analyze/5` over measures of its own units: a difference counts when it is larger
  # than the one between the two identical arms and its 95% interval leaves zero out.
  def analyze(results, out) do
    cases = for name <- Map.keys(@cases), File.dir?(Path.join(results, name)), do: evaluate(results, name)
    if cases == [], do: raise("no samples under #{results}")
    File.write!(out, Jason.encode_to_iodata!(%{schema: 1, min_reps: @min_reps, cases: cases}, pretty: true))

    regressions = for kase <- cases, m <- kase.measures, m.signal, m.delta_pct > 0, do: "#{kase.case} #{m.measure}"
    short = for %{reps: reps, case: name} <- cases, reps < @min_reps, do: name

    cond do
      short != [] ->
        IO.puts("\nNO VERDICT for #{Enum.join(short, ", ")}: fewer than #{@min_reps} repetitions")
        System.halt(2)

      regressions != [] ->
        IO.puts("\nWORSE than the baseline: #{Enum.join(regressions, ", ")}")
        System.halt(1)

      true ->
        IO.puts("\nnothing worse than the baseline by the fixed rule")
    end
  end

  defp evaluate(results, name) do
    samples = Map.new(@arms, &{&1, load(results, name, &1)})
    [reps] = samples |> Map.values() |> Enum.map(&length/1) |> Enum.uniq()
    IO.puts("\n### #{name} (#{reps} repetitions per arm)\n")
    for line <- shown(samples), do: IO.puts(line)
    IO.puts("\n| measure | baseline | branch | change | 95% interval | A-A | verdict |")
    IO.puts("|---|---|---|---|---|---|---|")

    measures = for measure <- @measures, hd(samples.branch)[measure], do: judge(measure, samples)
    %{case: name, reps: reps, measures: measures, samples: samples}
  end

  defp load(results, name, arm) do
    for path <- Path.wildcard(Path.join([results, name, "[0-9]*-#{arm}.out"])) |> Enum.sort_by(&rep_of/1),
        do: path |> File.read!() |> ABRun.marked()
  end

  defp rep_of(path), do: path |> Path.basename() |> Integer.parse() |> elem(0)

  defp shown(samples) do
    for arm <- @arms do
      medians = for key <- @shown, value = median(samples[arm], key), do: "#{key} #{Float.round(value, 2)}"
      "- #{arm}: #{Enum.join(medians, ", ")}"
    end
  end

  defp median(samples, key) do
    case for(%{^key => value} when is_number(value) <- samples, do: value) do
      [] -> nil
      values -> PairedStats.median(values)
    end
  end

  # The shared rule works on a p50 and a p99 per repetition; a measure here is one number, so it stands for both.
  defp judge(measure, samples) do
    paired =
      Map.new(samples, fn {arm, values} -> {arm, Enum.map(values, &%{p50: &1[measure], p99: &1[measure]})} end)

    v = PairedStats.verdict({measure, :branch, :main_a1}, paired, {:main_a1, :main_a2}).stats.p50
    round = &Float.round(&1 / 1, 1)
    verdict = if v.signal, do: if(v.delta_us < 0, do: "better", else: "WORSE"), else: "no difference shown"

    IO.puts(
      "| #{measure} | #{round.(v.baseline_median_us)} | #{round.(v.treatment_median_us)} | #{v.delta_pct}% | " <>
        "#{round.(v.ci95_low_us)} to #{round.(v.ci95_high_us)} | #{round.(v.control_delta_us)} | #{verdict} |"
    )

    %{
      measure: measure,
      baseline: v.baseline_median_us,
      branch: v.treatment_median_us,
      delta_pct: v.delta_pct,
      ci95: [v.ci95_low_us, v.ci95_high_us],
      control_delta: v.control_delta_us,
      signal: v.signal
    }
  end
end

case System.fetch_env!("AB_MODE") do
  "serve" -> ServeBatchesAB.serve(System.fetch_env!("AB_CASE"), System.fetch_env!("AB_READY"))
  "sample" -> ServeBatchesAB.sample(System.fetch_env!("AB_CASE"), System.fetch_env!("AB_READY"))
  "analyze" -> ServeBatchesAB.analyze(System.fetch_env!("AB_RESULTS"), System.fetch_env!("AB_OUT"))
end
