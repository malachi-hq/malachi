# What does per-message TTL cost, on topics that do not use it and on topics that do?
#
# Every produce now looks for the reserved headers, every consume read asks whether a record expired, every store
# counts the stamps it writes and every recovery counts them again. This times each of those paths on a baseline
# tree from before TTL and on this one, with the paired protocol of the other A/Bs: arms interleaved by run in a
# shuffled order, an A-A control, and the fixed verdict rule of `support/paired_stats.exs`.
#
# The cases without TTL allow no regression at all. The ones that use it do work the baseline does not do, so they are
# allowed up to @ttl_tolerance_pct, fixed before any run: they are here to be reported, not to pass for free.
#
#   produce_plain    appends of @batch records with no headers
#   produce_headers  the same with two headers that are not the reserved ones
#   produce_ttl      the same asking for a one hour lifetime (the baseline only stores the header)
#   read_plain, read_headers  the whole range, paged from the start
#   read_split       a child range's share of the ancestor it split from, no TTL
#   read_live        the whole range, every record stamped and none expired
#   read_expired     the whole range, every record expired: the baseline delivers them all
#   recover_plain, recover_headers  reopening a log whose active file holds every record
#   recover_compressed  the same over zstd batches, which have to be inflated to be asked for stamps (batch only)
#
# Each other case runs in both segment formats. A read latency is one pass over the range's @records records, so a page that
# filters costs what it costs and one that passes a whole segment counts too.
#
# Modes (normally driven by ttl_ab.sh, not by hand):
#   AB_MODE=sample AB_DIR=/scratch             mix run benchmark/ttl_ab.exs
#   AB_MODE=analyze AB_RESULTS=dir AB_OUT=file mix run --no-start benchmark/ttl_ab.exs

Code.require_file("support/ab_run.exs", __DIR__)

defmodule TtlAB do
  alias Malachi.BatchCodec
  alias Malachi.Bench.ABRun
  alias Malachi.Bench.PairedStats
  alias Malachi.BrokerServer
  alias Malachi.Log
  alias Malachi.Log.FrameRun
  alias Malachi.Log.Record

  require Logger

  @formats [:record, :batch]
  @batch 100
  @appends 1_500
  @records 5_000
  @page 100
  @passes 150
  @recoveries 60
  # About five sealed segments and an active one in the range the reads page through.
  @segment_bytes 150_000
  @value String.duplicate("v", 100)
  @ttl_tolerance_pct 100

  @no_ttl ~w(produce_plain produce_headers read_plain read_headers read_split recover_plain recover_headers
             recover_compressed)
  @with_ttl ~w(produce_ttl read_live read_expired)

  @doc "One repetition of every case, printed as a single marked JSON line."
  def sample(directory) do
    # a roll logs a line, which the reads would not pay for and the appends would
    Logger.configure(level: :error)
    File.rm_rf!(directory)

    for {format, name} <- cases(), into: %{} do
      scratch = Path.join(directory, "#{format}-#{name}")
      File.mkdir_p!(scratch)
      latencies = run(name, scratch, format)
      File.rm_rf!(scratch)
      {"#{format}_#{name}", PairedStats.summarize(latencies)}
    end
    |> ABRun.emit()
  end

  defp run("produce_" <> kind, directory, format) do
    {server, _root} = broker(directory, segment_format: fn -> format end)
    records = records(@batch, headers(kind))
    # a tenth more, not timed, so the first appends do not pay for the code they load
    for _ <- 1..div(@appends, 10), do: {:ok, _} = BrokerServer.produce(server, "ttl_ab", records)
    latencies = for _ <- 1..@appends, do: timed(fn -> {:ok, _} = BrokerServer.produce(server, "ttl_ab", records) end)
    GenServer.stop(server)
    latencies
  end

  defp run("read_" <> kind, directory, format) do
    {server, root} = broker(directory, segment_format: fn -> format end, segment_max_bytes: @segment_bytes)

    for _ <- 1..div(@records, @batch),
        do: {:ok, _} = BrokerServer.produce(server, "ttl_ab", records(@batch, headers(kind)))

    range =
      if kind == "split" do
        {:ok, left, _right} = BrokerServer.split_range(server, root)
        left
      else
        root
      end

    Process.sleep(100)
    delivered = drain(server, range, :start, 0)
    check!(kind, delivered)
    for _ <- 1..div(@passes, 10), do: drain(server, range, :start, 0)
    latencies = for _ <- 1..@passes, do: timed(fn -> drain(server, range, :start, 0) end)
    GenServer.stop(server)
    latencies
  end

  defp run("recover_" <> kind, directory, format) do
    {:ok, log} = Log.open(directory, format: format)

    log =
      Enum.reduce(1..div(@records, @batch), log, fn _, log ->
        append(log, kind)
      end)

    {:ok, log} = Log.sync(log)
    :ok = Log.close(log)

    for _ <- 1..@recoveries do
      timed(fn ->
        {:ok, log} = Log.recover(directory, format: format)
        @records = log.next_offset
        :ok = Log.close(log)
      end)
    end
  end

  # As a node stores a batch its producer compressed.
  defp append(log, "compressed") do
    batch = for record <- records(@batch, headers("headers")), do: {record, false}
    frame = batch |> BatchCodec.build(:zstd) |> FrameRun.frame(log.next_offset)
    {:ok, log, _first, _last} = Log.append_frames(log, :batch, [frame])
    log
  end

  defp append(log, kind) do
    {:ok, log, _first, _last} = Log.append(log, records(@batch, headers(kind)))
    log
  end

  defp cases,
    do: for(format <- @formats, name <- @no_ttl ++ @with_ttl, format == :batch or name != "recover_compressed", do: {format, name})

  defp broker(directory, opts) do
    {:ok, server} = BrokerServer.start_link(directory, opts)
    {:ok, root} = BrokerServer.create_topic(server, "ttl_ab", 1)
    {server, root}
  end

  # Reads until a page is empty and its cursor has not moved: an empty page of the branch can be one whose records
  # had all expired.
  defp drain(server, range, cursor, delivered) do
    case BrokerServer.read_consume(server, range, cursor, @page) do
      {:ok, [], ^cursor, _skips} -> delivered
      {:ok, records, next, _skips} -> drain(server, range, next, delivered + length(records))
    end
  end

  # A case that did not read what it is named for must not be timed as if it had.
  defp check!("split", delivered) when delivered > 0 and delivered < @records, do: :ok
  defp check!("expired", delivered) when delivered in [0, @records], do: :ok
  defp check!(kind, @records) when kind in ["plain", "headers", "live"], do: :ok
  defp check!(kind, delivered), do: raise("read_#{kind} delivered #{delivered} of #{@records} records")

  # Distinct keys, so that a split leaves each child a share of them.
  defp records(count, headers),
    do: for(n <- 1..count, do: Record.new(@value, key: "k#{n}", headers: headers, timestamp: 1))

  defp headers(kind) when kind in ["plain", "split"], do: []
  defp headers("headers"), do: [{"source", "api"}, {"trace", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}]
  defp headers(kind) when kind in ["ttl", "live"], do: [{"malachi-ttl-ms", "3600000"}]
  defp headers("expired"), do: [{"malachi-ttl-ms", "1"}]

  defp timed(fun) do
    started = System.monotonic_time(:microsecond)
    fun.()
    System.monotonic_time(:microsecond) - started
  end

  @doc "Reads the samples under `results` and judges them (see `Malachi.Bench.ABRun.analyze/5`)."
  def analyze(results, out) do
    cases =
      for {format, kind} <- cases(), name = "#{format}_#{kind}" do
        {name, "ttl", &parse(&1, name), if(kind in @with_ttl, do: @ttl_tolerance_pct)}
      end

    extra = %{records: @records, batch: @batch, page: @page, passes: @passes, appends: @appends}
    ABRun.analyze(results, out, Enum.map(cases, &elem(&1, 0)), cases, extra)
  end

  defp parse(output, name) do
    %{"p50" => p50, "p99" => p99} = output |> ABRun.marked() |> Map.fetch!(name)
    %{p50: p50, p99: p99}
  end
end

case System.get_env("AB_MODE") do
  "sample" -> TtlAB.sample(System.fetch_env!("AB_DIR"))
  "analyze" -> TtlAB.analyze(System.fetch_env!("AB_RESULTS"), System.get_env("AB_OUT"))
  other -> raise ArgumentError, "AB_MODE must be sample or analyze, got: #{inspect(other)}"
end
