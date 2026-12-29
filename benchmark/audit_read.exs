# What one node's part of a console audit page costs: `GET /api/v1/audit` asks every node for a page of the
# mutation index of `Malachi.AuditLog` and merges them, so the per-node page is what each node pays every 15 seconds
# while an admin has Access > Audit open. This fills the log with 1,000,000 events, 100,000 of them console
# requests (dry runs and applies, a tenth refused, applies with a linked outcome), then measures:
#
# - the first page at the console's size (50) and at the largest the API accepts (200), unfiltered;
# - a filtered page whose filter matches almost nothing, which walks the whole scan cap (10,000 entries);
# - the bytes of a page as JSON, what the node sends back per poll;
# - the bytes of the two new indexes per entry, from `:ets.info(table, :memory)`.
#
# Malachi runs on Linux only: the numbers that count come from the `audit-read` job of `.github/workflows/benchmark.yml`, dispatched with
# `record_scan_ab: audit_read`.
#
#   AUDIT_BENCH_OUT=/tmp/audit-read.json mix run --no-start benchmark/audit_read.exs

defmodule AuditReadBench do
  alias Malachi.AuditLog
  alias Malachi.Console.{AuditRead, Reads}

  @events 1_000_000
  @requests 100_000
  @reps 200
  @mutations ~w(policies.define policies.delete topics.policy.bind topics.delete flags.pause lockouts.clear)

  def run do
    {:ok, _apps} = Application.ensure_all_started(:logger)
    # Indexes only: dev also prints every event, which would measure the console instead, and info lines.
    Application.put_env(:malachi, :audit_log_output, :ets_only)
    Logger.configure(level: :warning)
    {:ok, _pid} = AuditLog.start_link([])
    stamp_in_order()
    fill()

    pages = [
      measure("first page, 50, no filter", %{"page_size" => "50"}),
      measure("first page, 200, no filter", %{"page_size" => "200"}),
      measure("first page, 50, outcome=failure", %{"page_size" => "50", "outcome" => "failure"}),
      measure("first page, 50, a filter matching nothing (whole scan cap)", %{
        "page_size" => "50",
        "actor" => "nobody-at-all"
      })
    ]

    report = %{
      events: @events,
      requests: @requests,
      reps: @reps,
      otp: System.otp_release(),
      schedulers: System.schedulers_online(),
      pages: pages,
      index_bytes_per_entry: %{
        mutations: bytes_per_entry(:malachi_audit_mutations),
        links: bytes_per_entry(:malachi_audit_links)
      }
    }

    json = Jason.encode!(report, pretty: true)
    IO.puts(json)
    if out = System.get_env("AUDIT_BENCH_OUT"), do: File.write!(out, json)
  end

  # Ten events to a millisecond, newest last, as a busy node writes them.
  defp stamp_in_order do
    counter = :counters.new(1, [])
    base = System.system_time(:millisecond) - div(@events, 10)

    :sys.replace_state(AuditLog, fn state ->
      clock = fn ->
        :ok = :counters.add(counter, 1, 1)
        base + div(:counters.get(counter, 1), 10)
      end

      %{state | clock: clock}
    end)
  end

  # Every tenth event is a console request; the rest are what a node logs all day, sign ins above all.
  defp fill do
    every = div(@events, @requests)

    for i <- 1..@events do
      if rem(i, every) == 0, do: request(div(i, every)), else: other(i)
      if rem(i, 10_000) == 0, do: AuditLog.flush()
    end

    AuditLog.flush()
  end

  # The `n`th request: dry runs and applies alternate, a tenth are refused, and each applied one has an outcome.
  defp request(n) do
    mutation = Enum.at(@mutations, rem(div(n, 2), length(@mutations)))
    context = %{username: "op-#{rem(n, 7)}", ip: "192.0.2.#{rem(n, 250)}"}
    status = if rem(div(n, 2), 10) == 3, do: :failure, else: :success

    if rem(n, 2) == 0 do
      AuditLog.log_event(:mutation_dry_run, context, "#{mutation}.dry_run", status, %{mutation: mutation})
    else
      {:ok, audit_id} =
        AuditLog.log_event_durably(:mutation_requested, context, "#{mutation}.apply", status, %{mutation: mutation})

      if status == :success do
        AuditLog.log_event(:policy_defined, context, "outcome", :success, %{audit_id: audit_id})
      end
    end
  end

  defp other(i),
    do: AuditLog.log_event(:auth_success, %{username: "app-#{rem(i, 20)}", ip: {10, 0, 0, 1}}, "login", :success, %{})

  defp measure(name, params) do
    {:ok, query} = AuditRead.request(params)
    node_query = AuditRead.node_query(query, node())
    answer = Reads.audit(node_query)
    times = for _rep <- 1..@reps, do: elem(:timer.tc(fn -> Reads.audit(node_query) end), 0)
    sorted = Enum.sort(times)

    %{
      name: name,
      rows: length(answer.rows),
      reached_end: answer.frontier == :end,
      p50_us: percentile(sorted, 50),
      p99_us: percentile(sorted, 99),
      max_us: List.last(sorted),
      json_bytes: byte_size(Jason.encode!(answer.rows))
    }
  end

  defp percentile(sorted, p), do: Enum.at(sorted, min(length(sorted) - 1, div(length(sorted) * p, 100)))

  defp bytes_per_entry(table) do
    size = :ets.info(table, :size)
    words = :ets.info(table, :memory)
    if size == 0, do: 0, else: Float.round(words * :erlang.system_info(:wordsize) / size, 1)
  end
end

AuditReadBench.run()
