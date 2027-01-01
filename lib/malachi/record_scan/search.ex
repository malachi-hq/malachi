defmodule Malachi.RecordScan.Search do
  @moduledoc """
  One record search, run in the process of the console request that asked for it: it opens the search
  (`open/2`), then writes its events until it ends (`stream/2`).

  ## Opening

  Everything that can refuse the search does so before the stream opens, and before anything is read: the
  node that received the request takes a search slot from its governor, every node that reads a range of
  the search starts a reader (each takes a reader slot on its own node), and the search is written to the
  audit log, durably. A refusal gives back every slot already taken.

  ## The stream

  The search interleaves its ranges through `Malachi.RecordScan.Merge` and asks the readers for pages as the
  merge needs them. It ends with one `done` event that says why:

    * `exhausted`, nothing is left to read: the only one that means the end of the data;
    * `limit`, the search handed out the records it was asked for;
    * `scan_budget` and `time_limit`, the request read what one request may, or for as long;
    * `revoked`, the user may no longer read the topic;
    * `node_unavailable`, a node that reads a range did not answer;
    * `lineage_changed`, a range the search planned as active had split or merged by the time it was read:
      the search was planned from metadata older than the reader's, so it did not know the ranges that
      continue it. The range stays in the `next` at its end, and resuming plans again and reads on into them.

  Every other stop is an `error` event with a translation key. Both carry the `next` the search resumes
  from, and have the id `end`, so a client that reconnects with it is told the search is over. A search stops
  for its budget or its time only once it moved (see `Malachi.RecordScan.Merge`), so resuming always goes
  further. A client that goes away gets nothing more, and resumes from the last `next` it saw.

  The user's right to read the topic is checked before each page, and the session and role every ten
  seconds. Each time it waits on other ranges than before, a `phase` event names them. Nothing of a search
  is counted as consumption: no group, no commit, no consumer metric.
  """

  alias Malachi.AdminCall
  alias Malachi.AuditLog
  alias Malachi.RecordScan.Cursor
  alias Malachi.RecordScan.Events
  alias Malachi.RecordScan.Governor
  alias Malachi.RecordScan.Limits
  alias Malachi.RecordScan.Merge
  alias Malachi.RecordScan.Nodes
  alias Malachi.RecordScan.Plan
  alias Malachi.RecordScan.Query
  alias Malachi.RecordScan.Reader

  @retry_ms 5_000
  @revalidate_ms 10_000
  @keyed_progress_ms 1_000
  @progress_ms 15_000
  @start_timeout_ms 5_000
  # How long a reader started across nodes waits for its claim: the answer to the start and the claim
  # that follows it, never a read.
  @claim_ms 5_000

  @typedoc """
  What the console tells a search about the request: the user, `credential`, what the audit entries say of the session
  or token they came with, and `check`, which answers whether they may still read the topic (`:page`, before each page,
  or `:session`, the session and the role as well).
  """
  @type request :: %{
          required(:username) => String.t(),
          optional(:credential) => map(),
          required(:check) => (:page | :session -> :ok | :revoked | {:error, :unavailable})
        }

  @doc """
  Opens the search of `query` over its topic's `ranges` and `segments` (by range id), planned as
  `Malachi.RecordScan.Plan` does, for `request`. Options, for a test: `:governor`, `:limits`,
  `:start_reader` (how a reader is started on a node, `Malachi.RecordScan.Reader.start/1` through `:erpc` by
  default), `:progress_ms` (how often a `progress` event is sent) and `:revalidate_ms` (how often the
  session and the role are checked again, every #{@revalidate_ms} ms by default).

  `{:error, reason}` before anything was read: a plan error (`t:Malachi.RecordScan.Plan.error/0`), `:busy` or
  `:user_busy` when a node has no slot, `:unsupported_node` when a node that serves a range runs a release
  without record search, `:node_unavailable`, a reader's own refusal, or `:audit_unavailable`.
  """
  @spec open(map(), keyword()) :: {:ok, map()} | {:error, term()}
  def open(%{query: %Query{} = query, ranges: ranges, segments: segments, request: request}, opts \\ []) do
    governor = Keyword.get(opts, :governor, Governor)
    limits = Keyword.get_lazy(opts, :limits, &Limits.get/0)
    start_reader = Keyword.get(opts, :start_reader, &start_remote/2)
    progress_ms = Keyword.get(opts, :progress_ms, if(query.key, do: @keyed_progress_ms, else: @progress_ms))
    revalidate_ms = Keyword.get(opts, :revalidate_ms, @revalidate_ms)
    search_id = make_ref()

    with {:ok, plan} <- Plan.build(query, ranges, segments),
         :ok <- Governor.admit(governor, :search, request.username, search_id) do
      state = %{
        query: query,
        request: request,
        plan: plan,
        merge: plan.merge,
        governor: governor,
        limits: limits,
        start_reader: start_reader,
        progress_ms: progress_ms,
        revalidate_ms: revalidate_ms,
        search_id: search_id,
        ranges: Map.new(ranges, fn %{id: {_topic, seq}} = range -> {seq, range} end),
        readers: %{},
        monitors: %{},
        reader_of: %{},
        in_flight: MapSet.new(),
        phase: nil,
        started: now(),
        matching: 0,
        scanned: 0,
        charged: 0,
        values_left: Events.response_values(),
        remaining: query.limit,
        moved?: false,
        lineage_changed?: false,
        buffer: [],
        progress_at: now(),
        checked_at: now()
      }

      seqs = Map.keys(Merge.positions(plan.merge)) ++ graph_seqs(plan.merge)
      assignment = Nodes.assign(ranges, segments, Enum.uniq(seqs), node())

      case start_readers(state, assignment) do
        {:ok, state} -> audit_open(state)
        {:error, _reason} = error -> error
      end
    else
      {:error, _reason} = error -> error
    end
  end

  defp graph_seqs(%Merge{parents: parents}), do: Map.keys(parents)

  defp start_readers(state, assignment) do
    Enum.reduce_while(assignment, {:ok, state}, fn {node, seqs}, {:ok, state} ->
      case state.start_reader.(node, reader_opts(state)) do
        {:ok, pid} ->
          state = %{state | monitors: Map.put(state.monitors, Process.monitor(pid), node)}
          reader_of = Map.merge(state.reader_of, Map.new(seqs, &{&1, pid}))
          {:cont, {:ok, %{state | readers: Map.put(state.readers, node, pid), reader_of: reader_of}}}

        {:error, _reason} = error ->
          close(state)
          {:halt, error}
      end
    end)
  end

  defp reader_opts(state) do
    [
      owner: self(),
      topic: state.query.topic,
      user: state.request.username,
      search_id: state.search_id,
      direction: state.plan.direction,
      key: state.query.key,
      slice: state.plan.slice,
      time: state.plan.time,
      max_inline_bytes: state.query.max_inline_bytes,
      kind: :reader
    ]
  end

  @doc false
  # How a reader starts on `node`; `module` is the reader module, another one only in a test of a node
  # whose release has none. The call may give up while the reader is still starting: such a reader is
  # never claimed, and ends on its own with its slot.
  @spec start_remote(node(), keyword(), module()) :: {:ok, pid()} | {:error, term()}
  def start_remote(node, opts, module \\ Reader) do
    opts = Keyword.put_new(opts, :claim_ms, @claim_ms)

    with {:ok, pid} <- :erpc.call(node, module, :start, [opts], @start_timeout_ms) do
      :ok = Reader.claim(pid)
      {:ok, pid}
    end
  catch
    :error, {:exception, :undef, _stacktrace} -> {:error, :unsupported_node}
    :error, {:erpc, _reason} -> {:error, :node_unavailable}
  end

  defp audit_open(state) do
    metadata =
      Map.merge(credential(state), %{
        topic: state.query.topic,
        mode: mode(state),
        range: state.query.range,
        key_filter: key_kind(state.query.key)
      })

    case AdminCall.audit_durably(:records_inspected, state.request.username, "records_search", :ok, metadata) do
      {:ok, _event_id} ->
        {:ok, state}

      {:error, :audit_unavailable} = error ->
        close(state)
        error
    end
  end

  defp credential(state), do: Map.get(state.request, :credential, %{})

  defp mode(state) do
    case {state.query.resume, state.query.seek} do
      {%{}, _seek} -> "resume"
      {nil, {kind, _argument}} -> Atom.to_string(kind)
      {nil, kind} -> Atom.to_string(kind)
    end
  end

  defp key_kind(nil), do: "none"
  defp key_kind({kind, _key}), do: Atom.to_string(kind)

  @doc "Writes the search's events on the chunked response `conn` until it ends, then closes it."
  @spec stream(Plug.Conn.t(), map()) :: Plug.Conn.t()
  def stream(conn, state) do
    {conn, outcome} =
      case Plug.Conn.chunk(conn, Events.retry(@retry_ms)) do
        {:ok, conn} -> step(conn, state)
        {:error, _closed} -> {conn, {:closed, state}}
      end

    finish(outcome)
    conn
  end

  # --- the loop ---

  defp step(conn, state) do
    case Merge.next(state.merge) do
      {:record, seq, item, merge} ->
        state = %{
          state
          | merge: merge,
            moved?: true,
            matching: state.matching + 1,
            buffer: [{seq, item} | state.buffer]
        }

        state = %{state | remaining: state.remaining && state.remaining - 1}
        if state.remaining == 0, do: done(conn, state, :limit), else: step(conn, state)

      {:seam, seq, opened, merge} ->
        # the records before the seam go out first, with the id of the point before it
        seam = fn conn, state ->
          write(conn, %{state | merge: merge, moved?: true}, "seam", %{"range" => seq, "opened" => opened})
        end

        with_written(conn, state, &flush/2, fn conn, state -> with_written(conn, state, seam, &step/2) end)

      :exhausted ->
        done(conn, state, if(state.lineage_changed?, do: :lineage_changed, else: :exhausted))

      {:need, seqs} ->
        with_written(conn, state, &flush/2, &need(&1, &2, seqs))
    end
  end

  defp need(conn, state, seqs) do
    case stop_reason(state) do
      nil -> check_and_read(conn, state, seqs)
      reason -> done(conn, state, reason)
    end
  end

  defp stop_reason(%{moved?: false}), do: nil

  defp stop_reason(state) do
    cond do
      state.charged >= state.limits.request_bytes -> :scan_budget
      now() - state.started >= state.limits.request_ms -> :time_limit
      true -> nil
    end
  end

  defp check_and_read(conn, state, seqs) do
    {kind, state} =
      if now() - state.checked_at >= state.revalidate_ms,
        do: {:session, %{state | checked_at: now()}},
        else: {:page, state}

    case state.request.check.(kind) do
      :ok -> with_written(conn, state, &phase(&1, &2, seqs), &(&1 |> request_pages(&2, seqs) |> await()))
      :revoked -> done(conn, state, :revoked)
      {:error, :unavailable} -> fail(conn, state, "errors.auth.unavailable")
    end
  end

  # What the search reads now, said when it changes: the ranges it waits on, and whether it still looks for
  # where a timestamp search starts in any of them.
  defp phase(conn, state, seqs) do
    reading = Enum.sort(seqs)

    if reading == state.phase do
      {:ok, conn, state}
    else
      seeking = Enum.any?(reading, &Map.fetch!(state.merge.open, &1).seeking)
      write(conn, %{state | phase: reading}, "phase", %{"ranges" => reading, "seeking" => seeking})
    end
  end

  defp request_pages(conn, state, seqs) do
    asked =
      for seq <- seqs, not MapSet.member?(state.in_flight, seq), reduce: state do
        state ->
          :ok = Reader.read(Map.fetch!(state.reader_of, seq), seq, Map.fetch!(state.merge.open, seq))
          %{state | in_flight: MapSet.put(state.in_flight, seq)}
      end

    {conn, asked}
  end

  defp await({conn, state}) do
    monitors = state.monitors

    receive do
      # a page from a reader of an earlier search on the same connection is not this one's
      {:record_scan_page, reader, seq, reply} ->
        if Map.get(state.reader_of, seq) == reader,
          do: page(conn, %{state | in_flight: MapSet.delete(state.in_flight, seq)}, seq, reply),
          else: await({conn, state})

      # only a reader's: the request's process may monitor other things, which are not the search's to take
      {:DOWN, monitor, :process, _pid, _reason} when is_map_key(monitors, monitor) ->
        done(conn, %{state | monitors: Map.delete(monitors, monitor)}, :node_unavailable)

      # This node is stopping: say where to go on from, and leave the message for the connection, which stops on it.
      {:EXIT, _supervisor, :shutdown} = stop ->
        send(self(), stop)
        done(conn, state, :node_unavailable)
    after
      progress_wait(state) ->
        with_written(conn, state, &progress/2, fn conn, state -> await({conn, state}) end)
    end
  end

  defp page(conn, state, seq, {:ok, page}) do
    old = Map.fetch!(state.merge.open, seq)
    position = %{at: page.at, seeking: page.seeking}
    {status, lineage_changed?} = settled(state, seq, page.status)
    merge = Merge.put_page(state.merge, seq, page.items, position, status)

    state = %{
      state
      | merge: merge,
        lineage_changed?: state.lineage_changed? or lineage_changed?,
        moved?: state.moved? or old != position,
        scanned: state.scanned + page.scanned,
        charged: state.charged + page.charged
    }

    range = Map.fetch!(state.ranges, seq)
    gaps = Enum.map(page.skips, &Events.gap(&1, range))
    with_written(conn, state, &write_all(&1, &2, "gap", gaps), &step/2)
  end

  defp page(conn, state, _seq, {:error, reason}) when reason in [:timeout, :unreachable, :copy_busy],
    do: done(conn, state, :node_unavailable)

  defp page(conn, state, _seq, {:error, :metadata_unavailable}), do: fail(conn, state, "errors.records.unavailable")
  defp page(conn, state, _seq, {:error, _reason}), do: fail(conn, state, "errors.records.read_failed")

  # A forward read that ends a range the plan took for active: the reader's view is newer than the plan, and
  # the ranges that continue it are not in the search. Finishing it would end the search as if the data
  # ended there, and drop it from the `next`; it is held at its end instead, for a resume to go on from.
  defp settled(%{plan: %{direction: :forward}, ranges: ranges}, seq, :end) do
    if Map.fetch!(ranges, seq).state == :active, do: {:caught_up, true}, else: {:end, false}
  end

  defp settled(_state, _seq, status), do: {status, false}

  defp progress_wait(state), do: max(0, state.progress_at + state.progress_ms - now())

  # --- writing ---

  # Runs `write`, then `continue` with what it wrote, or ends the search when the client went away.
  defp with_written(conn, state, write, continue) do
    case write.(conn, state) do
      {:ok, conn, state} -> continue.(conn, state)
      {:error, state} -> {conn, {:closed, state}}
    end
  end

  defp flush(conn, %{buffer: []} = state), do: {:ok, conn, state}

  defp flush(conn, state) do
    {records, values_left} =
      state.buffer
      |> Enum.reverse()
      |> Enum.map_reduce(state.values_left, fn {seq, item}, left ->
        {record, used} = Events.record(item, Map.fetch!(state.ranges, seq), left)
        {record, left - used}
      end)

    write(conn, %{state | buffer: [], values_left: values_left}, "data", %{"records" => records})
  end

  defp progress(conn, state) do
    payload = Map.put(totals(state), "next", next(state))
    write(conn, %{state | progress_at: now()}, "progress", payload)
  end

  defp write_all(conn, state, _type, []), do: {:ok, conn, state}

  defp write_all(conn, state, type, [payload | rest]) do
    case write(conn, state, type, payload) do
      {:ok, conn, state} -> write_all(conn, state, type, rest)
      error -> error
    end
  end

  defp write(conn, state, type, payload) do
    case Plug.Conn.chunk(conn, Events.event(type, event_id(state), payload)) do
      {:ok, conn} -> {:ok, conn, state}
      {:error, _closed} -> {:error, state}
    end
  end

  defp event_id(state), do: Cursor.event_id(next(state), state.remaining)

  defp next(state) do
    decoded = %{
      direction: state.plan.direction,
      digest: state.plan.digest,
      time: state.plan.time,
      focus: state.plan.focus,
      positions: Merge.positions(state.merge)
    }

    # the plan refused a search over more ranges than a next can name
    {:ok, next} = Cursor.encode(decoded)
    next
  end

  defp totals(state) do
    %{
      "matching" => state.matching,
      "scanned" => state.scanned,
      "consumed_bytes" => state.charged,
      "elapsed_ms" => now() - state.started
    }
  end

  # --- ending ---

  defp done(conn, state, reason) do
    case flush(conn, state) do
      {:ok, conn, state} ->
        payload = totals(state) |> Map.put("reason", Atom.to_string(reason)) |> Map.put("next", next(state))
        payload = Map.put(payload, "approximate", state.plan.approximate)
        ended(conn, state, "done", payload, reason)

      {:error, state} ->
        {conn, {:closed, state}}
    end
  end

  # Every failure comes while the search waits for a page, with every record before it already written.
  defp fail(conn, %{buffer: []} = state, key),
    do: ended(conn, state, "error", %{"type" => key, "next" => next(state)}, :error)

  defp ended(conn, state, type, payload, reason) do
    case Plug.Conn.chunk(conn, Events.event(type, Cursor.finished_event_id(), payload)) do
      {:ok, conn} -> {conn, {reason, state}}
      {:error, _closed} -> {conn, {:closed, state}}
    end
  end

  defp finish({reason, state}) do
    AuditLog.log_event(
      :records_inspection_ended,
      %{username: state.request.username},
      "records_search",
      :success,
      Map.merge(credential(state), %{
        topic: state.query.topic,
        reason: reason,
        matching: state.matching,
        scanned: state.scanned,
        consumed_bytes: state.charged
      })
    )

    close(state)
  end

  # Gives back what the search held: its readers, its slot, and whatever the readers still send. The
  # request's process can serve another request on the same connection, so nothing of this one may stay.
  defp close(state) do
    Enum.each(Map.keys(state.monitors), &Process.demonitor(&1, [:flush]))
    Enum.each(state.readers, fn {_node, pid} -> Reader.close(pid) end)
    Governor.release(state.governor)
    drain()
  end

  # A page a reader sent before it read the close is not for any later request.
  defp drain do
    receive do
      {:record_scan_page, _reader, _seq, _reply} -> drain()
    after
      0 -> :ok
    end
  end

  defp now, do: System.monotonic_time(:millisecond)
end
