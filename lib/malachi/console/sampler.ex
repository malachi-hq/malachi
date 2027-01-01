defmodule Malachi.Console.Sampler do
  @moduledoc """
  Where the console's reads of costly or hot state are taken, so their cost does not grow with the number
  of operators watching.

  Some reads the console needs are calls into processes that serve clients or run consensus: the broker's
  merged metadata (`Malachi.LogBroker`), the scrubber, the membership's gossip loop, a consistent query to
  a Raft leader. Asked once per request, every open tab would tax them once per refresh, hardest during an
  incident when the most people are watching (section 10.5 of `docs/design/operator-interfaces.md`).

  A read here is named by a key and taken by a function. `fetch/3` returns the last sample of that key
  while it is younger than the sampling interval (`MALACHI_CONSOLE_SAMPLE_MS`, 1000 ms by default), from
  an ETS table and without a message to anyone. An older or missing sample is taken again, once, however
  many callers ask for it meanwhile: the first one starts it and the others wait for the same answer. So
  each key costs at most one read per interval, nothing at all while nobody looks, and the first request
  after a quiet period pays for one fresh read.

  A read runs in a task of its own, bounded by the caller's timeout, so one slow key (the scrubber behind a
  segment scan) never holds up another. A read that fails, raises or overruns answers with the previous
  sample, marked stale, when there is one, and `{:error, :unavailable}` when there is none; and the next is
  not tried before an interval has passed, so a failing read costs no more than a working one. Every answer
  carries the time its sample was taken, which the API returns as `sampled_at`, so a client can tell how
  old what it shows is.

  A sample is kept for as long as the node runs, which suits a key that names a part of the node. A key that
  names something clients create and delete (a consumer group) is read with `:expire_ms`, and its row goes once
  nobody has read it again for that long.

  Like NorthGuard's Conductor, which answers its clients' metadata reads from its own cache, the console
  reads a copy rather than the processes that own the state.
  """

  use GenServer

  @table :malachi_console_samples
  @default_interval_ms 1_000
  @default_timeout_ms 2_000

  @typedoc "A sample: the value, when it was taken (Unix milliseconds), and whether it is older than asked for."
  @type sample :: %{value: term(), sampled_at: integer(), stale: boolean(), version: term()}

  @typedoc "A sample without its value. The version is another whenever the value was taken anew."
  @type head :: %{sampled_at: integer(), stale: boolean(), version: term()}

  @typedoc "What takes a sample (`fetch/3`)."
  @type read ::
          (-> {:ok, term()} | {:error, term()})
          | (term() -> {:ok, term(), term()} | :unchanged | {:error, term()})

  @doc "Starts the sampler, which owns the sample table."
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []), do: GenServer.start_link(__MODULE__, opts, name: __MODULE__)

  @doc """
  The sample of `key`, taken by `read` when the last one is older than the interval. `read` is a function that returns
  `{:ok, value}` or `{:error, reason}`, or `{:ok, value, version}` to name the value itself: it is then called with the
  version of the last sample (nil without one), and may return `:unchanged` for it, which makes that sample as young as
  a new one and copies nothing.

  Options: `:timeout_ms`, how long a fresh read may take (#{@default_timeout_ms} ms by default), `:interval_ms`, in
  place of the configured one, and `:current?`, a function of a sample's value that says whether it still answers the
  caller's question (a value built from inputs the caller has since replaced does not): a sample it rejects is old,
  however young, and is read again on the same terms as any old sample, the failure latch included. `:version` says the
  same of a sample built from another: it is current while its version is this one, whatever its age. `:expire_ms` is how
  long after it was last read the row of `key` is kept (for good by default).
  """
  @spec fetch(term(), read(), keyword()) :: {:ok, sample()} | {:error, :unavailable}
  def fetch(key, read, opts \\ []) do
    case freshen(key, read, opts) do
      {:ok, stale?} -> current(key, stale?)
      :current -> refresh_unless_current(key, read, opts)
    end
  end

  @doc "`fetch/3` without the value, for a caller that only asks how old it is, or whether it is still the same one."
  @spec head(term(), read(), keyword()) :: {:ok, head()} | {:error, :unavailable}
  def head(key, read, opts \\ []) do
    stale? = match?({:ok, true}, freshen(key, read, opts))

    case row(key) do
      %{version: version, sampled_at: at} when is_integer(at) ->
        {:ok, %{version: version, sampled_at: at, stale: stale?}}

      _none ->
        {:error, :unavailable}
    end
  end

  # Takes the sample again when it is due. `:current` when it was young enough to be left alone, or `{:ok, stale?}`.
  defp freshen(key, read, opts) do
    interval = Keyword.get_lazy(opts, :interval_ms, &interval_ms/0)
    row = row(key)
    now = now()

    cond do
      row && row.sampled_at && young?(row, now, interval, opts[:version]) -> :current
      row && recently_failed?(row.failed_at, now, interval) -> {:ok, true}
      true -> {:ok, refresh(key, read, opts)}
    end
  end

  defp young?(row, now, interval, nil), do: now - row.sampled_at < interval
  defp young?(row, _now, _interval, version), do: row.version == version

  # The value is only looked at, and so copied, once its age has not already ruled it out.
  defp refresh_unless_current(key, read, opts) do
    current? = Keyword.get(opts, :current?, fn _value -> true end)
    interval = Keyword.get_lazy(opts, :interval_ms, &interval_ms/0)
    sample = current(key, false)

    with {:ok, %{value: value}} <- sample, false <- current?.(value) do
      row = row(key)
      stale? = if row && recently_failed?(row.failed_at, now(), interval), do: true, else: refresh(key, read, opts)
      current(key, stale?)
    else
      _current_or_gone -> sample
    end
  end

  # A read failed less than an interval ago: the next is not tried before the interval is up, so a failing
  # read costs one per interval like a working one, not one per caller.
  defp recently_failed?(failed_at, now, interval), do: is_integer(failed_at) and now - failed_at < interval

  @doc """
  The sampling interval: `MALACHI_CONSOLE_SAMPLE_MS` (`:console_sample_ms`), 1000 ms by default. A value
  that is not a positive integer is the default: 0 would read on every call and a negative interval cannot
  be scheduled (`config/runtime.exs` logs such a value when the node starts).
  """
  @spec interval_ms() :: pos_integer()
  def interval_ms do
    case Application.get_env(:malachi, :console_sample_ms, @default_interval_ms) do
      interval when is_integer(interval) and interval > 0 -> interval
      _invalid -> @default_interval_ms
    end
  end

  @doc "Forgets every sample (a test starts from nothing)."
  @spec clear() :: :ok
  def clear, do: GenServer.call(__MODULE__, :clear)

  # Whether what the table holds afterwards is stale: the read failed, or the sampler did not answer.
  defp refresh(key, read, opts) do
    timeout = Keyword.get(opts, :timeout_ms, @default_timeout_ms)

    # the sampler answers after the read's own bound, so the call waits a little longer than it
    GenServer.call(__MODULE__, {:refresh, key, read, timeout, opts[:expire_ms]}, timeout + 1_000) != :ok
  catch
    :exit, _sampler_unavailable -> true
  end

  defp current(key, stale?) do
    case :ets.lookup(@table, key) do
      [{^key, value, sampled_at, _failed_at, _expires_at, version}] when is_integer(sampled_at) ->
        {:ok, %{value: value, sampled_at: sampled_at, stale: stale?, version: version}}

      _none ->
        {:error, :unavailable}
    end
  rescue
    # the table goes with the sampler, and a read between a crash and the restart finds none
    ArgumentError -> {:error, :unavailable}
  end

  # A key's row: `{key, value, sampled_at, failed_at, expires_at, version}`. `sampled_at` is when the value was last
  # found to be so (nil before the first read that worked), `failed_at` when a read last failed (nil once one works
  # again), and `expires_at` when the row may be dropped (nil for never). This reads all of it but the value.
  defp row(key) do
    case :ets.select(@table, [{{key, :_, :"$1", :"$2", :_, :"$3"}, [], [{{:"$1", :"$2", :"$3"}}]}]) do
      [{sampled_at, failed_at, version}] -> %{sampled_at: sampled_at, failed_at: failed_at, version: version}
      [] -> nil
    end
  rescue
    ArgumentError -> nil
  end

  defp now, do: System.system_time(:millisecond)

  @impl true
  def init(_opts) do
    :ets.new(@table, [:named_table, :set, :protected, read_concurrency: true])
    {:ok, %{inflight: %{}}}
  end

  @impl true
  def handle_call({:refresh, key, read, timeout, expire_ms}, from, state) do
    case Map.fetch(state.inflight, key) do
      {:ok, %{waiters: waiters} = inflight} ->
        {:noreply, put_in(state.inflight[key], %{inflight | waiters: [from | waiters]})}

      :error ->
        task = Task.Supervisor.async_nolink(Malachi.Console.SamplerTasks, fn -> run(read, key) end)
        timer = Process.send_after(self(), {:overrun, task.ref}, timeout)
        {:noreply, put_in(state.inflight[key], %{task: task, timer: timer, waiters: [from], expire_ms: expire_ms})}
    end
  end

  def handle_call(:clear, _from, state) do
    :ets.delete_all_objects(@table)
    {:reply, :ok, state}
  end

  @impl true
  def handle_info({ref, result}, state) when is_reference(ref) do
    Process.demonitor(ref, [:flush])

    case result do
      {:ok, value, version} -> finish(state, ref, &store(&1, value, version, &2), :ok)
      :unchanged -> finish(state, ref, &confirm/2, :ok)
      _failed -> finish(state, ref, &failed/2, :failed)
    end
  end

  def handle_info({:DOWN, ref, :process, _pid, _reason}, state), do: finish(state, ref, &failed/2, :failed)

  def handle_info({:overrun, ref}, state) do
    case find(state, ref) do
      {_key, %{task: task}} ->
        Task.shutdown(task, :brutal_kill)
        finish(state, ref, &failed/2, :failed)

      nil ->
        {:noreply, state}
    end
  end

  defp finish(state, ref, store, reply) do
    case find(state, ref) do
      {key, %{timer: timer, waiters: waiters, expire_ms: expire_ms}} ->
        Process.cancel_timer(timer)
        store.(key, expire_ms)
        Enum.each(waiters, &GenServer.reply(&1, reply))
        {:noreply, %{state | inflight: Map.delete(state.inflight, key)}}

      nil ->
        {:noreply, state}
    end
  end

  defp store(key, value, version, expire_ms),
    do: insert({key, value, now(), nil, expires_at(expire_ms), version}, expire_ms)

  # A failed read keeps the last sample and remembers when it failed.
  defp failed(key, expire_ms) do
    unless :ets.update_element(@table, key, [{4, now()}, {5, expires_at(expire_ms)}]),
      do: insert({key, nil, nil, now(), expires_at(expire_ms), nil}, expire_ms)
  end

  # What the read found is what the row has already: only its age changes.
  defp confirm(key, expire_ms),
    do: :ets.update_element(@table, key, [{3, now()}, {4, nil}, {5, expires_at(expire_ms)}])

  # Storing a row that expires is what drops the ones that have: such rows only pile up by being stored.
  defp insert(row, expire_ms) do
    :ets.insert(@table, row)

    if expire_ms,
      do:
        :ets.select_delete(@table, [{{:_, :_, :_, :_, :"$1", :_}, [{:is_integer, :"$1"}, {:<, :"$1", now()}], [true]}])
  end

  defp expires_at(nil), do: nil
  defp expires_at(expire_ms), do: now() + expire_ms

  defp find(state, ref), do: Enum.find(state.inflight, fn {_key, %{task: task}} -> task.ref == ref end)

  # A value whose read does not name it gets a version of its own, so it is another one than any before it.
  defp run(read, _key) when is_function(read, 0) do
    case read.() do
      {:ok, value} -> {:ok, value, make_ref()}
      _error -> :error
    end
  end

  defp run(read, key) when is_function(read, 1) do
    last = row(key)

    case read.(last && last.version) do
      {:ok, _value, _version} = ok -> ok
      :unchanged -> :unchanged
      _error -> :error
    end
  end
end
