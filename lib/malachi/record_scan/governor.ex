defmodule Malachi.RecordScan.Governor do
  @moduledoc """
  The one process per node that admits record searches and hands out their read turns, over
  `Malachi.RecordScan.Budget`.

  A process takes a slot with `admit/4` and keeps it until it calls `release/1` or exits: the governor
  monitors it, so a search whose connection dropped gives its slot back without anyone asking. A process
  with a slot asks for a read turn with `request_turn/1` and is sent `{:record_scan_turn, ticket}` when the
  turn is its own, reads once, and reports what the read cost with `finish_turn/3`. `await_turn/2` does
  the asking and the waiting for a process that has nothing else to wait on.

  The state holds the users that hold slots, so `format_status/1` shows counts only.
  """

  use GenServer

  alias Malachi.RecordScan.Budget
  alias Malachi.RecordScan.Limits

  @type server :: GenServer.server()

  @doc """
  Starts the governor. Options: `:name` (`#{inspect(__MODULE__)}` by default), `:limits` (`Limits.get/0`
  by default) and `:clock`, a function answering milliseconds (monotonic time by default).
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    {name, opts} = Keyword.pop(opts, :name, __MODULE__)
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  @doc "Takes a slot of `kind` for the caller, for `user`'s search `search_id` (see `Budget.admit/5`)."
  @spec admit(server(), Budget.kind(), Budget.user(), term(), timeout()) ::
          :ok | {:error, :busy | :user_busy | :already_admitted}
  def admit(server \\ __MODULE__, kind, user, search_id, timeout \\ 5_000),
    do: GenServer.call(server, {:admit, kind, user, search_id}, timeout)

  @doc "Gives the caller's slot back, and its place in the queue and its turn with it."
  @spec release(server()) :: :ok
  def release(server \\ __MODULE__), do: GenServer.call(server, :release)

  @doc """
  Queues the caller for a read turn. The governor sends it `{:record_scan_turn, ticket}` when the turn is
  its own, with the `ticket` this call answers.
  """
  @spec request_turn(server()) :: {:ok, reference()} | {:error, :not_admitted | :already_queued}
  def request_turn(server \\ __MODULE__), do: GenServer.call(server, :request_turn)

  @doc """
  `request_turn/1`, then waits up to `timeout` milliseconds for the turn. On `{:error, :timeout}` the caller
  is taken out of the queue, and a turn granted in the meantime is handed back.
  """
  @spec await_turn(server(), timeout()) :: :ok | {:error, :timeout | :not_admitted | :already_queued}
  def await_turn(server \\ __MODULE__, timeout) do
    with {:ok, ticket} <- request_turn(server) do
      receive do
        {:record_scan_turn, ^ticket} -> :ok
      after
        timeout ->
          :ok = GenServer.call(server, :cancel_turn)
          # A turn granted between the timeout and the cancel arrived before the cancel's reply.
          receive do
            {:record_scan_turn, ^ticket} -> :ok
          after
            0 -> :ok
          end

          {:error, :timeout}
      end
    end
  end

  @doc """
  Ends the caller's turn: its read returned `bytes` before any filter, from a sealed segment or not, and
  took `duration_ms` from the request to the answer. Answers what the read was charged.
  """
  @spec finish_turn(server(), non_neg_integer(), boolean(), non_neg_integer()) ::
          {:ok, pos_integer()} | {:error, :no_turn}
  def finish_turn(server \\ __MODULE__, bytes, sealed?, duration_ms),
    do: GenServer.call(server, {:finish_turn, bytes, sealed?, duration_ms})

  @doc "How many slots of each kind are taken on the node."
  @spec in_use(server()) :: %{Budget.kind() => non_neg_integer()}
  def in_use(server \\ __MODULE__), do: GenServer.call(server, :in_use)

  @impl true
  def init(opts) do
    clock = Keyword.get(opts, :clock, fn -> System.monotonic_time(:millisecond) end)
    limits = Keyword.get_lazy(opts, :limits, &Limits.get/0)
    {:ok, %{budget: Budget.new(limits, clock.()), clock: clock, monitors: %{}, tickets: %{}, timer: nil}}
  end

  @impl true
  def handle_call({:admit, kind, user, search_id}, {pid, _tag}, state) do
    case Budget.admit(state.budget, pid, kind, user, search_id) do
      {:ok, budget} ->
        :telemetry.execute([:malachi, :record_scan, :admitted], %{count: 1}, %{kind: kind})
        {:reply, :ok, %{state | budget: budget, monitors: Map.put(state.monitors, pid, Process.monitor(pid))}}

      {:error, reason} = refused ->
        :telemetry.execute([:malachi, :record_scan, :refused], %{count: 1}, %{kind: kind, reason: reason})
        {:reply, refused, state}
    end
  end

  def handle_call(:release, {pid, _tag}, state) do
    {:reply, :ok, state |> forget(pid) |> grant()}
  end

  def handle_call(:request_turn, {pid, _tag}, state) do
    ticket = make_ref()

    case Budget.request_turn(state.budget, pid, ticket) do
      {:ok, budget} -> {:reply, {:ok, ticket}, grant(%{state | budget: budget})}
      {:error, _reason} = refused -> {:reply, refused, state}
    end
  end

  def handle_call(:cancel_turn, {pid, _tag}, state) do
    budget = state.budget
    now = state.clock.()

    budget =
      if budget.turn == pid do
        {:ok, budget} = Budget.finish_turn(budget, pid, 0, now, 0)
        budget
      else
        Budget.leave_queue(budget, pid)
      end

    {:reply, :ok, grant(%{state | budget: budget})}
  end

  def handle_call({:finish_turn, bytes, sealed?, duration_ms}, {pid, _tag}, state) do
    charged = Budget.charge(bytes, sealed?)

    case Budget.finish_turn(state.budget, pid, charged, state.clock.(), duration_ms) do
      {:ok, budget} ->
        :telemetry.execute([:malachi, :record_scan, :read], %{charged_bytes: charged, duration_ms: duration_ms}, %{})
        {:reply, {:ok, charged}, grant(%{state | budget: budget})}

      {:error, :no_turn} = error ->
        {:reply, error, state}
    end
  end

  def handle_call(:in_use, _from, state), do: {:reply, Budget.in_use(state.budget), state}

  @impl true
  def handle_info({:DOWN, _monitor, :process, pid, _reason}, state), do: {:noreply, state |> forget(pid) |> grant()}

  def handle_info(:grant, state), do: {:noreply, grant(%{state | timer: nil})}

  @impl true
  def format_status(status) do
    Map.update(status, :state, nil, fn %{budget: budget} ->
      %{in_use: Budget.in_use(budget), waiting: length(budget.waiting)}
    end)
  end

  defp forget(state, pid) do
    {monitor, monitors} = Map.pop(state.monitors, pid)
    if monitor, do: Process.demonitor(monitor, [:flush])
    %{state | budget: Budget.drop(state.budget, pid, state.clock.()), monitors: monitors}
  end

  defp grant(state) do
    case Budget.grant(state.budget, state.clock.()) do
      {{pid, ticket}, budget, _wait} ->
        send(pid, {:record_scan_turn, ticket})
        %{state | budget: budget}

      {nil, budget, wait} ->
        schedule(%{state | budget: budget}, wait)
    end
  end

  defp schedule(state, wait) do
    if state.timer, do: Process.cancel_timer(state.timer)
    timer = if wait, do: Process.send_after(self(), :grant, wait)
    %{state | timer: timer}
  end
end
