defmodule Malachi.Cluster.LeaseHolder do
  @moduledoc """
  The lease **client** (R0-b): a GenServer that keeps trying to hold a `Malachi.Cluster.Lease` and runs
  the leader-election timer triangle (Kubernetes-style), so exactly one node runs the fenced work.

  On each `:retry_period_ms` tick it calls the injected `renew` seam (acquire-or-renew):

    * a **follower** that acquires becomes **leader** and calls `on_acquired` with the fencing token;
    * a **leader** that renews stays leader (recording when that renewal was **sent**, see below);
    * a leader whose renewal succeeds at the same fence only after its renew deadline has passed is
      treated as having lost and re-acquired the lease (`on_lost`, then `on_acquired`): every read made
      in between answered `:error`, so work bounded by the lease (`lease_deadline/1`) has stopped, and
      `on_acquired` is what tells the node to pick up what it left (a pending vnode split, for one);
    * a leader told the lease is **held by another** drops leadership immediately (`on_lost`);
    * a leader that **cannot reach** the lease keeps trying until `:renew_deadline_ms` has passed since
      its last successful renewal, then **proactively drops** leadership (`on_lost`), the k8s
      *OnStoppedLeading*: give up before the lease could expire and be stolen, so two nodes never both
      believe they lead.

  The triangle must satisfy `lease duration > renew_deadline_ms > retry_period_ms`: the holder gives up
  (deadline) before the lease expires (duration), leaving a safety margin for another node to take over;
  it retries several times (retry period) within the deadline. Elapsed time is measured on the **local**
  clock (`:clock`), tolerating clock skew as k8s does (assumes NTP).

  ## Stopping

  The holder traps exits, so when its supervisor shuts it down (or it stops for any reason but a kill) a
  leader first stops answering as leader and then calls `:release`, so the next holder need not wait for
  the lease to expire. The supervisor's shutdown waits behind a renewal already in flight, so the child
  spec's shutdown time must cover a renewal and a release. The release itself is best effort, and in
  production it is skipped while lease work this node cut short may still land
  (`Malachi.Cluster.LeaseWork`). A renewal that timed out may still commit after the release and grant
  this stopped node the lease again at the next fence, until it expires: no process holds that token,
  so nothing acts under it.

  A linked process that exits arrives as an `:EXIT` message: `:normal` is ignored, any other reason stops
  the holder with it (and so releases), as the link did before the holder trapped exits.

  Seams (all injected, so the timing logic is testable without ra):

    * `:renew` - `(-> {:ok, fence} | {:error, :held} | {:error, reason})` (`:held` means another node
      holds the lease; any other error means it could not be reached/renewed this tick);
    * `:release` - `(fence -> any)`, best-effort release on shutdown (see "Stopping");
    * `:on_acquired` - `(fence -> any)`, leadership gained;
    * `:on_lost` - `(-> any)`, leadership lost/dropped;
    * `:retry_period_ms`, `:renew_deadline_ms` - **required**, the triangle's two local timings
      (`Malachi.Application.lease_timings/0` reads and checks them in production);
    * `:clock` - `(-> integer())` monotonic ms (default `System.monotonic_time/1`);
    * `:name` - **required** registered name, also the name of the table the lease is read from.

  ## Reading the lease

  `lease_deadline/1`, `lease/1` and `leader?/1` never call the holder: it publishes its lease to an ETS
  table it owns, and they read that. A read made while a renewal is in flight (a ra command of up to five
  seconds) answers at once instead of waiting on it, and the table dies with the holder, so a holder
  that crashed leaves nothing behind that still reads as leading.

  Every read also checks the clock. A lease counts as held only until `:renew_deadline_ms` after the
  last successful renewal was **sent**, not after its reply came back: the lease store dates the renewal
  when it receives it, which is after it was sent, so with the lease cluster's clocks in step (the NTP
  assumption above) the send time is a bound the store's own expiry never precedes. The store dates it on
  the wall clock of whichever node leads the lease cluster, so a leader whose clock runs ahead of the
  others by more than the margin between the renew deadline and the lease's duration can expire the lease
  while this holder still counts it as held. Dating it from the reply instead would let a renewal that
  took five seconds to answer eat five seconds of that margin. The holder
  itself still notices a lapse only on its next tick, but a read never answers past that bound.
  """

  use GenServer

  @doc "Starts the holder under its required `:name`. See the module doc for the seams."
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    name = Keyword.fetch!(opts, :name)
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  @doc "Runs one election tick synchronously; returns `{role, fence}` (a manual trigger, e.g. for tests)."
  @spec tick_now(GenServer.server()) :: {:follower | :leader, non_neg_integer() | nil}
  def tick_now(server), do: GenServer.call(server, :tick_now)

  @doc "Whether this node currently holds the lease. A plain read of `lease_deadline/1`, never a call."
  @spec leader?(atom()) :: boolean()
  def leader?(name), do: match?({:ok, _fence, _remaining_ms}, lease_deadline(name))

  @doc """
  The lease **with its fencing token**: `{:ok, fence}` while this node leads, `:error` otherwise. A
  plain read of `lease_deadline/1`, like `leader?/1`, and the same answer plus the token.

  Work that writes through a fenced store needs the token, not just the boolean: a holder that has lost
  the lease and not yet noticed still answers `leader?/1` truthfully from its own point of view, and it
  is the token carried into the write that lets the store refuse it. See `Malachi.Cluster.Ring`.
  """
  @spec lease(atom()) :: {:ok, non_neg_integer()} | :error
  def lease(name) do
    case lease_deadline(name) do
      {:ok, fence, _remaining_ms} -> {:ok, fence}
      :error -> :error
    end
  end

  @doc """
  The lease with its fencing token and how long it still counts as held: `{:ok, fence, remaining_ms}`,
  with `remaining_ms` positive, or `:error` when this node does not lead, its renew deadline has passed,
  or the holder is not running.

  For work that cannot be fenced by a store and must instead stop in time: it bounds each step by
  `remaining_ms` and reads again before the next one. Read from the holder's table, on the holder's own
  clock, without calling the holder (see "Reading the lease" in the module doc).
  """
  @spec lease_deadline(atom()) :: {:ok, non_neg_integer(), pos_integer()} | :error
  def lease_deadline(name) do
    case published_lease(name) do
      {:ok, fence, sent_at, renew_deadline_ms, clock} -> within_deadline(fence, sent_at + renew_deadline_ms - clock.())
      :none -> :error
    end
  end

  defp published_lease(name) do
    case :ets.lookup(name, :lease) do
      [{:lease, fence, sent_at, renew_deadline_ms, clock}] -> {:ok, fence, sent_at, renew_deadline_ms, clock}
      [] -> :none
    end
  rescue
    # no such table: the holder is not running, or is restarting
    ArgumentError -> :none
  end

  defp within_deadline(fence, remaining_ms) when remaining_ms > 0, do: {:ok, fence, remaining_ms}
  defp within_deadline(_fence, _remaining_ms), do: :error

  @impl true
  def init(opts) do
    # so a supervisor's shutdown runs terminate/2, which releases the lease
    Process.flag(:trap_exit, true)

    state = %{
      renew: Keyword.fetch!(opts, :renew),
      release: Keyword.get(opts, :release, fn _fence -> :ok end),
      on_acquired: Keyword.get(opts, :on_acquired, fn _fence -> :ok end),
      on_lost: Keyword.get(opts, :on_lost, fn -> :ok end),
      retry_period_ms: Keyword.fetch!(opts, :retry_period_ms),
      renew_deadline_ms: Keyword.fetch!(opts, :renew_deadline_ms),
      clock: Keyword.get(opts, :clock, fn -> System.monotonic_time(:millisecond) end),
      table: :ets.new(Keyword.fetch!(opts, :name), [:set, :protected, :named_table, read_concurrency: true]),
      role: :follower,
      fence: nil,
      last_renew_at: nil
    }

    schedule(state)
    {:ok, state}
  end

  @impl true
  def handle_call(:tick_now, _from, state) do
    state = tick(state)
    {:reply, {state.role, state.fence}, state}
  end

  @impl true
  def handle_info(:tick, state) do
    state = tick(state)
    schedule(state)
    {:noreply, state}
  end

  def handle_info({:EXIT, _pid, :normal}, state), do: {:noreply, state}
  def handle_info({:EXIT, _pid, reason}, state), do: {:stop, reason, state}

  @impl true
  def terminate(_reason, %{role: :leader, fence: fence} = state) do
    # stop answering as leader first: once released, another node may acquire at once
    true = :ets.delete(state.table, :lease)
    # best-effort: hand the lease back so the next holder need not wait for expiry
    state.release.(fence)
    :ok
  end

  def terminate(_reason, _state), do: :ok

  defp schedule(state), do: Process.send_after(self(), :tick, state.retry_period_ms)

  # Each tick dates its renewal from before it is sent (see "Reading the lease" in the module doc).
  defp tick(%{role: :follower} = state) do
    sent_at = state.clock.()

    case state.renew.() do
      {:ok, fence} -> become_leader(state, fence, sent_at)
      _held_or_unavailable -> state
    end
  end

  defp tick(%{role: :leader} = state) do
    sent_at = state.clock.()

    case state.renew.() do
      {:ok, fence} when fence == state.fence ->
        if lapsed?(state) do
          # renewed at the same token, but only after the readers had already seen the lease as lost:
          # whatever stopped on that lapse must be told it may resume, so it is a loss and an acquisition
          state |> lose_leadership() |> become_leader(fence, sent_at)
        else
          # normal renewal: keep leadership, dated from when this renewal was sent
          record_renewal(state, sent_at)
        end

      {:ok, fence} ->
        # the fence advanced: we lost and re-acquired the lease (a gap in leadership). Signal the old
        # work to stop, then start fresh under the new token.
        state |> lose_leadership() |> become_leader(fence, sent_at)

      {:error, :held} ->
        # someone else holds it now: we have definitively lost
        lose_leadership(state)

      {:error, _unreachable} ->
        # could not renew (unreachable/timeout/any non-held error): give up only once the renew deadline
        # has passed since the last successful renewal (OnStoppedLeading)
        maybe_give_up(state)
    end
  end

  defp become_leader(state, fence, sent_at) do
    state = record_renewal(%{state | role: :leader, fence: fence}, sent_at)
    state.on_acquired.(fence)
    state
  end

  # Publishes the lease for the readers before anything else sees the new state.
  defp record_renewal(state, sent_at) do
    true = :ets.insert(state.table, {:lease, state.fence, sent_at, state.renew_deadline_ms, state.clock})
    %{state | last_renew_at: sent_at}
  end

  defp lose_leadership(state) do
    true = :ets.delete(state.table, :lease)
    state.on_lost.()
    %{state | role: :follower, fence: nil, last_renew_at: nil}
  end

  defp maybe_give_up(state) do
    if lapsed?(state), do: lose_leadership(state), else: state
  end

  # Whether the renew deadline of the last successful renewal has passed: from then on every read of the
  # lease answers `:error`, whatever this holder still believes.
  defp lapsed?(state), do: state.clock.() - state.last_renew_at >= state.renew_deadline_ms
end
