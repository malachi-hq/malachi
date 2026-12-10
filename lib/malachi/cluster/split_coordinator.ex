defmodule Malachi.Cluster.SplitCoordinator do
  @moduledoc """
  Drives vnode splits under the lease. A `GenServer` so splits **serialize** (one at a time), a split
  mutates the ring, and two at once would race. Only the lease holder acts: `split/4` runs
  `Malachi.Cluster.VnodeSplit.split/5`, which reads the current topology, migrates the displaced topics
  over `ra` (fenced, copy-first), advances the version and publishes it, gossip then disseminates it and
  every node adopts the new ring.

  Operator-driven, like `Malachi.Cluster.RebalanceCoordinator`: nothing splits automatically; an operator
  (or a future policy) calls `split/4`. The seams (`:membership`, `:publish`, `:lease`) keep it testable
  without a real lease or `ra`.

  `:publish` is how a ring change reaches the world: in production
  `Malachi.Cluster.TopologyPublisher.seam/2`, which records the ring durably before gossiping it, so a
  reshard survives a full-cluster restart. `:lease` answers `{:ok, fence, remaining_ms} | :error`
  (`Malachi.Cluster.LeaseHolder.lease_deadline/1`); the fence rides into every durable write so a
  coordinator that has lost the lease is refused by the store, and the deadline stops the topic migration,
  which no store fences, once the lease has run out.

  A split cut short while this node keeps the lease leaves its intent pending with no acquisition to
  reconcile it: a rollback step that a whole request timeout no longer fit in, or a rollback that could
  not move every topic back. So after every split and reconcile the coordinator checks
  `Malachi.Cluster.VnodeSplit.pending_retry?/2`, and while it holds, schedules another reconcile after
  `:retry_ms` (2 seconds by default), doubling the wait up to `:max_retry_ms` (30 seconds) while the
  split stays pending. Nothing is scheduled on a node that does not hold the lease, nor once no split is
  pending.

  The topic migrations a split (or its reconcile) sends are not fenced that way, so both run as lease
  work (`Malachi.Cluster.LeaseWork.run/2`), lease read included: the holder does not hand the lease back
  while their tail can still land. `:lease_work` takes a test's own marker options; in production it is
  the node's marker.
  """

  use GenServer

  alias Malachi.Cluster.LeaseWork
  alias Malachi.Cluster.VnodeSplit

  @retry_ms 2_000
  @max_retry_ms 30_000

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    {gen_server_opts, opts} = Keyword.split(opts, [:name])
    GenServer.start_link(__MODULE__, opts, gen_server_opts)
  end

  @doc """
  Splits the vnode owning `token`'s region by adding `new_vnode_id` at `token` (a new `ra` cluster on
  `nodes`) and publishing the advanced topology. Refuses with `{:error, :not_leader}` unless this node
  holds the lease. Serialized with other splits; may take a while (it migrates metadata), so it uses an
  infinite call timeout.
  """
  @spec split(GenServer.server(), term(), non_neg_integer(), [node()]) :: :ok | {:error, term()}
  def split(server, new_vnode_id, token, nodes) do
    GenServer.call(server, {:split, new_vnode_id, token, nodes}, :infinity)
  end

  @doc """
  Reconciles a split left in flight by a coordinator that crashed mid-way (`VnodeSplit.reconcile/2`). Fired
  on lease acquisition (`LeaseHolder` `on_acquired`) and on this coordinator's own restart (`init`), so an
  interrupted split is cleaned up whether the whole node failed over or just this process restarted, and
  retried by the coordinator itself while a split stays pending on the lease holder. A cast:
  it serializes with splits (same process) but never blocks the caller - and a no-op unless this node
  leads and a split is actually pending.
  """
  @spec reconcile(GenServer.server()) :: :ok
  def reconcile(server), do: GenServer.cast(server, :reconcile)

  @impl true
  def init(opts) do
    retry_ms = Keyword.get(opts, :retry_ms, @retry_ms)

    state = %{
      membership: Keyword.fetch!(opts, :membership),
      split_opts: [publish: Keyword.fetch!(opts, :publish), lease: Keyword.fetch!(opts, :lease)],
      lease_work: Keyword.get(opts, :lease_work, []),
      retry_ms: retry_ms,
      max_retry_ms: Keyword.get(opts, :max_retry_ms, @max_retry_ms),
      retry_delay_ms: retry_ms,
      retry_timer: nil
    }

    # a coordinator (re)starting may be resuming after a crash mid-split: reconcile any interrupted split.
    # A cast (not inline) so init does not block on ra; guarded by leader?, so it is a no-op unless we lead.
    reconcile(self())
    {:ok, state}
  end

  @impl true
  def handle_call({:split, new_vnode_id, token, nodes}, _from, state) do
    split = fn -> VnodeSplit.split(state.membership, new_vnode_id, token, nodes, state.split_opts) end
    {reply, pending?} = run_as_lease_work(split, state)
    {:reply, reply, schedule_retry(state, pending?)}
  end

  @impl true
  def handle_cast(:reconcile, state), do: {:noreply, run_reconcile(state)}

  @impl true
  def handle_info(:retry_reconcile, state), do: {:noreply, run_reconcile(%{state | retry_timer: nil})}

  defp run_reconcile(state) do
    {_ok_or_not_leader, pending?} =
      run_as_lease_work(fn -> VnodeSplit.reconcile(state.membership, state.split_opts) end, state)

    schedule_retry(state, pending?)
  end

  # The work, then whether a split is left pending on this lease holder, both under one lease-work run:
  # the check reads the lease too.
  defp run_as_lease_work(work, state) do
    LeaseWork.run(fn -> {work.(), VnodeSplit.pending_retry?(state.membership, state.split_opts)} end, state.lease_work)
  end

  # One retry outstanding at a time: a split or a cast reconcile that runs while one is scheduled leaves it
  # be. The wait doubles while the split stays pending and starts over once nothing is.
  defp schedule_retry(%{retry_timer: timer} = state, _pending?) when is_reference(timer), do: state

  defp schedule_retry(state, true) do
    timer = Process.send_after(self(), :retry_reconcile, state.retry_delay_ms)
    %{state | retry_timer: timer, retry_delay_ms: min(state.retry_delay_ms * 2, state.max_retry_ms)}
  end

  defp schedule_retry(state, false), do: %{state | retry_delay_ms: state.retry_ms}
end
