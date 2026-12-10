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

  ## Marking the vnodes that are formed

  The coordinator is the one writer of the ring, so it is also what records which vnodes are formed
  (`Malachi.Cluster.RingTopology.mark_formed/2`), the mark that stops the boot path from ever forming one
  of them again. Every `:mark_interval_ms` (never shorter than a broker's reconcile deadline,
  `Malachi.BrokerServer.default_reconcile_deadline_ms/0`), and only while this node holds the lease, it
  asks each vnode the ring does not mark yet whether its cluster answers (`:ready`), and publishes the
  ones that do in **one** publication, through the same `:publish` seam, fenced and compared on the
  version it read. A conflict is retried once over the ring the store handed back, unless that ring
  carries a newer fence (the lease moved on); anything else waits for the next tick. A pending split is
  kept as it is. A publication makes every node adopt the ring, which drops a broker's reconcile in
  flight, so one per tick is what bounds that cost to the first ticks after an upgrade.

  ## A split that stays pending

  A reconcile that cannot bring the new vnode up (`{:error, {:not_ready, vnode}}` or
  `{:error, {:resume_failed, node, reason}}`, see `Malachi.Cluster.ReplicatedDSRSM.complete_split/6`)
  leaves the split pending and new splits refused. A restart that failed is logged at once, once per
  node and reason; a new vnode that stays not ready is logged once it has been so for
  `:split_stuck_warn_after_ms` (5 minutes by default), counted in time since reconciles also run on
  casts. What is counted is forgotten when the split completes, when another split is pending, and when
  the lease changes hands.
  """

  use GenServer

  require Logger

  alias Malachi.BrokerServer
  alias Malachi.Cluster.BoundedFanout
  alias Malachi.Cluster.LeaseWork
  alias Malachi.Cluster.MembershipServer
  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.Ring
  alias Malachi.Cluster.RingTopology
  alias Malachi.Cluster.VnodeLocation
  alias Malachi.Cluster.VnodeSplit
  alias Malachi.I18n

  @retry_ms 2_000
  @max_retry_ms 30_000
  @split_stuck_warn_after_ms 300_000
  @mark_ready_timeout_ms 1_000
  @topology_read_timeout_ms 1_000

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
      split_opts: [
        publish: Keyword.fetch!(opts, :publish),
        lease: Keyword.fetch!(opts, :lease),
        complete_split: Keyword.get(opts, :complete_split, [])
      ],
      lease_work: Keyword.get(opts, :lease_work, []),
      retry_ms: retry_ms,
      max_retry_ms: Keyword.get(opts, :max_retry_ms, @max_retry_ms),
      retry_delay_ms: retry_ms,
      retry_timer: nil,
      # The mark tick (see "Marking the vnodes that are formed"). `:ready` and `:locate` are seams.
      mark_interval_ms: Keyword.get_lazy(opts, :mark_interval_ms, &BrokerServer.default_reconcile_deadline_ms/0),
      ready: Keyword.get(opts, :ready, &RaCluster.ready?/2),
      locate: Keyword.get(opts, :locate, &VnodeLocation.resolve/2),
      # A pending split whose new vnode does not come up: `%{vnode, fence, since, warned}` or nil.
      stuck: nil,
      split_stuck_warn_after_ms: Keyword.get(opts, :split_stuck_warn_after_ms, @split_stuck_warn_after_ms),
      now: Keyword.get(opts, :now, fn -> System.monotonic_time(:millisecond) end)
    }

    # a coordinator (re)starting may be resuming after a crash mid-split: reconcile any interrupted split.
    # A cast (not inline) so init does not block on ra; guarded by leader?, so it is a no-op unless we lead.
    reconcile(self())
    {:ok, schedule_mark(state)}
  end

  @doc "Runs one mark tick now, as `:mark_interval_ms` would (see the moduledoc). For tests and operators."
  @spec mark_now(GenServer.server()) :: :ok
  def mark_now(server), do: GenServer.call(server, :mark_now, :infinity)

  @impl true
  def handle_call({:split, new_vnode_id, token, nodes}, _from, state) do
    split = fn -> VnodeSplit.split(state.membership, new_vnode_id, token, nodes, state.split_opts) end
    {reply, pending} = run_as_lease_work(split, state)
    {:reply, reply, schedule_retry(state, pending != :none)}
  end

  def handle_call(:mark_now, _from, state) do
    mark_formed(state)
    {:reply, :ok, state}
  end

  @impl true
  def handle_cast(:reconcile, state), do: {:noreply, run_reconcile(state)}

  @impl true
  def handle_info(:retry_reconcile, state), do: {:noreply, run_reconcile(%{state | retry_timer: nil})}

  def handle_info(:mark_tick, state) do
    mark_formed(state)
    {:noreply, schedule_mark(state)}
  end

  defp run_reconcile(state) do
    {result, pending} =
      run_as_lease_work(fn -> VnodeSplit.reconcile(state.membership, state.split_opts) end, state)

    state |> track_stuck(result, pending) |> schedule_retry(pending != :none)
  end

  # --- a split that stays pending ---

  defp track_stuck(state, result, {:ok, fence, vnode}),
    do: %{state | stuck: stuck(state, state.stuck, vnode, fence, result)}

  defp track_stuck(state, _result, :none), do: %{state | stuck: nil}

  defp stuck(state, %{vnode: vnode, fence: fence} = stuck, vnode, fence, result), do: count_stuck(state, stuck, result)

  # A new pending vnode, or a lease that changed hands: what was counted belongs to another split or holder.
  defp stuck(state, _other, vnode, fence, result),
    do: count_stuck(state, %{vnode: vnode, fence: fence, since: nil, warned: MapSet.new()}, result)

  defp count_stuck(state, stuck, {:error, {:not_ready, _vnode}}) do
    stuck = %{stuck | since: stuck.since || state.now.()}
    waited = state.now.() - stuck.since

    if waited >= state.split_stuck_warn_after_ms and not MapSet.member?(stuck.warned, :not_ready) do
      Logger.warning(I18n.t(:split_new_vnode_stuck, vnode: inspect(stuck.vnode), ms: state.split_stuck_warn_after_ms))
      %{stuck | warned: MapSet.put(stuck.warned, :not_ready)}
    else
      stuck
    end
  end

  defp count_stuck(state, stuck, {:error, {:resume_failed, node, reason}}) do
    stuck = %{stuck | since: stuck.since || state.now.()}

    if MapSet.member?(stuck.warned, {node, reason}) do
      stuck
    else
      Logger.warning(
        I18n.t(:split_new_vnode_resume_failed,
          vnode: inspect(stuck.vnode),
          node: inspect(node),
          reason: inspect(reason)
        )
      )

      %{stuck | warned: MapSet.put(stuck.warned, {node, reason})}
    end
  end

  # Any other answer is not the new vnode failing to come up: nothing to count, and the clock starts over.
  defp count_stuck(_state, stuck, _other), do: %{stuck | since: nil}

  # --- marking the vnodes that are formed ---

  defp schedule_mark(state) do
    Process.send_after(self(), :mark_tick, state.mark_interval_ms)
    state
  end

  defp mark_formed(state) do
    with {:ok, fence} <- VnodeSplit.held_lease(state.split_opts),
         {:ok, %RingTopology{} = topology} <- read_topology(state) do
      ready = ready_unmarked(state, topology)
      publish_marks(state, topology, fence, ready, 1)
    else
      {:error, :not_leader} -> :ok
      {:ok, nil} -> :ok
      {:error, reason} -> Logger.warning(I18n.t(:ring_marks_unreadable, reason: inspect(reason)))
    end
  end

  # The vnodes on the ring with a seed that are not marked yet and whose cluster answers now.
  defp ready_unmarked(state, topology) do
    topology
    |> RingTopology.seeds()
    |> Enum.reject(fn {vnode_id, _seed} -> RingTopology.formed?(topology, vnode_id) end)
    |> BoundedFanout.map(
      @mark_ready_timeout_ms,
      fn {vnode_id, seed} ->
        if state.ready.(state.locate.(vnode_id, seed), @mark_ready_timeout_ms), do: vnode_id, else: nil
      end,
      fn _vnode -> nil end
    )
    |> Enum.reject(&is_nil/1)
  end

  defp publish_marks(_state, _topology, _fence, [], _retries), do: :ok

  defp publish_marks(state, topology, fence, ready, retries) do
    publish = Keyword.fetch!(state.split_opts, :publish)

    case publish.(RingTopology.mark_formed(topology, ready), topology.version, fence) do
      :ok ->
        :ok

      # the store moved on under another writer of this same lease (a split): mark again over what it holds,
      # only the vnodes still on it, once
      {:error, {:conflict, %Ring{topology: %RingTopology{} = current, fence: stored}}}
      when retries > 0 and stored <= fence ->
        on_ring = RingTopology.seeds(current)

        still =
          for vnode_id <- ready,
              Map.has_key?(on_ring, vnode_id),
              not RingTopology.formed?(current, vnode_id),
              do: vnode_id

        publish_marks(state, current, fence, still, retries - 1)

      {:error, reason} ->
        Logger.warning(I18n.t(:ring_marks_unreadable, reason: inspect(reason)))
    end
  end

  defp read_topology(state) do
    {:ok, MembershipServer.topology(state.membership, @topology_read_timeout_ms)}
  catch
    :exit, reason -> {:error, {:membership, reason}}
  end

  # The work, then the split left pending on this lease holder and the fence it holds it under
  # (`VnodeSplit.pending_split/2`), both under one lease-work run: the check reads the lease too.
  defp run_as_lease_work(work, state) do
    LeaseWork.run(fn -> {work.(), VnodeSplit.pending_split(state.membership, state.split_opts)} end, state.lease_work)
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
