defmodule Malachi.Cluster.VnodeSplit do
  @moduledoc """
  Runs a vnode split end to end, under the lease. Only the lease leader acts (one writer of the ring
  version). It reads the cluster's current `Malachi.Cluster.RingTopology` from the membership, **records the
  split intent** (`begin_split`, published before any migration so a coordinator that takes over the lease
  mid-split can reconcile it: B2), splits the ring over real Raft - starting the new vnode's cluster and
  migrating the displaced topics' metadata, fenced and copy-first
  (`Malachi.Cluster.ReplicatedDSRSM.split_vnode/4`), then **advances** the topology (which moves the ring
  forward and clears the intent) and **publishes** it. On a logical migration failure, `split_vnode` has
  already rolled back in-process, so it just clears the now-stale intent (`clear_pending`) and returns the
  error. From there gossip disseminates the topology and every node adopts the new ring for both metadata
  and consumer-group routing (Int-1 / VS-2b).

  One split at a time: a split asked for while another is pending is refused with
  `{:error, {:split_pending, new_vnode}}`, since recording a second intent would overwrite the first and
  leave the vnode it was moving topics to unrouted. The pending one is completed by `reconcile/2`.

  Every publication goes through the `:publish` seam
  (`Malachi.Cluster.TopologyPublisher`), which writes the durable ring **before** gossiping it, so a
  reshard survives a full-cluster restart. A publication the store refuses stops the split where it
  stands rather than disseminating a ring the cluster did not accept.

  ## The lease seam carries a token and a deadline

  `:lease` answers `{:ok, fence, remaining_ms} | :error` (`Malachi.Cluster.LeaseHolder.lease_deadline/1`).
  The fence rides into every durable write, so a coordinator that lost the lease without noticing is
  refused by the store's compare-and-set rather than left to discover it on the next renew. That is the
  case a lease cannot cover on its own.

  The topic migration is not written through that store, so it is bounded by the deadline instead: the
  split, and a reconcile, run under the fence they started with
  (`Malachi.Cluster.VnodeMember.fenced_budget/2`), and stop with `{:error, {:lost_lease, step}}` once the
  lease is no longer held at it (see "Bounded by the lease" in `Malachi.Cluster.ReplicatedDSRSM.split_vnode/5`).
  A split stopped that way, or whose rollback left topics on the new vnode, publishes nothing: its intent
  stays pending, with the partial migration in place, for a reconcile to complete. Two things drive that
  reconcile. The holder calls `on_acquired`, which reconciles, on every acquisition, including a renewal
  that came back only after the lease had lapsed. And `Malachi.Cluster.SplitCoordinator` retries it for as
  long as `pending_retry?/2` holds, which covers a holder that never lost the lease: a rollback step that
  a whole request timeout no longer fit in, or a rollback that could not move every topic back.

  This ties the split slices together: the migration (VS-2a/VS-2c), the versioned disseminable ring
  (VS-2b), the durable ring (issue #32), and the runtime adoption (Int-1).
  """

  require Logger

  alias Malachi.Cluster.HashRing
  alias Malachi.Cluster.MembershipServer
  alias Malachi.Cluster.ReplicatedDSRSM
  alias Malachi.Cluster.RingTopology
  alias Malachi.Cluster.TopologyPublisher
  alias Malachi.Cluster.VnodeMember
  alias Malachi.I18n

  @typedoc """
  The lease with its fencing token and how long it still counts as held: `{:ok, fence, remaining_ms}` while
  this node leads, `:error` otherwise.
  """
  @type lease :: VnodeMember.lease_deadline()

  @typedoc """
  Required `:publish` (a `t:Malachi.Cluster.TopologyPublisher.publish/0`) and `:lease`. `:lease`
  defaults to a lease held for ever at fence 0, which is what unit tests of the split machinery want
  and what the application never uses: it always wires the real holder.
  """
  @type option ::
          {:publish, TopologyPublisher.publish()} | {:lease, lease()} | {:complete_split, keyword()}

  @doc """
  Splits the vnode owning `token`'s region by adding `new_vnode_id` at `token` (a new ra cluster on
  `nodes`), migrating the displaced topics, and publishing the advanced topology. Returns `:ok`,
  `{:error, :not_leader}` if this node does not hold the lease, `{:error, :no_topology}` if the cluster
  has no ring yet, `{:error, {:split_pending, new_vnode}}` if another split is still pending,
  `{:error, {:conflict, ring}}` if the durable store refused the publication, or the `split_vnode/5` error
  (a ring/start/migration failure, `{:lost_lease, step}`, or `{:rollback_incomplete, reason}`).
  """
  @spec split(GenServer.server(), HashRing.vnode_id(), HashRing.token(), [node()], [option()]) ::
          :ok | {:error, term()}
  def split(membership, new_vnode_id, token, nodes, opts) do
    with {:ok, fence} <- held_lease(opts) do
      case MembershipServer.topology(membership) do
        %RingTopology{pending: %{new_vnode: pending_vnode}} ->
          {:error, {:split_pending, pending_vnode}}

        %RingTopology{} = current ->
          do_split(current, new_vnode_id, token, nodes, publish(opts), fence, budget(opts, fence))

        nil ->
          {:error, :no_topology}
      end
    end
  end

  @doc """
  Reconciles an **interrupted** split on lease takeover (or coordinator restart): if the topology carries a
  pending-split intent: a split whose coordinator crashed after recording it but before completing:
  **completes it forward** (`ReplicatedDSRSM.complete_split/4`: resume the migration idempotently from
  wherever it stopped) and publishes the finished topology (`advance`, which moves the ring forward and
  clears the intent). This is NorthGuard's *"carrying it out to the end"*: the coordinator that takes over
  drives the split to completion rather than undoing it. If it cannot complete now (a vnode is
  unreachable), the intent is **kept pending** so a later takeover/restart retries: the partial state is
  left intact, never cleared, so no progress is lost (an explicit abort is
  `ReplicatedDSRSM.abort_split/3`). The same holds when this holder's lease runs out while it completes
  the split: it stops, and a later reconcile carries on from there. A no-op when nothing is pending. Only the lease leader acts
  (`{:error, :not_leader}` otherwise). Idempotent.

  Because the intent is part of the durable topology, it now also survives a **full-cluster restart**:
  a split interrupted by everything going down is still there to be completed when the cluster returns.

  A pending split whose new vnode could not be brought up this pass is reported, not swallowed:
  `{:error, {:not_ready, vnode}}` or `{:error, {:resume_failed, node, reason}}`
  (`Malachi.Cluster.ReplicatedDSRSM.complete_split/6`), so `Malachi.Cluster.SplitCoordinator` can tell an
  operator about a split that stays stuck. The intent stays pending either way.
  """
  @spec reconcile(GenServer.server(), [option()]) ::
          :ok | {:error, :not_leader} | {:error, ReplicatedDSRSM.stuck()}
  def reconcile(membership, opts) do
    with {:ok, fence} <- held_lease(opts) do
      case MembershipServer.topology(membership) do
        %RingTopology{pending: %{new_vnode: new_vnode, token: token, nodes: [_ | _] = nodes}} = topology ->
          complete_opts = Keyword.get(opts, :complete_split, [])
          complete_pending(topology, new_vnode, token, nodes, publish(opts), fence, budget(opts, fence), complete_opts)

        _no_pending ->
          :ok
      end
    end
  end

  @doc """
  Whether this node holds the lease and the topology still carries a pending split: the condition
  `Malachi.Cluster.SplitCoordinator` keeps retrying `reconcile/2` on. A split cut short without the lease
  changing hands (see "The lease seam carries a token and a deadline") leaves exactly that, and no
  acquisition follows to reconcile it.
  """
  @spec pending_retry?(GenServer.server(), [option()]) :: boolean()
  def pending_retry?(membership, opts), do: match?({:ok, _fence, _vnode}, pending_split(membership, opts))

  @doc """
  `pending_retry?/2` with what it read: `{:ok, fence, new_vnode}` when this node holds the lease under
  `fence` and the topology carries a pending split of `new_vnode`, `:none` otherwise. Reads the lease once.
  """
  @spec pending_split(GenServer.server(), [option()]) :: {:ok, term(), HashRing.vnode_id()} | :none
  def pending_split(membership, opts) do
    with {:ok, fence} <- held_lease(opts),
         %RingTopology{pending: %{new_vnode: new_vnode}} <- MembershipServer.topology(membership) do
      {:ok, fence, new_vnode}
    else
      _not_holding_or_nothing_pending -> :none
    end
  end

  defp complete_pending(topology, new_vnode, token, nodes, publish, fence, budget, complete_opts) do
    state = %ReplicatedDSRSM{ring: topology.ring, vnodes: RingTopology.seeds(topology)}

    case ReplicatedDSRSM.complete_split(state, new_vnode, token, nodes, budget, complete_opts) do
      {:ok, grown} ->
        # the split finished: publish the completed ring + placement (advance clears the intent), with the
        # new vnode marked as formed, since this split formed or resumed it
        placements = Map.put(topology.placements, new_vnode, nodes)
        completed = RingTopology.advance(topology, grown.ring, placements, [new_vnode])
        log_refusal(publish.(completed, topology.version, fence), new_vnode, :ring_publish_refused_completing)
        :ok

      {:error, {:lost_lease, step}} ->
        # this holder ran out of lease while completing: the intent stays pending for the next reconcile
        log_lost_lease(new_vnode, step, budget)

      {:error, {:not_ready, _vnode}} = stuck ->
        # the new vnode's cluster is not up: the intent stays pending, and the coordinator keeps count
        stuck

      {:error, {:resume_failed, _node, _reason}} = stuck ->
        stuck

      {:error, _reason} ->
        # a vnode was unreachable, so the split could not complete now; keep the intent pending (the
        # partial state is intact) so a later takeover/restart retries, do not clear it away
        :ok
    end
  end

  defp do_split(current, new_vnode_id, token, nodes, publish, fence, budget) do
    replicated = %ReplicatedDSRSM{ring: current.ring, vnodes: RingTopology.seeds(current)}

    # Record the split intent *before* migrating: if this coordinator crashes mid-split, the node that
    # takes over the lease finds the pending intent and reconciles the interrupted split (B2-3). The ring
    # is unchanged at this point: routing still uses the pre-split placement until the split completes.
    #
    # Publishing it is also the point at which this coordinator proves it still holds the ring: a refusal
    # here stops the split before anything has been migrated, which is the cheapest place to stop.
    pending = RingTopology.begin_split(current, new_vnode_id, token, nodes)

    with :ok <- publish.(pending, current.version, fence) do
      migrate(replicated, pending, current.placements, {new_vnode_id, token, nodes}, publish, fence, budget)
    end
  end

  defp migrate(replicated, pending, placements, {new_vnode_id, token, nodes}, publish, fence, budget) do
    case ReplicatedDSRSM.split_vnode(replicated, new_vnode_id, token, nodes, budget) do
      {:ok, grown} ->
        grown_placements = Map.put(placements, new_vnode_id, nodes)
        advanced = RingTopology.advance(pending, grown.ring, grown_placements, [new_vnode_id])
        publish.(advanced, pending.version, fence)

      {:error, {:lost_lease, step}} = error ->
        # the lease ran out mid-split, or too little of it was left for a rollback step: undo nothing and
        # publish nothing, a reconcile finds the intent pending and completes the split from where it stopped
        log_lost_lease(new_vnode_id, step, budget)
        error

      {:error, {:rollback_incomplete, reason}} = error ->
        # topics are still on the new vnode, so the split is not undone: clearing the intent would leave
        # them where the ring does not route. A reconcile completes it instead.
        Logger.warning(I18n.t(:split_rollback_incomplete, vnode: inspect(new_vnode_id), reason: inspect(reason)))
        error

      {:error, _reason} = error ->
        # split_vnode already rolled the migration back in-process, under the lease, and confirmed the new
        # vnode empty; drop the now-stale intent (`clear_pending` bumps the version forward, keeping the old
        # ring) so no failover reconciler acts on an already-undone split. Only a crash, a lost lease or an
        # incomplete rollback leaves it pending.
        cleared = RingTopology.clear_pending(pending)
        log_refusal(publish.(cleared, pending.version, fence), new_vnode_id, :ring_publish_refused_clearing)
        error
    end
  end

  # Both of these publications are best-effort by design: the caller's contract is fixed (`:ok` for the
  # reconciler, the migration error for an abort), and the pending intent is durable, so a later lease
  # takeover or coordinator restart retries. What must not happen is the refusal passing unrecorded: the
  # metadata has moved while the published ring has not, and without a line here nothing says so.
  # Retrying from here is deliberately not done, because the topology we hold is the stale one.
  defp log_refusal(:ok, _vnode_id, _message_key), do: :ok

  defp log_refusal({:error, reason}, vnode_id, message_key) do
    Logger.warning(I18n.t(message_key, vnode: inspect(vnode_id), reason: inspect(reason)))
  end

  # A stop is reported as the lease running out only when it has: a rollback step refused for want of a
  # whole request timeout stops with the lease still held, and the operator should not wait for a handover.
  defp log_lost_lease(vnode_id, step, budget) do
    key = if budget.() == :expired, do: :split_stopped_lease_lost, else: :split_paused_lease_short
    Logger.warning(I18n.t(key, vnode: inspect(vnode_id), step: inspect(step)))
  end

  @doc """
  The fence of the lease when this node holds it, `{:error, :not_leader}` otherwise: what
  `Malachi.Cluster.SplitCoordinator` reads on every pass to tell whether it still writes the ring, and
  whether the lease changed hands since its last pass.
  """
  @spec held_lease([option()]) :: {:ok, term()} | {:error, :not_leader}
  # `{:error, :not_leader}` keeps the historical contract: callers already treat it as "someone else
  # will do this", and a lost lease is exactly that.
  def held_lease(opts) do
    case lease(opts).() do
      {:ok, fence, remaining_ms} when remaining_ms == :infinity or remaining_ms > 0 -> {:ok, fence}
      _not_held -> {:error, :not_leader}
    end
  end

  # What remains of the lease for a run that started under `fence`.
  defp budget(opts, fence), do: VnodeMember.fenced_budget(lease(opts), fence)

  defp lease(opts), do: Keyword.get(opts, :lease, fn -> {:ok, 0, :infinity} end)

  defp publish(opts), do: Keyword.fetch!(opts, :publish)
end
