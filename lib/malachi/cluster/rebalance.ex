defmodule Malachi.Cluster.Rebalance do
  @moduledoc """
  Executes a rebalancing plan (from `Malachi.Application.rebalance_plan/2`) against the vnodes' ra
  clusters. For each change it **adds the joining members before removing the leaving ones**
  (add-before-remove, so a vnode never drops below its replication factor mid-move; an add joins its
  member as a promotable non-voter and answers only once the group has promoted it, so the remove that
  follows runs against a caught-up voter, see `ra_add_member/4`) through injected `add_member` /
  `remove_member` seams, so the executor is testable without ra, and R3-b supplies the real ra ops.

  It is **idempotent**: the seams must treat an already-present add / already-gone remove as `:ok`, so an
  interrupted commit can be re-run. It is **fail-fast**: within a change the first failing add stops it
  (the removes are not attempted, protecting quorum); across a plan the first failing change stops the
  run, returning what was applied so a later commit resumes.

  ## Fenced by the lease

  Only the lease holder commits a plan, and a member change cannot be refused by a store the way a ring
  write is (`Malachi.Cluster.Ring`): ra orders two holders' membership changes but refuses neither. So the
  run is bounded in time instead. `apply_plan/5` runs a plan under the fencing token it was computed
  under, and hands every step a `t:budget/0` that answers how long the run may still act: `:expired` once
  the lease is no longer held at that same token, or its renew deadline has passed
  (`Malachi.Cluster.LeaseHolder.lease_deadline/1`). The budget is read before every step and before every
  request a step sends to ra (each role read, the start, each join or leave, each retry, the barrier), and
  each of those requests is given what remains of it as its timeout, never more than the request's own
  default.

  What stays open is the tail of the last request sent. A timeout bounds each call to ra, not the request:
  ra follows a redirect to the leader with a fresh timeout of the same length, and a request that timed
  out may already sit with the leader, which appends it anyway. So one join or leave sent before the
  deadline can be appended, and commit, after it, while the lease runs out. The margin for that tail is
  the gap between the lease's duration and its renew deadline, five seconds with the default settings,
  and nothing guarantees the tail fits in it. Closing it would take a fenced admission of the change
  itself.

  A holder that runs out stops where it is and undoes nothing, since undoing is itself a member change
  made without the lease. Adds come before removes, so a change cut short leaves its vnode with an extra
  member, never one too few, and the next holder's plan, computed from the live membership, resumes it.
  """

  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.VnodeMember

  # ra's own default for a membership request (`VnodeMember`'s too)
  @membership_timeout_ms 5_000

  @type change :: %{vnode_id: atom(), add: [node()], remove: [node()]}
  @type step :: :add | :remove

  @type role :: VnodeMember.role()
  @type roles :: VnodeMember.roles()
  @type start_result :: VnodeMember.start_result()

  @typedoc """
  The lease a run is fenced by: `{:ok, fence, remaining_ms}` while this node holds it, `:error` otherwise
  (`Malachi.Cluster.LeaseHolder.lease_deadline/1`).
  """
  @type lease :: (-> {:ok, non_neg_integer(), integer()} | :error)

  @type budget :: VnodeMember.budget()

  @type member_op :: (atom(), node(), budget() -> :ok | {:error, term()})
  @type failure :: {step(), atom(), node(), term()} | {:lost_lease, {step(), atom(), node()}}

  @doc """
  How long one join or leave waits on ra at most: ra's own default for a membership request. The margin
  between the lease's duration and its renew deadline should not be shorter, or the tail of the last
  request sent before the deadline has no time left to land in.
  """
  @spec membership_timeout_ms() :: pos_integer()
  def membership_timeout_ms, do: @membership_timeout_ms

  @doc """
  How long a request sent to ra without a fence (a join or leave here, a split's migration in
  `Malachi.Cluster.ReplicatedDSRSM`) can still be appended after it was sent: two request timeouts,
  because ra follows a redirect to the leader with a fresh timeout of the same length. A heuristic, not a
  guarantee, for the reason given in the module doc: a request that reached the leader commits whenever
  the leader gets to it.
  """
  @spec request_tail_ms() :: pos_integer()
  def request_tail_ms, do: 2 * @membership_timeout_ms

  @doc """
  Applies one change: adds every `add` member, then removes every `remove` member (never the reverse),
  stopping at the first failure. Each step first reads `budget` and is not attempted once it has
  expired. Returns `:ok`, `{:error, {step, vnode_id, node, reason}}`, or
  `{:error, {:lost_lease, {step, vnode_id, node}}}` for the step the budget ran out at.
  """
  @spec apply_change(change(), member_op(), member_op(), budget()) :: :ok | {:error, failure()}
  def apply_change(%{vnode_id: vnode_id, add: add, remove: remove}, add_member, remove_member, budget) do
    with :ok <- each(add, :add, vnode_id, budget, add_member) do
      each(remove, :remove, vnode_id, budget, remove_member)
    end
  end

  @doc """
  Applies a whole plan one change at a time, fail-fast, fenced by `lease` at `fence`, the token the plan
  was computed under (see "Fenced by the lease"). Returns `{:ok, applied_vnode_ids}`,
  `{:error, {applied_vnode_ids, failure}}`, or `{:error, :not_leader}` when this node does not hold the
  lease at that token to begin with: a plan computed before a gap in which another holder may have moved
  members describes a membership that may no longer exist. Idempotent, so re-running resumes.
  """
  @spec apply_plan([change()], member_op(), member_op(), lease(), non_neg_integer()) ::
          {:ok, [atom()]} | {:error, {[atom()], failure()}} | {:error, :not_leader}
  def apply_plan(plan, add_member, remove_member, lease, fence) do
    budget = VnodeMember.fenced_budget(lease, fence)

    case budget.() do
      {:ok, _remaining_ms} -> do_apply_plan(plan, add_member, remove_member, budget, [])
      :expired -> {:error, :not_leader}
    end
  end

  defp do_apply_plan([], _add_member, _remove_member, _budget, applied) do
    {:ok, Enum.reverse(applied)}
  end

  defp do_apply_plan([change | rest], add_member, remove_member, budget, applied) do
    case apply_change(change, add_member, remove_member, budget) do
      :ok -> do_apply_plan(rest, add_member, remove_member, budget, [change.vnode_id | applied])
      {:error, failure} -> {:error, {Enum.reverse(applied), failure}}
    end
  end

  @typedoc "A member to repair: `{vnode_id, node}`."
  @type repair :: {atom(), node()}

  @typedoc "What a repair pass did: the members repaired and the ones that failed, with their reason."
  @type repair_report :: %{repaired: [repair()], failed: [{atom(), node(), term()}]}

  @doc """
  Repairs each member of `repairs` in order with `repair_member` (`VnodeMember.repair_member/4` through
  `Malachi.Application.rebalance_member_op/4` in production), fenced by `lease` at `fence` like
  `apply_plan/5`. Unlike a plan, a failed repair does not stop the others: each vnode's group is repaired
  on its own, and one that cannot be (no quorum without the member, say) must not keep every other vnode
  waiting. The pass stops only when the lease runs out.

  Returns `{:ok, report}`, `{:error, {:lost_lease, report}}` with what was done before the lease ran out,
  or `{:error, :not_leader}` when this node does not hold the lease at `fence` to begin with.
  """
  @spec apply_repairs([repair()], member_op(), lease(), non_neg_integer()) ::
          {:ok, repair_report()} | {:error, {:lost_lease, repair_report()}} | {:error, :not_leader}
  def apply_repairs(repairs, repair_member, lease, fence) do
    budget = VnodeMember.fenced_budget(lease, fence)

    case budget.() do
      {:ok, _remaining_ms} -> do_apply_repairs(repairs, repair_member, budget, %{repaired: [], failed: []})
      :expired -> {:error, :not_leader}
    end
  end

  defp do_apply_repairs([], _repair_member, _budget, report), do: {:ok, ordered(report)}

  defp do_apply_repairs([{vnode_id, node} = repair | rest], repair_member, budget, report) do
    case run_step(budget, fn -> repair_member.(vnode_id, node, budget) end) do
      :ok ->
        do_apply_repairs(rest, repair_member, budget, %{report | repaired: [repair | report.repaired]})

      {:error, :lease_expired} ->
        {:error, {:lost_lease, ordered(report)}}

      {:error, reason} ->
        do_apply_repairs(rest, repair_member, budget, %{report | failed: [{vnode_id, node, reason} | report.failed]})
    end
  end

  defp ordered(%{repaired: repaired, failed: failed}),
    do: %{repaired: Enum.reverse(repaired), failed: Enum.reverse(failed)}

  # Applies `op` to each node in order, halting at the first error (fail-fast). A step whose budget has
  # run out, read here or inside the op, is reported as the lease lost at that step.
  defp each(nodes, step, vnode_id, budget, op) do
    Enum.reduce_while(nodes, :ok, fn node, :ok ->
      case run_step(budget, fn -> op.(vnode_id, node, budget) end) do
        :ok -> {:cont, :ok}
        {:error, :lease_expired} -> {:halt, {:error, {:lost_lease, {step, vnode_id, node}}}}
        {:error, reason} -> {:halt, {:error, {step, vnode_id, node, reason}}}
      end
    end)
  end

  defp run_step(budget, op) do
    case budget.() do
      {:ok, _remaining} -> op.()
      :expired -> {:error, :lease_expired}
    end
  end

  @doc "See `Malachi.Cluster.VnodeMember.request_timeout/2`."
  @spec request_timeout(budget(), pos_integer()) :: {:ok, pos_integer()} | {:error, :lease_expired}
  defdelegate request_timeout(budget, default_ms), to: VnodeMember

  @doc "See `Malachi.Cluster.VnodeMember.no_budget/0`."
  @spec no_budget() :: {:ok, :infinity}
  defdelegate no_budget, to: VnodeMember

  @doc "See `Malachi.Cluster.VnodeMember.capped_budget/2`."
  @spec capped_budget(budget(), integer()) :: budget()
  defdelegate capped_budget(budget, deadline_at), to: VnodeMember

  @doc "See `Malachi.Cluster.VnodeMember.member_roles/3`."
  @spec member_roles([RaCluster.server_id()], budget(), keyword()) ::
          {:ok, roles(), RaCluster.server_id()} | {:error, term()}
  defdelegate member_roles(server_ids, budget, opts \\ []), to: VnodeMember

  @doc """
  The real `add_member` seam `apply_plan/5` uses in production: joins `new_node` as a promotable
  non-voter and answers `:ok` once the group counts it as a voter. See
  `Malachi.Cluster.VnodeMember.ra_add_member/4`.
  """
  @spec ra_add_member(atom(), node(), [node()], keyword()) :: :ok | {:error, term()}
  defdelegate ra_add_member(vnode_id, new_node, current_members, opts \\ []), to: VnodeMember

  @doc """
  The real `remove_member` seam: removes `leaving_node` and deletes its server once the leave has
  committed. See `Malachi.Cluster.VnodeMember.ra_remove_member/4`.
  """
  @spec ra_remove_member(atom(), node(), [node()], keyword()) :: :ok | {:error, term()}
  defdelegate ra_remove_member(vnode_id, leaving_node, current_members, opts \\ []), to: VnodeMember

  @doc """
  The entry point other nodes call through `:erpc` to run `Malachi.Cluster.VnodeMember.start_local_member/7`
  on this node. It stays here because a node still running an older release only has it here: moving the
  remote target would make every add to such a node fail during a rolling upgrade.
  """
  @spec start_local_member(
          VnodeMember.start_mode(),
          RaCluster.server_id(),
          binary() | nil,
          binary() | nil,
          [RaCluster.server_id()],
          timeout(),
          keyword()
        ) :: start_result()
  defdelegate start_local_member(mode, server_id, expected_uid, new_uid, server_ids, timeout, ra \\ []),
    to: VnodeMember

  @doc """
  The entry point other nodes call through `:erpc` to run `Malachi.Cluster.VnodeMember.start_local_member/8`
  on this node: a member of a control-plane store other than a vnode, created over `machine`. A node of an
  older release has no such function and answers `undef`, so it is never started over the wrong machine.
  """
  @spec start_local_member(
          VnodeMember.start_mode(),
          RaCluster.server_id(),
          binary() | nil,
          binary() | nil,
          [RaCluster.server_id()],
          timeout(),
          module(),
          keyword()
        ) :: start_result()
  defdelegate start_local_member(mode, server_id, expected_uid, new_uid, server_ids, timeout, machine, ra),
    to: VnodeMember
end
