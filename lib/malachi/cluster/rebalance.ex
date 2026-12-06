defmodule Malachi.Cluster.Rebalance do
  @moduledoc """
  Executes a rebalancing plan (from `Malachi.Application.rebalance_plan/2`) against the vnodes' ra
  clusters. For each change it **adds the joining members before removing the leaving ones**
  (add-before-remove, so a vnode never drops below its replication factor mid-move; how an add keeps a
  vnode with a dead member at quorum is on `ra_add_member/4`) through injected `add_member` /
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
  request a step sends to ra (the start, each join or leave, each retry), and each of those requests is
  given what remains of it as its timeout, never more than the request's own default.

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

  alias Malachi.Cluster.MetadataMachine
  alias Malachi.Cluster.RaCluster

  @system :default
  @machine {:module, MetadataMachine, %{}}
  @start_timeout_ms 10_000
  # ra's own default for a membership request, and how long a change refused while an earlier one
  # settles is retried
  @membership_timeout_ms 5_000
  @change_retry_ms 5_000
  @change_retry_sleep_ms 100

  @type change :: %{vnode_id: atom(), add: [node()], remove: [node()]}
  @type step :: :add | :remove

  @typedoc """
  The lease a run is fenced by: `{:ok, fence, remaining_ms}` while this node holds it, `:error` otherwise
  (`Malachi.Cluster.LeaseHolder.lease_deadline/1`).
  """
  @type lease :: (-> {:ok, non_neg_integer(), integer()} | :error)

  @typedoc """
  How long a step may still act under the lease its run started with: `{:ok, remaining_ms}`, or
  `{:ok, :infinity}` for a call made outside any run, or `:expired`.
  """
  @type budget :: (-> {:ok, pos_integer() | :infinity} | :expired)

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
    budget = fenced_budget(lease, fence)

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

  # The budget of a run that started under `fence`: a lease since lost, or since re-acquired under a new
  # fence, is expired for this run, which must not resume as if no other holder had acted in the gap.
  defp fenced_budget(lease, fence) do
    fn ->
      case lease.() do
        {:ok, ^fence, remaining_ms} when remaining_ms > 0 -> {:ok, remaining_ms}
        _lost_or_changed -> :expired
      end
    end
  end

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

  @doc """
  The timeout for one request a step sends: `default_ms`, or what remains of `budget` when that is
  shorter, or `{:error, :lease_expired}` once it has expired. For a step's seams that read before they
  act, so the read is bounded like the act.
  """
  @spec request_timeout(budget(), pos_integer()) :: {:ok, pos_integer()} | {:error, :lease_expired}
  def request_timeout(budget, default_ms) do
    case budget.() do
      {:ok, :infinity} -> {:ok, default_ms}
      {:ok, remaining_ms} -> {:ok, min(default_ms, remaining_ms)}
      :expired -> {:error, :lease_expired}
    end
  end

  defp unbounded, do: {:ok, :infinity}

  @doc """
  Adds `new_node` to vnode `vnode_id`'s ra cluster (the real `add_member` seam `apply_plan/5` uses in
  production): starts the ra server on `new_node` (via `:erpc`, as a member of the existing cluster) and
  only then adds it to the consensus, routing the change through `current_members` (any of them reaches
  the leader). **Idempotent**. An already-running server or already-present member counts as `:ok`. On
  success ra replicates the vnode's state (log/snapshot) to the new member automatically.

  Started before it is announced, never the reverse. ra counts an announced member as a voter at once,
  running or not, so announcing first raises the group's quorum before the member can vote. When the
  member being replaced is on a dead node, `{A, B, C}` with C dead becomes `{A, B, C, D}`: quorum 3, with
  two members alive. A `D` that then fails to start leaves the group unable to commit anything, including
  the change that would take `D` or `C` back out, since ra accepts a membership change only once the one
  before it has committed. Starting `D` first means a start that fails announces nothing and leaves the
  quorum alone.

  A start that fails answers its error and announces nothing. A server that started late (the call timed
  out but the start went through on `new_node`) runs outside the group, which never counts it. A later add
  of the same node reuses it as already started; if the planner places the member elsewhere instead, it
  stays running and registered on `new_node`. A start whose budget ran out before its join leaves the
  same: a server the group does not count, reused by the next holder's add. A join that fails answers its error and leaves the started
  server running: the join may still commit, and deleting the server then would leave the group a voter
  with no server.

  One window stays open: from the join's append until `D` acknowledges it, every commit waits on `D`, for
  as long as `D` takes to catch up on the vnode's snapshot and log. A `D` that dies inside that window
  leaves the group in the state above until `D`'s or `C`'s node comes back. A later rebalance does not
  repair it, since the planner already counts `D` as a member and never adds it again.

  Seams, defaulting to live `ra`: `:erpc` (`(node, module, function, args, timeout) -> term`, how the
  server is started on `new_node`), `:join` (`(server_id, new_server_id, timeout) -> ra answer`, sent to
  one member at a time) and `:start_timeout_ms` (default 10 seconds), the bound on the remote start.
  `:budget` (`t:budget/0`, unbounded by default) bounds the start and every join sent; once it has
  expired nothing more is sent and the answer is `{:error, :lease_expired}`.
  """
  @spec ra_add_member(atom(), node(), [node()], keyword()) :: :ok | {:error, term()}
  def ra_add_member(vnode_id, new_node, current_members, opts \\ []) do
    erpc = Keyword.get(opts, :erpc, &:erpc.call/5)
    join = Keyword.get(opts, :join, &:ra.add_member/3)
    start_timeout_ms = Keyword.get(opts, :start_timeout_ms, @start_timeout_ms)
    budget = Keyword.get(opts, :budget, &unbounded/0)
    server_ids = Enum.map(current_members, &{vnode_id, &1})
    new_server = {vnode_id, new_node}

    with {:ok, timeout} <- request_timeout(budget, start_timeout_ms),
         :ok <- start_member(erpc, new_server, server_ids, timeout) do
      change_membership(budget, fn ->
        one_member_at_a_time(server_ids, budget, &join.(&1, new_server, &2), join_moves_on())
      end)
    end
  end

  @doc """
  Removes `leaving_node` from vnode `vnode_id`'s ra cluster: removes it from the consensus (routing
  through `current_members`), and once the group has **committed** that, deletes its server.
  **Idempotent**. A non-member counts as `:ok`. Within one call, a leave that took longer to commit than
  ra's call timeout is heard as a non-member, and that member is stopped rather than deleted (see the
  comment on `not_member` below). A leave still uncommitted when the retries run out answers an error and
  touches nothing; the planner then never lists that member again, since it plans from the group's live
  membership, so it stays registered on its node, which only resumes it when its group cannot answer.

  Deleted, not stopped: a stopped server stays registered on its node, and a node that comes back resumes
  its registered vnode members (`Malachi.Application.resume_local_vnodes/3`). Once the group has let the
  member go, its log describes a membership the group no longer has, and deleting it is what keeps a
  restart of that node from bringing it back.

  Only after the commit (`:ra.leave_and_delete_server/4`, which waits for consensus), never on the
  append that `:ra.remove_member` answers on: until the leave commits, the leaving member may hold the
  only other copy of an entry the group acknowledged, with the member the rebalance just added still
  catching up, and deleting its log then would leave that entry on the leader's disk alone.

  Seams, defaulting to live `ra`: `:leave` (`(system, server_id, target, timeout) -> ra answer`, sent to
  one member at a time), `:stop` (`(system, server_id) -> term`) and `:budget`, as on `ra_add_member/4`.
  """
  @spec ra_remove_member(atom(), node(), [node()], keyword()) :: :ok | {:error, term()}
  def ra_remove_member(vnode_id, leaving_node, current_members, opts \\ []) do
    leave = Keyword.get(opts, :leave, &:ra.leave_and_delete_server/4)
    stop = Keyword.get(opts, :stop, &:ra.stop_server/2)
    budget = Keyword.get(opts, :budget, &unbounded/0)
    server_ids = Enum.map(current_members, &{vnode_id, &1})
    target = {vnode_id, leaving_node}

    change_membership(budget, fn ->
      one_member_at_a_time(server_ids, budget, &leave_then_delete(leave, stop, &1, target, &2), leave_moves_on())
    end)
  end

  # Once the leave has committed, ra deletes the member through rpcs to its node, and a node that is down, or
  # goes down in between, fails them: that is the ordinary case of replacing a dead node's replica. The leave
  # itself never answers a badrpc nor exits, so each of these can only mean the group has already let the
  # member go, and the removal stands. What stays behind is a member registered on its node that its group
  # no longer counts. `Malachi.Application.resume_local_vnodes/3` asks the group before resuming it, so it
  # stays down whenever the group has a leader that answers within that tick's poll. When none does (the
  # whole group restarting, or an election under way), it is resumed as a follower whose log is behind the
  # members that removed it: it cannot win an election against them, and the group does not count it.
  # Reporting it as a failure would stop the rest of the plan at the first dead node, and let the delete's
  # exit take the rebalancing coordinator down with it.
  #
  # `not_member` is how this call hears about its own leave when that leave took longer to commit than ra's
  # call timeout: ra resends it, the leader refuses the resend while the change is pending, and once it has
  # committed answers that `target` is not a member. ra then deleted nothing, and the member keeps running.
  # It is stopped here, not deleted: `not_member` comes from whichever server believes it leads, and ra has
  # no check-quorum, so an old leader cut off from its group answers it from an old membership, about a
  # member the group has since added. Stopping is safe either way, since a member its group counts is
  # resumed by its own node (`Malachi.Application.resume_local_vnodes/3`); deleting on that answer would
  # destroy a live member's log.
  defp leave_then_delete(leave, stop, server_id, target, timeout) do
    case leave.(@system, server_id, target, timeout) do
      {:error, :not_member} -> stop_removed(stop, target)
      other -> after_committed_leave(other)
    end
  catch
    :exit, _reason -> :ok
  end

  defp stop_removed(stop, target) do
    _ = stop.(@system, target)
    :ok
  catch
    :exit, _reason -> :ok
  end

  defp after_committed_leave({:badrpc, _reason}), do: :ok
  defp after_committed_leave({:error, {:badrpc, _reason}}), do: :ok
  defp after_committed_leave({:error, reason}) when reason in [:system_not_started, :not_found], do: :ok
  defp after_committed_leave(other), do: other

  defp start_member(erpc, {vnode_id, new_node} = new_server, server_ids, timeout) do
    args = [@system, vnode_id, new_server, @machine, server_ids]

    case safe_erpc(erpc, new_node, :ra, :start_server, args, timeout) do
      :ok -> :ok
      {:error, reason} -> if already_started?(reason), do: :ok, else: {:error, reason}
    end
  end

  # ra wraps an already-running server as {:already_started, pid}, possibly nested inside a supervisor
  # start failure; either shape means the member's server is up, which is what we want (idempotent).
  defp already_started?({:already_started, _pid}), do: true
  defp already_started?({:shutdown, {:failed_to_start_child, _id, reason}}), do: already_started?(reason)
  defp already_started?(_other), do: false

  # Runs a membership change (add/remove), treating already-done as :ok (idempotent) and retrying while
  # a prior change is still settling (ra allows one membership change at a time, so add-then-remove on the
  # same vnode - or a repeated op - would otherwise get :cluster_change_not_permitted). Retried for at most
  # @change_retry_ms, and never past the budget: each retry sends again, and reads it again first.
  defp change_membership(budget, op, remaining_ms \\ @change_retry_ms) do
    case op.() do
      {:ok, _reply, _leader} ->
        :ok

      # `:ra.leave_and_delete_server/4` answers bare atoms: the leave committed and the server is gone,
      # or the leave did not commit in time (and nothing was deleted).
      :ok ->
        :ok

      :timeout ->
        {:error, :timeout}

      {:error, benign} when benign in [:already_member, :not_member] ->
        :ok

      {:error, :cluster_change_not_permitted} when remaining_ms > 0 ->
        Process.sleep(@change_retry_sleep_ms)
        change_membership(budget, op, remaining_ms - @change_retry_sleep_ms)

      {:error, reason} ->
        {:error, reason}

      {:timeout, _server} ->
        {:error, :timeout}
    end
  end

  # Sends a membership request to one member at a time, moving to the next only on the answers ra itself
  # moves on for (the member timed out, or is not running), and bounding each by the budget. ra would do
  # the same given the whole list, but with its full timeout for every member it tries: with three members
  # a join could then be sent twice more after the budget had run out. Here the budget is read before
  # each one, so nothing is sent once it has expired.
  #
  # The errors that move on are `Malachi.Cluster.RaCluster`'s, the answers of a member that could not take
  # the request. Unlike `RaCluster`, a timeout moves on here too, as it does in ra: a membership change sent
  # twice is refused or heard as already done (`change_membership/3`), never applied twice.
  defp join_moves_on, do: RaCluster.unreached_errors()

  # A leave does not move on for `:system_not_started`: the leave-and-delete also answers it when the leave
  # committed and only the delete found no ra system on the member's node (`after_committed_leave/1`), and
  # sending that leave again elsewhere would be heard as `not_member`.
  defp leave_moves_on, do: RaCluster.unreached_errors() -- [:system_not_started]

  defp one_member_at_a_time([], _budget, _request, _move_on), do: {:error, :no_members}

  defp one_member_at_a_time([server_id | rest], budget, request, move_on) do
    with {:ok, timeout} <- request_timeout(budget, @membership_timeout_ms) do
      answer = request.(server_id, timeout)

      if rest != [] and move_on?(answer, move_on) do
        one_member_at_a_time(rest, budget, request, move_on)
      else
        answer
      end
    end
  end

  defp move_on?({:timeout, _server}, _move_on), do: true
  defp move_on?(:timeout, _move_on), do: true
  defp move_on?({:error, reason}, move_on), do: reason in move_on
  defp move_on?(_answer, _move_on), do: false

  # :erpc.call raises on rpc/node errors and on its timeout; normalize to {:error, _} so callers see a
  # uniform result. A timeout abandons the call but not the start on the remote node, which may still
  # finish: that server runs outside the group, reused only by a later add of the same node.
  defp safe_erpc(erpc, node, module, fun, args, timeout) do
    erpc.(node, module, fun, args, timeout)
  catch
    kind, reason -> {:error, {kind, reason}}
  end
end
