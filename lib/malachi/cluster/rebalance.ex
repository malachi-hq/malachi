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

  alias Malachi.Cluster.MetadataMachine
  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.RaResume

  @system :default
  @machine {:module, MetadataMachine, %{}}
  @start_timeout_ms 10_000
  # ra's own default for a membership request, and how long a change refused while an earlier one
  # settles is retried
  @membership_timeout_ms 5_000
  @change_retry_ms 5_000
  @change_retry_sleep_ms 100
  # How long an add made outside any run waits for a promotion: the lease's default renew deadline, the
  # bound a run's own wait never exceeds.
  @unbounded_wait_ms 10_000
  # The barrier of a settled read: answered by the leader only with no membership change pending, and
  # applied there to its state with nothing of this module's code.
  @barrier_query {:erlang, :is_map, []}

  @type change :: %{vnode_id: atom(), add: [node()], remove: [node()]}
  @type step :: :add | :remove

  @typedoc """
  The role the group's leader gives a member (`member_roles/3`): its membership, `:unknown` when it is
  neither a voter nor promotable or cannot be read, and its uid, `nil` for an initial member.
  """
  @type role :: %{membership: :voter | :promotable | :unknown, uid: binary() | nil}
  @type roles :: %{node() => role()}

  @typedoc "What `start_local_member/7` did on the new member's node."
  @type start_result ::
          {:resumed, binary()}
          | {:created, binary()}
          | {:other, binary(), :stopped | {:running, atom()}}
          | {:error, term()}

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

  @doc """
  The budget of a call made outside any run: never expired, and no bound but each request's own.
  """
  @spec no_budget() :: {:ok, :infinity}
  def no_budget, do: {:ok, :infinity}

  @doc """
  A budget that answers like `budget` until `deadline_at` (a `System.monotonic_time(:millisecond)`
  instant), and `:expired` from then on: `{:ok, remaining_ms}` is never more than what is left until
  `deadline_at`, and an unbounded `budget` is bounded by it. How a wait inside a step gets its own
  deadline without ever outliving the lease.
  """
  @spec capped_budget(budget(), integer()) :: budget()
  def capped_budget(budget, deadline_at) do
    fn ->
      left_ms = deadline_at - System.monotonic_time(:millisecond)

      case budget.() do
        :expired -> :expired
        {:ok, _remaining} when left_ms <= 0 -> :expired
        {:ok, :infinity} -> {:ok, left_ms}
        {:ok, remaining_ms} -> {:ok, min(remaining_ms, left_ms)}
      end
    end
  end

  @doc """
  Reads the roles of vnode members from the group's leader through `server_ids`, one member at a time
  (`:ra.members_info/2`, a leader call, each bounded by what remains of `budget` and by five seconds,
  moving on to the next member only when one could not answer). Returns `{:ok, roles, leader}` with each
  member node's `t:role/0`, or the error of the last member asked.

  A member whose `voter_status` names `voter` or `promotable` gets that membership and its uid. One whose
  status names no membership is a voter, as ra counts it, with no uid (`nil`): a member of the group's
  initial membership, or one joined by its server id alone. Anything else, a `non_voter` or a uid that is
  not a binary, is `:unknown`, and callers treat it conservatively. An answer that is not shaped like the
  leader's (its own entry carries `status`) is refused as `{:error, :not_leader_answer}`: a follower's
  answer leaves every other member's entry empty.

  Seam: `:members_info` (`(server_id, timeout) -> ra answer`, default `:ra.members_info/2`).
  """
  @spec member_roles([RaCluster.server_id()], budget(), keyword()) ::
          {:ok, roles(), RaCluster.server_id()} | {:error, term()}
  def member_roles(server_ids, budget, opts \\ []) do
    members_info = Keyword.get(opts, :members_info, &:ra.members_info/2)
    request = fn server_id, timeout -> safe_call(fn -> members_info.(server_id, timeout) end) end

    server_ids
    |> one_member_at_a_time(budget, request, RaCluster.unreached_errors(), true)
    |> parse_members_info()
  end

  defp parse_members_info({:ok, info, {_name, _node} = leader}) when is_map(info) do
    if leader_answer?(info, leader) do
      {:ok, Map.new(info, fn {{_name, node}, peer} -> {node, role(peer)} end), leader}
    else
      {:error, :not_leader_answer}
    end
  end

  defp parse_members_info({:timeout, _server_id}), do: {:error, :timeout}
  defp parse_members_info({:error, _reason} = error), do: error
  defp parse_members_info(other), do: {:error, {:unexpected_answer, other}}

  defp leader_answer?(info, leader) do
    Enum.all?(Map.keys(info), &match?({name, node} when is_atom(name) and is_atom(node), &1)) and
      match?(%{^leader => %{status: _, next_index: _}}, info)
  end

  # ra counts a member whose voter status names no membership as a voter (`match_indexes/1` skips only a
  # membership other than `voter`): a member of the initial membership, or one joined by server id alone,
  # as every member was before joins named a membership.
  defp role(peer) do
    status = Map.get(peer, :voter_status, %{})

    case {Map.get(status, :membership, :voter), Map.get(status, :uid)} do
      {membership, uid} when membership in [:voter, :promotable] and (is_binary(uid) or is_nil(uid)) ->
        %{membership: membership, uid: uid}

      _non_voter_or_not_a_uid ->
        unknown_role()
    end
  end

  defp unknown_role, do: %{membership: :unknown, uid: nil}

  @doc """
  Adds `new_node` to vnode `vnode_id`'s ra cluster (the real `add_member` seam `apply_plan/5` uses in
  production), as a **promotable non-voter** the group's leader makes a voter once it has caught up, and
  answers `:ok` only once the group counts it as a voter. **Idempotent**: what it does depends on the role
  the group already gives `new_node` (`member_roles/3`, or the `:roles` it is handed).

  ## Why promotable

  A voter counts in the group's quorum from the moment its join is appended. Replacing a member on a dead
  node, `{A, B, C}` with C dead, a voter join makes `{A, B, C, D}` with quorum 3 and two members alive, and
  until `D` has caught up on the vnode's snapshot and log, every commit waits on it. A `D` that died in
  that window left the group unable to commit anything, including the change that would take `D` or `C`
  back out (ra accepts a membership change only once the one before it has committed), and the planner,
  which counted `D`, never repaired it. A promotable member is not counted (ra's quorum counts voters
  only, and a non-voter neither asks for nor grants a vote), so while `D` catches up the quorum stays with
  the voters there were. The leader promotes `D` on its own once its log reaches the index the join was
  appended at.

  What stays open is the window of the leave that follows: from `D`'s promotion until `C`'s leave commits,
  `{A, B, C, D}` needs three of its four members. `D` is caught up by then, so the window lasts as long as
  committing one entry, not a catch-up. The promotion itself is made by the leader, outside the lease's
  fence.

  ## What happens, by the role the group gives `new_node`

    * **absent**: its server is started on `new_node` as promotable, under a uid generated here, and then
      announced with that uid. A server already running there that believes itself promotable (the
      remains of a start that outlived its call) is reused under its own uid. Any other server registered
      there under a uid the group does not count (a member removed while its node was down or cut off,
      whose delete could not reach it, stopped or still running and believing itself a voter) is never
      restarted nor reused: a restart would bring it back with the role it was started with, and a running
      one grants votes a candidate counts. Once the group has been seen, in a settled read (below), not to
      count its uid, it is deleted (stopped first when it runs) and a new one created, the delete its
      removal meant to make.
    * **promotable**: its server is resumed when its uid is the group's; one running under another uid is
      reused as above, by announcing that uid. When nothing is registered on `new_node`, the member is
      announced again under a fresh uid **before** its server is created: a non-voter does not count, so
      announcing first raises no quorum, and the fresh uid gives it a fresh promotion target, so a server
      created afterwards is never promoted under the uid of the one that was lost. A server that turns out
      registered under yet another uid by then is refused (`:uid_mismatch`) and the next plan retries.
    * **voter**: nothing is announced (a promotable join over a voter would demote it). Its server is
      resumed if stopped, and the call waits until a settled read shows it as a voter. A voter counted
      with no server registered on `new_node` is refused (`:counted_unregistered`): creating one would
      bring it back empty, a voter whose acknowledgements count for entries it never stored. A voter whose
      running server has another uid is refused too (`:uid_mismatch`): it counts in the quorum and never
      votes, and only the operator, or a later reconciler, can tell which copy to keep.
    * **unknown**: refused (`:membership_unknown`); the planner never plans for such a vnode.

  A server whose uid the group still counts, by the settled read, is refused (`:stale_server`) and left
  alone. One whose role is not yet known, right after it started, answers `:membership_settling`, and the
  next plan reads it again. A failure that is not the budget's stops the plan there (`apply_plan/5` is
  fail-fast); none of them deletes or demotes anything.

  ## The wait for the promotion

  After the announce, the group's roles are read every 100 ms until `new_node` is a voter under the uid
  announced, for at most what remained of the budget when the wait began, never extended
  (`:promotion_timeout` past it; `:lease_expired` when the lease itself ran out). A read that shows the
  member gone answers `:join_lost`. A voter in a read is not yet success: ra has no check-quorum, so a
  deposed leader still answers reads. It is confirmed by a **settled read**: a barrier
  (`:ra.consistent_query/3` with `{:erlang, :is_map, []}`, answered by the leader only once no membership
  change is pending, and running no code of this module there) and a second read, the read, the barrier
  and the second read all answered by the same leader. A second read that shows the member promotable
  again answers `:promotion_reverted`. Anything else (no leader, another uid, an unreadable answer) keeps
  the wait going. Every add, including one of a member already a voter, ends with this wait, so an add
  answers `:ok` only on the group's word, read where it committed.

  One join is sent per call and never resent after a timeout (`{:error, :timeout}`): the next plan reads
  the roles again and decides from them. It goes to the members in the order given, which the leader of
  the roles read leads (`Malachi.Application.rebalance_member_op/4` puts it first, and a call that reads
  the roles itself does the same), so a member that knows no leader and holds the join is asked last. A join refused while an earlier change settles
  (`cluster_change_not_permitted`) was never appended and is retried, for at most five seconds. A join
  that a follower held until after this call gave up can still be appended later, and may demote for a
  while a member already promoted; the leader promotes it again once it catches up. A creation that keeps
  failing announces a fresh uid on every plan, one membership entry each time.

  ## Bounds

  Every request is bounded by the budget: the role reads, the remote start (`:start_timeout_ms`, default
  10 seconds), each join, the barrier. The worst case of one add, with no leader answering and every
  request timing out, is about 75 seconds: the role reads, the start, the join, a creation and the wait.

  Seams, defaulting to live `ra`: `:erpc` (`(node, module, function, args, timeout) -> term`, how
  `start_local_member/7` runs on `new_node`), `:join` (`(server_id, member, timeout) -> ra answer`),
  `:members_info` (as on `member_roles/3`), `:query` (`(server_id, query, timeout) -> ra answer`, the
  barrier), `:new_uid` (`(-> binary)`), `:poll_ms` (default 100) and `:start_timeout_ms`. `:budget`
  (`t:budget/0`, `no_budget/0` by default) bounds everything; once it has expired nothing more is sent
  and the answer is `{:error, :lease_expired}`. `:roles` skips the first read.
  """
  @spec ra_add_member(atom(), node(), [node()], keyword()) :: :ok | {:error, term()}
  def ra_add_member(vnode_id, new_node, current_members, opts \\ []) do
    ctx = add_context(vnode_id, new_node, current_members, opts)

    with {:ok, roles, ctx} <- known_roles(ctx, opts) do
      case Map.fetch(roles, new_node) do
        :error -> add_absent(ctx)
        {:ok, %{membership: :voter, uid: uid}} -> confirm_voter(ctx, uid)
        {:ok, %{membership: :promotable, uid: uid}} -> add_promotable(ctx, uid)
        {:ok, _unknown} -> {:error, {:membership_unknown, new_node}}
      end
    end
  end

  defp add_context(vnode_id, new_node, current_members, opts) do
    %{
      node: new_node,
      server_id: {vnode_id, new_node},
      server_ids: Enum.map(current_members, &{vnode_id, &1}),
      budget: Keyword.get(opts, :budget, &no_budget/0),
      erpc: Keyword.get(opts, :erpc, &:erpc.call/5),
      join: Keyword.get(opts, :join, &:ra.add_member/3),
      query: Keyword.get(opts, :query, &:ra.consistent_query/3),
      read_opts: Keyword.take(opts, [:members_info]),
      new_uid: Keyword.get(opts, :new_uid, fn -> :ra.new_uid(Atom.to_string(vnode_id)) end),
      poll_ms: Keyword.get(opts, :poll_ms, @change_retry_sleep_ms),
      start_timeout_ms: Keyword.get(opts, :start_timeout_ms, @start_timeout_ms)
    }
  end

  defp known_roles(ctx, opts) do
    case Keyword.fetch(opts, :roles) do
      {:ok, roles} ->
        {:ok, roles, ctx}

      :error ->
        with {:ok, roles, leader} <- member_roles(ctx.server_ids, ctx.budget, ctx.read_opts) do
          {:ok, roles, %{ctx | server_ids: leader_first(ctx.server_ids, leader)}}
        end
    end
  end

  defp add_absent(ctx) do
    uid = ctx.new_uid.()

    case start_local(ctx, :resume_or_create, uid, uid) do
      {:ok, {_created_or_resumed, ^uid}} -> join_then_await(ctx, uid)
      {:ok, {:other, other_uid, liveness}} -> adopt(ctx, other_uid, liveness)
      {:ok, _unexpected} -> {:error, {:uid_mismatch, ctx.node}}
      {:error, _reason} = error -> error
    end
  end

  defp add_promotable(ctx, uid) do
    with :ok <- check_uid(ctx, uid) do
      case start_local(ctx, :resume_only, uid, nil) do
        {:ok, {:resumed, _uid}} -> await_voter(ctx, uid)
        {:ok, {:other, running_uid, liveness}} -> adopt(ctx, running_uid, liveness)
        {:error, :unregistered} -> announce_first(ctx)
        {:error, _reason} = error -> error
      end
    end
  end

  defp confirm_voter(ctx, uid) do
    case start_local(ctx, :resume_only, uid, nil) do
      {:ok, {:resumed, _uid}} -> await_voter(ctx, uid)
      {:ok, {:other, _running_uid, _liveness}} -> {:error, {:uid_mismatch, ctx.node}}
      {:error, :unregistered} -> {:error, {:counted_unregistered, ctx.node}}
      {:error, _reason} = error -> error
    end
  end

  # A server on `new_node` the group does not count under its uid: reused only when it believes itself
  # promotable, otherwise replaced (see `ra_add_member/4`).
  defp adopt(ctx, uid, {:running, :promotable}), do: join_then_await(ctx, uid)
  defp adopt(ctx, _uid, {:running, :unknown}), do: {:error, {:membership_settling, ctx.node}}
  defp adopt(ctx, old_uid, _stopped_or_counting_itself), do: replace_uncounted(ctx, old_uid)

  defp replace_uncounted(ctx, old_uid) do
    uid = ctx.new_uid.()

    with :ok <- confirm_not_counted(ctx, old_uid) do
      case start_local(ctx, :replace_uncounted, old_uid, uid) do
        {:ok, {:created, ^uid}} ->
          join_then_await(ctx, uid)

        {:ok, {:other, ^old_uid, {:running, m} = liveness}} when m in [:promotable, :unknown] ->
          adopt(ctx, old_uid, liveness)

        {:ok, _unexpected} ->
          {:error, {:uid_mismatch, ctx.node}}

        {:error, _reason} = error ->
          error
      end
    end
  end

  defp announce_first(ctx) do
    uid = ctx.new_uid.()

    with :ok <- join(ctx, uid) do
      case start_local(ctx, :resume_or_create, uid, uid) do
        {:ok, {_created_or_resumed, ^uid}} -> await_voter(ctx, uid)
        {:ok, _another} -> {:error, {:uid_mismatch, ctx.node}}
        {:error, _reason} = error -> error
      end
    end
  end

  defp join_then_await(ctx, uid) do
    with :ok <- check_uid(ctx, uid),
         :ok <- join(ctx, uid) do
      await_voter(ctx, uid)
    end
  end

  # One promotable join, sent to one member at a time but never resent after a timeout (see
  # `ra_add_member/4`).
  defp join(ctx, uid) do
    member = promotable_join(ctx.server_id, uid)

    change_membership(ctx.budget, fn ->
      one_member_at_a_time(ctx.server_ids, ctx.budget, &ctx.join.(&1, member, &2), join_moves_on(), false)
    end)
  end

  # The only place a join is built: ra 3.2.0's leader crashes on a promotable join with no uid.
  defp promotable_join(server_id, uid) when is_binary(uid), do: %{id: server_id, uid: uid, membership: :promotable}

  defp check_uid(ctx, uid), do: if(valid_uid?(uid), do: :ok, else: {:error, {:no_uid, ctx.node}})

  # ra's own check of a uid, which raises on anything but a string.
  defp valid_uid?(uid), do: is_binary(uid) and :ra_lib.validate_base64uri(uid)

  defp await_voter(ctx, uid) do
    budget = wait_budget(ctx)
    wait(ctx, budget, :promotion_timeout, fn -> voter_step(ctx, budget, uid) end)
  end

  defp voter_step(ctx, budget, uid) do
    case member_roles(ctx.server_ids, budget, ctx.read_opts) do
      {:ok, roles, leader} ->
        case Map.get(roles, ctx.node) do
          nil -> {:done, {:error, :join_lost}}
          %{membership: :voter, uid: ^uid} = role -> settle_voter(ctx, budget, leader, role)
          _not_yet -> :again
        end

      {:error, _unread} ->
        :again
    end
  end

  defp settle_voter(ctx, budget, leader, role) do
    case settled(ctx, budget, leader, role) do
      :settled -> {:done, :ok}
      {:changed, nil} -> {:done, {:error, :join_lost}}
      {:changed, %{membership: :promotable}} -> {:done, {:error, :promotion_reverted}}
      _unsettled -> :again
    end
  end

  # The group no longer counts the old server's uid on `new_node`: absent from it, or announced under
  # another uid as a non-voter, in a settled read.
  defp confirm_not_counted(ctx, old_uid) do
    budget = wait_budget(ctx)
    wait(ctx, budget, :membership_unconfirmed, fn -> not_counted_step(ctx, budget, old_uid) end)
  end

  defp not_counted_step(ctx, budget, old_uid) do
    with {:ok, roles, leader} <- member_roles(ctx.server_ids, budget, ctx.read_opts),
         role = Map.get(roles, ctx.node),
         true <- not_counted?(role, old_uid),
         :settled <- settled(ctx, budget, leader, role) do
      {:done, :ok}
    else
      false -> {:done, {:error, {:stale_server, ctx.node}}}
      {:changed, _role} -> {:done, {:error, {:membership_changed, ctx.node}}}
      _unread_or_unsettled -> :again
    end
  end

  defp not_counted?(nil, _old_uid), do: true
  defp not_counted?(%{membership: :promotable, uid: uid}, old_uid), do: uid != old_uid
  defp not_counted?(_role, _old_uid), do: false

  # A role read at `leader` holds once the leader has answered a barrier, which it does only with no
  # membership change pending, and a second read gives the same role: the read, the barrier and the
  # second read all answered by that same leader.
  defp settled(ctx, budget, leader, role) do
    with {:ok, timeout} <- request_timeout(budget, @membership_timeout_ms),
         {:ok, _is_map, ^leader} <- safe_call(fn -> ctx.query.(leader, @barrier_query, timeout) end),
         {:ok, roles, ^leader} <- member_roles(leader_first(ctx.server_ids, leader), budget, ctx.read_opts) do
      case Map.get(roles, ctx.node) do
        ^role -> :settled
        reread -> {:changed, reread}
      end
    else
      _unsettled -> :unsettled
    end
  end

  defp leader_first(server_ids, leader), do: [leader | List.delete(server_ids, leader)]

  # What remained of the budget when a wait began, and never more (see `ra_add_member/4`).
  defp wait_budget(ctx) do
    remaining_ms =
      case ctx.budget.() do
        {:ok, :infinity} -> @unbounded_wait_ms
        {:ok, remaining_ms} -> remaining_ms
        :expired -> 0
      end

    capped_budget(ctx.budget, System.monotonic_time(:millisecond) + remaining_ms)
  end

  # Runs `step` every `poll_ms` until it is done or `budget` expires: past the wait's own deadline that
  # is `deadline_error`, and the lease lost only when the run's budget has expired too.
  defp wait(ctx, budget, deadline_error, step) do
    case budget.() do
      {:ok, _remaining} ->
        case step.() do
          {:done, result} ->
            result

          :again ->
            Process.sleep(ctx.poll_ms)
            wait(ctx, budget, deadline_error, step)
        end

      :expired ->
        case ctx.budget.() do
          {:ok, _remaining} -> {:error, deadline_error}
          :expired -> {:error, :lease_expired}
        end
    end
  end

  # Runs `start_local_member/7` on `new_node`, bounded by the budget, and checks every uid it answers.
  defp start_local(ctx, mode, expected_uid, new_uid) do
    with {:ok, timeout} <- request_timeout(ctx.budget, ctx.start_timeout_ms) do
      args = [mode, ctx.server_id, expected_uid, new_uid, ctx.server_ids, timeout]

      ctx.erpc
      |> safe_erpc(ctx.node, __MODULE__, :start_local_member, args, timeout)
      |> started(ctx)
    end
  end

  defp started({kind, uid} = result, ctx) when kind in [:resumed, :created], do: checked_uid(result, uid, ctx)
  defp started({:other, uid, liveness} = result, ctx) when liveness == :stopped, do: checked_uid(result, uid, ctx)
  defp started({:other, uid, {:running, _membership}} = result, ctx), do: checked_uid(result, uid, ctx)
  defp started({:error, _reason} = error, _ctx), do: error
  defp started(other, _ctx), do: {:error, {:unexpected_answer, other}}

  defp checked_uid(result, uid, ctx) do
    with :ok <- check_uid(ctx, uid), do: {:ok, result}
  end

  @doc """
  Starts vnode member `server_id` on **this** node, the half of `ra_add_member/4` that runs on the new
  member's node (through `:erpc`), so that what it reads and what it does are one step there. Never
  restarts a server registered under another uid than `expected_uid` (`nil` accepts any, for a member of
  the group's initial membership), never creates over a registered name, and deletes only in
  `:replace_uncounted`, a server registered under `expected_uid` that is stopped or believes itself a
  voter or a non-voter.

  By `mode`:

    * `:resume_only`: resumes the registered server; `{:error, :unregistered}` when there is none.
    * `:resume_or_create`: the same, but with none registered, creates it as promotable under `new_uid`.
    * `:replace_uncounted`: deletes the server registered under `expected_uid` (stopping it first when it
      runs, bounded by `timeout`) and creates it as promotable under `new_uid`. One that believes itself
      promotable, or whose role is not known yet, is left untouched. The caller has confirmed, in a
      settled read, that the group does not count `expected_uid`.

  Answers `{:resumed, uid}`, `{:created, uid}`, `{:other, uid, liveness}` for a registered server it left
  untouched (`:stopped`, or `{:running, membership}` with the membership the server gives itself, read
  without calling it), or `{:error, reason}`.

  Seams, defaulting to live `ra`: `:uid_of` (`(name) -> uid | :undefined`), `:restart`, `:start_server`
  (as `:ra.start_server/5`), `:force_delete` (`(system, server_id, timeout) -> term`) and `:key_metrics`
  (`(server_id) -> map`).
  """
  @spec start_local_member(
          :resume_only | :resume_or_create | :replace_uncounted,
          RaCluster.server_id(),
          binary() | nil,
          binary() | nil,
          [RaCluster.server_id()],
          timeout(),
          keyword()
        ) :: start_result()
  def start_local_member(mode, {name, _node} = server_id, expected_uid, new_uid, server_ids, timeout, ra \\ []) do
    uid_of = Keyword.get(ra, :uid_of, &:ra_directory.uid_of(@system, &1))

    case uid_of.(name) do
      :undefined ->
        create_unregistered(mode, server_id, new_uid, server_ids, ra)

      ^expected_uid when mode == :replace_uncounted ->
        replace_registered(server_id, expected_uid, new_uid, server_ids, timeout, ra)

      uid when mode != :replace_uncounted and (expected_uid == nil or uid == expected_uid) ->
        resume_registered(server_id, uid, ra)

      uid ->
        {:other, uid, liveness(server_id, ra)}
    end
  end

  defp create_unregistered(:resume_only, _server_id, _new_uid, _server_ids, _ra), do: {:error, :unregistered}

  defp create_unregistered(_mode, server_id, new_uid, server_ids, ra) do
    case create(server_id, new_uid, server_ids, ra) do
      :ok -> {:created, new_uid}
      {:error, reason} -> if registered_meanwhile?(reason), do: registered_as(server_id, ra), else: {:error, reason}
    end
  end

  defp replace_registered(server_id, old_uid, new_uid, server_ids, timeout, ra) do
    force_delete = Keyword.get(ra, :force_delete, &:ra.force_delete_server/3)

    with :replaceable <- replaceable(liveness(server_id, ra)),
         :ok <- force_delete.(@system, server_id, timeout),
         :ok <- create(server_id, new_uid, server_ids, ra) do
      {:created, new_uid}
    else
      {:keep, running} -> {:other, old_uid, running}
      {:error, _reason} = error -> error
      other -> {:error, other}
    end
  end

  # A server reused, or read again, rather than deleted: one that believes itself promotable, or whose
  # role is not known yet.
  defp replaceable({:running, membership} = running) when membership in [:promotable, :unknown], do: {:keep, running}
  defp replaceable(_stopped_or_counting_itself), do: :replaceable

  defp resume_registered(server_id, uid, ra) do
    restart = Keyword.get(ra, :restart, &:ra.restart_server/2)

    case RaResume.resume_or(@system, server_id, fn -> {:error, :unregistered} end, restart) do
      :ok -> {:resumed, uid}
      {:error, _reason} = error -> error
    end
  end

  defp create({vnode_id, _node} = server_id, uid, server_ids, ra) do
    start_server = Keyword.get(ra, :start_server, &:ra.start_server/5)
    start_server.(@system, vnode_id, %{id: server_id, uid: uid, membership: :promotable}, @machine, server_ids)
  end

  # A start that lost a race with another one for the same name: answer what is registered now.
  defp registered_as({name, _node} = server_id, ra) do
    uid_of = Keyword.get(ra, :uid_of, &:ra_directory.uid_of(@system, &1))

    case uid_of.(name) do
      :undefined -> {:error, :not_new}
      uid -> {:other, uid, liveness(server_id, ra)}
    end
  end

  defp registered_meanwhile?(:not_new), do: true
  defp registered_meanwhile?(reason), do: already_started?(reason)

  # Whether the server runs, and the membership it gives itself, read from ra's local state table without
  # calling the server (`:ra.key_metrics/1`).
  defp liveness(server_id, ra) do
    key_metrics = Keyword.get(ra, :key_metrics, &:ra.key_metrics/1)

    case key_metrics.(server_id) do
      %{state: :noproc} -> :stopped
      %{membership: membership} when membership in [:voter, :promotable, :non_voter] -> {:running, membership}
      _unknown -> {:running, :unknown}
    end
  catch
    _kind, _reason -> {:running, :unknown}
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
    budget = Keyword.get(opts, :budget, &no_budget/0)
    server_ids = Enum.map(current_members, &{vnode_id, &1})
    target = {vnode_id, leaving_node}

    change_membership(budget, fn ->
      one_member_at_a_time(server_ids, budget, &leave_then_delete(leave, stop, &1, target, &2), leave_moves_on(), true)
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

  # Sends a request to one member at a time, moving to the next only on the answers ra itself moves on
  # for (the member is not running, or could not be reached), and bounding each by the budget. ra would do
  # the same given the whole list, but with its full timeout for every member it tries: with three members
  # a request could then be sent twice more after the budget had run out. Here the budget is read before
  # each one, so nothing is sent once it has expired.
  #
  # The errors that move on are `Malachi.Cluster.RaCluster`'s, the answers of a member that could not take
  # the request. A timeout moves on too when `timeouts_move_on?` says so: for a role read, which is safe to
  # send twice, and for a leave, which a second send hears as already done. Never for a promotable join:
  # one that timed out may still be appended, and a second one sent after it would set the member's
  # promotion target again (`ra_add_member/4`).
  defp join_moves_on, do: RaCluster.unreached_errors()

  # A leave does not move on for `:system_not_started`: the leave-and-delete also answers it when the leave
  # committed and only the delete found no ra system on the member's node (`after_committed_leave/1`), and
  # sending that leave again elsewhere would be heard as `not_member`.
  defp leave_moves_on, do: RaCluster.unreached_errors() -- [:system_not_started]

  defp one_member_at_a_time([], _budget, _request, _move_on, _timeouts_move_on?), do: {:error, :no_members}

  defp one_member_at_a_time([server_id | rest], budget, request, move_on, timeouts_move_on?) do
    with {:ok, timeout} <- request_timeout(budget, @membership_timeout_ms) do
      answer = request.(server_id, timeout)

      if rest != [] and move_on?(answer, move_on, timeouts_move_on?) do
        one_member_at_a_time(rest, budget, request, move_on, timeouts_move_on?)
      else
        answer
      end
    end
  end

  defp move_on?({:timeout, _server}, _move_on, timeouts_move_on?), do: timeouts_move_on?
  defp move_on?(:timeout, _move_on, timeouts_move_on?), do: timeouts_move_on?
  defp move_on?({:error, reason}, move_on, _timeouts_move_on?), do: reason in move_on
  defp move_on?(_answer, _move_on, _timeouts_move_on?), do: false

  # :erpc.call raises on rpc/node errors and on its timeout; normalize to {:error, _} so callers see a
  # uniform result. A timeout abandons the call but not the start on the remote node, which may still
  # finish: `start_local_member/7` then left a server the next add finds registered.
  defp safe_erpc(erpc, node, module, fun, args, timeout) do
    safe_call(fn -> erpc.(node, module, fun, args, timeout) end)
  end

  defp safe_call(call) do
    call.()
  catch
    kind, reason -> {:error, {kind, reason}}
  end
end
