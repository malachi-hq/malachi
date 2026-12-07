defmodule Malachi.Cluster.RebalanceCoordinator do
  @moduledoc """
  The manual **plan/commit** coordinator for dynamic rebalancing (R3-b). An operator calls `plan/1` to
  see the changes that would move each vnode to the placement desired over the live membership, then
  `commit/1` to apply them. Commit is **never automatic**, nothing moves until the operator asks.

  It is a GenServer so commits serialize (one at a time) and it holds the wiring; the world is reached
  through seams, so it is testable without ra or a real lease:

    * `:plan_fun` - `(-> plan)`, the current rebalancing plan (wired to `Malachi.Application.rebalance_plan_now/4`);
    * `:add_member` / `:remove_member` - the `Malachi.Cluster.Rebalance` member ops (wired to `ra_*`);
    * `:lease` - `Rebalance.lease()`, the lease with its fencing token and how long it still counts as
      held (wired to `LeaseHolder.lease_deadline/1`). `commit/1` takes the token before it computes the
      plan, and `Rebalance.apply_plan/5` runs that plan only under that same token, stopping at the first
      step where this node no longer holds it.
    * `:repair_plan_fun` - `(-> [Rebalance.repair()])`, the counted members whose server is not the one
      their group expects (wired to `Malachi.Application.repair_plan_now/2`; default: none);
    * `:repair_member` - the `Malachi.Cluster.Rebalance` member op that repairs one
      (`Malachi.Cluster.VnodeMember.repair_member/4`; default: none to run);
    * `:lease_work` - optional `Malachi.Cluster.LeaseWork` options (a test's own marker); in production the
      node's marker. A commit sends joins and leaves no store fences, so it runs as lease work
      (`Malachi.Cluster.LeaseWork.run/2`), lease read included, and the holder does not hand the lease back
      while its tail can still land;
    * `:name` - optional registered name.

  `commit/1` returns `Rebalance.apply_plan/5`'s result: `{:ok, applied}`, `{:error, {applied, failure}}`
  (with `{:lost_lease, step}` as the failure when the lease ran out mid-commit), or `{:error, :not_leader}`
  when this node does not hold the lease.

  `repair/1` runs `Rebalance.apply_repairs/4` the same way, in this same process, so a repair never runs
  while a commit does, and never against a plan's change half applied.
  """

  use GenServer

  alias Malachi.Cluster.LeaseWork
  alias Malachi.Cluster.Rebalance

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    {gen_server_opts, opts} = Keyword.split(opts, [:name])
    GenServer.start_link(__MODULE__, opts, gen_server_opts)
  end

  @doc "The rebalancing plan for the live cluster (computes, does not apply)."
  @spec plan(GenServer.server()) :: [Rebalance.change()]
  def plan(server), do: GenServer.call(server, :plan)

  @doc """
  Commits the current plan under the lease: refuses with `{:error, :not_leader}` unless this node holds
  the lease, otherwise runs `Rebalance.apply_plan/5` fail-fast. May take a while (it moves vnodes), so it
  uses an infinite call timeout and serializes with other commits.
  """
  @spec commit(GenServer.server()) ::
          {:ok, [atom()]} | {:error, {[atom()], Rebalance.failure()}} | {:error, :not_leader}
  def commit(server), do: GenServer.call(server, :commit, :infinity)

  @doc """
  Repairs, under the lease, the counted members whose server is not the one their group expects
  (`Rebalance.apply_repairs/4`), serialized with commits. Refuses with `{:error, :not_leader}` unless this
  node holds the lease.

  Only a pass that has members to repair runs as lease work (`Malachi.Cluster.LeaseWork`): listing them
  reads, and sends no membership change, so a pass that finds nothing to repair leaves the lease free to
  be handed back on shutdown. A pass with repairs keeps it for one request tail after it ends, as a commit
  does.
  """
  @spec repair(GenServer.server()) ::
          {:ok, Rebalance.repair_report()}
          | {:error, {:lost_lease, Rebalance.repair_report()}}
          | {:error, :not_leader}
  def repair(server), do: GenServer.call(server, :repair, :infinity)

  @impl true
  def init(opts) do
    state = %{
      plan_fun: Keyword.fetch!(opts, :plan_fun),
      add_member: Keyword.fetch!(opts, :add_member),
      remove_member: Keyword.fetch!(opts, :remove_member),
      lease: Keyword.fetch!(opts, :lease),
      repair_plan_fun: Keyword.get(opts, :repair_plan_fun, fn -> [] end),
      repair_member: Keyword.get(opts, :repair_member, fn _vnode_id, _node, _budget -> :ok end),
      lease_work: Keyword.get(opts, :lease_work, [])
    }

    {:ok, state}
  end

  @impl true
  def handle_call(:plan, _from, state) do
    {:reply, state.plan_fun.(), state}
  end

  @impl true
  def handle_call(:commit, _from, state) do
    {:reply, LeaseWork.run(fn -> commit_plan(state) end, state.lease_work), state}
  end

  @impl true
  def handle_call(:repair, _from, state) do
    {:reply, repair_members(state), state}
  end

  defp repair_members(state) do
    case state.lease.() do
      # the repairs are fenced by the token read before they are listed, as a plan is
      {:ok, fence, _remaining_ms} -> apply_repairs(state, state.repair_plan_fun.(), fence)
      :error -> {:error, :not_leader}
    end
  end

  defp apply_repairs(_state, [], _fence), do: {:ok, %{repaired: [], failed: []}}

  defp apply_repairs(state, repairs, fence) do
    LeaseWork.run(
      fn -> Rebalance.apply_repairs(repairs, state.repair_member, state.lease, fence) end,
      state.lease_work
    )
  end

  defp commit_plan(state) do
    case state.lease.() do
      # the plan is fenced by the token it was computed under, read before it is computed
      {:ok, fence, _remaining_ms} ->
        Rebalance.apply_plan(state.plan_fun.(), state.add_member, state.remove_member, state.lease, fence)

      # not computing a plan this node may not apply
      :error ->
        {:error, :not_leader}
    end
  end
end
