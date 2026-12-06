defmodule Malachi.Cluster.RebalanceCoordinator do
  @moduledoc """
  The manual **plan/commit** coordinator for dynamic rebalancing (R3-b). An operator calls `plan/1` to
  see the changes that would move each vnode to the placement desired over the live membership, then
  `commit/1` to apply them. Commit is **never automatic**, nothing moves until the operator asks.

  It is a GenServer so commits serialize (one at a time) and it holds the wiring; the world is reached
  through seams, so it is testable without ra or a real lease:

    * `:plan_fun` - `(-> plan)`, the current rebalancing plan (wired to `Malachi.Application.live_rebalance_plan/5`);
    * `:add_member` / `:remove_member` - the `Malachi.Cluster.Rebalance` member ops (wired to `ra_*`);
    * `:lease` - `Rebalance.lease()`, the lease with its fencing token and how long it still counts as
      held (wired to `LeaseHolder.lease_deadline/1`). `commit/1` takes the token before it computes the
      plan, and `Rebalance.apply_plan/5` runs that plan only under that same token, stopping at the first
      step where this node no longer holds it.
    * `:lease_work` - optional `Malachi.Cluster.LeaseWork` options (a test's own marker); in production the
      node's marker. A commit sends joins and leaves no store fences, so it runs as lease work
      (`Malachi.Cluster.LeaseWork.run/2`), lease read included, and the holder does not hand the lease back
      while its tail can still land;
    * `:name` - optional registered name.

  `commit/1` returns `Rebalance.apply_plan/5`'s result: `{:ok, applied}`, `{:error, {applied, failure}}`
  (with `{:lost_lease, step}` as the failure when the lease ran out mid-commit), or `{:error, :not_leader}`
  when this node does not hold the lease.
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

  @impl true
  def init(opts) do
    state = %{
      plan_fun: Keyword.fetch!(opts, :plan_fun),
      add_member: Keyword.fetch!(opts, :add_member),
      remove_member: Keyword.fetch!(opts, :remove_member),
      lease: Keyword.fetch!(opts, :lease),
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
