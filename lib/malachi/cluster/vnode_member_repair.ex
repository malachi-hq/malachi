defmodule Malachi.Cluster.VnodeMemberRepair do
  @moduledoc """
  Keeps every metadata vnode's counted members backed by the server their group expects, on the lease
  holder. A periodic worker: on each tick, when this node holds the lease, it asks the rebalance
  coordinator to repair the members its group counts but whose server is not there
  (`Malachi.Cluster.RebalanceCoordinator.repair/1`), which runs `Malachi.Cluster.Rebalance.apply_repairs/4`
  under the lease, in the same process as the commits of rebalancing plans, so a repair and a plan never
  change one vnode's membership at once.

  What is repaired, and why it goes through a demotion rather than a fresh voter, is on
  `Malachi.Cluster.VnodeMember.repair_member/4`. Unlike rebalancing, this is always on: a counted member
  with no server takes the vnode's quorum down by one for as long as it lasts, and only a membership
  change brings it back.

  It never touches a segment replica and never reads `Malachi.Cluster.MembershipServer`, so it shares
  nothing with a vnode's heal coordinator but the vnode's ra group, whose quorum a repair only restores.

  ## Options
    * `:repair_fun` - `(-> repair result)`, wired to `RebalanceCoordinator.repair/1`;
    * `:leader?` - `(-> boolean())`, whether this node holds the lease;
    * `:interval` - ms between passes (default 10_000, `:vnode_member_repair_interval_ms`);
    * `:name` - optional registered name.

  Each repaired member is logged; a failure is logged once per member and reason, until it changes.
  """

  use GenServer
  require Logger

  alias Malachi.Cluster.PeriodicWorker
  alias Malachi.I18n

  @default_interval 10_000

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    {gen_server_opts, opts} = Keyword.split(opts, [:name])
    GenServer.start_link(__MODULE__, opts, gen_server_opts)
  end

  @doc "Runs one pass now, bypassing the timer and the lease check (the coordinator checks the lease)."
  @spec repair_now(GenServer.server()) :: term()
  def repair_now(server), do: GenServer.call(server, :repair_now, :infinity)

  @impl true
  def init(opts) do
    state =
      Map.merge(
        PeriodicWorker.new(opts, :vnode_member_repair, @default_interval, :vnode_member_repair_interval_ms),
        %{
          repair_fun: Keyword.fetch!(opts, :repair_fun),
          leader?: Keyword.fetch!(opts, :leader?),
          failing: %{},
          last_result: nil
        }
      )

    PeriodicWorker.schedule(state)
    {:ok, state}
  end

  @impl true
  def handle_info(:tick, state), do: PeriodicWorker.tick(state, &run/1)
  def handle_info(message, state), do: PeriodicWorker.unknown_info(state, message)

  @impl true
  def handle_call(:repair_now, _from, state) do
    state = repair(state)
    {:reply, state.last_result, state}
  end

  def handle_call(message, _from, state), do: PeriodicWorker.unknown_call(state, message)

  # Nothing casts to this server; without this clause, `use GenServer` would stop it on the first cast.
  @impl true
  def handle_cast(message, state), do: PeriodicWorker.unknown_cast(state, message)

  defp run(state), do: if(state.leader?.(), do: repair(state), else: state)

  defp repair(state) do
    result = call_repair(state.repair_fun)
    %{state | last_result: result, failing: report(result, state.failing)}
  end

  # The coordinator can be down or restarting with the rest of its tree; that is a pass skipped, not a
  # reason to take this worker down with it.
  defp call_repair(repair_fun) do
    repair_fun.()
  catch
    :exit, reason -> {:error, {:coordinator_unavailable, reason}}
  end

  # Logs what changed since the last pass, and returns the failures now standing: one warning per member
  # and reason, again only when its reason changes or once it has been repaired and fails anew.
  defp report({:ok, report}, failing), do: log_report(report, failing)
  defp report({:error, {:lost_lease, report}}, failing), do: log_report(report, failing)
  defp report({:error, :not_leader}, failing), do: failing

  defp report({:error, reason}, failing) do
    if failing[:pass] != reason do
      Logger.warning(I18n.t(:vnode_member_repair_unavailable, reason: inspect(reason)))
    end

    Map.put(failing, :pass, reason)
  end

  defp log_report(%{repaired: repaired, failed: failed}, failing) do
    for {vnode_id, node} <- repaired do
      Logger.info(I18n.t(:vnode_member_repaired, vnode: inspect(vnode_id), node: inspect(node)))
    end

    Map.new(failed, fn {vnode_id, node, reason} ->
      if failing[{vnode_id, node}] != reason do
        Logger.warning(
          I18n.t(:vnode_member_repair_failed, vnode: inspect(vnode_id), node: inspect(node), reason: inspect(reason))
        )
      end

      {{vnode_id, node}, reason}
    end)
  end
end
