defmodule Malachi.Cluster.GroupRecoveryWorker do
  @moduledoc """
  Watches the control plane's static stores while they form, on the one node that forms them
  (`Malachi.Cluster.ControlPlaneGrowth.former/1`), and completes the ones whose formation stopped halfway
  (`Malachi.Cluster.GroupRecovery`).

  It starts before the serving gate (`Malachi.Cluster.ServingGate`), since a node held there is one of the nodes
  that need it, and **stops for good** once every store this control plane runs has a leader and something
  committed: from then on each group finds its leader by itself. A cluster that is already formed therefore runs it
  for one pass, which reads only this node for the stores the control plane runs, and asks every node once about
  the one it does not run (the unsharded metadata or the lease).

  A state that recovery leaves alone and that nothing else will change is logged once, and only when two passes in
  a row see it, so a restart whose nodes are still electing a leader says nothing.
  """
  use GenServer, restart: :transient

  require Logger

  alias Malachi.Cluster.ControlPlaneGrowth
  alias Malachi.Cluster.GroupRecovery
  alias Malachi.Cluster.PeriodicWorker
  alias Malachi.I18n

  @default_interval 5_000

  @doc """
  The worker's child for the control plane `cluster` over `nodes`: none on a node alone, or on one that is not the
  former.
  """
  @spec children(atom() | nil, [node()]) :: [{module(), keyword()}]
  def children(cluster, nodes) do
    if Enum.uniq(nodes) != [node()] and ControlPlaneGrowth.former(nodes) == node(),
      do: [{__MODULE__, cluster: cluster, nodes: nodes}],
      else: []
  end

  @doc """
  Options: `:cluster` (the metadata cluster, `nil` without a control plane), `:nodes` (the configured nodes),
  `:interval` (default 5000 ms), `:name`, and the seam `:recover` (`(machine, name, nodes) -> answer`,
  `Malachi.Cluster.GroupRecovery.run_alone/3`).
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts), do: GenServer.start_link(__MODULE__, opts, name: Keyword.get(opts, :name, __MODULE__))

  @impl true
  def init(opts) do
    state =
      Map.merge(PeriodicWorker.new(opts, :group_recovery, @default_interval, :group_recovery_interval), %{
        cluster: Keyword.fetch!(opts, :cluster),
        nodes: Keyword.fetch!(opts, :nodes),
        recover: Keyword.get(opts, :recover, &GroupRecovery.run_alone/3),
        seen: %{},
        warned: MapSet.new()
      })

    PeriodicWorker.schedule(state)
    {:ok, state}
  end

  @impl true
  def handle_call(message, _from, state), do: PeriodicWorker.unknown_call(state, message)

  @impl true
  def handle_cast(message, state), do: PeriodicWorker.unknown_cast(state, message)

  @impl true
  def handle_info(:tick, state) do
    stores = ControlPlaneGrowth.stores(state.cluster)
    answers = Map.new(stores, fn {name, machine, _late?} -> {name, state.recover.(machine, name, state.nodes)} end)

    if Enum.all?(answers, fn {name, answer} -> answer == :settled or stood_in?(state.cluster, name, answers) end),
      do: {:stop, :normal, state},
      else: PeriodicWorker.tick(state, &report(&1, answers))
  end

  def handle_info(message, state), do: PeriodicWorker.unknown_info(state, message)

  # Of the unsharded metadata and the lease, a control plane runs one: the other never exists.
  defp stood_in?(cluster, name, answers) do
    alternative = ControlPlaneGrowth.alternative(cluster, name)
    alternative != nil and answers[alternative] == :settled
  end

  defp report(state, answers) do
    state = Enum.reduce(answers, state, fn {name, answer}, state -> report_one(state, name, answer) end)
    %{state | seen: answers}
  end

  defp report_one(state, name, {:completed, created}) do
    Logger.warning(I18n.t(:control_plane_group_completed, store: inspect(name), nodes: inspect(created)))
    state
  end

  defp report_one(state, name, answer) do
    warning = warning(name, answer)

    if warning != nil and state.seen[name] == answer and not MapSet.member?(state.warned, warning) do
      {key, bindings} = warning
      Logger.warning(I18n.t(key, bindings))
      %{state | warned: MapSet.put(state.warned, warning)}
    else
      state
    end
  end

  # The message key and its bindings, `nil` for a state that passes by itself.
  defp warning(name, {:refuse, :held, holders, missing}),
    do: {:control_plane_group_held, store: inspect(name), nodes: inspect(holders), missing: inspect(missing)}

  defp warning(name, {:refuse, {:segments, nodes}, holders, missing}) do
    {:control_plane_group_segments,
     store: inspect(name), nodes: inspect(holders), missing: inspect(missing), segments: inspect(nodes)}
  end

  defp warning(name, {:wait, {:silent, nodes}}),
    do: {:control_plane_group_silent, store: inspect(name), nodes: inspect(nodes)}

  defp warning(name, {:wait, {:not_voter, nodes}}),
    do: {:control_plane_group_not_voter, store: inspect(name), nodes: inspect(nodes)}

  defp warning(name, {:wait, {:unread, unread}}),
    do: {:control_plane_group_unread, store: inspect(name), reason: inspect(unread)}

  defp warning(name, {:wait, {:group_differs, groups}}),
    do: {:control_plane_group_differs, store: inspect(name), nodes: inspect(groups)}

  defp warning(name, {:error, reason}),
    do: {:control_plane_group_not_completed, store: inspect(name), reason: inspect(reason)}

  defp warning(_name, _passing), do: nil
end
