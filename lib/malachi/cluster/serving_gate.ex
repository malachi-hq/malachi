defmodule Malachi.Cluster.ServingGate do
  @moduledoc """
  The point of the boot a node joining a running control plane waits at, until it is a member of it.

  A node that starts every control-plane store it ever ran (a restart) passes at once, and so does a node
  alone: the boot goes on as it always did. A **joiner**, a node with peers that lacks a member of one of the
  stores every clustered node runs (users, lockouts, ACLs, storage policies, cluster flags), does not serve
  until a member has added it (`Malachi.Cluster.ControlPlaneGrowth`): the boot (`Malachi.Application.start/2`)
  starts what every node needs to be admitted (`ra`, the stores' reconcilers, the task supervisor), then
  waits here, and only then starts what serves: the authentication with its default users, the log stack
  with its ring seed and its broker, the client acceptor, the dashboard and the console. So a joiner never
  seeds a user or a ring over a cluster that has them, never starts a broker over a metadata member it does
  not have, and refuses client connections until it can serve them.

  It passes once every one of those stores has a local voter, and every store formed later in the boot (the
  ring, the unsharded metadata, the lease) either has one or is registered by no node (`:none`), which the
  boot's own path then forms. While some configured node does not answer, a store none registers is waited
  for: silence never forms. Each pass asks the stores still missing of every node at once, forms the ones
  every node answered for and none registers, and asks every member to reconcile at once
  (`Malachi.Cluster.ControlPlaneGrowth.nudge/2`), so an admission does not wait for the members' next tick. It
  logs once per store what it waits for.
  """

  require Logger

  alias Malachi.Cluster.ControlPlaneGrowth
  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.VnodeRegistrations
  alias Malachi.I18n

  @system :default
  @poll_ms 1_000
  @nudge_ms 10_000

  @doc """
  The probe's verdict on each store a node with peers never started, asked once of every configured node at
  the start of the boot, for the stores started before the gate. `%{}` for a node alone, or one that started
  every store before: nothing to decide. Seams: `:probe` (the probe `Malachi.Cluster.ControlPlaneGrowth.probe/4` passes on) and
  `:registered?` (`(name -> boolean)`).
  """
  @spec boot_verdicts(atom() | nil, [node()], keyword()) :: %{atom() => ControlPlaneGrowth.verdict()}
  def boot_verdicts(cluster, nodes, opts \\ []) do
    peers = peers(nodes)
    registered? = Keyword.get(opts, :registered?, &registered?/1)
    missing = for {name, _machine, false} <- ControlPlaneGrowth.stores(cluster), not registered?.(name), do: name

    if peers == [] or missing == [] do
      %{}
    else
      {verdicts, failed} =
        ControlPlaneGrowth.probe(missing, peers, ControlPlaneGrowth.ask_timeout_ms(), Keyword.get(opts, :probe))

      _ = VnodeRegistrations.warn_failures(failed, %{}, :control_plane_formation_silent)
      verdicts
    end
  end

  @doc """
  Whether this node must wait at the gate: it has peers and lacks a voter of a store every clustered node runs.
  A member that runs and has not reported its role yet (`ra`'s `unknown`, right after a restart) counts as one,
  so a restart passes at once.
  """
  @spec joiner?(atom() | nil, [node()], keyword()) :: boolean()
  def joiner?(cluster, nodes, opts \\ []) do
    role = Keyword.get(opts, :role, &local_role/1)
    peers(nodes) != [] and Enum.any?(early(cluster), &(not passes?(role.(&1))))
  end

  @doc """
  Waits until this node may serve (see the moduledoc), and answers `:ok` at once when it is not a joiner.

  Options: `:role` (`(name -> :voter | :promotable | :non_voter | :unknown | :unregistered)`, this node's role
  in a store), `:probe` (as on `Malachi.Cluster.ControlPlaneGrowth.probe/4`), `:start` (`(machine, name,
  nodes, verdict) -> term`, how a store is formed or joined, `Malachi.Cluster.RaCluster.start/4`), `:nudge`
  (`([node] -> any)`), `:poll_ms` (default 1000) and `:nudge_ms` (default 10000).
  """
  @spec await(atom() | nil, [node()], keyword()) :: :ok
  def await(cluster, nodes, opts \\ []) do
    if joiner?(cluster, nodes, opts) do
      wait(cluster, nodes, opts, %{logged: MapSet.new(), nudged_at: nil})
      Logger.info(I18n.t(:control_plane_serving))
    end

    :ok
  end

  defp wait(cluster, nodes, opts, state) do
    role = Keyword.get(opts, :role, &local_role/1)

    pending =
      for {name, _machine, _late?} = store <- ControlPlaneGrowth.stores(cluster), role.(name) != :voter, do: store

    {verdicts, _failed} =
      ControlPlaneGrowth.probe(
        Enum.map(pending, &elem(&1, 0)),
        peers(nodes),
        ControlPlaneGrowth.ask_timeout_ms(),
        Keyword.get(opts, :probe)
      )

    waiting = Enum.reject(pending, &settled?(&1, Map.fetch!(verdicts, elem(&1, 0)), nodes, opts))

    if waiting == [] do
      :ok
    else
      state = state |> log_waiting(waiting, verdicts) |> nudge(waiting, verdicts, opts)
      Process.sleep(Keyword.get(opts, :poll_ms, @poll_ms))
      wait(cluster, nodes, opts, state)
    end
  end

  # A store formed later in the boot needs no voter here when no node registers it: the boot's path forms it.
  defp settled?({_name, _machine, true}, :none, _nodes, _opts), do: true

  defp settled?({name, machine, _late?}, verdict, nodes, opts) do
    role = Keyword.get(opts, :role, &local_role/1)

    if match?({:silent, _}, verdict) do
      false
    else
      start = Keyword.get(opts, :start, &RaCluster.start/4)
      _ = start.(machine, name, nodes, verdict)
      role.(name) == :voter
    end
  end

  defp log_waiting(state, waiting, verdicts) do
    Enum.reduce(waiting, state, fn {name, _machine, _late?}, state ->
      key = {name, waiting_reason(Map.fetch!(verdicts, name))}

      if MapSet.member?(state.logged, key) do
        state
      else
        warn_waiting(key, Map.fetch!(verdicts, name))
        %{state | logged: MapSet.put(state.logged, key)}
      end
    end)
  end

  defp waiting_reason({:registered, [_member | _]}), do: :admission
  defp waiting_reason(_silent_or_none), do: :formation

  defp warn_waiting({name, :admission}, {:registered, [member | _]}),
    do: Logger.warning(I18n.t(:control_plane_awaiting_admission, store: inspect(name), member: inspect(member)))

  defp warn_waiting({name, :formation}, _verdict),
    do: Logger.warning(I18n.t(:control_plane_awaiting_formation, store: inspect(name)))

  defp nudge(state, waiting, verdicts, opts) do
    now = System.monotonic_time(:millisecond)
    due? = is_nil(state.nudged_at) or now - state.nudged_at >= Keyword.get(opts, :nudge_ms, @nudge_ms)

    members =
      for {name, _machine, _late?} <- waiting,
          {:registered, holders} <- [Map.fetch!(verdicts, name)],
          holder <- holders,
          uniq: true,
          do: holder

    if due? and members != [] do
      nudge = Keyword.get(opts, :nudge, &ControlPlaneGrowth.nudge/1)
      _ = nudge.(members)
      %{state | nudged_at: now}
    else
      state
    end
  end

  defp early(cluster), do: for({name, _machine, false} <- ControlPlaneGrowth.stores(cluster), do: name)

  defp passes?(role), do: role in [:voter, :unknown]

  defp peers(nodes), do: nodes |> Enum.uniq() |> List.delete(node())

  defp registered?(name), do: :ra_directory.uid_of(@system, name) != :undefined

  @doc """
  This node's role in the store `name`, from `ra`'s local view: `:unregistered` when it never started a member
  of it, otherwise what its member believes (`:unknown` while it starts or when it is stopped).
  """
  @spec local_role(atom()) :: :voter | :promotable | :non_voter | :unknown | :unregistered
  def local_role(name) do
    if registered?(name) do
      case :ra.key_metrics({name, node()}) do
        %{membership: membership} when membership in [:voter, :promotable, :non_voter] -> membership
        _starting_or_stopped -> :unknown
      end
    else
      :unregistered
    end
  catch
    _kind, _reason -> :unknown
  end
end
