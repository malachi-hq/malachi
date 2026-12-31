defmodule Malachi.Cluster.ServingGate do
  @moduledoc """
  The point of the boot a node joining a running control plane waits at, until it is a member of it.

  A node that starts every control-plane store it ever ran (a restart) passes at once, and so does a node
  alone: the boot goes on as it always did. A member that holds nothing yet (`:forming`) is no such start: its
  group may never have elected a leader, so the node waits, as a joiner does, until a leader writes to it. A node
  that has served (its ring member was written to, or it holds segment directories) does not wait for that on
  the stores started before the gate (users, lockouts, ACLs, storage policies, cluster flags): it served without
  them, and holding it would stop an upgrade at its first node. An empty member of the ring, the unsharded
  metadata or the lease holds it all the same. A **joiner**, a node with peers that lacks a member of one of the
  stores every clustered node runs (users, lockouts, ACLs, storage policies, cluster flags, and when clustered
  the ring and either the unsharded metadata or the lease), does not serve until a member has added it
  (`Malachi.Cluster.ControlPlaneGrowth`). A node restarted between two admissions is one too, so it never forms
  a store the cluster already runs. The boot (`Malachi.Application.start/2`)
  starts what every node needs to be admitted (`ra`, the stores' reconcilers, the task supervisor), then
  waits here, and only then starts what serves: the authentication with its default users, the log stack
  with its ring seed and its broker, the client acceptor and the HTTP port. So a joiner never
  seeds a user or a ring over a cluster that has them, never starts a broker over a metadata member it does
  not have, and refuses client connections until it can serve them.

  It passes once every one of those stores has a local voter, and every store formed later in the boot (the
  ring, the unsharded metadata, the lease) either has one or is registered by no node (`:none`), which the
  boot's own path then forms. Of the unsharded metadata and the lease, a control plane runs one
  (`Malachi.Cluster.ControlPlaneGrowth.alternative/2`): the other is not waited for once the one is registered,
  here or on a peer. While some configured node does not answer, a store none registers is waited
  for: silence never forms. Each pass asks the stores still missing of every node at once, forms, on the former
  (`Malachi.Cluster.ControlPlaneGrowth.former/1`), the ones every node answered for and none registers, and asks every member to reconcile at once
  (`Malachi.Cluster.ControlPlaneGrowth.nudge/2`), so an admission does not wait for the members' next tick. It
  logs once per store what it waits for.

  While it waits, a joiner already runs its membership and its replication server, advertised as neither
  serving nor a replica target (`Malachi.Cluster.ServingRole`). Once it registers the ring and the unsharded
  metadata or the lease, the stores that own the segment directories a replica creates, it becomes a replica
  target (`:on_target`): the other brokers place replicas on it and the heal copies to it, before it serves,
  and a restart from then on finds the stores those directories belong to.
  """

  require Logger

  alias Malachi.Cluster.ControlPlaneGrowth
  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.VnodeRegistrations
  alias Malachi.I18n
  alias Malachi.Storage.DataDirGuard

  @system :default
  @log_ring Malachi.LogRing
  @poll_ms 1_000
  @nudge_ms 10_000

  @doc """
  What the stores started before the gate are started with on a node with peers (`Malachi.Cluster.RaCluster.start/4`):
  `:registered` for one this node registers, and the probe's verdict on each it never started, asked once of every
  configured node at the start of the boot. `%{}` for a node alone: nothing to decide. Seams: `:probe` (the probe `Malachi.Cluster.ControlPlaneGrowth.probe/4` passes on) and
  `:registered?` (`(name -> boolean)`).
  """
  @spec boot_verdicts(atom() | nil, [node()], keyword()) :: %{atom() => RaCluster.verdict()}
  def boot_verdicts(cluster, nodes, opts \\ []) do
    peers = peers(nodes)
    registered? = Keyword.get(opts, :registered?, &registered?/1)
    early = for {name, _machine, false} <- ControlPlaneGrowth.stores(cluster), do: name

    if peers == [] do
      %{}
    else
      {registered, missing} = Enum.split_with(early, registered?)
      Map.merge(Map.new(registered, &{&1, :registered}), missing_verdicts(missing, peers, opts))
    end
  end

  defp missing_verdicts([], _peers, _opts), do: %{}

  defp missing_verdicts(missing, peers, opts) do
    {verdicts, failed} =
      ControlPlaneGrowth.probe(missing, peers, ControlPlaneGrowth.ask_timeout_ms(), Keyword.get(opts, :probe))

    _ = VnodeRegistrations.warn_failures(failed, %{}, :control_plane_formation_silent)
    verdicts
  end

  @doc """
  Whether this node must wait at the gate: it has peers and lacks a voter of a store every clustered node runs.
  A voter whose log is still empty (`:forming`) does not count, since no leader ever wrote to it, unless the
  store is one started before the gate and this node has served before (see the moduledoc).
  A member that runs and has not reported its role yet (`ra`'s `unknown`, right after a restart) counts as one,
  so a restart passes at once.
  """
  @spec joiner?(atom() | nil, [node()], keyword()) :: boolean()
  def joiner?(cluster, nodes, opts \\ []) do
    peers(nodes) != [] and pending(cluster, gate_role(opts), &passes?/1) != []
  end

  # This node's role in a store as the gate counts it: a store started before the gate that no leader ever wrote to
  # does not hold a node that has served. Asked again on every read, since a ring member just resumed reports its
  # role only once it has read its log.
  defp gate_role(opts) do
    role = Keyword.get(opts, :role, &local_role/1)
    served? = Keyword.get(opts, :served?, &served?/0)
    early = ControlPlaneGrowth.names(nil)

    fn name ->
      case role.(name) do
        :forming -> if name in early and served?.(), do: :voter, else: :forming
        role -> role
      end
    end
  end

  # The ring is formed only by a node past this gate, so a member of it that holds something says the cluster was
  # formed. It is started after the gate, so it is resumed to be read.
  defp served? do
    ring = {@log_ring, node()}

    DataDirGuard.holds_segments?(Malachi.Application.log_data_dir()) == true or
      (registered?(@log_ring) and RaCluster.resume(ring) == :ok and local_role(@log_ring) == :voter)
  end

  @doc """
  Waits until this node may serve (see the moduledoc), and answers `:ok` at once when it is not a joiner.

  Options: `:role` (`(name -> role)`, this node's role in a store, `local_role/1`), `:probe` (as on `Malachi.Cluster.ControlPlaneGrowth.probe/4`), `:start` (`(machine, name,
  nodes, verdict) -> term`, how a store is formed or joined, `Malachi.Cluster.RaCluster.start/4`), `:nudge`
  (`([node] -> any)`), `:on_target` (`(-> any)`, called once while waiting, when this node registers every store
  formed later in the boot that its control plane runs; nothing by default), `:served?` (`(-> boolean)`, whether this
  node has served before), `:poll_ms` (default 1000) and `:nudge_ms` (default 10000).
  """
  @spec await(atom() | nil, [node()], keyword()) :: :ok
  def await(cluster, nodes, opts \\ []) do
    if joiner?(cluster, nodes, opts) do
      wait(cluster, nodes, opts, %{logged: MapSet.new(), nudged_at: nil, targeted?: false})
      Logger.info(I18n.t(:control_plane_serving))
    end

    :ok
  end

  defp wait(cluster, nodes, opts, state) do
    role = gate_role(opts)
    state = target(state, cluster, role, opts)

    pending = pending(cluster, role, &(&1 == :voter))

    {verdicts, _failed} =
      ControlPlaneGrowth.probe(
        Enum.map(pending, &elem(&1, 0)),
        peers(nodes),
        ControlPlaneGrowth.ask_timeout_ms(),
        Keyword.get(opts, :probe)
      )

    waiting =
      Enum.reject(pending, fn {name, _machine, _late?} = store ->
        stands_in?(cluster, name, verdicts) or settled?(store, Map.fetch!(verdicts, name), nodes, opts)
      end)

    if waiting == [] do
      :ok
    else
      state = state |> log_waiting(waiting, verdicts, nodes, role) |> nudge(waiting, verdicts, opts)
      Process.sleep(Keyword.get(opts, :poll_ms, @poll_ms))
      wait(cluster, nodes, opts, state)
    end
  end

  # Once, when this node registers every store formed later in the boot that its control plane runs (the ring, and
  # the unsharded metadata or the lease): the ones a segment directory belongs to.
  defp target(%{targeted?: true} = state, _cluster, _role, _opts), do: state

  defp target(state, cluster, role, opts) do
    registered? =
      Enum.all?(ControlPlaneGrowth.stores(cluster), fn {name, _machine, late?} ->
        not late? or role.(name) not in [:unregistered, :forming] or alternative_here?(cluster, name, role)
      end)

    if registered? do
      _ = Keyword.get(opts, :on_target, fn -> :ok end).()
      %{state | targeted?: true}
    else
      state
    end
  end

  # The stores this node lacks a member of that `held?` does not accept, leaving out the one of the unsharded
  # metadata and the lease whose alternative this node registers: the control plane runs that one.
  defp pending(cluster, role, held?) do
    for {name, _machine, _late?} = store <- ControlPlaneGrowth.stores(cluster),
        not held?.(role.(name)),
        not alternative_here?(cluster, name, role),
        do: store
  end

  defp alternative_here?(cluster, name, role) do
    case ControlPlaneGrowth.alternative(cluster, name) do
      nil -> false
      alternative -> role.(alternative) != :unregistered
    end
  end

  # Of the unsharded metadata and the lease, the one no node registers while a peer registers the other: the
  # control plane runs the other one, so this one is never formed and not waited for.
  defp stands_in?(cluster, name, verdicts) do
    with alternative when not is_nil(alternative) <- ControlPlaneGrowth.alternative(cluster, name),
         {:registered, _holders} <- Map.get(verdicts, alternative) do
      not match?({:registered, _holders}, Map.fetch!(verdicts, name))
    else
      _not_found -> false
    end
  end

  # A store formed later in the boot needs no voter here when no node registers it: the boot's path forms it.
  defp settled?({_name, _machine, true}, :none, _nodes, _opts), do: true

  defp settled?({name, machine, _late?}, verdict, nodes, opts) do
    role = gate_role(opts)

    if match?({:silent, _}, verdict) do
      false
    else
      start = Keyword.get(opts, :start, &RaCluster.start/4)
      _ = start.(machine, name, nodes, verdict)
      role.(name) == :voter
    end
  end

  defp log_waiting(state, waiting, verdicts, nodes, role) do
    Enum.reduce(waiting, state, fn {name, _machine, _late?}, state ->
      reason =
        if role.(name) == :forming,
          do: :leader,
          else: waiting_reason(Map.fetch!(verdicts, name), ControlPlaneGrowth.former(nodes))

      key = {name, reason}

      if MapSet.member?(state.logged, key) do
        state
      else
        warn_waiting(key, Map.fetch!(verdicts, name))
        %{state | logged: MapSet.put(state.logged, key)}
      end
    end)
  end

  defp waiting_reason({:registered, [_member | _]}, _former), do: :admission
  defp waiting_reason(:none, former) when former != node(), do: {:former, former}
  defp waiting_reason(_silent_or_none, _former), do: :formation

  defp warn_waiting({name, :admission}, {:registered, [member | _]}),
    do: Logger.warning(I18n.t(:control_plane_awaiting_admission, store: inspect(name), member: inspect(member)))

  defp warn_waiting({name, {:former, former}}, :none),
    do: Logger.warning(I18n.t(:control_plane_awaiting_former, store: inspect(name), former: inspect(former)))

  defp warn_waiting({name, :leader}, _verdict),
    do: Logger.warning(I18n.t(:control_plane_awaiting_leader, store: inspect(name)))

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

  defp passes?(role), do: role in [:voter, :unknown]

  defp peers(nodes), do: nodes |> Enum.uniq() |> List.delete(node())

  defp registered?(name), do: :ra_directory.uid_of(@system, name) != :undefined

  @doc """
  This node's role in the store `name`, from `ra`'s local view: `:unregistered` when it never started a member
  of it, `:forming` for a voter whose log holds nothing, not even what a leader writes when it is elected,
  otherwise what its member believes (`:unknown` while it starts or when it is stopped).
  """
  @spec local_role(atom()) :: :voter | :forming | :promotable | :non_voter | :unknown | :unregistered
  def local_role(name) do
    if registered?(name) do
      case :ra.key_metrics({name, node()}) do
        # `ra` publishes the role of a member only after it read its log, so a restarted one is never taken for new.
        %{membership: :voter, last_index: 0} -> :forming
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
