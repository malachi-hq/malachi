defmodule Malachi.Cluster.ControlPlaneGrowth do
  @moduledoc """
  How the control plane's static stores grow from the nodes that run them to the nodes configured: a single
  node configured with peers, or a cluster given a new node, adds the new nodes to every store it already runs,
  in place, without forming anything over them.

  ## The stores

  Every store whose membership is the configured node list (`MALACHI_LOG_NODES`), rather than a placement:
  the users, the lockouts, the ACLs, the storage policies, the cluster flags, the ring, and the metadata of an
  unsharded control plane, or the rebalancing lease of a sharded one (`stores/1`). A sharded control plane's
  vnodes are placed by the ring and grow through the rebalance (`Malachi.Cluster.Rebalance`).

  ## Forming, joining and waiting

  A store this node never ran is formed only when every configured node answered and none of them registers a
  member of it (`formation/1`), the rule a vnode already follows (`Malachi.Cluster.VnodeRegistrations`).
  Silence never forms: a node that does not answer may be the one holding the store. And one node forms it, the
  lowest name of the configured list (`former/1`), once every configured node answers the same list
  (`agreement/2`): nodes that start together all find it registered nowhere, and two of them forming it at once
  refuse each other. When another node
  registers it, this node is a joiner: it waits, never creating a server of its own, until a member adds it.
  A node the group already counts that lost its server (its `ra` directory was wiped and the operator adopted
  the start) never starts one of its own either: an empty server that believes itself a voter would vote a
  second time in a term it already voted in, and its leader, which still holds its old match index, would
  never send it the log. It asks a member to repair it (`request_repair/4`, `repair_local/4`), through the
  demotion a vnode's lost member goes through (`Malachi.Cluster.VnodeMember.repair_member/4`).

  ## Admission

  The members drive it. On every reconcile tick of a store (`Malachi.Cluster.RaCluster.reconcile/3`), its
  leader compares the group with the configured nodes and adds the ones it lacks (`admit/5`), each through the
  promotable add a vnode uses (`Malachi.Cluster.VnodeMember.ra_add_member/4`): its server is created on the
  joiner as a non-voter, which raises no quorum, and counts only once the leader promotes it. Before that the
  joiner is checked (`admission/1`):

    * it must be in the admitter's own `MALACHI_LOG_NODES`: the configured list is the allowlist;
    * it must advertise the capability of every enabled cluster flag (`Malachi.Cluster.Capabilities`), read
      from a consistent read of the flag store and from the joiner itself; a joiner that cannot be asked (an
      older release, a timeout) is not admitted on that tick.

  A server on the joiner the group does not count, stopped or believing itself a voter, is the remains of a
  store formed apart: it is refused and left on disk (`on_foreign: :refuse`). A promotable one, the remains of
  an interrupted admission, is reused.

  The admission runs in a task, never in the reconciler's own process, one at a time per store
  (`in_task/3`), the missing nodes of the tick under one 20 second budget: no joiner is checked once it is
  spent, and each of its reads takes at most 5 seconds, so a tick's admission ends within 20 seconds and the
  reads of the joiner it was checking. A refusal is logged once per store, joiner and reason.

  A joiner asks each member to reconcile at once (`nudge_local/0`) rather than wait for its next tick, through
  a named function an older member answers with `undef`, which is harmless.

  ## The facts an admission reads

  The enabled flags and each joiner's capabilities are kept in this process's table for one tick at most, so
  the stores admitting the same joiner on the same tick share one read of each; they are read only while some
  configured node is missing.
  """

  use GenServer

  require Logger

  alias Malachi.Auth.AclMachine
  alias Malachi.Auth.LockoutMachine
  alias Malachi.Auth.UserMachine
  alias Malachi.Cluster.Capabilities
  alias Malachi.Cluster.ClusterFlags
  alias Malachi.Cluster.ClusterFlagsMachine
  alias Malachi.Cluster.ClusterFlagsServer
  alias Malachi.Cluster.LeaseMachine
  alias Malachi.Cluster.LeaseReconciler
  alias Malachi.Cluster.MetadataMachine
  alias Malachi.Cluster.PolicyMachine
  alias Malachi.Cluster.RingMachine
  alias Malachi.Cluster.VnodeMember
  alias Malachi.Cluster.VnodeRegistrations
  alias Malachi.I18n

  @system :default
  @table __MODULE__

  @log_users Malachi.LogUsers
  @log_lockouts Malachi.LogLockouts
  @log_acls Malachi.LogAcls
  @log_policies Malachi.LogPolicies
  @log_flags Malachi.LogClusterFlags
  @log_ring Malachi.LogRing
  @log_lease Malachi.LogLease

  # The reconcilers a nudge asks to run a pass now, by their registered names.
  @reconcilers [
    Malachi.LogUserReconciler,
    Malachi.LogLockoutReconciler,
    Malachi.LogAclReconciler,
    Malachi.LogPolicyReconciler,
    Malachi.LogClusterFlagsReconciler,
    Malachi.LogRingReconciler,
    Malachi.LogMetadataVersionWatcher,
    Malachi.LogLeaseReconciler
  ]

  # One admission tick's budget, for every missing node of the tick.
  @admission_budget_ms 20_000
  # How long a remote read of a joiner, a member or the flag store may take.
  @ask_timeout_ms 5_000
  # How long an admission fact is reused: at most one reconcile tick.
  @fact_ttl_ms 30_000

  @typedoc "A control-plane store: its cluster name, its machine, and whether it is formed after the serving gate."
  @type store :: {atom(), module(), late? :: boolean()}

  @typedoc """
  What to do with a store this node never ran, from the probe's verdict (`formation/1`):

    * `:form` - every configured node answered and none registers it;
    * `{:await, member}` - `member` registers it: wait to be added;
    * `:silent` - none registers it, but some did not answer: neither form nor wait for a member.
  """
  @type formation :: :form | {:await, node()} | :silent

  @typedoc "The facts `admission/1` decides over."
  @type facts :: %{
          configured?: boolean(),
          enabled_flags: [ClusterFlags.flag()] | :unknown,
          joiner_capabilities: [Capabilities.capability()] | :unknown
        }

  @typedoc "The registration probe's verdict on a store (`Malachi.Cluster.VnodeRegistrations`)."
  @type verdict :: VnodeRegistrations.verdict()

  @typedoc "Why a joiner is not admitted on a tick."
  @type refusal :: :not_configured | :flags_unknown | :capabilities_unknown | {:unsupported, [atom()]}

  @doc "How long one remote read of a probe, a joiner or a member may take."
  @spec ask_timeout_ms() :: pos_integer()
  def ask_timeout_ms, do: @ask_timeout_ms

  ## Pure decisions

  @doc """
  The control-plane stores whose membership is the configured node list, for the metadata cluster `cluster`.
  The ring, the unsharded metadata and the lease are formed after the serving gate, by the boot's own path, and
  exist only where a control plane is configured (`cluster` not `nil`).
  """
  @spec stores(atom() | nil) :: [store()]
  def stores(nil) do
    [
      {@log_lockouts, LockoutMachine, false},
      {@log_acls, AclMachine, false},
      {@log_policies, PolicyMachine, false},
      {@log_users, UserMachine, false},
      {@log_flags, ClusterFlagsMachine, false}
    ]
  end

  def stores(cluster) do
    stores(nil) ++ [{@log_ring, RingMachine, true}, {cluster, MetadataMachine, true}, {@log_lease, LeaseMachine, true}]
  end

  @doc """
  The store that runs instead of `name` in the control plane `cluster`, or `nil`: a control plane runs either the
  unsharded metadata (`cluster`) or the lease of a sharded one, never both, so the one a cluster lacks is not
  waited for once the other is found (`Malachi.Cluster.ServingGate`).

  ## Examples

      iex> Malachi.Cluster.ControlPlaneGrowth.alternative(:meta, :meta)
      Malachi.LogLease
      iex> Malachi.Cluster.ControlPlaneGrowth.alternative(:meta, Malachi.LogLease)
      :meta
      iex> Malachi.Cluster.ControlPlaneGrowth.alternative(:meta, Malachi.LogRing)
      nil
  """
  @spec alternative(atom() | nil, atom()) :: atom() | nil
  def alternative(nil, _name), do: nil
  def alternative(cluster, cluster), do: @log_lease
  def alternative(cluster, @log_lease), do: cluster
  def alternative(_cluster, _name), do: nil

  @doc "The cluster names of `stores/1`."
  @spec names(atom() | nil) :: [atom()]
  def names(cluster), do: Enum.map(stores(cluster), &elem(&1, 0))

  @doc """
  What a store this node never ran does with the probe's verdict on it: forms only on `:none`; waits for the
  first node that registers it; neither on silence.

  ## Examples

      iex> Malachi.Cluster.ControlPlaneGrowth.formation(:none)
      :form
      iex> Malachi.Cluster.ControlPlaneGrowth.formation({:registered, [:a@h, :b@h]})
      {:await, :a@h}
      iex> Malachi.Cluster.ControlPlaneGrowth.formation({:silent, [:b@h]})
      :silent
  """
  @spec formation(VnodeRegistrations.verdict()) :: formation()
  def formation(:none), do: :form
  def formation({:registered, [member | _others]}), do: {:await, member}
  def formation({:silent, [_ | _]}), do: :silent

  @doc """
  The configured nodes a group with `members` lacks, sorted, without `self` (the node asking is never its own
  joiner).

  ## Examples

      iex> Malachi.Cluster.ControlPlaneGrowth.missing_members([:c@h, :a@h, :b@h, :c@h], [:a@h], :a@h)
      [:b@h, :c@h]
  """
  @spec missing_members([node()], [node()], node()) :: [node()]
  def missing_members(configured, members, self \\ node()) do
    configured |> Enum.uniq() |> Enum.reject(&(&1 == self or &1 in members)) |> Enum.sort()
  end

  @doc """
  Whether a joiner is admitted on a tick, over `facts`: it must be configured, and advertise the capability of
  every enabled flag; a fact that could not be read refuses.

  ## Examples

      iex> Malachi.Cluster.ControlPlaneGrowth.admission(%{configured?: true, enabled_flags: [:batch_format], joiner_capabilities: [:batch_format]})
      :admit
      iex> Malachi.Cluster.ControlPlaneGrowth.admission(%{configured?: true, enabled_flags: [:batch_format], joiner_capabilities: []})
      {:refuse, {:unsupported, [:batch_format]}}
  """
  @spec admission(facts()) :: :admit | {:refuse, refusal()}
  def admission(%{configured?: false}), do: {:refuse, :not_configured}
  def admission(%{enabled_flags: :unknown}), do: {:refuse, :flags_unknown}
  def admission(%{joiner_capabilities: :unknown}), do: {:refuse, :capabilities_unknown}

  def admission(%{enabled_flags: flags, joiner_capabilities: capabilities}) do
    # The same check a flag's switch makes over the configured nodes, made here over the joiner alone.
    reads = fn _joiner -> {:alive, Capabilities.attributes(%{}, capabilities)} end

    case flags |> Enum.uniq() |> Enum.reject(&(Capabilities.supported_by_all([:joiner], &1, reads) == :ok)) do
      [] -> :admit
      unsupported -> {:refuse, {:unsupported, Enum.sort(unsupported)}}
    end
  end

  ## Who forms

  @doc """
  The one node of `configured` that forms a store none of them registers: the lowest name, which every node works
  out alone from the same list, whatever order it is written in.

  ## Examples

      iex> Malachi.Cluster.ControlPlaneGrowth.former([:c@h, :a@h, :b@h, :a@h])
      :a@h
  """
  @spec former([node(), ...]) :: node()
  def former([_ | _] = configured), do: Enum.min(configured)

  @typedoc """
  Whether the configured nodes agree on the list (`agreement/2`): these nodes answered another one, or none
  answered another and these did not answer.
  """
  @type agreement :: :ok | {:differs, %{node() => [node()]}} | {:unknown, [node(), ...]}

  @doc """
  Whether every node of `configured` is configured with the same nodes, asked of all of them at once, each bounded.
  The former is worked out from the list, so nodes with different lists may each believe itself the former; only
  `:ok` lets one form. A node on a release that cannot answer is one that did not.

  `:multicall` is the seam (`(nodes, module, function, args, timeout) -> :erpc.multicall/5's answer`).
  """
  @spec agreement([node()], keyword()) :: agreement()
  def agreement(configured, opts \\ []) do
    multicall = Keyword.get(opts, :multicall, &:erpc.multicall/5)
    peers = configured |> Enum.uniq() |> List.delete(node()) |> Enum.sort()
    wanted = Enum.sort(Enum.uniq(configured))

    answers = Enum.zip(peers, multicall.(peers, Malachi.Application, :configured_nodes, [], @ask_timeout_ms))
    unknown = for {peer, answer} <- answers, not match?({:ok, [_ | _]}, answer), do: peer

    differs =
      for {peer, {:ok, [_ | _] = nodes}} <- answers, Enum.sort(Enum.uniq(nodes)) != wanted, into: %{}, do: {peer, nodes}

    cond do
      differs != %{} -> {:differs, differs}
      unknown != [] -> {:unknown, unknown}
      true -> :ok
    end
  end

  @doc """
  Says why the former does not form `name` over `configured`, its own list, from what `agreement/2` answered: once
  per node and per list it is configured with, until this node restarts. Both lists are named, since either may be
  the wrong one.
  """
  @spec warn_disagreement(atom(), [node()], {:differs, %{node() => [node()]}} | {:unknown, [node()]}) :: :ok
  def warn_disagreement(name, configured, {:differs, lists}) do
    for {peer, nodes} <- lists, remember(name, peer, {:differs, nodes}) do
      Logger.warning(
        I18n.t(:control_plane_lists_differ,
          store: inspect(name),
          node: inspect(peer),
          nodes: inspect(nodes),
          self: inspect(node()),
          configured: inspect(configured)
        )
      )
    end

    :ok
  end

  def warn_disagreement(name, _configured, {:unknown, peers}) do
    for peer <- peers, remember(name, peer, :list_unknown) do
      Logger.warning(I18n.t(:control_plane_list_unknown, store: inspect(name), node: inspect(peer)))
    end

    :ok
  end

  @doc """
  Runs `fun` while this node holds the formation of `name`, or answers `:busy` at once when another process here
  holds it: the formation of a store and the recovery of one that stopped halfway are the same node's work
  (`former/1`), so a lock on this node alone keeps them apart.
  """
  @spec forming(atom(), (-> result)) :: result | :busy when result: term()
  def forming(name, fun) do
    case :global.trans({{__MODULE__, :forming, name}, self()}, fn -> {:held, fun.()} end, [node()], 0) do
      {:held, result} -> result
      :aborted -> :busy
    end
  end

  ## Probing

  @doc """
  The verdict on each of `names` over `peers` and this node, every node probed once for all of them, `timeout`
  bounding each (`Malachi.Cluster.VnodeRegistrations.verdicts/4`). Answers the verdicts and the nodes that
  could not be probed, with why. `probe` is the seam (`VnodeRegistrations.probe/0`).
  """
  @spec probe([atom()], [node()], timeout(), VnodeRegistrations.probe() | nil) ::
          {%{atom() => VnodeRegistrations.verdict()}, %{node() => term()}}
  def probe(names, peers, timeout, probe \\ nil),
    do: VnodeRegistrations.verdicts(Enum.uniq([node() | peers]), names, timeout, probe)

  @doc """
  What a store this node never ran does once `formation/1` says it awaits `member`: `{:repair, members}` when
  the group, asked of `member`, still counts this node (a member whose server was lost here, to be repaired
  by the group, `request_repair/4`), otherwise `{:await, member}`. Any other formation is answered as is.
  `members_of` is the seam: `(server_id, timeout) -> ra members reply`.
  """
  @spec join_target(atom(), formation(), keyword()) :: formation() | {:repair, [node()]}
  def join_target(name, formation, opts \\ [])

  def join_target(name, {:await, member} = formation, opts) do
    members_of = Keyword.get(opts, :members_of, &:ra.members/2)

    case safe(fn -> members_of.({name, member}, @ask_timeout_ms) end) do
      {:ok, members, _leader} ->
        nodes = Enum.map(members, fn {_name, member_node} -> member_node end)
        if node() in nodes, do: {:repair, nodes}, else: formation

      _unread ->
        formation
    end
  end

  def join_target(_name, formation, _opts), do: formation

  ## Repair

  @doc """
  Asks the members of `name` the group counts (`members`, this node excluded) in turn to repair this node
  (`repair_local/4`), until one takes it. Answers the member that took it, or `nil` when none did; the caller
  asks again on its next pass. `:erpc` is the seam (`(node, module, function, args, timeout) -> term`).
  """
  @spec request_repair(module(), atom(), [node()], keyword()) :: node() | nil
  def request_repair(machine, name, members, opts \\ []) do
    erpc = Keyword.get(opts, :erpc, &:erpc.call/5)

    members
    |> List.delete(node())
    |> Enum.find(fn member ->
      safe(fn -> erpc.(member, __MODULE__, :repair_local, [machine, name, node()], @ask_timeout_ms) end) in [
        :started,
        :running
      ]
    end)
  end

  @doc """
  On a member of `name`, asked by `joiner`, a node its group counts whose server is gone: repairs it in a task
  through `Malachi.Cluster.VnodeMember.repair_member/4`, checked as an admission is (`admission/1`), and
  answers at once: `:started`, `:running` when the store's previous admission or repair still runs, or
  `{:error, reason}` (`:not_member` when the store does not run here, `{:not_counted, joiner}`,
  `{:machine_not_allowed, machine}`).

  Seams as on `admit/5`, plus `:members_of` (`(server_id, timeout) -> ra members reply`) and `:configured`
  (the configured nodes, `Malachi.Application.configured_nodes/0` by default).
  """
  @spec repair_local(module(), atom(), node(), keyword()) :: :started | :running | {:error, term()}
  def repair_local(machine, name, joiner, opts \\ []) do
    if machine in VnodeMember.control_plane_machines() do
      members_of = Keyword.get(opts, :members_of, &:ra.members/2)

      case safe(fn -> members_of.({name, node()}, @ask_timeout_ms) end) do
        {:ok, members, _leader} -> repair_counted(machine, name, joiner, Enum.map(members, &elem(&1, 1)), opts)
        _not_running -> {:error, :not_member}
      end
    else
      {:error, {:machine_not_allowed, machine}}
    end
  end

  defp repair_counted(machine, name, joiner, nodes, opts) do
    if joiner in nodes do
      configured = Keyword.get_lazy(opts, :configured, &Malachi.Application.configured_nodes/0)
      opts = Keyword.put_new(opts, :add_member, &VnodeMember.repair_member/4)
      in_task(name, opts, fn -> admit_now(machine, name, List.delete(nodes, joiner), [joiner], configured, opts) end)
    else
      {:error, {:not_counted, joiner}}
    end
  end

  ## Admission

  @doc """
  On the leader of the store `name`, whose group counts `members`: adds every node of `configured` it lacks,
  in a task, and answers at once. Answers `:ok` when nothing is missing, `:running` when the store's previous
  admission is still running, and `:started` when a task was started. See the moduledoc for the checks.

  Seams:

    * `:flags_of`: `(-> {:ok, [flag]} | {:error, reason})`;
    * `:capabilities_of`: `(node -> {:ok, [capability]} | {:error, reason})`;
    * `:add_member`: `(name, joiner, members, add_opts -> :ok | {:error, reason})`;
    * `:connected?`: `(node -> boolean)`;
    * `:spawn`: `((-> any) -> any)`, how the task starts, `Malachi.TaskSupervisor` by default;
    * `:budget_ms`: the whole admission's budget.
  """
  @spec admit(module(), atom(), [node()], [node()], keyword()) :: :ok | :running | :started
  def admit(machine, name, members, configured, opts \\ []) do
    case missing_members(configured, members) do
      [] ->
        :ok

      missing ->
        in_task(name, opts, fn -> admit_now(machine, name, members, missing, configured, opts) end)
    end
  end

  @doc """
  Runs `fun` in a task for the store `name`, unless the store's previous one still runs: `:started` or
  `:running`. One at a time per store, whatever it does: an admission, a repair, or the start of a store this
  node never ran (`Malachi.Cluster.RaCluster.reconcile/3`), so none of them holds the reconciler's own process
  on a remote call. A task that is gone without releasing the store (killed, or never started) does not hold
  it: the next caller takes it over. `:spawn` is the seam (`((-> any) -> {:ok, pid} | {:error, term} |
  any)`, `Malachi.TaskSupervisor` by default).
  """
  @spec in_task(atom(), keyword(), (-> any())) :: :started | :running
  def in_task(name, opts, fun) do
    case claim(name) do
      {:ok, token} ->
        spawn_task(name, token, opts, fn ->
          try do
            fun.()
          after
            release(name, token)
          end
        end)

        :started

      :running ->
        :running
    end
  end

  @doc """
  `admit/5`'s work, in the calling process: each of `missing` checked and added in turn, under one budget. A
  joiner the budget does not reach is left to the next tick. Answers `%{joiner => :ok | {:skipped,
  :not_connected | :budget} | {:refused, refusal} | {:error, reason}}`.
  """
  @spec admit_now(module(), atom(), [node()], [node()], [node()], keyword()) :: %{node() => term()}
  def admit_now(machine, name, members, missing, configured, opts \\ []) do
    deadline = System.monotonic_time(:millisecond) + Keyword.get(opts, :budget_ms, @admission_budget_ms)
    budget = VnodeMember.capped_budget(&VnodeMember.no_budget/0, deadline)
    connected? = Keyword.get(opts, :connected?, &(&1 in Node.list()))

    {results, _members} =
      Enum.reduce(missing, {%{}, members}, fn joiner, {results, members} ->
        result =
          cond do
            not connected?.(joiner) -> {:skipped, :not_connected}
            budget.() == :expired -> {:skipped, :budget}
            true -> admit_one(machine, name, joiner, members, configured, budget, opts)
          end

        members = if result == :ok, do: members ++ [joiner], else: members
        {Map.put(results, joiner, result), members}
      end)

    results
  end

  defp admit_one(machine, name, joiner, members, configured, budget, opts) do
    facts = %{
      configured?: joiner in configured,
      enabled_flags: enabled_flags(opts),
      joiner_capabilities: capabilities(joiner, opts)
    }

    case admission(facts) do
      :admit -> add(machine, name, joiner, members, budget, opts)
      {:refuse, reason} -> refused(name, joiner, reason)
    end
  end

  defp add(machine, name, joiner, members, budget, opts) do
    add_member = Keyword.get(opts, :add_member, &VnodeMember.ra_add_member/4)
    add_opts = [machine: machine, on_foreign: :refuse, budget: budget]

    case safe(fn -> add_member.(name, joiner, members, add_opts) end) do
      :ok ->
        forget(name, joiner)
        Logger.info(I18n.t(:control_plane_admitted, store: inspect(name), node: inspect(joiner)))
        :ok

      {:error, reason} ->
        refused(name, joiner, reason)
        {:error, reason}

      other ->
        refused(name, joiner, other)
        {:error, other}
    end
  end

  defp refused(name, joiner, reason) do
    normalized = normalize(reason)

    if remember(name, joiner, normalized) do
      Logger.warning(
        I18n.t(:control_plane_admission_refused,
          store: inspect(name),
          node: inspect(joiner),
          reason: inspect(normalized)
        )
      )
    end

    {:refused, reason}
  end

  # A reason without what changes from one failure to the next (a stack trace), so the same refusal is logged once.
  defp normalize({:error, {:exception, reason, _stack}}), do: reason
  defp normalize({:exception, reason, _stack}), do: reason
  defp normalize({kind, {reason, _stack}}) when kind in [:error, :exit, :throw] and is_tuple(reason), do: reason
  defp normalize(reason), do: reason

  defp enabled_flags(opts) do
    flags_of = Keyword.get(opts, :flags_of, &read_enabled_flags/0)

    fact({:flags}, fn ->
      case safe(flags_of) do
        {:ok, flags} when is_list(flags) -> flags
        _unread -> :unknown
      end
    end)
  end

  defp read_enabled_flags do
    with {:ok, flags} <- ClusterFlagsServer.read({@log_flags, node()}, :consistent, @ask_timeout_ms),
         do: {:ok, ClusterFlags.enabled(flags)}
  end

  defp capabilities(joiner, opts) do
    capabilities_of = Keyword.get(opts, :capabilities_of, &advertised_by/1)

    fact({:capabilities, joiner}, fn ->
      case safe(fn -> capabilities_of.(joiner) end) do
        {:ok, capabilities} when is_list(capabilities) -> capabilities
        _unread -> :unknown
      end
    end)
  end

  defp advertised_by(joiner), do: {:ok, :erpc.call(joiner, Capabilities, :advertised, [], @ask_timeout_ms)}

  # Records who holds the store's claim, so a task gone without releasing it does not hold it for good; a task
  # that never started releases it at once.
  defp spawn_task(name, token, opts, fun) do
    spawn = Keyword.get(opts, :spawn, &Task.Supervisor.start_child(Malachi.TaskSupervisor, &1))

    case spawn.(fun) do
      {:ok, pid} when is_pid(pid) -> hold(name, token, pid)
      {:error, _reason} -> release(name, token)
      _ran_or_unknown -> :ok
    end
  end

  ## Remote entry points

  @doc """
  Asks this node's control-plane reconcilers to run a pass now, each in its own task, and answers at once. What
  a joiner calls on each member through `:erpc`, so the member admits it without waiting for its next tick. A
  reconciler this node does not run is skipped.
  """
  @spec nudge_local() :: :ok
  def nudge_local do
    for name <- @reconcilers, is_pid(Process.whereis(name)) do
      Task.Supervisor.start_child(Malachi.TaskSupervisor, fn -> safe(fn -> LeaseReconciler.reconcile_now(name) end) end)
    end

    :ok
  end

  @doc """
  Asks each of `members` to reconcile now (`nudge_local/0`), bounded, and answers at once. A member on an
  older release answers `undef`, which is ignored: its own tick still runs.
  """
  @spec nudge([node()], keyword()) :: :ok
  def nudge(members, opts \\ []) do
    erpc = Keyword.get(opts, :erpc, &:erpc.call/5)

    for member <- Enum.uniq(members), member != node() do
      safe(fn -> erpc.(member, __MODULE__, :nudge_local, [], @ask_timeout_ms) end)
    end

    :ok
  end

  @doc """
  What this node runs of each of `names`: `:undefined` when it never registered a member, otherwise its uid and
  the nodes its member counts (`:unknown` when that member did not answer a local read). What
  `foreign_peers/3` asks a peer.
  """
  @spec local_groups([atom()]) :: %{atom() => :undefined | {binary(), [node()] | :unknown}}
  def local_groups(names) do
    Map.new(names, fn name ->
      case :ra_directory.uid_of(@system, name) do
        :undefined -> {name, :undefined}
        uid -> {name, {uid, local_member_nodes(name)}}
      end
    end)
  end

  defp local_member_nodes(name) do
    case safe(fn -> :ra.members({:local, {name, node()}}, 1_000) end) do
      {:ok, members, _leader} -> Enum.map(members, fn {_name, member_node} -> member_node end)
      _unread -> :unknown
    end
  end

  @doc """
  The peers among `peers` that run a member of one of `names` whose group does not count this node: a control
  plane formed apart under the same names. A peer that does not answer, or runs none of them, is not named.
  `groups_of` is the seam: `(peer, names) -> local_groups answer`.
  """
  @spec foreign_peers([atom()], [node()], keyword()) :: [node()]
  def foreign_peers(names, peers, opts \\ []) do
    groups_of =
      Keyword.get(opts, :groups_of, fn peer, names ->
        :erpc.call(peer, __MODULE__, :local_groups, [names], @ask_timeout_ms)
      end)

    peers
    |> Enum.uniq()
    |> List.delete(node())
    |> Enum.filter(fn peer ->
      case safe(fn -> groups_of.(peer, names) end) do
        groups when is_map(groups) -> Enum.any?(groups, &foreign_group?/1)
        _unread -> false
      end
    end)
    |> Enum.sort()
  end

  defp foreign_group?({_name, {_uid, nodes}}) when is_list(nodes), do: node() not in nodes
  defp foreign_group?(_unknown_or_undefined), do: false

  ## The memo

  @doc "Starts the process that owns the admission memo."
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []), do: GenServer.start_link(__MODULE__, opts, name: __MODULE__)

  @impl true
  def init(_opts) do
    _ = :ets.new(@table, [:named_table, :public, :set, read_concurrency: true])
    {:ok, %{}}
  end

  # Whether this caller takes the store's admission (none running), and the token of its claim: without the table,
  # always. A claim is `{:starting, token}` until its task is known, then `{pid, token}`, the token a reference of
  # the caller's own, so a caller only ever changes or releases its own claim: a task that ends before its caller
  # records it releases the claim, and the next caller's must not then be taken for it. One whose task is no
  # longer alive is taken over in one step (`:ets.select_replace/2`), so two callers never both take it.
  defp claim(name) do
    token = make_ref()

    cond do
      not table?() -> {:ok, token}
      :ets.insert_new(@table, {{:running, name}, {:starting, token}}) -> {:ok, token}
      take_over(name, token) -> {:ok, token}
      true -> :running
    end
  end

  defp take_over(name, token) do
    key = {:running, name}

    case :ets.lookup(@table, key) do
      [{^key, {pid, _token} = held}] when is_pid(pid) ->
        not Process.alive?(pid) and
          :ets.select_replace(@table, [{{key, held}, [], [{{{:const, key}, {:const, {:starting, token}}}}]}]) == 1

      _starting_or_released ->
        false
    end
  end

  # Only over its own claim: a task that already ended has released it, or a later caller holds it.
  defp hold(name, token, pid) do
    key = {:running, name}

    if table?(),
      do: :ets.select_replace(@table, [{{key, {:starting, token}}, [], [{{{:const, key}, {:const, {pid, token}}}}]}])

    :ok
  end

  defp release(name, token) do
    if table?(), do: :ets.match_delete(@table, {{:running, name}, {:_, token}})
    :ok
  end

  # Whether `reason` is new for this store and joiner, remembering it: each reason is logged once, however the
  # reasons alternate, until the joiner is admitted. The reasons are normalized (`normalize/1`), so few.
  defp remember(name, joiner, reason) do
    if table?(), do: :ets.insert_new(@table, {{:refused, name, joiner, reason}}), else: true
  end

  defp forget(name, joiner) do
    if table?(), do: :ets.match_delete(@table, {{:refused, name, joiner, :_}})
    :ok
  end

  # A fact read at most once per `@fact_ttl_ms`; an unreadable one is not kept.
  defp fact(key, read) do
    now = System.monotonic_time(:millisecond)

    case table?() && :ets.lookup(@table, {:fact, key}) do
      [{_key, value, at}] when now - at < @fact_ttl_ms ->
        value

      _stale ->
        value = read.()
        if table?() and value != :unknown, do: :ets.insert(@table, {{:fact, key}, value, now})
        value
    end
  end

  defp table?, do: :ets.whereis(@table) != :undefined

  defp safe(fun) do
    fun.()
  catch
    kind, reason -> {:error, {kind, reason}}
  end
end
