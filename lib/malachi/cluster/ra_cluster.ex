defmodule Malachi.Cluster.RaCluster do
  @moduledoc """
  The shared `ra` lifecycle every one of this repo's Raft-backed stores needs: form or resume the
  cluster, keep this node joined, submit commands through the log, query the replicated state, and
  tear the cluster down.

  `Malachi.Cluster.MetadataServer`, `Malachi.Cluster.LeaseServer`, `Malachi.Auth.UserServer`,
  `Malachi.Auth.LockoutServer` and `Malachi.Auth.AclServer` each grew their own copy of this
  skeleton, differing only in the machine module and the cluster name. That repetition is how
  `LeaseServer` ended up as the one store that forms without resuming first, which is precisely the
  amnesia path `Malachi.Cluster.RaResume` exists to close. Holding the lifecycle in one place means a
  fix like that lands once.

  Every function takes the machine module and cluster name explicitly, so a store is a thin named
  facade over this module rather than a subclass of it. `ra` itself must already be running
  (`:ra.start_in/1`); this module owns a cluster, never ra's lifecycle.
  """

  alias Malachi.Cluster.ControlPlaneGrowth
  alias Malachi.Cluster.RaResume

  @system :default

  # ra's own `?DEFAULT_TIMEOUT` (`ra.hrl`), repeated here so a caller that wants to bound a read can
  # see what it is bounding and the arity without a timeout keeps behaving exactly as before.
  @default_timeout 5_000

  # What a member answers when it could not take a request: the next member of a location is asked. A timeout
  # is not among them, unlike ra's own list of servers: the command may have committed, and sent again it
  # would apply twice.
  @unreached [:noproc, :nodedown, :shutdown, :system_not_started]

  @type cluster_name :: atom()
  @type server_id :: {cluster_name(), node()}

  @typedoc """
  What is known of a store's registrations before it is started (`start/4`): the registration probe's verdict on
  one this node never started, or `:registered` for one this node registers.
  """
  @type verdict :: ControlPlaneGrowth.verdict() | :registered

  @typedoc """
  How a cluster is reached: one member, or its members in the order to try them. A member that is gone
  answers nothing for the others, however healthy they are, so a caller that does not need one member in
  particular holds them all (`Malachi.Cluster.VnodeLocation.resolve/3`).
  """
  @type location :: server_id() | [server_id(), ...]

  @doc """
  Starts `cluster_name` running `machine` across `nodes`, returning a `server_id` for a **real
  member**: the local node when it is one (no network hop for reads), otherwise the first of `nodes`.

  Resume-first (see `Malachi.Cluster.RaResume`): forming over a member this node has ever started
  would register a fresh empty uid and resurrect an amnesiac member, orphaning the persisted log.

  `verdict` is what the registration probe said of `cluster_name` (`Malachi.Cluster.ControlPlaneGrowth`), for
  a store whose membership is the configured nodes and that this node never started: `nil` forms as before (a
  node alone, or a caller that already decided, as a vnode's bootstrap does), and `:probe` asks the configured
  nodes now, as a store whose membership is the configured nodes must when no probe decided it before (the
  ring, the unsharded metadata and the lease): `nil` for a node alone, `:registered` for one that ran it, the
  probe's verdict otherwise. A `:registered` member that is gone by the time it is resumed (removed by the
  cleanup of a formation that failed) is probed for again, never formed over.

  ## One node forms

  It forms only on `:none`, after probing once more right before forming, and **only on the former**
  (`Malachi.Cluster.ControlPlaneGrowth.former/1`), the lowest name of the configured nodes, once every one of
  them answers the same list (`Malachi.Cluster.ControlPlaneGrowth.agreement/2`). Two nodes that both formed
  would each create a member on the other: the one refused deletes what it created, and a node that goes down
  in between can keep the single member of a group that has no quorum. Any other node answers `{:awaiting,
  {cluster_name, former}}`, the member the former will create first; without agreement the former answers
  `{:awaiting, :silent}`.

  A store another node registers answers `{:awaiting, {cluster_name, member}}`, the member to read through until
  this node is added (or, when its group still counts this node, repaired:
  `Malachi.Cluster.ControlPlaneGrowth.request_repair/4`); silence answers `{:awaiting, :silent}`.

  `opts`: `repair: false` never asks for a repair, and only awaits the member; `:members_of`, `:agreement`
  (`([node]) -> Malachi.Cluster.ControlPlaneGrowth.agreement/2's answer`) and `:request_repair` (`(machine,
  cluster_name, members) -> node | nil`) are seams for tests.
  """
  @spec start(module(), cluster_name(), [node()], verdict() | :probe | nil, keyword()) ::
          {:ok, server_id()} | {:awaiting, server_id() | :silent} | {:error, term()}
  def start(machine, cluster_name, nodes \\ [node()], verdict \\ nil, opts \\ [])

  def start(machine, cluster_name, nodes, :probe, opts),
    do: start(machine, cluster_name, nodes, local_verdict(cluster_name, nodes), opts)

  def start(machine, cluster_name, nodes, verdict, opts) do
    case RaResume.resume_or(@system, {cluster_name, node()}, fn ->
           form_or_await(machine, cluster_name, nodes, verdict, opts)
         end) do
      :ok -> {:ok, {cluster_name, member_node(nodes)}}
      other -> other
    end
  end

  @doc """
  `start/4` with `:probe`, asked again while it answers `{:awaiting, _}` or finds a formation being undone
  (below), until it answers anything else or `:timeout_ms` pass; then the last answer. For a caller that cannot go
  on without a local member: at a cluster's first formation every node but the former waits for the member the
  former creates on it, and the former waits while a configured node does not answer yet (silence never forms).
  Either passes on its own: the member started by the former is resumed on the next try, and a formation that
  hears every node goes ahead. It never asks for a repair (`start/5` with `repair: false`): at a first
  formation the member the group counts here may be the one the peer's `start_cluster` is creating, and a repair
  would work on it meanwhile; a member truly lost here is repaired by the store's reconciler.

  Two errors are asked again too, since the next probe says what they left: `:cluster_not_formed`, a formation
  `ra` undid, and `:enoent`, a member registered here whose directory that cleanup had already deleted.

  Options: `:timeout_ms` (default the `:log_ring_boot_timeout_ms` the boot waits for the ring, 60 s), `:retry_ms`
  (default 500), and, for tests, `:start` (`(-> answer)`), `:now_ms` and `:sleep`.
  """
  @spec start_awaited(module(), cluster_name(), [node()], keyword()) ::
          {:ok, server_id()} | {:awaiting, server_id() | :silent} | {:error, term()}
  def start_awaited(machine, cluster_name, nodes, opts \\ []) do
    start = Keyword.get(opts, :start, fn -> start(machine, cluster_name, nodes, :probe, repair: false) end)
    now_ms = Keyword.get(opts, :now_ms, fn -> System.monotonic_time(:millisecond) end)

    timeout_ms =
      Keyword.get_lazy(opts, :timeout_ms, fn -> Application.get_env(:malachi, :log_ring_boot_timeout_ms, 60_000) end)

    retry = {Keyword.get(opts, :retry_ms, 500), Keyword.get(opts, :sleep, &Process.sleep/1)}
    start_until(start, now_ms.() + timeout_ms, now_ms, retry)
  end

  defp start_until(start, deadline, now_ms, retry) do
    case start.() do
      {:awaiting, _member} = awaiting ->
        start_again(awaiting, start, deadline, now_ms, retry)

      {:error, reason} = undone when reason in [:cluster_not_formed, :enoent] ->
        start_again(undone, start, deadline, now_ms, retry)

      answer ->
        answer
    end
  end

  defp start_again(last, start, deadline, now_ms, {retry_ms, sleep} = retry) do
    if now_ms.() >= deadline do
      last
    else
      sleep.(retry_ms)
      start_until(start, deadline, now_ms, retry)
    end
  end

  defp form_or_await(machine, cluster_name, nodes, nil, _opts), do: form(machine, cluster_name, nodes)

  defp form_or_await(machine, cluster_name, nodes, :registered, opts),
    do: form_or_await(machine, cluster_name, nodes, probed_verdict(cluster_name, nodes), opts)

  defp form_or_await(machine, cluster_name, nodes, verdict, opts) do
    former = ControlPlaneGrowth.former(nodes)

    case ControlPlaneGrowth.formation(verdict) do
      :form when former != node() -> {:awaiting, {cluster_name, former}}
      :form -> form_once(machine, cluster_name, nodes, opts)
      awaiting -> join_or_await(machine, cluster_name, awaiting, opts)
    end
  end

  # On the former, under the store's formation lock (`ControlPlaneGrowth.forming/2`), so that a recovery of the same
  # store never works on a formation in progress. A formation decided on an earlier probe is probed once more right
  # before it forms: the window between the boot's probe and this start is when another node may have come to
  # register it.
  defp form_once(machine, cluster_name, nodes, opts) do
    agreement = Keyword.get(opts, :agreement, &ControlPlaneGrowth.agreement/1)

    formed =
      ControlPlaneGrowth.forming(cluster_name, fn ->
        with :form <- ControlPlaneGrowth.formation(probed_verdict(cluster_name, nodes)),
             :ok <- agreement.(nodes) do
          form(machine, cluster_name, nodes)
        end
      end)

    case formed do
      :busy -> {:awaiting, {cluster_name, node()}}
      {disagreement, _nodes} when disagreement in [:differs, :unknown] -> disagreed(cluster_name, nodes, formed)
      {:await, _member} -> join_or_await(machine, cluster_name, formed, opts)
      :silent -> {:awaiting, :silent}
      answer -> answer
    end
  end

  defp disagreed(cluster_name, nodes, disagreement) do
    :ok = ControlPlaneGrowth.warn_disagreement(cluster_name, nodes, disagreement)
    {:awaiting, :silent}
  end

  defp probed_verdict(cluster_name, nodes) do
    {verdicts, _failed} =
      ControlPlaneGrowth.probe([cluster_name], peers(nodes), ControlPlaneGrowth.ask_timeout_ms())

    Map.fetch!(verdicts, cluster_name)
  end

  defp join_or_await(machine, cluster_name, formation, opts) do
    case ControlPlaneGrowth.join_target(cluster_name, formation, Keyword.take(opts, [:members_of])) do
      {:repair, members} -> repair(machine, cluster_name, members, opts)
      {:await, member} -> {:awaiting, {cluster_name, member}}
      :silent -> {:awaiting, :silent}
    end
  end

  # A member the group still counts whose server was lost here: never started again empty here (it would be a
  # voter with no log, whose leader never sends it one), but repaired by a member, and awaited meanwhile. With
  # `repair: false` it is only awaited.
  defp repair(machine, cluster_name, members, opts) do
    request_repair = Keyword.get(opts, :request_repair, &ControlPlaneGrowth.request_repair/3)
    member = if Keyword.get(opts, :repair, true), do: request_repair.(machine, cluster_name, members)
    {:awaiting, {cluster_name, member || hd(List.delete(members, node()) ++ members)}}
  end

  defp form(machine, cluster_name, nodes) do
    server_ids = Enum.map(nodes, &{cluster_name, &1})

    case :ra.start_cluster(@system, cluster_name, {:module, machine, %{}}, server_ids) do
      {:ok, _started, _not_started} -> {:ok, {cluster_name, member_node(nodes)}}
      {:error, reason} -> {:error, reason}
    end
  end

  @doc """
  Keeps this node in `cluster_name` and the cluster at the configured `nodes`. Idempotent and best-effort,
  meant to be called periodically (`Malachi.Cluster.LeaseReconciler`):

    * the local server runs and leads: the configured nodes its group lacks are added
      (`Malachi.Cluster.ControlPlaneGrowth.admit/5`), in a task, so the pass answers at once;
    * it runs and does not lead: nothing (the common case, at the cost of one `:ra.members/1`);
    * it was started here before: it is resumed, and nothing else;
    * it never was: a lone node forms it; a node with peers asks every configured node first, in a task
      (`Malachi.Cluster.ControlPlaneGrowth.in_task/3`), and, on the former, forms it only when every one answered
      and none registers it, asks to be repaired when the group still counts it, and otherwise waits to be added
      (`start/5`). It never creates a server over a cluster another node runs.

  `opts` reach the admission and the task (`Malachi.Cluster.ControlPlaneGrowth.admit/5`, its seams).
  """
  @spec reconcile(module(), cluster_name(), [node()], keyword()) :: :ok
  def reconcile(machine, cluster_name, nodes, opts \\ []) do
    case :ra.members({cluster_name, node()}) do
      {:ok, members, {_name, leader_node}} when leader_node == node() ->
        _ = ControlPlaneGrowth.admit(machine, cluster_name, Enum.map(members, &elem(&1, 1)), nodes, opts)
        :ok

      {:ok, _members, _leader} ->
        :ok

      _not_running ->
        # A probe asks the peers, so it runs in a task, as an admission does: the reconciler keeps its tick.
        # A registered member is only resumed: one gone meanwhile is probed for on the next pass.
        _ =
          cond do
            peers(nodes) == [] ->
              start(machine, cluster_name, nodes)

            registered?(cluster_name) ->
              resume({cluster_name, node()})

            true ->
              ControlPlaneGrowth.in_task(cluster_name, opts, fn -> start(machine, cluster_name, nodes, :probe) end)
          end

        :ok
    end
  end

  # What `:probe` starts a store with: a node alone has nobody to ask, and one that registers it only resumes it.
  defp local_verdict(cluster_name, nodes) do
    cond do
      peers(nodes) == [] -> nil
      registered?(cluster_name) -> :registered
      true -> probed_verdict(cluster_name, nodes)
    end
  end

  defp peers(nodes), do: nodes |> Enum.uniq() |> List.delete(node())

  defp registered?(cluster_name), do: RaResume.registered?(@system, {cluster_name, node()})

  @doc "A node that actually hosts a replica: the local node when it is a member, else the first."
  @spec member_node([node()]) :: node()
  def member_node(nodes) do
    if node() in nodes, do: node(), else: hd(nodes)
  end

  @doc "How long a command or a read waits by default: ra's own default, 5 seconds."
  @spec default_timeout() :: pos_integer()
  def default_timeout, do: @default_timeout

  @doc """
  Submits `command` through the Raft log and returns `{:ok, machine_reply}`, or `{:error, reason}`
  when the cluster is unreachable. The caller distinguishes a refusal (a machine reply that is itself
  an error) from a failure to reach consensus.

  `timeout` bounds the wait for the commit (ra's own default is 5 s). A caller running inside a loop
  that serves clients passes a shorter one. A timeout is ambiguous: the command may still commit.

  Over a `t:location/0`, a member that is gone passes the command to the next, and the last one's answer is
  the answer. A timeout ends it there, for the reason above.
  """
  @spec command(location(), term(), timeout()) :: {:ok, term()} | {:error, term()}
  def command(location, command, timeout \\ @default_timeout) do
    in_order(location, fn server_id ->
      case :ra.process_command(server_id, command, timeout) do
        {:ok, reply, _leader} -> {:ok, reply}
        {:error, reason} -> {:error, reason}
        {:timeout, _server} -> {:error, :timeout}
      end
    end)
  end

  @doc """
  The errors with which a member says it could not take a request at all (not running, its node down,
  stopping, no ra system), so the next member of a location is asked. A timeout is not among them: the
  request may have reached the member.
  """
  @spec unreached_errors() :: [atom()]
  def unreached_errors, do: @unreached

  @doc "Whether `reason` is one of `unreached_errors/0`."
  @spec unreached?(term()) :: boolean()
  def unreached?(reason), do: reason in @unreached

  defp in_order({_cluster_name, _node} = server_id, call), do: call.(server_id)
  defp in_order([server_id], call), do: call.(server_id)

  defp in_order([server_id | others], call) do
    case call.(server_id) do
      {:error, reason} when reason in @unreached -> in_order(others, call)
      answered -> answered
    end
  end

  @doc """
  Reads the replicated machine state with a **linearizable** (consistent) query.

  The `{Function, :identity, []}` is ra's required shape: it only accepts an `{M, F, A}` and applies
  it as `apply(M, F, A ++ [State])`, so asking for the state itself and projecting in the calling
  process is both the simplest translation and the one that keeps a raising projection from taking
  the replicated server down with it.

  `timeout` bounds the wait, and defaults to ra's own 5s. That default is far too long for a caller
  that runs inside a loop serving clients: such a caller passes a short one and reads the timeout as
  "this cluster did not answer" (see `Malachi.Cluster.ReplicatedDSRSM.snapshot/2`).
  """
  @spec query(location(), timeout()) :: {:ok, term()} | {:error, term()}
  def query(location, timeout \\ @default_timeout), do: project(location, {Function, :identity, []}, timeout)

  @doc """
  A linearizable read that returns `apply(m, f, a ++ [state])` computed **inside the leader**.

  For a caller that needs one part of a large state and should not copy the rest across the network.
  The price is what makes this dangerous: ra applies the `{M, F, A}` in the leader's server
  process without a `catch` (`ra_machine:apply_fun/3`), so a function that raises, or that is missing
  from the leader's code during a rolling upgrade or a rolled back build, takes that server down and
  forces an election. Only pass a total function from the standard library, which every node has
  whatever Malachi version it runs, such as `{:maps, :with, [keys]}`. Anything that has to run Malachi
  code belongs in the caller, over what this returns.
  """
  @spec project(location(), {module(), atom(), [term()]}, timeout()) :: {:ok, term()} | {:error, term()}
  def project(location, {module, function, args} = mfa, timeout \\ @default_timeout)
      when is_atom(module) and is_atom(function) and is_list(args) do
    in_order(location, fn server_id ->
      case :ra.consistent_query(server_id, mfa, timeout) do
        {:ok, state, _leader} -> {:ok, state}
        {:error, reason} -> {:error, reason}
        {:timeout, _server} -> {:error, :timeout}
      end
    end)
  end

  @doc """
  Reads the **local** replica's state through `query_fun` (no consensus round-trip). Eventually
  consistent: a just-written value propagates within replication lag. For hot paths that tolerate
  that; use `query/2` when the read must be linearizable.

  `timeout` bounds the wait for a replica that does not answer, and defaults to ra's own 5s.
  """
  @spec local_query(server_id(), (term() -> result), timeout()) :: {:ok, result} | {:error, term()} when result: term()
  def local_query(server_id, query_fun, timeout \\ @default_timeout) do
    case :ra.local_query(server_id, query_fun, timeout) do
      {:ok, {_idx_term, result}, _leader} -> {:ok, result}
      {:error, reason} -> {:error, reason}
      {:timeout, _server} -> {:error, :timeout}
    end
  end

  @doc """
  Whether the cluster is formed and reachable (a member answers `:ra.members`) within `timeout`.

  An unreachable member costs the whole `timeout`, so a caller on a latency-sensitive path passes a
  short one rather than ra's 5s default. A location of several servers is asked in turn within that one
  `timeout` for all of them: `ra` itself would give every member that answers nothing (one without a
  leader, the very case that is not ready) the whole `timeout` again.
  """
  @spec ready?(location(), timeout()) :: boolean()
  def ready?(location, timeout \\ @default_timeout)

  def ready?(location, timeout) when is_list(location) and is_integer(timeout) do
    deadline = System.monotonic_time(:millisecond) + timeout

    Enum.reduce_while(location, false, fn server_id, false ->
      case deadline - System.monotonic_time(:millisecond) do
        left when left > 0 -> if ready?(server_id, left), do: {:halt, true}, else: {:cont, false}
        _spent -> {:halt, false}
      end
    end)
  end

  def ready?(location, timeout), do: match?({:ok, _members, _leader}, :ra.members(location, timeout))

  @doc """
  Whether `server_id` is currently its cluster's **leader**. Pass the local server id
  (`{cluster_name, node()}`) to ask "does this node lead?". An unreachable or unformed cluster
  answers false: never assume leadership.

  `:ra.members/2` is a leader call: a follower forwards it, and a cluster mid-election answers nothing
  until `timeout` elapses. A caller that polls many clusters on one pass should pass a timeout well
  below its own period, since the answer for a cluster without a leader is `false` either way and
  waiting the default only delays the rest of the pass.
  """
  @spec leader?(server_id(), timeout()) :: boolean()
  def leader?(server_id, timeout \\ @default_timeout) do
    match?({:ok, _members, ^server_id}, :ra.members(server_id, timeout))
  end

  @doc """
  The server that leads the cluster, asked of each server of `location` in turn, all within one `timeout`. A server
  that hangs, or whose cluster has no leader, answers nothing until its share of the wait is over: the time left is
  divided among the servers left, so one of them never spends what the next ones need.
  """
  @spec leader(location(), pos_integer()) :: {:ok, server_id()} | {:error, :no_leader}
  def leader(location, timeout \\ @default_timeout) do
    deadline = System.monotonic_time(:millisecond) + timeout

    location |> List.wrap() |> ask_leader(deadline)
  end

  defp ask_leader([], _deadline), do: {:error, :no_leader}

  defp ask_leader([server_id | rest] = servers, deadline) do
    case div(deadline - System.monotonic_time(:millisecond), length(servers)) do
      share when share > 0 ->
        case :ra.members(server_id, share) do
          {:ok, _members, {_name, _node} = leader} -> {:ok, leader}
          _no_answer -> ask_leader(rest, deadline)
        end

      _spent ->
        {:error, :no_leader}
    end
  end

  @doc """
  Whether this node hosts a member of `server_id`'s cluster, from `ra`'s own local view.

  This is the live answer to "do I host this vnode", and it is deliberately **not** read from the
  cluster's recorded placement: a placement is a routing decision, while membership changes under it
  whenever a member is added or removed (`Malachi.Cluster.Rebalance`), and the two disagree from the
  moment a rebalance runs.

  `:ra_leaderboard` is an ETS table each node keeps for the clusters it hosts a member of; `ra` writes
  it from the member process itself on every cluster or leadership change and clears it when the member
  terminates, so it is populated exactly on the nodes that host a member. The read is local, never
  reaches the network, and answers `false` rather than raising when the table or the entry is absent.

  Because `ra` writes and clears the entry from the member process, this answer can lag a membership
  change by the time that process takes to apply it: a member just removed can still read as local for a
  moment. That direction is safe for every caller here, since a vnode that is gone answers "not the
  leader" and has no machine-version counters, so a stale `true` produces no work and no false alarm.
  """
  @spec local_member?(server_id()) :: boolean()
  def local_member?({cluster_name, _node} = server_id) do
    case :ra_leaderboard.lookup_members(cluster_name) do
      members when is_list(members) -> server_id in members
      _unknown -> false
    end
  end

  @doc """
  Restarts `server_id`'s member from its persisted log when this node has ever started it, and does
  nothing else: `:not_hosted` when the name was never registered here. Never forms or joins, so it can
  never register a fresh uid over a member that exists (the amnesia `Malachi.Cluster.RaResume` describes).
  """
  @spec resume(server_id()) :: :ok | :not_hosted | {:error, term()}
  def resume(server_id), do: RaResume.resume_or(@system, server_id, fn -> :not_hosted end)

  @doc """
  Stops and deletes the cluster, removing its on-disk state. Prefer a `server_id` addressing a real
  member, so a cluster placed on a subset of nodes is deleted through a node that hosts it: `ra`
  finds the leader from there and propagates the deletion. A bare `cluster_name` means the local node.
  """
  @spec delete(location() | cluster_name()) :: :ok | {:error, term()}
  def delete({_cluster_name, _node} = server_id), do: delete([server_id])

  def delete([_ | _] = server_ids) do
    case :ra.delete_cluster(server_ids) do
      {:ok, _leader} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  def delete(cluster_name) when is_atom(cluster_name), do: delete({cluster_name, node()})
end
