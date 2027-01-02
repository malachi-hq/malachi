defmodule Malachi.Cluster.ReplicatedDSRSM do
  @moduledoc """
  The DS-RSM backed by real Raft: a `Malachi.Cluster.HashRing` plus **one `ra` cluster per
  vnode** (each running `Malachi.Cluster.MetadataMachine`). Commands and queries are routed
  by consistent hashing (topic name) to the owning vnode and submitted to that vnode's Raft
  cluster, so the cluster's metadata is sharded across vnodes *and* durably replicated within
  each one. Leadership of a vnode's cluster is that vnode's coordinator.

  This is the production counterpart of the pure `Malachi.Cluster.DSRSM` (which holds the
  per-vnode `Metadata` in memory and is what the property tests exercise). Here each vnode's
  `Metadata` lives in a Raft log instead.

  The value threaded through calls holds only the ring and each vnode's **seed** (`vnode_id => [node]`,
  both immutable); the metadata itself lives in the ra processes, so `command/3`/`query/3`
  do not change it: only `add_vnode/3` does (and starts the vnode's cluster as a side
  effect). The seed is where the vnode was first formed, not where its members are now, so every call
  resolves it into the nodes to try with `Malachi.Cluster.VnodeLocation.resolve/3`. `ra` must already be running (e.g. `:ra.start_in/1`), as with
  `Malachi.Cluster.MetadataServer`.

  Each vnode's cluster can span several nodes (`add_vnode/4`), so a vnode survives losing a member:
  HA per vnode. `split_vnode/4` grows the ring at runtime, migrating the displaced topics' metadata
  between the source and new Raft groups (the dynamically-sharded part). The source cedes the new vnode's
  arc first, and from then on refuses a command on a topic of that arc it does not hold.
  """

  require Logger

  alias Malachi.Cluster.BoundedFanout
  alias Malachi.Cluster.DSRSM
  alias Malachi.Cluster.HashRing
  alias Malachi.Cluster.MachineVersion
  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.RingTopology
  alias Malachi.Cluster.VnodeLocation
  alias Malachi.Cluster.VnodeMember
  alias Malachi.Cluster.VnodeRegistrations
  alias Malachi.I18n
  alias Malachi.Metadata

  @type vnode_id :: atom()

  @typedoc """
  What `known_segments/3` found: the ids an owner lists, the ids that carry no topic to route by, the ids
  a pending split is moving that neither owner listed, and the ids no owner lists but another vnode does.
  """
  @type found :: %{
          known: MapSet.t(),
          unroutable: [Metadata.segment_id()],
          migrating: [Metadata.segment_id()],
          misplaced: [Metadata.segment_id()]
        }

  @typedoc """
  Where a split stopped because its lease ran out: `:start` (before the new vnode's cluster was started),
  `{:read, vnode_id}`, `{:cede, vnode_id}`, `{:fence, topic}`, `{:insert, topic}` and `{:extract, topic}` on the way forward,
  and `{:roll_back, step}` for any step of a rollback.
  """
  @type lease_step :: term()

  @typedoc """
  What `complete_split/6` reports when the new vnode's cluster could not be brought up this pass: it
  answered not ready (a member still electing, registrations in a minority, or a node that did not
  answer the probe), or a member registered on `node` failed to restart.
  """
  @type stuck :: {:not_ready, vnode_id()} | {:resume_failed, node(), term()}

  @type t :: %__MODULE__{
          ring: HashRing.t(),
          vnodes: %{vnode_id() => [node()]}
        }

  defstruct ring: nil, vnodes: %{}

  # ra's own default, so `snapshot/2` with no `:timeout` reads exactly as `snapshot/1` used to.
  @default_timeout 5_000

  @doc "Builds an empty replicated DS-RSM. Options are forwarded to `HashRing.new/1`."
  @spec new(keyword()) :: t()
  def new(opts \\ []), do: %__MODULE__{ring: HashRing.new(opts), vnodes: %{}}

  @doc """
  Adds a vnode at `token` and starts its Raft cluster (named `vnode_id`) across `nodes` (default the
  local node). With several nodes the vnode is replicated and survives losing a member, HA per
  vnode. `nodes` is kept as the vnode's seed. Propagates ring placement errors and `ra` start errors.

  Forms the cluster unconditionally, around every guard the boot path applies (the marks of
  `Malachi.Cluster.RingTopology` and the registration probe), so it is for tests only: nothing in the
  running broker calls it.
  """
  @spec add_vnode(t(), vnode_id(), HashRing.token(), [node()]) :: {:ok, t()} | {:error, term()}
  def add_vnode(%__MODULE__{} = state, vnode_id, token, nodes \\ [node()]) do
    with {:ok, ring} <- HashRing.add_vnode(state.ring, vnode_id, token),
         {:ok, _server_id} <- MetadataServer.start(vnode_id, nodes) do
      {:ok, %{state | ring: ring, vnodes: Map.put(state.vnodes, vnode_id, nodes)}}
    end
  end

  @doc """
  Places `vnode_id` at `token` on the ring with `seed_nodes` as its seed, **without** starting its ra
  cluster: the routing-only counterpart of `add_vnode/4` for a node that is not the bootstrap
  orchestrator. Propagates ring placement errors.
  """
  @spec route_vnode(t(), vnode_id(), HashRing.token(), [node()]) :: {:ok, t()} | {:error, term()}
  def route_vnode(%__MODULE__{} = state, vnode_id, token, seed_nodes) when is_list(seed_nodes) do
    with {:ok, ring} <- HashRing.add_vnode(state.ring, vnode_id, token) do
      {:ok, %{state | ring: ring, vnodes: Map.put(state.vnodes, vnode_id, seed_nodes)}}
    end
  end

  @doc """
  Splits the ring by adding a vnode at `token` (a new ra cluster on `nodes`) and **migrating** every topic
  that now routes to it out of its current vnode. Vnode split over real Raft (the NorthGuard model: spawn
  a new group and break off that half of the state). The vnode the new one takes its arc from **cedes** it
  first (`:cede_arc`), so a topic of the arc is neither created there nor written there once it has left, by a
  node still routing by the old ring: that node is answered `{:error, :migrating}` until it has the new one.
  A vnode whose machine version is below that command's (an upgrade not finalized) refuses it, and the split
  goes on without it, with a warning. Each displaced topic is then **fenced** on the source first
  (`:begin_migration`, so a concurrent write is rejected and cannot race the copy, seal-first), then
  **copy-first**: `insert_topic` into the new vnode, then `extract_topic` from the source (which lifts the
  fence), so no single failure loses a topic (a crash after the insert leaves a harmless duplicate the new
  ring routes past). Returns the grown state on full success; propagates a ring/start error, or
  `{:error, {:fence | :migrate, topic, reason}}`, `{:error, {:floors, vnode_id, reason}}` or
  `{:error, {:cede, {vnode_id, arc}, reason}}` on failure: a
  partial split leaves its remaining fences up (writes to those topics stay blocked) for the
  caller/coordinator to reconcile.

  ## Bounded by the lease

  None of these commands carries the lease's fence, so the split is bounded in time instead: `budget`
  (`Malachi.Cluster.VnodeMember.fenced_budget/2` over the lease the split started under, unbounded by
  default) is read before the new vnode's cluster is started and before every read and command, and each
  is given what remains of it as its timeout. Once it has run out the split stops where it is with
  `{:error, {:lost_lease, step}}` and **undoes nothing**: a reconcile (`complete_split/5`) carries the
  split forward from that state. A stop between a topic's insert and its
  extract leaves the topic on both vnodes, with its fence still up on the source the ring routes to: the
  next insert overwrites the copy, and the extract that follows removes the source's.

  A failure that is not the lease's is rolled back, but only under the lease, and each rollback step
  only when a whole request timeout still fits in what remains: a move back sent late could land after
  the next holder moved the topic forward again and delete it from both vnodes. Less than that left is
  reported as `{:error, {:lost_lease, {:roll_back, step}}}` even while the lease is still held, and a
  rollback that ended with topics still on the new vnode (a move back that failed, or a new vnode that
  did not answer) or with a fence it could not lift is `{:error, {:rollback_incomplete, reason}}`: in
  both cases the split must be left for a reconcile to complete forward, not reported undone. A topic
  moved back is fenced on its source before it is extracted from the new vnode (its insert is only sent
  while both still fit), and a topic that may still be on the new vnode keeps its source's fence, so a
  source copy that a reconcile will merge over never takes writes in between. The arc goes back to the source
  last, once nothing of it can be on the new vnode. A complete rollback
  deletes the emptied new vnode's cluster under the same rule, so a later split with the same id starts
  it afresh; without the time to, it is `{:error, {:lost_lease, {:roll_back, :delete}}}`.

  What stays open is the tail of the last request sent, as for `Malachi.Cluster.Rebalance`: a request
  that timed out may still be appended, and committed, after the deadline. The start of the new vnode's
  cluster is not bounded at all (`Malachi.Cluster.MetadataServer.start/2` takes no timeout).
  """
  @spec split_vnode(t(), vnode_id(), HashRing.token(), [node()], VnodeMember.budget()) ::
          {:ok, t()} | {:error, term()}
  def split_vnode(%__MODULE__{} = state, new_vnode_id, token, nodes \\ [node()], budget \\ &VnodeMember.no_budget/0) do
    with {:ok, new_ring} <- HashRing.add_vnode(state.ring, new_vnode_id, token),
         {:ok, _timeout} <- step_timeout(budget, :start),
         {:ok, _server_id} <- MetadataServer.start(new_vnode_id, nodes),
         new_location = VnodeLocation.resolve(new_vnode_id, nodes),
         :ok <- migrate_displaced(state, new_ring, new_vnode_id, new_location, budget) do
      {:ok, %{state | ring: new_ring, vnodes: Map.put(state.vnodes, new_vnode_id, nodes)}}
    end
  end

  @doc """
  Resumes and **completes** a split whose coordinator crashed mid-way: the complete-forward counterpart of
  `abort_split/3` (the NorthGuard "carrying it out to the end"). Re-drives the same migration as
  `split_vnode/4`, but idempotently and **without rolling back** on failure: a topic already moved off its
  source is skipped, and re-fencing / re-inserting are no-ops (see `Malachi.Metadata.insert_topic/2`).
  `state` is the pre-split topology (a pending split never advanced the ring). On success returns the grown
  state; on failure returns the error **leaving the partial state in place** for the next resume to finish
  (keep-trying, so a transient outage does not undo progress). Bounded by `budget` exactly as
  `split_vnode/5` is, so a holder that loses the lease while resuming stops with
  `{:error, {:lost_lease, step}}` and leaves the rest to the next one.

  ## Bringing the new vnode up

  A crash may have left the new vnode's cluster started, in part or in whole, so before anything is
  formed every node of its seed `nodes` is asked whether it registers a member of it
  (`Malachi.Cluster.VnodeRegistrations`):

    * none registers it and every one answered: the cluster is formed over `nodes`, as a fresh split does;
    * some register it: each of those is restarted where it is (`Malachi.Cluster.RaCluster.resume/1` on
      that node, which never forms), and the split goes on once the cluster answers ready. Forming
      instead would register a fresh empty member next to one that holds the topics already moved;
    * some did not answer and none registers it: nothing is formed this pass.

  A pass that cannot bring the cluster up returns `{:error, {:not_ready, new_vnode_id}}`, or
  `{:error, {:resume_failed, node, reason}}` when a registered member failed to restart, and the split
  stays pending. So does a pass whose insert into the new vnode found its members unreachable after the
  cluster answered ready, and one whose new vnode cannot take the floors yet because a member of it has still
  to report the machine version they need. The migration addresses the new vnode by the nodes
  `Malachi.Cluster.VnodeLocation.resolve/3` finds for it, never by its first seed node alone.

  Seams in `opts`: `:probe` (see `Malachi.Cluster.VnodeRegistrations.probe/3`), `:resume`
  (`(node, server_id, timeout) -> :ok | :not_hosted | {:error, reason}`), `:ready`
  (`(location, timeout) -> boolean`) and `:location` (`(vnode_id, [node]) -> location`).
  """
  @spec complete_split(t(), vnode_id(), HashRing.token(), [node()], VnodeMember.budget(), keyword()) ::
          {:ok, t()} | {:error, term()}
  def complete_split(
        %__MODULE__{} = state,
        new_vnode_id,
        token,
        nodes \\ [node()],
        budget \\ &VnodeMember.no_budget/0,
        opts \\ []
      ) do
    locate = Keyword.get(opts, :location, &VnodeLocation.resolve/2)

    with {:ok, new_ring} <- HashRing.add_vnode(state.ring, new_vnode_id, token),
         :ok <- bring_up(new_vnode_id, nodes, budget, locate, opts),
         new_location = locate.(new_vnode_id, nodes),
         migrated = do_migrate(state, new_ring, new_vnode_id, new_location, budget),
         :ok <- unreached_new_vnode(migrated, new_vnode_id) do
      {:ok, %{state | ring: new_ring, vnodes: Map.put(state.vnodes, new_vnode_id, nodes)}}
    end
  end

  defp bring_up(new_vnode_id, nodes, budget, locate, opts) do
    with {:ok, probe_timeout} <- step_timeout(budget, :probe) do
      {verdicts, _failed} = VnodeRegistrations.verdicts(nodes, [new_vnode_id], probe_timeout, opts[:probe])

      case Map.fetch!(verdicts, new_vnode_id) do
        :none -> form_new_vnode(new_vnode_id, nodes, budget)
        {:registered, holders} -> resume_new_vnode(new_vnode_id, nodes, holders, budget, locate, opts)
        {:silent, _nodes} -> {:error, {:not_ready, new_vnode_id}}
      end
    end
  end

  defp form_new_vnode(new_vnode_id, nodes, budget) do
    with {:ok, _timeout} <- step_timeout(budget, :start),
         {:ok, _server_id} <- MetadataServer.start(new_vnode_id, nodes) do
      :ok
    end
  end

  defp resume_new_vnode(new_vnode_id, nodes, holders, budget, locate, opts) do
    resume = Keyword.get(opts, :resume, &resume_on/3)
    ready = Keyword.get(opts, :ready, &RaCluster.ready?/2)

    with :ok <- resume_each(holders, new_vnode_id, budget, resume),
         {:ok, ready_timeout} <- step_timeout(budget, :ready) do
      if ready.(locate.(new_vnode_id, nodes), ready_timeout), do: :ok, else: {:error, {:not_ready, new_vnode_id}}
    end
  end

  defp resume_each(holders, new_vnode_id, budget, resume) do
    Enum.reduce_while(holders, :ok, fn holder, :ok ->
      with {:ok, timeout} <- step_timeout(budget, :resume),
           resumed when resumed in [:ok, :not_hosted] <- resume.(holder, {new_vnode_id, holder}, timeout) do
        {:cont, :ok}
      else
        {:error, {:lost_lease, _step}} = lost -> {:halt, lost}
        {:error, reason} -> {:halt, {:error, {:resume_failed, holder, reason}}}
        other -> {:halt, {:error, {:resume_failed, holder, other}}}
      end
    end)
  end

  # `RaCluster.resume/1` run on the node that registers the member, since a restart is local to it. The
  # `:erpc` bounds `ra`'s own restart, which waits without a timeout of its own.
  defp resume_on(node, server_id, timeout) do
    :erpc.call(node, RaCluster, :resume, [server_id], timeout)
  catch
    kind, reason -> {:error, {kind, reason}}
  end

  # An insert (or the floors sent before any) into the new vnode whose members could not be reached at all,
  # after it answered ready, is the new vnode not being ready, not a failed migration: the split stays pending
  # and is driven again.
  defp unreached_new_vnode({:error, {:migrate, _name, {:insert_unreached, _reason}}}, new_vnode_id),
    do: {:error, {:not_ready, new_vnode_id}}

  defp unreached_new_vnode({:error, {:floors, _source_id, {:unreached, _reason}}}, new_vnode_id),
    do: {:error, {:not_ready, new_vnode_id}}

  # A new cluster starts below the floors' version and rises once every member has answered, so this refusal
  # ends by itself, or never while one of them stays down, which is what the stuck warning is for.
  defp unreached_new_vnode({:error, {:floors, _source_id, {:ok, reply}}} = refused, new_vnode_id),
    do: if(MachineVersion.refusal?(reply), do: {:error, {:not_ready, new_vnode_id}}, else: refused)

  defp unreached_new_vnode(result, _new_vnode_id), do: result

  @doc """
  Aborts a split that a crashed coordinator left in flight, rolling it back to the pre-split state: moves
  every topic that reached the new vnode back to its owner under `state`'s (unchanged) ring and lifts the
  migration fences left on the sources: the same derived, best-effort rollback an in-call failure runs.
  A topic still on the new vnode keeps its source's fence, and none is lifted when the new vnode does not
  answer, since a source copy taking writes next to one there would have them undone by a later merge.
  `state` is the pre-split topology (a pending split never advanced the ring); `new_server_id` addresses the
  new vnode's (possibly unreachable) cluster.

  Returns `:ok` only when the rollback is **complete**: the new vnode is confirmed **empty** (every topic
  moved back), so its orphan ra cluster is **deleted** (letting a later retry recreate it). Returns
  `{:error, :incomplete}` when the new vnode still holds topics or is unreachable: the cluster is **left
  intact** (deleting it would lose those topics) for the caller to retry: the new vnode's data is safe
  there, just not yet moved back. Idempotent: safe to re-run.

  An operator's escape hatch, run outside any lease run, so it is not bounded by one.
  """
  @spec abort_split(t(), vnode_id(), MetadataServer.server_id()) :: :ok | {:error, :incomplete}
  def abort_split(%__MODULE__{} = state, _new_vnode_id, new_server_id) do
    # delete the orphan new vnode only once it is confirmed empty, deleting one that still holds topics
    # (a move-back that failed, or an unreachable vnode) would lose them
    # Without the forward pass's context any topic may have reached the new vnode, so when it does not
    # answer every fence stays up.
    case roll_back(state, new_server_id, &VnodeMember.no_budget/0, %{uncertain: :all, unread: nil, ceding: []}) do
      {:ok, :complete} ->
        # Best-effort cleanup of the now-empty orphan cluster; the rollback itself already succeeded.
        _ = MetadataServer.delete(new_server_id)
        :ok

      {:ok, :incomplete} ->
        {:error, :incomplete}
    end
  end

  @doc """
  Routes a `Malachi.Metadata` command to the vnode owning `topic_name` and submits it through
  that vnode's Raft log. Returns the machine reply (e.g. `{:ok, root_id}` or
  `{:error, :already_exists}`), `{:error, :no_vnode}` if the ring is empty, or
  `{:error, {:raft, reason}}` on a transport failure.
  """
  @spec command(t(), Metadata.topic_name(), Metadata.command()) :: term()
  def command(%__MODULE__{} = state, topic_name, command) do
    if Metadata.routed_to_foreign_topic?(command, topic_name) do
      # Rejected here, before the Raft submit, so a command that targets another topic's range never
      # enters the log. Same guard as `Malachi.Cluster.DSRSM.command/3`, at the replicated boundary.
      {:error, :range_topic_mismatch}
    else
      with_vnode(state, topic_name, fn server_id ->
        case MetadataServer.command(server_id, command) do
          {:ok, reply} -> reply
          {:error, reason} -> {:error, {:raft, reason}}
        end
      end)
    end
  end

  @doc """
  Routes a linearizable query to the vnode owning `topic_name`. `query_fun` receives that
  vnode's `Metadata` state. `{:error, :no_vnode}` if the ring is empty.
  """
  @spec query(t(), Metadata.topic_name(), (Metadata.t() -> result)) ::
          {:ok, result} | {:error, term()}
        when result: term()
  def query(%__MODULE__{} = state, topic_name, query_fun) do
    with_vnode(state, topic_name, fn server_id -> MetadataServer.query(server_id, query_fun) end)
  end

  @doc "The vnode id owning `topic_name`, or `{:error, :empty}` if there are no vnodes."
  @spec vnode_for(t(), Metadata.topic_name()) :: {:ok, vnode_id()} | {:error, :empty}
  def vnode_for(%__MODULE__{} = state, topic_name), do: HashRing.route(state.ring, topic_name)

  @doc "How `vnode_id`'s cluster is reached: for routing a write to it."
  @spec server_for(t(), vnode_id()) :: RaCluster.location()
  def server_for(%__MODULE__{} = state, vnode_id),
    do: VnodeLocation.resolve(vnode_id, Map.fetch!(state.vnodes, vnode_id))

  @doc """
  Reads every vnode's replicated `Metadata` into a local `Malachi.Cluster.DSRSM` cache sharing this
  ring: the read-side mirror a broker threads (reads served locally; writes routed back through the
  vnodes' ra clusters via `server_for/2`).

  A vnode whose cluster is not ready yet (still electing, or the orchestrator has not bootstrapped it)
  contributes an **empty** `Metadata` and its id is returned in the second list, so a caller can tell
  "this vnode holds no topics" from "this vnode did not answer". Collapsing those two is what made a
  restarted broker serve an empty page for a topic with durable records on disk: the unreachable vnode
  contributed nothing, the cache replaced the real topics with that nothing, and every read of them
  succeeded with zero records. Re-snapshotting later fills the vnode in (the ra log is authoritative,
  so a refresh only ever moves the cache forward).

  The vnodes are read **concurrently**, and `:timeout` (in ms, default ra's own 5s) bounds each read. Both
  matter to a caller on a latency-sensitive path: read sequentially with the default, a snapshot of
  `n` silent vnodes costs `5s x n`, which is what used to be paid inside the broker's own loop while
  it was supposed to be serving clients (#178). A read that times out is just an unreachable vnode,
  the case this function already reports, so bounding it adds no outcome a caller must learn.
  """
  @spec snapshot(t(), keyword()) :: {:ok, DSRSM.t(), [vnode_id()]}
  def snapshot(%__MODULE__{} = state, opts \\ []) do
    read = Map.new(read_vnodes(state.vnodes, Keyword.get(opts, :timeout, @default_timeout)))

    metadata_by_vnode = Map.new(read, fn {vnode_id, result} -> {vnode_id, metadata_or_empty(result)} end)
    unreachable = for {vnode_id, :unreachable} <- read, do: vnode_id

    # Apart from the cached state, which must not hold them (`Metadata.as_cache/1`): what tells a topic a split took
    # from one that was deleted, for `DSRSM.retain_ceded/2`.
    ceded = for {vnode_id, {:ok, %{ceded_arcs: [_ | _] = arcs}}} <- read, into: %{}, do: {vnode_id, arcs}

    {:ok, %{DSRSM.seed(state.ring, metadata_by_vnode) | ceded: ceded}, unreachable}
  end

  @doc """
  Which of `segment_ids` the vnodes that OWN them list, with every other vnode asked only about the ids
  their owner did not list.

  The question a caller about to act on an ABSENCE has, answered where the answer lives. Each id is
  routed by `Malachi.Metadata.segment_routing_topic/1`, the function every segment command is routed
  by, so the sweep asks exactly the vnode the segment was written to; and each owning vnode is read
  linearizably (`MetadataServer.segments/2`), so a segment registered a moment ago is already there:
  registration commits before any replica creates its directory. Asking the owner rather than a copy
  of everyone's metadata is NorthGuard's shape: the only global state is which vnodes exist, and a
  vnode's leader answers for the metadata it owns (the meetup transcript, 502-508 and 609-613). Only the
  owners can make an id known; the wider question below can only keep an id, and it departs from that
  shape for a reason `docs/ARCHITECTURE.md` records ("a vnode refuses the arc it gave away").

  Malachi co-locates a topic's ranges and segments on the topic's vnode, while NorthGuard routes a
  range by the hash of the range itself (520-522); that difference predates this function and lives in
  `Malachi.Metadata.segment_routing_topic/1` alone, so the sweep follows it if it ever changes.

  While a split is pending, a topic's metadata can already sit on the new vnode while the ring still
  routes it to the old one, so each id is also routed under the ring the split will install, and asked
  of that owner too. An id counts as known when either owner lists it. One that the split is moving and
  that NEITHER owner lists is returned as `migrating`, not as unknown: the two owners are read at two
  moments, and a topic copied to the new vnode and then extracted from the old one between those two
  reads is listed by neither, although it never stopped existing.

  An id its owner does not list, and that no split is moving, is then asked of every vnode on the ring
  before it can count as unknown. A vnode only stores what was routed to it, but a broker routing
  by a ring gossip had not yet updated can write a new topic to a vnode the recorded ring no longer
  sends it to, and nothing moves it afterwards. Its segments are real, and one that another vnode lists
  is returned as `misplaced`, never as unknown. The wider question costs only the ids that were about
  to be declared absent, which on a healthy cluster are the real orphans alone.

  An id that does not carry a topic cannot be routed and is returned as `unroutable`, never as unknown:
  the caller must treat it as explained. A vnode that does not answer within `timeout` on any node of
  its placement fails the whole call, because a vnode that did not answer knows nothing the caller can
  act on. Each vnode is addressed by the nodes `Malachi.Cluster.VnodeLocation.resolve/3` finds for it from
  its seed, tried in turn within that one `timeout`. Returns `{:error, :no_topology}` when there is no
  ring to route by.
  """
  @spec known_segments(RingTopology.t() | nil, [Metadata.segment_id()], pos_integer()) ::
          {:ok, found()} | {:error, :no_topology | {:vnodes_unreachable, [vnode_id()]}}
  def known_segments(%RingTopology{ring: %HashRing{sorted: [_ | _]}} = topology, segment_ids, timeout) do
    rings = owner_rings(topology)
    placements = owner_placements(topology)
    {routable, unroutable} = Enum.split_with(segment_ids, &is_binary(Metadata.segment_routing_topic(&1)))

    by_owner =
      for id <- routable,
          ring <- rings,
          {:ok, vnode_id} <- [HashRing.route(ring, Metadata.segment_routing_topic(id))],
          reduce: %{} do
        acc -> Map.update(acc, vnode_id, [id], &[id | &1])
      end

    with {:ok, known} <- ask_vnodes(by_owner, placements, timeout) do
      migrating = for id <- routable, moving?(topology, id), not MapSet.member?(known, id), do: id
      absent = for id <- routable, not MapSet.member?(known, id), not moving?(topology, id), do: id

      with {:ok, misplaced} <- ask_everyone(absent, placements, timeout) do
        {:ok, %{known: known, unroutable: unroutable, migrating: migrating, misplaced: MapSet.to_list(misplaced)}}
      end
    end
  end

  def known_segments(_no_ring, _segment_ids, _timeout), do: {:error, :no_topology}

  @doc """
  `known_segments/3` over the topology `read_topology` returns, read again once the owners answered.

  The answers are only worth something if they came from the owners the ring still routes to. A
  topology that moved while the owners were being asked (a split advanced, a pending one appeared) is
  refused as `{:topology_changed, before, after}` rather than trusted, and the caller asks again on its
  next pass. `read_topology` answers `{:ok, topology_or_nil}` or `{:error, reason}`, which is returned.
  """
  @spec known_segments_stable(
          (-> {:ok, RingTopology.t() | nil} | {:error, term()}),
          [Metadata.segment_id()],
          pos_integer()
        ) ::
          {:ok, found()} | {:error, term()}
  def known_segments_stable(read_topology, segment_ids, timeout) when is_function(read_topology, 0) do
    with {:ok, before} <- read_topology.(),
         {:ok, found} <- known_segments(before, segment_ids, timeout),
         {:ok, now} <- read_topology.() do
      if version(before) == version(now),
        do: {:ok, found},
        else: {:error, {:topology_changed, version(before), version(now)}}
    end
  end

  @doc """
  The topics bound to the storage policy `name`, sorted, asked of every vnode `topology` places.

  What `Malachi.Policies.delete/3` must know before it removes a policy: a topic bound to a name nothing
  defines holds its data, so a delete that missed a binding is a retention decision nobody made. The
  answer comes from the vnodes themselves, read linearizably, and never from a node's cached copy of
  their metadata, which misses a vnode it has not reached yet and a bind made through another node since
  its last refresh. The same shape as `known_segments/3`, the other question asked before a destructive
  act, with two differences that both follow from a binding living on its topic's record:

    * every vnode is asked, not only the owner of some id, because the question is about every topic,
      and a topic written to a vnode that does not own it by the ring is still bound;
    * a pending split is refused as `{:error, :split_in_progress}`, because a topic between its two
      owners can be listed by neither (extracted from the source, not yet inserted in the destination)
      and there is no id to recognise it by, as `known_segments/3` does with `moving?`.

  A vnode that does not answer within `timeout` on any node `Malachi.Cluster.VnodeLocation.resolve/3`
  finds for it fails the whole call, as
  `{:error, {:vnodes_unreachable, ids}}`: what it would have said is exactly what the caller cannot do
  without.
  """
  @spec topics_bound_to(RingTopology.t() | nil, Metadata.policy_name(), pos_integer()) ::
          {:ok, [Metadata.topic_name()]}
          | {:error, :no_topology | :split_in_progress | {:vnodes_unreachable, [vnode_id()]}}
  def topics_bound_to(%RingTopology{pending: %{}}, _name, _timeout), do: {:error, :split_in_progress}

  def topics_bound_to(%RingTopology{ring: %HashRing{sorted: [_ | _]}, placements: placements}, name, timeout) do
    answers =
      placements
      |> Map.keys()
      |> BoundedFanout.map(
        timeout,
        fn vnode_id -> {vnode_id, topics_on(locate(vnode_id, placements), timeout)} end,
        fn vnode_id -> {vnode_id, :unreachable} end
      )

    case for({vnode_id, :unreachable} <- answers, do: vnode_id) do
      [] ->
        bound = for {_vnode_id, {:ok, topics}} <- answers, {topic, %{policy: ^name}} <- topics, do: topic
        {:ok, bound |> Enum.sort() |> Enum.dedup()}

      silent ->
        {:error, {:vnodes_unreachable, Enum.sort(silent)}}
    end
  end

  def topics_bound_to(_no_ring, _name, _timeout), do: {:error, :no_topology}

  @doc """
  `topics_bound_to/3` over the topology `read_topology` returns, read again once the vnodes answered,
  refused as `{:topology_changed, before, after}` when it moved in between, for the reason
  `known_segments_stable/3` gives.
  """
  @spec topics_bound_to_stable(
          (-> {:ok, RingTopology.t() | nil} | {:error, term()}),
          Metadata.policy_name(),
          pos_integer()
        ) :: {:ok, [Metadata.topic_name()]} | {:error, term()}
  def topics_bound_to_stable(read_topology, name, timeout) when is_function(read_topology, 0) do
    with {:ok, before} <- read_topology.(),
         {:ok, bound} <- topics_bound_to(before, name, timeout),
         {:ok, now} <- read_topology.() do
      if version(before) == version(now),
        do: {:ok, bound},
        else: {:error, {:topology_changed, version(before), version(now)}}
    end
  end

  @doc """
  The binding of `topic` (`Malachi.Metadata.binding/2`: its root range and the policy it is bound to), read
  linearizably from the vnode the ring routes `topic` to, or `nil` when that vnode holds no record of it.

  What a compare and set on the binding must be planned from: the vnode's own state, never a node's cached
  copy, which misses a bind made through another node since its last refresh. Only the owner by the ring is
  asked, because the bind is routed to it and nowhere else: a record that lives on a vnode the ring does not
  route to (see `known_segments/3`) is one the bind cannot reach, so it reads as `nil` here as well, and the
  plan and the commit answer the same. A pending split is refused as `{:error, :split_in_progress}`, for the
  reason `topics_bound_to/3` gives, and an owner that does not answer fails the call as
  `{:error, {:vnodes_unreachable, [owner]}}`.

  The owner is asked for `topics` and `topic_ranges` only, projected inside the leader with a standard
  library function (`Malachi.Cluster.RaCluster.project/3`), and the binding is computed here.
  """
  @spec topic_binding(RingTopology.t() | nil, Metadata.topic_name(), pos_integer()) ::
          {:ok, Metadata.binding() | nil}
          | {:error, :no_topology | :split_in_progress | {:vnodes_unreachable, [vnode_id()]}}
  def topic_binding(%RingTopology{pending: %{}}, _topic, _timeout), do: {:error, :split_in_progress}

  def topic_binding(%RingTopology{ring: %HashRing{sorted: [_ | _]} = ring, placements: placements}, topic, timeout) do
    {:ok, owner} = HashRing.route(ring, topic)

    case binding_on(locate(owner, placements), topic, timeout) do
      {:ok, binding} -> {:ok, binding}
      :unreachable -> {:error, {:vnodes_unreachable, [owner]}}
    end
  end

  def topic_binding(_no_ring, _topic, _timeout), do: {:error, :no_topology}

  @doc """
  The vnode `topology` routes `topic` to and the servers to try for it, best first. A pending split is refused as
  `{:error, :split_in_progress}`: the topic may be on its way to another vnode, and a decision taken on this one could
  be about a copy of the record that is leaving.
  """
  @spec topic_vnode(RingTopology.t() | nil, Metadata.topic_name()) ::
          {:ok, {vnode_id(), RaCluster.location()}} | {:error, :no_topology | :split_in_progress}
  def topic_vnode(%RingTopology{pending: %{}}, _topic), do: {:error, :split_in_progress}

  def topic_vnode(%RingTopology{ring: %HashRing{sorted: [_ | _]} = ring, placements: placements}, topic) do
    {:ok, owner} = HashRing.route(ring, topic)
    {:ok, {owner, locate(owner, placements)}}
  end

  def topic_vnode(_no_ring, _topic), do: {:error, :no_topology}

  @doc """
  `topic_binding/3` over the topology `read_topology` returns, read again once the vnodes answered, refused
  as `{:topology_changed, before, after}` when it moved in between, for the reason
  `known_segments_stable/3` gives.
  """
  @spec topic_binding_stable(
          (-> {:ok, RingTopology.t() | nil} | {:error, term()}),
          Metadata.topic_name(),
          pos_integer()
        ) :: {:ok, Metadata.binding() | nil} | {:error, term()}
  def topic_binding_stable(read_topology, topic, timeout) when is_function(read_topology, 0) do
    with {:ok, before} <- read_topology.(),
         {:ok, binding} <- topic_binding(before, topic, timeout),
         {:ok, now} <- read_topology.() do
      if version(before) == version(now),
        do: {:ok, binding},
        else: {:error, {:topology_changed, version(before), version(now)}}
    end
  end

  @doc "The ids of the vnodes."
  @spec vnode_ids(t()) :: [vnode_id()]
  def vnode_ids(%__MODULE__{} = state), do: HashRing.vnode_ids(state.ring)

  @doc "Stops and deletes every vnode's Raft cluster (removing on-disk state)."
  @spec delete(t()) :: :ok
  def delete(%__MODULE__{} = state) do
    # Best-effort teardown: delete every vnode through its real member, ignoring individual failures.
    Enum.each(state.vnodes, fn {vnode_id, seed} -> MetadataServer.delete(VnodeLocation.resolve(vnode_id, seed)) end)
    :ok
  end

  # --- internals ---

  # The vnode's replicated Metadata, or `:unreachable` when its cluster does not answer (still
  # electing, not bootstrapped yet, or partitioned). A linearizable query runs on the (possibly remote)
  # leader, so use a named stdlib function rather than a module-local closure, which the leader node
  # may not have loaded.
  defp vnode_metadata(server_id, timeout) do
    case MetadataServer.query(server_id, &Function.identity/1, timeout) do
      {:ok, metadata} -> {:ok, metadata}
      {:error, _reason} -> :unreachable
    end
  end

  # One bounded read per vnode, concurrently: the reads are independent, and a vnode that is going to
  # cost the whole timeout must not hold the others behind it. A read that overran is reported as the
  # unreachable vnode it is, which is a case this module already answers for.
  defp read_vnodes(vnodes, timeout) do
    vnodes
    |> Map.to_list()
    |> BoundedFanout.map(
      timeout,
      fn {vnode_id, seed} -> {vnode_id, vnode_metadata(VnodeLocation.resolve(vnode_id, seed), timeout)} end,
      fn {vnode_id, _seed} -> {vnode_id, :unreachable} end
    )
  end

  # The ring routing uses now, plus the one a pending split will install. `HashRing.add_vnode/3` refuses a
  # token already on the ring, which is what a split that already advanced looks like, and then the
  # current ring is the only one.
  defp owner_rings(%RingTopology{ring: ring, pending: %{new_vnode: new_vnode, token: token}}) do
    case HashRing.add_vnode(ring, new_vnode, token) do
      {:ok, advanced} -> [ring, advanced]
      {:error, _already_placed} -> [ring]
    end
  end

  defp owner_rings(%RingTopology{ring: ring}), do: [ring]

  # One bounded read per vnode, concurrently, of which of `ids` each lists. A vnode that does not answer
  # fails the whole question: what it would have said is exactly what the caller cannot do without.
  defp ask_vnodes(by_vnode, _placements, _timeout) when map_size(by_vnode) == 0, do: {:ok, MapSet.new()}

  defp ask_vnodes(by_vnode, placements, timeout) do
    answers =
      by_vnode
      |> Map.to_list()
      |> BoundedFanout.map(
        timeout,
        fn {vnode_id, ids} -> {vnode_id, known_on(locate(vnode_id, placements), ids, timeout)} end,
        fn {vnode_id, _ids} -> {vnode_id, :unreachable} end
      )

    case for({vnode_id, :unreachable} <- answers, do: vnode_id) do
      [] -> {:ok, for({_vnode_id, {:ok, known}} <- answers, id <- known, into: MapSet.new(), do: id)}
      silent -> {:error, {:vnodes_unreachable, Enum.sort(silent)}}
    end
  end

  # The ids no owner listed, asked of every vnode the topology places. Nothing to ask costs nothing.
  defp ask_everyone([], _placements, _timeout), do: {:ok, MapSet.new()}

  defp ask_everyone(ids, placements, timeout),
    do: ask_vnodes(Map.new(Map.keys(placements), &{&1, ids}), placements, timeout)

  # Whether a pending split is moving this id: the ring it will install sends it to the new vnode.
  defp moving?(%RingTopology{pending: %{new_vnode: new_vnode}} = topology, id) do
    case owner_rings(topology) do
      [_current, advanced] -> HashRing.route(advanced, Metadata.segment_routing_topic(id)) == {:ok, new_vnode}
      [_current] -> false
    end
  end

  defp moving?(%RingTopology{}, _id), do: false

  defp owner_placements(%RingTopology{placements: placements, pending: %{new_vnode: new_vnode, nodes: nodes}}),
    do: Map.put_new(placements, new_vnode, nodes)

  defp owner_placements(%RingTopology{placements: placements}), do: placements

  defp version(%RingTopology{version: version}), do: version
  defp version(nil), do: nil

  defp locate(vnode_id, placements), do: VnodeLocation.resolve(vnode_id, Map.get(placements, vnode_id, []))

  # A seed is where the vnode was put, not necessarily where its members are now (a rebalance moves them),
  # so each node `locate/2` found is tried in turn and the first answer wins, all within one `timeout`:
  # the caller's bound covers the vnode, not each node.
  defp known_on(location, ids, timeout) do
    first_answer(location, timeout, &MetadataServer.segments/2, fn segments ->
      for(id <- ids, Map.has_key?(segments, id), into: MapSet.new(), do: id)
    end)
  end

  # The binding of `topic` on its vnode, from the first node that answers, as in `known_on/3`.
  defp binding_on(location, topic, timeout) do
    first_answer(location, timeout, &topic_state/2, fn %{topics: topics} = state ->
      case Map.fetch(topics, topic) do
        {:ok, record} -> Metadata.topic_binding(record, state |> Map.get(:topic_ranges, %{}) |> Map.get(topic, []))
        :error -> nil
      end
    end)
  end

  defp topic_state(server_id, timeout) do
    case RaCluster.project(server_id, {:maps, :with, [[:topics, :topic_ranges]]}, timeout) do
      {:ok, %{topics: topics} = state} when is_map(topics) -> {:ok, state}
      {:ok, other} -> {:error, {:unexpected_state, other}}
      {:error, _reason} = error -> error
    end
  end

  # The vnode's topic records from the first node that answers, as in `known_on/3`.
  defp topics_on(location, timeout), do: first_answer(location, timeout, &MetadataServer.topics/2, & &1)

  defp first_answer(location, timeout, read, project) do
    deadline = System.monotonic_time(:millisecond) + timeout

    Enum.reduce_while(List.wrap(location), :unreachable, fn server_id, :unreachable ->
      case deadline - System.monotonic_time(:millisecond) do
        left when left > 0 ->
          case read.(server_id, left) do
            {:ok, answer} -> {:halt, {:ok, project.(answer)}}
            {:error, _reason} -> {:cont, :unreachable}
          end

        _spent ->
          {:halt, :unreachable}
      end
    end)
  end

  # The placeholder keeps the cache shape total (every vnode on the ring has an entry). It is only a
  # placeholder: the caller is told which entries it stands for, and decides whether to keep its own
  # previous view instead.
  defp metadata_or_empty({:ok, metadata}), do: Metadata.as_cache(metadata)
  defp metadata_or_empty(:unreachable), do: Metadata.new()

  defp with_vnode(state, topic_name, fun) do
    case HashRing.route(state.ring, topic_name) do
      {:error, :empty} -> {:error, :no_vnode}
      {:ok, vnode_id} -> fun.(server_for(state, vnode_id))
    end
  end

  # The migration loop shared by a fresh split (`migrate_displaced`, which rolls back on failure) and a
  # resumed one (`complete_split`, which does not). For each source vnode, migrate its topics that now route
  # to the new vnode under `new_ring`; halt on the first failure. Walks the sources in a deterministic
  # (id-sorted) order so a split, and any partial state a failure leaves - is reproducible rather than
  # dependent on map iteration order.
  defp do_migrate(state, new_ring, new_vnode_id, new_server_id, budget) do
    case migrate_sources(state, new_ring, new_vnode_id, new_server_id, budget) do
      {:unread, _source_id, error} -> error
      ok_or_error -> ok_or_error
    end
  end

  # `do_migrate`, telling a source that could not even be read (`{:unread, source_id, error}`) from any
  # other failure: nothing of that source was fenced, which the rollback needs to know.
  defp migrate_sources(state, new_ring, new_vnode_id, new_server_id, budget) do
    Enum.reduce_while(Enum.sort(state.vnodes), :ok, fn {source_id, _seed}, :ok ->
      case migrate_from(state, source_id, new_server_id, new_ring, new_vnode_id, budget) do
        :ok -> {:cont, :ok}
        error -> {:halt, error}
      end
    end)
  end

  # `do_migrate` for a **fresh** split: on a failure that is not the lease's it rolls back (moves anything
  # that reached the new vnode back to its old-ring owner and lifts any fence left on a source), so a failed
  # split leaves no orphaned topic and no stuck fence. Never without the lease: a split that ran out of it,
  # or whose rollback did, is left for a reconcile, and so is a rollback that left topics
  # on the new vnode, which the caller must not report as undone.
  defp migrate_displaced(state, new_ring, new_vnode_id, new_server_id, budget) do
    case migrate_sources(state, new_ring, new_vnode_id, new_server_id, budget) do
      :ok ->
        :ok

      {:error, {:lost_lease, _step}} = lost ->
        lost

      {:unread, source_id, {:error, reason} = error} ->
        undo(state, new_server_id, budget, %{uncertain: [], unread: source_id, ceding: []}, reason, error)

      {:error, reason} = error ->
        known = %{uncertain: uncertain_topics(reason), unread: nil, ceding: uncertain_arcs(reason)}
        undo(state, new_server_id, budget, known, reason, error)
    end
  end

  defp undo(state, new_server_id, budget, known, reason, error) do
    case roll_back(state, new_server_id, budget, known) do
      {:ok, :complete} -> drop_new_vnode(new_server_id, budget, error)
      {:ok, :incomplete} -> {:error, {:rollback_incomplete, reason}}
      {:error, {:lost_lease, _step}} = lost -> lost
    end
  end

  # The topics the failed forward pass may have left on the new vnode without the new vnode saying so: the
  # one whose move failed, since its insert may have landed. A fence that failed sent no insert, and every
  # topic after the failing one was fenced but never sent.
  defp uncertain_topics({:migrate, name, _reason}), do: [name]
  defp uncertain_topics(_reason), do: []

  # The arc whose ceding the source did not confirm: it may have been ceded, or be ceded after the rollback
  # reads the source, so it is given back whatever that read says.
  defp uncertain_arcs({:cede, {_source_id, _arc} = ceding, _reason}), do: [ceding]
  defp uncertain_arcs(_reason), do: []

  # A rolled-back split leaves the new vnode's cluster empty, and nothing routes to it once its intent is
  # cleared: delete it, as `abort_split/3` does, so a later split with the same id starts it afresh. Only
  # while a whole request timeout still fits in the lease, since a reconcile starts the
  # same cluster to move topics into it, and a late delete would take them with it. Without the time the
  # split is left for that reconcile, which completes it forward from the empty cluster.
  defp drop_new_vnode(new_server_id, budget, error) do
    case rollback_timeout(budget, {:roll_back, :delete}) do
      {:ok, _timeout} ->
        # best-effort: the rollback itself is complete, and a cluster left behind only holds nothing
        _ = MetadataServer.delete(new_server_id)
        error

      lost ->
        lost
    end
  end

  # Takes the new vnode's arc from `source_id`, if that is the vnode that owns it on the ring from before the
  # split: from then on it refuses a command on a topic of the arc that it does not hold, so nothing is
  # created there after the topics to move are listed, and nothing is acknowledged there for one that has
  # left. Answers the source's state as read once the arc is ceded, or `metadata` for any other source. A
  # group whose machine version is still below the command's (an upgrade not finalized) refuses it: the split
  # goes on without it, as every split did before, and says so.
  defp cede_arc(source_id, source_server, metadata, state, new_ring, new_vnode_id, budget) do
    {:ok, {from, to}} = HashRing.boundaries(new_ring, new_vnode_id)
    arc = {from, to, new_ring.ring_size}

    if HashRing.owner_at(state.ring, to) == {:ok, source_id} do
      with {:ok, timeout} <- step_timeout(budget, {:cede, source_id}),
           :ok <- ceded(source_server, {source_id, arc}, new_vnode_id, timeout) do
        budgeted_read(source_server, {:read, source_id}, budget)
      end
    else
      {:ok, metadata}
    end
  end

  defp ceded(source_server, {source_id, arc} = ceding, new_vnode_id, timeout) do
    case MetadataServer.command(source_server, {:cede_arc, arc}, timeout) do
      {:ok, :ok} ->
        :ok

      {:ok, reply} = answer ->
        if MachineVersion.refusal?(reply) do
          Logger.warning(I18n.t(:split_arc_not_ceded, source: inspect(source_id), vnode: inspect(new_vnode_id)))
          :ok
        else
          {:error, {:cede, ceding, answer}}
        end

      error ->
        {:error, {:cede, ceding, error}}
    end
  end

  # Find the source's topics that now route to the new vnode, **fence** them (seal-first, so no write can
  # race the copy), then re-snapshot the now-stable source and migrate each from that snapshot. The re-read
  # after fencing captures any write that landed before the fence. The read is linearizable, and the
  # whole state comes back: `MetadataServer.query/3` applies its function here, in the caller.
  defp migrate_from(state, source_id, new_server, new_ring, new_vnode_id, budget) do
    source_server = server_for(state, source_id)

    case budgeted_read(source_server, {:read, source_id}, budget) do
      {:ok, metadata} ->
        with {:ok, metadata} <- cede_arc(source_id, source_server, metadata, state, new_ring, new_vnode_id, budget),
             displaced = displaced_topics(metadata, new_ring, new_vnode_id),
             :ok <- fence_topics(source_server, displaced, budget),
             {:ok, snapshot} <- budgeted_read(source_server, {:read, source_id}, budget),
             :ok <- carry_floors(source_id, snapshot, new_server, budget) do
          migrate_topics(source_server, new_server, snapshot, displaced, budget)
        end

      {:error, {:lost_lease, _step}} = lost ->
        lost

      unread ->
        {:unread, source_id, unread}
    end
  end

  # A topic the source deleted leaves nothing to move, but its name may be created again on the new vnode, which
  # has to number it above the deleted one (`Malachi.Metadata`'s floors). They are sent before any topic, from a
  # read taken after the arc was ceded and its topics fenced, so no delete of the arc comes after them. A source
  # that retired no topic has nothing to send, which is every source below the command's version. Sending them
  # twice, or to a vnode the rollback then deletes, changes nothing.
  defp carry_floors(_source_id, %Metadata{range_seq_floor: 0}, _new_server, _budget), do: :ok

  defp carry_floors(source_id, snapshot, new_server, budget) do
    with {:ok, timeout} <- step_timeout(budget, {:floors, source_id}) do
      case MetadataServer.command(new_server, Metadata.floors_command(snapshot), timeout) do
        {:ok, :ok} -> :ok
        {:error, reason} -> {:error, {:floors, source_id, unreached_or_error(reason)}}
        refused -> {:error, {:floors, source_id, refused}}
      end
    end
  end

  defp unreached_or_error(reason),
    do: if(RaCluster.unreached?(reason), do: {:unreached, reason}, else: {:error, reason})

  defp displaced_topics(metadata, new_ring, new_vnode_id) do
    for name <- Map.keys(metadata.topics), HashRing.route(new_ring, name) == {:ok, new_vnode_id}, do: name
  end

  # Fence each displaced topic on the source so concurrent writes to it are rejected during the copy. A
  # failed migration leaves the remaining fences up (writes stay blocked) for the coordinator to reconcile.
  defp fence_topics(source_server, names, budget) do
    Enum.reduce_while(names, :ok, fn name, :ok ->
      with {:ok, timeout} <- step_timeout(budget, {:fence, name}),
           {:ok, :ok} <- MetadataServer.command(source_server, {:begin_migration, name}, timeout) do
        {:cont, :ok}
      else
        {:error, {:lost_lease, _step}} = lost -> {:halt, lost}
        other -> {:halt, {:error, {:fence, name, other}}}
      end
    end)
  end

  defp migrate_topics(source_server, new_server, snapshot, names, budget) do
    timeout_for = &step_timeout(budget, &1)

    Enum.reduce_while(names, :ok, fn name, :ok ->
      case move_topic(:forward, source_server, new_server, Metadata.export_topic(snapshot, name), name, timeout_for) do
        :ok -> {:cont, :ok}
        error -> {:halt, error}
      end
    end)
  end

  # Move a topic between vnodes, copy-first: insert its `export` into `to_server`'s log, then extract it
  # from `from_server`'s: a failure before the extract leaves the source intact (no loss); after it, a
  # harmless duplicate. Used to migrate (source→new) and to roll a failed split back (new→source).
  # `timeout_for` answers each request's timeout from its step, or the lease lost at it.
  #
  # Reaching consensus is not the same as succeeding: a machine can commit a command and still refuse it
  # (the destination's group may not understand the export yet, see `Malachi.Cluster.MachineVersion`).
  # Only an insert the destination answered `:ok` may be followed by the extract, or a refused insert
  # would delete the topic from both vnodes. A refused extract leaves the source's fence up, so it is a
  # failure too rather than a split that reports success with writes still blocked.
  #
  # Moving a topic back (`:back`) also fences it on `to_server` between the insert and the extract. The
  # copy the forward extract left the source with carries no fence, so a rollback stopped before its
  # extract would otherwise leave the source accepting writes next to the new vnode's stale copy, and the
  # next reconcile's insert merges that copy back over them: a deleted segment or topic would return. A
  # fence the source did not confirm does not stop the move: the extract is still sent, so the source's
  # copy, deleted or not, is the only one left. Only a lease that ran out stops it there.
  #
  # An insert whose destination members could not be reached at all (`RaCluster.unreached_errors/0`) is
  # tagged `{:insert_unreached, reason}`, still under `{:migrate, name, _}`: the insert may have committed
  # before the member went away, so the rollback keeps treating the topic as possibly on the new vnode,
  # while a reconcile can tell a new vnode that is not up yet from a failed move (`complete_split/6`).
  defp move_topic(direction, from_server, to_server, export, name, timeout_for) do
    with {:ok, insert_timeout} <- timeout_for.({:insert, name}),
         :ok <- insert_topic(to_server, export, name, insert_timeout),
         :ok <- fence_moved_back(direction, to_server, name, timeout_for),
         {:ok, extract_timeout} <- timeout_for.({:extract, name}),
         {:ok, extracted} when is_map(extracted) or is_nil(extracted) <-
           MetadataServer.command(from_server, {:extract_topic, name}, extract_timeout) do
      :ok
    else
      {:error, {:lost_lease, _step}} = lost -> lost
      {:error, {:migrate, ^name, _reason}} = failed -> failed
      {:ok, {:error, reason}} -> {:error, {:migrate, name, {:refused, reason}}}
      error -> {:error, {:migrate, name, error}}
    end
  end

  defp insert_topic(to_server, export, name, timeout) do
    case MetadataServer.command(to_server, {:insert_topic, export}, timeout) do
      {:ok, :ok} ->
        :ok

      {:ok, {:error, reason}} ->
        {:error, {:migrate, name, {:refused, reason}}}

      {:error, reason} = error ->
        if RaCluster.unreached?(reason),
          do: {:error, {:migrate, name, {:insert_unreached, reason}}},
          else: {:error, {:migrate, name, error}}

      other ->
        {:error, {:migrate, name, other}}
    end
  end

  defp fence_moved_back(:forward, _server, _name, _timeout_for), do: :ok

  defp fence_moved_back(:back, server, name, timeout_for) do
    with {:ok, timeout} <- timeout_for.({:fence, name}) do
      # whatever it answers (a timeout, or `:no_such_topic` for a topic deleted since the insert), the
      # extract that follows is owed: skipping it would leave the new vnode's copy to come back
      _ = MetadataServer.command(server, {:begin_migration, name}, timeout)
      :ok
    end
  end

  # Rollback of a failed split, **derived from the current state** (no per-step tracking): move every topic
  # that reached the new vnode back to the source it owns under the (unchanged) ring, read what the new
  # vnode still holds, then lift the migration fences left on the sources, except those of the topics
  # that may still be there. Idempotent. A move back that fails is passed over, but a step the budget
  # cannot cover stops the rollback with the lease lost at it: each step needs a whole request timeout
  # left (`rollback_timeout/2`).
  #
  # A fence is the only thing keeping a source's copy from taking writes the next reconcile's merging
  # insert would undo, so a topic still on the new vnode keeps its fence. When the new vnode does not say
  # what it holds, those are the `known.uncertain` topics (from the forward pass, or `:all`) and the ones
  # whose move back failed; every other fence is lifted, so a topic with no copy there keeps sealing and
  # healing its segments. Answers `:complete` only when the new vnode is confirmed empty and every fence
  # was lifted: a source that does not answer counts as a fence not lifted, unless it is `known.unread`,
  # the one the forward pass could not read and so never fenced. Otherwise the split is left for a
  # reconcile to complete forward.
  #
  # The arc the source ceded goes back last, and only then: until every topic is known to be home, one the
  # source does not hold may be on the new vnode, and the arc is what keeps the source from taking commands
  # for it. A topic the source does hold takes writes meanwhile, as the arc never refuses one.
  defp roll_back(state, new_server_id, budget, known) do
    timeout_for = fn step -> rollback_timeout(budget, {:roll_back, step}, rollback_needs_ms(step)) end

    with {:ok, not_moved} <- move_back(state, new_server_id, timeout_for),
         {:ok, left} <- topics_left(new_server_id, timeout_for),
         keep = fenced_to_keep(left, known.uncertain, not_moved),
         {:ok, all_lifted?, arcs} <- lift_fences(state, keep, known.unread, timeout_for) do
      if left == [] and all_lifted?,
        do: reclaim_arcs(state, Enum.uniq(known.ceding ++ arcs), timeout_for),
        else: {:ok, :incomplete}
    end
  end

  # Gives each source back the arcs it ceded to a split that did not complete: those the ring, which such a
  # split never advanced, still routes to it.
  defp reclaim_arcs(state, arcs, timeout_for) do
    pending = for {source_id, {_from, to, _size} = arc} <- arcs, owns?(state, source_id, to), do: {source_id, arc}

    Enum.reduce_while(pending, {:ok, :complete}, fn {source_id, arc}, done ->
      with {:ok, timeout} <- timeout_for.({:reclaim, source_id}),
           {:ok, reply} <- MetadataServer.command(server_for(state, source_id), {:reclaim_arc, arc}, timeout) do
        # a group below the command's version refuses it, and so cannot have ceded the arc either
        if reply == :ok or MachineVersion.refusal?(reply), do: {:cont, done}, else: {:halt, {:ok, :incomplete}}
      else
        {:error, {:lost_lease, _step}} = lost -> {:halt, lost}
        _unconfirmed -> {:halt, {:ok, :incomplete}}
      end
    end)
  end

  defp owns?(state, vnode_id, position), do: HashRing.owner_at(state.ring, position) == {:ok, vnode_id}

  defp fenced_to_keep(:unknown, :all, _not_moved), do: :all
  defp fenced_to_keep(:unknown, uncertain, not_moved), do: Enum.uniq(uncertain ++ not_moved)
  defp fenced_to_keep(left, _uncertain, _not_moved), do: left

  defp topics_left(new_server_id, timeout_for) do
    with {:ok, timeout} <- timeout_for.(:read_left) do
      case MetadataServer.query(new_server_id, &Function.identity/1, timeout) do
        {:ok, meta} -> {:ok, Enum.sort(Map.keys(meta.topics))}
        _unreachable -> {:ok, :unknown}
      end
    end
  end

  # Answers the topics whose move back failed.
  defp move_back(state, new_server_id, timeout_for) do
    with {:ok, timeout} <- timeout_for.(:read_new),
         {:ok, new_meta} <- MetadataServer.query(new_server_id, &Function.identity/1, timeout) do
      Enum.reduce_while(Map.keys(new_meta.topics), {:ok, []}, fn name, {:ok, not_moved} ->
        case move_back_topic(state, new_server_id, new_meta, name, timeout_for) do
          :ok -> {:cont, {:ok, not_moved}}
          {:error, {:lost_lease, _step}} = lost -> {:halt, lost}
          _failed -> {:cont, {:ok, [name | not_moved]}}
        end
      end)
    else
      {:error, {:lost_lease, _step}} = lost -> lost
      _unreachable -> {:ok, []}
    end
  end

  defp move_back_topic(state, new_server_id, new_meta, name, timeout_for) do
    case HashRing.route(state.ring, name) do
      {:ok, source_vnode} ->
        export = Metadata.export_topic(new_meta, name)
        move_topic(:back, new_server_id, server_for(state, source_vnode), export, name, timeout_for)

      _unrouted ->
        :ok
    end
  end

  # Answers whether every fence it set out to lift was lifted. A source that did not answer, or a fence it
  # did not confirm lifting, leaves the split incomplete rather than a topic refusing writes for good. Beside
  # it, the arcs each source says it ceded, for `reclaim_arcs/3`.
  defp lift_fences(_state, :all, _unread, _timeout_for), do: {:ok, false, []}

  defp lift_fences(state, keep, unread, timeout_for) do
    Enum.reduce_while(Enum.sort(state.vnodes), {:ok, true, []}, fn {source_id, _seed}, {:ok, all?, arcs} ->
      case lift_source_fences(source_id, server_for(state, source_id), keep, source_id == unread, timeout_for) do
        {:ok, lifted?, ceded} -> {:cont, {:ok, all? and lifted?, for(arc <- ceded, do: {source_id, arc}) ++ arcs}}
        {:error, {:lost_lease, _step}} = lost -> {:halt, lost}
      end
    end)
  end

  defp lift_source_fences(source_id, source_server, keep, never_fenced?, timeout_for) do
    with {:ok, timeout} <- timeout_for.({:read, source_id}),
         {:ok, meta} <- MetadataServer.query(source_server, &Function.identity/1, timeout) do
      Enum.reduce_while(Map.keys(meta.migrating) -- keep, {:ok, true, meta.ceded_arcs}, fn name, {:ok, all?, arcs} ->
        case timeout_for.({:lift_fence, name}) do
          {:ok, fence_timeout} ->
            lifted? = MetadataServer.command(source_server, {:end_migration, name}, fence_timeout) == {:ok, :ok}
            {:cont, {:ok, all? and lifted?, arcs}}

          lost ->
            {:halt, lost}
        end
      end)
    else
      {:error, {:lost_lease, _step}} = lost -> lost
      _unreachable -> {:ok, never_fenced?, []}
    end
  end

  # A linearizable read of a vnode's whole state, bounded by the budget like a command.
  defp budgeted_read(server, step, budget) do
    with {:ok, timeout} <- step_timeout(budget, step) do
      MetadataServer.query(server, &Function.identity/1, timeout)
    end
  end

  # The timeout of one request on the way forward: ra's default, or what remains of the budget when that
  # is shorter, or the lease lost at `step` once it has run out.
  defp step_timeout(budget, step) do
    case VnodeMember.request_timeout(budget, @default_timeout) do
      {:ok, timeout} -> {:ok, timeout}
      {:error, :lease_expired} -> {:error, {:lost_lease, step}}
    end
  end

  # The timeout of one rollback request: always ra's whole default, and only while `needs_ms` of the budget
  # is left (that default, or more for a step that must be followed by another). Going forward is what the
  # next holder does anyway; a move back sent late could land after it and delete the topic from both
  # vnodes, so a rollback step that might outlive the lease is not sent.
  defp rollback_timeout(budget, step, needs_ms \\ @default_timeout) do
    case budget.() do
      {:ok, :infinity} -> {:ok, @default_timeout}
      {:ok, remaining_ms} when remaining_ms >= needs_ms -> {:ok, @default_timeout}
      _short_or_expired -> {:error, {:lost_lease, step}}
    end
  end

  # A move back's insert is only sent while the fence that must follow it still fits too: a stop between
  # the two would leave the source with an unfenced copy next to the new vnode's.
  defp rollback_needs_ms({:insert, _name}), do: 2 * @default_timeout
  defp rollback_needs_ms(_step), do: @default_timeout
end
