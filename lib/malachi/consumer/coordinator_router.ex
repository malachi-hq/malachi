defmodule Malachi.Consumer.CoordinatorRouter do
  @moduledoc """
  Routes a topic's consumer-group coordination to a single owning node, so every member of a group:
  connected to any broker: reaches the **same** `GroupCoordinator`. The invariant "each range under
  exactly one member" needs one coordination authority per topic; with a local coordinator per node,
  members on different nodes would see divergent assignments.

  Mirrors NorthGuard's request routing: a broker consults its local view of the sharded metadata (the
  `HashRing` over vnodes) to find the vnode that owns the topic, then forwards to the node currently
  **leading** that vnode's Raft cluster (the owner co-locates with the topic's metadata, so the
  coordinator's `active_range_ids/2` resolves against the local broker).

  A cluster whose metadata is one Raft group (no vnodes) routes every topic to that group's leader
  (`put_leader/1`), so it too has one coordination authority while that leader is known, where NorthGuard
  has one per shard. While it is not (an election, a node cut off in a minority), routing falls back to
  the local coordinator like every unresolved case, and the group fence in the control plane still orders
  the checkpoints the group keys commit.
  Single-node / in-memory has no replicated control plane → no topology → everything is `:local`, so the
  behavior is exactly the pre-routing one. The routing decision is a pure function (`location/5`) with
  the topology, live leadership and the resolution of a seed passed in; `resolve/2` is the thin runtime wrapper that reads the
  boot-published topology (`:persistent_term`) and the current Raft leader.

  A sharded topology carries each vnode's **seed** (`Malachi.Cluster.RingTopology`), not its members: a
  rebalance moves members without republishing the ring, so the nodes to ask for a vnode's leader are
  resolved on every call (`Malachi.Cluster.VnodeLocation.resolve/3`), and asking them shares one deadline.
  """

  alias Malachi.Cluster.HashRing
  alias Malachi.Cluster.VnodeLocation

  @topology_key {__MODULE__, :topology}

  @type topology :: %{ring: HashRing.t(), seeds: %{term() => [node()]}} | %{leader_of: term()}
  @type location :: :local | {:remote, node()}

  # -- pure core (topology + leadership passed in; fully unit-testable without a cluster) --

  @doc """
  Decides where a topic's coordination lives. Returns `:local` when this node owns the topic's vnode:
  and, **fail-safe**, whenever there is no topology, the ring can't route, the vnode is unknown, or its
  leader can't be resolved (a resolution gap degrades to the local coordinator rather than dropping the
  request). Returns `{:remote, node}` when another node leads the owning vnode. `leader_fn` maps a
  vnode's location (`t:Malachi.Cluster.RaCluster.location/0`) to the node currently leading it (or `nil`
  if unknown).
  """
  @spec location(term(), topology() | nil, node(), (term() -> node() | nil), (term(), [node()] -> term())) ::
          location()
  def location(topic, topology, this_node, leader_fn, locate \\ &VnodeLocation.resolve/2) do
    with {:ok, _vnode_id, server_id} <- route(topic, topology, locate),
         owner when is_atom(owner) and not is_nil(owner) <- leader_fn.(server_id) do
      if owner == this_node, do: :local, else: {:remote, owner}
    else
      _unresolved -> :local
    end
  end

  @doc "Turns a `location/5` result into a coordinator `GenServer.server()` ref (`{name, node}` if remote)."
  @spec ref(location(), atom()) :: GenServer.server()
  def ref(:local, name), do: name
  def ref({:remote, remote_node}, name), do: {name, remote_node}

  @doc """
  The per-vnode coordinator name derived from a `base_name` and a `vnode_id`. In the sharded control plane
  each led vnode runs its own `GroupCoordinator` (one per vnode, on the leader: the NorthGuard model), so
  routing and the boot wiring must agree on this name.
  """
  @spec coordinator_name(atom(), term()) :: atom()
  def coordinator_name(base_name, vnode_id), do: Module.concat(base_name, to_string(vnode_id))

  # -- runtime resolution (impure: reads persistent_term + live Raft leadership) --

  @doc """
  Resolves the coordinator ref for `topic`. Single-node / in-memory (no topology): the bare `base_name`.
  One Raft group for the whole metadata (`put_leader/1`): `base_name` on its leader, `{base_name, leader}`
  elsewhere.
  Sharded: the topic's vnode owns a **per-vnode** coordinator on its leader, `coordinator_name/2` locally
  when this node leads it, or `{coordinator_name/2, owner_node}` to forward. Falls back to `base_name` when
  the owning vnode or its leader can't be resolved (a transient failover state; the caller re-resolves).
  """
  @spec resolve(atom(), term()) :: GenServer.server()
  def resolve(base_name, topic) do
    with {:ok, vnode_id, target} <- route(topic, topology(), &{:seed, &1, &2}),
         owner when is_atom(owner) and not is_nil(owner) <- leader_node(target) do
      name = if vnode_id == nil, do: base_name, else: coordinator_name(base_name, vnode_id)
      if owner == node(), do: name, else: {name, owner}
    else
      _unresolved -> base_name
    end
  end

  @doc """
  Whether **this** node owns `topic`'s coordination. The owning coordinator uses this to reject work routed
  to it by a stale leadership view.

  Sharded, it is answered from this node's own `ra` view alone (`:ra_leaderboard`, no network): `true`
  only while this node leads the topic's vnode. A topic the ring cannot route, a vnode the topology does
  not know and a leader this node does not know all answer `false`: the request is routed again rather
  than served by a coordinator that cannot show it leads. With no topology (single node, in-memory) it is
  `true`, and a control plane of one Raft group (`put_leader/1`) answers as `location/5` does.
  """
  @spec owns?(term()) :: boolean()
  def owns?(topic), do: owns?(topic, topology(), node(), &:ra_leaderboard.lookup_leader/1)

  @doc false
  @spec owns?(term(), topology() | nil, node(), (term() -> term())) :: boolean()
  def owns?(_topic, nil, _this_node, _lookup_leader), do: true

  def owns?(topic, %{leader_of: _} = topology, this_node, _lookup),
    do: location(topic, topology, this_node, &leader_node/1) == :local

  def owns?(topic, %{ring: ring, seeds: seeds}, this_node, lookup_leader) do
    with {:ok, vnode_id} <- HashRing.route(ring, topic),
         true <- Map.has_key?(seeds, vnode_id) do
      lookup_leader.(vnode_id) == {vnode_id, this_node}
    else
      _unrouted -> false
    end
  end

  # Routes a topic to its owning vnode and the nodes to try for it, or `:error` when there is no
  # topology, the ring can't route, or the vnode is unknown to the seed map. One Raft group for the whole
  # metadata owns every topic, under no vnode id.
  @spec route(term(), topology() | nil, (term(), [node()] -> term())) :: {:ok, term(), term()} | :error
  defp route(_topic, nil, _locate), do: :error
  defp route(_topic, %{leader_of: server_id}, _locate), do: {:ok, nil, server_id}

  defp route(topic, %{ring: ring, seeds: seeds}, locate) do
    with {:ok, vnode_id} <- HashRing.route(ring, topic),
         {:ok, seed} <- Map.fetch(seeds, vnode_id) do
      {:ok, vnode_id, locate.(vnode_id, seed)}
    else
      _unroutable -> :error
    end
  end

  @doc """
  Publishes the routing topology (the ring + each vnode's seed, `%{vnode_id => [node]}`) for `resolve/2`.
  Called at boot when the sharded control plane is established and on every ring this node adopts; unset
  means single-node / in-memory.
  """
  @spec put_topology(HashRing.t(), %{term() => [node()]}) :: :ok
  def put_topology(ring, seeds) when is_map(seeds) do
    :persistent_term.put(@topology_key, %{ring: ring, seeds: seeds})
  end

  @doc """
  Publishes the routing of a control plane that is one Raft group (`server_id`): every topic's coordination
  lives on the node leading it, under the node-wide coordinator's name. Called when the broker joins that
  group; unset means single-node / in-memory.
  """
  @spec put_leader(term()) :: :ok
  def put_leader(server_id), do: :persistent_term.put(@topology_key, %{leader_of: server_id})

  @doc "The current routing topology, or `nil` in single-node / in-memory mode (no replicated control plane)."
  @spec topology() :: topology() | nil
  def topology, do: :persistent_term.get(@topology_key, nil)

  # How long asking another node for a cluster's leader may take: this is read on the coordinator's own
  # loop for every group request, where ra's default 5 s, which an election or a minority member takes in
  # full, would hold every other group.
  @leader_ask_timeout_ms 200

  # ra server ids are `{name, node}`; the node leading the vnode's Raft cluster coordinates its topics. A
  # cluster this node is a member of has its leader in ra's local table, read with no round trip; another
  # (a vnode placed elsewhere) is asked, briefly. A vnode reached through its seed is resolved into a
  # location only when the table does not know its leader: a hosting node never pays for it.
  defp leader_node({:seed, vnode_id, seed}) do
    case :ra_leaderboard.lookup_leader(vnode_id) do
      {_name, owner_node} -> owner_node
      :undefined -> ask_leader(VnodeLocation.resolve(vnode_id, seed))
    end
  end

  defp leader_node([{_name, _node} = server_id | _others] = location), do: leader_node(server_id, location)
  defp leader_node({_name, _node} = server_id), do: leader_node(server_id, server_id)

  defp leader_node({name, _node}, location) do
    case :ra_leaderboard.lookup_leader(name) do
      {_name, owner_node} -> owner_node
      :undefined -> ask_leader(location)
    end
  end

  # Every node of the location is asked in turn, within one deadline for the whole request: a node that
  # hosts nothing answers at once, and one that times out costs what is left, never the bound again.
  defp ask_leader(location) do
    deadline = System.monotonic_time(:millisecond) + @leader_ask_timeout_ms

    Enum.reduce_while(List.wrap(location), nil, fn server_id, nil ->
      case deadline - System.monotonic_time(:millisecond) do
        left when left > 0 ->
          case :ra.members(server_id, left) do
            {:ok, _members, {_name, owner_node}} -> {:halt, owner_node}
            _not_ready -> {:cont, nil}
          end

        _spent ->
          {:halt, nil}
      end
    end)
  end
end
