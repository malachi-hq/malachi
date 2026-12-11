defmodule Malachi.Cluster.RingTopology do
  @moduledoc """
  The cluster's routing topology as a **versioned, gossip-disseminable** value: a `HashRing` (which vnode
  owns which hash arc) plus each vnode's **seed** (`placements`, `%{vnode_id => [node]}`), the set of vnodes
  known to have been formed (`formed_vnodes`), tagged with a monotonic `version`.

  This is how a vnode **split** propagates. NorthGuard keeps *"very minimal global states"* and spreads
  them over its SWIM **dissemination** path (the meetup transcript: *"we also use this dissemination for
  spreading some minimal global like cluster metadata"*); the ring is exactly such minimal global state.
  So rather than a dedicated Raft cluster for the ring (strongly consistent but heavier and less faithful),
  the ring rides the existing gossip and every node converges on the latest version.

  ## The placements are a seed

  A vnode's placement is where it was **first** formed, not where its members are now. A rebalance, the
  repair of counted members and the orphan sweeper all change a vnode's `ra` membership without touching
  the ring, so after the first of them the placement is stale, and `ra` is the only authority on who
  hosts a vnode. The seed decides three things only:

    1. on which nodes the boot path forms a vnode that is **not** in `formed_vnodes` and that no node
       registers (`Malachi.BrokerServer`);
    2. on which nodes a split forms its new vnode;
    3. the order in which addressing tries nodes, as a hint (`Malachi.Cluster.VnodeLocation`).

  It never decides whether a node hosts a vnode, nor who its members are.

  `formed_vnodes` is a one-way mark: once a vnode is in it, the boot path never forms that vnode again,
  whatever answers. A ring written before the mark existed has no such key at all, and reads as marking
  **every** vnode on it (`formed/1`): the release that wrote it formed every vnode of its ring at boot, and
  a rebalance may since have moved any of them off its seed, where the boot path would otherwise form an
  empty group in front of the members. A topology built by this release starts with the field `nil`, which
  marks nothing: its vnodes go through the registration probe until the lease holder marks them.

  Convergence is a CRDT join: `merge/2` keeps the **higher version** (last-version-wins), with a
  deterministic term-order tiebreak on the rare same-version clash, so `merge` is commutative,
  associative and idempotent, and every node reaches the same topology regardless of gossip order. Only
  the rebalancing leader `advance/3`s the version (one writer), so a same-version clash should not arise
  in normal operation; the tiebreak just keeps the math total.

  The topology also carries an optional **pending-split intent** (`begin_split/4`): the durable record of a
  split that is migrating but not yet complete. It rides the same gossip, so if the coordinator driving a
  split crashes, whichever node takes over the lease reads the intent and reconciles the interrupted split
  (see `t:pending/0`). `advance/3` (complete) and `clear_pending/1` (abort) both clear it.
  """

  alias Malachi.Cluster.HashRing

  @typedoc """
  Each vnode's **seed**: the nodes it was first formed on. Not the nodes hosting it now (see the
  moduledoc): `ra` is the authority on that.
  """
  @type placements :: %{term() => [node()]}

  @typedoc """
  A **split in flight**: the durable intent recorded before a split migrates, so a coordinator that takes
  over the lease after the previous one crashed mid-split can reconcile it (`nil` when none is pending).
  Carries what a reconciler needs to identify and undo the split: the new vnode, its ring `token`, and its
  placement `nodes` (the old ring/placements are the topology's own, since a pending split has *not* yet
  advanced the ring).
  """
  @type pending :: %{new_vnode: HashRing.vnode_id(), token: HashRing.token(), nodes: [node()]} | nil

  @type t :: %__MODULE__{
          version: non_neg_integer(),
          ring: HashRing.t() | nil,
          placements: placements(),
          pending: pending(),
          formed_vnodes: MapSet.t() | nil
        }

  defstruct version: 0, ring: nil, placements: %{}, pending: nil, formed_vnodes: nil

  @doc "The initial (version 0) topology for `ring` and its vnode `placements`; no split pending."
  @spec new(HashRing.t(), placements()) :: t()
  def new(%HashRing{} = ring, placements) when is_map(placements) do
    %__MODULE__{version: 0, ring: ring, placements: placements}
  end

  @doc """
  The `%{vnode_id => seed}` map of every vnode with a non-empty seed. What a node addressing the vnodes
  carries: the seed is only a hint, resolved on each call by `Malachi.Cluster.VnodeLocation.resolve/3`.
  """
  @spec seeds(t()) :: %{term() => [node(), ...]}
  def seeds(%__MODULE__{placements: placements}) do
    for {vnode_id, [_ | _] = nodes} <- placements, into: %{}, do: {vnode_id, nodes}
  end

  @doc "The seed of `vnode_id`, `[]` when it has none."
  @spec seed_nodes(t(), term()) :: [node()]
  def seed_nodes(%__MODULE__{placements: placements}, vnode_id), do: Map.get(placements, vnode_id, [])

  @doc """
  Whether `vnode_id` is marked as formed (`formed/1`).
  """
  @spec formed?(t(), term()) :: boolean()
  def formed?(%__MODULE__{} = topology, vnode_id), do: MapSet.member?(formed(topology), vnode_id)

  @doc """
  The vnodes marked as formed. A topology written before the mark existed (no `formed_vnodes` key at all)
  marks every vnode on its ring; one whose field is `nil` marks none. Every writer below keeps what this
  answers, so the first mark written over an old ring keeps all of its vnodes marked.
  """
  @spec formed(t()) :: MapSet.t()
  def formed(%__MODULE__{} = topology) do
    case Map.fetch(topology, :formed_vnodes) do
      {:ok, %MapSet{} = formed} -> formed
      {:ok, nil} -> MapSet.new()
      :error -> ring_vnodes(topology.ring)
    end
  end

  defp ring_vnodes(nil), do: MapSet.new()
  defp ring_vnodes(%HashRing{} = ring), do: ring |> HashRing.vnode_ids() |> MapSet.new()

  @doc """
  Marks `vnode_ids` as formed at `version + 1`, keeping everything else (a pending split included). Only
  the lease holder writes it, once the vnodes answered ready.
  """
  @spec mark_formed(t(), Enumerable.t()) :: t()
  def mark_formed(%__MODULE__{} = topology, vnode_ids) do
    topology
    |> Map.put(:formed_vnodes, MapSet.union(formed(topology), MapSet.new(vnode_ids)))
    |> Map.put(:version, topology.version + 1)
  end

  @doc """
  The topology as the **vnode placement** the boot path speaks: `[{vnode_id, token, nodes}]`, one
  entry per vnode on the ring, ordered by token so it is stable across nodes.

  This is the shape `Malachi.Application` already threads through the sharded control plane (it is
  what `place_vnodes/4` returns), so a ring restored from the durable store drops straight into the
  same wiring that an environment-derived one does. A vnode on the ring with no recorded placement is
  skipped: there is no seed to form or address it from, the same rule `seeds/1` applies.
  """
  @spec vnode_placement(t()) :: [{term(), HashRing.token(), [node()]}]
  def vnode_placement(%__MODULE__{ring: nil}), do: []

  def vnode_placement(%__MODULE__{ring: ring, placements: placements}) do
    for {token, vnode_id} <- ring.sorted,
        match?([_ | _], Map.get(placements, vnode_id)),
        do: {vnode_id, token, Map.fetch!(placements, vnode_id)}
  end

  @doc """
  A new topology at `version + 1` with `ring`/`placements`: the single-writer bump the rebalancing leader
  applies to **complete** a split (or any ring change). The monotonic version is what makes `merge/2`
  converge. Completing a ring change also **clears** any pending-split intent: the split it recorded is now
  reflected in the ring, so there is nothing left to reconcile. The marks of `formed_vnodes` are kept, and
  `newly_formed` (the vnode a split just formed) is added to them.
  """
  @spec advance(t(), HashRing.t(), placements(), [term()]) :: t()
  def advance(%__MODULE__{version: version} = topology, %HashRing{} = ring, placements, newly_formed \\ [])
      when is_map(placements) and is_list(newly_formed) do
    formed = MapSet.union(formed(topology), MapSet.new(newly_formed))
    %__MODULE__{version: version + 1, ring: ring, placements: placements, pending: nil, formed_vnodes: formed}
  end

  @doc """
  Records a **pending split** at `version + 1` **without changing the ring**: the intent that a split of
  `new_vnode_id` at `token` onto `nodes` is now in flight. Written (and gossiped) *before* the migration so
  a coordinator that takes over the lease mid-split can find and reconcile it. The ring still routes by the
  pre-split placement until `advance/3` completes the split (or `clear_pending/1` aborts it).
  """
  @spec begin_split(t(), HashRing.vnode_id(), HashRing.token(), [node()]) :: t()
  def begin_split(%__MODULE__{} = topology, new_vnode_id, token, nodes) when is_list(nodes) do
    topology
    |> Map.put(:version, topology.version + 1)
    |> Map.put(:pending, %{new_vnode: new_vnode_id, token: token, nodes: nodes})
    |> Map.put(:formed_vnodes, formed(topology))
  end

  @doc """
  Drops a pending-split intent at `version + 1`, **keeping the ring unchanged**, how an **aborted** split
  is published (the reconciler rolled the migration back, so the ring stays as it was and the intent is
  gone). Contrast `advance/3`, which clears the intent by moving the ring *forward* to the completed split.
  """
  @spec clear_pending(t()) :: t()
  def clear_pending(%__MODULE__{} = topology) do
    topology
    |> Map.put(:version, topology.version + 1)
    |> Map.put(:pending, nil)
    |> Map.put(:formed_vnodes, formed(topology))
  end

  @doc """
  CRDT join of two observations of the topology: the higher `version` wins; a same-version clash is broken
  deterministically by Erlang term order (so the result is independent of argument order). Idempotent
  (`merge(a, a) == a`), commutative and associative.
  """
  @spec merge(t(), t()) :: t()
  def merge(%__MODULE__{} = a, %__MODULE__{} = b) do
    cond do
      b.version > a.version -> b
      a.version > b.version -> a
      # same version (rare, since only the leader advances): a deterministic total order on the serialized
      # value keeps the join order-independent: comparing the binaries, not the structs (which would be a
      # meaningless structural comparison)
      :erlang.term_to_binary(b) > :erlang.term_to_binary(a) -> b
      true -> a
    end
  end
end
