defmodule Malachi.Cluster.DSRSM do
  @moduledoc """
  The Dynamically-Sharded Replicated State Machine: a `Malachi.Cluster.HashRing` plus one
  `Malachi.Metadata` state machine per vnode. Metadata commands and queries are routed by
  consistent hashing to the vnode that owns them, so the cluster's metadata is sharded
  across vnodes (and different topics land on different vnodes, avoiding hotspots).

  ## Sharding granularity

  A topic's metadata: the topic plus **all** its ranges and segments - is co-located on a
  single vnode, routed by **topic name**. Every command and query therefore carries the
  topic name. This keeps each operation single-vnode and keeps range ids unique within the
  vnode that owns them.

  NorthGuard additionally shards a topic's ranges/segments by *range id* across vnodes (so a
  single hot topic spreads out). That requires cross-vnode operations and a
  globally-unique range-id scheme, so it, and **vnode split** (rebalancing, which migrates
  metadata between vnodes): are deferred to a later increment. See `docs/ARCHITECTURE.md`.

  ## Caller contract: `(topic_name, range_id/segment_id)` must match, and is enforced

  Because the topic name is used only for *routing*, the target `range_id`/`segment_id` of a mutating
  command must actually belong to `topic_name`: several co-located topics share a vnode (range ids are
  only unique within one), so a command naming topic A but targeting a range of co-located topic B would
  otherwise act on B's range. `command/3` now rejects that pair with `{:error, :range_topic_mismatch}`,
  comparing `topic_name` against the topic the command's range/segment id embeds
  (`Malachi.Metadata.routed_to_foreign_topic?/2`, over the `{topic, seq}` range id or the `{range_id, seq}`
  segment id, and both ids of a merge). Only range/segment commands are checked: a command that names its
  topic directly cannot be aimed at a co-located topic's range. The broker only ever derives `topic_name`
  from the command, so this is defense in depth against a future or direct caller, not a bug the broker
  can hit today.

  > When range-id sharding lands, range/segment operations route by range id and the range's own vnode is
  > authoritative, so the topic param drops out for those ops and the mismatch cannot even be expressed.
  > The structural check here stays correct in the meantime.

  Like `Metadata`, this is a pure, deterministic value: `command/3` returns
  `{new_dsrsm, reply}`. Backing each vnode with its own `ra` group leaves this routing layer
  unchanged; see `Malachi.Cluster.ReplicatedDSRSM`, which does exactly that.
  """

  alias Malachi.Cluster.HashRing
  alias Malachi.Metadata

  @type vnode_id :: HashRing.vnode_id()

  @type t :: %__MODULE__{
          ring: HashRing.t(),
          vnodes: %{vnode_id() => Metadata.t()},
          ceded: %{vnode_id() => [Metadata.ceded_arc()]}
        }

  # `ceded` is filled only by a read of the control plane (`Malachi.Cluster.ReplicatedDSRSM.snapshot/2`): the arcs
  # each vnode had given to a split when it was read, for `retain_ceded/2`.
  defstruct ring: nil, vnodes: %{}, ceded: %{}

  @doc """
  Builds an empty DS-RSM with no vnodes. Options are forwarded to `HashRing.new/1`
  (e.g. `:ring_bits`).
  """
  @spec new(keyword()) :: t()
  def new(opts \\ []), do: %__MODULE__{ring: HashRing.new(opts), vnodes: %{}}

  @doc """
  A DS-RSM with a single vnode holding `metadata`: the trivial, unsharded shape. Seeds a one-vnode
  control plane (the current single-cluster runtime and tests) before real multi-vnode sharding: with
  one vnode every topic routes to it, so behavior matches a plain `Malachi.Metadata`.
  """
  @spec single(Metadata.t()) :: t()
  def single(metadata \\ Metadata.new()) do
    {:ok, ring} = HashRing.add_vnode(HashRing.new(), :vnode_0, 0)
    %__MODULE__{ring: ring, vnodes: %{vnode_0: metadata}}
  end

  @doc """
  A fresh cache with `vnode_ids`' entries taken from `previous` instead: what a reader does with the
  vnodes a snapshot could not reach. Their entry in `fresh` is an empty placeholder, and installing
  that placeholder would erase topics whose records are durable on disk, turning every read of them
  into a successful empty page. Keeping the last view this reader held is stale at worst, and the
  reader already tolerates staleness between refreshes; it is `nil` metadata that has no honest
  reading. A vnode absent from `previous` (never yet reached) keeps the placeholder, since there is no
  older view to keep.
  """
  @spec retain_vnodes(t(), t(), [vnode_id()]) :: t()
  def retain_vnodes(%__MODULE__{} = fresh, %__MODULE__{} = previous, vnode_ids) do
    %{fresh | vnodes: Map.merge(fresh.vnodes, Map.take(previous.vnodes, vnode_ids))}
  end

  @doc """
  A fresh cache that keeps the topics of `previous` a vnode split has moved away while `fresh` still routes them to
  the vnode they left. That vnode answered without them, which reads exactly like a topic that was deleted: a
  producer on the topic would be told its keys fall outside the range, and a reader that the range does not exist,
  until this node has the new ring. The view kept is stale at worst, as in `retain_vnodes/3`, and a command on the
  topic is still decided by the log, which answers `:migrating`.

  Only what `fresh.ceded` says was given away is kept: a topic the vnode dropped for any other reason goes.
  """
  @spec retain_ceded(t(), t()) :: t()
  def retain_ceded(%__MODULE__{ceded: ceded} = fresh, %__MODULE__{} = previous) do
    vnodes =
      Enum.reduce(ceded, fresh.vnodes, fn {vnode_id, arcs}, vnodes ->
        held = Map.fetch!(vnodes, vnode_id)
        before = Map.get(previous.vnodes, vnode_id, Metadata.new())
        gone? = &(Metadata.ceded_topic?(%{held | ceded_arcs: arcs}, &1) and routes_to?(fresh.ring, &1, vnode_id))
        kept = for name <- Map.keys(before.topics), gone?.(name), do: Metadata.export_topic(before, name)
        Map.put(vnodes, vnode_id, Enum.reduce(kept, held, &Metadata.insert_topic(&2, &1)))
      end)

    %{fresh | vnodes: vnodes, ceded: %{}}
  end

  @doc """
  `cache` over a new `ring`: each vnode keeps what the cache held of it, and a topic the ring routes to another vnode
  moves there with it, so a topic a split moved is not unknown here between the new ring and the next read of the
  vnode that took it. A vnode the cache held nothing for starts with the topics moved to it, or empty.
  """
  @spec adopt_ring(t(), HashRing.t()) :: t()
  def adopt_ring(%__MODULE__{} = cache, %HashRing{} = ring) do
    vnodes = Map.new(HashRing.vnode_ids(ring), &{&1, Map.get(cache.vnodes, &1, Metadata.new())})

    moved =
      for {vnode_id, metadata} <- cache.vnodes,
          name <- Map.keys(metadata.topics),
          {:ok, owner} when owner != vnode_id <- [HashRing.route(ring, name)],
          do: {vnode_id, owner, Metadata.export_topic(metadata, name)}

    vnodes =
      Enum.reduce(moved, vnodes, fn {from, to, %{topic: %{name: name}} = export}, vnodes ->
        vnodes = if is_map_key(vnodes, from), do: Map.update!(vnodes, from, &drop_topic(&1, name)), else: vnodes
        # what the cache read of the vnode that owns the topic now is newer than what it held of the one it left
        Map.update!(vnodes, to, &if(is_map_key(&1.topics, name), do: &1, else: Metadata.insert_topic(&1, export)))
      end)

    %__MODULE__{ring: ring, vnodes: vnodes}
  end

  defp drop_topic(metadata, name), do: metadata |> Metadata.extract_topic(name) |> elem(0)

  defp routes_to?(ring, name, vnode_id), do: HashRing.route(ring, name) == {:ok, vnode_id}

  @doc """
  A DS-RSM over `ring` whose vnodes already hold `metadata_by_vnode` (`%{vnode_id => Metadata}`):
  used to seed a local read cache that mirrors an authoritative `Malachi.Cluster.ReplicatedDSRSM`
  sharing the same ring: reads are served from this cache, writes routed back through the vnodes' ra
  clusters. `metadata_by_vnode` must key exactly the ring's vnodes.
  """
  @spec seed(HashRing.t(), %{vnode_id() => Metadata.t()}) :: t()
  def seed(%HashRing{} = ring, metadata_by_vnode) when is_map(metadata_by_vnode) do
    %__MODULE__{ring: ring, vnodes: metadata_by_vnode}
  end

  @doc """
  Adds a vnode at `token`, migrating any displaced topics to it: the general "grow the
  ring" entry point. Delegates to `split_vnode/3`, so it is safe whether or not topics
  already exist (migration is a no-op on an empty ring). Propagates `HashRing` placement
  errors (`:token_out_of_range`, `:token_taken`, `:already_present`).
  """
  @spec add_vnode(t(), vnode_id(), HashRing.token()) :: {:ok, t()} | {:error, atom()}
  def add_vnode(%__MODULE__{} = dsrsm, vnode_id, token), do: split_vnode(dsrsm, vnode_id, token)

  @doc """
  Adds a new vnode at `token` and **migrates** to it every topic that now routes there:
  the "dynamically sharded" part of DS-RSM (rebalancing). Adding a vnode only steals an arc
  from one existing vnode, so only that vnode's affected topics move; their full metadata
  (topic + ranges + segments) is relocated. Range ids stay valid because they are globally
  unique (`{topic, seq}`); migration is likewise safe for segments only if segment ids are
  globally unique (the broker-assigned contract, see `Malachi.Metadata`). Propagates
  `HashRing` placement errors.
  """
  @spec split_vnode(t(), vnode_id(), HashRing.token()) :: {:ok, t()} | {:error, atom()}
  def split_vnode(%__MODULE__{} = dsrsm, new_vnode_id, token) do
    case HashRing.add_vnode(dsrsm.ring, new_vnode_id, token) do
      {:ok, ring} ->
        dsrsm = %{dsrsm | ring: ring, vnodes: Map.put(dsrsm.vnodes, new_vnode_id, Metadata.new())}
        {:ok, migrate_displaced_topics(dsrsm, new_vnode_id)}

      {:error, _reason} = error ->
        error
    end
  end

  @doc """
  Routes a `Malachi.Metadata` command to the vnode owning `topic_name` and applies it there,
  returning `{new_dsrsm, reply}`. `reply` is whatever `Metadata.apply/3` returns, or
  `{:error, :no_vnode}` if the ring is empty.

  For range/segment commands, the targeted id **must** belong to `topic_name`, see the
  caller contract in the module docs (a mismatch is not rejected and may act on a
  co-located topic's metadata).
  """
  @spec command(t(), Metadata.topic_name(), Metadata.command()) :: {t(), term()}
  def command(%__MODULE__{} = dsrsm, topic_name, command) do
    if Metadata.routed_to_foreign_topic?(command, topic_name) do
      # A range/segment id in the command belongs to a topic other than `topic_name`. Applying it here
      # would act on a co-located topic's range. Reject it rather than trust the caller to pair them.
      {dsrsm, {:error, :range_topic_mismatch}}
    else
      # In memory there is no log entry to take a timestamp from, so this node's clock stands in for it.
      update_vnode(dsrsm, topic_name, &Metadata.apply(&1, command, System.system_time(:millisecond)))
    end
  end

  @doc """
  Routes `topic_name` to its vnode and updates that vnode's `Metadata` with `update_fun`, the
  general single-vnode mutation combinator. `update_fun` receives the vnode's `Metadata` and returns
  `{new_metadata, reply}` (the `Malachi.Metadata.apply/3` shape); the new metadata replaces the
  vnode's and `reply` is returned as-is. `{dsrsm, {:error, :no_vnode}}` if the ring is empty.

  `command/3` is this with `&Malachi.Metadata.apply(&1, command, now_ms)` (pure but for the clock). A Raft-backed control plane
  injects an authoritative apply here instead (see `Malachi.BrokerServer`), so purity/determinism
  hold only when `update_fun` is itself pure.
  """
  @spec update_vnode(t(), Metadata.topic_name(), (Metadata.t() -> {Metadata.t(), reply})) ::
          {t(), reply | {:error, :no_vnode}}
        when reply: term()
  def update_vnode(%__MODULE__{} = dsrsm, topic_name, update_fun) do
    case HashRing.route(dsrsm.ring, topic_name) do
      {:error, :empty} ->
        {dsrsm, {:error, :no_vnode}}

      {:ok, vnode_id} ->
        {metadata, reply} = update_fun.(Map.fetch!(dsrsm.vnodes, vnode_id))
        {%{dsrsm | vnodes: Map.put(dsrsm.vnodes, vnode_id, metadata)}, reply}
    end
  end

  @doc "The vnode id that owns `topic_name`, or `{:error, :empty}` if the ring has no vnodes."
  @spec vnode_for(t(), Metadata.topic_name()) :: {:ok, vnode_id()} | {:error, :empty}
  def vnode_for(%__MODULE__{} = dsrsm, topic_name), do: HashRing.route(dsrsm.ring, topic_name)

  @doc "The ids of the vnodes."
  @spec vnode_ids(t()) :: [vnode_id()]
  def vnode_ids(%__MODULE__{} = dsrsm), do: HashRing.vnode_ids(dsrsm.ring)

  # --- routed queries (all by topic name) ---

  @doc "The topic metadata, or `nil`."
  @spec get_topic(t(), Metadata.topic_name()) :: Metadata.topic_meta() | nil
  def get_topic(%__MODULE__{} = dsrsm, topic_name) do
    query(dsrsm, topic_name, &Metadata.get_topic(&1, topic_name))
  end

  @doc "All ranges of a topic."
  @spec ranges_of_topic(t(), Metadata.topic_name()) :: [Metadata.range_meta()]
  def ranges_of_topic(%__MODULE__{} = dsrsm, topic_name) do
    query(dsrsm, topic_name, &Metadata.ranges_of_topic(&1, topic_name)) || []
  end

  @doc "The active ranges of a topic."
  @spec active_ranges_of_topic(t(), Metadata.topic_name()) :: [Metadata.range_meta()]
  def active_ranges_of_topic(%__MODULE__{} = dsrsm, topic_name) do
    query(dsrsm, topic_name, &Metadata.active_ranges_of_topic(&1, topic_name)) || []
  end

  @doc "A range of `topic_name`, or `nil`. `range_id` must belong to `topic_name` (see caller contract)."
  @spec get_range(t(), Metadata.topic_name(), Metadata.range_id()) :: Metadata.range_meta() | nil
  def get_range(%__MODULE__{} = dsrsm, topic_name, range_id) do
    query(dsrsm, topic_name, &Metadata.get_range(&1, range_id))
  end

  @doc "A segment of `topic_name`, or `nil`. `segment_id` must belong to `topic_name` (see caller contract)."
  @spec get_segment(t(), Metadata.topic_name(), Metadata.segment_id()) ::
          Metadata.segment_meta() | nil
  def get_segment(%__MODULE__{} = dsrsm, topic_name, segment_id) do
    query(dsrsm, topic_name, &Metadata.get_segment(&1, segment_id))
  end

  @doc "All segments of a range under `topic_name`. `range_id` must belong to `topic_name` (see caller contract)."
  @spec segments_of_range(t(), Metadata.topic_name(), Metadata.range_id()) ::
          [Metadata.segment_meta()]
  def segments_of_range(%__MODULE__{} = dsrsm, topic_name, range_id) do
    query(dsrsm, topic_name, &Metadata.segments_of_range(&1, range_id)) || []
  end

  @doc "A consumer group's committed offsets for `topic_name` (empty if it never committed)."
  @spec committed_offsets(t(), Metadata.group(), Metadata.topic_name()) :: Metadata.offsets()
  def committed_offsets(%__MODULE__{} = dsrsm, group, topic_name) do
    query(dsrsm, topic_name, &Metadata.committed_offsets(&1, group, topic_name)) || %{}
  end

  @doc "Whether a consumer group exists for `topic_name` (`Malachi.Metadata.group_known?/3`)."
  @spec group_known?(t(), Metadata.group(), Metadata.topic_name()) :: boolean()
  def group_known?(%__MODULE__{} = dsrsm, group, topic_name),
    do: query(dsrsm, topic_name, &Metadata.group_known?(&1, group, topic_name)) == true

  @doc """
  The NAME of the storage policy `topic_name` points at, or `nil` if it points at none or the topic is
  unknown. The definition behind the name is a cluster object (`Malachi.Cluster.PolicyStore`).
  """
  @spec topic_policy_name(t(), Metadata.topic_name()) :: Metadata.policy_name() | nil
  def topic_policy_name(%__MODULE__{} = dsrsm, topic_name) do
    query(dsrsm, topic_name, &Metadata.topic_policy_name(&1, topic_name))
  end

  @doc """
  The topics bound to the policy `name` on every vnode, sorted. Reads each vnode's topics where they are
  rather than building `merged_metadata/1`, which copies every range and segment to answer a question
  about one field of the topic records.
  """
  @spec topics_bound_to(t(), Metadata.policy_name()) :: [Metadata.topic_name()]
  def topics_bound_to(%__MODULE__{vnodes: vnodes}, name) do
    vnodes |> Map.values() |> Enum.flat_map(&Metadata.topics_bound_to(&1, name)) |> Enum.sort()
  end

  @doc """
  What judging the backlog of the topics bound to the given policies takes (`Malachi.Metadata.backlog_views/2`),
  from every vnode, read where each is: building `merged_metadata/1` for a few topics would copy them all.
  """
  @spec backlog_views(t(), %{Metadata.policy_name() => [Metadata.group()]}) :: [Metadata.backlog_view()]
  def backlog_views(%__MODULE__{vnodes: vnodes}, groups_by_policy),
    do: vnodes |> Map.values() |> Enum.flat_map(&Metadata.backlog_views(&1, groups_by_policy))

  @doc "The topics some consumer group has committed on, across every vnode."
  @spec committed_topics(t()) :: [Metadata.topic_name()]
  def committed_topics(%__MODULE__{vnodes: vnodes}),
    do: vnodes |> Map.values() |> Enum.flat_map(&Metadata.committed_topics/1)

  @doc """
  The union of every vnode's `Metadata`: a single flat view for whole-cluster consumers (retention,
  healing) that iterate all segments. Topics/ranges/segments/offsets are disjoint across vnodes (each
  topic lives on one vnode), so the union is unambiguous; with one vnode it is that vnode's metadata.
  """
  @spec merged_metadata(t()) :: Metadata.t()
  def merged_metadata(%__MODULE__{vnodes: vnodes}), do: merge_vnodes(vnodes)

  @doc "`merged_metadata/1` of the vnodes alone, for a caller that holds a copy of them and no ring."
  @spec merge_vnodes(%{vnode_id() => Metadata.t()}) :: Metadata.t()
  def merge_vnodes(vnodes) do
    case Map.values(vnodes) do
      [single] -> single
      many -> Enum.reduce(many, Metadata.new(), &merge_metadata/2)
    end
  end

  @typedoc """
  What turns one set of vnodes into another: the vnodes that went away, and for each one that changed, the fields of its
  metadata that did. A field that is a map in both carries only its entries that were put and the keys that were dropped.
  """
  @type changes :: %{
          dropped: [vnode_id()],
          changed: %{vnode_id() => %{atom() => {:set, term()} | {:entries, map(), [term()]}}}
        }

  @doc """
  What changed from the vnodes `old` to `new`, `nil` when nothing did. For a process that hands its metadata to another
  over and over: sending this copies what changed, where sending the metadata copies every segment. A field the two
  share is recognized without being read. One that is another term is compared entry by entry, so a segment sealed costs
  a pass over every segment of its vnode, and so does metadata read again from the control plane, which shares nothing
  with the last one.
  """
  @spec changes(%{vnode_id() => Metadata.t()}, %{vnode_id() => Metadata.t()}) :: changes() | nil
  def changes(old, new) do
    changed =
      for {id, metadata} <- new,
          fields = changed_fields(Map.get(old, id, %Metadata{}), metadata),
          fields != %{} or not is_map_key(old, id),
          into: %{},
          do: {id, fields}

    dropped = Map.keys(old) -- Map.keys(new)
    if changed == %{} and dropped == [], do: nil, else: %{dropped: dropped, changed: changed}
  end

  @doc "`changes/2` the other way: `vnodes` with `changes` applied. `nil` changes nothing."
  @spec apply_changes(%{vnode_id() => Metadata.t()}, changes() | nil) :: %{vnode_id() => Metadata.t()}
  def apply_changes(vnodes, nil), do: vnodes

  def apply_changes(vnodes, %{dropped: dropped, changed: changed}) do
    Enum.reduce(changed, Map.drop(vnodes, dropped), fn {id, fields}, vnodes ->
      Map.put(vnodes, id, Enum.reduce(fields, Map.get(vnodes, id, %Metadata{}), &apply_field/2))
    end)
  end

  defp changed_fields(old, new) do
    for {field, value} <- Map.from_struct(new),
        before = Map.fetch!(old, field),
        value !== before,
        into: %{},
        do: {field, field_change(before, value)}
  end

  defp field_change(before, value) when is_map(before) and is_map(value) and not is_struct(value) do
    put = Map.filter(value, fn {key, entry} -> not match?(%{^key => ^entry}, before) end)
    {:entries, put, for({key, _entry} <- before, not is_map_key(value, key), do: key)}
  end

  defp field_change(_before, value), do: {:set, value}

  defp apply_field({field, {:set, value}}, metadata), do: Map.put(metadata, field, value)

  defp apply_field({field, {:entries, put, dropped}}, metadata),
    do: Map.update!(metadata, field, &(&1 |> Map.drop(dropped) |> Map.merge(put)))

  # --- internals ---

  # Unions one vnode's metadata into the accumulator. Shards are disjoint by topic, so the per-field
  # `Map.merge` never collides; folded from an empty `Metadata`, so one vnode yields exactly it.
  defp merge_metadata(from, acc) do
    %Metadata{
      topics: Map.merge(acc.topics, from.topics),
      ranges: Map.merge(acc.ranges, from.ranges),
      segments: Map.merge(acc.segments, from.segments),
      committed_offsets: Map.merge(acc.committed_offsets, from.committed_offsets),
      group_fences: Map.merge(acc.group_fences, from.group_fences),
      # Shards are disjoint by topic (and range), so the index keys never collide: a plain merge keeps
      # the reverse indexes exact on the merged view too.
      topic_ranges: Map.merge(acc.topic_ranges, from.topic_ranges),
      range_segments: Map.merge(acc.range_segments, from.range_segments),
      range_seq_floor: max(acc.range_seq_floor, from.range_seq_floor),
      group_epoch_floor: max(acc.group_epoch_floor, from.group_epoch_floor)
    }
  end

  # Routes `topic_name` to its vnode and runs `fun` over that vnode's metadata. Returns nil
  # when the ring is empty (the caller turns that into nil/[] per its return contract).
  defp query(dsrsm, topic_name, fun) do
    case HashRing.route(dsrsm.ring, topic_name) do
      {:error, :empty} -> nil
      {:ok, vnode_id} -> fun.(Map.fetch!(dsrsm.vnodes, vnode_id))
    end
  end

  # Moves every topic that now routes to `new_vnode_id` out of whatever vnode currently
  # holds it and into the new one.
  defp migrate_displaced_topics(dsrsm, new_vnode_id) do
    Enum.reduce(dsrsm.vnodes, dsrsm, fn {source_id, _metadata}, acc ->
      if source_id == new_vnode_id do
        acc
      else
        acc
        |> displaced_topics(source_id, new_vnode_id)
        |> Enum.reduce(carry_floors(acc, source_id, new_vnode_id), &migrate_topic(&2, &1, source_id, new_vnode_id))
      end
    end)
  end

  # A topic deleted on the source may be created again on the new vnode, which has to number it above the
  # deleted one as the source would have.
  defp carry_floors(dsrsm, source_id, new_vnode_id) do
    command = dsrsm.vnodes |> Map.fetch!(source_id) |> Metadata.floors_command()
    vnodes = Map.update!(dsrsm.vnodes, new_vnode_id, &elem(Metadata.apply(&1, command), 0))
    %{dsrsm | vnodes: vnodes}
  end

  defp displaced_topics(dsrsm, source_id, new_vnode_id) do
    source_metadata = Map.fetch!(dsrsm.vnodes, source_id)

    for name <- Map.keys(source_metadata.topics),
        HashRing.route(dsrsm.ring, name) == {:ok, new_vnode_id},
        do: name
  end

  defp migrate_topic(dsrsm, name, source_id, new_vnode_id) do
    {source_metadata, export} = Metadata.extract_topic(Map.fetch!(dsrsm.vnodes, source_id), name)

    case export do
      nil ->
        dsrsm

      export ->
        new_metadata = Metadata.insert_topic(Map.fetch!(dsrsm.vnodes, new_vnode_id), export)

        vnodes =
          dsrsm.vnodes
          |> Map.put(source_id, source_metadata)
          |> Map.put(new_vnode_id, new_metadata)

        %{dsrsm | vnodes: vnodes}
    end
  end
end
