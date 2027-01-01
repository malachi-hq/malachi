defmodule Malachi.Cluster.Placement do
  @moduledoc """
  Pure replica **placement and self-healing** policy for segments: the decision layer of the
  data plane. The segment is NorthGuard's unit of replication: each lives on a *replica set* of
  `replication_factor` brokers. This module decides *which* brokers, and which segments have
  lost replicas and must be re-replicated. It is a pure function of `(metadata, available
  brokers, replication factor)`: it never touches storage or the network.

  Placement uses **rendezvous (HRW) hashing**: for a segment, every available broker is scored
  by `:erlang.phash2({segment_id, broker})`, and the top `replication_factor` brokers win. Two
  properties make this the right fit for a Raft-replicated control plane:

    * **Deterministic**: the same inputs yield the same replica set on every replica, so a
      placement decision can be derived inside (or fed through) the `Malachi.Metadata` machine
      without diverging across nodes.
    * **Minimum reshuffle**: removing a broker only moves the segments that broker hosted, and
      `replenish/5` (which `heal/3` and `Malachi.Cluster.SelfHealing` use) keeps every live member of a
      set and only fills the vacated slots, whatever attribute the set was spread over.

  The policy *decides*; `Malachi.Metadata` *records*. `heal/3` returns a list of
  `{:set_segment_replicas, ...}` commands to apply through the RSM (and, later, Raft), it does
  not mutate anything itself.

  `heal/3` and `under_replicated/3` cover **all** segments, sealed as well as active. The healing
  that runs (`Malachi.Cluster.SelfHealing`, driven by `Malachi.Cluster.HealCoordinator`) acts on
  sealed ones only: a sealed segment's offset range is fixed, so re-placing a lost replica is a
  well-defined copy, while an active one is still being written.

  `available_brokers` is an abstract broker set supplied by the caller. Membership (which
  brokers are actually alive) is a separate concern (SWIM, later); taking it as a parameter is
  what keeps this layer pure and pins down the contract that membership will have to satisfy.
  """

  alias Malachi.Cluster.Policy
  alias Malachi.Metadata

  @typedoc "The target replica count, clamped to the number of available brokers."
  @type target :: non_neg_integer()

  @doc """
  Chooses the replica set for `segment_id` from `available_brokers` via rendezvous hashing,
  returning the `min(replication_factor, length(available_brokers))` highest-scoring brokers
  (all distinct). Duplicate brokers in the input are ignored.

  ## Options
    * `:spread` - `{attribute_key, attributes}` to spread replicas across the distinct values of an
      attribute (e.g. `{"rack", %{broker => %{"rack" => "a"}}}`): the best-ranked broker of each
      value is taken first, then the next of each, until `replication_factor`. With `rf <= number of
      values` every replica lands in a different value; otherwise it is best-effort round-robin. This
      is deterministic (rendezvous ranking + stable grouping) and is what makes placement rack/DC
      aware. Omitted → the plain top-`rf` ranking.
    * `:min_domains` - the minimum number of **distinct failure domains** the replica set must span (the
      distinct `:spread` attribute values it covers; without `:spread`, distinct brokers). Best-effort
      spread already maximises domain coverage, but with few domains or missing attributes the set can
      still concentrate; `:min_domains` makes that a checkable guarantee. Absent → no domain requirement.
    * `:policy` - `:soft` (default) keeps the current best-effort behavior; `:hard` **rejects** a
      placement that cannot reach `:min_domains` with `{:error, {:insufficient_domains, covered, required}}`
      so a caller can fail fast instead of silently placing an under-diversified (not HA) replica set.

  Returns `{:error, :no_brokers}` if there are none, `{:error, :invalid_replication_factor}` if
  `replication_factor < 1`, or `{:error, {:insufficient_domains, covered, required}}` under `:hard`.
  """
  @spec place(Metadata.segment_id(), [Metadata.broker()], pos_integer(), keyword()) ::
          {:ok, [Metadata.broker()]}
          | {:error,
             :no_brokers
             | :invalid_replication_factor
             | {:insufficient_domains, non_neg_integer(), pos_integer()}}
  def place(segment_id, available_brokers, replication_factor, opts \\ [])

  def place(_segment_id, _available_brokers, replication_factor, _opts) when replication_factor < 1 do
    {:error, :invalid_replication_factor}
  end

  def place(segment_id, available_brokers, replication_factor, opts) do
    with {:ok, replica_set} <- replenish(segment_id, [], available_brokers, replication_factor, opts) do
      enforce_min_domains(replica_set, opts)
    end
  end

  @doc """
  `place/4`, then `lead_with/4` over the placed set under the same `opts`: a set led by a broker `leads?` accepts,
  that covers every failure domain the placed one does, so `:min_domains` holds as `place/4` checked it.
  """
  @spec place_led(
          Metadata.segment_id(),
          [Metadata.broker()],
          pos_integer(),
          keyword(),
          (Metadata.broker() -> boolean())
        ) ::
          {:ok, [Metadata.broker()]}
          | {:error,
             :no_brokers
             | :invalid_replication_factor
             | {:insufficient_domains, non_neg_integer(), pos_integer()}}
  def place_led(segment_id, available_brokers, replication_factor, opts, leads?) do
    with {:ok, placed} <- place(segment_id, available_brokers, replication_factor, opts) do
      {:ok, lead_with(placed, available_brokers, leads?, opts)}
    end
  end

  @doc """
  `replica_set` with a broker `leads?` accepts at its head: the first such member moved there, the others kept in
  their order. With no such member, the first broker of `available_brokers` (in their order: the one `place/4`
  ranked first) that `leads?` accepts comes in at the head, and one member gives way: the last one in that
  broker's failure domain under `opts`, else the last one whose domain another member also covers, else the last
  one. So the set never covers fewer domains (`domains_covered/2`) than it did, and a `:min_domains` that
  `place/4` met still holds. With none at all, the set is as it was.

  The head of an active segment's set is its primary, the broker producers are routed to, so a broker that does
  not take clients yet must not lead one (`Malachi.Cluster.ServingRole`).

  ## Examples

      iex> serving? = &(&1 not in [:joiner, :j1, :j2])
      iex> Malachi.Cluster.Placement.lead_with([:joiner, :a, :b], [:joiner, :a, :b], serving?)
      [:a, :joiner, :b]
      iex> Malachi.Cluster.Placement.lead_with([:joiner], [:joiner, :a], serving?)
      [:a]
      iex> Malachi.Cluster.Placement.lead_with([:a, :b], [:a, :b], serving?)
      [:a, :b]
      iex> racks = %{j1: %{"rack" => "a"}, j2: %{"rack" => "b"}, s1: %{"rack" => "a"}}
      iex> Malachi.Cluster.Placement.lead_with([:j1, :j2], [:j1, :j2, :s1], serving?, spread: {"rack", racks})
      [:s1, :j2]
  """
  @spec lead_with([Metadata.broker()], [Metadata.broker()], (Metadata.broker() -> boolean()), keyword()) ::
          [Metadata.broker()]
  def lead_with(replica_set, available_brokers, leads?, opts \\ [])

  def lead_with([], _available_brokers, _leads?, _opts), do: []

  def lead_with([head | _] = replica_set, available_brokers, leads?, opts) do
    cond do
      leads?.(head) -> replica_set
      leader = Enum.find(replica_set, leads?) -> [leader | List.delete(replica_set, leader)]
      true -> lead_from_outside(replica_set, available_brokers, leads?, opts)
    end
  end

  defp lead_from_outside(replica_set, available_brokers, leads?, opts) do
    case Enum.find(available_brokers, &(leads?.(&1) and &1 not in replica_set)) do
      nil -> replica_set
      leader -> [leader | give_way(replica_set, leader, opts)]
    end
  end

  # `replica_set` without the member that gives way to `leader` (see `lead_with/4`). With no :spread each broker
  # is its own domain, so that is the last member.
  defp give_way(replica_set, leader, opts) do
    domain = &domain_in(&1, opts)
    backwards = Enum.reverse(replica_set)
    shared? = fn member -> Enum.count(replica_set, &(domain.(&1) == domain.(member))) > 1 end

    member =
      Enum.find(backwards, &(domain.(&1) == domain.(leader))) || Enum.find(backwards, shared?) || hd(backwards)

    List.delete(replica_set, member)
  end

  defp domain_in(broker, opts) do
    case Keyword.get(opts, :spread) do
      {attribute_key, attributes} -> domain_of(broker, attribute_key, attributes)
      nil -> broker
    end
  end

  @doc """
  Fills the vacated slots of a replica set around the replicas that are still there: `place/4` for a set
  that already has members. Every survivor that is in `available_brokers` is kept, in its current order
  (reads go to the head of a sealed segment's set, and the scrubber moves a corrupt head to the back, so
  the order is information), and only `min(replication_factor, available) - survivors` new brokers are
  added after them. A survivor that is not available is dropped; duplicates count once. More survivors
  than the target are all kept: replenishing never shrinks a set.

  The new brokers are taken in rendezvous order. With `:spread`, each one comes from the attribute value
  the set covers least so far (survivors included), ties going to the value whose best broker ranks
  highest. A value no survivor covers is therefore filled first. A broker with no value for the attribute
  falls in the single `nil` value, as in `place/4`. With no survivors this is exactly `place/4` before its
  `:min_domains` check, which `replenish/5` never applies: healing does not refuse a set for diversity.

  Returns `{:error, :no_brokers}` when no broker is available and `{:error, :invalid_replication_factor}`
  when `replication_factor < 1`.

  ## Examples

      iex> attrs = %{a1: %{"rack" => "a"}, a2: %{"rack" => "a"}, b1: %{"rack" => "b"}}
      iex> Malachi.Cluster.Placement.replenish("seg", [:a1], [:a1, :a2, :b1], 2, spread: {"rack", attrs})
      {:ok, [:a1, :b1]}

  """
  @spec replenish(Metadata.segment_id(), [Metadata.broker()], [Metadata.broker()], pos_integer(), keyword()) ::
          {:ok, [Metadata.broker()]} | {:error, :no_brokers | :invalid_replication_factor}
  def replenish(segment_id, survivors, available_brokers, replication_factor, opts \\ [])

  def replenish(_segment_id, _survivors, _available_brokers, replication_factor, _opts) when replication_factor < 1 do
    {:error, :invalid_replication_factor}
  end

  def replenish(segment_id, survivors, available_brokers, replication_factor, opts) do
    case Enum.uniq(available_brokers) do
      [] ->
        {:error, :no_brokers}

      brokers ->
        available = MapSet.new(brokers)
        kept = survivors |> Enum.uniq() |> Enum.filter(&MapSet.member?(available, &1))
        slots = max(0, min(replication_factor, length(brokers)) - length(kept))
        candidates = ranked(segment_id, Enum.reject(brokers, &(&1 in kept)))

        {:ok, kept ++ fill(candidates, kept, slots, Keyword.get(opts, :spread))}
    end
  end

  @doc """
  The placement options that spread a replica set over the attribute `key`, given the brokers'
  `attributes`: `[]` when `key` is `nil` (plain rendezvous ranking). The key a topic uses is
  `Malachi.Cluster.Policy.spread_key/2`.

  ## Examples

      iex> Malachi.Cluster.Placement.spread_opts(nil, %{})
      []

      iex> Malachi.Cluster.Placement.spread_opts("rack", %{a: %{"rack" => "r1"}})
      [spread: {"rack", %{a: %{"rack" => "r1"}}}]

  """
  @spec spread_opts(String.t() | nil, %{Metadata.broker() => map()}) :: keyword()
  def spread_opts(nil, _attributes), do: []
  def spread_opts(key, attributes), do: [spread: {key, attributes}]

  @doc """
  The options `place/4` opens a segment of a topic with: the attribute its storage policy (`nil` when it has none)
  spreads over, and the failure domains `settings` ask for.

  ## Examples

      iex> settings = %{spread_by: "rack", broker_attributes: %{}, min_domains: 2, placement_policy: :hard}
      iex> Malachi.Cluster.Placement.segment_opts(nil, settings)
      [spread: {"rack", %{}}, min_domains: 2, policy: :hard]
      iex> Malachi.Cluster.Placement.segment_opts(%{spread_by: nil}, %{settings | min_domains: nil})
      []

  """
  @spec segment_opts(Policy.t() | nil, %{
          :spread_by => String.t() | nil,
          :broker_attributes => %{Metadata.broker() => map()},
          :min_domains => pos_integer() | nil,
          :placement_policy => :soft | :hard,
          optional(atom()) => term()
        }) :: keyword()
  def segment_opts(topic_policy, settings) do
    spread = topic_policy |> Policy.spread_key(settings.spread_by) |> spread_opts(settings.broker_attributes)

    case settings.min_domains do
      nil -> spread
      min -> spread ++ [min_domains: min, policy: settings.placement_policy]
    end
  end

  @doc """
  Places a **whole set** of `items` across `available_brokers` with **best-effort load balancing** (A2:
  global balancing). Each item still ranks brokers by rendezvous hashing, but a broker at capacity is
  skipped in favour of the next-ranked one, so load spreads instead of piling on the highest-ranked few.
  The soft capacity is `ceil(total_replicas / brokers) + max_skew - 1`: with `max_skew` 1 it targets the
  even share (rounded up); a larger `max_skew` leaves slack, staying closer to plain HRW (which reshuffles
  fewer replicas when membership changes). Returns `[{item, replica_set}]` in the input order; `[]`
  brokers → each item gets `[]`.

  The cap is a **preference, not a hard bound**: replication factor is never sacrificed for balance, so
  when an item cannot otherwise reach `min(rf, brokers)` distinct replicas it takes the least-loaded
  broker even if that exceeds the cap (this can happen with `rf > 1`, where a per-item greedy cannot
  always pack perfectly). In practice HRW is uniform, so the cap holds and load lands even; the hard
  guarantees are that every item gets `min(rf, brokers)` **distinct** replicas and the result is
  **deterministic** (ranking, input order, and running counts are identical on every node). This is a
  **standalone** balancer: it does not combine with `:spread` (rack-aware placement); use one or the
  other for now.
  """
  @spec place_balanced([term()], [Metadata.broker()], pos_integer(), pos_integer()) ::
          [{term(), [Metadata.broker()]}]
  def place_balanced(items, available_brokers, replication_factor, max_skew \\ 1) do
    case Enum.uniq(available_brokers) do
      [] ->
        Enum.map(items, &{&1, []})

      brokers ->
        target = min(replication_factor, length(brokers))
        cap = capacity(length(items) * target, length(brokers), max_skew)

        {placed, _counts} =
          Enum.map_reduce(items, Map.new(brokers, &{&1, 0}), fn item, counts ->
            chosen = pick_balanced(ranked(item, brokers), target, cap, counts)
            {{item, chosen}, bump(counts, chosen)}
          end)

        placed
    end
  end

  @doc """
  The ids of segments that are under-replicated for the given live broker set: those with fewer
  live replicas than the achievable target `min(replication_factor, length(available_brokers))`.

  A replica counts as live only if it is in `available_brokers`, so a segment whose broker has
  left is flagged. The target is clamped to what is achievable, so a cluster that is simply too
  small to reach `replication_factor` is not reported as perpetually under-replicated. Returns a
  sorted list (deterministic).
  """
  @spec under_replicated(Metadata.t(), [Metadata.broker()], pos_integer()) ::
          [Metadata.segment_id()]
  def under_replicated(%Metadata{} = metadata, available_brokers, replication_factor) do
    metadata |> under_replicated_live(available_brokers, replication_factor) |> Enum.map(&elem(&1, 0))
  end

  @doc """
  `under_replicated/3` with the live replica count of each segment, `[{segment_id, live}]` sorted by id: what a
  heal pass orders by (the fewest live copies first), counted once.
  """
  @spec under_replicated_live(Metadata.t(), [Metadata.broker()], pos_integer()) ::
          [{Metadata.segment_id(), non_neg_integer()}]
  def under_replicated_live(%Metadata{} = metadata, available_brokers, replication_factor) do
    live = MapSet.new(available_brokers)
    target = min(replication_factor, MapSet.size(live))

    metadata.segments
    |> Enum.map(fn {id, segment} -> {id, live_count(segment, live)} end)
    |> Enum.filter(fn {_id, count} -> count < target end)
    |> Enum.sort()
  end

  @doc """
  A self-healing plan: a list of `{:set_segment_replicas, segment_id, replica_set}` commands
  that restore every under-replicated segment to a full replica set, to be applied through
  `Malachi.Metadata`. Each set is replenished (`replenish/5`): the surviving live replicas stay, in
  their order, and only the vacated slots are filled, so one pass reaches a fully-replicated fixpoint.
  Returns `[]` when nothing needs healing.
  """
  @spec heal(Metadata.t(), [Metadata.broker()], pos_integer()) :: [Metadata.command()]
  def heal(%Metadata{} = metadata, available_brokers, replication_factor) do
    metadata
    |> under_replicated(available_brokers, replication_factor)
    |> Enum.map(fn segment_id ->
      # under_replicated only yields ids when target > 0, which requires a non-empty broker
      # set, so replenish/5 cannot fail here.
      survivors = Map.fetch!(metadata.segments, segment_id).replica_set
      {:ok, replica_set} = replenish(segment_id, survivors, available_brokers, replication_factor)
      {:set_segment_replicas, segment_id, replica_set}
    end)
  end

  @doc """
  The ids of segments whose replica set covers **fewer than `min_domains`** failure domains
  (`domains_covered/2`, under the placement options `opts_of` answers for the segment's id): i.e. segments whose placement does not meet the failure-domain
  diversity target and so are not HA to that degree. Independent of liveness (it audits the placed set,
  not whether replicas are up); `under_replicated/3` covers lost replicas. Returns a sorted list, for
  alerting/observability (`heal/3` re-replicates for durability but stays best-effort about domains, so a
  cluster that lost a whole domain can converge to a diversity violation this surfaces). Empty when every
  segment meets the target.
  """
  @spec domain_violations(Metadata.t(), pos_integer(), (Metadata.segment_id() -> keyword())) ::
          [Metadata.segment_id()]
  def domain_violations(%Metadata{} = metadata, min_domains, opts_of) do
    metadata.segments
    |> Enum.filter(fn {id, segment} -> domains_covered(segment.replica_set, opts_of.(id)) < min_domains end)
    |> Enum.map(fn {id, _segment} -> id end)
    |> Enum.sort()
  end

  # --- internals ---

  # Enforces the :min_domains guarantee: :soft (or no :min_domains) passes the set through; :hard rejects
  # a set that covers fewer distinct domains than required so the caller fails fast instead of placing a
  # non-HA replica set.
  defp enforce_min_domains(replica_set, opts) do
    # :soft (or no :min_domains) opts out; any other policy enforces the guarantee (crash-proof: no
    # exhaustive match on the policy value).
    case {Keyword.get(opts, :min_domains), Keyword.get(opts, :policy, :soft)} do
      {min, policy} when is_nil(min) or policy == :soft ->
        {:ok, replica_set}

      {min_domains, _enforce} ->
        covered = domains_covered(replica_set, opts)

        if covered >= min_domains do
          {:ok, replica_set}
        else
          {:error, {:insufficient_domains, covered, min_domains}}
        end
    end
  end

  @doc """
  The distinct failure domains `replica_set` covers under `opts`: distinct values of the `:spread`
  attribute, or distinct brokers when there is no `:spread`. A broker with no value for the attribute falls
  in the single `nil` domain, so unlabeled brokers together count as one domain, never as one each.

  ## Examples

      iex> attrs = %{a1: %{"rack" => "a"}, a2: %{"rack" => "a"}, b1: %{"rack" => "b"}}
      iex> Malachi.Cluster.Placement.domains_covered([:a1, :a2, :b1], spread: {"rack", attrs})
      2

      iex> Malachi.Cluster.Placement.domains_covered([:a1, :a2, :a1], [])
      2

  """
  @spec domains_covered([Metadata.broker()], keyword()) :: non_neg_integer()
  def domains_covered(replica_set, opts) do
    case Keyword.get(opts, :spread) do
      {attribute_key, attributes} -> distinct_domains(replica_set, attribute_key, attributes)
      nil -> replica_set |> Enum.uniq() |> length()
    end
  end

  defp distinct_domains(replica_set, attribute_key, attributes) do
    replica_set |> Enum.map(&domain_of(&1, attribute_key, attributes)) |> Enum.uniq() |> length()
  end

  defp domain_of(broker, attribute_key, attributes) do
    attributes |> Map.get(broker, %{}) |> Map.get(attribute_key)
  end

  # Brokers ordered by descending rendezvous score, tie-broken by the broker term for a stable,
  # input-order-independent ranking.
  defp ranked(segment_id, brokers) do
    Enum.sort_by(brokers, fn broker -> {:erlang.phash2({segment_id, broker}), broker} end, :desc)
  end

  # Max replicas a broker may hold so counts differ by at most `max_skew`: ceil(total / brokers) rounds
  # the even share up, and max_skew - 1 adds the allowed slack. ceil via integer division (no floats).
  defp capacity(total_replicas, num_brokers, max_skew) do
    div(total_replicas + num_brokers - 1, num_brokers) + max_skew - 1
  end

  # Picks `target` distinct brokers from the rank-ordered list, preferring ones still under `cap`; if too
  # few remain under cap for this item (a corner case), fills from the least-loaded of the rest so the
  # item still gets `target` replicas.
  defp pick_balanced(ranked, target, cap, counts) do
    {under, at_cap} = Enum.split_with(ranked, fn broker -> Map.fetch!(counts, broker) < cap end)
    chosen = Enum.take(under, target)

    if length(chosen) == target do
      chosen
    else
      fill = at_cap |> Enum.sort_by(&Map.fetch!(counts, &1)) |> Enum.take(target - length(chosen))
      chosen ++ fill
    end
  end

  defp bump(counts, chosen), do: Enum.reduce(chosen, counts, &Map.update!(&2, &1, fn n -> n + 1 end))

  # The `slots` brokers to add after `kept`, from the rank-ordered `candidates`: the first ones in rank
  # order, or, with `:spread`, one at a time from the attribute value covered least so far (counting the
  # brokers already kept), ties going to the value whose best candidate ranks highest. With nothing kept
  # this is a round robin over the values in order of their best rank: the best of each, then the next of
  # each, which is what spreads a new set across racks/DCs. Deterministic: rendezvous ranking and stable
  # grouping.
  defp fill(candidates, _kept, slots, nil), do: Enum.take(candidates, slots)

  defp fill(candidates, kept, slots, {attribute_key, attributes}) do
    domain = &domain_of(&1, attribute_key, attributes)

    groups =
      candidates
      |> Enum.with_index()
      |> Enum.group_by(fn {broker, _rank} -> domain.(broker) end)
      |> Enum.sort_by(fn {_value, [{_best, rank} | _rest]} -> rank end)
      |> Enum.map(fn {value, ranked} -> {value, Enum.map(ranked, &elem(&1, 0))} end)

    take_least_covered(groups, Enum.frequencies_by(kept, domain), slots, [])
  end

  defp take_least_covered(groups, _counts, slots, acc) when groups == [] or slots == 0, do: Enum.reverse(acc)

  defp take_least_covered(groups, counts, slots, acc) do
    # Enum.min_by/2 keeps the first of equal values, which is the group whose best candidate ranks highest.
    {value, [broker | rest]} = Enum.min_by(groups, fn {value, _brokers} -> Map.get(counts, value, 0) end)
    groups = if rest == [], do: List.keydelete(groups, value, 0), else: List.keyreplace(groups, value, 0, {value, rest})

    take_least_covered(groups, Map.update(counts, value, 1, &(&1 + 1)), slots - 1, [broker | acc])
  end

  # Count *distinct* live replicas: a replica set that happens to list a broker twice still
  # provides only one copy, so it must not be mistaken for two toward the target.
  defp live_count(segment, live) do
    segment.replica_set |> Enum.uniq() |> Enum.count(&MapSet.member?(live, &1))
  end
end
