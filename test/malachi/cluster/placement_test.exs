defmodule Malachi.Cluster.PlacementTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  doctest Malachi.Cluster.Placement

  alias Malachi.Cluster.Placement
  alias Malachi.Metadata

  describe "place/3, edge cases" do
    test "no brokers" do
      assert {:error, :no_brokers} = Placement.place("seg", [], 3)
    end

    test "replication_factor below 1 is rejected" do
      assert {:error, :invalid_replication_factor} = Placement.place("seg", [:a, :b], 0)
      assert {:error, :invalid_replication_factor} = Placement.place("seg", [:a, :b], -1)
    end

    test "fewer brokers than replication_factor degrades to all (distinct) brokers" do
      assert {:ok, replicas} = Placement.place("seg", [:a, :b], 5)
      assert Enum.sort(replicas) == [:a, :b]
    end

    test "duplicate brokers are ignored" do
      assert {:ok, replicas} = Placement.place("seg", [:a, :a, :b, :b], 5)
      assert Enum.sort(replicas) == [:a, :b]
    end

    test "placement is independent of input order (HRW)" do
      {:ok, one} = Placement.place("seg", [:a, :b, :c, :d, :e], 3)
      {:ok, two} = Placement.place("seg", [:e, :d, :c, :b, :a], 3)
      assert one == two
    end
  end

  describe "under_replicated/3 and heal/3, edge cases" do
    test "empty broker set heals nothing (target is 0)" do
      metadata = with_segments([{"s1", [:a, :b]}], rf: 3)
      assert Placement.under_replicated(metadata, [], 3) == []
      assert Placement.heal(metadata, [], 3) == []
    end

    test "a segment with a dead replica is flagged and re-replicated" do
      metadata = with_segments([{"s1", [:a, :b, :c]}], rf: 3)
      # :c left the cluster
      assert Placement.under_replicated(metadata, [:a, :b, :d], 3) == ["s1"]

      assert [{:set_segment_replicas, "s1", replicas}] = Placement.heal(metadata, [:a, :b, :d], 3)
      assert :a in replicas and :b in replicas
      assert :c not in replicas
      assert length(replicas) == 3
    end

    test "under_replicated_live/3 answers each flagged segment's distinct live copies, by id" do
      metadata =
        with_segments([{"s2", [:a, :x, :y]}, {"s1", [:a, :a, :b]}, {"s3", [:x, :y, :z]}, {"s4", [:a, :b, :c]}], rf: 3)

      assert Placement.under_replicated_live(metadata, [:a, :b, :c], 3) == [{"s1", 2}, {"s2", 1}, {"s3", 0}]
      assert Placement.under_replicated(metadata, [:a, :b, :c], 3) == ["s1", "s2", "s3"]
    end

    test "a fully-live segment is not flagged" do
      metadata = with_segments([{"s1", [:a, :b, :c]}], rf: 3)
      assert Placement.under_replicated(metadata, [:a, :b, :c, :d], 3) == []
      assert Placement.heal(metadata, [:a, :b, :c, :d], 3) == []
    end

    test "a duplicated replica counts as one (not two) toward the target" do
      # replica_set lists :a twice → only one real copy, so this is under-replicated for rf 2
      metadata = with_segments([{"s1", [:a, :a]}], rf: 2)
      assert Placement.under_replicated(metadata, [:a, :b, :c], 2) == ["s1"]

      assert [{:set_segment_replicas, "s1", replicas}] = Placement.heal(metadata, [:a, :b, :c], 2)
      assert length(Enum.uniq(replicas)) == 2
    end

    test "sealed segments are healed too" do
      metadata =
        [{"s1", [:a, :b, :c]}]
        |> with_segments(rf: 3)
        |> apply!({:seal_segment, "s1", 100, 0, 0})

      assert Placement.under_replicated(metadata, [:a, :b, :d], 3) == ["s1"]
    end
  end

  describe "properties" do
    property "place/3 returns min(rf, |brokers|) distinct brokers, all from the input" do
      check all(
              brokers <- uniq_list_of(broker(), min_length: 1, max_length: 8),
              rf <- integer(1..10),
              segment_id <- segment_id()
            ) do
        assert {:ok, replicas} = Placement.place(segment_id, brokers, rf)
        assert length(replicas) == min(rf, length(brokers))
        assert length(Enum.uniq(replicas)) == length(replicas)
        assert Enum.all?(replicas, &(&1 in brokers))
      end
    end

    property "placement is deterministic regardless of broker order" do
      check all(
              brokers <- uniq_list_of(broker(), min_length: 1, max_length: 8),
              rf <- integer(1..6),
              segment_id <- segment_id()
            ) do
        {:ok, expected} = Placement.place(segment_id, brokers, rf)
        {:ok, shuffled} = Placement.place(segment_id, Enum.shuffle(brokers), rf)
        assert shuffled == expected
      end
    end

    property "minimum reshuffle: removing one broker keeps every other chosen replica" do
      check all(
              brokers <- uniq_list_of(broker(), min_length: 2, max_length: 8),
              rf <- integer(1..6),
              segment_id <- segment_id()
            ) do
        {:ok, before} = Placement.place(segment_id, brokers, rf)
        removed = Enum.random(brokers)
        {:ok, after_removal} = Placement.place(segment_id, brokers -- [removed], rf)

        # every previously-chosen replica that still exists is still chosen
        for replica <- before, replica != removed do
          assert replica in after_removal
        end
      end
    end

    property "minimum reshuffle: adding one broker changes at most one chosen replica (the new one)" do
      check all(
              brokers <- uniq_list_of(broker(), min_length: 1, max_length: 8),
              rf <- integer(1..6),
              segment_id <- segment_id()
            ) do
        {:ok, before} = Placement.place(segment_id, brokers, rf)

        # a broker id outside the current set: broker() draws 1..100, so one past the max is always new
        new = Enum.max(brokers) + 1
        {:ok, after_add} = Placement.place(segment_id, [new | brokers], rf)

        # HRW only lets the new broker bump an existing replica out; it never reshuffles the survivors
        assert after_add -- before == [] or after_add -- before == [new]
        assert length(before -- after_add) <= 1
      end
    end

    property "heal/3 keeps every live replica of a set, in its order, ahead of the replacements" do
      check all(
              all_brokers <- uniq_list_of(broker(), min_length: 1, max_length: 6),
              rf <- integer(1..5),
              specs <- segment_specs(all_brokers),
              live <- live_subset(all_brokers)
            ) do
        metadata = with_segments(specs, rf: rf)

        for {:set_segment_replicas, segment_id, healed} <- Placement.heal(metadata, live, rf) do
          survivors = metadata.segments |> Map.fetch!(segment_id) |> Map.fetch!(:replica_set) |> Enum.uniq()
          live_survivors = Enum.filter(survivors, &(&1 in live))
          assert Enum.take(healed, length(live_survivors)) == live_survivors
        end
      end
    end

    property "heal/3 reaches a fully-replicated fixpoint in one pass" do
      check all(
              all_brokers <- uniq_list_of(broker(), min_length: 1, max_length: 6),
              rf <- integer(1..5),
              specs <- segment_specs(all_brokers),
              live <- live_subset(all_brokers)
            ) do
        metadata = with_segments(specs, rf: rf)

        healed =
          metadata
          |> Placement.heal(live, rf)
          |> Enum.reduce(metadata, fn command, acc -> apply!(acc, command) end)

        assert Placement.under_replicated(healed, live, rf) == []
      end
    end
  end

  # --- helpers ---

  # Brokers are opaque terms; a large pool keeps uniq_list_of from exhausting the space.
  defp broker, do: integer(1..100)
  defp segment_id, do: string(:alphanumeric, min_length: 1, max_length: 6)

  # Each segment gets an arbitrary (possibly empty / possibly stale) replica set drawn from the
  # full broker pool, mirroring replicas that may since have died.
  defp segment_specs(all_brokers) do
    gen all(
          count <- integer(0..4),
          ids <- uniq_list_of(segment_id(), length: count),
          sets <- list_of(member_subset(all_brokers), length: count)
        ) do
      Enum.zip(ids, sets)
    end
  end

  defp member_subset([]), do: constant([])

  defp member_subset(brokers) do
    bind(list_of(member_of(brokers), max_length: length(brokers)), fn picks ->
      constant(Enum.uniq(picks))
    end)
  end

  defp live_subset([]), do: constant([])
  defp live_subset(all_brokers), do: member_subset(all_brokers)

  describe "lead_with/4 and place_led/5" do
    property "the set is led by a broker that leads when there is one, and covers every domain it did" do
      check all(
              brokers <- uniq_list_of(broker(), min_length: 1, max_length: 8),
              racks <- list_of(member_of(["a", "b", "c"]), length: length(brokers)),
              leading <- list_of(boolean(), length: length(brokers)),
              rf <- integer(1..4),
              segment_id <- segment_id()
            ) do
        attributes = brokers |> Enum.zip(racks) |> Map.new(fn {broker, rack} -> {broker, %{"rack" => rack}} end)
        leads = for {broker, true} <- Enum.zip(brokers, leading), into: MapSet.new(), do: broker
        opts = [spread: {"rack", attributes}]
        {:ok, placed} = Placement.place(segment_id, brokers, rf, opts)

        assert {:ok, led} = Placement.place_led(segment_id, brokers, rf, opts, &MapSet.member?(leads, &1))
        assert length(led) == length(placed)
        assert length(Enum.uniq(led)) == length(led)
        assert Placement.domains_covered(led, opts) >= Placement.domains_covered(placed, opts)
        if MapSet.size(leads) > 0, do: assert(hd(led) in leads), else: assert(led == placed)
      end
    end

    test "a :hard placement the leader keeps is placed, and one place/4 refuses is refused" do
      attributes = %{j1: %{"rack" => "a"}, j2: %{"rack" => "b"}, s1: %{"rack" => "a"}}
      opts = [spread: {"rack", attributes}, min_domains: 2, policy: :hard]
      assert {:ok, [:s1, other]} = Placement.place_led({"t", 0}, [:j1, :j2, :s1], 2, opts, &(&1 == :s1))
      assert Placement.domains_covered([:s1, other], opts) == 2

      assert Placement.place_led({"t", 0}, [:j1, :s1], 2, opts, &(&1 == :s1)) == {:error, {:insufficient_domains, 1, 2}}
    end
  end

  describe "place/4, spread (rack-aware)" do
    # rack of each broker; brokers a1/a2 share rack "a"
    @attrs %{a1: %{"rack" => "a"}, a2: %{"rack" => "a"}, b1: %{"rack" => "b"}, c1: %{"rack" => "c"}}

    defp racks(replicas), do: Enum.map(replicas, fn broker -> @attrs[broker]["rack"] end)

    test "places each replica in a distinct value when rf <= number of values" do
      {:ok, replicas} = Placement.place("seg", [:a1, :a2, :b1, :c1], 3, spread: {"rack", @attrs})

      assert length(replicas) == 3
      assert Enum.sort(racks(replicas)) == ["a", "b", "c"]
    end

    test "prioritizes diversity over pure rank: rf=2 across racks a,a,b picks a and b" do
      {:ok, replicas} = Placement.place("seg", [:a1, :a2, :b1], 2, spread: {"rack", @attrs})

      # without spread the top two could both be in rack "a"; spread guarantees two racks
      assert Enum.sort(racks(replicas)) == ["a", "b"]
    end

    test "is best-effort round-robin when rf exceeds the number of values" do
      {:ok, replicas} = Placement.place("seg", [:a1, :a2, :b1, :c1], 4, spread: {"rack", @attrs})

      assert Enum.sort(replicas) == [:a1, :a2, :b1, :c1]
      assert Enum.frequencies(racks(replicas)) == %{"a" => 2, "b" => 1, "c" => 1}
    end

    test "brokers missing the attribute form their own group and are still placed" do
      attrs = %{a1: %{"rack" => "a"}}
      {:ok, replicas} = Placement.place("seg", [:a1, :x1], 2, spread: {"rack", attrs})

      assert Enum.sort(replicas) == [:a1, :x1]
    end

    test "is deterministic" do
      opts = [spread: {"rack", @attrs}]

      assert Placement.place("seg", [:a1, :a2, :b1, :c1], 3, opts) ==
               Placement.place("seg", [:a1, :a2, :b1, :c1], 3, opts)
    end
  end

  describe "place/4, min_domains + policy (hardening)" do
    # a1/a2 in rack "a", b1 in rack "b", only two racks
    @dattrs %{a1: %{"rack" => "a"}, a2: %{"rack" => "a"}, b1: %{"rack" => "b"}}

    test "soft (default) places best-effort even when it cannot meet min_domains" do
      opts = [spread: {"rack", @dattrs}, min_domains: 3]
      assert {:ok, replicas} = Placement.place("seg", [:a1, :a2, :b1], 3, opts)
      assert Enum.sort(replicas) == [:a1, :a2, :b1]
    end

    test "hard passes when the replica set covers enough distinct domains" do
      opts = [spread: {"rack", @dattrs}, min_domains: 2, policy: :hard]
      assert {:ok, replicas} = Placement.place("seg", [:a1, :a2, :b1], 2, opts)
      assert Enum.sort(Enum.map(replicas, &@dattrs[&1]["rack"])) == ["a", "b"]
    end

    test "hard rejects when too few domains are reachable" do
      opts = [spread: {"rack", @dattrs}, min_domains: 3, policy: :hard]
      assert {:error, {:insufficient_domains, 2, 3}} = Placement.place("seg", [:a1, :a2, :b1], 3, opts)
    end

    test "hard rejects when all replicas lack the attribute (single nil domain)" do
      opts = [spread: {"rack", %{}}, min_domains: 2, policy: :hard]
      assert {:error, {:insufficient_domains, 1, 2}} = Placement.place("seg", [:a1, :a2], 2, opts)
    end

    test "without :spread, distinct brokers are the domains" do
      assert {:ok, _} = Placement.place("seg", [:a, :b, :c], 3, min_domains: 3, policy: :hard)

      assert {:error, {:insufficient_domains, 2, 3}} =
               Placement.place("seg", [:a, :b], 3, min_domains: 3, policy: :hard)
    end
  end

  describe "domain_violations/3" do
    @dattrs2 %{a1: %{"rack" => "a"}, a2: %{"rack" => "a"}, b1: %{"rack" => "b"}, c1: %{"rack" => "c"}}

    test "flags segments spanning fewer than min_domains distinct domains" do
      metadata = with_segments([{"diverse", [:a1, :b1, :c1]}, {"concentrated", [:a1, :a2]}], rf: 3)

      assert Placement.domain_violations(metadata, 2, fn _segment -> [spread: {"rack", @dattrs2}] end) == [
               "concentrated"
             ]
    end

    test "empty when every segment meets the target" do
      metadata = with_segments([{"s1", [:a1, :b1]}, {"s2", [:b1, :c1]}], rf: 2)

      assert Placement.domain_violations(metadata, 2, fn _segment -> [spread: {"rack", @dattrs2}] end) == []
    end

    test "a higher target flags more segments and results are sorted" do
      metadata = with_segments([{"z", [:a1, :b1]}, {"a", [:a1, :b1, :c1]}], rf: 3)

      assert Placement.domain_violations(metadata, 3, fn _segment -> [spread: {"rack", @dattrs2}] end) == ["z"]
    end
  end

  describe "place_balanced/4, global load balancing" do
    test "empty brokers give each item an empty replica set" do
      assert Placement.place_balanced([:x, :y], [], 2) == [{:x, []}, {:y, []}]
    end

    test "fewer brokers than rf degrades to all brokers per item" do
      for {_item, replicas} <- Placement.place_balanced([:x, :y], [:a, :b], 3) do
        assert Enum.sort(replicas) == [:a, :b]
      end
    end

    test "is deterministic" do
      run = fn -> Placement.place_balanced(Enum.to_list(1..12), [:a, :b, :c, :d], 2, 1) end
      assert run.() == run.()
    end

    test "with generous slack it matches plain top-rf HRW (no capacity pressure)" do
      items = Enum.to_list(1..8)
      brokers = [:a, :b, :c, :d]

      for {item, replicas} <- Placement.place_balanced(items, brokers, 2, 1_000) do
        {:ok, hrw} = Placement.place(item, brokers, 2)
        assert replicas == hrw, "with a huge max_skew, no broker is capped, so it is plain HRW"
      end
    end

    test "balances load that plain HRW would concentrate" do
      items = Enum.to_list(1..9)
      brokers = [:a, :b, :c]

      hrw_load =
        for(item <- items, {:ok, [broker]} <- [Placement.place(item, brokers, 1)], do: broker)
        |> Enum.frequencies()
        |> Map.values()

      balanced_load =
        Placement.place_balanced(items, brokers, 1, 1)
        |> Enum.flat_map(fn {_item, replicas} -> replicas end)
        |> Enum.frequencies()
        |> Map.values()

      # plain HRW piles most of the 9 items onto one broker; balancing spreads them evenly (3/3/3)
      assert Enum.max(hrw_load) > 3
      assert Enum.max(balanced_load) == 3 and Enum.min(balanced_load) == 3
    end

    property "every item gets min(rf, brokers) distinct replicas (rf is never sacrificed)" do
      check all(
              item_count <- integer(1..40),
              broker_count <- integer(1..6),
              rf <- integer(1..6),
              max_skew <- integer(1..3)
            ) do
        brokers = Enum.map(1..broker_count, &:"b#{&1}")
        target = min(rf, broker_count)

        for {_item, replicas} <-
              Placement.place_balanced(Enum.to_list(1..item_count), brokers, rf, max_skew) do
          assert length(Enum.uniq(replicas)) == target
          assert Enum.all?(replicas, &(&1 in brokers))
        end
      end
    end

    property "with rf 1 the load cap ceil(items/brokers) + max_skew - 1 is a hard bound" do
      check all(
              item_count <- integer(1..40),
              broker_count <- integer(1..6),
              max_skew <- integer(1..3)
            ) do
        brokers = Enum.map(1..broker_count, &:"b#{&1}")
        cap = div(item_count + broker_count - 1, broker_count) + max_skew - 1

        loads =
          Placement.place_balanced(Enum.to_list(1..item_count), brokers, 1, max_skew)
          |> Enum.flat_map(fn {_item, replicas} -> replicas end)
          |> Enum.frequencies()
          |> Map.values()

        assert Enum.max(loads) <= cap
      end
    end
  end

  # Builds a Metadata with one topic/range holding each {segment_id, replica_set}, as a rolled range:
  # every segment but the last is sealed, at its own offset. Registering them all at offset 0 and
  # leaving them active would build a range with several write heads, which the control plane refuses
  # and which no produce path can reach, so the fixture would be describing a cluster that cannot exist.
  defp with_segments(specs, rf: _rf) do
    {metadata, {:ok, root_id}} = Metadata.apply(Metadata.new(), {:create_topic, "t", 8})
    last = length(specs) - 1

    specs
    |> Enum.with_index()
    |> Enum.reduce(metadata, fn {{segment_id, replica_set}, index}, acc ->
      acc = apply!(acc, {:register_segment, root_id, segment_id, replica_set, index})
      if index == last, do: acc, else: apply!(acc, {:seal_segment, segment_id, 1, 0, 0})
    end)
  end

  defp apply!(metadata, command) do
    {next, reply} = Metadata.apply(metadata, command)
    assert reply == :ok or match?({:ok, _}, reply), "command #{inspect(command)} failed: #{inspect(reply)}"
    next
  end

  describe "replenish/5" do
    @zones %{
      a1: %{"zone" => "a"},
      a2: %{"zone" => "a"},
      b1: %{"zone" => "b"},
      b2: %{"zone" => "b"},
      c1: %{"zone" => "c"}
    }

    test "keeps every available survivor, in its order, and fills only the vacated slots" do
      assert {:ok, [:b1, :a1, added]} = Placement.replenish("seg", [:b1, :a1, :gone], [:a1, :a2, :b1, :c1], 3)
      assert added in [:a2, :c1]
    end

    test "with :spread, a slot goes to the domain the survivors cover least" do
      opts = [spread: {"zone", @zones}]
      # a and b are covered by the survivors; c is the only uncovered zone, whatever its broker's rank
      assert Placement.replenish("seg", [:a1, :b1], [:a1, :a2, :b1, :b2, :c1], 3, opts) == {:ok, [:a1, :b1, :c1]}
      # two survivors in a: the slot goes to b or c, never to the zone that already has two
      assert {:ok, [:a1, :a2, added]} = Placement.replenish("seg", [:a1, :a2], [:a1, :a2, :b1, :c1], 3, opts)
      assert added in [:b1, :c1]
    end

    test "without :spread, slots follow the rendezvous ranking of the brokers that are not survivors" do
      available = [:a1, :a2, :b1, :b2, :c1]
      {:ok, ranked} = Placement.place("seg", available -- [:a1], 4)
      assert Placement.replenish("seg", [:a1], available, 3) == {:ok, [:a1 | Enum.take(ranked, 2)]}
    end

    test "survivors beyond the target are all kept: replenishing never shrinks a set" do
      assert Placement.replenish("seg", [:a1, :a2, :b1], [:a1, :a2, :b1, :c1], 2) == {:ok, [:a1, :a2, :b1]}
    end

    test "a duplicate survivor counts once and an unavailable one is dropped" do
      assert {:ok, [:a1, added]} = Placement.replenish("seg", [:a1, :a1, :gone], [:a1, :b1], 2)
      assert added == :b1
    end

    test "refuses an invalid replication factor and an empty broker set" do
      assert Placement.replenish("seg", [:a1], [:a1], 0) == {:error, :invalid_replication_factor}
      assert Placement.replenish("seg", [:a1], [], 3) == {:error, :no_brokers}
    end

    test "a broker with no value for the attribute falls in the single nil domain, as in place/4" do
      attrs = %{a1: %{"zone" => "a"}, n1: %{}, n2: %{}}
      opts = [spread: {"zone", attrs}]
      # the survivor covers nil, so the slot goes to the zone nobody covers yet
      assert Placement.replenish("seg", [:n1], [:a1, :n1, :n2], 2, opts) == {:ok, [:n1, :a1]}
      assert Placement.domains_covered([:n1, :n2], opts) == 1
    end
  end

  describe "spread_opts/2 and domains_covered/2" do
    test "a nil key places by ranking alone; a key spreads over the attributes" do
      assert Placement.spread_opts(nil, %{a: %{"rack" => "r"}}) == []
      assert Placement.spread_opts("rack", %{a: %{"rack" => "r"}}) == [spread: {"rack", %{a: %{"rack" => "r"}}}]
    end

    test "counts distinct attribute values with :spread and distinct brokers without it" do
      attrs = %{a: %{"rack" => "r1"}, b: %{"rack" => "r1"}, c: %{"rack" => "r2"}}
      assert Placement.domains_covered([:a, :b, :c], spread: {"rack", attrs}) == 2
      assert Placement.domains_covered([:a, :b, :c], []) == 3
      assert Placement.domains_covered([], []) == 0
    end
  end

  describe "replenish/5, properties" do
    defp zone_of(broker, zones), do: zones |> Map.get(broker, %{}) |> Map.get("zone")

    # A broker with no zone (the nil domain) now and then, so the properties cover unlabeled brokers too.
    defp zone_attributes(zone_count),
      do: one_of([constant(%{}), map(integer(1..zone_count), fn zone -> %{"zone" => zone} end)])

    # `spread` is a generator of whether to spread over zones, so a property about spreading asks for it
    # rather than filtering out the half of the inputs without it, which StreamData can give up on.
    defp replenish_input(spread \\ boolean()) do
      gen all(
            available <- uniq_list_of(broker(), min_length: 1, max_length: 8),
            outsiders <- list_of(integer(101..110), max_length: 2),
            survivors <- list_of(one_of([member_of(available) | Enum.map(outsiders, &constant/1)]), max_length: 5),
            rf <- integer(1..6),
            zone_count <- integer(1..4),
            zones <-
              fixed_map(Map.new(available, fn broker -> {broker, zone_attributes(zone_count)} end)),
            spread? <- spread,
            segment_id <- segment_id()
          ) do
        opts = if spread?, do: [spread: {"zone", zones}], else: []
        {segment_id, survivors, available, rf, opts}
      end
    end

    property "keeps the available survivors as a prefix, adds only available brokers, never twice" do
      check all({segment_id, survivors, available, rf, opts} <- replenish_input()) do
        {:ok, set} = Placement.replenish(segment_id, survivors, available, rf, opts)
        kept = survivors |> Enum.uniq() |> Enum.filter(&(&1 in available))

        assert Enum.take(set, length(kept)) == kept
        assert Enum.all?(set, &(&1 in available))
        assert Enum.uniq(set) == set
        assert length(set) == max(length(kept), min(rf, length(available)))
      end
    end

    property "with no survivors it is place/4" do
      check all({segment_id, _survivors, available, rf, opts} <- replenish_input()) do
        assert Placement.replenish(segment_id, [], available, rf, opts) ==
                 Placement.place(segment_id, available, rf, opts)
      end
    end

    property "each slot goes to a domain covered least at that point, among the domains with a broker left" do
      check all({segment_id, survivors, available, rf, opts} <- replenish_input(constant(true))) do
        [spread: {"zone", zones}] = opts
        {:ok, set} = Placement.replenish(segment_id, survivors, available, rf, opts)
        kept = survivors |> Enum.uniq() |> Enum.filter(&(&1 in available))
        counts = Enum.frequencies_by(kept, &zone_of(&1, zones))

        Enum.reduce(set -- kept, {counts, available -- kept}, fn added, {counts, left} ->
          least = left |> Enum.map(&Map.get(counts, zone_of(&1, zones), 0)) |> Enum.min()
          assert Map.get(counts, zone_of(added, zones), 0) == least
          {Map.update(counts, zone_of(added, zones), 1, &(&1 + 1)), left -- [added]}
        end)
      end
    end

    property "is deterministic whatever the order of the available brokers" do
      check all({segment_id, survivors, available, rf, opts} <- replenish_input()) do
        assert Placement.replenish(segment_id, survivors, available, rf, opts) ==
                 Placement.replenish(segment_id, survivors, Enum.shuffle(available), rf, opts)
      end
    end
  end
end
