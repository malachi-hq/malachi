defmodule Malachi.Cluster.RetentionTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.Cluster.Retention
  alias Malachi.Metadata

  doctest Retention

  @range {"t", 0}

  # Builds metadata with topic "t" and the given sealed segments.
  # Each: {segment_id, start_offset, byte_size, sealed_at}.
  defp with_sealed(segments) do
    base = elem(Metadata.apply(Metadata.new(), {:create_topic, "t", 4}), 0)

    Enum.reduce(segments, base, fn {id, start_offset, bytes, sealed_at}, metadata ->
      {metadata, :ok} = Metadata.apply(metadata, {:register_segment, @range, id, [:b1], start_offset})
      {metadata, :ok} = Metadata.apply(metadata, {:seal_segment, id, 1, bytes, sealed_at})
      metadata
    end)
  end

  defp expired(metadata, now, policy, policies \\ %{}, unresolved \\ nil),
    do: metadata |> Retention.expired(now, policy, policies, unresolved) |> Enum.sort()

  test "expires sealed segments older than max_age_ms" do
    metadata = with_sealed([{"old", 0, 100, 1_000}, {"new", 1, 100, 9_500}])
    # at now=10_000, old's age is 9000 (> 5000), new's is 500
    assert expired(metadata, 10_000, %{max_age_ms: 5_000}) == ["old"]
  end

  test "a nil bound disables that rule" do
    metadata = with_sealed([{"old", 0, 100, 1_000}])
    assert expired(metadata, 10_000, %{max_age_ms: nil, max_bytes: nil}) == []
    assert expired(metadata, 10_000, %{}) == []
  end

  test "expires the oldest sealed segments once a range exceeds max_bytes" do
    metadata = with_sealed([{"s0", 0, 100, 0}, {"s1", 1, 100, 0}, {"s2", 2, 100, 0}])
    # total 300, keep <= 150: drop the two oldest (s0, s1), keep the newest (s2)
    assert expired(metadata, 999, %{max_bytes: 150}) == ["s0", "s1"]
  end

  test "size retention is per range, not across ranges" do
    # split the root so segments land on two different ranges
    base = elem(Metadata.apply(Metadata.new(), {:create_topic, "t", 4}), 0)
    {base, {:ok, left, right}} = Metadata.apply(base, {:split_range, @range})

    seal = fn metadata, range, id ->
      {metadata, :ok} = Metadata.apply(metadata, {:register_segment, range, id, [:b1], 0})
      elem(Metadata.apply(metadata, {:seal_segment, id, 1, 100, 0}), 0)
    end

    metadata = base |> seal.(left, "l") |> seal.(right, "r")
    # each range holds 100 bytes; a 150-byte limit is per range, so neither is over
    assert expired(metadata, 999, %{max_bytes: 150}) == []
  end

  test "never expires the active segment, even under an aggressive policy" do
    base = elem(Metadata.apply(Metadata.new(), {:create_topic, "t", 4}), 0)
    {metadata, :ok} = Metadata.apply(base, {:register_segment, @range, "active", [:b1], 0})

    assert Retention.expired(metadata, 10_000, %{max_age_ms: 0, max_bytes: 0}) == []
  end

  test "unions the age and size rules" do
    # s0 expired by age (old); s2 also dropped by size (total 300 > 150)
    metadata = with_sealed([{"s0", 0, 100, 1_000}, {"s1", 1, 100, 9_900}, {"s2", 2, 100, 9_900}])
    result = expired(metadata, 10_000, %{max_age_ms: 5_000, max_bytes: 150})
    # by age: s0. by size (oldest-first until <= 150): s0, s1. union: s0, s1
    assert result == ["s0", "s1"]
  end

  describe "past the messages' TTL" do
    # Consecutive sealed segments `{id, expiry}` of ten offsets and 100 bytes, sealed at 0, then an active one unless
    # `:idle`.
    defp stamped(specs, tail \\ :active) do
      base = elem(Metadata.apply(Metadata.new(), {:create_topic, "t", 4}), 0)

      metadata =
        for {{id, expiry}, i} <- Enum.with_index(specs), reduce: base do
          metadata ->
            {metadata, :ok} = Metadata.apply(metadata, {:register_segment, @range, id, [:b1], i * 10})
            {metadata, :ok} = Metadata.apply(metadata, {:seal_segment, id, 10, 100, 100, 0, [], expiry})
            metadata
        end

      if tail == :idle do
        metadata
      else
        open = {:register_segment, @range, "head", [:b1], length(specs) * 10}
        elem(Metadata.apply(metadata, open), 0)
      end
    end

    test "a segment goes a minute after its last message expired, whatever the bounds" do
      metadata = stamped([{"a", {:all, 1_000}}, {"b", {:all, 2_000}}, {"c", :some}, {"d", :none}])
      keep = %{max_age_ms: 10_000_000, max_bytes: 10_000}
      assert expired(metadata, 60_999, keep) == []
      assert expired(metadata, 61_000, keep) == ["a"]
      assert expired(metadata, 62_000, %{}) == ["a", "b"]
      assert Enum.sort(Retention.plan(metadata, 9_000_000, %{}).ttl) == ["a", "b"]
    end

    test "says which rule took a segment: the TTL when both would" do
      metadata = stamped([{"a", {:all, 1_000}}, {"b", :none}])
      plan = Retention.plan(metadata, 100_000, %{max_age_ms: 5})
      assert %{ttl: ["a"]} = plan
      assert Enum.sort(plan.expired) == ["a", "b"]
    end

    test "the segment an active range ends with stays, and the other rules can still take it" do
      idle = stamped([{"a", {:all, 1_000}}, {"b", {:all, 1_000}}], :idle)
      assert expired(idle, 100_000, %{}) == ["a"]
      assert %{ttl: ["a"], expired: ["a", "b"]} = Retention.plan(idle, 100_000, %{max_age_ms: 5})

      {split, {:ok, _left, _right}} = Metadata.apply(idle, {:split_range, @range})
      assert expired(split, 100_000, %{}) == ["a", "b"]
    end

    test "is taken before the size bound, so expired messages push no live one out" do
      metadata = stamped([{"live", :none}, {"gone", {:all, 1_000}}, {"new", :none}])
      assert expired(metadata, 100_000, %{max_bytes: 200}) == ["gone"]
      assert expired(metadata, 100_000, %{max_bytes: 100}) == ["gone", "live"]
    end

    test "does not count toward the records the count bound keeps" do
      metadata = stamped([{"live", :none}, {"gone", {:all, 1_000}}, {"new", :none}])
      {metadata, :ok} = Metadata.apply(metadata, {:bind_topic_policy, "t", "p"})
      policies = &%{"p" => %{retention: %{max_records: &1}}}
      assert expired(metadata, 100_000, %{}, policies.(20)) == ["gone"]
      assert expired(metadata, 100_000, %{}, policies.(10)) == ["gone", "live"]
    end

    test "no group holds it back, and a legal hold does" do
      metadata = stamped([{"a", {:all, 1_000}}, {"b", :none}])
      {metadata, :ok} = Metadata.apply(metadata, {:bind_topic_policy, "t", "p"})
      {metadata, {:ok, _epoch}} = Metadata.apply(metadata, {:open_group, "g", "t"}, 90_000)
      retention = %{max_age_ms: 0, max_pin_age_ms: 1_000_000, max_pin_bytes: 1_000_000}
      policies = %{"p" => %{consumer_groups: ["g"], retention: retention}}

      plan = Retention.plan(metadata, 100_000, %{}, policies)
      assert %{expired: ["a"], ttl: ["a"], pinned: %{{"g", "t"} => %{segments: 1}}} = plan
      assert Retention.fates(metadata, "t", 100_000, %{}, policies, nil) == %{"a" => :expires, "b" => :pinned}

      {held, :ok} = Metadata.apply(metadata, {:set_topic_hold, "t", %{reason: "case", actor: "ana"}}, 1)
      plan = Retention.plan(held, 100_000, %{}, policies)
      assert %{expired: [], ttl: [], held: %{"t" => %{segments: 2, bytes: 200}}} = plan
      assert Retention.fates(held, "t", 100_000, %{}, policies, nil) == %{"a" => :held, "b" => :held}
      assert %{held: %{"t" => %{segments: 1}}} = Retention.plan(held, 100_000, %{})
    end

    test "a refusal of the last segment has a label of its own" do
      assert Retention.reply_label({:error, :last_segment}) == :last_segment
      refute Retention.delete_replicas?({:error, :last_segment})
    end
  end

  describe "below the logical start (the manual purge, #198)" do
    defp purged(metadata, start) do
      {metadata, {:ok, _moves}} = Metadata.apply(metadata, {:set_range_starts, "t", %{@range => start}})
      metadata
    end

    test "sealed segments wholly below the start expire regardless of age and size; the boundary stays" do
      # each segment is one offset long: s0 = [0,1), s1 = [1,2), s2 = [2,3)
      metadata = [{"s0", 0, 100, 9_999}, {"s1", 1, 100, 9_999}, {"s2", 2, 100, 9_999}] |> with_sealed() |> purged(2)
      assert expired(metadata, 10_000, %{}) == ["s0", "s1"]
    end

    test "a start inside a segment keeps that segment" do
      base = elem(Metadata.apply(Metadata.new(), {:create_topic, "t", 4}), 0)
      {metadata, :ok} = Metadata.apply(base, {:register_segment, @range, "wide", [:b1], 0})
      {metadata, :ok} = Metadata.apply(metadata, {:seal_segment, "wide", 10, 100, 0})

      assert metadata |> purged(9) |> expired(10_000, %{}) == []
      assert metadata |> purged(10) |> expired(10_000, %{}) == ["wide"]
    end

    test "unions with the age and size rules without duplicates" do
      metadata = [{"s0", 0, 100, 1_000}, {"s1", 1, 100, 9_900}, {"s2", 2, 100, 9_900}] |> with_sealed() |> purged(2)
      assert expired(metadata, 10_000, %{max_age_ms: 5_000}) == ["s0", "s1"]
    end

    test "a policy that keeps everything still lets a purge reclaim" do
      metadata = [{"s0", 0, 100, 0}, {"s1", 1, 100, 0}] |> with_sealed() |> purged(1)
      assert expired(metadata, 10_000, %{max_age_ms: nil, max_bytes: nil}) == ["s0"]
    end

    test "never expires the active segment, however far the start is" do
      base = elem(Metadata.apply(Metadata.new(), {:create_topic, "t", 4}), 0)
      {metadata, :ok} = Metadata.apply(base, {:register_segment, @range, "active", [:b1], 0})
      assert metadata |> purged(50) |> expired(10_000, %{}) == []
    end

    property "no segment holding an offset at or above the start is expired by the purge rule" do
      check all(
              count <- integer(1..8),
              start <- integer(0..9),
              max_runs: 100
            ) do
        metadata = 0..(count - 1) |> Enum.map(&{"s#{&1}", &1, 100, 0}) |> with_sealed()
        start = min(start, count)
        result = metadata |> purged(start) |> expired(10_000, %{})

        assert Enum.sort(result) == Enum.sort(for i <- 0..(count - 1), i + 1 <= start, do: "s#{i}")
      end
    end
  end

  describe "per-topic policy" do
    # The topic points at a name (its own state, in its vnode); the definitions come from the cluster's
    # policy store, which the sweep resolves once per pass and hands in.
    defp with_policy(metadata, topic) do
      {metadata, :ok} = Metadata.apply(metadata, {:bind_topic_policy, topic, "p"})
      metadata
    end

    defp definitions(policy), do: %{"p" => policy}

    test "a topic's policy retention overrides the global policy" do
      metadata =
        [{"old", 0, 100, 1_000}, {"new", 1, 100, 9_500}]
        |> with_sealed()
        |> with_policy("t")

      # global has no age limit, but the topic's policy expires anything older than 5_000
      assert expired(metadata, 10_000, %{}, definitions(%{retention: %{max_age_ms: 5_000}})) == ["old"]
    end

    test "a topic policy merges over the global (keys it does not set fall back)" do
      metadata =
        [{"s0", 0, 100, 1_000}, {"s1", 1, 100, 9_900}, {"s2", 2, 100, 9_900}]
        |> with_sealed()
        |> with_policy("t")

      # policy sets only max_age_ms (s0 by age); max_bytes falls back to the global 150 (s0, s1 by size)
      definitions = definitions(%{retention: %{max_age_ms: 5_000}})
      assert expired(metadata, 10_000, %{max_bytes: 150}, definitions) == ["s0", "s1"]
    end

    test "a topic without a policy uses the global policy" do
      metadata = with_sealed([{"old", 0, 100, 1_000}])
      assert expired(metadata, 10_000, %{max_age_ms: 5_000}) == ["old"]
    end

    test "a topic pointing at a policy that does not resolve expires nothing under the global limits" do
      metadata =
        [{"old", 0, 100, 1_000}]
        |> with_sealed()
        |> with_policy("t")

      # The name exists because the administrator wanted something other than the default, and the
      # usual something is to keep data LONGER. Expiring under the global bound would delete exactly
      # what the policy was there to hold, on every replica, with no way back.
      assert expired(metadata, 10_000, %{max_age_ms: 5_000}, %{}) == []
    end

    test "the operator's backstop is the one bound that does apply to an unresolved name" do
      metadata =
        [{"old", 0, 100, 1_000}, {"newer", 1, 100, 9_000}]
        |> with_sealed()
        |> with_policy("t")

      # Nothing invents this bound: it applies only because someone set it for this case.
      assert expired(metadata, 10_000, %{max_age_ms: 5_000}, %{}, 5_000) == ["old"]
    end

    test "an unresolved name ignores the global byte budget too, not just the age" do
      metadata =
        [{"s0", 0, 100, 1_000}, {"s1", 1, 100, 1_000}]
        |> with_sealed()
        |> with_policy("t")

      assert expired(metadata, 10_000, %{max_bytes: 150}, %{}) == []
    end

    test "a policy that only constrains placement expires under the global limits" do
      metadata =
        [{"old", 0, 100, 1_000}, {"new", 1, 100, 9_500}]
        |> with_sealed()
        |> with_policy("t")

      # The middle of three answers that are easy to confuse: no policy at all, a policy that resolves
      # and says nothing about retention, and a name nothing defines. Only the last one holds data back.
      # This one resolved, so the cluster's own limits apply exactly as they would without a policy.
      assert expired(metadata, 10_000, %{max_age_ms: 5_000}, definitions(%{spread_by: "rack"})) == ["old"]
    end

    test "unresolved_policies/2 names the topics that are being held, so the disk is not invisible" do
      metadata =
        [{"old", 0, 100, 1_000}]
        |> with_sealed()
        |> with_policy("t")

      assert Retention.unresolved_policies(metadata, %{}) == ["t"]
      assert Retention.unresolved_policies(metadata, %{"p" => %{}}) == []
    end

    test "unresolved_policies/2 sorts, which only shows above the 32 keys a map holds in key order" do
      # The topic map iterates in key order while it is a flatmap and in hash order once it grows past
      # 32 keys, so a comprehension over it reads as sorted on every cluster small enough to appear in
      # a test and unsorted on a real one. Forty topics is the smallest round number past that line.
      names = for i <- 0..39, do: "t#{String.pad_leading(to_string(i), 2, "0")}"

      metadata =
        Enum.reduce(names, Metadata.new(), fn topic, metadata ->
          {metadata, {:ok, _root}} = Metadata.apply(metadata, {:create_topic, topic, 4})
          {metadata, :ok} = Metadata.apply(metadata, {:bind_topic_policy, topic, "p"})
          metadata
        end)

      unresolved = Retention.unresolved_policies(metadata, %{})

      assert unresolved == Enum.sort(unresolved), "the order a caller gets must not depend on hashing"
      assert unresolved == names
    end
  end

  describe "effective/4 (what a topic's retention is, and where each bound comes from)" do
    test "a topic with no policy takes every bound from the global policy" do
      assert Retention.effective(nil, %{}, %{max_age_ms: 5_000}, 99) == %{
               resolution: :none,
               retention: %{
                 max_age_ms: {5_000, :global},
                 max_bytes: {nil, :global},
                 max_pin_age_ms: {nil, :global},
                 max_pin_bytes: {nil, :global},
                 max_records: {nil, :global},
                 segment_max_age_ms: {nil, :global}
               }
             }
    end

    test "a resolved policy wins the bounds it sets and inherits the rest, nil and 0 included" do
      policies = %{"p" => %{retention: %{max_age_ms: nil, max_bytes: 0}}}

      assert Retention.effective("p", policies, %{max_age_ms: 5_000, max_bytes: 10}, nil) == %{
               resolution: :resolved,
               retention: %{
                 max_age_ms: {nil, :policy},
                 max_bytes: {0, :policy},
                 max_pin_age_ms: {nil, :global},
                 max_pin_bytes: {nil, :global},
                 max_records: {nil, :global},
                 segment_max_age_ms: {nil, :global}
               }
             }

      partial = %{"p" => %{retention: %{max_bytes: 7}}}

      assert Retention.effective("p", partial, %{max_age_ms: 5_000}, nil).retention ==
               %{
                 max_age_ms: {5_000, :global},
                 max_bytes: {7, :policy},
                 max_pin_age_ms: {nil, :global},
                 max_pin_bytes: {nil, :global},
                 max_records: {nil, :global},
                 segment_max_age_ms: {nil, :global}
               }
    end

    test "a resolved policy that says nothing about retention inherits every bound" do
      policies = %{"p" => %{spread_by: "rack"}}

      assert Retention.effective("p", policies, %{max_age_ms: 5_000}, 1) == %{
               resolution: :resolved,
               retention: %{
                 max_age_ms: {5_000, :global},
                 max_bytes: {nil, :global},
                 max_pin_age_ms: {nil, :global},
                 max_pin_bytes: {nil, :global},
                 max_records: {nil, :global},
                 segment_max_age_ms: {nil, :global}
               }
             }
    end

    test "an unresolved name holds everything except the operator's backstop age" do
      assert Retention.effective("ghost", %{}, %{max_age_ms: 5_000, max_bytes: 10}, 42) == %{
               resolution: :unresolved,
               retention: %{
                 max_age_ms: {42, :unresolved_backstop},
                 max_bytes: {nil, :unresolved_backstop},
                 max_pin_age_ms: {nil, :unresolved_backstop},
                 max_pin_bytes: {nil, :unresolved_backstop},
                 max_records: {nil, :unresolved_backstop},
                 segment_max_age_ms: {nil, :unresolved_backstop}
               }
             }
    end

    property "what effective/4 reports is exactly what the sweep applies" do
      # Parity, not a second implementation: the bounds read back for a topic, applied as the global
      # policy of the same topic without a binding, expire the same segments the sweep expires with the
      # binding. A read-back that drifted from the sweep would tell an operator a limit the data never
      # sees.
      check all(
              segments <- sealed_segments(),
              global <- retention_bounds(),
              bound <- member_of([nil, "p", "ghost"]),
              policy <- one_of([constant(%{}), map(retention_bounds(), &%{retention: &1})]),
              backstop <- one_of([constant(nil), integer(0..20_000)]),
              now <- integer(0..20_000)
            ) do
        base = with_sealed(segments)
        policies = %{"p" => policy}

        bound_metadata =
          if bound, do: elem(Metadata.apply(base, {:bind_topic_policy, "t", bound}), 0), else: base

        reported = Retention.effective(bound, policies, global, backstop).retention
        as_policy = %{retention: Map.new(reported, fn {key, {value, _origin}} -> {key, value} end)}

        # Applied as a policy that sets every bound, not as the global policy: the global never carries a
        # record count (see "Record count" in the module doc), so only a policy can carry one back.
        reapplied = elem(Metadata.apply(base, {:bind_topic_policy, "t", "reported"}), 0)

        assert expired(bound_metadata, now, global, policies, backstop) ==
                 expired(reapplied, now, %{}, %{"reported" => as_policy})
      end
    end

    defp sealed_segments do
      gen all(specs <- list_of({integer(1..300), integer(0..20_000)}, max_length: 8)) do
        specs |> Enum.with_index() |> Enum.map(fn {{bytes, at}, i} -> {"s#{i}", i, bytes, at} end)
      end
    end

    defp retention_bounds do
      bound = one_of([constant(nil), integer(0..2_000)])

      gen all(
            age <- bound,
            bytes <- bound,
            records <- one_of([constant(nil), integer(0..10)]),
            keys <- list_of(member_of([:max_age_ms, :max_bytes, :max_records]), max_length: 3)
          ) do
        Map.take(%{max_age_ms: age, max_bytes: bytes, max_records: records}, keys)
      end
    end
  end

  # Binds each of `topics` to the policy named `name`.
  defp bound_to(metadata, name, topics \\ ["t"]) do
    for topic <- topics, reduce: metadata do
      metadata -> elem(Metadata.apply(metadata, {:bind_topic_policy, topic, name}), 0)
    end
  end

  describe "record count" do
    defp count_policy(max_records), do: %{"p" => %{retention: %{max_records: max_records}}}

    # Topic "t", bound to policy "p", with no segment yet.
    defp counted_topic do
      Metadata.new() |> Metadata.apply({:create_topic, "t", 4}) |> elem(0) |> bound_to("p")
    end

    # Seals `specs` ({id, length}, or {id, length, sealed_at}) into `range` one after another, from offset
    # `from`. A segment with no `sealed_at` is sealed at 0.
    defp seal_in(metadata, range, specs, from \\ 0) do
      {metadata, _end} =
        Enum.reduce(specs, {metadata, from}, fn spec, {metadata, start} ->
          {id, length, sealed_at} = with {id, length} <- spec, do: {id, length, 0}
          {metadata, :ok} = Metadata.apply(metadata, {:register_segment, range, id, [:b1], start})
          {metadata, :ok} = Metadata.apply(metadata, {:seal_segment, id, length, 100, sealed_at})
          {metadata, start + length}
        end)

      metadata
    end

    defp counted(specs), do: seal_in(counted_topic(), @range, specs)

    defp by_count(metadata, max_records, global \\ %{}),
      do: expired(metadata, 10_000, global, count_policy(max_records))

    defp split(metadata, range) do
      {metadata, {:ok, left, right}} = Metadata.apply(metadata, {:split_range, range})
      {metadata, left, right}
    end

    test "a range over the bound expires its oldest segments while what is newer still holds the bound" do
      metadata = counted([{"s0", 10}, {"s1", 10}, {"s2", 10}])

      assert by_count(metadata, 15) == ["s0"]
      assert by_count(metadata, 10) == ["s0", "s1"]
      assert by_count(metadata, 1) == ["s0", "s1"]
    end

    test "a stretch a seal declared lost is not counted as records, however large its ceiling" do
      metadata = counted([{"s0", 10}, {"s1", 10}])
      {metadata, :ok} = Metadata.apply(metadata, {:register_segment, @range, "s2", [:b1], 20})
      lost = [{25, 1_000_005, :upper_bound}]
      {metadata, :ok} = Metadata.apply(metadata, {:seal_segment, "s2", 1_000_010, 100, 100, 0, lost})

      # s2 holds 5 records: with s1 that is 15, so only s0 goes; counted by its span, s1 would go too.
      assert by_count(metadata, 15) == ["s0"]
      assert by_count(metadata, 25) == []
    end

    test "a range under or exactly at the bound expires nothing" do
      metadata = counted([{"s0", 10}, {"s1", 10}, {"s2", 10}])

      assert by_count(metadata, 100) == []
      assert by_count(metadata, 30) == []
      assert by_count(metadata, 21) == []
    end

    test "0 keeps nothing sealed, as max_bytes 0 does" do
      assert [{"s0", 10}, {"s1", 10}, {"s2", 10}] |> counted() |> by_count(0) == ["s0", "s1", "s2"]
    end

    test "nil turns the rule off" do
      assert [{"s0", 10}, {"s1", 10}] |> counted() |> by_count(nil) == []
    end

    test "the global policy never carries a record count, so a topic that does not set one keeps everything" do
      unbound =
        Metadata.new() |> Metadata.apply({:create_topic, "t", 4}) |> elem(0) |> seal_in(@range, [{"s0", 10}])

      assert expired(unbound, 10_000, %{max_records: 0}) == []

      silent = [{"s0", 10}] |> counted()
      assert expired(silent, 10_000, %{max_records: 0}, %{"p" => %{retention: %{max_age_ms: nil}}}) == []
      assert Retention.effective(nil, %{}, %{max_records: 0}, nil).retention.max_records == {nil, :global}
    end

    test "a name nothing defines applies no record count" do
      metadata = [{"s0", 10}, {"s1", 10}] |> counted() |> bound_to("ghost")
      assert expired(metadata, 10_000, %{}, count_policy(0)) == []
    end

    test "the active segment is neither counted nor expired" do
      metadata = counted([{"s0", 10}])
      {metadata, :ok} = Metadata.apply(metadata, {:register_segment, @range, "active", [:b1], 10})

      assert by_count(metadata, 0) == ["s0"]
      assert by_count(metadata, 5) == []
    end

    test "an empty sealed segment weighs nothing" do
      assert [{"s0", 0}, {"s1", 10}] |> counted() |> by_count(10) == ["s0"]
      assert [{"s0", 10}, {"s1", 0}] |> counted() |> by_count(10) == []
    end

    test "the walk stops at the first segment it keeps, so a small newer segment is never dropped" do
      # Newer than s0: 11 (drop). Newer than s1: 1 (keep, and stop). s2 is newer than s1 and stays.
      assert [{"s0", 3}, {"s1", 10}, {"s2", 1}] |> counted() |> by_count(5) == ["s0"]
    end

    test "a batch segment counts its records, not its frames" do
      metadata = counted_topic()
      {metadata, :ok} = Metadata.apply(metadata, {:register_segment, @range, "b0", [:b1], 0, :batch})
      {metadata, :ok} = Metadata.apply(metadata, {:seal_segment, "b0", 10, 100, 40, 0})
      metadata = seal_in(metadata, @range, [{"r1", 10}], 10)

      assert by_count(metadata, 10) == ["b0"]
      assert by_count(metadata, 11) == []
    end

    test "unions with the age and size rules, each id once" do
      # Only s0 is old enough for age and 300 bytes is reached by dropping s0 alone, so s1 can only come from
      # the count: s2 and s3 still hold 20 records, at least 15. All three rules pick s0.
      metadata = counted([{"s0", 10}, {"s1", 10, 9_999}, {"s2", 10, 9_999}, {"s3", 10, 9_999}])
      policies = %{"p" => %{retention: %{max_records: 15, max_age_ms: 5_000, max_bytes: 300}}}
      only = fn retention -> Retention.expired(metadata, 10_000, %{}, %{"p" => %{retention: retention}}) end

      assert only.(%{max_age_ms: 5_000}) == ["s0"]
      assert only.(%{max_bytes: 300}) == ["s0"]
      assert Enum.sort(only.(%{max_records: 15})) == ["s0", "s1"]

      ids = Retention.expired(metadata, 10_000, %{}, policies)
      assert Enum.sort(ids) == ["s0", "s1"]
      assert ids == Enum.uniq(ids)
    end

    test "a held topic keeps what the rule picks and reports it" do
      metadata = [{"s0", 10}, {"s1", 10}] |> counted() |> held()

      assert Retention.plan(metadata, 10_000, %{}, count_policy(10)) ==
               %{
                 expired: [],
                 ttl: [],
                 held: %{"t" => %{segments: 1, bytes: 100}},
                 pinned: %{},
                 overridden: %{},
                 lags: %{}
               }
    end

    test "a retired range expires whole once every live range descending from it holds the bound" do
      {metadata, left, right} = [{"p0", 10}, {"p1", 10}] |> counted() |> split(@range)
      metadata = metadata |> seal_in(left, [{"l0", 10}, {"l1", 10}]) |> seal_in(right, [{"r0", 10}, {"r1", 10}])

      assert by_count(metadata, 15) == ["p0", "p1"]
      assert by_count(metadata, 10) == ["l0", "p0", "p1", "r0"]
    end

    test "a live range keeps its own last records however much its sibling lags, so it cannot grow without bound" do
      # r stays quiet, so the parent is kept for r's readers. l does not wait for it: it keeps its own last
      # 15 and lets the rest go, rather than keeping all 1000 offsets.
      {metadata, left, _right} = [{"p0", 10}, {"p1", 10}] |> counted() |> split(@range)
      metadata = seal_in(metadata, left, for(i <- 0..99, do: {"l#{i}", 10}))

      assert by_count(metadata, 15) == for(i <- 0..97, do: "l#{i}") |> Enum.sort()
    end

    test "a retired range is never cut in part: its segments mix every child's keys, so it is kept whole" do
      # Walked on its own, p would drop p0 (p1 and p2 still hold 20 offsets), leaving l's reader only l's
      # slice of p1 and p2, about 10 of the 15 it is owed.
      {metadata, _left, right} = [{"p0", 10}, {"p1", 10}, {"p2", 10}] |> counted() |> split(@range)
      metadata = seal_in(metadata, right, [{"r0", 20}])

      assert by_count(metadata, 15) == []
      assert by_count(metadata, 10) == []
    end

    test "a split that just happened keeps the parent: children with only an active segment hold nothing" do
      {metadata, left, right} = [{"p0", 10}, {"p1", 10}] |> counted() |> split(@range)
      {metadata, :ok} = Metadata.apply(metadata, {:register_segment, left, "la", [:b1], 0})
      assert by_count(metadata, 15) == []

      metadata = seal_in(metadata, right, [{"r0", 20}])
      assert by_count(metadata, 15) == []
    end

    test "a retired range goes once its own lines hold the bound, even while an older one is kept for others" do
      # y splits into x and z, x into x1 and x2. x1 and x2 hold the bound, so x, older than all of theirs, goes.
      # z does not, so y stays for z's readers. A reader of x1 is served y, then x1: the hole where x was is
      # older than its last 15, and it steps over it as over any expired segment.
      {metadata, x, z} = [{"y0", 10}] |> counted() |> split(@range)
      {metadata, x1, x2} = metadata |> seal_in(x, [{"x0", 10}]) |> split(x)
      metadata = metadata |> seal_in(z, [{"z0", 5}]) |> seal_in(x1, [{"a0", 20}]) |> seal_in(x2, [{"b0", 20}])

      assert by_count(metadata, 15) == ["x0"]
    end

    test "a chain of retired ranges expires once every range at the bottom of its lines holds the bound" do
      {metadata, x, z} = [{"y0", 10}] |> counted() |> split(@range)
      {metadata, x1, x2} = metadata |> seal_in(x, [{"x0", 10}]) |> split(x)
      metadata = metadata |> seal_in(z, [{"z0", 20}]) |> seal_in(x1, [{"a0", 20}]) |> seal_in(x2, [{"b0", 20}])

      assert by_count(metadata, 15) == ["x0", "y0"]
    end

    test "a merge: both retired parents expire once the merged child holds the bound" do
      {metadata, left, right} = split(counted_topic(), @range)
      metadata = metadata |> seal_in(left, [{"l0", 10}]) |> seal_in(right, [{"r0", 10}])
      {metadata, {:ok, child}} = Metadata.apply(metadata, {:merge_ranges, left, right})

      assert by_count(metadata, 15) == []

      metadata = seal_in(metadata, child, [{"c0", 20}])
      assert by_count(metadata, 15) == ["l0", "r0"]
    end

    test "a live descendant's purged offsets do not count toward covering its ancestors" do
      {metadata, left, right} = [{"p0", 10}] |> counted() |> split(@range)
      metadata = metadata |> seal_in(left, [{"l0", 20}]) |> seal_in(right, [{"r0", 20}])

      assert by_count(metadata, 15) == ["p0"]

      {purged, {:ok, _moves}} = Metadata.apply(metadata, {:set_range_starts, "t", %{left => 10}})
      assert by_count(purged, 15) == []
    end

    test "a sealed topic's last ranges are judged as the ranges its readers read, as when it was live" do
      {metadata, left, right} = [{"p0", 10}, {"p1", 10}] |> counted() |> split(@range)
      metadata = metadata |> seal_in(left, [{"l0", 10}, {"l1", 20}]) |> seal_in(right, [{"r0", 20}])
      live = by_count(metadata, 15)

      assert live == ["l0", "p0", "p1"]

      {sealed, :ok} = Metadata.apply(metadata, {:seal_topic, "t"})
      assert by_count(sealed, 15) == live
    end

    test "a retired range is judged on what its live ranges keep after the other rules in the same sweep" do
      # The size rule drops l0, leaving L with 10 records of its own. P is all a reader of L has beyond l1,
      # so it must stay, as it does under either rule alone.
      {metadata, left, right} = [{"p0", 10}] |> counted() |> split(@range)
      metadata = metadata |> seal_in(left, [{"l0", 10}, {"l1", 10}]) |> seal_in(right, [{"r0", 20}])
      only = fn retention -> expired(metadata, 10_000, %{}, %{"p" => %{retention: retention}}) end

      assert only.(%{max_bytes: 150}) == ["l0"]
      assert only.(%{max_records: 15}) == ["p0"]
      assert only.(%{max_records: 15, max_bytes: 150}) == ["l0"]
    end

    test "with an age bound too, age expires the parent while the count trims a child on its own" do
      # p0 is old, every child segment fresh. r is under the bound, so the count keeps p for r's readers,
      # and age expires it anyway; l trims its own oldest by count.
      {metadata, left, right} = [{"p0", 10, 0}] |> counted() |> split(@range)
      metadata = metadata |> seal_in(left, [{"l0", 10, 9_999}, {"l1", 10, 9_999}]) |> seal_in(right, [{"r0", 5, 9_999}])
      policies = %{"p" => %{retention: %{max_records: 10, max_age_ms: 5_000}}}

      assert by_count(metadata, 10) == ["l0"]
      assert expired(metadata, 10_000, %{}, policies) == ["l0", "p0"]
    end

    test "a held topic's retired ranges are reported as held, not expired" do
      {metadata, left, right} = [{"p0", 10}] |> counted() |> split(@range)
      metadata = metadata |> seal_in(left, [{"l0", 20}]) |> seal_in(right, [{"r0", 20}]) |> held()

      assert Retention.plan(metadata, 10_000, %{}, count_policy(15)) ==
               %{
                 expired: [],
                 ttl: [],
                 held: %{"t" => %{segments: 1, bytes: 100}},
                 pinned: %{},
                 overridden: %{},
                 lags: %{}
               }
    end

    test "a segment of a range the metadata does not hold is judged as a range with no history" do
      metadata = counted([{"s0", 10}, {"s1", 10}])
      orphaned = %{metadata | ranges: Map.delete(metadata.ranges, @range)}

      assert by_count(orphaned, 10) == ["s0"]
    end

    test "other topics are untouched by a topic's record count" do
      metadata = counted([{"s0", 10}, {"s1", 10}])

      metadata =
        metadata |> Metadata.apply({:create_topic, "u", 4}) |> elem(0) |> seal_in({"u", 0}, [{"u0", 10}, {"u1", 10}])

      assert by_count(metadata, 0) == ["s0", "s1"]
    end

    property "in one range, what stays holds the bound, one more would not, and what goes is the oldest" do
      check all(lengths <- list_of(integer(0..15), max_length: 8), max_records <- integer(0..60)) do
        specs = lengths |> Enum.with_index() |> Enum.map(fn {length, i} -> {"s#{i}", length} end)
        expired = specs |> counted() |> by_count(max_records) |> MapSet.new()

        {gone, kept} = Enum.split_with(specs, fn {id, _length} -> MapSet.member?(expired, id) end)
        total = fn list -> list |> Enum.map(&elem(&1, 1)) |> Enum.sum() end

        assert gone == Enum.take(specs, length(gone)), "what expires must be a prefix in offset order"
        assert total.(kept) >= min(max_records, total.(specs))

        case kept do
          [] -> :ok
          [{_oldest, length} | _newer] -> assert total.(kept) - length < max_records
        end
      end
    end

    property "along any line of splits, every reader keeps its own last records and a retired range goes whole or stays" do
      check all(
              steps <- lineage_steps(),
              tail <- list_of(integer(0..12), max_length: 3),
              max_records <- integer(0..40),
              max_runs: 200
            ) do
        metadata = grown(steps, tail)
        expired = metadata |> by_count(max_records) |> MapSet.new()

        own = fn range ->
          for segment <- sealed_of(metadata, range), do: {MapSet.member?(expired, segment.id), segment.length}
        end

        total = fn list -> list |> Enum.map(&elem(&1, 1)) |> Enum.sum() end
        kept_total = fn range -> range |> own.() |> Enum.reject(&elem(&1, 0)) |> total.() end

        for live <- live_ranges(metadata) do
          mine = own.(live)
          kept = Enum.drop_while(mine, &elem(&1, 0))

          assert Enum.all?(kept, &(not elem(&1, 0))), "what #{inspect(live)} gives up must be its oldest"
          assert total.(kept) >= min(max_records, total.(mine))
        end

        for {retired, %{topic: "t", state: :sealed}} <- metadata.ranges do
          flags = retired |> own.() |> Enum.map(&elem(&1, 0)) |> Enum.uniq()
          assert length(flags) <= 1, "#{inspect(retired)} must go whole or stay whole"

          if flags == [true] do
            for live <- live_ranges(metadata),
                retired in metadata.ranges[live].parents,
                do: assert(kept_total.(live) >= max_records)
          end
        end
      end
    end

    property "with a size bound too, a retired range goes only when every range below it keeps the bound after the sweep" do
      check all(
              steps <- lineage_steps(),
              tail <- list_of(integer(0..12), max_length: 3),
              max_records <- integer(0..40),
              max_bytes <- integer(0..600),
              max_runs: 200
            ) do
        metadata = grown(steps, tail)
        policy = fn retention -> %{"p" => %{retention: retention}} end
        by_size = metadata |> expired(10_000, %{}, policy.(%{max_bytes: max_bytes})) |> MapSet.new()

        both =
          metadata |> expired(10_000, %{}, policy.(%{max_records: max_records, max_bytes: max_bytes})) |> MapSet.new()

        assert MapSet.subset?(by_size, both)

        kept = fn range ->
          for segment <- sealed_of(metadata, range), not MapSet.member?(both, segment.id), reduce: 0 do
            sum -> sum + segment.length
          end
        end

        for {retired, %{topic: "t", state: :sealed}} <- metadata.ranges,
            segment <- sealed_of(metadata, retired),
            MapSet.member?(both, segment.id) and not MapSet.member?(by_size, segment.id),
            live <- live_ranges(metadata),
            retired in metadata.ranges[live].parents do
          assert kept.(live) >= max_records,
                 "#{segment.id} of #{inspect(retired)} went while #{inspect(live)} keeps #{kept.(live)}"
        end
      end
    end

    # Up to four rounds of sealing segments of the given lengths into one live range and splitting it.
    defp lineage_steps, do: list_of({integer(0..7), list_of(integer(0..12), max_length: 3)}, max_length: 4)

    # The counted topic grown by `steps`, then `tail` sealed into every range still live.
    defp grown(steps, tail) do
      {metadata, _next} =
        Enum.reduce(steps, {counted_topic(), 0}, fn {pick, lengths}, {metadata, next} ->
          live = live_ranges(metadata)
          range = Enum.at(live, rem(pick, length(live)))
          specs = for {length, i} <- Enum.with_index(lengths), do: {"#{next}-#{i}", length}
          metadata = seal_in(metadata, range, specs, sealed_end(metadata, range))

          case Metadata.apply(metadata, {:split_range, range}) do
            {metadata, {:ok, _left, _right}} -> {metadata, next + 1}
            {_unchanged, {:error, :cannot_split}} -> {metadata, next + 1}
          end
        end)

      for range <- live_ranges(metadata), reduce: metadata do
        metadata ->
          specs = for {length, i} <- Enum.with_index(tail), do: {"#{inspect(range)}-#{i}", length}
          seal_in(metadata, range, specs, sealed_end(metadata, range))
      end
    end

    defp sealed_of(metadata, range),
      do: metadata.segments |> Map.values() |> Enum.filter(&(&1.range_id == range)) |> Enum.sort_by(& &1.start_offset)

    defp live_ranges(metadata),
      do: for({id, %{topic: "t", state: :active}} <- metadata.ranges, do: id) |> Enum.sort()

    defp sealed_end(metadata, range) do
      metadata.segments
      |> Map.values()
      |> Enum.filter(&(&1.range_id == range))
      |> Enum.map(&(&1.start_offset + &1.length))
      |> Enum.max(fn -> 0 end)
    end
  end

  describe "reply_label/1 (what an expire answered, as a bounded label)" do
    test "the replies the control plane gives a delete each have a label of their own" do
      assert Retention.reply_label(:ok) == :ok
      assert Retention.reply_label({:error, :no_such_segment}) == :no_such_segment
      assert Retention.reply_label({:error, :migrating}) == :migrating
      assert Retention.reply_label({:error, :segment_active}) == :segment_active
    end

    test "anything else folds into :other, so a label set can never grow with the replies" do
      assert Retention.reply_label({:error, :timeout}) == :other
      assert Retention.reply_label({:error, {:unexpected, make_ref()}}) == :other
      assert Retention.reply_label(:done) == :other
      assert Retention.reply_label(nil) == :other
    end
  end

  describe "delete_replicas?/1 (whether an answer authorizes destroying the stored bytes)" do
    test "the two answers that mean the control plane no longer lists the segment" do
      assert Retention.delete_replicas?(:ok)
      # An earlier sweep dropped it and died before deleting the files: the only retry those files get.
      assert Retention.delete_replicas?({:error, :no_such_segment})
    end

    test "a refusal keeps the bytes, because the segment is still listed with its replica set" do
      refute Retention.delete_replicas?({:error, :migrating})
      refute Retention.delete_replicas?({:error, :segment_active})
    end

    test "an ambiguous answer keeps the bytes: the next sweep can delete, an undelete does not exist" do
      refute Retention.delete_replicas?({:error, :timeout})
      refute Retention.delete_replicas?({:error, :call_failed})
    end

    property "no answer outside those two ever authorizes a delete" do
      check all(reply <- StreamData.term(), reply not in [:ok, {:error, :no_such_segment}], max_runs: 200) do
        refute Retention.delete_replicas?(reply)
      end
    end
  end

  describe "lags (how far behind the listed groups are)" do
    # Four segments of one record and 100 bytes each, the topic bound to a policy that lists `groups`.
    defp listed(groups, retention \\ %{}) do
      metadata =
        with_sealed([{"s0", 0, 100, 1_000}, {"s1", 1, 100, 2_000}, {"s2", 2, 100, 3_000}, {"s3", 3, 100, 4_000}])

      {metadata, :ok} = Metadata.apply(metadata, {:bind_topic_policy, "t", "p"})
      {metadata, %{"p" => %{consumer_groups: groups, retention: retention}}}
    end

    defp committed(metadata, group, offset, at \\ 4_000) do
      {metadata, {:ok, epoch}} = Metadata.apply(metadata, {:open_group, group, "t"}, at)

      {metadata, :ok} =
        Metadata.apply(metadata, {:commit_offset, group, "t", %{@range => {0, offset}}, Bitwise.bsl(epoch, 32)}, at)

      metadata
    end

    defp lags({metadata, policies}, now, global \\ %{}), do: Retention.plan(metadata, now, global, policies).lags

    test "each listed group the topic knows gets its unread bytes; one it does not know, or nobody lists, does not" do
      {metadata, policies} = listed(["audit", "billing", "typo"])
      metadata = metadata |> committed("audit", 4) |> committed("billing", 1) |> committed("unlisted", 0)

      assert lags({metadata, policies}, 5_000) == %{
               {"audit", "t"} => %{unread_bytes: 0, headroom_ms: nil, near_expiry: false},
               {"billing", "t"} => %{unread_bytes: 300, headroom_ms: nil, near_expiry: false}
             }
    end

    test "the headroom is the oldest unread segment's, and the last fifth of it is near expiry" do
      {metadata, policies} = listed(["billing"], %{max_age_ms: 10_000})
      at = fn now -> lags({committed(metadata, "billing", 1), policies}, now)[{"billing", "t"}] end

      # "s1" was sealed at 2_000, so it goes past 12_000
      assert %{headroom_ms: 7_000, near_expiry: false} = at.(5_000)
      assert %{headroom_ms: 2_000, near_expiry: false} = at.(10_000)
      assert %{headroom_ms: 1_999, near_expiry: true} = at.(10_001)
      assert %{headroom_ms: 0, near_expiry: true} = at.(20_000)
    end

    test "the age limit is the topic's effective one, the global included" do
      {metadata, policies} = listed(["billing"])
      listed = {committed(metadata, "billing", 0), policies}
      assert %{{"billing", "t"} => %{headroom_ms: 3_000}} = lags(listed, 5_000, %{max_age_ms: 7_000})
      assert %{{"billing", "t"} => %{headroom_ms: 0, near_expiry: true}} = lags(listed, 5_000, %{max_age_ms: 0})
    end

    test "a held topic loses nothing, so its groups are behind but never near expiry" do
      {metadata, policies} = listed(["billing"], %{max_age_ms: 1})
      {metadata, :ok} = Metadata.apply(metadata, {:set_topic_hold, "t", %{reason: "r", actor: "a"}}, 1)

      assert lags({committed(metadata, "billing", 0), policies}, 50_000) ==
               %{{"billing", "t"} => %{unread_bytes: 400, headroom_ms: nil, near_expiry: false}}
    end

    test "a topic with nothing sealed still reports its groups, at zero" do
      {metadata, :ok} = Metadata.apply(with_sealed([]), {:bind_topic_policy, "t", "p"})
      metadata = committed(metadata, "billing", 0)

      assert lags({metadata, %{"p" => %{consumer_groups: ["billing"]}}}, 5_000, %{max_age_ms: 1}) ==
               %{{"billing", "t"} => %{unread_bytes: 0, headroom_ms: nil, near_expiry: false}}
    end

    test "a topic bound to another policy, to none, or a policy with the list turned off reports nothing" do
      {metadata, _policies} = listed(["billing"])
      metadata = committed(metadata, "billing", 0)

      assert lags({metadata, %{"other" => %{consumer_groups: ["billing"]}}}, 5_000) == %{}
      assert lags({metadata, %{"p" => %{consumer_groups: nil}}}, 5_000) == %{}
      {unbound, :ok} = Metadata.apply(metadata, {:bind_topic_policy, "t", nil})
      assert lags({unbound, %{"p" => %{consumer_groups: ["billing"]}}}, 5_000) == %{}
    end
  end

  describe "legal hold (#307)" do
    @hold %{reason: "case 2026-114", actor: "admin"}

    defp held(metadata, topic \\ "t") do
      {metadata, :ok} = Metadata.apply(metadata, {:set_topic_hold, topic, @hold}, 1)
      metadata
    end

    defp released(metadata, topic \\ "t") do
      {metadata, :ok} = Metadata.apply(metadata, {:set_topic_hold, topic, nil}, 1)
      metadata
    end

    # Topics "t" and "u", each with one sealed segment per entry of `segments` in its root range.
    defp two_topics(segments) do
      base = elem(Metadata.apply(Metadata.new(), {:create_topic, "t", 4}), 0)
      base = elem(Metadata.apply(base, {:create_topic, "u", 4}), 0)

      for topic <- ["t", "u"], {id, start_offset, bytes, sealed_at} <- segments, reduce: base do
        metadata ->
          range = {topic, 0}
          {metadata, :ok} = Metadata.apply(metadata, {:register_segment, range, {topic, id}, [:b1], start_offset})
          elem(Metadata.apply(metadata, {:seal_segment, {topic, id}, 1, bytes, sealed_at}), 0)
      end
    end

    test "expired/3 returns nothing for a held topic, whatever its age, size and purged start" do
      metadata = [{"s0", 0, 100, 0}, {"s1", 1, 100, 0}, {"s2", 2, 100, 0}] |> with_sealed() |> purged(2)
      policy = %{max_age_ms: 0, max_bytes: 0}

      assert Retention.expired(metadata, 10_000, policy) != []
      assert Retention.expired(held(metadata), 10_000, policy) == []
    end

    test "releasing the hold makes the next sweep expire the same segments" do
      metadata = with_sealed([{"s0", 0, 100, 0}, {"s1", 1, 100, 9_999}])
      policy = %{max_age_ms: 5_000}
      before_hold = expired(metadata, 10_000, policy)

      assert before_hold == ["s0"]
      assert expired(held(metadata), 10_000, policy) == []
      assert metadata |> held() |> released() |> expired(10_000, policy) == before_hold
    end

    test "plan/5 reports what the hold keeps, per topic, with the bytes the segments take on disk" do
      metadata = [{"s0", 0, 100, 0}, {"s1", 1, 250, 0}, {"s2", 2, 40, 9_999}] |> two_topics() |> held("t")

      assert %{expired: expired, held: held} = Retention.plan(metadata, 10_000, %{max_age_ms: 5_000})
      assert Enum.sort(expired) == [{"u", "s0"}, {"u", "s1"}]
      assert held == %{"t" => %{segments: 2, bytes: 350}}
    end

    test "a held topic that no rule touches is not listed" do
      metadata = [{"s0", 0, 100, 9_999}] |> with_sealed() |> held()

      assert Retention.plan(metadata, 10_000, %{max_age_ms: 5_000}) == %{
               expired: [],
               ttl: [],
               held: %{},
               pinned: %{},
               overridden: %{},
               lags: %{}
             }
    end

    test "a held topic's ranges are summed under the topic" do
      base = elem(Metadata.apply(Metadata.new(), {:create_topic, "t", 4}), 0)
      {base, {:ok, left, right}} = Metadata.apply(base, {:split_range, @range})

      metadata =
        for {range, id} <- [{left, "l"}, {right, "r"}], reduce: base do
          metadata ->
            {metadata, :ok} = Metadata.apply(metadata, {:register_segment, range, id, [:b1], 0})
            elem(Metadata.apply(metadata, {:seal_segment, id, 1, 100, 0}), 0)
        end

      assert Retention.plan(held(metadata), 10_000, %{max_age_ms: 0}).held == %{"t" => %{segments: 2, bytes: 200}}
    end

    test "a refusal for a hold is labeled and keeps the replicas' bytes" do
      assert Retention.reply_label({:error, :legal_hold}) == :legal_hold
      refute Retention.delete_replicas?({:error, :legal_hold})
    end

    property "the hold moves exactly what would expire into what it reports, and touches no other topic" do
      check all(
              segments <- list_of(tuple({integer(1..500), integer(0..10_000)}), max_length: 6),
              max_age <- one_of([constant(nil), integer(0..10_000)]),
              max_bytes <- one_of([constant(nil), integer(0..1_500)]),
              max_records <- one_of([constant(nil), integer(0..6)]),
              max_runs: 200
            ) do
        # Contiguous one-offset segments, so each registers right after the one before it seals.
        metadata =
          segments
          |> Enum.with_index()
          |> Enum.map(fn {{bytes, sealed_at}, offset} -> {"s#{offset}", offset, bytes, sealed_at} end)
          |> two_topics()
          |> bound_to("p", ["t", "u"])

        policies = %{"p" => %{retention: %{max_age_ms: max_age, max_bytes: max_bytes, max_records: max_records}}}

        free = Retention.plan(metadata, 10_000, %{}, policies)
        kept = Retention.plan(held(metadata), 10_000, %{}, policies)

        {of_t, of_u} = Enum.split_with(free.expired, &(elem(&1, 0) == "t"))
        assert Enum.sort(kept.expired) == Enum.sort(of_u)
        assert free.held == %{}

        bytes =
          for id <- of_t, reduce: 0, do: (total -> total + Metadata.stored_bytes(Metadata.get_segment(metadata, id)))

        expected_held = if of_t == [], do: %{}, else: %{"t" => %{segments: length(of_t), bytes: bytes}}
        assert kept.held == expected_held
      end
    end
  end
end
