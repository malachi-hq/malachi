defmodule Malachi.Cluster.RetentionPinTest do
  # The consumer pin of `Malachi.Cluster.Retention`: what the groups a policy lists keep past the age, size
  # and count rules, and the two caps that bound it.
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.Cluster.Retention
  alias Malachi.Metadata

  @root {"t", 0}
  @minute 60_000

  defp topic do
    {metadata, {:ok, _root}} = Metadata.apply(Metadata.new(), {:create_topic, "t", 4})
    {metadata, :ok} = Metadata.apply(metadata, {:bind_topic_policy, "t", "p"})
    metadata
  end

  # Seals `specs` ({id, length, bytes, sealed_at}) into `range`, one after another.
  defp seal(metadata, range, specs) do
    Enum.reduce(specs, metadata, fn {id, length, bytes, sealed_at}, metadata ->
      {metadata, :ok} = Metadata.apply(metadata, {:register_segment, range, id, [:b1], sealed_end(metadata, range)})
      {metadata, :ok} = Metadata.apply(metadata, {:seal_segment, id, length, bytes, sealed_at})
      metadata
    end)
  end

  defp sealed_end(metadata, range) do
    metadata
    |> Metadata.segments_of_range(range)
    |> Enum.map(&(&1.start_offset + &1.length))
    |> Enum.max(fn -> 0 end)
  end

  defp open(metadata, group, at) do
    {metadata, {:ok, _epoch}} = Metadata.apply(metadata, {:open_group, group, "t"}, at)
    metadata
  end

  defp commit(metadata, group, offsets, at) do
    epoch = Metadata.group_fence(metadata, group, "t").epoch
    command = {:commit_offset, group, "t", offsets, Bitwise.bsl(epoch, 32)}
    {metadata, :ok} = Metadata.apply(metadata, command, at)
    metadata
  end

  defp policies(retention, groups) do
    retention = Map.merge(%{max_age_ms: 0, max_pin_age_ms: 10 * @minute, max_pin_bytes: 1_000_000}, retention)
    %{"p" => %{consumer_groups: groups, retention: retention}}
  end

  defp plan(metadata, now, retention \\ %{}, groups \\ ["g"]),
    do: Retention.plan(metadata, now, %{}, policies(retention, groups))

  defp expired(metadata, now, retention \\ %{}, groups \\ ["g"]),
    do: metadata |> plan(now, retention, groups) |> Map.fetch!(:expired) |> Enum.sort()

  defp sorted(overridden), do: Map.new(overridden, fn {key, ids} -> {key, Enum.sort(ids)} end)

  # Four segments of ten offsets and 100 bytes, sealed a millisecond apart.
  defp four, do: seal(topic(), @root, for(i <- 0..3, do: {"s#{i}", 10, 100, 1_000 + i}))

  describe "what a listed group keeps" do
    test "a segment it has not read outlives the age, size and count rules; one it has read does not" do
      metadata = four() |> open("g", 900) |> commit("g", %{@root => {0, 15}}, 2_000)

      for retention <- [%{}, %{max_age_ms: nil, max_bytes: 0}, %{max_age_ms: nil, max_records: 0}] do
        assert expired(metadata, 5_000, retention) == ["s0"], inspect(retention)
      end

      assert plan(metadata, 5_000).pinned == %{{"g", "t"} => %{segments: 3, bytes: 300, near_cap: false}}
      assert plan(metadata, 5_000).overridden == %{}
    end

    test "only what another rule picked is held back, and nothing else is reported as pinned" do
      metadata = open(four(), "g", 2_000)
      # the size rule alone picks the two oldest
      assert %{expired: [], pinned: %{{"g", "t"} => %{segments: 2, bytes: 200}}} =
               plan(metadata, 5_000, %{max_age_ms: nil, max_bytes: 200})

      assert %{expired: [], pinned: pinned} = plan(metadata, 5_000, %{max_age_ms: nil})
      assert pinned == %{}
    end

    test "with several groups the slowest decides, and each is reported with what it holds" do
      metadata =
        four()
        |> open("fast", 900)
        |> open("slow", 900)
        |> commit("fast", %{@root => {0, 30}}, 2_000)
        |> commit("slow", %{@root => {0, 10}}, 2_000)

      plan = plan(metadata, 5_000, %{}, ["fast", "slow"])
      assert plan.expired == ["s0"]

      assert plan.pinned == %{
               {"fast", "t"} => %{segments: 1, bytes: 100, near_cap: false},
               {"slow", "t"} => %{segments: 3, bytes: 300, near_cap: false}
             }
    end

    test "a listed group the topic does not know, and a group nobody lists, hold nothing" do
      metadata = open(four(), "unlisted", 2_000)
      assert expired(metadata, 5_000, %{}, ["typo"]) == ["s0", "s1", "s2", "s3"]
    end

    test "the pin needs both caps: without them the list only alerts" do
      metadata = open(four(), "g", 2_000)

      for off <- [%{max_pin_age_ms: nil}, %{max_pin_bytes: nil}, %{max_pin_age_ms: nil, max_pin_bytes: nil}] do
        assert length(expired(metadata, 5_000, off)) == 4
      end
    end

    test "a purge expires what nobody read, and a partly purged segment is kept for what is left of it" do
      metadata = open(four(), "g", 2_000)
      {metadata, {:ok, _starts}} = Metadata.apply(metadata, {:set_range_starts, "t", %{@root => 15}})
      assert expired(metadata, 5_000) == ["s0"]
    end

    test "a legal hold wins: everything is held, and no group is said to keep it" do
      metadata = open(four(), "g", 2_000)
      {metadata, :ok} = Metadata.apply(metadata, {:set_topic_hold, "t", %{reason: "r", actor: "a"}}, 1)

      assert %{expired: [], held: %{"t" => %{segments: 4}}, pinned: pinned, overridden: overridden} =
               plan(metadata, 100 * @minute)

      assert {pinned, overridden} == {%{}, %{}}
    end

    test "a group that only a build from before the times committed is judged by when each segment sealed" do
      {metadata, :ok} = Metadata.apply(four(), {:commit_offset, "g", "t", %{@root => {0, 10}}})
      assert Metadata.group_active_at(metadata, "g", "t") == nil
      assert expired(metadata, 5_000) == ["s0"]
      assert expired(metadata, 1_001 + 10 * @minute) == ["s0"]
      assert expired(metadata, 1_002 + 10 * @minute) == ["s0", "s1"]
    end
  end

  describe "fates/6" do
    defp fates(metadata, now, retention), do: Retention.fates(metadata, "t", now, %{}, policies(retention, ["g"]), nil)

    test "says what a sweep does with each segment a rule picks, and leaves out the ones none does" do
      metadata = four() |> open("g", 900) |> commit("g", %{@root => {0, 10}}, 2_000)

      # the size rule picks the two oldest, of which the group has read the first
      assert fates(metadata, 5_000, %{max_age_ms: nil, max_bytes: 200}) == %{"s0" => :expires, "s1" => :pinned}
      assert fates(metadata, 5_000, %{max_age_ms: nil}) == %{}

      {held, :ok} = Metadata.apply(metadata, {:set_topic_hold, "t", %{reason: "r", actor: "a"}}, 1)
      assert fates(held, 5_000, %{max_age_ms: nil, max_bytes: 200}) == %{"s0" => :held, "s1" => :held}
    end

    test "is of the one topic asked for" do
      {metadata, {:ok, other}} = Metadata.apply(four(), {:create_topic, "other", 4})
      metadata = seal(metadata, other, [{"theirs", 10, 100, 1_000}])
      assert Retention.fates(metadata, "other", 5_000, %{max_age_ms: 0}, %{}, nil) == %{"theirs" => :expires}
      assert fates(metadata, 5_000, %{}) |> Map.keys() |> Enum.sort() == ["s0", "s1", "s2", "s3"]
    end
  end

  describe "max_pin_age_ms" do
    test "runs from the group's last commit, so a group that keeps reading keeps its window" do
      metadata = four() |> open("g", 900) |> commit("g", %{@root => {0, 10}}, 5 * @minute)

      assert expired(metadata, 15 * @minute) == ["s0"]
      plan = plan(metadata, 15 * @minute + 1)
      assert Enum.sort(plan.expired) == ["s0", "s1", "s2", "s3"]
      # "s0" was read, so the cap released three
      assert sorted(plan.overridden) == %{{"t", :age} => ["s1", "s2", "s3"]}
      assert plan.pinned == %{}
    end

    test "for a group that never committed it runs from its first opening, and reopening does not renew it" do
      metadata = four() |> open("g", 2_000) |> open("g", 9 * @minute)
      assert expired(metadata, 2_000 + 10 * @minute) == []
      assert length(expired(metadata, 2_001 + 10 * @minute)) == 4
    end

    test "a dead group keeps a rolling window: what sealed since still has its own time" do
      metadata = four() |> open("g", 1_000) |> seal(@root, [{"late", 10, 100, 9 * @minute}])
      assert expired(metadata, 12 * @minute) == ["s0", "s1", "s2", "s3"]
      assert "late" in expired(metadata, 19 * @minute + 1)
    end

    test "a group past its time does not shorten another's" do
      metadata =
        four()
        |> open("dead", 1_000)
        |> open("alive", 1_000)
        |> commit("alive", %{@root => {0, 20}}, 11 * @minute)

      plan = plan(metadata, 12 * @minute, %{}, ["alive", "dead"])
      assert Enum.sort(plan.expired) == ["s0", "s1"]
      assert sorted(plan.overridden) == %{{"t", :age} => ["s0", "s1"]}
      assert Map.keys(plan.pinned) == [{"alive", "t"}]
    end
  end

  describe "max_pin_bytes" do
    test "releases the oldest first, per range, and reports the cap that did it" do
      metadata = open(four(), "g", 2_000)
      plan = plan(metadata, 5_000, %{max_pin_bytes: 250})
      assert Enum.sort(plan.expired) == ["s0", "s1"]
      assert sorted(plan.overridden) == %{{"t", :bytes} => ["s0", "s1"]}
      assert plan.pinned == %{{"g", "t"} => %{segments: 2, bytes: 200, near_cap: true}}
    end

    test "a range over four fifths of it is near the cap" do
      metadata = open(four(), "g", 2_000)
      near = fn cap -> plan(metadata, 5_000, %{max_pin_bytes: cap}).pinned[{"g", "t"}].near_cap end
      assert near.(400)
      assert near.(499)
      refute near.(500)
    end

    test "each range has its own" do
      {metadata, {:ok, left, right}} = Metadata.apply(topic(), {:split_range, @root})

      metadata =
        metadata
        |> seal(left, [{"l0", 1, 100, 1_000}, {"l1", 1, 100, 1_000}])
        |> seal(right, [{"r0", 1, 100, 1_000}])
        |> open("g", 2_000)

      assert expired(metadata, 5_000, %{max_pin_bytes: 100}) == ["l0"]

      # the group is near the cap because one range is, and what every range released is reported
      near = fn cap -> plan(metadata, 5_000, %{max_pin_bytes: cap}).pinned[{"g", "t"}] end
      assert near.(200) == %{segments: 3, bytes: 300, near_cap: true}
      assert near.(1_000) == %{segments: 3, bytes: 300, near_cap: false}

      assert sorted(plan(metadata, 5_000, %{max_pin_bytes: 50}).overridden) == %{{"t", :bytes} => ["l0", "l1", "r0"]}
      assert sorted(plan(metadata, 100 * @minute).overridden) == %{{"t", :age} => ["l0", "l1", "r0"]}
    end
  end

  describe "over a split" do
    defp grown do
      {metadata, {:ok, left, right}} = Metadata.apply(four(), {:split_range, @root})
      {seal(metadata, left, [{"l0", 10, 100, 2_000}]), left, right}
    end

    test "a child nobody committed in holds the whole history, up to the caps" do
      {metadata, left, _right} = grown()
      metadata = metadata |> open("g", 2_000) |> commit("g", %{left => {1, 10}}, 3_000)

      # "l0" the left child has read; the four of the root nobody read for the right one
      assert %{expired: ["l0"], pinned: %{{"g", "t"} => %{segments: 4}}} = plan(metadata, 5_000)
      assert length(expired(metadata, 3_001 + 10 * @minute)) == 5
    end

    test "an ancestor is kept for the child furthest behind in it" do
      {metadata, left, right} = grown()
      metadata = metadata |> open("g", 2_000) |> commit("g", %{left => {1, 0}, right => {0, 25}}, 3_000)
      assert expired(metadata, 5_000) == ["s0", "s1"]
    end

    test "a commit in the range that was split, after the split, frees nothing and keeps the group's time" do
      {metadata, _left, _right} = grown()
      metadata = metadata |> open("g", 1_000) |> commit("g", %{@root => {0, 40}}, 9 * @minute)
      assert %{expired: [], overridden: overridden} = plan(metadata, 12 * @minute)
      assert overridden == %{}
    end

    test "a group that had read the range that split is not behind in it, whatever it commits there after" do
      {metadata, _left, _right} = grown()
      metadata = metadata |> open("g", 1_000) |> commit("g", %{@root => {0, 40}}, 3_000)
      # only what the left child sealed, though the pin keeps the root for the right one
      assert %{lags: %{{"g", "t"} => %{unread_bytes: 100}}, pinned: pinned} = plan(metadata, 5_000)
      assert %{segments: 5} = pinned[{"g", "t"}]
    end
  end

  describe "the alert with a pin on" do
    defp lag(metadata, now, retention), do: plan(metadata, now, retention).lags[{"g", "t"}]

    test "the headroom runs to the pin's deadline when that is the later one" do
      metadata = open(four(), "g", 2_000)

      assert %{headroom_ms: 599_000, near_expiry: false} = lag(metadata, 3_000, %{max_age_ms: 5_000})
      assert %{headroom_ms: 100_000, near_expiry: true} = lag(metadata, 502_000, %{max_age_ms: 5_000})
      # an age rule longer than the pin still decides
      assert %{headroom_ms: 3_598_000, near_expiry: false} = lag(metadata, 3_000, %{max_age_ms: 60 * @minute})
    end

    test "there is none in a sweep where the byte cap releases something the group has not read" do
      metadata = four() |> open("g", 2_000) |> open("ahead", 2_000) |> commit("ahead", %{@root => {0, 20}}, 2_000)
      lags = fn cap -> plan(metadata, 3_000, %{max_pin_bytes: cap}, ["g", "ahead"]).lags end

      assert %{{"g", "t"} => %{headroom_ms: 599_000}, {"ahead", "t"} => %{headroom_ms: 599_000}} = lags.(400)

      # "s0" and "s1" go, which only "g" still had to read
      assert %{{"g", "t"} => %{headroom_ms: 0, near_expiry: false}, {"ahead", "t"} => %{headroom_ms: 599_000}} =
               lags.(200)
    end
  end

  # --- properties, over any line of splits and merges ---

  @groups ["a", "b", "c"]

  # What a group still needs, from the definition: a reader of every range nothing descends from goes through
  # the range's ancestors and then the range. Written apart from the code under test on purpose.
  defp needed(metadata, group) do
    ranges = Metadata.ranges_of_topic(metadata, "t")
    commits = Metadata.committed_offsets(metadata, group, "t")

    for reader <- ranges,
        not Enum.any?(ranges, &(reader.id in &1.parents)),
        {at, offset} =
          (case Map.get(commits, reader.id, :start) do
             :start -> {0, 0}
             position -> position
           end),
        {source, index} <- Enum.with_index(reader.parents ++ [reader.id]),
        index >= at,
        segment <- Metadata.segments_of_range(metadata, source),
        first = max(segment.start_offset, Metadata.logical_start(Metadata.get_range(metadata, source))),
        first = if(index == at, do: max(first, offset), else: first),
        first < segment.start_offset + segment.length,
        into: MapSet.new(),
        do: segment.id
  end

  defp steps do
    list_of(
      one_of([
        tuple({constant(:seal), integer(0..7), list_of(tuple({integer(0..6), integer(0..300)}), max_length: 3)}),
        tuple({constant(:split), integer(0..7)}),
        tuple({constant(:merge), integer(0..7)}),
        tuple({constant(:purge), integer(0..7), integer(0..6)})
      ]),
      max_length: 10
    )
  end

  defp history do
    gen all(
          steps <- steps(),
          commits <-
            list_of(tuple({member_of(@groups), integer(0..7), integer(0..4), integer(0..12), integer(0..20)}),
              max_length: 6
            ),
          opened <- list_of(tuple({member_of(@groups), integer(0..20)}), max_length: 3)
        ) do
      # time is in minutes: every step happens a minute after the one before
      metadata =
        steps
        |> Enum.with_index()
        |> Enum.reduce(topic(), fn {step, minute}, metadata -> step(metadata, step, minute) end)

      metadata = Enum.reduce(opened, metadata, fn {group, at}, metadata -> open(metadata, group, at * @minute) end)

      Enum.reduce(commits, metadata, fn {group, pick, index, offset, at}, metadata ->
        ranges = metadata |> Metadata.ranges_of_topic("t") |> Enum.sort_by(& &1.id)
        range = Enum.at(ranges, rem(pick, length(ranges)))
        commit(metadata, group, %{range.id => {min(index, length(range.parents)), offset}}, at * @minute)
      end)
    end
  end

  defp live(metadata, pick) do
    live = metadata |> Metadata.active_ranges_of_topic("t") |> Enum.map(& &1.id) |> Enum.sort()
    Enum.at(live, rem(pick, length(live)))
  end

  defp step(metadata, {:seal, pick, specs}, minute) do
    specs =
      for {{length, bytes}, i} <- Enum.with_index(specs), do: {"#{minute}-#{i}", length, bytes, minute * @minute + i}

    seal(metadata, live(metadata, pick), specs)
  end

  defp step(metadata, {:split, pick}, _minute), do: try_apply(metadata, {:split_range, live(metadata, pick)})

  defp step(metadata, {:merge, pick}, _minute) do
    range = live(metadata, pick)

    metadata
    |> Metadata.active_ranges_of_topic("t")
    |> Enum.reject(&(&1.id == range))
    |> Enum.reduce_while(metadata, fn other, metadata ->
      case Metadata.apply(metadata, {:merge_ranges, range, other.id}) do
        {merged, {:ok, _child}} -> {:halt, merged}
        {_unchanged, {:error, _reason}} -> {:cont, metadata}
      end
    end)
  end

  defp step(metadata, {:purge, pick, offset}, _minute),
    do: try_apply(metadata, {:set_range_starts, "t", %{live(metadata, pick) => offset}})

  # Split and purge may be refused (a keyspace of one key, a start that does not move): then nothing happens.
  defp try_apply(metadata, command), do: metadata |> Metadata.apply(command) |> elem(0)

  defp rules do
    bound = fn range -> one_of([constant(nil), integer(range)]) end

    gen all(age <- bound.(0..(20 * @minute)), bytes <- bound.(0..900), records <- bound.(0..20)) do
      %{max_age_ms: age, max_bytes: bytes, max_records: records}
    end
  end

  defp listed, do: member_of([["a"], ["b"], ["a", "b"], ["b", "c"], @groups])

  defp caps, do: tuple({integer(1..20), integer(1..1_500)})

  defp pinned(metadata, now, rules, groups, {age, bytes}) do
    retention = Map.merge(rules, %{max_pin_age_ms: age * @minute, max_pin_bytes: bytes})
    Retention.plan(metadata, now, %{}, %{"p" => %{consumer_groups: groups, retention: retention}})
  end

  defp unpinned(metadata, now, rules), do: Retention.expired(metadata, now, %{}, %{"p" => %{retention: rules}})

  property "under the caps, nothing a listed and known group has not read expires, except what was purged" do
    check all(metadata <- history(), rules <- rules(), groups <- listed(), now <- integer(0..30), max_runs: 300) do
      plan = pinned(metadata, now * @minute, rules, groups, {1_000, 1_000_000})
      known = Enum.filter(groups, &Metadata.group_known?(metadata, &1, "t"))
      needed = for group <- known, id <- needed(metadata, group), into: MapSet.new(), do: id

      assert MapSet.disjoint?(MapSet.new(plan.expired), needed)
      assert plan.overridden == %{}

      # and the pin holds nothing else: what it keeps is exactly what the rules picked and a group needs
      picked = metadata |> unpinned(now * @minute, rules) |> MapSet.new()
      assert MapSet.new(plan.expired) == MapSet.difference(picked, needed)
    end
  end

  property "with every group and segment past the age cap, the sweep expires what it would without a pin" do
    check all(metadata <- history(), rules <- rules(), groups <- listed(), max_runs: 200) do
      now = 200 * @minute
      plan = pinned(metadata, now, rules, groups, {1, 1_000_000})
      assert Enum.sort(plan.expired) == metadata |> unpinned(now, rules) |> Enum.sort()
      assert plan.pinned == %{}
    end
  end

  property "whatever the caps, a pin only takes away, keeps at most its bytes in a range, and leaves no hole" do
    check all(
            metadata <- history(),
            rules <- rules(),
            groups <- listed(),
            {_age, max_bytes} = caps <- caps(),
            now <- integer(0..30),
            max_runs: 300
          ) do
      plan = pinned(metadata, now * @minute, rules, groups, caps)
      expired = MapSet.new(plan.expired)
      picked = metadata |> unpinned(now * @minute, rules) |> MapSet.new()
      assert MapSet.subset?(expired, picked)

      kept = MapSet.difference(picked, expired)

      for range <- Metadata.ranges_of_topic(metadata, "t") do
        segments = metadata |> Metadata.segments_of_range(range.id) |> Enum.sort_by(& &1.start_offset)
        mine = Enum.filter(segments, &MapSet.member?(kept, &1.id))
        assert mine |> Enum.map(&Metadata.stored_bytes/1) |> Enum.sum() <= max_bytes

        # nothing with records in it expires after the first segment the pin kept in the range
        after_first = Enum.drop_while(segments, &(not MapSet.member?(kept, &1.id)))
        refute Enum.any?(after_first, &(&1.length > 0 and MapSet.member?(expired, &1.id)))
      end
    end
  end

  property "under a legal hold nothing expires, whatever the pin says" do
    check all(metadata <- history(), rules <- rules(), caps <- caps(), now <- integer(0..30), max_runs: 100) do
      {metadata, :ok} = Metadata.apply(metadata, {:set_topic_hold, "t", %{reason: "r", actor: "a"}}, 1)
      assert %{expired: [], pinned: pinned} = pinned(metadata, now * @minute, rules, @groups, caps)
      assert pinned == %{}
    end
  end
end
