defmodule Malachi.Cluster.DSRSMTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.Cluster.DSRSM
  alias Malachi.Cluster.HashRing
  alias Malachi.Metadata

  defp with_vnodes(tokens, ring_bits \\ 4) do
    Enum.reduce(tokens, DSRSM.new(ring_bits: ring_bits), fn {vnode_id, token}, dsrsm ->
      {:ok, dsrsm} = DSRSM.add_vnode(dsrsm, vnode_id, token)
      dsrsm
    end)
  end

  describe "membership" do
    test "add vnodes and route topics to them" do
      dsrsm = with_vnodes(a: 4, b: 12)
      assert Enum.sort(DSRSM.vnode_ids(dsrsm)) == [:a, :b]
      assert {:ok, vnode} = DSRSM.vnode_for(dsrsm, "events")
      assert vnode in [:a, :b]
    end

    test "propagates ring placement errors" do
      dsrsm = with_vnodes(a: 4)
      assert DSRSM.add_vnode(dsrsm, :b, 4) == {:error, :token_taken}
    end

    test "commands on an empty ring report no vnode" do
      dsrsm = DSRSM.new(ring_bits: 4)
      assert {_dsrsm, {:error, :no_vnode}} = DSRSM.command(dsrsm, "events", {:create_topic, "events", 4})
      assert DSRSM.get_topic(dsrsm, "events") == nil
      assert DSRSM.ranges_of_topic(dsrsm, "events") == []
    end
  end

  describe "routed lifecycle" do
    test "create topic, split range, register segment, and query through the DS-RSM" do
      dsrsm = with_vnodes(a: 4, b: 12)

      {dsrsm, {:ok, root_id}} = DSRSM.command(dsrsm, "events", {:create_topic, "events", 4})
      assert %{name: "events", keyspace_size: 16} = DSRSM.get_topic(dsrsm, "events")

      {dsrsm, {:ok, left_id, right_id}} = DSRSM.command(dsrsm, "events", {:split_range, root_id})
      assert DSRSM.get_range(dsrsm, "events", root_id).state == :sealed

      active = DSRSM.active_ranges_of_topic(dsrsm, "events")
      assert Enum.sort(Enum.map(active, & &1.id)) == Enum.sort([left_id, right_id])

      {dsrsm, :ok} = DSRSM.command(dsrsm, "events", {:register_segment, left_id, "s1", [:b1, :b2], 0})
      assert DSRSM.get_segment(dsrsm, "events", "s1").state == :active
      assert DSRSM.segments_of_range(dsrsm, "events", left_id) |> length() == 1
    end

    test "routing is consistent: the same topic always resolves to the same vnode" do
      dsrsm = with_vnodes(a: 4, b: 8, c: 12)
      {dsrsm, {:ok, _root}} = DSRSM.command(dsrsm, "events", {:create_topic, "events", 4})

      {:ok, vnode} = DSRSM.vnode_for(dsrsm, "events")
      # the topic actually lives in that vnode's shard, and nowhere else
      assert topic_in_vnode?(dsrsm, vnode, "events")
      for other <- DSRSM.vnode_ids(dsrsm) -- [vnode], do: refute(topic_in_vnode?(dsrsm, other, "events"))
    end
  end

  describe "sharding" do
    test "topics are distributed across vnodes with no metadata lost" do
      dsrsm = with_vnodes([{:a, 4}, {:b, 8}, {:c, 12}, {:d, 15}])

      dsrsm =
        Enum.reduce(0..19, dsrsm, fn index, dsrsm ->
          {dsrsm, {:ok, _root}} = DSRSM.command(dsrsm, "topic-#{index}", {:create_topic, "topic-#{index}", 4})
          dsrsm
        end)

      # every topic is retrievable
      for index <- 0..19, do: assert(DSRSM.get_topic(dsrsm, "topic-#{index}"))

      topic_counts = Enum.map(dsrsm.vnodes, fn {_id, metadata} -> map_size(metadata.topics) end)
      assert Enum.sum(topic_counts) == 20
      assert Enum.count(topic_counts, &(&1 > 0)) >= 2, "expected topics to shard across vnodes"
    end
  end

  describe "vnode split (rebalancing)" do
    test "migrates displaced topics to the new vnode with no metadata lost" do
      # one vnode owns everything, then we split half the ring onto a new vnode
      dsrsm = with_vnodes(a: 0)

      dsrsm =
        Enum.reduce(0..9, dsrsm, fn index, dsrsm ->
          {dsrsm, {:ok, _root}} = DSRSM.command(dsrsm, "topic-#{index}", {:create_topic, "topic-#{index}", 4})
          dsrsm
        end)

      {:ok, dsrsm} = DSRSM.split_vnode(dsrsm, :b, 8)

      # every topic is still retrievable and lives in exactly the vnode it now routes to
      for index <- 0..9 do
        name = "topic-#{index}"
        assert DSRSM.get_topic(dsrsm, name)
        {:ok, routed} = DSRSM.vnode_for(dsrsm, name)
        assert home_of(dsrsm, name) == routed
      end

      counts = Enum.map(dsrsm.vnodes, fn {_id, metadata} -> map_size(metadata.topics) end)
      assert Enum.sum(counts) == 10
      assert map_size(Map.fetch!(dsrsm.vnodes, :b).topics) >= 1, "expected some topics to migrate to :b"
    end

    test "a migrated topic carries its ranges and segments to the new vnode" do
      dsrsm = with_vnodes(a: 0)
      {dsrsm, {:ok, root_id}} = DSRSM.command(dsrsm, "orders", {:create_topic, "orders", 4})
      {dsrsm, {:ok, left_id, _right_id}} = DSRSM.command(dsrsm, "orders", {:split_range, root_id})
      {dsrsm, :ok} = DSRSM.command(dsrsm, "orders", {:register_segment, left_id, "s1", [:b1], 0})

      # place the new vnode exactly at "orders"'s hash so the topic routes to it
      token = :erlang.phash2("orders", 16)
      assert token > 0, "test setup expects a non-zero hash"
      {:ok, dsrsm} = DSRSM.split_vnode(dsrsm, :b, token)

      assert home_of(dsrsm, "orders") == :b
      refute Malachi.Metadata.get_topic(Map.fetch!(dsrsm.vnodes, :a), "orders")

      # range and segment metadata moved and are queryable through the DS-RSM
      assert DSRSM.get_range(dsrsm, "orders", left_id).state == :active
      assert DSRSM.get_segment(dsrsm, "orders", "s1").state == :active
      assert DSRSM.segments_of_range(dsrsm, "orders", left_id) |> length() == 1
    end

    test "a topic deleted before the split is another one when created again on the new vnode" do
      dsrsm = with_vnodes(a: 0)
      {dsrsm, {:ok, root_id}} = DSRSM.command(dsrsm, "orders", {:create_topic, "orders", 4})
      {dsrsm, {:ok, _left, _right}} = DSRSM.command(dsrsm, "orders", {:split_range, root_id})
      {dsrsm, {:ok, 1}} = DSRSM.command(dsrsm, "orders", {:open_group, "workers", "orders"})
      {dsrsm, :ok} = DSRSM.command(dsrsm, "orders", {:retire_topic, "orders"})

      {:ok, dsrsm} = DSRSM.split_vnode(dsrsm, :b, :erlang.phash2("orders", 16))
      assert DSRSM.vnode_for(dsrsm, "orders") == {:ok, :b}

      assert {dsrsm, {:ok, {"orders", 3}}} = DSRSM.command(dsrsm, "orders", {:create_topic, "orders", 4})
      assert {dsrsm, {:ok, 3}} = DSRSM.command(dsrsm, "orders", {:open_group, "workers", "orders"})

      merged = DSRSM.merged_metadata(dsrsm)
      assert {merged.range_seq_floor, merged.group_epoch_floor} == {3, 2}
    end

    test "a migrated topic carries its consumer groups' committed offsets" do
      dsrsm = with_vnodes(a: 0)
      {dsrsm, {:ok, root_id}} = DSRSM.command(dsrsm, "orders", {:create_topic, "orders", 4})
      {dsrsm, :ok} = DSRSM.command(dsrsm, "orders", {:commit_offset, "workers", "orders", %{root_id => 500}})

      token = :erlang.phash2("orders", 16)
      assert token > 0, "test setup expects a non-zero hash"
      {:ok, dsrsm} = DSRSM.split_vnode(dsrsm, :b, token)

      # the group's committed position moved with the topic (no reprocessing after a split)
      assert home_of(dsrsm, "orders") == :b
      assert DSRSM.committed_offsets(dsrsm, "workers", "orders") == %{root_id => 500}
    end

    test "propagates ring placement errors" do
      dsrsm = with_vnodes(a: 4)
      assert DSRSM.split_vnode(dsrsm, :b, 4) == {:error, :token_taken}
    end
  end

  describe "single vnode (unsharded shape)" do
    alias Malachi.Metadata

    test "single/1 holds the seed metadata and routes every topic to it" do
      seed = elem(Metadata.apply(Metadata.new(), {:create_topic, "events", 4}), 0)
      dsrsm = DSRSM.single(seed)

      assert DSRSM.vnode_ids(dsrsm) == [:vnode_0]
      # any topic name resolves to the lone vnode, whether or not it exists yet
      assert DSRSM.vnode_for(dsrsm, "events") == {:ok, :vnode_0}
      assert DSRSM.vnode_for(dsrsm, "anything") == {:ok, :vnode_0}
      assert %{name: "events"} = DSRSM.get_topic(dsrsm, "events")
    end

    test "merged_metadata/1 of one vnode is exactly that vnode's metadata" do
      seed = elem(Metadata.apply(Metadata.new(), {:create_topic, "events", 4}), 0)
      assert DSRSM.merged_metadata(DSRSM.single(seed)) == seed
    end

    test "committed_offsets/3 and topic_policy_name/2 route by topic" do
      dsrsm = DSRSM.single()
      {dsrsm, {:ok, _root}} = DSRSM.command(dsrsm, "events", {:create_topic, "events", 4})
      {dsrsm, :ok} = DSRSM.command(dsrsm, "events", {:commit_offset, "g", "events", %{{"events", 0} => 7}})
      {dsrsm, :ok} = DSRSM.command(dsrsm, "events", {:bind_topic_policy, "events", "p"})

      assert DSRSM.committed_offsets(dsrsm, "g", "events") == %{{"events", 0} => 7}
      assert DSRSM.committed_offsets(dsrsm, "g", "other") == %{}
      # The binding is the topic's own state; the definition behind the name is a cluster object.
      assert DSRSM.topic_policy_name(dsrsm, "events") == "p"
      assert DSRSM.topic_policy_name(dsrsm, "other") == nil
    end
  end

  describe "update_vnode (mutation combinator)" do
    test "routes to the owning vnode, applies the update, and returns its reply" do
      dsrsm = with_vnodes(a: 4, b: 12)
      {:ok, owner} = DSRSM.vnode_for(dsrsm, "events")

      {dsrsm, :applied} =
        DSRSM.update_vnode(dsrsm, "events", fn metadata ->
          {elem(Malachi.Metadata.apply(metadata, {:create_topic, "events", 4}), 0), :applied}
        end)

      # the update landed in the routed vnode's shard, and command/3 is update_vnode + Metadata.apply
      assert Malachi.Metadata.get_topic(Map.fetch!(dsrsm.vnodes, owner), "events")
      assert DSRSM.get_topic(dsrsm, "events")
    end

    test "an empty ring reports no vnode and leaves the state unchanged" do
      dsrsm = DSRSM.new(ring_bits: 4)
      assert {^dsrsm, {:error, :no_vnode}} = DSRSM.update_vnode(dsrsm, "events", fn m -> {m, :ok} end)
    end
  end

  describe "merged_metadata across shards" do
    test "unions disjoint topics from every vnode" do
      dsrsm = with_vnodes([{:a, 4}, {:b, 8}, {:c, 12}, {:d, 15}])

      dsrsm =
        Enum.reduce(0..19, dsrsm, fn index, dsrsm ->
          {dsrsm, {:ok, _root}} = DSRSM.command(dsrsm, "topic-#{index}", {:create_topic, "topic-#{index}", 4})
          dsrsm
        end)

      merged = DSRSM.merged_metadata(dsrsm)
      assert map_size(merged.topics) == 20
      for index <- 0..19, do: assert(Malachi.Metadata.get_topic(merged, "topic-#{index}"))
    end

    test "unions every vnode's group fences" do
      dsrsm = with_vnodes([{:a, 4}, {:b, 8}, {:c, 12}, {:d, 15}])

      dsrsm =
        Enum.reduce(0..19, dsrsm, fn index, dsrsm ->
          {dsrsm, {:ok, 1}} = DSRSM.command(dsrsm, "topic-#{index}", {:open_group, "g", "topic-#{index}"})
          dsrsm
        end)

      owners = for index <- 0..19, do: elem(DSRSM.vnode_for(dsrsm, "topic-#{index}"), 1)
      assert length(Enum.uniq(owners)) > 1, "the groups must spread over several vnodes for this to test anything"

      merged = DSRSM.merged_metadata(dsrsm)
      for index <- 0..19, do: assert(Malachi.Metadata.group_fence(merged, "g", "topic-#{index}").epoch == 1)
    end
  end

  describe "topics_bound_to/2 across shards" do
    test "collects the topics bound to a policy from every vnode, sorted" do
      dsrsm = with_vnodes([{:a, 4}, {:b, 8}, {:c, 12}, {:d, 15}])

      dsrsm =
        Enum.reduce(0..19, dsrsm, fn index, dsrsm ->
          topic = "topic-#{String.pad_leading(to_string(index), 2, "0")}"
          {dsrsm, {:ok, _root}} = DSRSM.command(dsrsm, topic, {:create_topic, topic, 4})
          policy = if rem(index, 3) == 0, do: "p", else: "q"
          {dsrsm, :ok} = DSRSM.command(dsrsm, topic, {:bind_topic_policy, topic, policy})
          dsrsm
        end)

      owners = for index <- 0..19, do: elem(DSRSM.vnode_for(dsrsm, "topic-#{index}"), 1)
      assert length(Enum.uniq(owners)) > 1, "the topics must spread over several vnodes for this to test anything"

      expected = for index <- 0..19, rem(index, 3) == 0, do: "topic-#{String.pad_leading(to_string(index), 2, "0")}"
      assert DSRSM.topics_bound_to(dsrsm, "p") == expected
      assert DSRSM.topics_bound_to(dsrsm, "ghost") == []

      # so do the topics a group committed on
      committed =
        Enum.reduce(expected, dsrsm, fn topic, dsrsm ->
          {dsrsm, :ok} = DSRSM.command(dsrsm, topic, {:commit_offset, "g", topic, %{{topic, 0} => {0, 1}}})
          dsrsm
        end)

      assert DSRSM.committed_topics(dsrsm) == []
      assert committed |> DSRSM.committed_topics() |> Enum.sort() == expected

      # the backlog views come from every vnode too
      assert dsrsm |> DSRSM.backlog_views(%{"p" => ["g"]}) |> Enum.map(& &1.topic) |> Enum.sort() == expected
    end
  end

  describe "determinism" do
    test "the same command sequence yields identical state" do
      build = fn ->
        dsrsm = with_vnodes(a: 4, b: 12)

        Enum.reduce(
          [
            {"events", {:create_topic, "events", 4}},
            {"logs", {:create_topic, "logs", 8}},
            {"events", {:split_range, {"events", 0}}}
          ],
          dsrsm,
          fn {topic, command}, dsrsm -> elem(DSRSM.command(dsrsm, topic, command), 0) end
        )
      end

      assert build.() == build.()
    end
  end

  describe "retain_vnodes/3" do
    test "keeps the previous view of a named vnode and the fresh view of every other" do
      previous = with_vnodes([{:v0, 0}, {:v1, 8}])
      {previous, {:ok, _root}} = DSRSM.command(previous, "kept", {:create_topic, "kept", 4})
      {previous, {:ok, _root}} = DSRSM.command(previous, "refreshed", {:create_topic, "refreshed", 4})

      # what a snapshot that could not read `kept`'s vnode produces: an empty placeholder for it
      kept_home = home_of(previous, "kept")
      fresh = %{previous | vnodes: Map.put(previous.vnodes, kept_home, Malachi.Metadata.new())}
      assert DSRSM.get_topic(fresh, "kept") == nil

      merged = DSRSM.retain_vnodes(fresh, previous, [kept_home])

      assert DSRSM.get_topic(merged, "kept").name == "kept"
      assert DSRSM.get_topic(merged, "refreshed").name == "refreshed"
    end

    test "an empty list changes nothing, so a fully readable snapshot installs as-is" do
      previous = with_vnodes([{:v0, 0}, {:v1, 8}])
      {fresh, {:ok, _root}} = DSRSM.command(previous, "events", {:create_topic, "events", 4})

      assert DSRSM.retain_vnodes(fresh, previous, []) == fresh
    end

    test "a vnode the reader has never held keeps the placeholder rather than inventing one" do
      previous = with_vnodes([{:v0, 0}])
      fresh = with_vnodes([{:v0, 0}, {:v1, 8}])

      merged = DSRSM.retain_vnodes(fresh, previous, [:v1])

      assert Map.fetch!(merged.vnodes, :v1) == Map.fetch!(fresh.vnodes, :v1)
    end
  end

  describe "cross-topic command rejection" do
    # One vnode co-locates every topic, so "events" and "orders" share it and their range ids collide in
    # scope. This is the exact shape the guard defends: a command routed by one topic carrying the other's
    # range id.
    setup do
      dsrsm = with_vnodes(only: 8)
      {dsrsm, {:ok, events_root}} = DSRSM.command(dsrsm, "events", {:create_topic, "events", 4})
      {dsrsm, {:ok, orders_root}} = DSRSM.command(dsrsm, "orders", {:create_topic, "orders", 4})
      {:ok, dsrsm: dsrsm, events_root: events_root, orders_root: orders_root}
    end

    test "a range command routed by the wrong topic is rejected", %{dsrsm: dsrsm, orders_root: orders_root} do
      # Routed by "events" but targeting orders' range. Without the guard this would split orders' range.
      assert {^dsrsm, {:error, :range_topic_mismatch}} =
               DSRSM.command(dsrsm, "events", {:split_range, orders_root})

      # And orders' range is untouched: still the single active root, not split.
      assert [%{id: ^orders_root, state: :active}] = DSRSM.active_ranges_of_topic(dsrsm, "orders")
    end

    test "a merge routed by the wrong topic is rejected", %{
      dsrsm: dsrsm,
      events_root: events_root,
      orders_root: orders_root
    } do
      assert {^dsrsm, {:error, :range_topic_mismatch}} =
               DSRSM.command(dsrsm, "events", {:merge_ranges, orders_root, events_root})
    end

    test "a merge is rejected when only the second range belongs to another topic", %{
      dsrsm: dsrsm,
      events_root: events_root,
      orders_root: orders_root
    } do
      # Routed by "events", first id is events' range (matches), second is orders'. Both ids must belong to
      # the routed topic; checking only the first would let this merge onto orders' range.
      assert {^dsrsm, {:error, :range_topic_mismatch}} =
               DSRSM.command(dsrsm, "events", {:merge_ranges, events_root, orders_root})
    end

    test "a segment command routed by the wrong topic is rejected", %{dsrsm: dsrsm, orders_root: orders_root} do
      # Production segment ids are {range_id, seq}; this one belongs to orders. Seal it while routed by
      # "events" and the guard reads the topic out of the id and rejects.
      seg_id = {orders_root, 0}
      {dsrsm, :ok} = DSRSM.command(dsrsm, "orders", {:register_segment, orders_root, seg_id, [:b1], 0})

      assert {^dsrsm, {:error, :range_topic_mismatch}} =
               DSRSM.command(dsrsm, "events", {:seal_segment, seg_id, 1, 10, 0})
    end

    test "a registration whose segment id names another topic's range is rejected", %{
      dsrsm: dsrsm,
      events_root: events_root,
      orders_root: orders_root
    } do
      # Routed by "events" into events' range, but the segment id is orders'. The range alone matches, so
      # only the segment id's routing topic catches it; registered, it would sit where the owner of its
      # routing topic (the vnode the orphan sweep asks) is not.
      assert {^dsrsm, {:error, :range_topic_mismatch}} =
               DSRSM.command(dsrsm, "events", {:register_segment, events_root, {orders_root, 0}, [:b1], 0})

      assert {_dsrsm, :ok} =
               DSRSM.command(dsrsm, "events", {:register_segment, events_root, {events_root, 0}, [:b1], 0})
    end

    test "the matching pair still succeeds", %{dsrsm: dsrsm, orders_root: orders_root} do
      assert {_dsrsm, {:ok, _left, _right}} =
               DSRSM.command(dsrsm, "orders", {:split_range, orders_root})
    end
  end

  # Whether `topic` exists in the given vnode's metadata shard.
  describe "changes/2" do
    property "applied to the old vnodes gives the new ones, whatever happened in between" do
      entries = StreamData.list_of({StreamData.integer(1..4), StreamData.integer(1..3)}, max_length: 6)
      field = StreamData.map(entries, &Map.new/1)

      metadata =
        StreamData.map({field, field, StreamData.integer(0..2)}, fn {topics, segments, floor} ->
          %Metadata{topics: topics, segments: segments, range_seq_floor: floor}
        end)

      vnodes =
        {StreamData.member_of([:a, :b, :c]), metadata}
        |> StreamData.list_of(max_length: 4)
        |> StreamData.map(&Map.new/1)

      check all(old <- vnodes, new <- vnodes) do
        changes = DSRSM.changes(old, new)
        assert DSRSM.apply_changes(old, changes) == new
        assert is_nil(changes) == (old == new)
      end
    end

    test "carries the entries that changed and not the ones that did not" do
      old = %{a: %Metadata{segments: Map.new(1..100, &{&1, :sealed}), range_seq_floor: 1}, b: %Metadata{}}
      new = %{a: %{old.a | segments: old.a.segments |> Map.delete(7) |> Map.merge(%{8 => :lost, 101 => :active})}}

      assert DSRSM.changes(old, new) ==
               %{dropped: [:b], changed: %{a: %{segments: {:entries, %{8 => :lost, 101 => :active}, [7]}}}}
    end
  end

  defp topic_in_vnode?(dsrsm, vnode_id, topic) do
    metadata = Map.fetch!(dsrsm.vnodes, vnode_id)
    Malachi.Metadata.get_topic(metadata, topic) != nil
  end

  # The vnode id whose shard actually holds `topic`'s metadata.
  defp home_of(dsrsm, topic) do
    Enum.find_value(dsrsm.vnodes, fn {id, metadata} ->
      if Malachi.Metadata.get_topic(metadata, topic), do: id
    end)
  end

  # What a vnode split does to a topic, seen from a node that still has the ring before it: `:v0` held "moved", ceded
  # its part of the ring, and answers without it.
  defp split_away do
    previous = with_vnodes(v0: 0)
    {previous, {:ok, _root}} = DSRSM.command(previous, "moved", {:create_topic, "moved", 4})
    {previous, {:ok, 1}} = DSRSM.command(previous, "moved", {:open_group, "g", "moved"})
    {previous, {:ok, _root}} = DSRSM.command(previous, "deleted", {:create_topic, "deleted", 4})
    at = :erlang.phash2("moved", 16)
    arc = {at - 1, at, 16}
    fresh = with_vnodes(v0: 0)
    {fresh, {:ok, _root}} = DSRSM.command(fresh, "created", {:create_topic, "created", 4})
    {previous, %{fresh | ceded: %{v0: [arc]}}}
  end

  defp routed_to(dsrsm, topic) do
    {:ok, vnode} = DSRSM.vnode_for(dsrsm, topic)
    vnode
  end

  describe "retain_ceded/2" do
    test "keeps a topic a split took, whole, until this ring is replaced" do
      {previous, fresh} = split_away()
      kept = DSRSM.retain_ceded(fresh, previous)

      assert Malachi.Metadata.export_topic(kept.vnodes.v0, "moved") ==
               Malachi.Metadata.export_topic(previous.vnodes.v0, "moved")

      assert DSRSM.get_topic(kept, "created").name == "created"
      # the arcs decide what the log takes, never what a cache does
      assert kept.ceded == %{} and kept.vnodes.v0.ceded_arcs == []
    end

    test "a topic outside the ceded arc that the vnode no longer has was deleted, and goes" do
      refute :erlang.phash2("deleted", 16) == :erlang.phash2("moved", 16)
      {previous, fresh} = split_away()
      assert DSRSM.retain_ceded(fresh, previous) |> DSRSM.get_topic("deleted") == nil
    end

    test "what the vnode still holds of the arc is taken as it was read" do
      {previous, fresh} = split_away()
      {fresh, {:ok, _root}} = DSRSM.command(fresh, "moved", {:create_topic, "moved", 2})
      assert DSRSM.retain_ceded(fresh, previous) == %{fresh | ceded: %{}}
    end

    test "a topic the ring already routes elsewhere is not kept where it was" do
      {previous, fresh} = split_away()
      at = :erlang.phash2("moved", 16)
      {:ok, ring} = HashRing.add_vnode(fresh.ring, :v1, at)
      fresh = %{fresh | ring: ring, vnodes: Map.put(fresh.vnodes, :v1, Malachi.Metadata.new())}
      # the ring sends "moved" to the vnode the split created
      assert routed_to(fresh, "moved") != :v0
      assert DSRSM.retain_ceded(fresh, previous).vnodes == fresh.vnodes
    end

    test "nothing ceded, or a vnode never read before, changes nothing" do
      {previous, fresh} = split_away()
      assert DSRSM.retain_ceded(%{fresh | ceded: %{}}, previous) == %{fresh | ceded: %{}}
      assert DSRSM.retain_ceded(fresh, %{previous | vnodes: %{}}) == %{fresh | ceded: %{}}
    end
  end

  describe "adopt_ring/2" do
    setup do
      cache = with_vnodes(v0: 0)
      names = for index <- 0..15, do: "topic-#{index}"

      cache =
        Enum.reduce(names, cache, fn name, cache ->
          elem(DSRSM.command(cache, name, {:create_topic, name, 4}), 0)
        end)

      {:ok, ring} = HashRing.add_vnode(cache.ring, :v1, 8)
      %{cache: cache, ring: ring, names: names}
    end

    test "every topic is found where the new ring routes it, and only there", ctx do
      adopted = DSRSM.adopt_ring(ctx.cache, ctx.ring)

      for name <- ctx.names do
        home = routed_to(adopted, name)
        assert DSRSM.get_topic(adopted, name) == DSRSM.get_topic(ctx.cache, name)
        for {vnode, metadata} <- adopted.vnodes, do: assert(is_map_key(metadata.topics, name) == (vnode == home))
      end

      assert Enum.sort(Map.keys(adopted.vnodes)) == [:v0, :v1]
      assert map_size(adopted.vnodes.v1.topics) > 0 and map_size(adopted.vnodes.v0.topics) > 0
    end

    test "what the cache already read of the new owner wins over what it held of the old one", ctx do
      name = Enum.find(ctx.names, &(routed_to(%{ctx.cache | ring: ctx.ring}, &1) == :v1))
      {newer, {:ok, _root}} = Malachi.Metadata.apply(Malachi.Metadata.new(), {:create_topic, name, 2})
      cache = %{ctx.cache | vnodes: Map.put(ctx.cache.vnodes, :v1, newer)}

      adopted = DSRSM.adopt_ring(cache, ctx.ring)
      assert DSRSM.get_topic(adopted, name) == newer.topics[name]
      refute is_map_key(adopted.vnodes.v0.topics, name)
    end

    test "the topics of a vnode that left the ring go to the one that took its place", ctx do
      {:ok, ring} = HashRing.add_vnode(HashRing.new(ring_bits: 4), :v2, 0)
      adopted = DSRSM.adopt_ring(ctx.cache, ring)
      assert Map.keys(adopted.vnodes) == [:v2]
      assert adopted.vnodes.v2.topics == ctx.cache.vnodes.v0.topics
    end
  end
end
