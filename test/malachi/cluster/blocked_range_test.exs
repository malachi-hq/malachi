defmodule Malachi.Cluster.BlockedRangeTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.Broker
  alias Malachi.Cluster.BlockedRange
  alias Malachi.Cluster.Failover
  alias Malachi.Metadata

  doctest Malachi.Cluster.BlockedRange

  @opened 1_800_000_000_000
  # 39 bytes is the smallest record, so a segment of this size issues at most 2000 offsets past any end
  @max_bytes 39_000

  defp metadata(replica_set, opts \\ []) do
    {metadata, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "events", 4})
    id = {root, 0}
    {metadata, :ok} = Metadata.apply(metadata, {:register_segment, root, id, replica_set, 100}, @opened)

    metadata =
      if opts[:sealed], do: elem(Metadata.apply(metadata, {:seal_segment, id, 5, 50, @opened}), 0), else: metadata

    {metadata, Metadata.get_segment(metadata, id)}
  end

  defp blocked(metadata, live, failed \\ []),
    do: BlockedRange.blocked(metadata, MapSet.new(live), MapSet.new(failed))

  defp copy(end_offset, opts \\ []) do
    {:ok,
     %{
       end_offset: end_offset,
       fenced: false,
       floor: opts[:floor] || end_offset,
       started_at: opts[:started_at] || @opened - 3_600_000
     }}
  end

  describe "blocked/3" do
    test "names a segment with fewer copies than the seal quorum, why, and how many are left" do
      {metadata, segment} = metadata([:a, :b, :c])

      assert blocked(metadata, [:a, :b]) == []
      assert [%{segment: ^segment, reason: :below_quorum, available: 1}] = blocked(metadata, [:a])
      assert [%{reason: :primary_dead, available: 1}] = blocked(metadata, [:c])
    end

    test "names a segment with no copy left, which the failover policy has nobody to probe for" do
      {metadata, _segment} = metadata([:a, :b, :c])
      assert Failover.candidates(metadata, [:x]) == []
      assert [%{reason: :primary_dead, available: 0}] = blocked(metadata, [:x])
    end

    test "a failed copy is not available, whatever its broker" do
      {metadata, segment} = metadata([:a, :b, :c])
      assert [%{reason: :copy_failed, available: 1}] = blocked(metadata, [:a, :b], [{segment.id, :a}])
      assert blocked(metadata, [:a, :b, :c], [{segment.id, :a}]) == []
    end

    test "a sealed segment is never blocked, and neither is one with no replica recorded" do
      {metadata, segment} = metadata([:a], sealed: true)
      assert blocked(metadata, []) == []
      refute BlockedRange.blocked?(%{segment | state: :active, replica_set: []}, MapSet.new(), MapSet.new())
    end

    property "is exactly the segments the failover policy cannot seal on the copies left" do
      check all(
              count <- integer(1..5),
              replicas = Enum.map(1..count, &:"r#{&1}"),
              live <- list_of(member_of(replicas), max_length: 5),
              failed <- list_of(member_of(replicas), max_length: 2)
            ) do
        {metadata, segment} = metadata(replicas)
        failed = MapSet.new(failed, &{segment.id, &1})
        left = for r <- Enum.uniq(live), {segment.id, r} not in failed, do: r
        probes = %{segment.id => Map.new(left, &{&1, {100, 0}})}

        sealable? = Failover.plan(metadata, live, probes, @opened, failed) != []
        blocked? = BlockedRange.blocked(metadata, MapSet.new(live), failed) != []

        refute sealable? and blocked?
        assert blocked? == length(left) < Failover.seal_quorum(replicas)
      end
    end
  end

  describe "positions/2" do
    test "keeps the groups that read the range's own records, by range, sorted" do
      {metadata, _segment} = metadata([:a])
      root = {"events", 0}
      {metadata, :ok} = Metadata.apply(metadata, {:commit_offset, "g2", "events", %{root => {0, 120}}})
      {metadata, :ok} = Metadata.apply(metadata, {:commit_offset, "g1", "events", %{root => {0, 110}}})
      {metadata, :ok} = Metadata.apply(metadata, {:commit_offset, "g3", "events", %{root => :start}})

      range = metadata.ranges[root]
      assert BlockedRange.positions(metadata, [range]) == %{root => [{"g1", 110}, {"g2", 120}, {"g3", 0}]}
      assert BlockedRange.positions(metadata, []) == %{}
      # a group still in the range's parent has read none of the range's own records
      assert BlockedRange.positions(metadata, [%{range | parents: [{"events", 9}]}]) == %{}
    end
  end

  describe "assess/5" do
    setup do
      {_metadata, segment} = metadata([:a, :b, :c])
      %{segment: segment}
    end

    test "with no copy there is nothing to accept", %{segment: segment} do
      evidence = %{a: :down, b: :missing, c: :failed}
      assert BlockedRange.assess(segment, evidence, [], @max_bytes) == :no_survivor
    end

    test "a surviving follower: the loss is unknown and every offset the segment could issue is given up", ctx do
      evidence = %{a: :down, b: copy(150), c: :down}
      assert {:ok, assessment} = BlockedRange.assess(ctx.segment, evidence, [{"g", 162}, {"h", 140}], @max_bytes)

      assert assessment == %{
               answered: 1,
               accept: 150,
               lowest: 150,
               acknowledged_loss: :unknown,
               lost_end: 2150,
               records: {12, :gte},
               groups_ahead: [{"g", 162}],
               groups_beyond: []
             }
    end

    test "with no group past the seal the floor of the loss is zero, not a claim that nothing was lost", ctx do
      assert {:ok, %{records: {0, :gte}, acknowledged_loss: :unknown, lost_end: 2150}} =
               BlockedRange.assess(ctx.segment, %{b: copy(150)}, [], @max_bytes)
    end

    test "a group past everything the segment could issue is named, and counts only up to there", ctx do
      assert {:ok, %{records: {2000, :gte}, groups_beyond: [{"forged", 9_000_000}], lost_end: 2150}} =
               BlockedRange.assess(ctx.segment, %{b: copy(150)}, [{"forged", 9_000_000}, {"g", 160}], @max_bytes)
    end

    test "a primary that served the whole segment proves that nothing acknowledged is lost", ctx do
      assert {:ok, assessment} = BlockedRange.assess(ctx.segment, %{a: copy(150, floor: 140)}, [], @max_bytes)
      assert %{acknowledged_loss: :none, records: {0, :eq}, lost_end: 150, accept: 150, lowest: 140} = assessment

      # its producers retried since the operator looked: the offset seen then is still good
      grown = %{a: copy(170, floor: 140)}

      assert {:ok, %{acknowledged_loss: :none, lost_end: 150}} =
               BlockedRange.assess(ctx.segment, grown, [], @max_bytes, 150)
    end

    test "the primary proves nothing when anything contradicts it", ctx do
      cases = [
        restarted: %{a: copy(150, started_at: @opened + 1)},
        within_the_clock_margin: %{a: copy(150, started_at: @opened - 59_999)},
        holds_less_than_it_acknowledged: %{a: copy(150, floor: 160)},
        a_follower_holds_more: %{a: copy(150), b: copy(151)}
      ]

      for {name, evidence} <- cases do
        assert {:ok, %{acknowledged_loss: :unknown}} = BlockedRange.assess(ctx.segment, evidence, [], @max_bytes),
               inspect(name)
      end

      assert {:ok, %{acknowledged_loss: :unknown}} =
               BlockedRange.assess(ctx.segment, %{a: copy(150)}, [{"g", 151}], @max_bytes)

      unregistered = %{ctx.segment | opened_at: nil}
      assert {:ok, %{acknowledged_loss: :unknown}} = BlockedRange.assess(unregistered, %{a: copy(150)}, [], @max_bytes)

      # an offset below what the primary acknowledged is no longer covered by its proof
      assert {:ok, %{acknowledged_loss: :unknown}} =
               BlockedRange.assess(ctx.segment, %{a: copy(150, floor: 140)}, [], @max_bytes, 139)
    end

    test "with an unknown loss, what a primary grew by may go but never what a follower holds", ctx do
      restarted = &copy(&1, floor: &2, started_at: @opened + 1)

      assert {:ok, %{accept: 170, lowest: 140}} =
               BlockedRange.assess(ctx.segment, %{a: restarted.(170, 140)}, [], @max_bytes)

      assert {:ok, %{accept: 170, lowest: 155}} =
               BlockedRange.assess(ctx.segment, %{a: restarted.(170, 140), b: copy(155)}, [], @max_bytes)

      # a floor past every end leaves the furthest end as the only choice
      assert {:ok, %{accept: 150, lowest: 150}} =
               BlockedRange.assess(ctx.segment, %{a: restarted.(150, 160)}, [], @max_bytes)
    end

    test "a single replica keeps no commit progress, so none of its records may go" do
      {_metadata, segment} = metadata([:a])
      assert {:ok, %{lowest: 150}} = BlockedRange.assess(segment, %{a: copy(150, floor: 100)}, [], @max_bytes)
    end
  end

  property "with an unknown loss the next segment starts past the seal and past every group not named beyond" do
    check all(
            seen <- integer(100..10_000),
            max_bytes <- integer(1..1_000_000),
            offsets <- list_of(integer(0..200_000), max_length: 5)
          ) do
      {_metadata, segment} = metadata([:a, :b, :c])
      positions = offsets |> Enum.with_index() |> Enum.map(fn {offset, i} -> {"g#{i}", offset} end)
      {:ok, assessment} = BlockedRange.assess(segment, %{b: copy(seen)}, positions, max_bytes)

      assert assessment.lost_end > seen
      beyond = Enum.map(assessment.groups_beyond, &elem(&1, 0))
      for {group, offset} <- positions, group not in beyond, do: assert(offset <= assessment.lost_end)
      assert elem(assessment.records, 0) in 0..(assessment.lost_end - seen)
    end
  end

  test "the roll size is the configured one, or the broker's default" do
    assert BlockedRange.segment_max_bytes() ==
             (Application.get_env(:malachi, :segment_max_bytes) || Broker.default_segment_max_bytes())
  end
end
