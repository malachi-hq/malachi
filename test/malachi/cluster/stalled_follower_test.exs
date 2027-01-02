defmodule Malachi.Cluster.StalledFollowerTest do
  use ExUnit.Case, async: true

  alias Malachi.Cluster.StalledFollower
  alias Malachi.Metadata

  # One topic per replica set, each with an active segment that starts at `start`.
  defp metadata(sets, start \\ 0) do
    Enum.reduce(Enum.with_index(sets), {Metadata.new(), []}, fn {set, index}, {metadata, ids} ->
      {metadata, {:ok, root}} = Metadata.apply(metadata, {:create_topic, "t#{index}", 1})
      {metadata, :ok} = Metadata.apply(metadata, {:register_segment, root, {root, 0}, set, start})
      {metadata, ids ++ [{root, 0}]}
    end)
  end

  describe "candidates/2" do
    test "the primary and its live followers, of active segments that have both" do
      {metadata, [whole, short, _dead_primary, _alone, _single]} =
        metadata([[:a, :b, :c], [:a, :b, :gone], [:gone, :a], [:a, :gone], [:a]])

      assert Map.new(StalledFollower.candidates(metadata, [:a, :b, :c]), fn {r, ids} -> {r, Enum.sort(ids)} end) ==
               %{a: [whole, short], b: [whole, short], c: [whole]}
    end

    test "a sealed segment is not asked about" do
      {metadata, [id]} = metadata([[:a, :b]])
      {metadata, :ok} = Metadata.apply(metadata, {:seal_segment, id, 1, 1, 0})
      assert StalledFollower.candidates(metadata, [:a, :b]) == %{}
    end
  end

  describe "plan/3" do
    setup do
      {metadata, [id]} = metadata([[:a, :b, :c]], 10)
      %{metadata: metadata, id: id}
    end

    defp plan(ctx, answers, previous \\ %{}) do
      ends = Map.new(answers, fn {replica, copy_end} -> {{ctx.id, replica}, copy_end} end)
      {work, behind} = StalledFollower.plan(ctx.metadata, ends, previous)
      {for({replica, %{id: id}} <- work, id == ctx.id, do: replica), behind}
    end

    test "a follower behind at the same place on two passes is asked, and not on the first", ctx do
      assert {[], behind} = plan(ctx, a: 15, b: 15, c: 12)
      assert behind == %{{ctx.id, :c} => 12}
      # the primary moving on does not matter: no push brought this copy any further
      assert {[:c], ^behind} = plan(ctx, [a: 18, b: 18, c: 12], behind)
    end

    test "a follower that moved since is being brought up to date by the writes", ctx do
      assert {[], behind} = plan(ctx, [a: 20, b: 20, c: 17], %{{ctx.id, :c} => 12})
      assert behind == %{{ctx.id, :c} => 17}
    end

    test "a copy its server has not opened counts as behind", ctx do
      assert {[], behind} = plan(ctx, a: 15, b: :unopened, c: :unopened)
      assert {[:b, :c], ^behind} = plan(ctx, [a: 15, b: :unopened, c: :unopened], behind)
    end

    test "nothing is concluded without the primary's end, nor of a primary that holds nothing", ctx do
      for primary <- [:unopened, :fenced, :failed, 10], do: assert({[], %{}} == plan(ctx, a: primary, b: :unopened))
      assert {[], %{}} == plan(ctx, b: 12)
    end

    test "a copy that is level, ahead, fenced or failed is left alone", ctx do
      for copy_end <- [15, 16, :fenced, :failed], do: assert({[], %{}} == plan(ctx, a: 15, b: copy_end))
    end

    test "a segment that was sealed, or a replica that left it, since it was asked about is dropped", ctx do
      assert StalledFollower.plan(Metadata.new(), %{{ctx.id, :a} => 15, {ctx.id, :b} => 12}, %{}) == {[], %{}}
      assert {[], %{}} == plan(ctx, a: 15, d: 12)
    end

    test "one pass asks for a bounded number, and the rest are still behind for the next" do
      {metadata, ids} = metadata(List.duplicate([:a, :b], 70))
      ends = for id <- ids, {replica, copy_end} <- [a: 5, b: 1], into: %{}, do: {{id, replica}, copy_end}
      {[], behind} = StalledFollower.plan(metadata, ends, %{})
      assert {work, ^behind} = StalledFollower.plan(metadata, ends, behind)
      assert length(work) == 64 and map_size(behind) == 70
    end
  end
end
