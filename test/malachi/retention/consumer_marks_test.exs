defmodule Malachi.Retention.ConsumerMarksTest do
  use ExUnit.Case, async: true

  alias Malachi.Metadata
  alias Malachi.Retention.ConsumerMarks

  doctest ConsumerMarks

  @root {"t", 0}
  @left {"t", 1}
  @right {"t", 2}

  defp range(id, parents, extra \\ %{}), do: Map.merge(%{id: id, parents: parents}, extra)

  defp sealed(start, length, bytes), do: %{state: :sealed, start_offset: start, length: length, stored_bytes: bytes}

  # A root of 10 offsets in two segments, split into two children; only the left one sealed anything.
  defp split(root_extra \\ %{}) do
    ConsumerMarks.view(
      [range(@root, [], root_extra), range(@left, [@root]), range(@right, [@root])],
      %{@root => [sealed(0, 4, 40), sealed(4, 6, 60)], @left => [sealed(0, 5, 50)]}
    )
  end

  defp marks(view, commits, scope \\ :lineage), do: ConsumerMarks.marks(view, commits, scope)
  defp unread(view, commits, scope), do: ConsumerMarks.unread(view, marks(view, commits, scope))

  describe "marks/3" do
    test "an ancestor's mark is the least any reader has read of it" do
      assert marks(split(), %{@left => {0, 7}, @right => {0, 3}}) == %{@root => 3, @left => 0, @right => 0}
      assert marks(split(), %{@left => {1, 2}, @right => {0, 3}}) == %{@root => 3, @left => 2, @right => 0}
      assert marks(split(), %{@left => {1, 2}, @right => {1, 0}}) == %{@root => 10, @left => 2, @right => 0}
    end

    test "a child without a commit needs the whole history to lose nothing, and is behind on its own records" do
      commits = %{@left => {1, 5}}
      assert marks(split(), commits, :lineage) == %{@root => 0, @left => 5, @right => 0}
      assert marks(split(), commits, :own) == %{@root => 10, @left => 5, @right => 0}
      # a group that committed nowhere is behind by everything
      assert marks(split(), %{}, :own) == %{@root => 0, @left => 0, @right => 0}
    end

    test "until it commits in a child, a group is behind from where it stopped in the range that split" do
      assert marks(split(), %{@root => {0, 3}}, :own) == %{@root => 3, @left => 0, @right => 0}
      assert marks(split(), %{@root => {0, 10}}, :own) == %{@root => 10, @left => 0, @right => 0}
      # past a child's commit the one left in the root says nothing
      assert marks(split(), %{@root => {0, 3}, @left => {1, 0}}, :own) == %{@root => 10, @left => 0, @right => 0}
      assert marks(split(), %{@root => {0, 3}}, :lineage) == %{@root => 0, @left => 0, @right => 0}
    end

    test "a child that split again before anybody committed in it is still behind by its own records" do
      grandchild = {"t", 3}
      ranges = [range(@root, []), range(@left, [@root]), range(grandchild, [@root, @left])]
      view = ConsumerMarks.view(ranges, %{@root => [sealed(0, 10, 10)], @left => [sealed(0, 5, 5)]})

      assert marks(view, %{@root => {0, 10}}, :own) == %{@root => 10, @left => 0, grandchild => 0}
      assert ConsumerMarks.total_bytes(unread(view, %{@root => {0, 10}}, :own)) == 5
      assert unread(view, %{@left => {1, 5}}, :own) == %{}
    end

    test "a range that never split counts whole in both scopes while nobody committed" do
      view = ConsumerMarks.view([range(@root, [])], %{@root => [sealed(0, 4, 40)]})
      assert marks(view, %{}, :lineage) == %{@root => 0}
      assert marks(view, %{}, :own) == %{@root => 0}
    end

    test "a commit at the start, past the lineage, or in a range that was since split reads as nothing read" do
      assert marks(split(), %{@left => :start, @right => {1, 0}}) == %{@root => 0, @left => 0, @right => 0}
      assert marks(split(), %{@left => {2, 99}, @right => {1, 0}}) == %{@root => 0, @left => 0, @right => 0}
      assert marks(split(), %{@root => {0, 10}}) == marks(split(), %{})
    end

    test "a merge reads both parents, in order" do
      merged = {"t", 3}

      view =
        ConsumerMarks.view(
          [range(@root, []), range(@left, [@root]), range(@right, [@root]), range(merged, [@root, @left, @right])],
          %{@root => [sealed(0, 10, 10)], @left => [sealed(0, 5, 5)], @right => [sealed(0, 8, 8)]}
        )

      assert marks(view, %{merged => {2, 3}}) == %{@root => 10, @left => 5, @right => 3, merged => 0}
      assert marks(view, %{merged => {1, 2}}) == %{@root => 10, @left => 2, @right => 0, merged => 0}

      # idle since the merge: behind by what it had left in each parent
      assert unread(view, %{@left => {1, 5}, @right => {1, 8}}, :own) == %{}
      assert ConsumerMarks.total_bytes(unread(view, %{@left => {1, 5}, @right => {1, 2}}, :own)) == 6
      assert ConsumerMarks.total_bytes(unread(view, %{@left => {1, 5}}, :own)) == 8
    end

    test "a source some reader is past and that has nothing sealed left is nobody's need" do
      view = ConsumerMarks.view([range(@root, []), range(@left, [@root])], %{})
      assert marks(view, %{@left => {1, 2}}) == %{@left => 2}
    end
  end

  describe "unread/2" do
    test "only the segments with something unread, a partial one in proportion and rounded up" do
      assert unread(split(), %{@left => {1, 5}, @right => {0, 7}}, :lineage) == %{@root => [{sealed(4, 6, 60), 30}]}

      view = ConsumerMarks.view([range(@root, [])], %{@root => [sealed(0, 3, 10)]})
      assert unread(view, %{@root => {0, 1}}, :lineage) == %{@root => [{sealed(0, 3, 10), 7}]}
    end

    test "what lies below the logical start is nobody's to read" do
      purged = split(%{logical_start: 7})
      commits = %{@left => {1, 5}, @right => {0, 0}}
      assert unread(purged, commits, :lineage) == %{@root => [{sealed(4, 6, 60), 30}]}
      assert unread(split(%{logical_start: 10}), commits, :lineage) == %{}
    end

    test "a commit past the end leaves nothing unread, and an empty segment never holds anything" do
      view = ConsumerMarks.view([range(@root, [])], %{@root => [sealed(0, 4, 40), sealed(4, 0, 0)]})
      assert unread(view, %{@root => {0, 1_000}}, :lineage) == %{}
      assert unread(view, %{@root => {0, 4}}, :lineage) == %{}
    end

    test "a hole between segments holds nobody back" do
      # offsets 4 to 8 expired or were never sealed; a cursor inside the hole has read the first segment
      view = ConsumerMarks.view([range(@root, [])], %{@root => [sealed(0, 4, 40), sealed(8, 2, 20)]})
      assert unread(view, %{@root => {0, 6}}, :lineage) == %{@root => [{sealed(8, 2, 20), 20}]}
    end

    test "an uncommitted child after a split adds nothing for a group that had read everything" do
      assert unread(split(), %{@left => {1, 5}}, :own) == %{}
      assert ConsumerMarks.total_bytes(unread(split(), %{@left => {1, 5}}, :lineage)) == 100
    end
  end

  # The control plane prunes what a group committed in a range that split or merged at its next commit on any
  # range of the topic, so these go through it instead of naming the commits.
  describe "a group that commits elsewhere after a range split or merged" do
    defp apply!(state, command) do
      {state, reply} = Metadata.apply(state, command, 1)
      refute match?({:error, _}, reply)
      {state, reply}
    end

    defp seal(state, range_id, length) do
      {state, _} = apply!(state, {:register_segment, range_id, {range_id, 0}, [:b1], 0})
      {state, _} = apply!(state, {:seal_segment, {range_id, 0}, length, length, 1})
      state
    end

    defp commit(state, range_id, position) do
      {state, :ok} = apply!(state, {:commit_offset, "g", "t", %{range_id => position}, Bitwise.bsl(1, 32)})
      state
    end

    defp topic do
      {state, {:ok, root}} = apply!(Metadata.new(), {:create_topic, "t", 4})
      {state, {:ok, 1}} = apply!(state, {:open_group, "g", "t"})
      {seal(state, root, 10), root}
    end

    defp behind(state) do
      ranges = Metadata.ranges_of_topic(state, "t")
      view = ConsumerMarks.view(ranges, Map.new(ranges, &{&1.id, Metadata.segments_of_range(state, &1.id)}))
      view |> unread(Metadata.last_positions(state, "g", "t"), :own) |> ConsumerMarks.total_bytes()
    end

    # a root split in two, its left child read to `left_at` of 5, then split as well
    defp left_split(left_at) do
      {state, root} = topic()
      {state, {:ok, left, right}} = apply!(state, {:split_range, root})
      state = state |> seal(left, 5) |> commit(left, {1, left_at}) |> commit(right, {1, 0})
      {state, {:ok, grandchild, _other}} = apply!(state, {:split_range, left})
      %{state: state, left: left, right: right, grandchild: grandchild}
    end

    test "is as far behind as it was, whether it had read everything or not" do
      for {left_at, left_over} <- [{5, 0}, {3, 2}] do
        %{state: state, left: left, right: right} = left_split(left_at)
        assert behind(state) == left_over

        state = commit(state, right, {1, 0})
        refute is_map_key(Metadata.committed_offsets(state, "g", "t"), left)
        assert behind(state) == left_over
        assert behind(commit(state, right, {1, 0})) == left_over
      end
    end

    test "is measured by its commit in the child from then on, and nothing of the old position is kept" do
      %{state: state, left: left, right: right, grandchild: grandchild} = left_split(3)
      state = commit(state, right, {1, 0})
      assert Metadata.last_positions(state, "g", "t") == %{left => {1, 3}, right => {1, 0}}

      state = commit(state, grandchild, {1, 4})
      assert Metadata.last_positions(state, "g", "t") == %{right => {1, 0}, grandchild => {1, 4}}
      refute is_map_key(Metadata.group_fence(state, "g", "t"), :left_at)
      assert behind(state) == 1
    end

    test "counts a late commit on the range that split itself" do
      {state, root} = topic()
      {state, {:ok, left, _right}} = apply!(commit(state, root, {0, 4}), {:split_range, root})

      state = commit(state, root, {0, 10})
      assert Metadata.committed_offsets(state, "g", "t") == %{}
      assert behind(state) == 0

      # one that comes after the group moved on to a child says nothing anymore
      state = state |> commit(left, {0, 10}) |> commit(root, {0, 4})
      assert Metadata.last_positions(state, "g", "t") == %{left => {0, 10}}
    end

    test "keeps a position per branch when two ranges it read merged" do
      {state, root} = topic()
      {state, {:ok, left, right}} = apply!(state, {:split_range, root})
      {state, {:ok, a, b}} = apply!(state, {:split_range, left})
      state = state |> seal(a, 3) |> seal(b, 3) |> commit(a, {2, 3}) |> commit(b, {2, 1}) |> commit(right, {1, 0})
      {state, {:ok, _merged}} = apply!(state, {:merge_ranges, a, b})

      state = commit(state, right, {1, 0})
      assert Metadata.last_positions(state, "g", "t") == %{a => {2, 3}, b => {2, 1}, right => {1, 0}}
      assert behind(state) == 2
    end

    test "keeps no position of a range the topic never had, and goes with the topic" do
      {state, root} = topic()
      state = commit(state, {"t", 99}, {0, 3})
      refute is_map_key(Metadata.group_fence(state, "g", "t"), :left_at)

      {state, {:ok, _left, right}} = apply!(commit(state, root, {0, 4}), {:split_range, root})
      state = commit(state, root, {0, 5})
      assert Metadata.last_positions(state, "g", "t") == %{root => {0, 5}}

      # a vnode split carries it
      {_source, export} = Metadata.extract_topic(state, "t")
      moved = Metadata.insert_topic(Metadata.new(), export)
      assert Metadata.last_positions(moved, "g", "t") == %{root => {0, 5}}
      assert Metadata.last_positions(commit(moved, right, {1, 0}), "g", "t") == %{right => {1, 0}}

      {state, :ok} = apply!(state, {:retire_topic, "t"})
      assert Metadata.last_positions(state, "g", "t") == %{}
    end
  end

  test "total_bytes/1 sums every range" do
    assert ConsumerMarks.total_bytes(unread(split(), %{}, :lineage)) == 150
    assert ConsumerMarks.total_bytes(%{}) == 0
  end
end
