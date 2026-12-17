defmodule Malachi.Retention.ConsumerMarksTest do
  use ExUnit.Case, async: true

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

  test "total_bytes/1 sums every range" do
    assert ConsumerMarks.total_bytes(unread(split(), %{}, :lineage)) == 150
    assert ConsumerMarks.total_bytes(%{}) == 0
  end
end
