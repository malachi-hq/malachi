defmodule Malachi.RangeHistoryTest do
  use ExUnit.Case, async: true

  alias Malachi.RangeHistory

  doctest RangeHistory

  @root {"t", 0}
  @left {"t", 1}
  @right {"t", 2}
  @merged {"t", 3}

  defp range(id, parents), do: %{id: id, parents: parents}

  describe "continues?/2" do
    test "holds for every descendant and not for a sibling, a buddy or the range itself" do
      root = range(@root, [])
      left = range(@left, [@root])
      right = range(@right, [@root])
      grandchild = range({"t", 4}, [@root, @left])

      assert RangeHistory.continues?(left, root)
      assert RangeHistory.continues?(grandchild, root)
      assert RangeHistory.continues?(grandchild, left)
      refute RangeHistory.continues?(grandchild, right)
      refute RangeHistory.continues?(left, right)
      refute RangeHistory.continues?(root, root)
      refute RangeHistory.continues?(root, left)
    end
  end

  describe "least_read/3" do
    test "a reader without a position has read nothing, of its ancestors or of itself" do
      assert RangeHistory.least_read([range(@left, [@root])], %{}, %{@root => 10}) == %{@root => 0, @left => 0}
    end

    test "the slowest child bounds the ancestor both read" do
      readers = [range(@left, [@root]), range(@right, [@root])]

      assert RangeHistory.least_read(readers, %{@left => {1, 5}, @right => {0, 2}}, %{@root => 10}) ==
               %{@root => 2, @left => 5, @right => 0}
    end

    test "a merged range reads both buddies after their root" do
      merged = range(@merged, [@root, @left, @right])
      ends = %{@root => 10, @left => 4, @right => 6}

      assert RangeHistory.least_read([merged], %{@merged => {2, 1}}, ends) ==
               %{@root => 10, @left => 4, @right => 1, @merged => 0}
    end

    test "leaves out a source a reader is past and whose end is not known" do
      assert RangeHistory.least_read([range(@left, [@root])], %{@left => {1, 5}}, %{}) == %{@left => 5}
    end

    test "a source nobody is past needs no end" do
      assert RangeHistory.least_read([range(@left, [@root])], %{@left => {0, 5}}, %{}) == %{@root => 5, @left => 0}
    end

    test "no reader reads nothing" do
      assert RangeHistory.least_read([], %{@left => {1, 5}}, %{@root => 10}) == %{}
    end
  end
end
