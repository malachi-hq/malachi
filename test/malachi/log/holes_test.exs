defmodule Malachi.Log.HolesTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.Log.Holes

  # A segment at 100 spanning 50 offsets: 100..149. Lost: 110..112 (read on both sides), and 140..149, the
  # tail whose frames could not be read, counted from its bytes.
  @holes [{110, 3, :exact}, {140, 10, :upper_bound}]

  describe "held/2 and lost_count/1" do
    test "a segment with no holes holds its whole length" do
      assert Holes.held(50, []) == 50
      assert Holes.lost_count([]) == 0
    end

    test "the holes are taken out of the length" do
      assert Holes.lost_count(@holes) == 13
      assert Holes.held(50, @holes) == 37
    end
  end

  describe "next_readable/2" do
    test "an offset no hole covers is readable" do
      assert Holes.next_readable(100, @holes) == 100
      assert Holes.next_readable(109, @holes) == 109
      assert Holes.next_readable(113, @holes) == 113
      assert Holes.next_readable(5, []) == 5
    end

    test "an offset inside a hole moves past it, from its first offset and from its last" do
      assert Holes.next_readable(110, @holes) == 113
      assert Holes.next_readable(112, @holes) == 113
    end

    test "a hole that runs to the end of the segment moves to the segment's end" do
      assert Holes.next_readable(140, @holes) == 150
      assert Holes.next_readable(149, @holes) == 150
    end
  end

  describe "lost_between/3 and upper_bound_between?/3" do
    test "counts only the part of each hole inside the range" do
      assert Holes.lost_between(100, 150, @holes) == 13
      assert Holes.lost_between(111, 145, @holes) == 2 + 5
      assert Holes.lost_between(113, 140, @holes) == 0
      assert Holes.lost_between(100, 110, @holes) == 0
    end

    test "an empty or inverted range loses nothing" do
      assert Holes.lost_between(120, 120, @holes) == 0
      assert Holes.lost_between(145, 111, @holes) == 0
    end

    test "says whether a ceiling is among the holes the range touches" do
      assert Holes.upper_bound_between?(100, 150, @holes)
      assert Holes.upper_bound_between?(149, 150, @holes)
      refute Holes.upper_bound_between?(100, 140, @holes)
      refute Holes.upper_bound_between?(100, 150, [{110, 3, :exact}])
    end
  end

  describe "coalesce/2" do
    test "a list within the limit comes back unchanged" do
      assert Holes.coalesce(@holes, 2) == {@holes, 0}
      assert Holes.coalesce([]) == {[], 0}
    end

    test "joins the closest neighbours and counts the readable offsets between them" do
      holes = [{0, 1, :exact}, {10, 1, :exact}, {12, 1, :exact}, {30, 1, :exact}]

      assert Holes.coalesce(holes, 3) == {[{0, 1, :exact}, {10, 3, :exact}, {30, 1, :exact}], 1}
    end

    test "a tie goes to the earliest pair, the same on every node" do
      holes = [{0, 1, :exact}, {3, 1, :exact}, {6, 1, :exact}]

      assert Holes.coalesce(holes, 2) == {[{0, 4, :exact}, {6, 1, :exact}], 2}
    end

    test "a join with a ceiling is a ceiling" do
      assert Holes.coalesce([{0, 1, :exact}, {5, 3, :upper_bound}], 1) == {[{0, 8, :upper_bound}], 4}
      assert Holes.coalesce([{0, 1, :upper_bound}, {5, 3, :exact}], 1) == {[{0, 8, :upper_bound}], 4}
    end

    test "keeps joining until the list fits, by default within max/0" do
      holes = for i <- 0..(Holes.max() + 9), do: {i * 3, 1, :exact}

      {coalesced, hidden} = Holes.coalesce(holes)

      assert length(coalesced) == Holes.max()
      assert hidden == 10 * 2
    end

    test "never joins two holes across a barrier, even where their gap is the smallest" do
      holes = [{0, 1, :exact}, {2, 1, :exact}, {10, 1, :exact}]

      # The gap after the first hole is where a file starts, at either end of it or inside.
      for barrier <- [1, 2] do
        assert Holes.coalesce(holes, 2, [barrier]) == {[{0, 1, :exact}, {2, 9, :exact}], 7}
      end

      # A barrier inside a hole splits no gap.
      assert Holes.coalesce(holes, 2, [0, 11]) == {[{0, 3, :exact}, {10, 1, :exact}], 1}
    end

    test "answers more than the limit when every pair left is split by a barrier" do
      holes = [{0, 1, :exact}, {2, 1, :exact}, {4, 1, :exact}]

      assert Holes.coalesce(holes, 1, [2, 4]) == {holes, 0}
      assert Holes.coalesce(holes, 1, [4]) == {[{0, 3, :exact}, {4, 1, :exact}], 1}
    end
  end

  describe "join_touching/1" do
    test "writes two stretches that touch as one, a ceiling when either part was" do
      assert Holes.join_touching([{2, 2, :exact}, {4, 3, :exact}]) == [{2, 5, :exact}]
      assert Holes.join_touching([{2, 2, :exact}, {4, 3, :upper_bound}]) == [{2, 5, :upper_bound}]
      assert Holes.join_touching([{2, 2, :exact}, {4, 1, :exact}, {5, 1, :exact}]) == [{2, 4, :exact}]
    end

    test "leaves stretches apart as they are" do
      assert Holes.join_touching(@holes) == @holes
      assert Holes.join_touching([]) == []
    end
  end

  describe "valid?/3" do
    test "accepts sorted holes apart from each other, inside the segment" do
      assert Holes.valid?(@holes, 100, 50)
      assert Holes.valid?([{100, 50, :upper_bound}], 100, 50)
    end

    test "refuses an empty list and one longer than max/0" do
      refute Holes.valid?([], 100, 50)
      refute Holes.valid?(for(i <- 0..Holes.max(), do: {i * 2, 1, :exact}), 0, 1_000)
      assert Holes.valid?(for(i <- 0..(Holes.max() - 1), do: {i * 2, 1, :exact}), 0, 1_000)
    end

    test "refuses a hole outside the segment, on either side" do
      refute Holes.valid?([{99, 2, :exact}], 100, 50)
      refute Holes.valid?([{149, 2, :exact}], 100, 50)
    end

    test "refuses holes out of order, overlapping or touching" do
      refute Holes.valid?([{140, 10, :upper_bound}, {110, 3, :exact}], 100, 50)
      refute Holes.valid?([{110, 3, :exact}, {112, 3, :exact}], 100, 50)
      refute Holes.valid?([{110, 3, :exact}, {113, 3, :exact}], 100, 50)
    end

    test "refuses a malformed hole or list" do
      refute Holes.valid?([{110, 0, :exact}], 100, 50)
      refute Holes.valid?([{110, -1, :exact}], 100, 50)
      refute Holes.valid?([{110, 3, :maybe}], 100, 50)
      refute Holes.valid?([{110.0, 3, :exact}], 100, 50)
      refute Holes.valid?([{110, 3}], 100, 50)
      refute Holes.valid?(:none, 100, 50)
    end
  end

  # A segment at `start` spanning `length` offsets, with holes that a seal could declare in it.
  defp segment_with_holes do
    gen all(
          start <- integer(0..1_000),
          gaps <- list_of(tuple({integer(1..20), integer(1..20), member_of([:exact, :upper_bound])}), max_length: 90),
          lead <- integer(0..5),
          trail <- integer(0..5)
        ) do
      {holes, next} =
        Enum.map_reduce(gaps, start + lead, fn {gap, count, bound}, at -> {{at, count, bound}, at + count + gap} end)

      {start, next - start + trail, holes}
    end
  end

  defp lost_offsets(holes),
    do: MapSet.new(for {from, count, _} <- holes, offset <- from..(from + count - 1), do: offset)

  property "the counts agree with the lost offsets themselves" do
    check all({start, length, holes} <- segment_with_holes()) do
      lost = lost_offsets(holes)

      assert Holes.lost_count(holes) == MapSet.size(lost)
      assert Holes.held(length, holes) == length - MapSet.size(lost)
      assert Holes.lost_between(start, start + length, holes) == MapSet.size(lost)
    end
  end

  property "next_readable lands on a readable offset and skips only lost ones" do
    check all({start, length, holes} <- segment_with_holes(), offset <- integer(start..(start + length))) do
      lost = lost_offsets(holes)
      next = Holes.next_readable(offset, holes)

      refute MapSet.member?(lost, next)
      assert next >= offset
      assert Enum.all?(offset..(next - 1)//1, &MapSet.member?(lost, &1))
    end
  end

  property "coalesce never shrinks a hole, respects its limit and counts what it hides" do
    check all({start, length, holes} <- segment_with_holes(), limit <- integer(1..10)) do
      {coalesced, hidden} = Holes.coalesce(holes, limit)

      assert length(coalesced) <= limit
      assert MapSet.subset?(lost_offsets(holes), lost_offsets(coalesced))
      assert hidden == Holes.lost_count(coalesced) - Holes.lost_count(holes)
      if holes != [], do: assert(Holes.valid?(Enum.take(coalesced, Holes.max()), start, length))

      # A ceiling anywhere in a join keeps the joined hole a ceiling.
      for {from, count, :upper_bound} <- holes do
        assert Holes.upper_bound_between?(from, from + count, coalesced)
      end
    end
  end

  property "coalesce across barriers never joins over one, and stops short of its limit only when it must" do
    check all(
            {_start, _length, holes} <- segment_with_holes(),
            limit <- integer(1..10),
            barriers <- list_of(integer(0..2_000), max_length: 4)
          ) do
      {coalesced, hidden} = Holes.coalesce(holes, limit, barriers)

      assert MapSet.subset?(lost_offsets(holes), lost_offsets(coalesced))
      assert hidden == Holes.lost_count(coalesced) - Holes.lost_count(holes)

      for {from, count, _bound} <- coalesced,
          joined = Enum.filter(holes, &inside?(&1, from, count)),
          length(joined) > 1,
          [{a, a_count, _}, {b, _, _}] <- Enum.chunk_every(joined, 2, 1, :discard) do
        refute Enum.any?(barriers, &(&1 >= a + a_count and &1 <= b))
      end

      if length(coalesced) > limit do
        for [{a, a_count, _}, {b, _, _}] <- Enum.chunk_every(coalesced, 2, 1, :discard) do
          assert Enum.any?(barriers, &(&1 >= a + a_count and &1 <= b))
        end
      end
    end
  end

  defp inside?({from, count, _bound}, start, length), do: from >= start and from + count <= start + length

  property "a list built the way a seal builds it is valid while it fits" do
    check all({start, length, holes} <- segment_with_holes()) do
      assert Holes.valid?(holes, start, length) == (holes != [] and length(holes) <= Holes.max())
    end
  end
end
