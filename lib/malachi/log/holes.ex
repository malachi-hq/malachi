defmodule Malachi.Log.Holes do
  @moduledoc """
  The stretches of offsets a sealed segment declares lost, and every count that has to step over them.

  A segment with a single copy whose tail rotted is sealed above every offset it ever assigned, and the
  frames it can no longer read are declared lost in the control plane at that seal. From then on the
  segment's `length` spans the readable records AND the lost ones, so the successor starts exactly where
  the segment ends, and `length` is no longer how many records the segment holds. Anything that counts
  records, decides where a read goes next, or checks a copy against the seal asks this module, so the
  arithmetic exists once.

  A hole is `{from, count, bound}`:

    * `from` is the first lost offset and `count` how many follow it, `count >= 1`;
    * `bound` is `:exact` when every offset in it is known to have been assigned (the frames on both
      sides of it were read), or `:upper_bound` when `count` is a ceiling taken from the bytes the damage
      covers, which is what the end of a segment whose last frames are unreadable gets.

  A list of holes is sorted by `from`, its holes are disjoint and do not touch, and there are at most
  `max/0` of them, which keeps a seal command and the metadata that replicates it bounded. A list longer
  than that is brought down by `coalesce/2`, which declares the readable records between the closest
  holes lost too, and says how many.

  Pure: no I/O, no process, no clock. Every function here takes the list exactly as the control plane
  holds it.
  """

  @max_holes 64

  @typedoc "One lost stretch: the first offset, how many offsets, and whether the count is exact or a ceiling."
  @type hole :: {non_neg_integer(), pos_integer(), bound()}
  @type bound :: :exact | :upper_bound
  @type t :: [hole()]

  @doc "The most holes one segment declares."
  @spec max() :: pos_integer()
  def max, do: @max_holes

  @doc """
  How many records a segment of `length` offsets holds once its holes are taken out. A segment with no
  holes holds `length`.
  """
  @spec held(non_neg_integer(), t()) :: non_neg_integer()
  def held(length, holes), do: length - lost_count(holes)

  @doc "How many offsets `holes` declare lost, in all."
  @spec lost_count(t()) :: non_neg_integer()
  def lost_count(holes), do: Enum.reduce(holes, 0, fn {_from, count, _bound}, acc -> acc + count end)

  @doc """
  The first offset at or after `offset` that is not lost: `offset` itself when no hole covers it, or the
  offset right after the hole that does. The holes never touch, so one step is enough.
  """
  @spec next_readable(non_neg_integer(), t()) :: non_neg_integer()
  def next_readable(offset, holes) do
    case Enum.find(holes, fn {from, count, _bound} -> offset >= from and offset < from + count end) do
      nil -> offset
      {from, count, _bound} -> from + count
    end
  end

  @doc """
  Where the first hole at or after `offset` starts, or `nil` when none does: where a read from `offset` must
  stop, since nothing past it is served until the hole ends.

      iex> Malachi.Log.Holes.next_hole(3, [{2, 1, :exact}, {6, 2, :exact}])
      6
      iex> Malachi.Log.Holes.next_hole(8, [{2, 1, :exact}, {6, 2, :exact}])
      nil
  """
  @spec next_hole(non_neg_integer(), t()) :: non_neg_integer() | nil
  def next_hole(offset, holes) do
    Enum.find_value(holes, fn {from, _count, _bound} -> if from >= offset, do: from end)
  end

  @doc """
  Whether a copy that holds every offset below `end_offset` holds every readable offset below `target`: it
  does when the offsets between the two are all lost, which is how a copy of a segment whose last stretch
  was lost ends.

      iex> Malachi.Log.Holes.reaches?(6, 9, [{6, 3, :upper_bound}])
      true
      iex> Malachi.Log.Holes.reaches?(5, 9, [{6, 3, :upper_bound}])
      false
  """
  @spec reaches?(non_neg_integer(), non_neg_integer(), t()) :: boolean()
  def reaches?(end_offset, target, holes), do: next_readable(end_offset, holes) >= target

  @doc """
  How many offsets in `[from, to)` are lost. Zero for an empty or inverted range.
  """
  @spec lost_between(non_neg_integer(), non_neg_integer(), t()) :: non_neg_integer()
  def lost_between(from, to, _holes) when to <= from, do: 0

  def lost_between(from, to, holes) do
    Enum.reduce(holes, 0, fn {start, count, _bound}, acc ->
      acc + max(0, min(to, start + count) - max(from, start))
    end)
  end

  @doc """
  Whether any hole in `[from, to)` is only a ceiling, so a count taken over that range is one too.
  """
  @spec upper_bound_between?(non_neg_integer(), non_neg_integer(), t()) :: boolean()
  def upper_bound_between?(from, to, holes) do
    Enum.any?(holes, fn {start, count, bound} -> bound == :upper_bound and start < to and start + count > from end)
  end

  @doc """
  Brings `holes` down to at most `limit` holes, and answers how many readable offsets that declared lost.

  While there are too many, the two neighbours with the smallest gap between them become one hole
  spanning both and the gap; ties go to the earliest pair, so the answer is the same on every node. A
  merged hole is `:upper_bound` when either side was, and `:exact` otherwise: every offset in the gap was
  assigned, since it was read. No hole ever shrinks and none moves, so every offset declared lost before
  is still declared lost after.

  A list already within `limit` comes back unchanged, with 0.

  No two holes are joined across a `barrier`, an offset where a gap between them would start a new file of the
  log: a hole a file holds then starts and ends at damage that file holds, which is what reading it across
  the hole rests on (`Malachi.Storage.ElixirStore`). When every pair left is split by a barrier, the list comes
  back with more than `limit` holes, and the caller cannot declare it.
  """
  @spec coalesce(t(), pos_integer(), [non_neg_integer()]) :: {t(), non_neg_integer()}
  def coalesce(holes, limit \\ @max_holes, barriers \\ []) when is_integer(limit) and limit >= 1,
    do: coalesce(holes, limit, barriers, 0)

  defp coalesce(holes, limit, _barriers, hidden) when length(holes) <= limit, do: {holes, hidden}

  defp coalesce(holes, limit, barriers, hidden) do
    case closest_pair(holes, barriers) do
      nil ->
        {holes, hidden}

      index ->
        {before, [{from, count, bound}, {next_from, next_count, next_bound} | rest]} = Enum.split(holes, index)
        gap = next_from - (from + count)
        merged = {from, next_from + next_count - from, merged_bound(bound, next_bound)}
        coalesce(before ++ [merged | rest], limit, barriers, hidden + gap)
    end
  end

  # The index of the first hole of the pair with the smallest gap between them that no barrier splits, or nil.
  defp closest_pair(holes, barriers) do
    holes
    |> Enum.chunk_every(2, 1, :discard)
    |> Enum.with_index()
    |> Enum.reject(fn {[{from, count, _}, {next_from, _, _}], _index} ->
      Enum.any?(barriers, &(&1 >= from + count and &1 <= next_from))
    end)
    |> Enum.min_by(fn {[{from, count, _}, {next_from, _, _}], index} -> {next_from - (from + count), index} end, fn ->
      {nil, nil}
    end)
    |> elem(1)
  end

  defp merged_bound(:exact, :exact), do: :exact
  defp merged_bound(_bound, _other), do: :upper_bound

  @doc """
  `holes` with every pair that touches written as the one hole it is: two stretches found apart (in two
  files of one log, one ending where the next starts) are one stretch of lost offsets. The joined hole is a
  ceiling when either part was. Nothing else changes, so the offsets declared lost are the same.
  """
  @spec join_touching(t()) :: t()
  def join_touching(holes) do
    holes
    |> Enum.reduce([], fn
      {from, count, bound}, [{previous, previous_count, previous_bound} | rest]
      when previous + previous_count == from ->
        [{previous, previous_count + count, merged_bound(previous_bound, bound)} | rest]

      hole, acc ->
        [hole | acc]
    end)
    |> Enum.reverse()
  end

  @doc """
  Whether `holes` is a list a seal may declare for the segment that starts at `start_offset` and spans
  `length` offsets: not empty, at most `max/0` holes, each well formed and inside the segment, sorted,
  and neither overlapping nor touching its neighbour. Touching holes would be one hole written as two,
  which `next_readable/2` steps over in a single step only when there is none.
  """
  @spec valid?(term(), non_neg_integer(), non_neg_integer()) :: boolean()
  def valid?([_ | _] = holes, start_offset, length) when length(holes) <= @max_holes do
    Enum.all?(holes, &well_formed?(&1, start_offset, start_offset + length)) and apart?(holes)
  end

  def valid?(_holes, _start_offset, _length), do: false

  defp well_formed?({from, count, bound}, first, past)
       when is_integer(from) and is_integer(count) and count >= 1 and bound in [:exact, :upper_bound],
       do: from >= first and from + count <= past

  defp well_formed?(_hole, _first, _past), do: false

  defp apart?(holes) do
    holes
    |> Enum.chunk_every(2, 1, :discard)
    |> Enum.all?(fn [{from, count, _}, {next_from, _, _}] -> from + count < next_from end)
  end
end
