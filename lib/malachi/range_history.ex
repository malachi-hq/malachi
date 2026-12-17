defmodule Malachi.RangeHistory do
  @moduledoc """
  The history a range's reader goes through: its ancestors, oldest first, and then the range itself
  (`parents ++ [self]`). A position in it is `{source_index, offset}`, an index into that list and an offset
  in the source it names.

  Pure, and the one place that says what the order is. The readers (`Malachi.Broker`), a purge up to a
  group's commit (`Malachi.Purge.Points`) and retention all resolve a position through it, so none of them
  can disagree with the others about what a reader has still to read.
  """

  alias Malachi.Metadata

  @typedoc "A position in a range's history: the index of a source in `sources/1`, and an offset in it."
  @type position :: {non_neg_integer(), non_neg_integer()}

  @typedoc """
  Where each range's sealed records end. A range with nothing sealed left has no entry: the control plane no
  longer knows where it ended.
  """
  @type ends :: %{Metadata.range_id() => non_neg_integer()}

  @doc """
  The sources of `range`'s history, in the order its reader goes through them.

      iex> Malachi.RangeHistory.sources(%{id: {"t", 3}, parents: [{"t", 0}, {"t", 1}]})
      [{"t", 0}, {"t", 1}, {"t", 3}]
  """
  @spec sources(Metadata.range_meta()) :: [Metadata.range_id()]
  def sources(%{id: id, parents: parents}), do: parents ++ [id]

  @doc """
  Those of `ranges` (every range of one topic) that nothing descends from: the ones readers hold positions
  in, since each one's history ends in its own records. The active ranges, or the last ones of a sealed topic.

      iex> [root, left] = [%{id: {"t", 0}, parents: []}, %{id: {"t", 1}, parents: [{"t", 0}]}]
      iex> Malachi.RangeHistory.readers([root, left])
      [left]
  """
  @spec readers([range]) :: [range] when range: Metadata.range_meta()
  def readers(ranges) do
    ancestors = for range <- ranges, parent <- range.parents, into: MapSet.new(), do: parent
    Enum.reject(ranges, &MapSet.member?(ancestors, &1.id))
  end

  @doc """
  The index of `range`'s own records in its history: the number of its ancestors.

      iex> Malachi.RangeHistory.own_index(%{id: {"t", 3}, parents: [{"t", 0}, {"t", 1}]})
      2
  """
  @spec own_index(Metadata.range_meta()) :: non_neg_integer()
  def own_index(%{parents: parents}), do: length(parents)

  @doc """
  A cursor as a position. `:start` is the first record of the oldest ancestor.

      iex> Malachi.RangeHistory.normalize(:start)
      {0, 0}
      iex> Malachi.RangeHistory.normalize({1, 7})
      {1, 7}
  """
  @spec normalize(:start | position()) :: position()
  def normalize(:start), do: {0, 0}
  def normalize({_source_index, _offset} = position), do: position

  @doc """
  Whether `range`'s history starts with the whole of `ancestor`'s, so a position in `ancestor`'s history
  names the same place in `range`'s.

      iex> root = %{id: {"t", 0}, parents: []}
      iex> Malachi.RangeHistory.continues?(%{id: {"t", 1}, parents: [{"t", 0}]}, root)
      true
      iex> Malachi.RangeHistory.continues?(%{id: {"t", 2}, parents: []}, root)
      false
  """
  @spec continues?(Metadata.range_meta(), Metadata.range_meta()) :: boolean()
  def continues?(range, ancestor), do: List.starts_with?(range.parents, sources(ancestor))

  @doc """
  The least that any of `readers` has read of every source in their histories, given each one's position
  (`positions`; a reader without one has read nothing) and where each source's sealed records end (`ends`).

  A reader positioned past a source has read it to its end, one positioned in it has read up to the offset,
  and one positioned before it has read none of it. A source some reader is past, and whose end is not
  known, is left out: nothing sealed of it is left.

      iex> left = %{id: {"t", 1}, parents: [{"t", 0}]}
      iex> right = %{id: {"t", 2}, parents: [{"t", 0}]}
      iex> positions = %{{"t", 1} => {0, 7}, {"t", 2} => {1, 3}}
      iex> Malachi.RangeHistory.least_read([left, right], positions, %{{"t", 0} => 10})
      %{{"t", 0} => 7, {"t", 1} => 0, {"t", 2} => 3}
  """
  @spec least_read([Metadata.range_meta()], %{Metadata.range_id() => position()}, ends()) ::
          %{Metadata.range_id() => non_neg_integer()}
  def least_read(readers, positions, ends) do
    readers
    |> Enum.flat_map(fn reader ->
      position = Map.get(positions, reader.id, {0, 0})

      reader
      |> sources()
      |> Enum.with_index(fn source_id, index -> {source_id, read_up_to(source_id, index, position, ends)} end)
    end)
    |> Enum.group_by(&elem(&1, 0), &elem(&1, 1))
    |> Enum.reject(fn {_source_id, reads} -> :unknown in reads end)
    |> Map.new(fn {source_id, reads} -> {source_id, Enum.min(reads)} end)
  end

  defp read_up_to(_source_id, source_index, {index, _offset}, _ends) when source_index > index, do: 0
  defp read_up_to(_source_id, source_index, {source_index, offset}, _ends), do: offset
  defp read_up_to(source_id, _source_index, _past, ends), do: Map.get(ends, source_id, :unknown)
end
