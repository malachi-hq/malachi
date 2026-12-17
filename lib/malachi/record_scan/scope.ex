defmodule Malachi.RecordScan.Scope do
  @moduledoc """
  The physical ranges a search covers, as the graph `Malachi.RecordScan.Merge` reads: each range by its
  sequence number, with its ancestors among them. Pure.

    * An exact key is owned by one active range at a time (`Malachi.Keyspace.position_of/2`), and every
      record with that key is in that range's history: only that history is read.
    * `range` restricts the search to one range's history: the range and its ancestors.
    * A search from a record's cursor reads the range the record is in and what descends from it.
    * Any other search reads every range of the topic.

  Two limits keep a search the size the merge and the `next` token are built for. More than 32 active ranges
  cannot be interleaved at once (`Malachi.RecordScan.Merge`), and more than 128 ranges that still hold data
  would make a `next` too long for a request line (`Malachi.RecordScan.Cursor`). Past either, the search
  has to say a `range` or a `key`.
  """

  alias Malachi.Keyspace
  alias Malachi.Metadata
  alias Malachi.RangeHistory
  alias Malachi.RecordScan.Cursor

  @max_active 32

  @doc "The most active ranges a search over a whole topic interleaves."
  @spec max_active() :: pos_integer()
  def max_active, do: @max_active

  @doc """
  The graph of the ranges `ranges` (every range of one topic) that a search covers, given its `range`
  restriction, its key filter, the range a cursor seek starts in (`nil` without one), and the sequence
  numbers of the ranges that still hold data.
  """
  @spec graph(
          [Metadata.range_meta()],
          non_neg_integer() | nil,
          nil | {:exact | :prefix, binary()},
          Metadata.range_id() | nil,
          MapSet.t(non_neg_integer())
        ) ::
          {:ok, %{non_neg_integer() => [non_neg_integer()]}}
          | {:error, :unknown_range | :too_many_active_ranges | :too_many_ranges}
  def graph(ranges, range, key, from, with_data) do
    by_id = Map.new(ranges, &{&1.id, &1})

    with {:ok, covered} <- covered(ranges, by_id, range, key),
         covered = from_cursor(covered, from),
         :ok <- within_limits(covered, range, key, with_data) do
      ids = MapSet.new(covered, & &1.id)

      {:ok,
       Map.new(covered, fn %{id: {_topic, seq}} = meta ->
         {seq, for({_topic, parent} = id <- meta.parents, MapSet.member?(ids, id), do: parent)}
       end)}
    end
  end

  @doc "The active range of `ranges` that owns `key` now, or `nil` when the topic has none."
  @spec owner([Metadata.range_meta()], binary()) :: Metadata.range_meta() | nil
  def owner(ranges, key) do
    Enum.find(ranges, fn range ->
      range.state == :active and
        Keyspace.within?(Keyspace.position_of(key, range.keyspace_size), range.key_start, range.key_end)
    end)
  end

  defp covered(ranges, by_id, range, key) do
    cond do
      is_integer(range) -> history(by_id, range_id(ranges, range))
      match?({:exact, _}, key) -> exact_key(ranges, by_id, key)
      true -> {:ok, ranges}
    end
  end

  # An exact key narrows the search to its owner's history. With a `range` too, the range's history is read
  # and the key filters its records, as for any other search.
  defp exact_key(ranges, by_id, {:exact, key}) do
    case owner(ranges, key) do
      nil -> {:ok, []}
      owner -> history(by_id, owner.id)
    end
  end

  defp range_id([%{id: {topic, _}} | _], seq), do: {topic, seq}
  defp range_id([], _seq), do: nil

  defp history(by_id, id) do
    case Map.get(by_id, id) do
      nil -> {:error, :unknown_range}
      range -> {:ok, range |> RangeHistory.sources() |> Enum.flat_map(&List.wrap(Map.get(by_id, &1)))}
    end
  end

  defp from_cursor(covered, nil), do: covered
  defp from_cursor(covered, from), do: Enum.filter(covered, &(&1.id == from or from in &1.parents))

  # A range or an exact key already reads a single history, whose size the topic's lineage bounds.
  defp within_limits(covered, range, key, with_data) do
    narrowed? = is_integer(range) or match?({:exact, _}, key)
    active = Enum.count(covered, &(&1.state == :active))
    holding = Enum.count(covered, fn %{id: {_topic, seq}} -> MapSet.member?(with_data, seq) end)

    cond do
      narrowed? -> :ok
      active > @max_active -> {:error, :too_many_active_ranges}
      holding > Cursor.max_ranges() -> {:error, :too_many_ranges}
      true -> :ok
    end
  end
end
