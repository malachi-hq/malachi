defmodule Malachi.RecordScan.Scope do
  @moduledoc """
  The physical ranges a search covers, as the graph `Malachi.RecordScan.Merge` reads: each range by its
  sequence number, with its ancestors among them. Pure.

    * An exact key is owned by one active range at a time (`Malachi.Keyspace.position_of/2`), and every
      record with that key is in that range's history: only that history is read.
    * `range` restricts the search to one range's history: the range and its ancestors.
    * A search from a record's cursor follows the history of the range that issued the cursor (its
      `focus`): from the range the record is in, through the issuer, and on into what descends from the
      issuer. The issuer is where the cursor came from, a group's committed position on a child included,
      so a sibling's lineage is not read.
    * Any other search reads every range of the topic.

  A history is the range's slice of its ancestors, as a consumer of the range reads it: the search keeps
  only the records whose key falls in the slice of the `range` or the focus (`slice/3`).

  Two limits keep a search the size the merge and the `next` token are built for. More than 32 active ranges
  cannot be interleaved at once (`Malachi.RecordScan.Merge`), and more than 128 ranges would make a `next`
  too long for a request line (`Malachi.RecordScan.Cursor`): every range the search covers counts, since
  any of them may be open at once. Past the first, the search has to say a `range` or a key; past the
  second it is refused.
  """

  alias Malachi.Keyspace
  alias Malachi.Metadata
  alias Malachi.RangeHistory
  alias Malachi.RecordScan.Cursor

  @max_active 32

  @doc "The most active ranges a search over a whole topic interleaves."
  @spec max_active() :: pos_integer()
  def max_active, do: @max_active

  @typedoc """
  What narrows a search: its `range` restriction, its key filter, the range a cursor seek starts in (`nil`
  without one) and the range whose history the search follows from a cursor (`nil` without one).
  """
  @type narrowing :: %{
          range: non_neg_integer() | nil,
          key: nil | {:exact | :prefix, binary()},
          from: Metadata.range_id() | nil,
          focus: non_neg_integer() | nil
        }

  @doc "The graph of the ranges `ranges` (every range of one topic) that a search narrowed by `narrowing` covers."
  @spec graph([Metadata.range_meta()], narrowing()) ::
          {:ok, %{non_neg_integer() => [non_neg_integer()]}}
          | {:error, :unknown_range | :too_many_active_ranges | :too_many_ranges}
  def graph(ranges, %{range: range, key: key, from: from, focus: focus}) do
    by_id = Map.new(ranges, &{&1.id, &1})

    with {:ok, covered} <- covered(ranges, by_id, range, key, focus),
         covered = from_cursor(covered, from),
         :ok <- within_limits(covered, range, key) do
      ids = MapSet.new(covered, & &1.id)

      {:ok,
       Map.new(covered, fn %{id: {_topic, seq}} = meta ->
         {seq, for({_topic, parent} = id <- meta.parents, MapSet.member?(ids, id), do: parent)}
       end)}
    end
  end

  @doc "The active range of `ranges` that owns `key` now (`nil` for a record without one), or `nil` when the topic has none."
  @spec owner([Metadata.range_meta()], binary() | nil) :: Metadata.range_meta() | nil
  def owner(ranges, key) do
    Enum.find(ranges, &(&1.state == :active and Keyspace.owns?(&1, key)))
  end

  @doc """
  The range whose key slice a search's records must fall in: its `range`, else the range a cursor's history
  follows, else none (an exact key already reads one history, and its key is in its owner's slice).
  """
  @spec slice([Metadata.range_meta()], non_neg_integer() | nil, non_neg_integer() | nil) ::
          Metadata.range_meta() | nil
  def slice(ranges, range, focus) do
    case range || focus do
      nil -> nil
      seq -> Enum.find(ranges, &match?(%{id: {_topic, ^seq}}, &1))
    end
  end

  defp covered(ranges, by_id, range, key, focus) do
    cond do
      is_integer(range) -> history(by_id, range_id(ranges, range))
      match?({:exact, _}, key) -> exact_key(ranges, by_id, key)
      is_integer(focus) -> followed(ranges, by_id, range_id(ranges, focus))
      true -> {:ok, ranges}
    end
  end

  # The history of `id` and every range that descends from it.
  defp followed(ranges, by_id, id) do
    with {:ok, history} <- history(by_id, id) do
      {:ok, history ++ Enum.filter(ranges, &(id in &1.parents))}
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

  # A range or an exact key reads a single history, with at most one active range in it.
  defp within_limits(covered, range, key) do
    narrowed? = is_integer(range) or match?({:exact, _}, key)

    cond do
      length(covered) > Cursor.max_ranges() -> {:error, :too_many_ranges}
      not narrowed? and Enum.count(covered, &(&1.state == :active)) > @max_active -> {:error, :too_many_active_ranges}
      true -> :ok
    end
  end
end
