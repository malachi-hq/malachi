defmodule Malachi.RecordScan.Nodes do
  @moduledoc """
  Which node reads each physical range of a search. Pure, over the topic's ranges and segments as the
  control plane holds them.

  A range is read on the node that serves it, where its reads do not cross the distribution and where the
  table of purges it must honour lives:

    * an active range, on the node that leads its active segment;
    * an active range with no active segment (a child no append has reached), on the node that received
      the search, since every broker serves such a range;
    * a retired range, where the active descendant with the lowest sequence number is read, so a parent is
      read with one of its children; and with no active descendant, on the node that received the search.
  """

  alias Malachi.Metadata

  @doc "The node a replica reference lives on: `{name, node}`, a pid, or a bare name on this node."
  @spec node_of(Metadata.broker()) :: node()
  def node_of({_name, node}) when is_atom(node), do: node
  def node_of(pid) when is_pid(pid), do: node(pid)
  def node_of(_local_name), do: node()

  @doc """
  The ranges `seqs` grouped by the node that reads them, each group in ascending order. `ranges` are the
  topic's ranges, `segments` maps each range id to its segments, and `here` is the node that received the
  search.
  """
  @spec assign(
          [Metadata.range_meta()],
          %{Metadata.range_id() => [Metadata.segment_meta()]},
          [non_neg_integer()],
          node()
        ) ::
          %{node() => [non_neg_integer()]}
  def assign(ranges, segments, seqs, here) do
    by_seq = Map.new(ranges, fn %{id: {_topic, seq}} = range -> {seq, range} end)

    seqs
    |> Enum.group_by(&reader_node(ranges, segments, Map.fetch!(by_seq, &1), here))
    |> Map.new(fn {node, group} -> {node, Enum.sort(group)} end)
  end

  defp reader_node(_ranges, segments, %{state: :active} = range, here), do: leader(segments, range, here)

  defp reader_node(ranges, segments, %{id: id}, here) do
    ranges
    |> Enum.filter(&(&1.state == :active and id in &1.parents))
    |> Enum.min_by(fn %{id: {_topic, seq}} -> seq end, fn -> nil end)
    |> case do
      nil -> here
      descendant -> leader(segments, descendant, here)
    end
  end

  defp leader(segments, range, here) do
    case Enum.find(Map.get(segments, range.id, []), &(&1.state == :active)) do
      %{replica_set: [primary | _]} -> node_of(primary)
      nil -> here
    end
  end
end
