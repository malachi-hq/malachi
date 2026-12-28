defmodule Malachi.Console.BlockedListing do
  @moduledoc """
  Gathers the blocked ranges and where their copies end, for `GET /api/v1/ranges/blocked` and
  `mix malachi.range blocked`: the two read the cluster the same way and show the same items. What qualifies is
  `Malachi.Cluster.BlockedRange`'s to say, and how an item renders `Malachi.Console.BlockedView`'s.
  """

  alias Malachi.Cluster.BlockedRange
  alias Malachi.Console.BlockedView
  alias Malachi.Console.Fanout
  alias Malachi.Console.Samples
  alias Malachi.Metadata

  # The most ranges `first/0` asks the replicas about.
  @max_first 100

  @typedoc """
  The blocked segments of a metadata sample, and what they were judged by. `:partial` when a node could not say which
  of its copies failed, which may hide a range.
  """
  @type found :: %{
          metadata: Metadata.t(),
          blocked: [BlockedRange.blocked()],
          failed: MapSet.t(),
          nodes: [node()],
          health: Fanout.result(),
          partial: boolean()
        }

  @doc "The blocked segments of `metadata`. `opts` are `Malachi.Console.Fanout.call/3`'s."
  @spec find(Metadata.t(), keyword()) :: {:ok, found()} | {:error, {:unavailable, map()}}
  def find(%Metadata{} = metadata, opts) do
    case nodes(opts) do
      {_nodes, true} ->
        {:error, {:unavailable, %{"membership" => %{"state" => "unavailable"}}}}

      {nodes, false} ->
        health = Fanout.call(:copy_health, [], Keyword.put(opts, :nodes, nodes))
        failures = BlockedView.failures(health, metadata)

        {:ok,
         %{
           metadata: metadata,
           blocked: BlockedView.blocked(metadata, nodes, failures.failed, BlockedView.reported(health)),
           failed: failures.failed,
           nodes: nodes,
           health: health,
           partial: Fanout.partial?(health) or failures.unknown != []
         }}
    end
  end

  # The nodes this node's membership view counts alive, or the ones a test names.
  defp nodes(opts) do
    case Keyword.fetch(opts, :nodes) do
      {:ok, nodes} -> {nodes, false}
      :error -> Fanout.nodes_to_ask()
    end
  end

  @doc """
  Asks where the copies of `items` end (`replica_ends/2`), and returns the function that renders each of them.
  """
  @spec renderer([BlockedRange.blocked()], found(), keyword()) :: (BlockedRange.blocked() -> map())
  def renderer(items, %{metadata: metadata, failed: failed, nodes: nodes}, opts) do
    fanout = replica_ends(items, Keyword.put(opts, :nodes, nodes))
    ranges = for %{segment: segment} <- items, range = metadata.ranges[segment.range_id], do: range
    positions = BlockedRange.positions(metadata, ranges)

    fn %{segment: segment} = item ->
      evidence = BlockedView.evidence(segment, fanout, failed)
      BlockedView.render(item, evidence, Map.get(positions, segment.range_id, []))
    end
  end

  @doc """
  Asks the nodes that hold the copies of `items` where each ends, for `Malachi.Console.BlockedView.evidence/3` to read.
  Any item with a `:segment` will do. Asked are the alive nodes and any other this one is connected to: a node the view
  gave up on may still answer, which is how a segment about to recover is told apart. A node that is not connected is
  not dialled, since that would hold the request for the whole timeout.
  """
  @spec replica_ends([%{:segment => map(), optional(atom()) => term()}], keyword()) :: Fanout.result()
  def replica_ends(items, opts) do
    {nodes, _membership_unavailable} = nodes(opts)
    copies = BlockedView.copies_by_node(items, Enum.uniq(nodes ++ Node.list()))
    Fanout.call(:replica_ends, fn node -> [Map.fetch!(copies, node)] end, Keyword.put(opts, :nodes, Map.keys(copies)))
  end

  @doc """
  The first #{@max_first} blocked ranges, rendered, with how many there are and whether some may be missing from that
  count. For the CLI, which calls it on a node of the cluster.
  """
  @spec first() :: {:ok, %{ranges: [map()], total: non_neg_integer(), partial: boolean()}} | {:error, :unavailable}
  def first do
    opts = Application.get_env(:malachi, :console_fanout, [])

    with {:ok, %{value: metadata, stale: stale}} <- Samples.metadata(),
         {:ok, found} <- find(metadata, opts) do
      items = Enum.take(found.blocked, @max_first)
      ranges = Enum.map(items, renderer(items, found, opts))
      {:ok, %{ranges: ranges, total: length(found.blocked), partial: found.partial or stale}}
    else
      _none_or_unavailable -> {:error, :unavailable}
    end
  end
end
