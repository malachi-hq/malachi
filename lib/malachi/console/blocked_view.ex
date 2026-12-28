defmodule Malachi.Console.BlockedView do
  @moduledoc """
  The blocked ranges listing of the console API (`GET /api/v1/ranges/blocked`): which nodes to ask about the copies
  of a page of blocked segments, what their answers make of each replica, and how an item renders. The policy is
  `Malachi.Cluster.BlockedRange`; this only shapes it. Pure.
  """

  alias Malachi.Cluster.BlockedRange
  alias Malachi.Cluster.Failover
  alias Malachi.Console.Fanout
  alias Malachi.Metadata
  alias Malachi.Text

  # The most consumer groups an item names; the rest are counted.
  @max_named_groups 100

  @typedoc "The failure latches the nodes reported: the failed copies, and the nodes that could not say."
  @type failures :: %{failed: Failover.failed(), unknown: [node()]}

  @doc "The node that hosts `replica`."
  @spec replica_node(Metadata.broker()) :: node() | nil
  def replica_node({_name, node}) when is_atom(node), do: node
  def replica_node(pid) when is_pid(pid), do: node(pid)
  def replica_node(_other), do: nil

  @doc "The failed copies in a fan-out of `Malachi.Console.Reads.copy_health/0`, as `{segment_id, replica}` pairs."
  @spec failures(Fanout.result(), Metadata.t()) :: failures()
  def failures(%{answers: answers}, %Metadata{} = metadata) do
    by_node = for {node, %{failed: ids}} when is_list(ids) <- answers, into: %{}, do: {node, MapSet.new(ids)}

    failed =
      for {id, %{state: :active, replica_set: replicas}} <- metadata.segments,
          replica <- replicas,
          ids = Map.get(by_node, replica_node(replica), MapSet.new()),
          MapSet.member?(ids, id),
          into: MapSet.new(),
          do: {id, replica}

    %{failed: failed, unknown: for({node, %{failed: :unknown}} <- answers, do: node)}
  end

  @doc "The segments the healers of the cluster could not seal, from the same fan-out as `failures/2`."
  @spec reported(Fanout.result()) :: MapSet.t(Metadata.segment_id())
  def reported(%{answers: answers}),
    do: for({_node, %{blocked: ids}} <- answers, id <- ids, into: MapSet.new(), do: id)

  @doc """
  The blocked segments of `metadata` when only `nodes` are alive, and those a healer `reported` although their nodes are.
  """
  @spec blocked(Metadata.t(), [node()], Failover.failed(), MapSet.t(Metadata.segment_id())) :: [BlockedRange.blocked()]
  def blocked(%Metadata{} = metadata, nodes, failed, reported \\ MapSet.new()) do
    live =
      for {_id, %{state: :active, replica_set: replicas}} <- metadata.segments,
          replica <- replicas,
          replica_node(replica) in nodes,
          into: MapSet.new(),
          do: replica

    BlockedRange.blocked(metadata, live, failed, reported)
  end

  @doc """
  What to ask each of `nodes` about the copies of `items`: the replication servers it runs, each with its
  segments. A node that holds no copy of them is left out.
  """
  @spec copies_by_node([%{:segment => map(), optional(atom()) => term()}], [node()]) :: %{
          node() => [{term(), [{term(), non_neg_integer()}]}]
        }
  def copies_by_node(items, nodes) do
    copies =
      for %{segment: segment} <- items,
          replica <- segment.replica_set,
          replica_node(replica) in nodes,
          do: {replica, {segment.id, segment.start_offset}}

    copies
    |> Enum.group_by(&elem(&1, 0), &elem(&1, 1))
    |> Enum.sort()
    |> Enum.group_by(fn {replica, _segments} -> replica_node(replica) end)
  end

  @doc """
  The evidence of each replica of `segment`, from the `fanout` that asked about it: `:down` for a node that was not
  asked, because the membership does not count it alive.
  """
  @spec evidence(Metadata.segment_meta() | map(), Fanout.result(), Failover.failed()) ::
          %{Metadata.broker() => BlockedRange.evidence()}
  def evidence(segment, fanout, failed) do
    answers = Map.new(fanout.answers)
    Map.new(segment.replica_set, &{&1, replica_evidence(&1, segment.id, {fanout, answers}, failed)})
  end

  defp replica_evidence(replica, segment_id, {fanout, answers}, failed) do
    node = replica_node(replica)

    cond do
      MapSet.member?(failed, {segment_id, replica}) ->
        :failed

      node in fanout.unanswered ->
        :unanswered

      node in fanout.unsupported ->
        :unsupported

      is_map_key(answers, node) ->
        answers |> Map.fetch!(node) |> Map.get(segment_id, :unmeasured) |> BlockedRange.evidence()

      true ->
        :down
    end
  end

  @doc "A blocked segment as JSON, given the `evidence` of its replicas and the group `positions` of its range."
  @spec render(BlockedRange.blocked(), map(), BlockedRange.positions()) :: map()
  def render(%{segment: segment} = item, evidence, positions) do
    {topic, range} = segment.range_id
    needed = Failover.seal_quorum(segment.replica_set)
    answered = Enum.count(evidence, &match?({_replica, {:ok, _copy}}, &1))

    Map.merge(
      %{
        "topic" => Text.printable(topic),
        "range" => range,
        "segment" => Metadata.segment_seq(segment.id),
        "state" => state(evidence, answered, needed),
        "reason" => Atom.to_string(item.reason),
        "start_offset" => segment.start_offset,
        "replicas" => Enum.map(segment.replica_set, &replica(&1, Map.fetch!(evidence, &1), segment)),
        "answered" => answered,
        "needed" => needed
      },
      seal(BlockedRange.assess(segment, evidence, positions))
    )
  end

  # More copies may answer than the membership view counts alive: the next heal pass seals such a segment itself.
  defp state(evidence, answered, needed) do
    cond do
      answered >= needed -> "recovering"
      Enum.any?(evidence, &match?({_replica, {:ok, %{fenced: true}}}, &1)) -> "fenced"
      true -> "blocked"
    end
  end

  defp seal(:no_survivor) do
    %{
      "accept_offset" => nil,
      "next_offset" => nil,
      "acknowledged_loss" => nil,
      "records" => nil,
      "groups_ahead" => %{"count" => 0, "groups" => []}
    }
  end

  defp seal({:ok, assessment}) do
    {count, relation} = assessment.records

    %{
      "accept_offset" => assessment.accept,
      "next_offset" => assessment.lost_end,
      "acknowledged_loss" => Atom.to_string(assessment.acknowledged_loss),
      "records" => %{"count" => count, "relation" => Atom.to_string(relation)},
      "groups_ahead" => groups(assessment.groups_ahead)
    }
  end

  @doc """
  Consumer groups and where each stands, as JSON: how many there are, and the first `max_named` of them by name
  (#{@max_named_groups} by default, `:infinity` for a list the operator has to answer name by name).
  """
  @spec groups(BlockedRange.positions(), non_neg_integer() | :infinity) :: map()
  def groups(positions, max_named \\ @max_named_groups) do
    named =
      for {group, offset} <- if(max_named == :infinity, do: positions, else: Enum.take(positions, max_named)),
          do: %{"group" => Text.printable(group), "offset" => offset}

    %{"count" => length(positions), "groups" => named}
  end

  @doc """
  One replica as JSON: its node, its `state`, and where its copy ends when it said so. A copy with no record in it
  is `empty`: what a follower that never received one looks like, and also a disk that was replaced.
  """
  @spec replica(Metadata.broker(), BlockedRange.evidence(), Metadata.segment_meta()) :: map()
  def replica(replica, {:ok, copy}, segment) do
    state = if copy.end_offset == segment.start_offset, do: "empty", else: "ok"

    %{
      "node" => Metadata.broker_ref_string(replica),
      "state" => state,
      "end_offset" => copy.end_offset,
      "fenced" => copy.fenced
    }
  end

  def replica(replica, reason, _segment) when is_atom(reason) do
    %{
      "node" => Metadata.broker_ref_string(replica),
      "state" => Atom.to_string(reason),
      "end_offset" => nil,
      "fenced" => nil
    }
  end
end
