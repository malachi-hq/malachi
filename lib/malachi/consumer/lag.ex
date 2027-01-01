defmodule Malachi.Consumer.Lag do
  @moduledoc """
  How far behind consumer groups are, the records of the active segments included: how many each has still to
  read, and how old the first of them is.

  What is sealed is in the control plane. Where an active segment ends is known only to the broker that leads it,
  so the nodes that lead the ranges concerned are asked, and no other (`Malachi.Console.Fanout`,
  `Malachi.Console.Reads.range_ends/1`). The count is then `Malachi.Retention.ConsumerMarks.unread_records/3`, the
  same arithmetic retention keeps a group's records by. What a node that did not answer leads is `:unknown`,
  never a count without it.

  The operator API (`Malachi.Console.Api`) measures one group by it, range by range (`of_group/5`, `of_groups/4`), and
  `Malachi.Consumer.LagReporter` every group of a vnode, one number per topic (`of_views/2`).

  The metadata and the ends are read at different times, so a count can be off by what was appended or committed in
  between, and is never below zero.
  """

  alias Malachi.Console.Fanout
  alias Malachi.Console.Samples
  alias Malachi.Consumer.FirstUnread
  alias Malachi.Metadata
  alias Malachi.RecordScan.Nodes
  alias Malachi.Retention.ConsumerMarks

  # How long a node reads for the times of one group, the fan-out around it, and the sample around that: each
  # outlasts the one inside it, so a node that uses up its time still answers with what it read.
  @times_ms 2_000
  @times_fanout_ms 2_500
  @times_sample_ms 3_000

  @typedoc "The nodes that did not answer, or run a release that cannot."
  @type missing :: %{unanswered: [node()], unsupported: [node()]}

  @typedoc """
  One group's lag: the records each range it committed in has left, and, when asked for, when the first of them was
  produced (epoch ms; no entry where that was not read).
  """
  @type group_lag :: %{
          records: %{Metadata.range_id() => ConsumerMarks.records() | :unknown},
          times: %{Metadata.range_id() => integer()},
          missing: missing()
        }

  @doc """
  The lag of `group`, which committed `positions` on `topic`, in each range it committed in.

  Each range is measured as its own reader sees it, its ancestors included, so the ranges of a split count
  what is left of an ancestor once each: they are not to be added up (`of_views/2` does not).

  `opts`: `:times`, whether to read how old the first unread record of each range is (it reads stored records, so
  only when asked), and what `Malachi.Console.Fanout.call/3` takes.
  """
  @spec of_group(Metadata.t(), Metadata.group(), Metadata.topic_name(), Metadata.offsets(), keyword()) :: group_lag()
  def of_group(metadata, group, topic, positions, opts \\ []) do
    metadata |> of_groups(topic, [{group, positions}], opts) |> Map.fetch!(group)
  end

  @doc """
  `of_group/5` of several groups of one topic, by group. The topic's segments are gone over once and each node that leads
  a range is asked once, however many the groups.
  """
  @spec of_groups(Metadata.t(), Metadata.topic_name(), [{Metadata.group(), Metadata.offsets()}], keyword()) ::
          %{Metadata.group() => group_lag()}
  def of_groups(metadata, topic, groups, opts) do
    {times?, opts} = Keyword.pop(opts, :times, false)
    lag_view = Metadata.lag_view(metadata, topic)
    view = ConsumerMarks.view_of_spans(lag_view.ranges, lag_view.sealed)
    committed = Enum.flat_map(groups, fn {_group, positions} -> Map.keys(positions) end)
    {tails, missing} = tails(%{topic => Map.take(lag_view.active, committed)}, opts)

    Map.new(groups, fn {group, positions} ->
      # a node that did not answer is missing to the groups that have a position in a range it leads
      led_by =
        for {_start, leader} <- Map.values(Map.take(lag_view.active, Map.keys(positions))),
            leader,
            do: Nodes.node_of(leader)

      missing = Map.new(missing, fn {kind, nodes} -> {kind, Enum.filter(nodes, &(&1 in led_by))} end)
      times = if times?, do: &times(metadata, group, topic, &1, opts), else: fn _firsts -> {%{}, nobody()} end
      {group, lag(lag_view, view, positions, tails, missing, times)}
    end)
  end

  defp lag(lag_view, view, positions, tails, missing, read_times) do
    readers =
      for range <- lag_view.ranges, is_map_key(positions, range.id) do
        own = %{view | readers: [range]}
        {range, own, ConsumerMarks.marks(own, positions, :lineage)}
      end

    records =
      Map.new(readers, fn {range, own, marks} -> {range.id, ConsumerMarks.unread_records(own, marks, tails)} end)

    firsts =
      for {range, own, marks} <- readers,
          position = ConsumerMarks.first_unread(own, range, marks, tails),
          into: %{},
          do: {range.id, position}

    {times, times_missing} = if firsts != %{}, do: read_times.(firsts), else: {%{}, nobody()}

    %{
      records: records,
      times: times,
      missing: Map.merge(missing, times_missing, fn _kind, a, b -> Enum.uniq(a ++ b) end)
    }
  end

  @doc """
  How many records each group of `views` (`Malachi.Metadata.lag_views/1`) has left on its topic, by
  `{group, topic}`, or `:unknown` where a range it has to read is led by a node that did not say where it ends.

  Every record counts once, however many ranges its range split into. After a split the first commit in one of
  the new ranges replaces the group's position in the one that split, so what the others had left of that one
  is then in no count until they commit too (`:own` in `Malachi.Retention.ConsumerMarks`).
  """
  @spec of_views([Metadata.lag_view()], keyword()) :: %{Metadata.group_topic() => non_neg_integer() | :unknown}
  def of_views(views, opts \\ []) do
    {tails, _missing} = tails(Map.new(views, &{&1.topic, &1.active}), opts)

    for %{topic: topic} = lag_view <- views,
        view = ConsumerMarks.view_of_spans(lag_view.ranges, lag_view.sealed),
        {group, positions} <- lag_view.groups,
        into: %{} do
      case ConsumerMarks.unread_records(view, ConsumerMarks.marks(view, positions, :own), tails) do
        :unknown -> {{group, topic}, :unknown}
        %{count: count} -> {{group, topic}, count}
      end
    end
  end

  # The active segments of `active` (by topic) with each range's end as the node that leads it has it.
  defp tails(active, opts) do
    topics_by_node =
      for {topic, segments} <- active, {_range_id, {_start, leader}} <- segments, leader != nil, reduce: %{} do
        by_node -> Map.update(by_node, Nodes.node_of(leader), MapSet.new([topic]), &MapSet.put(&1, topic))
      end

    result = ask(:range_ends, Map.new(topics_by_node, fn {node, topics} -> {node, [MapSet.to_list(topics)]} end), opts)

    # A range is taken from the node that leads it by the metadata: one that leads it no longer may still name it.
    ends = Map.new(result.answers)

    tails =
      for {_topic, segments} <- active, {range_id, {start, leader}} <- segments, into: %{} do
        led_by = if leader, do: Map.get(ends, Nodes.node_of(leader), %{}), else: %{}
        {range_id, {start, Map.get(led_by, range_id, :unknown)}}
      end

    {tails, missing(result)}
  end

  # When the record at each of `firsts` (by reader) was produced. A sample that could not be taken again is older
  # than the group's last commits, so it says nothing of them.
  defp times(metadata, group, topic, firsts, opts) do
    read = fn -> {:ok, read_times(metadata, topic, firsts, opts)} end

    case Samples.group_times(group, topic, read, @times_sample_ms) do
      {:ok, %{value: value, stale: false}} -> value
      _stale_or_unavailable -> {%{}, nobody()}
    end
  end

  defp read_times(metadata, topic, firsts, opts) do
    ranges = Metadata.ranges_of_topic(metadata, topic)
    segments = Map.new(ranges, &{&1.id, Metadata.segments_of_range(metadata, &1.id)})

    # Two ranges of a split can be at the same record of the one that split, which is read once. The oldest go
    # first: a node reads a few of them at most.
    positions = firsts |> Map.values() |> Enum.uniq() |> Enum.sort_by(&{opened_at(segments, &1), &1})

    nodes =
      for {node, seqs} <- Nodes.assign(ranges, segments, Enum.map(positions, fn {{_, seq}, _} -> seq end), node()),
          seq <- seqs,
          into: %{},
          do: {seq, node}

    args =
      positions
      |> Enum.group_by(fn {{_topic, seq}, _offset} -> Map.fetch!(nodes, seq) end)
      |> Map.new(fn {node, mine} -> {node, [topic, Enum.take(mine, FirstUnread.max_reads()), @times_ms]} end)

    result = ask(:first_unread_times, args, Keyword.put(opts, :timeout_ms, @times_fanout_ms))
    read = for {_node, times} <- result.answers, reduce: %{}, do: (acc -> Map.merge(acc, times))

    times = for {reader, position} <- firsts, is_map_key(read, position), into: %{}, do: {reader, read[position]}
    {times, missing(result)}
  end

  # When the segment that holds `offset` was opened. One from before that was recorded is older than any that has it.
  defp opened_at(segments, {range_id, offset}) do
    segments
    |> Map.fetch!(range_id)
    |> Enum.filter(&(&1.start_offset <= offset))
    |> Enum.max_by(& &1.start_offset, fn -> %{} end)
    |> Map.get(:opened_at)
    |> Kernel.||(0)
  end

  defp ask(_function, args_by_node, _opts) when args_by_node == %{}, do: %{answers: [], unanswered: [], unsupported: []}

  defp ask(function, args_by_node, opts),
    do: Fanout.call(function, &Map.fetch!(args_by_node, &1), Keyword.put(opts, :nodes, Map.keys(args_by_node)))

  defp missing(result), do: Map.take(result, [:unanswered, :unsupported])
  defp nobody, do: %{unanswered: [], unsupported: []}
end
