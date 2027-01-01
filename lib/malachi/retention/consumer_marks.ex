defmodule Malachi.Retention.ConsumerMarks do
  @moduledoc """
  How far a consumer group has read one topic, from its commits. Pure: the sweep
  (`Malachi.Cluster.Retention`), the lag of a group (`Malachi.Consumer.Lag`) and whatever else asks what a group
  still has to read all answer it here, so none of them can disagree about it.

  A **mark** is the lowest offset of a range somebody in the group still needs (`marks/3`). Every range nothing
  descends from has one reader, whose history is the range's ancestors and then the range itself
  (`Malachi.RangeHistory`), so an ancestor's mark is the least any of those readers has read of it.

  ## A split child nobody committed in

  A range with no commit has read nothing, and after a split that means its whole history: the new child is
  served its ancestors first. Two questions are asked of it, and `t:scope/0` says which:

    * `:lineage` - what has to be kept so that no reader loses anything. The child counts as having read
      none of its ancestors.
    * `:own` - how far behind the group is. Counting the ancestors as unread would report a group that had
      read everything as a whole history behind the moment a range split, for as long as a child stays idle.
      So every range counts from where the group stopped in it: its commit there, also when the range has
      split since, or its start without one. The ancestors of a range the group committed in count only what
      that commit leaves of them. The group's first commit in a child replaces the one in the range that split,
      so from then on what an idle sibling had left of the ancestors is no longer in the control plane.

  A commit that names a source the range's history does not have counts as having read nothing.
  """

  alias Malachi.Broker
  alias Malachi.Log.Holes
  alias Malachi.Metadata
  alias Malachi.RangeHistory

  @typedoc """
  What is read of a sealed segment: where its offsets are, when it was sealed (epoch ms), its size on disk
  (`Malachi.Metadata.stored_bytes/1`) and the stretches its seal declared lost (`Malachi.Metadata.lost/1`).
  """
  @type segment :: %{
          required(:state) => :sealed,
          required(:start_offset) => non_neg_integer(),
          required(:length) => non_neg_integer(),
          optional(any()) => any()
        }

  @typedoc """
  One topic: its ranges, those of them readers hold positions in, and each range's start, sealed segments and end.
  """
  @type view :: %{
          ranges: [Metadata.range_meta()],
          readers: [Metadata.range_meta()],
          starts: %{Metadata.range_id() => non_neg_integer()},
          sealed: %{Metadata.range_id() => [segment()]},
          ends: RangeHistory.ends()
        }

  @typedoc "What a range without a commit has still to read of its ancestors (see the module doc)."
  @type scope :: :lineage | :own

  @typedoc "The lowest offset still needed of each range. A range nobody needs anything of has no entry."
  @type marks :: %{Metadata.range_id() => non_neg_integer()}

  @typedoc """
  The active segment of each range that has one: where it starts, and the range's end on the broker that leads
  it, `:unknown` when that broker did not say.
  """
  @type tails :: %{Metadata.range_id() => {non_neg_integer(), non_neg_integer() | :unknown}}

  @typedoc "How many records are unread, and whether the count is only a ceiling (`unread_records/3`)."
  @type records :: %{count: non_neg_integer(), estimate: boolean()}

  @doc "The view of one topic, from all its `ranges` and the sealed segments of each."
  @spec view([Metadata.range_meta()], %{Metadata.range_id() => [segment()]}) :: view()
  def view(ranges, sealed) do
    %{
      ranges: ranges,
      readers: RangeHistory.readers(ranges),
      starts: Map.new(ranges, &{&1.id, Metadata.logical_start(&1)}),
      sealed: sealed,
      ends: for({id, [_ | _] = segments} <- sealed, into: %{}, do: {id, Broker.last_sealed_end(segments)})
    }
  end

  @doc """
  `view/2` from sealed segments written as tuples (`t:Malachi.Metadata.sealed_span/0`), the form a broker sends
  them in to keep what it copies small. The stretches a seal declared lost go along, or a reader whose mark
  sits in one would count as behind on records nobody can read.
  """
  @spec view_of_spans([Metadata.range_meta()], %{Metadata.range_id() => [Metadata.sealed_span()]}) :: view()
  def view_of_spans(ranges, spans) do
    sealed =
      Map.new(spans, fn {range_id, segments} ->
        {range_id,
         for(
           {start, length, bytes, lost} <- segments,
           do: %{state: :sealed, start_offset: start, length: length, stored_bytes: bytes, lost: lost}
         )}
      end)

    view(ranges, sealed)
  end

  @doc """
  The lowest offset of each range a group with `commits` still needs.

      iex> root = %{id: {"t", 0}, parents: []}
      iex> left = %{id: {"t", 1}, parents: [{"t", 0}]}
      iex> right = %{id: {"t", 2}, parents: [{"t", 0}]}
      iex> sealed = %{{"t", 0} => [%{state: :sealed, start_offset: 0, length: 10}]}
      iex> view = Malachi.Retention.ConsumerMarks.view([root, left, right], sealed)
      iex> commits = %{{"t", 1} => {1, 4}}
      iex> Malachi.Retention.ConsumerMarks.marks(view, commits, :lineage)
      %{{"t", 0} => 0, {"t", 1} => 4, {"t", 2} => 0}
      iex> Malachi.Retention.ConsumerMarks.marks(view, commits, :own)
      %{{"t", 0} => 10, {"t", 1} => 4, {"t", 2} => 0}
      iex> Malachi.Retention.ConsumerMarks.marks(view, %{{"t", 0} => {0, 3}}, :own)
      %{{"t", 0} => 3, {"t", 1} => 0, {"t", 2} => 0}
  """
  @spec marks(view(), Metadata.offsets(), scope()) :: marks()
  def marks(view, commits, scope) do
    {readers, own_only} = readers(view, commits, scope)

    positions =
      for reader <- readers, commit = Map.get(commits, reader.id), into: %{} do
        {reader.id, position(reader, commit)}
      end

    readers
    |> RangeHistory.least_read(positions, view.ends)
    |> Map.merge(Map.new(own_only, &{&1.id, 0}))
  end

  # Who is asked what they have read, and the ranges that count from their own start. A group is done with the
  # ancestors of a range it committed in, but for what that commit says: it goes through them first.
  defp readers(view, _commits, :lineage), do: {view.readers, []}

  defp readers(view, commits, :own) do
    passed = for range <- view.ranges, is_map_key(commits, range.id), id <- range.parents, into: MapSet.new(), do: id

    view.ranges
    |> Enum.reject(&(&1.id in passed))
    |> Enum.split_with(&is_map_key(commits, &1.id))
  end

  # A position past the range's own records names a source its history does not have.
  defp position(reader, commit) do
    {index, _offset} = position = RangeHistory.normalize(commit)
    if index > RangeHistory.own_index(reader), do: {0, 0}, else: position
  end

  @doc """
  Whether a group whose mark for the segment's range is `mark` (`nil` for a range it needs nothing of) has
  read all of `segment`.

  The one place that decides it. Offsets that a segment's span covers but no record holds, the stretches its
  seal declared lost, are never read: a mark among them, with no record after it, has read the segment.

      iex> segment = %{state: :sealed, start_offset: 5, length: 5}
      iex> Enum.map([nil, 4, 9, 10], &Malachi.Retention.ConsumerMarks.read?(segment, &1))
      [true, false, false, true]
      iex> holed = %{state: :sealed, start_offset: 5, length: 5, lost: [{7, 3, :upper_bound}]}
      iex> Enum.map([6, 7], &Malachi.Retention.ConsumerMarks.read?(holed, &1))
      [false, true]
  """
  @spec read?(segment(), non_neg_integer() | nil) :: boolean()
  def read?(_segment, nil), do: true
  def read?(segment, mark), do: unread_offsets(segment, mark) == 0

  @doc """
  The sealed segments of each range that hold something a group with `marks` has not read, oldest first, each
  with the bytes of it that are unread. Records below the range's logical start are nobody's to read.

  A segment read in part counts in proportion to the records left, rounded up: how many bytes each record
  takes is not in the control plane, and counting it whole would hold a topic's backlog up for one segment's
  tail. Records, not offsets: a stretch its seal declared lost holds no bytes anyone reads, so it weighs
  nothing, however large a ceiling counted it.

      iex> segment = %{state: :sealed, start_offset: 0, length: 10, stored_bytes: 100}
      iex> view = Malachi.Retention.ConsumerMarks.view([%{id: {"t", 0}, parents: []}], %{{"t", 0} => [segment]})
      iex> Malachi.Retention.ConsumerMarks.unread(view, %{{"t", 0} => 7})
      %{{"t", 0} => [{segment, 30}]}
      iex> Malachi.Retention.ConsumerMarks.unread(view, %{{"t", 0} => 10})
      %{}
  """
  @spec unread(view(), marks()) :: %{Metadata.range_id() => [{segment(), non_neg_integer()}]}
  def unread(view, marks) do
    for {range_id, mark} <- marks,
        from = from(view, range_id, mark),
        [_ | _] = segments <- [view.sealed |> Map.get(range_id, []) |> Enum.reject(&read?(&1, from))],
        into: %{},
        do: {range_id, Enum.map(segments, &{&1, unread_bytes(&1, from)})}
  end

  @doc "The bytes of everything `unread/2` answered."
  @spec total_bytes(%{Metadata.range_id() => [{segment(), non_neg_integer()}]}) :: non_neg_integer()
  def total_bytes(unread) do
    for {_range_id, segments} <- unread, {_segment, bytes} <- segments, reduce: 0 do
      total -> total + bytes
    end
  end

  @doc """
  How many records a group with `marks` has not read, the active segments included (`tails`), or `:unknown`
  when the end of a range it needs is.

  What is counted is offsets, less the stretches a seal declared lost, what lies below a range's logical start
  and what retention already removed. A produce that failed may have used up an offset no record holds, which
  nothing in the control plane tells.

  The count is an `estimate` when part of it is in a range that holds keys none of the view's `readers` does: an
  ancestor holds the records of every range it split into, so one reader's share of it is at most what is counted.
  A range that merged into a reader is all that reader's. It is one too when a stretch lost among what is unread is
  itself only a ceiling.

      iex> root = %{id: {"t", 0}, parents: []}
      iex> sealed = %{{"t", 0} => [%{state: :sealed, start_offset: 0, length: 50, stored_bytes: 500}]}
      iex> view = Malachi.Retention.ConsumerMarks.view([root], sealed)
      iex> Malachi.Retention.ConsumerMarks.unread_records(view, %{{"t", 0} => 40}, %{{"t", 0} => {50, 100}})
      %{count: 60, estimate: false}
      iex> Malachi.Retention.ConsumerMarks.unread_records(view, %{{"t", 0} => 40}, %{{"t", 0} => {50, :unknown}})
      :unknown
  """
  @spec unread_records(view(), marks(), tails()) :: records() | :unknown
  def unread_records(view, marks, tails) do
    Enum.reduce_while(marks, %{count: 0, estimate: false}, fn {range_id, mark}, acc ->
      case unread_of_range(view, range_id, mark, tails) do
        :unknown ->
          {:halt, :unknown}

        %{count: count, ceiling: ceiling} ->
          estimate = acc.estimate or ceiling or (count > 0 and shared?(view, range_id))
          {:cont, %{count: acc.count + count, estimate: estimate}}
      end
    end)
  end

  # Whether the range holds keys that none of the view's readers does. The readers of a topic never overlap, so what
  # they have of its slice adds up.
  defp shared?(view, range_id) do
    not Enum.any?(view.readers, &(&1.id == range_id)) and
      case Enum.find(view.ranges, &(&1.id == range_id)) do
        nil ->
          true

        range ->
          held =
            for reader <- view.readers,
                do: max(0, min(reader.key_end, range.key_end) - max(reader.key_start, range.key_start))

          Enum.sum(held) < range.key_end - range.key_start
      end
  end

  @doc """
  Where the first record `reader`, a range of the view, has not read is: the range that holds it and its
  offset, going through the range's history in order. `nil` when there is none, or
  when the end of the range it would be in is unknown.

      iex> [root, left] = [%{id: {"t", 0}, parents: []}, %{id: {"t", 1}, parents: [{"t", 0}]}]
      iex> sealed = %{{"t", 0} => [%{state: :sealed, start_offset: 0, length: 10}]}
      iex> view = Malachi.Retention.ConsumerMarks.view([root, left], sealed)
      iex> tails = %{{"t", 1} => {0, 5}}
      iex> Malachi.Retention.ConsumerMarks.first_unread(view, left, %{{"t", 0} => 7, {"t", 1} => 0}, tails)
      {{"t", 0}, 7}
      iex> Malachi.Retention.ConsumerMarks.first_unread(view, left, %{{"t", 0} => 10, {"t", 1} => 2}, tails)
      {{"t", 1}, 2}
      iex> Malachi.Retention.ConsumerMarks.first_unread(view, left, %{{"t", 0} => 10, {"t", 1} => 5}, tails)
      nil
  """
  @spec first_unread(view(), Metadata.range_meta(), marks(), tails()) :: {Metadata.range_id(), non_neg_integer()} | nil
  def first_unread(view, reader, marks, tails) do
    Enum.find_value(RangeHistory.sources(reader), fn range_id ->
      with mark when is_integer(mark) <- Map.get(marks, range_id),
           offset when is_integer(offset) <- first_unread_offset(view, range_id, mark, tails),
           do: {range_id, offset}
    end)
  end

  defp first_unread_offset(view, range_id, mark, tails) do
    from = from(view, range_id, mark)
    unread = view.sealed |> Map.get(range_id, []) |> Enum.reject(&read?(&1, from))

    case Enum.min_by(unread, & &1.start_offset, fn -> nil end) do
      nil -> if tail_records(tails, range_id, from) not in [0, :unknown], do: tail_from(tails, range_id, from)
      segment -> Holes.next_readable(max(from, segment.start_offset), Metadata.lost(segment))
    end
  end

  defp unread_of_range(view, range_id, mark, tails) do
    from = from(view, range_id, mark)
    segments = Map.get(view.sealed, range_id, [])

    case tail_records(tails, range_id, from) do
      :unknown ->
        :unknown

      tail ->
        %{
          count: segments |> Enum.map(&unread_offsets(&1, from)) |> Enum.sum() |> Kernel.+(tail),
          ceiling:
            Enum.any?(segments, &Holes.upper_bound_between?(from, &1.start_offset + &1.length, Metadata.lost(&1)))
        }
    end
  end

  # Never below zero: the end and the mark are read at different times, and a commit may be ahead of the end.
  defp tail_records(tails, range_id, from) do
    case tails do
      %{^range_id => {_start, :unknown}} -> :unknown
      %{^range_id => {_start, tail_end}} -> max(0, tail_end - tail_from(tails, range_id, from))
      _no_active_segment -> 0
    end
  end

  defp tail_from(tails, range_id, from), do: tails |> Map.fetch!(range_id) |> elem(0) |> max(from)

  # Records below the range's logical start are nobody's to read.
  defp from(view, range_id, mark), do: max(mark, Map.get(view.starts, range_id, 0))

  # Only for a segment with something unread, so it holds at least one record.
  defp unread_bytes(segment, from) do
    held = Holes.held(segment.length, Metadata.lost(segment))
    bytes = Metadata.stored_bytes(segment) * unread_offsets(segment, from)
    div(bytes + held - 1, held)
  end

  # The records of `segment` at or after `from`: its offsets there, less those its seal declared lost.
  defp unread_offsets(segment, from) do
    from = max(segment.start_offset, from)
    to = segment.start_offset + segment.length
    max(0, to - from - Holes.lost_between(from, to, Metadata.lost(segment)))
  end
end
