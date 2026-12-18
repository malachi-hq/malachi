defmodule Malachi.Retention.ConsumerMarks do
  @moduledoc """
  How far a consumer group has read the sealed segments of one topic, from its commits. Pure: the sweep
  (`Malachi.Cluster.Retention`) and whatever else asks what a group still has to read all answer it here, so
  none of them can disagree about it.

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
        from = max(mark, Map.get(view.starts, range_id, 0)),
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
