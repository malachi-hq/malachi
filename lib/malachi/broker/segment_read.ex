defmodule Malachi.Broker.SegmentRead do
  @moduledoc """
  Reading one physical range through a `Malachi.Broker.ReadView`: which segment serves an offset, how much of it a
  read may take, which of its copies answer, and what a reader stepped over on the way (`Malachi.Broker.Skip`).

  The consume page (`Malachi.Broker.ConsumePage`) and the record search (`Malachi.Broker.read_source/5`) are built on
  it, so both see the same holes, the same sealed edges and the same floor.
  """

  alias Malachi.Broker
  alias Malachi.Broker.ReadView
  alias Malachi.Broker.ServePath
  alias Malachi.Broker.Skip
  alias Malachi.Broker.StoredRead
  alias Malachi.Log.BatchFrame
  alias Malachi.Log.Holes
  alias Malachi.Log.Record
  alias Malachi.Metadata

  @typedoc "Who a skip is reported to: the range read, and whether the reader began without a position."
  @type reader :: %{:range_id => Metadata.range_id(), :origin => Skip.origin(), optional(atom()) => term()}

  @typedoc "Why offsets of a range are no longer served (`gone/2`)."
  @type gone :: %{logical: non_neg_integer(), ttl_span: Metadata.ttl_span() | nil}

  @doc """
  Reads up to `max_records` of `range_id` from `offset`, answering also the offset the read really started at, which
  is above `offset` when `locate_segment/3` stepped over a hole. The consume path subtracts the two to learn how much
  it skipped: from segment boundaries, never from the gaps between record offsets, which a segment may have by design.
  """
  @spec read_located(ReadView.t(), Metadata.range_id(), non_neg_integer(), pos_integer(), Broker.read_fun()) ::
          {:ok, [Record.t()], non_neg_integer()} | :eof | {:error, term()}
  def read_located(view, range_id, offset, max_records, read_fun) do
    case locate_segment(view, range_id, offset) do
      :eof ->
        :eof

      {:ok, segment} ->
        read_in(view, range_id, segment, offset, max_records, read_fun)
    end
  end

  @doc """
  `read_located/5` in the segment it located. A `read_fun` that may answer whole batches
  (`Malachi.Broker.StoredRead.read_segment/6`) has them handed on as they are, with where the read started.
  """
  @spec read_in(
          ReadView.t(),
          Metadata.range_id(),
          Metadata.segment_meta(),
          non_neg_integer(),
          pos_integer(),
          Broker.read_fun()
        ) ::
          {:ok, [Record.t()], non_neg_integer()}
          | {:inflated, ServePath.reason(), [Record.t()], non_neg_integer()}
          | {:stored, [BatchFrame.header()], non_neg_integer()}
          | :eof
          | {:error, term()}
  def read_in(view, range_id, segment, offset, max_records, read_fun) do
    # Never below the segment's base: `locate_segment/3` steps up when the requested offset falls
    # in a hole, and asking a segment for an offset it never held is not a question it can answer.
    start = max(offset, segment.start_offset)

    case read_budget(view, range_id, segment, start, max_records) do
      :eof -> :eof
      budget -> segment |> read_segment(start, budget, read_fun) |> with_start(start)
    end
  end

  @doc """
  Reads up to `budget` records of `segment` from `start`: an active segment from its primary, a sealed one from the
  first of its copies that serves it.

  A sealed segment holds every offset below its sealed end, and the read only asks for those (see
  `read_budget/5`). So nothing from one is not the end of anything: it is a copy that is gone (retention
  or a heal deleted it after the view that routed this read was taken) or short (a damaged replica). It
  fails the read rather than answering :eof, because the consume path takes :eof from an ancestor as
  "drained" and moves the reader to the next source, past whatever the ancestor's later segments still
  hold, and nothing reports it. Failed, nothing moves; the next read rebuilds its view, and a segment
  really deleted is then stepped over and reported as a skip. An active segment answering nothing is the
  ordinary tail (records not yet durable are not served), and stays :eof.

  A sealed segment takes no more appends, so every copy that holds an offset holds the same record there:
  the read goes to the head of the replica set and, when that copy does not serve it (its broker died, and
  this segment is not the one a failover moved a live copy to the head of; or it is cut short, damaged or
  gone), to the next copy in turn. A copy with records answers the read. Without one, a copy that refused
  fails it (nothing moves, and the next read asks again), so a copy that could not answer never passes for
  a drained one; an empty page stands when a copy answered one and none refused, and when every copy asked
  answered :eof the read is failed as unreadable.

  The copies after the head are asked only on a node this one is connected to (or its own): a call to a
  node it is not connected to costs a connect attempt and a call timeout, on the loop that serves reads,
  for a copy that cannot answer. The head is asked whatever its node, as it always was.
  """
  @spec read_segment(Metadata.segment_meta(), non_neg_integer(), pos_integer(), Broker.read_fun()) ::
          StoredRead.answer() | :eof | {:error, term()}
  def read_segment(%{length: length} = segment, start, budget, read_fun) when is_integer(length) do
    copies = readable_copies(segment.replica_set)
    read_sealed(copies, segment.id, start, budget, read_fun, %{empty: false, refused: nil})
  end

  def read_segment(segment, start, budget, read_fun), do: read_fun.(hd(segment.replica_set), segment.id, start, budget)

  @doc """
  The copies a read of a sealed segment asks, in order, from its replica set: the head whatever its node, then
  the others on a node this one is connected to, since asking one on a node it is not connected to costs a
  connect attempt and a call timeout for a copy that cannot answer. A record search reorders the replica set
  before reading, and asks this which copy is its last chance.
  """
  @spec readable_copies([Metadata.broker()]) :: [Metadata.broker()]
  def readable_copies([head | others]), do: [head | Enum.filter(others, &connected?/1)]

  defp connected?({_name, node}) when is_atom(node), do: node == node() or node in Node.list()
  defp connected?(_local_ref), do: true

  defp read_sealed([], _segment_id, _start, _budget, _read_fun, %{refused: {:error, _reason} = refused}), do: refused
  defp read_sealed([], _segment_id, _start, _budget, _read_fun, %{empty: true}), do: {:ok, []}
  defp read_sealed([], _segment_id, _start, _budget, _read_fun, _seen), do: {:error, :sealed_segment_unreadable}

  defp read_sealed([copy | others], segment_id, start, budget, read_fun, seen) do
    case read_fun.(copy, segment_id, start, budget) do
      {:ok, [_ | _]} = read ->
        read

      {:ok, []} ->
        read_sealed(others, segment_id, start, budget, read_fun, %{seen | empty: true})

      {:stored, _batches} = stored ->
        stored

      {:inflated, _reason, [_ | _]} = inflated ->
        inflated

      # Every copy holds that batch: the reader makes room for it and asks again.
      {:error, {:large_batch, _bytes}} = large ->
        large

      {:error, _reason} = refused ->
        read_sealed(others, segment_id, start, budget, read_fun, %{seen | refused: refused})

      :eof ->
        read_sealed(others, segment_id, start, budget, read_fun, seen)
    end
  end

  defp with_start({:ok, records}, start), do: {:ok, records, start}
  defp with_start({:inflated, reason, records}, start), do: {:inflated, reason, records, start}
  defp with_start({:stored, batches}, start), do: {:stored, batches, start}
  defp with_start(other, _start), do: other

  @doc """
  How many records a read starting at `start` may take from `segment`.

  An active segment is the write head: nothing above its start belongs to anyone else, so the
  caller's budget stands. A sealed segment's length is the control plane's truth about it, and the
  store can hold more: a stale frontend keeps appending through a primary that never heard of the
  seal, so the log grows past the offset where the NEXT segment was opened. Serving that surplus
  hands out offsets the next segment owns, and since the consume cursor moves to the last offset
  served plus one, it lands past the next segment's head without ever delivering it. The surplus
  itself sits at the top of the page, where the cursor never comes back for it. So the read is
  capped at the sealed edge: records a store holds beyond the sealed length are, by contract, not
  part of the log, and the fence on the write side is what keeps them from being acknowledged.
  """
  @spec read_budget(ReadView.t(), Metadata.range_id(), Metadata.segment_meta(), non_neg_integer(), pos_integer()) ::
          pos_integer() | :eof
  def read_budget(view, range_id, %{length: length} = segment, start, max_records) when is_integer(length) do
    remaining = readable_end(view, range_id, segment) - start

    # A non-positive remainder means the read starts at or above the sealed edge, which for a segment
    # `locate_segment/3` handed back can only be a zero-length seal reached through
    # `next_segment_above/2` (which steps over a hole without asking `serves?/2`). An ordinary outcome:
    # a split or a failover can close a segment that was registered and never written. Kept as :eof
    # rather than a zero or negative budget, because a read_fun given one would answer with whatever it
    # holds and undo the cap.
    if remaining > 0, do: min(max_records, remaining), else: :eof
  end

  # An active segment is capped at where the range ends in the view. Records produced after the view was
  # taken are read by the next push (a produce wakes it), so the cap loses nothing; what it rules out is
  # reading through a view taken before a seal reached it, which still shows the segment as active and
  # would otherwise read past the sealed edge into the surplus described above.
  def read_budget(view, range_id, active_segment, start, max_records) do
    remaining = readable_end(view, range_id, active_segment) - start
    if remaining > 0, do: min(max_records, remaining), else: :eof
  end

  @doc "Where what may be read of `segment` ends: its sealed edge, or the end of the range in the view while it is active."
  @spec readable_end(ReadView.t(), Metadata.range_id(), Metadata.segment_meta()) :: non_neg_integer()
  def readable_end(_view, _range_id, %{length: length} = segment) when is_integer(length), do: sealed_end(segment)
  def readable_end(view, range_id, _active_segment), do: view_end(view, range_id)

  @doc """
  Where `range_id` ends as the view saw it, 0 when the frontend never learned an end.
  """
  @spec view_end(ReadView.t(), Metadata.range_id()) :: non_neg_integer()
  def view_end(view, range_id) do
    case ReadView.fetch_end(view, range_id) do
      {:ok, range_end} -> range_end
      :error -> 0
    end
  end

  @doc """
  The earliest offset a range still serves: the higher of the smallest segment start_offset (0 if none)
  and the range's logical start.

  Retention deletes the oldest segments: a contiguous prefix - so a consumer positioned below the first
  stored segment has had its data expired. An operator's purge moves the logical start, which can sit
  inside a segment that is still stored, and a consumer below it is moved past records that are on
  disk but no longer served. Read callers clamp up to this floor (`clamp_to_stored/3`), and the consume
  path reports the difference as `Malachi.Broker.Skip`s, split at the logical start
  (`add_step_skips/7`).
  """
  @spec earliest_offset(ReadView.t(), Metadata.range_id()) :: non_neg_integer()
  def earliest_offset(view, range_id) do
    stored =
      view
      |> ReadView.segments(range_id)
      |> Enum.map(& &1.start_offset)
      |> Enum.min(fn -> 0 end)

    max(stored, ReadView.logical_start(view, range_id))
  end

  @doc """
  The segment of `range_id` serving `offset` (range-relative), or `:eof` past the range's end.

  Segments are meant to tile the offset space, and the control plane enforces it on registration, so
  normally this is just the last segment starting at or below `offset`. It does not assume it,
  because a hole can appear after the fact: retention expires by `sealed_at`, and clocks that
  disagree across nodes can expire a segment while its neighbours on both sides survive; an operator
  can delete one directly. Landing in a hole and answering with the segment BEFORE it would return
  :eof, and the consume cursor stops on :eof rather than advancing, so a single hole wedges every
  consumer of the range permanently. Stepping up to the next segment instead loses only what is
  already gone. Callers read the records' own offsets rather than counting from the one they asked
  for, so a step forward stays consistent.
  """
  @spec locate_segment(ReadView.t(), Metadata.range_id(), non_neg_integer()) :: {:ok, Metadata.segment_meta()} | :eof
  def locate_segment(view, range_id, offset) do
    if offset < 0 or offset >= view_end(view, range_id) do
      :eof
    else
      segments = ReadView.segments(view, range_id)

      below =
        segments
        |> Enum.filter(&(&1.start_offset <= offset))
        |> Enum.sort_by(& &1.start_offset, :desc)

      # Among the segments starting at or below `offset`, the one that actually SERVES it. Checking only
      # the greatest start misses a zero-length seal sharing a start with its successor: the zero-length
      # one can win the sort, serves nothing, and `next_segment_above/2` (strictly greater) cannot see
      # the successor, so the read answers :eof and the range's consumers wedge there permanently.
      case Enum.find(below, &serves?(&1, offset)) do
        nil -> next_segment_above(segments, offset)
        segment -> {:ok, segment}
      end
    end
  end

  @doc """
  One offset past the last one a sealed segment owns. The read budget and `serves?/2` both fence
  on this edge, so they share the arithmetic rather than each encoding it.
  """
  @spec sealed_end(Metadata.segment_meta()) :: non_neg_integer()
  def sealed_end(%{start_offset: start, length: length}) when is_integer(length), do: start + length

  @doc """
  Whether a segment's own extent covers `offset`. An active segment has no recorded length: it is
  the write head, so everything from its start upward is its to serve.
  """
  @spec serves?(Metadata.segment_meta(), non_neg_integer()) :: boolean()
  def serves?(%{length: length} = segment, offset) when is_integer(length) do
    offset < sealed_end(segment)
  end

  def serves?(_active_segment, _offset), do: true

  @doc """
  The last record's assigned offset, falling back to counting from `start` when the store did not
  assign them (a test store, or any reader that predates the assignment). `start` must be where the
  read began, which is above the offset asked for when the read stepped over a hole: counting from the
  offset asked for puts the cursor back inside the hole.
  """
  @spec last_offset([Record.t()], non_neg_integer()) :: non_neg_integer()
  def last_offset(records, start) do
    case List.last(records) do
      %{offset: offset} when is_integer(offset) -> offset
      _unassigned -> start + length(records) - 1
    end
  end

  # The nearest segment starting above `offset`, for a read that landed in a hole (or below the
  # earliest segment still stored, after retention dropped the front of the range).
  defp next_segment_above(segments, offset) do
    case segments |> Enum.filter(&(&1.start_offset > offset)) |> Enum.min_by(& &1.start_offset, fn -> nil end) do
      nil -> :eof
      segment -> {:ok, segment}
    end
  end

  @doc """
  `offset`, or the earliest offset the source still serves when that is higher. Retention deletes the oldest segments and
  a purge moves the logical start, so a position under that floor points at data that is gone or no
  longer served; the consume path reports the difference as skipped.
  """
  @spec clamp_to_stored(ReadView.t(), Metadata.range_id(), non_neg_integer()) :: non_neg_integer()
  def clamp_to_stored(view, range_id, offset), do: max(offset, earliest_offset(view, range_id))

  @doc """
  A record's assigned offset, or, from a store that assigns none, its position counted from where the
  read began (the same fallback `last_offset/2` uses).
  """
  @spec record_offset(Record.t(), non_neg_integer(), non_neg_integer()) :: non_neg_integer()
  def record_offset(%{offset: offset}, _start, _index) when is_integer(offset), do: offset
  def record_offset(_record, start, index), do: start + index

  @doc """
  What tells why offsets of `range_id` are no longer served: where its operator purged it to, and the stretch
  retention removed because every message in it was past its TTL.
  """
  @spec gone(ReadView.t(), Metadata.range_id()) :: gone()
  def gone(view, range_id),
    do: %{logical: ReadView.logical_start(view, range_id), ttl_span: ReadView.ttl_span(view, range_id)}

  @doc """
  The skips for a reader moved from `from` to `to`, split at the source's logical start: what
  lies below the start is `:purged`, what lies at or above it is `:ttl` or `:expired`
  (`add_gone_skips/7`). The rule is by position, not by which floor moved the reader: below the
  start the purge is the cause reported even where retention had already deleted the segments, since
  the operator purged past them anyway, and a purged stretch stays `:purged` after retention reclaims
  its segments and the stored floor rises to meet the start. With no purge (a start of 0) and no TTL the
  whole step is one expired skip, as it always was.
  """
  @spec add_step_skips(
          [Skip.t()],
          reader(),
          Metadata.range_id(),
          Skip.source(),
          non_neg_integer(),
          non_neg_integer(),
          gone()
        ) ::
          [Skip.t()]
  def add_step_skips(skips, page, source_range_id, source, from, to, %{logical: logical, ttl_span: ttl_span}) do
    purged_to = min(max(from, logical), to)

    skips
    |> add_skip(page, source_range_id, source, from, purged_to - from, :purged)
    |> add_gone_skips(page, source_range_id, source, purged_to, to, ttl_span)
  end

  @doc """
  The skips over offsets nothing stores any more: `:ttl` inside the stretch removed for its messages' TTL, and
  `:expired` around it (data retention or an operator removed, or a hole).
  """
  @spec add_gone_skips(
          [Skip.t()],
          reader(),
          Metadata.range_id(),
          Skip.source(),
          non_neg_integer(),
          non_neg_integer(),
          Metadata.ttl_span() | nil
        ) :: [Skip.t()]
  def add_gone_skips(skips, page, source_range_id, source, from, to, nil),
    do: add_skip(skips, page, source_range_id, source, from, to - from, :expired)

  def add_gone_skips(skips, page, source_range_id, source, from, to, {ttl_from, ttl_to}) do
    ttl_from = ttl_from |> max(from) |> min(to)
    ttl_to = ttl_to |> max(ttl_from) |> min(to)

    skips
    |> add_skip(page, source_range_id, source, from, ttl_from - from, :expired)
    |> add_skip(page, source_range_id, source, ttl_from, ttl_to - ttl_from, :ttl)
    |> add_skip(page, source_range_id, source, ttl_to, to - ttl_to, :expired)
  end

  @doc """
  `skips` with one more in front: `offsets` offsets of `source_range_id` from `from` on, or `skips` as they are when
  there are none.
  """
  @spec add_skip(
          [Skip.t()],
          reader(),
          Metadata.range_id(),
          Skip.source(),
          non_neg_integer(),
          non_neg_integer() | :unknown,
          Skip.cause(),
          Holes.bound()
        ) :: [Skip.t()]
  def add_skip(skips, page, source_range_id, source, from, offsets, cause, bound \\ :exact)

  def add_skip(skips, _page, _source_range_id, _source, _from, 0, _cause, _bound), do: skips

  def add_skip(skips, page, source_range_id, source, from, offsets, cause, bound) do
    skip = %Skip{
      range_id: page.range_id,
      source_range_id: source_range_id,
      from: from,
      offsets: offsets,
      origin: page.origin,
      source: source,
      cause: cause,
      bound: bound
    }

    [skip | skips]
  end

  @doc """
  The end of the stretch a sealed segment of `range_id` declared lost around `offset`, and whether its size is
  exact, or `nil` when `offset` is not in one.
  """
  @spec declared_lost(ReadView.t(), Metadata.range_id(), non_neg_integer()) :: {non_neg_integer(), Holes.bound()} | nil
  def declared_lost(view, range_id, offset) do
    Enum.find_value(ReadView.segments(view, range_id), fn segment ->
      Enum.find_value(Metadata.lost(segment), fn
        {from, count, bound} when offset >= from and offset < from + count -> {from + count, bound}
        _elsewhere -> nil
      end)
    end)
  end

  @doc """
  `locate_segment/3`, saying first when `stored` lies in a stretch declared lost when its segment sealed: where that
  stretch ends, and whether its size is exact.
  """
  @spec locate_source(ReadView.t(), Metadata.range_id(), non_neg_integer()) ::
          {:ok, Metadata.segment_meta()} | {:lost, non_neg_integer(), Holes.bound()} | :eof
  def locate_source(view, range_id, stored) do
    case declared_lost(view, range_id, stored) do
      nil -> locate_segment(view, range_id, stored)
      {past, bound} -> {:lost, past, bound}
    end
  end
end
