defmodule Malachi.Broker.ConsumePage do
  @moduledoc """
  One page of a range's **cross-epoch** stream: what its sealed ancestors hold for the range's keyspace slice, oldest
  first, then the range's own records, read through a `Malachi.Broker.ReadView`.

  Pure over the view and the injected `t:Malachi.Broker.read_fun/0`, so whoever holds the view reads the page in its
  own process: the connection of a consume stream (`Malachi.ConsumeStreams`), or the broker for its own reads.

  A page holds either records or whole batches as they are stored, never both. One of batches is of a single segment, so
  it ends where the segment does, or before the first batch that may not be served so: the next page starts there.
  """

  alias Malachi.Broker
  alias Malachi.Broker.ReadView
  alias Malachi.Broker.SegmentRead
  alias Malachi.Broker.ServePath
  alias Malachi.Broker.Skip
  alias Malachi.Broker.StoredRead
  alias Malachi.Keyspace
  alias Malachi.Log.BatchFrame
  alias Malachi.Log.Expiry
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.RangeHistory

  # When one consume read stops once it meets an expired record (`read/5`): after the read of a copy that
  # takes it to this many records, or ten times what was asked for when that is more, or to this many bytes; and the
  # most records it asks a copy for at a time to get across.
  @scan_records 10_000
  @scan_bytes 16 * 1024 * 1024
  @scan_chunk 1_000

  # How many whole expired segments one consume page passes unread. Each costs a walk over the range's segments, so a
  # range that kept thousands of them (a legal hold on a short TTL) would hold a reader for seconds.
  @scan_segments 100

  # How many segments of an ancestor that no copy could read one consume page steps over. Each costs a read of every
  # copy, some of them on other nodes.
  @unreadable_segments 10

  @typedoc """
  A page `read/5` read: its records with their positions, where the next page starts, what it skipped,
  and

    * `more?` - whether the view may still hold records past `next`. A page with none can have stopped only because it
      had walked over enough expired ones, or enough segments no copy could read; the reader goes on from `next` instead
      of waiting for a produce.
    * `dropped` - the expired records it left out, newest first, as `{position, how_many}` from that position on.
    * `batches` - the whole batches of a page that holds no `records`, all of the source `next` is in; `skip` is how many
      records at the front of the first the reader is already past.
    * `count` - the records it brings the reader, whichever way it holds them.
    * `inflated` - why its records do not travel in the batches they are stored in, `nil` when nobody asked.
  """
  @type t :: %{
          records: [{Metadata.position(), Record.t()}],
          next: Broker.consume_cursor(),
          skips: [Skip.t()],
          more?: boolean(),
          dropped: [{Metadata.position(), pos_integer()}],
          batches: [BatchFrame.header()],
          skip: non_neg_integer(),
          count: non_neg_integer(),
          inflated: ServePath.reason() | nil
        }

  @typedoc """
  How much a page may bring. `max_bytes` stops it from asking a copy for more once its records weigh that much, and does
  not cut what the last read brought (`cut/4`). `credit` is for a reader that can wait: a page that would start with a
  whole batch of more records than that is not read, and answers `{:error, {:credit, records}}` with what it takes.
  """
  @type limit :: {:max_bytes, pos_integer()} | {:credit, pos_integer()}

  @doc """
  Reads one page of `range_id`'s history from `cursor`, up to `max_records` records.

  A record whose TTL has passed (`Malachi.Log.Expiry`, by the clock of the view) is left out and the page goes on past
  it. A sealed segment whose records have all expired is passed without being read, and one with no TTL in it is not
  looked at. From the first expired record on, a call stops once it has walked over ten times `max_records` records (at
  least #{@scan_records}) or #{div(@scan_bytes, 1_048_576)} MiB, and it passes at most #{@scan_segments} whole segments,
  so a long expired stretch costs several short pages, with `next` moved, rather than one long read. The same holds for
  an ancestor's segments that no copy that answered could read: the page goes on at the next segment, and stops after
  #{@unreadable_segments} of them.

  Both limits are looked at between reads of a copy, so the last read can pass them. One read asks for up to
  #{@scan_chunk} records (or `max_records`, when that is more), fewer when records of the size met so far would pass
  the byte limit: large records right after small expired ones are read, and mostly dropped, past it.

  `read_fun` is a `t:Malachi.Broker.read_fun/0`, or a function that answers one given what there is to read
  (`t:Malachi.Broker.StoredRead.offer/0`), for a reader that takes whole batches. The first batch of a page comes whole
  even past `max_records`.

  The options are the page's limits (`t:limit/0`). A read that answers `{:error, {:large_batch, bytes}}` (`Malachi.Broker.StoredRead`) ends a
  page that already has records, which the next page takes up from there, and fails one that has none.
  """
  @spec read(
          ReadView.t(),
          Metadata.range_id(),
          Broker.consume_cursor(),
          pos_integer(),
          Broker.read_fun() | (StoredRead.offer() -> Broker.read_fun()),
          [limit()]
        ) ::
          {:ok, t()} | {:error, term()}
  def read(%ReadView{} = view, range_id, cursor, max_records, read_fun, limits \\ [])
      when is_integer(max_records) and max_records > 0 do
    range = ReadView.range(view, range_id)

    cond do
      is_nil(range) ->
        {:error, :no_such_range}

      ReadView.unrecovered?(view, range_id) or ReadView.horizon_pending?(view, range_id) ->
        {:error, :metadata_unavailable}

      true ->
        {index, offset} = RangeHistory.normalize(cursor)

        page = %{
          view: view,
          range_id: range_id,
          sources: history_sources(range_id, range),
          max_records: max_records,
          max_bytes: Keyword.get(limits, :max_bytes, :infinity),
          credit: Keyword.get(limits, :credit, :infinity),
          range: range,
          read_fun: if(is_function(read_fun, 1), do: read_fun, else: fn _offer -> read_fun end),
          origin: cursor_origin(cursor),
          now_ms: ReadView.now_ms(view)
        }

        read = %{
          acc: [],
          batches: [],
          skip: 0,
          count: 0,
          bytes: 0,
          inflated: nil,
          skips: [],
          dropped: [],
          chunk: max_records,
          walked: nil,
          passed: 0,
          unreadable: 0
        }

        consume_page(page, index, offset, read)
    end
  end

  @doc """
  `page` of `range_id` cut to its first `keep` records: it ends right after the last one kept, and says only what the
  reader passed on the way there. The rest is the next page's to say.
  """
  @spec cut(ReadView.t(), Metadata.range_id(), t(), pos_integer()) :: t()
  def cut(%ReadView{} = view, range_id, page, keep) do
    records = Enum.take(page.records, keep)
    {{index, offset} = last, _record} = List.last(records)
    sources = view |> ReadView.range(range_id) |> RangeHistory.sources()
    source_index = fn skip -> Enum.find_index(sources, &(&1 == skip.source_range_id)) end

    %{
      page
      | records: records,
        count: keep,
        next: {index, offset + 1},
        skips: Enum.filter(page.skips, &({source_index.(&1), &1.from} < last)),
        more?: true,
        dropped: Enum.filter(page.dropped, fn {position, _count} -> position < last end)
    }
  end

  # The ordered sources for a range's history: each sealed ancestor (its records filtered to the
  # target range's slice), then the range itself (no filter).
  defp history_sources(range_id, range) do
    Enum.map(RangeHistory.sources(range), fn
      ^range_id -> {range_id, nil}
      ancestor_id -> {ancestor_id, range}
    end)
  end

  # Whether a reader began without a position (`:start`: a new group, or a child range after a split,
  # which starts over its ancestors) or resumed from one it held. `RangeHistory.normalize/1` erases the
  # difference, and only the second kind of reader can have fallen behind retention.
  defp cursor_origin(:start), do: :start
  defp cursor_origin({_source_index, _source_offset}), do: :cursor

  defp in_slice?(record, range), do: Keyspace.owns?(range, record.key)

  # What a page takes from one read: the records in the slice (`filter_range`, nil for a range's own
  # records) that have not expired at `now_ms` (nil for a segment with no TTL in it), at most `room` of them, the
  # expired ones left out on the way, and where the cursor goes next. When the read held more records to take
  # than the page has room for, the cursor stops right after the last one taken, so the rest
  # are the next page's. Otherwise it moves past everything the read returned, from the records' own
  # offsets, not from the offset that was asked for: the read can start ABOVE the request when it steps
  # over a hole left by retention or an operator, and counting from the request would put the cursor
  # back inside that hole, re-delivering what was already returned and never getting past it. `start` is
  # where the read began, which a store that assigns no offsets counts from.
  defp take_page(records, filter_range, now_ms, room, start) do
    in_slice = for {record, index} <- Enum.with_index(records), in_page?(record, filter_range), do: {record, index}
    {expired, live} = if any_expired?(records, now_ms), do: split_expired(in_slice, now_ms), else: {[], in_slice}

    with_offsets = fn kept ->
      Enum.map(kept, fn {record, index} -> {record, SegmentRead.record_offset(record, start, index)} end)
    end

    if length(live) > room do
      taken = Enum.take(live, room)
      {last, last_index} = List.last(taken)
      passed = Enum.take_while(expired, fn {_record, index} -> index < last_index end)
      {with_offsets.(taken), with_offsets.(passed), SegmentRead.record_offset(last, start, last_index) + 1}
    else
      {with_offsets.(live), with_offsets.(expired), SegmentRead.last_offset(records, start) + 1}
    end
  end

  # Most pages hold nothing expired, and are handed on as they are.
  defp any_expired?(_records, nil), do: false
  defp any_expired?([], _now_ms), do: false
  defp any_expired?([%{headers: []} | rest], now_ms), do: any_expired?(rest, now_ms)
  defp any_expired?([record | rest], now_ms), do: Expiry.expired?(record, now_ms) or any_expired?(rest, now_ms)

  defp split_expired(indexed, now_ms),
    do: Enum.split_with(indexed, fn {record, _index} -> Expiry.expired?(record, now_ms) end)

  defp in_page?(_record, nil), do: true
  defp in_page?(record, range), do: in_slice?(record, range)

  # Accumulates across sources up to `max_records` and tails the self source (the last one): when self
  # yields :eof it pauses there, so a later produce is picked up on the next call. Ancestors (filtered to
  # the target slice) are drained then skipped. A cursor's source_index past the end (e.g. a forged/stale
  # client cursor) has nothing to read: pause here rather than crash, mirroring how an out-of-range offset
  # yields :eof gracefully.
  #
  # `page` holds what is fixed for the whole call (the read view, sources, budget, read_fun, the clock's reading, and
  # the consumed range and the reader's origin, which label the skips). `read` is what the call gathered so far: the
  # records (`acc`), the skips and the expired records left out (`dropped`), all newest first, the `count` of the
  # records and their `bytes` (measured only while the page may read on), how many the next read asks for (`chunk`),
  # what was walked over since the first expired record (`walked`, nil before it) and how many whole segments were
  # passed unread (`passed`) or stepped over because no copy could read them (`unreadable`). A page of whole batches
  # gathers them instead (`batches`, newest first, and the `skip` of the first), and one of records why they are not
  # (`inflated`, from its first read).
  defp consume_page(%{sources: sources}, index, offset, read) when index >= length(sources),
    do: consumed(read, {index, offset}, false)

  defp consume_page(page, index, offset, read) do
    last_index = length(page.sources) - 1
    {source_range_id, filter_range} = Enum.at(page.sources, index)
    # Skip data retention expired: never read below the range's earliest available offset, so a
    # consumer whose position was deleted advances to the earliest data still stored (at-least-once).
    stored = SegmentRead.clamp_to_stored(page.view, source_range_id, offset)

    at = %{
      index: index,
      id: source_range_id,
      slice: filter_range,
      source: if(index == last_index, do: :self, else: :ancestor),
      offset: offset,
      stored: stored,
      gone: SegmentRead.gone(page.view, source_range_id)
    }

    case SegmentRead.declared_lost(page.view, source_range_id, stored) do
      nil ->
        consume_stored(page, at, read)

      # The stretch holding `stored` was declared lost when its segment sealed: nothing there can be read, so the
      # reader steps over exactly that stretch and is told so, and goes on reading the records past it.
      {past, bound} ->
        read = stepped(read, page, at, stored)
        skips = SegmentRead.add_skip(read.skips, page, source_range_id, at.source, stored, past - stored, :lost, bound)
        consume_page(page, index, past, %{read | skips: skips})
    end
  end

  defp consumed(read, next, more?) do
    {:ok,
     %{
       records: Enum.reverse(read.acc),
       next: next,
       skips: Enum.reverse(read.skips),
       more?: more?,
       dropped: read.dropped,
       batches: Enum.reverse(read.batches),
       skip: read.skip,
       count: read.count,
       inflated: read.inflated
     }}
  end

  # The skips of the reader moved from where it asked to read (`at.offset`) to `to`.
  defp stepped(read, page, at, to),
    do: %{read | skips: SegmentRead.add_step_skips(read.skips, page, at.id, at.source, at.offset, to, at.gone)}

  defp consume_stored(page, at, read) do
    case SegmentRead.locate_segment(page.view, at.id, at.stored) do
      :eof ->
        consume_drained(page, at, read)

      {:ok, segment} ->
        if all_expired?(segment, page.now_ms),
          do: pass_segment(page, at, read, segment),
          else: consume_segment(page, at, read, segment)
    end
  end

  defp all_expired?(segment, now_ms) do
    case Metadata.expiry(segment) do
      {:all, latest} -> latest <= now_ms
      _some_or_none -> false
    end
  end

  # Every record of `segment` has expired, by what its seal says: the reader goes on past it and it is never opened.
  defp pass_segment(page, at, read, segment) do
    start = max(at.stored, segment.start_offset)
    past = SegmentRead.sealed_end(segment)
    read = stepped(read, page, at, start)
    read = %{read | dropped: [{{at.index, start}, past - start} | read.dropped], passed: read.passed + 1}

    if read.passed >= @scan_segments,
      do: consumed(read, {at.index, past}, true),
      else: consume_page(page, at.index, past, read)
  end

  # Every read asks for a whole page, not for what is left of this one: on an ancestor most of what a
  # read returns can belong to the sibling slice, and asking for the remainder made each read smaller
  # as the page filled, down to one record per call (a call that can go to a remote primary, and runs
  # in the broker loop for a fetch). What the page takes is cut to what is left of it below.
  defp consume_segment(page, at, read, segment) do
    read_fun = page.read_fun.(offer(page, at, read, segment))

    # `start` is where the read really began: above `offset` by the clamp and by any hole `locate_segment/3` stepped
    # over, both of them missing segments.
    case SegmentRead.read_in(page.view, at.id, segment, at.stored, read.chunk, read_fun) do
      {:ok, [_ | _] = records, start} ->
        consume_records(page, at, read, segment, records, start)

      {:inflated, reason, records, start} ->
        consume_records(page, at, %{read | inflated: read.inflated || reason}, segment, records, start)

      {:stored, [], _start} ->
        consumed(read, {at.index, at.offset}, true)

      {:stored, batches, start} ->
        consume_batches(page, at, read, segment, batches, start)

      {:error, {:large_batch, _bytes}} when read.count > 0 ->
        consumed(read, {at.index, at.offset}, true)

      {:error, _reason} = error ->
        error

      :eof ->
        consume_drained(page, at, read)

      {:ok, [], start} ->
        consume_unreadable(page, at, read, segment, start)
    end
  end

  defp offer(page, at, read, segment) do
    %{
      segment: segment,
      reader: page.range,
      source: ReadView.slice(page.view, at.id),
      floor: ReadView.logical_start(page.view, at.id),
      ceiling: SegmentRead.readable_end(page.view, at.id, segment),
      take: take(read),
      bytes: read.bytes
    }
  end

  defp take(%{count: 0}), do: :any
  defp take(%{batches: [_ | _]}), do: :stored
  defp take(_holds_records), do: :records

  defp consume_records(page, at, read, segment, records, start) do
    read = stepped(read, page, at, start)
    now_ms = if Metadata.expiry(segment) == :none, do: nil, else: page.now_ms
    {kept, expired, next_offset} = take_page(records, at.slice, now_ms, page.max_records - read.count, start)

    read =
      read |> took(at.index, kept, expired) |> walked(page, records, length(kept), expired) |> weighed(page, kept)

    if read.count >= page.max_records or read.bytes >= page.max_bytes or walked_enough?(read.walked, page),
      do: consumed(read, {at.index, next_offset}, true),
      else: consume_page(page, at.index, next_offset, read)
  end

  # The batches of a read are the page's as they are: the reader that offered to take them had them judged one by one.
  defp consume_batches(page, at, read, segment, [first | _] = batches, start) do
    skip = max(0, start - first.base_offset)

    if read.count == 0 and first.count - skip > page.credit do
      {:error, {:credit, first.count - skip}}
    else
      last = List.last(batches)
      next_offset = BatchFrame.end_offset(last)
      read = stepped(read, page, at, start)

      read = %{
        read
        | batches: Enum.reverse(batches, read.batches),
          skip: if(read.count == 0, do: skip, else: read.skip),
          count: read.count - skip + (batches |> Enum.map(& &1.count) |> Enum.sum()),
          bytes: read.bytes + (batches |> Enum.map(&ServePath.weight/1) |> Enum.sum())
      }

      segment_end = SegmentRead.readable_end(page.view, at.id, segment)

      if next_offset < segment_end and room_for_another?(page, read, last),
        do: consume_segment(page, %{at | offset: next_offset, stored: next_offset}, wanting_rest(read, page), segment),
        else: consumed(read, {at.index, next_offset}, true)
    end
  end

  # Batches of one producer tend to be alike: a page with no room for another like its last one ends without reading the
  # next only to leave it out.
  defp room_for_another?(page, read, last),
    do: page.max_records - read.count >= last.count and page.max_bytes - read.bytes >= ServePath.weight(last)

  defp wanting_rest(read, page), do: %{read | chunk: page.max_records - read.count}

  defp took(read, index, kept, expired) do
    %{
      read
      | acc: Enum.reverse(Enum.map(kept, fn {record, offset} -> {{index, offset}, record} end)) ++ read.acc,
        count: read.count + length(kept),
        dropped: Enum.reduce(expired, read.dropped, fn {_record, offset}, all -> [{{index, offset}, 1} | all] end)
    }
  end

  # A page with no byte limit, or already full of records, has no use for the measure.
  defp weighed(read, %{max_bytes: :infinity}, _kept), do: read
  defp weighed(%{count: count} = read, %{max_records: max}, _kept) when count >= max, do: read

  defp weighed(read, _page, kept),
    do: %{read | bytes: read.bytes + (kept |> Enum.map(&elem(&1, 0)) |> Record.encoded_size_all())}

  # Nothing is measured until a page meets an expired record. From there on, a read that brought nothing to keep makes
  # the next one twice as large, up to `@scan_chunk` records and to what is left of the byte limit by the size of the
  # records met so far (an estimate: the ones ahead can be larger): a page of one record must not cross an expired
  # stretch one read at a time.
  defp walked(%{walked: nil} = read, _page, _records, _kept, []), do: read

  defp walked(read, page, records, kept, _expired) do
    before = read.walked || %{records: 0, bytes: 0}
    walked = %{records: before.records + length(records), bytes: before.bytes + Record.encoded_size_all(records)}
    wanted = if kept > 0, do: page.max_records, else: max(read.chunk, min(read.chunk * 2, @scan_chunk))
    average = max(1, div(walked.bytes, walked.records))
    %{read | walked: walked, chunk: max(1, min(wanted, div(@scan_bytes - walked.bytes, average)))}
  end

  defp walked_enough?(nil, _page), do: false

  defp walked_enough?(walked, page),
    do: walked.records >= max(10 * page.max_records, @scan_records) or walked.bytes >= @scan_bytes

  # A sealed segment holds the records asked for, and no copy that answered could read them: the frames are damaged in
  # each. In an ancestor the reader goes on at the next segment, and is told of the rest of this one, a ceiling on what
  # it lost: records past the damage may be intact, and a copy on a node that did not answer may hold them all. The
  # range's own records are not left behind: the page pauses.
  defp consume_unreadable(page, %{source: :ancestor} = at, %{batches: []} = read, %{length: length} = segment, start)
       when is_integer(length) do
    past = SegmentRead.sealed_end(segment)
    read = stepped(read, page, at, start)
    skips = SegmentRead.add_skip(read.skips, page, at.id, at.source, start, past - start, :lost, :upper_bound)
    read = %{read | skips: skips, unreadable: read.unreadable + 1}

    if read.unreadable >= @unreadable_segments,
      do: consumed(read, {at.index, past}, true),
      else: consume_page(page, at.index, past, read)
  end

  defp consume_unreadable(page, at, read, _segment, _start), do: consume_drained(page, at, read)

  # :eof, or nothing readable: this source is drained. Advance to the next ancestor, or
  # pause on the self source so records produced later tail in on a subsequent call. A page of whole batches is of one
  # source, which gives its batches their positions, so it ends here and the next page advances.
  #
  # A purge can put an ancestor's floor at its very end, so the clamp itself is a skip here too;
  # what the ancestor still owed past the floor is counted from it.
  defp consume_drained(_page, %{source: :ancestor} = at, %{batches: [_ | _]} = read),
    do: consumed(read, {at.index, at.offset}, true)

  defp consume_drained(page, %{source: :ancestor, stored: stored} = at, read) do
    read =
      case unread_remainder(page.view, at.id, stored) do
        :unknown ->
          read = stepped(read, page, at, stored)
          %{read | skips: SegmentRead.add_skip(read.skips, page, at.id, at.source, stored, :unknown, :expired)}

        remainder ->
          stepped(read, page, at, stored + remainder)
      end

    consume_page(page, at.index + 1, 0, read)
  end

  # The pause cursor carries the clamp, so a reader whose position expired has moved past it
  # even on a page with no records, and that is a skip it was handed.
  defp consume_drained(page, %{source: :self, stored: stored} = at, read),
    do: read |> stepped(page, at, stored) |> consumed({at.index, stored}, false)

  # What an exhausted ancestor still owed a reader positioned at `offset`: the offsets between the end
  # of what is stored and the ancestor's end. Zero for an ancestor read to its end, which is how a reader
  # normally leaves one; positive when retention removed its tail or all of it, the way data is skipped
  # that neither clamp sees, because with nothing stored there is no floor to clamp to.
  #
  # The ancestor's end is this frontend's `offsets` entry. After a restart it is seeded from the stored
  # segments, so an ancestor with none left has no entry: a reader that held a position inside it may
  # have lost what was past that position, and `:unknown` says so. A reader starting from offset 0 held
  # no position, and an ancestor that never held a record looks exactly the same, so that is 0. An ancestor whose
  # last segments went for their messages' TTL still says where it ended: nothing else was removed past that stretch,
  # or the control plane would have forgotten it.
  defp unread_remainder(view, range_id, offset) do
    segments = ReadView.segments(view, range_id)

    case ReadView.fetch_end(view, range_id) do
      {:ok, range_end} ->
        # Every segment of an ancestor is sealed: a split or a merge is refused while the range still
        # has an active segment, so each one here has the length its end is computed from.
        max(0, range_end - max(offset, stored_end(segments)))

      :error when segments == [] ->
        case ReadView.ttl_span(view, range_id) do
          {_from, range_end} -> max(0, range_end - offset)
          nil when offset > 0 -> :unknown
          nil -> 0
        end

      :error ->
        0
    end
  end

  # Where the last of an ancestor's segments, all of them sealed, ends.
  defp stored_end(segments), do: segments |> Enum.map(&SegmentRead.sealed_end/1) |> Enum.max(fn -> 0 end)
end
