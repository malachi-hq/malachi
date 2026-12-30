defmodule Malachi.ConsumeStreams do
  @moduledoc """
  The consume streams one connection holds (`Malachi.Wire` keys 39 and 30), as NorthGuard's broker pushes
  records to a consumer on a stream, each with its offset, and the consumer's read ack says what it has read
  and can move its window (meetup transcript, 562 to 569).

  A stream is bound to one range and opened where the range is read (`Malachi.BrokerServer.open_consume/4`:
  where its active segment is led, or anywhere while it has none), from a position in the range's history.
  The broker never reads for it: it hands the connection a view of the range (`Malachi.Broker.ReadView`)
  when the stream opens and each time the range's durable records grow past what the stream read, and the
  connection reads through it and pushes `records` pages, each carrying the position of every record and of
  the page's end. The connection keeps the view, so a wake that changed nothing in it but the range's end
  carries only that end (`Malachi.Broker.view_epoch/1`). A view reaches only as far as the range's durable
  end (`Malachi.Broker.durable_end/2`): every record whose produce the serving frontend acknowledged is below
  it (one acknowledged through another node's in-process `Malachi.BrokerServer.produce/3` follows once its
  segment seals or a later produce is answered here), and nothing a seal could later cut off is, so no
  offset a consumer read is ever reused. It can include records whose produce was answered with an error
  (one that timed out but landed, or a tail a failover's seal kept), which a producer that sends them again
  delivers twice: delivery is at least once.
  A page holds at most `max` records and about `max_bytes` bytes, and always one record however large, so
  the byte limit is a soft one; both are capped by the server. One page is read per message, so each goes
  out before the next is read.

  Batches go out as they are stored, unopened, when every record in them is the consumer's to read
  (`Malachi.Broker.ServePath`). A page then starts with the batch that holds the stream's position and says how many of
  its records the consumer is past, and that first batch goes whole even past `max`.

  A message whose TTL has passed is not pushed (`Malachi.Log.Expiry`). A page that found only such messages goes out
  empty, with the position past them, so that the consumer can acknowledge it.

  The window is credit in records: the stream holds at most `window` records pushed and not yet acked.
  A `consume_ack` names the position the consumer read up to, which frees every page whose last record ends
  at or before it (the position after that record, or the page's end, which can lie further on), and may
  set a new window. A whole batch is never split to fit the window: one of more records than the credit left waits until
  the consumer has acked enough for it, or everything, and then goes out. A stream caught up on its view asks the broker to wake it once the range's durable
  records end past that view (`Malachi.BrokerServer.arm_consume/3`); a stream without credit waits for an
  ack, and reads its view again then. Before each page the consume permission is checked again: a stream
  that lost it is answered with the refusal and closed.

  When the range moves on (a split or merge retires it, or its next active segment opens on another node)
  or the broker that served it goes down, the stream is answered with a `moved` push and closed; a roll
  that keeps the range here does not move it. Positions carry over to a split's children, so the consumer
  opens there from the position it acked (`Malachi.Wire`).

  Every page read (`read_page/7`, for a push and for a `fetch_range` answer alike) runs in a
  `malachi.consume` span (OpenTelemetry) carrying `malachi.topic` and `malachi.records`, or `malachi.error`,
  and a page read emits `[:malachi, :consume]` (`Malachi.Telemetry.consume/2`) with its record count.

  Pure but for the reads, the broker calls, the skip reports and the telemetry: messages in, pushes and the
  next state out.
  """

  require OpenTelemetry.Tracer, as: Tracer

  alias Malachi.Broker
  alias Malachi.Broker.ConsumePage
  alias Malachi.Broker.ReadView
  alias Malachi.Broker.SealedReads
  alias Malachi.Broker.Skip
  alias Malachi.Broker.StoredRead
  alias Malachi.BrokerServer
  alias Malachi.ConsumeLimits
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Metrics.ConsumeCounters
  alias Malachi.Position
  alias Malachi.Retention.SkipReporter
  alias Malachi.StreamMoves
  alias Malachi.Telemetry
  alias Malachi.Wire
  alias Malachi.Wire.Batch

  # A read that failed (an unreachable segment primary, a storage error) is tried again after this long,
  # from a fresh view, rather than at once and in a loop.
  @retry_ms 200

  defstruct streams: %{}, by_token: %{}, brokers: %{}

  @typedoc "A position in a range's history, `{source_index, offset}` (see `Malachi.Wire`)."
  @type position :: {non_neg_integer(), non_neg_integer()}

  @typedoc "One open stream."
  @type stream :: %{
          id: pos_integer(),
          corr: non_neg_integer(),
          broker: GenServer.server(),
          broker_pid: pid(),
          topic: String.t(),
          range_id: Metadata.range_id(),
          token: reference(),
          position: position(),
          window: pos_integer(),
          max: pos_integer(),
          max_bytes: pos_integer(),
          accept: [Batch.codec()],
          in_flight: non_neg_integer(),
          needs: non_neg_integer(),
          waits_room: boolean(),
          pages: :queue.queue({position(), pos_integer()}),
          view: ReadView.t() | nil,
          base: ReadView.t() | nil,
          reporter: atom() | pid() | nil,
          allowed: (-> :ok | {:error, atom()})
        }

  @type t :: %__MODULE__{
          streams: %{pos_integer() => stream()},
          by_token: %{reference() => pos_integer()},
          brokers: StreamMoves.brokers()
        }

  @typedoc "What a step leaves for the connection to write: frames, each already a whole response frame."
  @type frames :: [binary()]

  @doc "No stream open yet."
  @spec new() :: t()
  def new, do: %__MODULE__{}

  @doc """
  Records a stream the broker opened under `id` (`token`, `broker_pid` and the resolved `position`, from
  `Malachi.BrokerServer.open_consume/4`). Its first view arrives as a message (`handle_message/2`).
  """
  @spec open(t(), map()) :: t()
  def open(%__MODULE__{} = state, %{id: id, token: token, broker_pid: broker_pid} = opened) do
    stream =
      opened
      |> Map.take([
        :id,
        :corr,
        :broker,
        :broker_pid,
        :topic,
        :range_id,
        :token,
        :position,
        :window,
        :max,
        :max_bytes,
        :accept,
        :allowed
      ])
      |> Map.merge(%{
        in_flight: 0,
        needs: 0,
        pages: :queue.new(),
        view: nil,
        base: nil,
        reporter: nil,
        waits_room: false
      })

    %{
      state
      | streams: Map.put(state.streams, id, stream),
        by_token: Map.put(state.by_token, token, id),
        brokers: StreamMoves.watch(state.brokers, broker_pid)
    }
  end

  @doc """
  A `consume_ack`: the consumer read everything before `position`, which frees the pages that end at or
  before it, and asks for `window` records of credit (0 leaves the window as it is). The stream then reads
  again with the credit it has. `{:unknown, stream_id}` for a stream this connection does not hold.
  """
  @spec ack(t(), pos_integer(), position(), non_neg_integer()) :: {t(), frames()} | {:unknown, pos_integer()}
  def ack(%__MODULE__{} = state, stream_id, position, window) do
    case Map.fetch(state.streams, stream_id) do
      {:ok, stream} ->
        {pages, freed} = free_pages(stream.pages, position, 0)
        window = if window > 0, do: window, else: stream.window
        read(state, %{stream | pages: pages, in_flight: stream.in_flight - freed, window: window})

      :error ->
        {:unknown, stream_id}
    end
  end

  # Pages leave in the order they were pushed, so the oldest is the first to check. A page is freed by an
  # ack at or past its last record's end (the position right after it), so a consumer that acks what it read
  # frees it as one that acks the page's end does: the end can lie further on, past records of a sibling's
  # slice or at the start of the next source.
  defp free_pages(pages, position, freed) do
    case :queue.peek(pages) do
      {:value, {records_end, count}} when records_end <= position ->
        free_pages(:queue.drop(pages), position, freed + count)

      _later_or_empty ->
        {pages, freed}
    end
  end

  @doc """
  Folds a message the connection received into the streams: a view to read from, a move, a broker that went
  down, or a read to try again. `:no` for a message that belongs to none of them.
  """
  @spec handle_message(t(), term()) :: {t(), frames()} | :no
  def handle_message(%__MODULE__{} = state, {:consume_wake, token, wake, reporter}) do
    case Map.fetch(state.by_token, token) do
      {:ok, id} -> read(state, %{woken(Map.fetch!(state.streams, id), wake) | reporter: reporter})
      :error -> :no
    end
  end

  def handle_message(%__MODULE__{} = state, {:stream_moved, token, reason, targets}) do
    case Map.fetch(state.by_token, token) do
      {:ok, id} ->
        stream = Map.fetch!(state.streams, id)
        {drop(state, stream), [StreamMoves.moved_frame(stream.id, stream.corr, stream.topic, reason, targets)]}

      :error ->
        :no
    end
  end

  def handle_message(%__MODULE__{brokers: brokers} = state, {:DOWN, ref, :process, _pid, _reason})
      when is_map_key(brokers, ref) do
    {broker_pid, brokers} = StreamMoves.down(brokers, ref)
    gone = for {_id, %{broker_pid: ^broker_pid} = stream} <- state.streams, do: stream
    state = Enum.reduce(gone, %{state | brokers: brokers}, &drop(&2, &1))

    {state, Enum.map(gone, &StreamMoves.moved_frame(&1.id, &1.corr, &1.topic, :restarted, [{&1.range_id, nil}]))}
  end

  # The next page of a stream that had credit left after its last one: one page per message, so each page
  # is written before the next is read, and the connection's other messages and frames come in between.
  def handle_message(%__MODULE__{} = state, {:consume_continue, id}) do
    case Map.fetch(state.streams, id) do
      {:ok, stream} -> read(state, stream)
      :error -> {state, []}
    end
  end

  def handle_message(%__MODULE__{} = state, {:consume_retry, id}) do
    case Map.fetch(state.streams, id) do
      {:ok, stream} ->
        BrokerServer.refresh_consume(stream.broker, stream.token)
        {state, []}

      :error ->
        {state, []}
    end
  end

  def handle_message(%__MODULE__{} = state, {:consume_room, id}) do
    case Map.fetch(state.streams, id) do
      {:ok, stream} -> read(state, %{stream | waits_room: false})
      :error -> {state, []}
    end
  end

  def handle_message(%__MODULE__{} = state, {:sealed_read_due, key, due}) do
    SealedReads.expire(key, due)
    {state, []}
  end

  def handle_message(%__MODULE__{}, _other), do: :no

  # A wake hands the stream either a view of its range, which it keeps (`base`), or only where the range's
  # durable records now end, when the broker already handed it the view of that epoch: it reads its kept
  # view up to that end. A stream never holds `{:unchanged, _}` without a view kept, since the broker sends
  # a view first.
  defp woken(stream, %ReadView{} = view), do: %{stream | view: view, base: view}

  defp woken(%{base: %ReadView{} = base} = stream, {:unchanged, durable_end}),
    do: %{stream | view: ReadView.put_end(base, stream.range_id, durable_end)}

  @doc "Closes a stream the client is done with. `:unknown` for one this connection does not hold."
  @spec close(t(), pos_integer()) :: {:ok, t()} | :unknown
  def close(%__MODULE__{} = state, stream_id) do
    case Map.fetch(state.streams, stream_id) do
      {:ok, stream} ->
        :ok = BrokerServer.close_stream(stream.broker, stream.token)
        {:ok, drop(state, stream)}

      :error ->
        :unknown
    end
  end

  @doc "Whether this connection holds stream `stream_id`."
  @spec holds?(t(), pos_integer()) :: boolean()
  def holds?(%__MODULE__{streams: streams}, stream_id), do: is_map_key(streams, stream_id)

  @doc "Whether any stream is open: a connection that consumes is never idle while it waits for records."
  @spec open?(t()) :: boolean()
  def open?(%__MODULE__{streams: streams}), do: streams != %{}

  @doc """
  One page of `range_id` from `position`, read through `view` (what a `records` push and a `fetch_range`
  answer carry, see `Malachi.Wire.encode_page/1`, and `records_end`, the position right after its last
  record): at most `max` records and about `max_bytes` bytes, always one record when the range holds one.
  `{:ok, page, count}` with `count` records, the skips are reported to `reporter`
  (`Malachi.Retention.SkipReporter`), or `{:error, reason}` for a read that failed, `:overloaded` when the node has no
  memory left for the large batch it needs (`Malachi.ConsumeLimits`), which a later try may find. Traced and counted as
  the moduledoc says. A sealed segment read on the way is closed before this answers.

  `accept` is the codecs the reader takes, `none` always among them.
  """
  @spec read_page(ReadView.t(), Metadata.range_id(), position(), pos_integer(), pos_integer(), term(), [Batch.codec()]) ::
          {:ok, map(), non_neg_integer()} | {:error, term()}
  def read_page(view, range_id, position, max, max_bytes, reporter, accept \\ [:none]) do
    key = make_ref()
    limits = %{max: max, max_bytes: max_bytes, accept: accept, credit: :infinity}

    try do
      read_keeping(view, range_id, position, limits, reporter, key)
    after
      SealedReads.close(key)
    end
  end

  # As `read_page/7`, leaving the sealed segment it read open under `key` for the next page.
  defp read_keeping(view, {topic, _seq} = range_id, position, limits, reporter, key) do
    Tracer.with_span "malachi.consume", %{attributes: %{"malachi.topic" => topic}} do
      case read_page_untraced(view, range_id, position, limits, reporter, key) do
        {:ok, _page, count} = read ->
          Tracer.set_attributes(%{"malachi.records" => count})
          Telemetry.consume(topic, count)
          read

        # Nothing went wrong: the stream reads that page once it has the credit.
        {:error, {:credit, _records}} = waits ->
          waits

        {:error, reason} = error ->
          Tracer.set_attributes(%{"malachi.error" => inspect(reason)})
          error
      end
    end
  end

  # A page takes memory from the node's quota (`Malachi.ConsumeLimits`) only when it needs a batch larger than an
  # ordinary one. The page is then read again, with room for that batch reserved, and ends once it has records.
  defp read_page_untraced(view, range_id, position, limits, reporter, key) do
    read = fn max_frame, stop_at ->
      read_limits = %{max_bytes: limits.max_bytes, max_frame: max_frame, accept: limits.accept}

      read_fun = fn offer ->
        fn copy, _id, offset, count -> StoredRead.read_segment(key, offer, copy, offset, count, read_limits) end
      end

      page_limits = [max_bytes: stop_at, credit: limits.credit]

      with {:ok, page} <- ConsumePage.read(view, range_id, position, limits.max, read_fun, page_limits),
           do: encoded_page(view, range_id, page, limits.max_bytes, reporter)
    end

    case read.(ConsumeLimits.large_frame_bytes(), limits.max_bytes) do
      {:error, {:large_batch, bytes}} -> read_large(read, bytes)
      answer -> answer
    end
  end

  # The room covers reading a batch and opening it. What opening one built is garbage once the page is encoded, and is
  # collected before the room is given back. The page itself, which for a batch sent as it is stored is what was read,
  # is written to the socket after that, outside the quota. A batch that turns out larger than it claimed
  # (its records inflate past its stored size) is asked for again with the room it needs.
  defp read_large(read, bytes) do
    case ConsumeLimits.reserve(bytes) do
      {:ok, hold} ->
        case holding(hold, fn -> read.(bytes, 1) end) do
          {:error, {:large_batch, larger}} when larger > bytes -> read_large(read, larger)
          answer -> answer
        end

      :refused ->
        {:error, :overloaded}
    end
  end

  defp holding(hold, read) do
    read.()
  after
    :erlang.garbage_collect()
    ConsumeLimits.give_back(hold)
  end

  defp encoded_page(view, {topic, _seq} = range_id, read, max_bytes, reporter) do
    %{next: next, skips: skips} = read = within_bytes(view, range_id, read, max_bytes)
    count_page(read)
    SkipReporter.report(reporter, topic, nil, skips)
    Telemetry.ttl_filtered(topic, read.dropped |> Enum.map(&elem(&1, 1)) |> Enum.sum())
    {expired, exact?} = expired(skips)

    page = %{
      next: next,
      skip: read.skip,
      backlog: Broker.consume_backlog(view, range_id, next),
      expired: expired,
      expired_exact: exact?,
      # whether the read moved the reader past any data (expired, removed or purged)
      skipped: skips != [],
      # whether the reader has moved past records it is not given, and whether the view may still hold others
      moved: skips != [] or read.dropped != [],
      more?: read.more?
    }

    {:ok, Map.merge(page, batches(read)), read.count}
  end

  defp count_page(%{batches: [_ | _]}), do: ConsumeCounters.add({:page, :stored})
  defp count_page(%{count: count, inflated: reason}) when count > 0, do: ConsumeCounters.add({:inflated, reason})
  defp count_page(_no_records), do: :ok

  # What a page carries, as the wire frames it, and `records_end`, the position right after its last record, nil for a
  # page without one.
  defp batches(%{batches: [_ | _] = stored, next: {source, _offset} = next}) do
    %{
      layout: :stored,
      source: source,
      batches: Enum.map(stored, &{&1.base_offset, Batch.stored(&1)}),
      records_end: next
    }
  end

  defp batches(%{records: []}), do: %{layout: :positioned, source: 0, batches: [], records_end: nil}

  defp batches(%{records: records}) do
    entries = Enum.map(records, fn {position, record} -> {position, record, false} end)
    {{index, offset}, _record} = List.last(records)

    %{
      layout: :positioned,
      source: 0,
      batches: [{nil, Batch.encode(entries, :none, :positioned)}],
      records_end: {index, offset + 1}
    }
  end

  # The page up to `max_bytes` encoded, and always its first record. One cut short ends right after its last record and
  # reports only what it moved past on the way there: the rest is the next page's to report.
  defp within_bytes(_view, _range_id, %{batches: [_ | _]} = page, _max_bytes), do: page

  defp within_bytes(view, range_id, %{records: records} = page, max_bytes) do
    kept =
      records
      |> Enum.reduce_while({0, 0}, fn {_position, record}, {count, bytes} ->
        bytes = bytes + Record.encoded_size(record)
        if count == 0 or bytes <= max_bytes, do: {:cont, {count + 1, bytes}}, else: {:halt, {count, bytes}}
      end)
      |> elem(0)

    if kept == length(records), do: page, else: ConsumePage.cut(view, range_id, page, kept)
  end

  # The records before a page that can no longer be read, and whether that count is exact: those retention
  # removed, and those lost to damage (`cause: :lost`, counted exactly or as a ceiling). A
  # stretch an operator purged (`cause: :purged`) is not counted: it was removed on purpose, and a client that
  # alerts on `expired` must not page on every purge. It reaches the operator through the skip log and metrics.
  defp expired(skips) do
    skips
    |> Enum.filter(&(&1.cause in [:expired, :lost]))
    |> Enum.reduce({0, true}, fn skip, {total, exact?} ->
      case {skip.offsets, Skip.span(skip)} do
        {offsets, :exact} when is_integer(offsets) -> {total + offsets, exact?}
        {offsets, _bound} when is_integer(offsets) -> {total + offsets, false}
        {:unknown, _span} -> {total, false}
      end
    end)
  end

  # Reads and pushes one page when the stream has credit and its view holds records past its position, and
  # asks for the next page by a message to itself (`{:consume_continue, id}`). A stream caught up on its view
  # asks to be woken once the range's durable records pass it; one out of credit waits for an ack and keeps
  # its view to read again then. Before each read the stream's access is checked again (the consume
  # permission, which an operator can revoke while it is open): a stream that lost it is answered with the
  # refusal and closed. A stream whose next batch is known to need more credit (`needs`) does not read it again until it
  # has it, or until nothing is in flight.
  defp read(state, %{view: nil} = stream), do: {put(state, stream), []}

  # The node had no memory for the stream's next batch: a wake or an ack before the next attempt changes nothing.
  defp read(state, %{waits_room: true} = stream), do: {put(state, stream), []}

  defp read(state, stream) do
    credit = stream.window - stream.in_flight

    cond do
      stream.in_flight > 0 and credit < max(1, stream.needs) -> {put(state, stream), []}
      (refusal = stream.allowed.()) != :ok -> refuse(state, stream, refusal)
      true -> read_once(state, %{stream | needs: 0}, credit)
    end
  end

  defp read_once(state, stream, credit) do
    limits = %{
      max: min(stream.max, credit),
      max_bytes: stream.max_bytes,
      accept: stream.accept,
      # with nothing in flight no ack would ever bring more
      credit: if(stream.in_flight == 0, do: :infinity, else: credit)
    }

    case read_keeping(stream.view, stream.range_id, stream.position, limits, stream.reporter, stream.id) do
      {:ok, page, 0} ->
        # A page with no records still goes out when it moved the reader past data: expired data, so the consumer
        # learns what it lost, or a purged stretch (#198) or messages past their TTL, which `expired`
        # leaves out, so the consumer learns its new position and backlog instead of holding the old ones
        # until new records arrive. Moving on from a drained ancestor skips nothing and sends nothing.
        frames = if page.moved, do: [records_frame(stream, page)], else: []
        {put(state, after_empty(%{stream | position: page.next}, page)), frames}

      {:ok, page, count} ->
        send(self(), {:consume_continue, stream.id})

        stream = %{
          stream
          | position: page.next,
            in_flight: stream.in_flight + count,
            pages: :queue.in({page.records_end, count}, stream.pages)
        }

        {put(state, stream), [records_frame(stream, page)]}

      {:error, {:credit, records}} ->
        {put(state, %{stream | needs: records}), []}

      # Nothing is wrong with the view: the same page is tried again.
      {:error, :overloaded} ->
        Process.send_after(self(), {:consume_room, stream.id}, @retry_ms)
        {put(state, %{stream | waits_room: true}), []}

      {:error, _reason} ->
        # the retry is handed the broker's view again (`refresh_consume/2`), not only an end for this one
        Process.send_after(self(), {:consume_retry, stream.id}, @retry_ms)
        {put(state, %{stream | view: nil}), []}
    end
  end

  # A page that stopped inside a long stretch of expired messages goes on from there: no produce would wake a stream
  # whose view already holds the records past them. Otherwise the stream has caught up on its view.
  defp after_empty(stream, %{more?: true}) do
    send(self(), {:consume_continue, stream.id})
    stream
  end

  defp after_empty(stream, _page) do
    BrokerServer.arm_consume(stream.broker, stream.token, view_end(stream))
    %{stream | view: nil}
  end

  defp refuse(state, stream, {:error, reason}) do
    :ok = BrokerServer.close_stream(stream.broker, stream.token)
    {drop(state, stream), [Wire.encode_error(stream.corr, reason)]}
  end

  defp records_frame(stream, page) do
    push = page |> wire_page(stream.range_id) |> Map.put(:stream_id, stream.id)
    Wire.encode_ok(stream.corr, IO.iodata_to_binary(Wire.encode_push(:records, push)))
  end

  @doc """
  A page `read_page/7` read of `range_id`, as the wire carries it (`Malachi.Wire.encode_page/1`): its raw
  `next` becomes the page's `ack`, and its `next` the token of that position minted with `range_id` as the
  issuer (`Malachi.Position`).
  """
  @spec wire_page(map(), Metadata.range_id()) :: map()
  def wire_page(%{next: next} = page, range_id),
    do: %{page | next: Position.encode(range_id, next)} |> Map.put(:ack, next)

  defp view_end(%{view: view, range_id: range_id}) do
    case ReadView.fetch_end(view, range_id) do
      {:ok, range_end} -> range_end
      :error -> 0
    end
  end

  defp put(state, stream), do: %{state | streams: Map.put(state.streams, stream.id, stream)}

  defp drop(state, stream) do
    SealedReads.close(stream.id)
    %{state | streams: Map.delete(state.streams, stream.id), by_token: Map.delete(state.by_token, stream.token)}
  end
end
