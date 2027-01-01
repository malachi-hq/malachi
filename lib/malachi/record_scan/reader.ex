defmodule Malachi.RecordScan.Reader do
  @moduledoc """
  Reads pages of a topic's physical ranges for one record search, on the node that serves them.

  A search runs one reader on each node that serves ranges it reads (`start/1`, through `:erpc` from the
  node that received the search). The reader takes a slot from the node's `Malachi.RecordScan.Governor`
  before anything else, and a refusal ends it at once. It then takes one view of the topic from the local
  broker (`Malachi.BrokerServer.scan_view/3`) and reads through it, outside the broker's loop: a search
  does not call the broker once per page.

  The search asks for a page of a range with `read/3` and is sent `{:record_scan_page, reader, seq, reply}`
  when it is read. Pages are read one at a time, in the order asked, each in a read turn of the governor,
  and each is charged when it ends. A page is a `Malachi.Broker.read_source/5` (forwards) or
  `Malachi.Broker.read_source_before/5` (backwards) of one range, then the seek of a timestamp search, the
  key filter and the cut to the target size (`Malachi.RecordScan.Page`). A record whose TTL has passed is read,
  and charged, but not answered.

  ## Copies

  A sealed segment is read from this node's own copy first: every copy holds the same record at the same
  offset, so a large page does not cross the distribution when it does not have to. A read is a request to
  the copy's replication server (`:gen_server.send_request/2`), not a call: a copy that has not answered
  after a second (five on the segment's last copy) is left for the next one, and is sent nothing more while
  its answer is still owed. A read that left a request unanswered pauses the node as long as a read may, so a
  copy that is slow because it is busy is not asked again at once by another search.

  The reader ends with the search: it monitors the process that started it.

  Its state holds the search's key and the records of a page, so `format_status/1` shows neither.
  """

  use GenServer

  alias Malachi.Broker
  alias Malachi.Broker.ReadView
  alias Malachi.Broker.SegmentRead
  alias Malachi.BrokerServer
  alias Malachi.DataPlaneRouter
  alias Malachi.Log.Expiry
  alias Malachi.Log.Record
  alias Malachi.RecordScan.Governor
  alias Malachi.RecordScan.Nodes
  alias Malachi.RecordScan.Page
  alias Malachi.RecordScan.Seek

  @first_wait_ms 1_000
  @last_wait_ms 5_000

  # What a read that left a request unanswered is taken to have lasted: enough for the longest pause.
  @unanswered_ms 1_250

  @typedoc "Which way a search reads, and from where in each range."
  @type direction :: :forward | :backward

  @typedoc """
  A page as the search gets it: the items kept, where the range now stands (`at`), whether it still looks
  for a timestamp seek's start, what the read said of the range's end, the stretches it stepped over, the
  offset of the first record it left out because its TTL has passed (nil for none), how many records it read
  before the filter, and what it was charged. A reader on a release before `expired` existed leaves it out.
  """
  @type page :: %{
          items: [Malachi.RecordScan.Item.t()],
          at: non_neg_integer(),
          seeking: boolean(),
          status: :more | :caught_up | :end,
          skips: [Malachi.Broker.Skip.t()],
          expired: non_neg_integer() | nil,
          scanned: non_neg_integer(),
          charged: non_neg_integer()
        }

  @doc """
  Starts a reader on this node, for the calling process. Options:

    * `:owner`, the search process the pages are sent to (and whose exit ends the reader), required;
    * `:topic`, `:user` and `:search_id`, required;
    * `:slice`, the range whose history the search reads, whose key slice every record must fall in (nil
      for none);
    * `:direction` (`:forward` by default), `:key` (a `Malachi.RecordScan.Query` key filter), `:time` (a
      timestamp seek's time, nil for none), `:max_inline_bytes`, and `:kind` (`:reader`,
      `:record` for the read of one record, or `:lag` for a consumer group's time lag);
    * `:deadline`, the monotonic time in milliseconds past which nobody waits for a page any more, nil (the
      default) for none. Starting and waiting for a copy are both cut at it, so the reader gives the node's
      read turn back when its caller has stopped waiting, rather than when a slow copy answers;
    * `:claim_ms`, how long the reader waits to be claimed (`claim/1`) before it ends on its own and gives
      its slot back, nil (the default) for a reader that needs no claim. A reader started across nodes
      may finish starting after its caller gave up waiting, and nothing else would ever know of it;
    * `:page_records`, how many records a page reads, in place of the size the reader works out from the
      records it has read (one, for the read of one record);
    * `:governor` and `:broker`, for a test.

  `{:error, reason}` when the governor has no slot (`:busy`, `:user_busy`) or the broker has no view of the
  topic (`:no_such_topic`, `:metadata_unavailable`, `:unavailable`).
  """
  @spec start(keyword()) :: {:ok, pid()} | {:error, term()}
  def start(opts) do
    case DynamicSupervisor.start_child(__MODULE__.Supervisor, {__MODULE__, opts}) do
      {:ok, pid} -> {:ok, pid}
      {:error, {:shutdown, reason}} -> {:error, reason}
      {:error, _reason} = error -> error
    end
  end

  @doc false
  def child_spec(opts), do: %{id: __MODULE__, start: {__MODULE__, :start_link, [opts]}, restart: :temporary}

  @doc false
  def start_link(opts), do: GenServer.start_link(__MODULE__, opts)

  @doc "Asks for the next page of range `seq` from position `at`, still looking for a seek's start or not."
  @spec read(pid(), non_neg_integer(), %{at: non_neg_integer(), seeking: boolean()}) :: :ok
  def read(reader, seq, %{at: _, seeking: _} = position), do: GenServer.cast(reader, {:read, seq, position})

  @doc "Ends the reader."
  @spec stop(pid()) :: :ok
  def stop(reader), do: GenServer.stop(reader, :normal)

  @doc "Tells the reader that the search that asked for it knows it, so it does not end unclaimed."
  @spec claim(pid()) :: :ok
  def claim(reader), do: GenServer.cast(reader, :claim)

  @doc "Asks the reader to end, without waiting: what a search on another node does as it ends."
  @spec close(pid()) :: :ok
  def close(reader), do: GenServer.cast(reader, :close)

  # A reader refused after it took its slot gives the slot back before it answers, so whoever started it
  # finds the slot free, not freed later by the governor's monitor.
  defp view_or_release(governor, broker, topic, deadline) do
    with {:error, _reason} = error <- view(broker, topic, deadline) do
      :ok = Governor.release(governor)
      error
    end
  end

  @impl true
  def init(opts) do
    owner = Keyword.fetch!(opts, :owner)
    topic = Keyword.fetch!(opts, :topic)
    governor = Keyword.get(opts, :governor, Governor)
    broker = Keyword.get_lazy(opts, :broker, fn -> DataPlaneRouter.shard_for(topic) end)
    deadline = Keyword.get(opts, :deadline)

    # A page is cut to 256 KiB after the filter, but the store hands back whole batches before it: the most
    # a reader holds at once is one inflated batch, with room for the page it makes of it. The limit is on
    # the heap alone. The records of a reply are slices of one buffer, the copy's read window or the batch it
    # inflated, and counting shared binaries would count that buffer once per record: 245 records of a
    # 256 KiB window count as 64 MiB. The buffer itself has its bound where it is made, the read window and
    # the copy's inflate limit, and the reader holds one reply at a time.
    Process.flag(:max_heap_size, %{size: heap_words(), kill: true, error_logger: false})

    with :ok <-
           admit(
             governor,
             Keyword.get(opts, :kind, :reader),
             Keyword.fetch!(opts, :user),
             Keyword.fetch!(opts, :search_id),
             deadline
           ),
         {:ok, view} <- view_or_release(governor, broker, topic, deadline) do
      Process.monitor(owner)
      claim_ms = Keyword.get(opts, :claim_ms)
      if claim_ms, do: Process.send_after(self(), :unclaimed, claim_ms)

      view = local_first(view)

      {:ok,
       %{
         owner: owner,
         claimed: claim_ms == nil,
         topic: topic,
         governor: governor,
         view: view,
         segments: view.segments |> Map.values() |> List.flatten() |> Map.new(&{&1.id, &1}),
         direction: Keyword.get(opts, :direction, :forward),
         key: Keyword.get(opts, :key),
         slice: Keyword.get(opts, :slice),
         time: Keyword.get(opts, :time),
         max_inline_bytes: Keyword.get(opts, :max_inline_bytes, 65_536),
         page_records: Keyword.get(opts, :page_records),
         deadline: deadline,
         jobs: :queue.new(),
         waiting: false,
         average: %{},
         pending: :gen_server.reqids_new()
       }}
    else
      {:error, reason} -> {:stop, {:shutdown, reason}}
    end
  end

  defp heap_words do
    batch = Application.get_env(:malachi, :max_inflated_batch_bytes, 16 * 1024 * 1024)
    div(4 * batch, :erlang.system_info(:wordsize))
  end

  # Without a deadline a governor that does not answer ends the reader with the exit, as it always has.
  defp admit(governor, kind, user, search_id, nil), do: Governor.admit(governor, kind, user, search_id)

  # A slot the governor gives after this stopped waiting goes back with the reader, which it monitors.
  defp admit(governor, kind, user, search_id, deadline) do
    Governor.admit(governor, kind, user, search_id, within(@last_wait_ms, deadline))
  catch
    :exit, _reason -> {:error, :unavailable}
  end

  defp view(broker, topic, deadline) do
    BrokerServer.scan_view(broker, topic, within(@last_wait_ms, deadline))
  catch
    :exit, _reason -> {:error, :unavailable}
  end

  # `wait_ms`, cut at the deadline when there is one. Zero once it has passed.
  defp within(wait_ms, nil), do: wait_ms
  defp within(wait_ms, deadline), do: min(wait_ms, max(0, deadline - System.monotonic_time(:millisecond)))

  # Puts this node's copy of each sealed segment first. An active segment is read from its primary only.
  defp local_first(%ReadView{segments: segments} = view) do
    local? = fn copy -> Nodes.node_of(copy) == node() end

    segments =
      Map.new(segments, fn {range_id, list} ->
        {range_id,
         Enum.map(list, fn
           %{length: length, replica_set: copies} = segment when is_integer(length) ->
             {here, there} = Enum.split_with(copies, local?)
             %{segment | replica_set: here ++ there}

           segment ->
             segment
         end)}
      end)

    %{view | segments: segments}
  end

  @impl true
  def handle_cast(:close, state), do: {:stop, :normal, state}
  def handle_cast(:claim, state), do: {:noreply, %{state | claimed: true}}

  def handle_cast({:read, seq, position}, state) do
    state = %{state | jobs: :queue.in({seq, position}, state.jobs)}
    {:noreply, ask_turn(state)}
  end

  @impl true
  def handle_info({:record_scan_turn, _ticket}, state) do
    {{:value, {seq, position}}, jobs} = :queue.out(state.jobs)
    state = %{state | jobs: jobs, waiting: false}
    started = System.monotonic_time(:millisecond)
    {reply, read, state} = read_page(state, seq, position)
    elapsed = System.monotonic_time(:millisecond) - started
    owed = :gen_server.reqids_size(state.pending)
    state = take_unanswered(state)
    duration = if :gen_server.reqids_size(state.pending) > owed, do: max(elapsed, @unanswered_ms), else: elapsed
    {:ok, charged} = Governor.finish_turn(state.governor, read.bytes, read.sealed?, duration)
    send(state.owner, {:record_scan_page, self(), seq, with_charge(reply, charged)})
    {:noreply, ask_turn(state)}
  end

  def handle_info({:DOWN, _monitor, :process, owner, _reason}, %{owner: owner} = state), do: {:stop, :normal, state}

  # Nobody claimed the reader in time: whoever started it stopped waiting before it was up.
  def handle_info(:unclaimed, %{claimed: false} = state), do: {:stop, :normal, state}
  def handle_info(:unclaimed, state), do: {:noreply, state}

  # A late answer from a copy that was left for another: nothing waits for it any more, but the copy may be
  # asked again.
  def handle_info(message, state) do
    case :gen_server.check_response(message, state.pending, true) do
      {_answer, _copy, pending} -> {:noreply, %{state | pending: pending}}
      _not_ours -> {:noreply, state}
    end
  end

  @impl true
  def format_status(status) do
    Map.update(status, :state, nil, fn state ->
      %{topic: state.topic, direction: state.direction, jobs: :queue.len(state.jobs)}
    end)
  end

  defp ask_turn(%{waiting: false} = state) do
    if :queue.is_empty(state.jobs) do
      state
    else
      {:ok, _ticket} = Governor.request_turn(state.governor)
      %{state | waiting: true}
    end
  end

  defp ask_turn(state), do: state

  defp with_charge({:ok, page}, charged), do: {:ok, %{page | charged: charged}}
  defp with_charge(error, _charged), do: error

  # --- one page ---

  defp read_page(state, seq, position) do
    range_id = {state.topic, seq}
    max_records = state.page_records || Page.max_records(Map.get(state.average, seq))
    read_fun = read_fun(state)

    result =
      case state.direction do
        :forward -> Broker.read_source(state.view, range_id, position.at, max_records, read_fun)
        :backward -> Broker.read_source_before(state.view, range_id, position.at, max_records, read_fun)
      end

    sealed? = position.at < ReadView.sealed_end(state.view, range_id)

    case result do
      {:ok, source} ->
        bytes = Record.encoded_size_all(source.records)
        state = remember_average(state, seq, bytes, length(source.records))
        {{:ok, page(state, range_id, position, source)}, %{bytes: bytes, sealed?: sealed?}, state}

      {:error, _reason} = error ->
        {error, %{bytes: 0, sealed?: sealed?}, state}
    end
  end

  defp remember_average(state, _seq, _bytes, 0), do: state

  defp remember_average(state, seq, bytes, count),
    do: %{state | average: Map.put(state.average, seq, max(1, div(bytes, count)))}

  defp page(state, range_id, position, source) do
    {records, seeking} = seek(state, range_id, position, source)
    now_ms = ReadView.now_ms(state.view)

    {expired, live} = Enum.split_with(records, &Expiry.expired?(&1, now_ms))

    items =
      for record <- live,
          Page.in_slice?(record, state.slice),
          Page.keep?(record, state.key),
          do: Page.item(record, state.max_inline_bytes)

    {items, cut_at} = Page.cut(items, state.direction)

    %{
      items: items,
      at: cut_at || source.next,
      seeking: seeking,
      status: if(cut_at, do: :more, else: source.status),
      skips: source.skips,
      expired: List.first(Enum.map(expired, & &1.offset)),
      scanned: length(source.records),
      charged: 0
    }
  end

  defp seek(%{time: time} = state, range_id, %{seeking: true}, source) when is_integer(time) do
    bound = Seek.bound(ReadView.segments(state.view, range_id), time)
    Seek.admit(source.records, time, bound, source.next)
  end

  defp seek(_state, _range_id, _position, source), do: {source.records, false}

  # --- reading a copy ---

  # The read the broker calls for each copy it asks. A copy still owing an answer is not asked again; a copy
  # that does not answer in time is left, its request kept so a late answer is recognised.
  defp read_fun(state) do
    owing = state.pending

    fn copy, segment_id, offset, max_records ->
      wait = within(wait_ms(state.segments, segment_id, copy), state.deadline)

      cond do
        owes?(owing, copy) ->
          {:error, :copy_busy}

        # nothing is asked of a copy once nobody waits for the answer
        wait == 0 ->
          {:error, :deadline}

        true ->
          ask_copy(copy, {:read, segment_id, offset, max_records}, wait)
      end
    end
  end

  # `wait_response`, not `receive_response`: the second abandons the request at the timeout, and the late
  # answer that tells the reader the copy may be asked again would never be seen.
  defp ask_copy(copy, message, wait) do
    request = :gen_server.send_request(copy, message)

    case :gen_server.wait_response(request, wait) do
      {:reply, reply} ->
        reply

      {:error, {_reason, _copy}} ->
        {:error, :unreachable}

      :timeout ->
        send(self(), {:record_scan_unanswered, copy, request})
        {:error, :timeout}
    end
  end

  defp owes?(pending, copy),
    do: Enum.any?(:gen_server.reqids_to_list(pending), fn {_request, label} -> label == copy end)

  defp wait_ms(segments, segment_id, copy) do
    segment = Map.fetch!(segments, segment_id)

    if is_integer(segment.length) and List.last(SegmentRead.readable_copies(segment.replica_set)) != copy,
      do: @first_wait_ms,
      else: @last_wait_ms
  end

  defp take_unanswered(state) do
    receive do
      {:record_scan_unanswered, copy, request} ->
        take_unanswered(%{state | pending: :gen_server.reqids_add(request, copy, state.pending)})
    after
      0 -> state
    end
  end
end
