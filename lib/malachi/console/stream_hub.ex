defmodule Malachi.Console.StreamHub do
  @moduledoc """
  The one sampler behind every open `/api/v1/stream` on this node (section 10.5 of
  `docs/design/operator-interfaces.md`): it takes the overview once per interval, whatever the number of
  streams open, turns it into a delta against the previous one, numbers it, keeps the recent ones in a
  bounded ring, and sends it to every subscriber. A read per connection would tax the data plane hardest
  during an incident, when everybody is looking.

  ## What the overview is

  The system series `Malachi.Console.Reads.history_series/0` serves, at their latest value, and every
  topic's summary as `GET /api/v1/topics` renders it, without its count of `domain_violations`. A delta names the series whose value changed, the
  topics that changed or appeared (each in full) and the topics that went away. A tick that changed nothing
  sends nothing.

  ## Whether the node serves

  Beside the overview goes `serving` (`Malachi.Console.Serving`): whether this node takes reads and writes, and the
  checks that fail. A snapshot carries it, and an `overview` or an `error` only when it is another than the one before.
  It is `null` in a snapshot until the first answer, which a new hub has a moment later: some checks ask processes that
  may take seconds, so they are made beside the hub, which never waits for them.

  Whether the broker answers is judged here, by the reads of the overview: two in a row that it does not answer are a
  failure, and one is a broker that was busy.

  ## Event ids and resuming

  Every event has an id, `<epoch>.<sequence>`: the sequence counts this hub's events, and the epoch is a
  random name the hub takes when it starts, so an id from before a restart, or from another node, is never
  mistaken for one of this hub's. A client that reconnects with the id of the last event it saw
  (`subscribe/1`) gets every event after it while they are still in the ring, and the stream goes on with
  nothing skipped or repeated. Otherwise it gets a `gap` event, then a `snapshot` of the whole overview to
  resynchronise from:

    * `expired`: the id is older than the ring; `dropped` is how many events were lost;
    * `unknown`: the id is not this hub's (another node, a restart, or not an id at all); `dropped` is
      `null`, since nothing says how many were missed.

  A client with no id starts from a `snapshot`, whose id is the sequence it is current as of.

  ## Idle

  The hub samples only while some stream is open. When the first one subscribes after a quiet period, it
  samples at once, so a client resuming across the quiet period gets what changed during it as a delta
  rather than a stale replay. A sample that fails sends one `error` event (the translation key of the
  problem, as a problem body would carry it), and the next sample that works resumes the deltas.
  """

  use GenServer

  alias Malachi.Console.Reads
  alias Malachi.Console.Sampler
  alias Malachi.Console.Samples
  alias Malachi.Console.Serving
  alias Malachi.Console.TopicsView

  @default_ring_size 300

  # How many reads in a row the broker leaves unanswered before it counts as one that does not serve.
  @misses 2

  # What stands for the overview while no read of it has worked.
  @unread %{"system" => %{}, "topics" => %{}}

  # A delta that changes nothing, and what an `error` event says.
  @nothing %{"system" => %{}, "topics" => %{"changed" => [], "removed" => []}}
  @unavailable %{"type" => "errors.http.unavailable"}

  @typedoc "An event: its id, its kind (`snapshot`, `overview`, `gap` or `error`) and its JSON data."
  @type event :: %{id: String.t(), event: String.t(), data: map()}

  @doc "Starts the hub, registered under its module name."
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []), do: GenServer.start_link(__MODULE__, opts, name: Keyword.get(opts, :name, __MODULE__))

  @doc """
  Subscribes the calling process, which then receives `{:console_stream_event, event}` for every event
  after the ones returned here, in order. `last_event_id` is the id of the last event the client saw, or
  nil. Returns the events to send first: a replay, or a `gap` and a `snapshot`, or a `snapshot`. Calling
  it again resubscribes from a new position, which is how a subscriber that fell behind catches up.
  """
  @spec subscribe(String.t() | nil, GenServer.server()) :: [event()]
  def subscribe(last_event_id, hub \\ __MODULE__), do: GenServer.call(hub, {:subscribe, last_event_id})

  @doc """
  Stops sending events to the calling process. A stream whose client went away needs no such thing, since
  its process ends; one the server ends does, because its connection lives on to serve other requests.
  After it returns no further event is sent, though some may already be in the mailbox. A hub that is gone
  has forgotten its subscribers.
  """
  @spec unsubscribe(GenServer.server()) :: :ok
  def unsubscribe(hub \\ __MODULE__) do
    GenServer.call(hub, :unsubscribe)
  catch
    :exit, _gone -> :ok
  end

  @impl true
  def init(opts) do
    state = %{
      epoch: :crypto.strong_rand_bytes(6) |> Base.url_encode64(padding: false),
      sequence: 0,
      ring: :queue.new(),
      ring_size: Keyword.get_lazy(opts, :ring_size, fn -> setting(:console_stream_ring_size, @default_ring_size) end),
      interval_ms: Keyword.get_lazy(opts, :interval_ms, &Sampler.interval_ms/0),
      read: Keyword.get(opts, :read, &read_overview/0),
      read_serving: Keyword.get(opts, :read_serving, &read_serving/0),
      overview: nil,
      failing: false,
      # the checks that failed when they were last made, nil until they are, and the task making them
      checks: nil,
      checking: nil,
      misses: 0,
      # what the subscribers were last told
      serving: nil,
      subscribers: %{},
      timer: nil
    }

    {:ok, state}
  end

  @impl true
  def handle_call({:subscribe, last_event_id}, {pid, _tag}, state) do
    # a hub that was idle samples before answering, so what changed while nobody looked is a delta
    state = if state.subscribers == %{}, do: state |> forget_serving() |> sample() |> schedule(), else: state
    state = watch(state, pid)
    {:reply, catch_up(state, last_event_id), state}
  end

  def handle_call(:unsubscribe, {pid, _tag}, state) do
    {monitor, subscribers} = Map.pop(state.subscribers, pid)
    if monitor, do: Process.demonitor(monitor, [:flush])
    {:reply, :ok, %{state | subscribers: subscribers}}
  end

  @impl true
  def handle_info(:tick, %{subscribers: subscribers} = state) when map_size(subscribers) == 0,
    do: {:noreply, %{state | timer: nil}}

  def handle_info(:tick, state), do: {:noreply, state |> sample() |> schedule()}

  def handle_info({ref, failing}, %{checking: ref} = state) when is_reference(ref) do
    Process.demonitor(ref, [:flush])
    {:noreply, tell_serving(%{state | checking: nil, checks: failing})}
  end

  # The checks could not even be made.
  def handle_info({:DOWN, ref, :process, _pid, _reason}, %{checking: ref} = state),
    do: {:noreply, tell_serving(%{state | checking: nil, checks: Serving.unread()})}

  # Of checks begun before the hub was idle, which are of no use any more.
  def handle_info({ref, _failing}, state) when is_reference(ref) do
    Process.demonitor(ref, [:flush])
    {:noreply, state}
  end

  def handle_info({:DOWN, _monitor, :process, pid, _reason}, state),
    do: {:noreply, %{state | subscribers: Map.delete(state.subscribers, pid)}}

  defp watch(state, pid) do
    if Map.has_key?(state.subscribers, pid),
      do: state,
      else: %{state | subscribers: Map.put(state.subscribers, pid, Process.monitor(pid))}
  end

  # One tick pending at a time: a sample taken out of turn (a subscriber arriving) restarts the interval.
  defp schedule(state) do
    if state.timer, do: Process.cancel_timer(state.timer)
    %{state | timer: Process.send_after(self(), :tick, state.interval_ms)}
  end

  # --- sampling ---

  defp sample(state) do
    :telemetry.execute([:malachi, :console, :stream, :sample], %{subscribers: map_size(state.subscribers)}, %{})

    state = check(state)

    case state.read.() do
      {:ok, overview} -> found(%{state | misses: 0}, overview)
      {:stale, overview} -> found(%{state | misses: state.misses + 1}, overview)
      {:error, _reason} -> not_found(%{state | misses: state.misses + 1})
    end
  end

  defp found(state, overview) do
    delta = changed_since(state, overview)
    state = %{state | overview: overview, failing: false}

    case {delta, serving_change(state)} do
      {:unchanged, nil} -> state
      {:unchanged, serving} -> publish_serving(state, serving)
      {delta, nil} -> publish(state, "overview", delta)
      {delta, serving} -> publish(%{state | serving: serving}, "overview", Map.put(delta, "serving", serving))
    end
  end

  defp not_found(%{failing: true} = state), do: tell_serving(state)

  defp not_found(state) do
    state = %{state | failing: true}

    case serving_change(state) do
      nil -> publish(state, "error", @unavailable)
      serving -> publish_serving(state, serving)
    end
  end

  # --- whether the node serves ---

  # The hub was idle: what it knew is of another time, and is not to be told as if it were of now.
  defp forget_serving(state), do: %{state | checks: nil, checking: nil, misses: 0, serving: nil}

  # The checks are made in a task, one at a time. How often they are really taken is up to the sampler.
  defp check(%{checking: nil} = state) do
    task = Task.Supervisor.async_nolink(Malachi.Console.SamplerTasks, state.read_serving)
    %{state | checking: task.ref}
  end

  defp check(state), do: state

  defp tell_serving(state) do
    case serving_change(state) do
      nil -> state
      serving -> publish_serving(state, serving)
    end
  end

  # Said as what the overview is: an `overview` would tell a client that what it could not read it now can.
  defp publish_serving(%{failing: true} = state, serving),
    do: publish(%{state | serving: serving}, "error", Map.put(@unavailable, "serving", serving))

  defp publish_serving(state, serving),
    do: publish(%{state | serving: serving}, "overview", Map.put(@nothing, "serving", serving))

  # What the subscribers are to be told, or nil when it is what they were told, or when nothing is known.
  defp serving_change(state) do
    broker = if state.misses >= @misses, do: ["broker"], else: []

    serving =
      if state.checks == nil and broker == [],
        do: nil,
        else: Serving.judge(broker ++ (state.checks || []))

    if serving == state.serving, do: nil, else: serving
  end

  @doc false
  # The checks that fail, from this node's samples, for the task that asks for them.
  @spec read_serving() :: [Serving.check()]
  def read_serving do
    case Samples.serving() do
      {:ok, %{value: failing, stale: false}} -> failing
      _stale_or_unavailable -> Serving.unread()
    end
  end

  # What the subscribers were not told of `overview`. The first sample is what a snapshot starts from, unless reads
  # failed before it: whoever subscribed meanwhile was told of nothing at all. And a read that works after one that
  # failed is always said, since the last thing they heard is that there was none.
  defp changed_since(%{overview: nil, failing: false}, _overview), do: :unchanged

  defp changed_since(state, overview) do
    case delta(state.overview || @unread, overview) do
      :unchanged when state.failing -> @nothing
      delta -> delta
    end
  end

  defp publish(state, kind, data) do
    sequence = state.sequence + 1
    event = %{id: id(state.epoch, sequence), event: kind, data: data}
    ring = :queue.in({sequence, event}, state.ring)
    ring = if :queue.len(ring) > state.ring_size, do: :queue.drop(ring), else: ring
    for pid <- Map.keys(state.subscribers), do: send(pid, {:console_stream_event, event})
    %{state | sequence: sequence, ring: ring}
  end

  @doc false
  # The overview the stream carries: the latest system series and every topic's summary, from this node's
  # samples: `:stale` when the topics are the last the broker told, because it did not answer now. A broker that is not
  # there at all is an error too, and not a node without topics. Public so a test can build one the same way.
  @spec read_overview() :: {:ok | :stale, map()} | {:error, term()}
  def read_overview do
    case Samples.topics() do
      {:ok, %{value: topics, stale: stale}} ->
        %{series: series} = Reads.metrics_history(5, Reads.history_series())

        {if(stale, do: :stale, else: :ok),
         %{
           "system" => Map.new(series, fn {name, values} -> {name, List.last(values)} end),
           "topics" => Map.new(topics, &{&1.name, TopicsView.render_topic(&1)})
         }}

      _unavailable ->
        {:error, :metadata_unavailable}
    end
  end

  @doc """
  What changed from overview `old` to `new`: the system series whose value differs, the topics that
  changed or appeared, and the names of those that went away; `:unchanged` when nothing did.
  """
  @spec delta(map(), map()) :: map() | :unchanged
  def delta(%{"system" => old_system, "topics" => old_topics}, %{"system" => system, "topics" => topics}) do
    changed_system = for {name, value} <- system, Map.get(old_system, name) != value, into: %{}, do: {name, value}
    changed_topics = for {name, row} <- topics, Map.get(old_topics, name) != row, do: row
    removed = for name <- Map.keys(old_topics), not Map.has_key?(topics, name), do: name

    if changed_system == %{} and changed_topics == [] and removed == [] do
      :unchanged
    else
      %{
        "system" => changed_system,
        "topics" => %{"changed" => Enum.sort_by(changed_topics, & &1["name"]), "removed" => Enum.sort(removed)}
      }
    end
  end

  # --- resuming ---

  defp catch_up(state, nil), do: [snapshot(state)]

  defp catch_up(state, last_event_id) do
    oldest = oldest_sequence(state)

    case parse_id(last_event_id, state.epoch) do
      {:ok, seen} when seen <= state.sequence and seen >= oldest - 1 ->
        for {sequence, event} <- :queue.to_list(state.ring), sequence > seen, do: event

      {:ok, seen} when seen < oldest - 1 ->
        [gap(state, last_event_id, "expired", oldest - seen - 1), snapshot(state)]

      _unknown ->
        [gap(state, last_event_id, "unknown", nil), snapshot(state)]
    end
  end

  # The first sequence still in the ring; one past the last when the ring is empty, so a client current as
  # of the last event resumes with nothing to replay.
  defp oldest_sequence(state) do
    case :queue.peek(state.ring) do
      {:value, {sequence, _event}} -> sequence
      :empty -> state.sequence + 1
    end
  end

  defp gap(state, from, reason, dropped) do
    %{
      id: id(state.epoch, state.sequence),
      event: "gap",
      data: %{
        "type" => "gap",
        "from" => from,
        "to" => id(state.epoch, state.sequence),
        "dropped" => dropped,
        "reason" => reason
      }
    }
  end

  defp snapshot(state) do
    overview = state.overview || @unread

    data = %{
      "system" => overview["system"],
      "topics" => overview["topics"] |> Map.values() |> Enum.sort_by(& &1["name"]),
      "available" => not state.failing,
      "serving" => state.serving
    }

    %{id: id(state.epoch, state.sequence), event: "snapshot", data: data}
  end

  defp id(epoch, sequence), do: "#{epoch}.#{sequence}"

  defp parse_id(id, epoch) when is_binary(id) do
    with [^epoch, sequence] <- String.split(id, ".", parts: 2),
         {sequence, ""} when sequence >= 0 <- Integer.parse(sequence) do
      {:ok, sequence}
    else
      _other -> :error
    end
  end

  defp setting(key, default) do
    case Application.get_env(:malachi, key, default) do
      value when is_integer(value) and value > 0 -> value
      _invalid -> default
    end
  end
end
