defmodule Malachi.Console.StreamHubTest do
  use ExUnit.Case, async: true

  import Malachi.Test.HubHelper, only: [never_answers: 0]

  alias Malachi.Console.Reads
  alias Malachi.Console.Sampler
  alias Malachi.Console.Serving
  alias Malachi.Console.StreamHub

  defp overview(system, topics \\ %{}), do: %{"system" => system, "topics" => topics}

  # A hub that reads whatever the test last put in the Agent, ticking only when the test says so (a huge
  # interval) unless it asks for a fast one.
  defp start_hub(opts \\ []) do
    {:ok, source} = Agent.start_link(fn -> {:ok, overview(%{"run_queue" => 0})} end)
    read = fn -> Agent.get(source, & &1) end
    name = :"hub_#{System.unique_integer([:positive])}"

    hub_opts = [
      name: name,
      read: read,
      interval_ms: Keyword.get(opts, :interval_ms, 3_600_000),
      ring_size: Keyword.get(opts, :ring_size, 300),
      read_serving: Keyword.get(opts, :read_serving, &never_answers/0)
    ]

    start_supervised!({StreamHub, hub_opts}, id: name)
    %{hub: name, source: source}
  end

  defp set(source, value), do: Agent.update(source, fn _ -> value end)

  # Returns once the hub took its sample, so what the source says next is of the next one.
  defp tick(hub) do
    send(Process.whereis(hub), :tick)
    _ = :sys.get_state(hub)
  end

  defp next_event do
    assert_receive {:console_stream_event, event}, 1_000
    event
  end

  describe "delta/2" do
    test "names the series that changed, the topics that changed or appeared, and those that went away" do
      old = overview(%{"a" => 1, "b" => 2}, %{"t1" => %{"name" => "t1", "bytes" => 1}, "gone" => %{"name" => "gone"}})
      new = overview(%{"a" => 1, "b" => 3}, %{"t1" => %{"name" => "t1", "bytes" => 2}, "t2" => %{"name" => "t2"}})

      assert StreamHub.delta(old, new) == %{
               "system" => %{"b" => 3},
               "topics" => %{"changed" => [%{"name" => "t1", "bytes" => 2}, %{"name" => "t2"}], "removed" => ["gone"]}
             }

      assert StreamHub.delta(new, new) == :unchanged
    end
  end

  test "a client with no id starts from a snapshot as of the current sequence" do
    %{hub: hub} = start_hub()
    assert [%{event: "snapshot", id: id, data: data}] = StreamHub.subscribe(nil, hub)
    assert [_epoch, "0"] = String.split(id, ".")
    assert data == %{"system" => %{"run_queue" => 0}, "topics" => [], "available" => true, "serving" => nil}
  end

  test "unsubscribing stops the events, is idempotent, and outlives a hub that is gone" do
    %{hub: hub, source: source} = start_hub()
    [_snapshot] = StreamHub.subscribe(nil, hub)

    assert StreamHub.unsubscribe(hub) == :ok
    assert StreamHub.unsubscribe(hub) == :ok
    assert :sys.get_state(hub).subscribers == %{}
    set(source, {:ok, overview(%{"run_queue" => 1})})
    tick(hub)
    _ = :sys.get_state(hub)
    refute_received {:console_stream_event, _event}

    assert StreamHub.unsubscribe(:"no_hub_#{System.unique_integer([:positive])}") == :ok
  end

  test "each tick that changed something is one numbered delta to every subscriber, and a quiet one is none" do
    %{hub: hub, source: source} = start_hub()
    [%{id: start}] = StreamHub.subscribe(nil, hub)
    [epoch, "0"] = String.split(start, ".")

    set(source, {:ok, overview(%{"run_queue" => 4})})
    tick(hub)
    assert %{event: "overview", id: id, data: %{"system" => %{"run_queue" => 4}}} = next_event()
    assert id == "#{epoch}.1"

    tick(hub)
    refute_receive {:console_stream_event, _}, 100
  end

  test "a client that resumes inside the ring gets every event after its id, nothing skipped or repeated" do
    %{hub: hub, source: source} = start_hub()
    [%{id: start}] = StreamHub.subscribe(nil, hub)

    ids =
      for n <- 1..3 do
        set(source, {:ok, overview(%{"run_queue" => n})})
        tick(hub)
        next_event().id
      end

    assert Enum.map(StreamHub.subscribe(start, hub), & &1.id) == ids
    assert Enum.map(StreamHub.subscribe(Enum.at(ids, 0), hub), & &1.id) == Enum.drop(ids, 1)
    # current as of the last event: nothing to replay
    assert StreamHub.subscribe(List.last(ids), hub) == []
  end

  test "an id older than the ring is a gap that counts what was lost, then a snapshot" do
    %{hub: hub, source: source} = start_hub(ring_size: 2)
    [%{id: start}] = StreamHub.subscribe(nil, hub)

    for n <- 1..5 do
      set(source, {:ok, overview(%{"run_queue" => n})})
      tick(hub)
      next_event()
    end

    # the ring holds events 4 and 5; the client saw 0, so 1, 2 and 3 are lost
    assert [%{event: "gap", data: gap}, %{event: "snapshot", data: %{"system" => %{"run_queue" => 5}}}] =
             StreamHub.subscribe(start, hub)

    assert %{"type" => "gap", "from" => ^start, "dropped" => 3, "reason" => "expired"} = gap
  end

  test "an id from another hub, from the future, or not an id at all is a gap of unknown size" do
    %{hub: hub} = start_hub()
    [%{id: id}] = StreamHub.subscribe(nil, hub)
    [epoch, _] = String.split(id, ".")

    for other <- ["otherepoch.0", "#{epoch}.99", "#{epoch}.-1", "#{epoch}.x", "garbage"] do
      assert [%{event: "gap", data: %{"dropped" => nil, "reason" => "unknown", "from" => ^other}}, %{event: "snapshot"}] =
               StreamHub.subscribe(other, hub),
             other
    end
  end

  test "samples that fail are one error event, but for the broker that is given up on, and the next deltas resume" do
    %{hub: hub, source: source} = start_hub()
    StreamHub.subscribe(nil, hub)

    set(source, {:error, :down})
    tick(hub)
    assert %{event: "error", data: %{"type" => "errors.http.unavailable"}} = next_event()
    tick(hub)
    assert %{event: "error", data: %{"serving" => %{"failing" => ["broker"]}}} = next_event()
    tick(hub)
    refute_receive {:console_stream_event, _}, 100
    assert [%{data: %{"available" => false}}] = StreamHub.subscribe(nil, hub)

    set(source, {:ok, overview(%{"run_queue" => 7})})
    tick(hub)
    assert %{event: "overview", data: %{"system" => %{"run_queue" => 7}}} = next_event()
  end

  test "a hub whose first reads failed tells who waited of everything the first good one found" do
    %{hub: hub, source: source} = start_hub()
    set(source, {:error, :down})
    assert [%{data: %{"topics" => [], "available" => false}}] = StreamHub.subscribe(nil, hub)

    orders = %{"name" => "orders", "bytes" => 1}
    set(source, {:ok, overview(%{"run_queue" => 0}, %{"orders" => orders})})
    tick(hub)

    assert %{event: "overview", data: data} = next_event()
    assert data == %{"system" => %{"run_queue" => 0}, "topics" => %{"changed" => [orders], "removed" => []}}
  end

  test "a read that works after one that failed is said even when nothing changed" do
    nothing = %{"system" => %{}, "topics" => %{"changed" => [], "removed" => []}}

    for found <- [overview(%{"run_queue" => 0}), overview(%{})] do
      %{hub: hub, source: source} = start_hub()
      set(source, {:ok, found})
      StreamHub.subscribe(nil, hub)
      set(source, {:error, :down})
      tick(hub)
      assert %{event: "error"} = next_event()

      set(source, {:ok, found})
      tick(hub)
      assert %{event: "overview", data: ^nothing} = next_event()
      tick(hub)
      refute_receive {:console_stream_event, _}, 50
      StreamHub.unsubscribe(hub)
    end
  end

  describe "whether the node serves" do
    @live %{"reads" => true, "writes" => true, "failing" => []}
    @nothing %{"system" => %{}, "topics" => %{"changed" => [], "removed" => []}}

    # A hub whose checks answer what the test last put in the Agent.
    defp start_judged(failing) do
      {:ok, checks} = Agent.start_link(fn -> failing end)
      Map.put(start_hub(read_serving: fn -> Agent.get(checks, & &1) end), :checks, checks)
    end

    defp down(failing, reads), do: %{"reads" => reads, "writes" => false, "failing" => failing}

    test "is told once it is known, and again only when it changes" do
      %{hub: hub, checks: checks} = start_judged([])
      assert [%{data: %{"serving" => nil}}] = StreamHub.subscribe(nil, hub)
      told = Map.put(@nothing, "serving", @live)
      assert %{event: "overview", data: ^told} = next_event()
      assert [%{data: %{"serving" => @live}}] = StreamHub.subscribe(nil, hub)

      tick(hub)
      refute_receive {:console_stream_event, _}, 100

      set(checks, ["replica_floor"])
      tick(hub)
      down = down(["replica_floor"], true)
      assert %{event: "overview", data: %{"serving" => ^down}} = next_event()

      set(checks, [])
      tick(hub)
      assert %{event: "overview", data: %{"serving" => @live}} = next_event()
    end

    test "a broker that misses one read is busy, and one that misses two does not serve" do
      %{hub: hub, source: source} = start_judged([])
      StreamHub.subscribe(nil, hub)
      assert %{data: %{"serving" => @live}} = next_event()

      set(source, {:stale, overview(%{"run_queue" => 0})})
      tick(hub)
      set(source, {:ok, overview(%{"run_queue" => 0})})
      tick(hub)
      set(source, {:stale, overview(%{"run_queue" => 0})})
      tick(hub)
      refute_receive {:console_stream_event, _}, 100

      tick(hub)
      down = down(["broker"], false)
      assert %{event: "overview", data: %{"serving" => ^down}} = next_event()

      set(source, {:ok, overview(%{"run_queue" => 0})})
      tick(hub)
      assert %{event: "overview", data: %{"serving" => @live}} = next_event()
    end

    test "while the overview cannot be read it is told as an error, which says nothing was read" do
      %{hub: hub, source: source, checks: checks} = start_judged([])
      StreamHub.subscribe(nil, hub)
      assert %{data: %{"serving" => @live}} = next_event()

      set(source, {:error, :down})
      tick(hub)
      assert %{event: "error", data: data} = next_event()
      refute Map.has_key?(data, "serving")
      tick(hub)
      down = down(["broker"], false)
      assert %{event: "error", data: %{"type" => "errors.http.unavailable", "serving" => ^down}} = next_event()

      set(checks, ["control_plane"])
      tick(hub)
      down = down(["broker", "control_plane"], false)
      assert %{event: "error", data: %{"serving" => ^down}} = next_event()
      assert [%{data: %{"available" => false, "serving" => ^down}}] = StreamHub.subscribe(nil, hub)
    end

    test "a change of both the overview and whether it serves is one event" do
      %{hub: hub, source: source} = start_hub()
      StreamHub.subscribe(nil, hub)
      set(source, {:stale, overview(%{"run_queue" => 1})})
      tick(hub)
      assert %{event: "overview", data: data} = next_event()
      refute Map.has_key?(data, "serving")
      set(source, {:stale, overview(%{"run_queue" => 2})})
      tick(hub)
      down = down(["broker"], false)
      assert %{event: "overview", data: %{"system" => %{"run_queue" => 2}, "serving" => ^down}} = next_event()
      refute_receive {:console_stream_event, _}, 50
    end

    @tag :capture_log
    test "checks that could not even be made all fail, and are made again" do
      {:ok, broken} = Agent.start_link(fn -> true end)
      read = fn -> if Agent.get(broken, & &1), do: exit(:broken), else: [] end
      %{hub: hub} = start_hub(read_serving: read)
      StreamHub.subscribe(nil, hub)
      down = down(Serving.unread(), false)
      assert %{data: %{"serving" => ^down}} = next_event()
      set(broken, false)
      tick(hub)
      assert %{data: %{"serving" => @live}} = next_event()
    end

    test "checks that take long hold up no event, and are made one at a time" do
      parent = self()

      read = fn ->
        send(parent, :checked)
        never_answers()
      end

      %{hub: hub, source: source} = start_hub(read_serving: read)
      StreamHub.subscribe(nil, hub)
      assert_receive :checked

      for n <- 1..3 do
        set(source, {:ok, overview(%{"run_queue" => n})})
        tick(hub)
        assert %{event: "overview", data: %{"system" => %{"run_queue" => ^n}}} = next_event()
      end

      refute_received :checked
    end

    test "a hub that was idle tells nothing of before, nor of checks begun then" do
      parent = self()

      read = fn ->
        send(parent, {:checking, self()})
        receive do: ({:answer, failing} -> failing)
      end

      %{hub: hub} = start_hub(read_serving: read)
      StreamHub.subscribe(nil, hub)
      assert_receive {:checking, first}
      send(first, {:answer, ["replica_floor"]})
      assert %{data: %{"serving" => %{"writes" => false}}} = next_event()
      tick(hub)
      assert_receive {:checking, of_before}

      StreamHub.unsubscribe(hub)
      assert [%{data: %{"serving" => nil}}] = StreamHub.subscribe(nil, hub)
      assert_receive {:checking, of_now}
      send(of_before, {:answer, ["replica_floor"]})
      refute_receive {:console_stream_event, _}, 100
      send(of_now, {:answer, []})
      assert %{data: %{"serving" => @live}} = next_event()
    end
  end

  test "it samples once per tick however many subscribe, and not at all with none" do
    %{hub: hub, source: source} = start_hub(interval_ms: 20)
    ref = make_ref()
    parent = self()

    :telemetry.attach(
      "stream-hub-#{inspect(ref)}",
      [:malachi, :console, :stream, :sample],
      fn _event, measurements, _meta, _ ->
        send(parent, {ref, measurements.subscribers})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach("stream-hub-#{inspect(ref)}") end)

    subscribers =
      for _n <- 1..5 do
        Task.async(fn ->
          StreamHub.subscribe(nil, hub)
          receive do: (:stop -> :ok)
        end)
      end

    Process.sleep(150)
    samples = collect(ref)
    # every sample was taken once for all of them, however many there were
    assert length(samples) in 1..10
    assert Enum.max(samples) <= 5

    for task <- subscribers, do: send(task.pid, :stop)
    Enum.each(subscribers, &Task.await/1)
    Process.sleep(60)
    collect(ref)
    set(source, {:ok, overview(%{"run_queue" => 1})})
    Process.sleep(100)
    assert collect(ref) == []
  end

  defp collect(ref, acc \\ []) do
    receive do
      {^ref, subscribers} -> collect(ref, [subscribers | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end

  test "a hub that was idle samples before answering, so a resume sees what changed meanwhile" do
    %{hub: hub, source: source} = start_hub()

    task = Task.async(fn -> StreamHub.subscribe(nil, hub) end)
    [%{id: id}] = Task.await(task)
    # its only subscriber is gone; the hub goes idle
    Process.sleep(50)

    set(source, {:ok, overview(%{"run_queue" => 42})})
    assert [%{event: "overview", data: %{"system" => %{"run_queue" => 42}}}] = StreamHub.subscribe(id, hub)
  end

  describe "read_overview/0" do
    setup do
      Sampler.clear()
      on_exit(fn -> Sampler.clear() end)
    end

    test "carries every served series and this node's topics" do
      assert {:ok, %{"system" => system, "topics" => topics}} = StreamHub.read_overview()
      assert Map.keys(system) |> Enum.sort() == Reads.history_series()
      assert is_map(topics)
    end

    test "is an error when the metadata cannot be read, and stale when it once was" do
      suspended = fn check ->
        :ok = :sys.suspend(Malachi.LogBroker)

        try do
          check.()
        after
          :sys.resume(Malachi.LogBroker)
        end
      end

      suspended.(fn -> assert {:error, :metadata_unavailable} = StreamHub.read_overview() end)
      Sampler.clear()
      assert {:ok, _overview} = StreamHub.read_overview()
      Process.sleep(Sampler.interval_ms() + 5)
      suspended.(fn -> assert {:stale, %{"topics" => _}} = StreamHub.read_overview() end)
    end

    test "is an error, and not a node without topics, when the broker is not there" do
      broker = Process.whereis(Malachi.LogBroker)
      Process.unregister(Malachi.LogBroker)

      try do
        assert {:error, :metadata_unavailable} = StreamHub.read_overview()
      after
        Process.register(broker, Malachi.LogBroker)
      end
    end
  end

  test "a ring size setting that is not a positive integer falls back to the default" do
    Application.put_env(:malachi, :console_stream_ring_size, 0)
    on_exit(fn -> Application.delete_env(:malachi, :console_stream_ring_size) end)
    name = :"hub_default_#{System.unique_integer([:positive])}"
    start_supervised!({StreamHub, name: name, read: fn -> {:ok, overview(%{})} end, interval_ms: 3_600_000}, id: name)
    assert :sys.get_state(name).ring_size == 300
  end
end
