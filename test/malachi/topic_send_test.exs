defmodule Malachi.TopicSendTest do
  # async: false. Changes the publish quotas and the backlog table of the node.
  use ExUnit.Case, async: false

  import Malachi.Test.TeardownHelper

  require Record

  alias Malachi.BrokerServer
  alias Malachi.Log.Record, as: LogRecord
  alias Malachi.Metadata
  alias Malachi.RateLimiter
  alias Malachi.Test.ReadBack
  alias Malachi.TopicSend

  @moduletag :tmp_dir
  @span_fields Record.extract(:span, from_lib: "opentelemetry/include/otel_span.hrl")
  Record.defrecordp(:span, @span_fields)

  setup %{tmp_dir: dir} do
    {:ok, broker} = BrokerServer.start_link(dir, [])
    on_exit(fn -> stop_quietly(broker) end)
    {:ok, root} = BrokerServer.create_topic(broker, "events", 4)
    test = self()

    # The real broker of this test, wherever the send thinks it is, telling the test it was asked.
    append = fn server, range_id, records, timeout ->
      send(test, {:appended, server, range_id})
      BrokerServer.append(broker, range_id, records, timeout)
    end

    opts = [read: fn _topic -> {:ok, BrokerServer.metadata(broker)} end, append: append, pause_ms: 1]
    %{broker: broker, root: root, opts: opts, user: "sender_#{System.unique_integer([:positive])}"}
  end

  defp record(opts \\ []), do: LogRecord.new(Keyword.get(opts, :value, "v"), Keyword.take(opts, [:key, :headers]))

  # `opts` with the append answered by `replies`, one a call, and then by the broker.
  defp answering(opts, replies) do
    {:ok, left} = Agent.start_link(fn -> replies end)
    real = opts[:append]

    Keyword.put(opts, :append, fn server, range_id, records, timeout ->
      case Agent.get_and_update(left, fn left -> {List.first(left), Enum.drop(left, 1)} end) do
        nil -> real.(server, range_id, records, timeout)
        reply -> send(self(), {:refused, reply}) && reply
      end
    end)
  end

  defp env(changes) do
    prior = for {key, _value} <- changes, do: {key, Application.get_env(:malachi, key)}
    for {key, value} <- changes, do: Application.put_env(:malachi, key, value)

    on_exit(fn ->
      for {key, value} <- prior,
          do:
            if(value == nil, do: Application.delete_env(:malachi, key), else: Application.put_env(:malachi, key, value))
    end)
  end

  test "a record is stored as it was given, and answered with where it is", ctx do
    binary = <<0, 255, 128>>
    record = record(key: binary, value: binary, headers: [{"h", binary}, {"h", "again"}])

    assert {:ok, %{root: 0, node: here, range: %{id: root}}} = TopicSend.inspect("events", record, ctx.opts)
    assert {here, root} == {node(), ctx.root}
    refute_received {:appended, _server, _range}

    assert {:ok, %{range: %{id: ^root}, offset: 0}} = TopicSend.send(ctx.user, "events", 0, record, ctx.opts)
    assert {:ok, %{offset: 1}} = TopicSend.send(ctx.user, "events", 0, record(), ctx.opts)
    assert_received {:appended, {Malachi.LogBroker, ^here}, ^root}

    assert {:ok, [stored, keyless]} = BrokerServer.read(ctx.broker, root, 0, 10)
    assert %{key: ^binary, value: ^binary, headers: [{"h", ^binary}, {"h", "again"}]} = stored
    assert keyless.key == nil
  end

  test "it goes to the range that owns its key, split after the caller looked", ctx do
    {:ok, _first} = TopicSend.send(ctx.user, "events", 0, record(key: "k1"), ctx.opts)
    {:ok, left, right} = BrokerServer.split_range(ctx.broker, ctx.root)

    sent = for n <- 1..20, do: TopicSend.send(ctx.user, "events", 0, record(key: "k#{n}", value: "#{n}"), ctx.opts)

    assert sent |> Enum.map(fn {:ok, %{range: range}} -> range.id end) |> Enum.uniq() |> Enum.sort() ==
             Enum.sort([left, right])

    assert Enum.sort(ReadBack.values(ctx.broker, "events") -- ["v"]) == Enum.sort(for n <- 1..20, do: "#{n}")
  end

  describe "a range split between the look and the append" do
    # The first read, which routes the send, is from before the split; the ones after it are answered by `later`.
    defp stale_first(ctx, later) do
      stale = BrokerServer.metadata(ctx.broker)
      {:ok, _left, _right} = BrokerServer.split_range(ctx.broker, ctx.root)
      {:ok, reads} = Agent.start_link(fn -> 0 end)

      Keyword.put(ctx.opts, :read, fn _topic ->
        if Agent.get_and_update(reads, &{&1, &1 + 1}) == 0, do: {:ok, stale}, else: later.()
      end)
    end

    test "answers with the child that stored the record", ctx do
      opts = stale_first(ctx, fn -> {:ok, BrokerServer.metadata(ctx.broker)} end)
      assert {:ok, %{range: range, offset: 0}} = TopicSend.send(ctx.user, "events", 0, record(key: "k1"), opts)
      root = ctx.root
      assert_received {:appended, _server, ^root}
      assert range == Metadata.get_range(BrokerServer.metadata(ctx.broker), range.id)
      assert range.id != root
      assert {:ok, [%{key: "k1", value: "v"}]} = BrokerServer.read(ctx.broker, range.id, 0, 10)
    end

    test "is not known when the child cannot be read, and never refused: the record is stored", ctx do
      stale = BrokerServer.metadata(ctx.broker)

      for {later, sent} <- [{fn -> {:error, :unavailable} end, 1}, {fn -> {:ok, stale} end, 2}] do
        opts =
          if sent == 1,
            do: stale_first(ctx, later),
            else: Keyword.put(ctx.opts, :read, fn _topic -> later.() end)

        assert TopicSend.send(ctx.user, "events", 0, record(key: "k1"), opts) == {:unknown, :range_unread}
        assert length(ReadBack.values(ctx.broker, "events")) == sent
      end
    end
  end

  describe "a route that moved" do
    test "is read again, and the record stored once", ctx do
      moved = [{:error, :not_primary}, {:error, {:sealed, 7}}]
      assert {:ok, %{offset: 0}} = TopicSend.send(ctx.user, "events", 0, record(), answering(ctx.opts, moved))
      assert ReadBack.values(ctx.broker, "events") == ["v"]
    end

    test "is given up on after three tries, with nothing stored", ctx do
      moved = List.duplicate({:error, :key_outside_range}, 4)
      assert TopicSend.send(ctx.user, "events", 0, record(), answering(ctx.opts, moved)) == {:error, :route_moved}
      assert for({:refused, _} <- Process.info(self(), :messages) |> elem(1), do: 1) |> length() == 3
      assert ReadBack.values(ctx.broker, "events") == []
    end

    test "is given up on once it is late to start, with nothing stored", ctx do
      opts = ctx.opts |> answering([{:error, :not_primary}]) |> Keyword.put(:start_within_ms, 0)
      assert TopicSend.send(ctx.user, "events", 0, record(), opts) == {:error, :route_moved}
      assert_received {:refused, _reason}
      refute_received {:appended, _server, _range}
      assert ReadBack.values(ctx.broker, "events") == []
    end

    test "and then cannot be read is still a refusal: nothing was stored", ctx do
      {:ok, reads} = Agent.start_link(fn -> 0 end)
      metadata = BrokerServer.metadata(ctx.broker)

      read = fn _topic ->
        if Agent.get_and_update(reads, &{&1, &1 + 1}) == 0, do: {:ok, metadata}, else: {:error, :unavailable}
      end

      opts = ctx.opts |> Keyword.put(:read, read) |> answering([{:error, :not_primary}])
      assert TopicSend.send(ctx.user, "events", 0, record(), opts) == {:error, :unavailable}
    end
  end

  test "a topic that is gone, or another one under its name, is not written to", ctx do
    assert TopicSend.inspect("missing", record(), ctx.opts) == {:error, :no_such_topic}
    assert TopicSend.send(ctx.user, "missing", 0, record(), ctx.opts) == {:error, :no_such_topic}
    assert TopicSend.send(ctx.user, "events", 5, record(), ctx.opts) == {:error, :topic_changed}
    unread = Keyword.put(ctx.opts, :read, fn _topic -> {:error, :timeout} end)
    assert TopicSend.inspect("events", record(), unread) == {:error, :unavailable}

    sealed = fn _topic ->
      {:ok, update_in(BrokerServer.metadata(ctx.broker).ranges[ctx.root], &%{&1 | state: :sealed})}
    end

    assert TopicSend.inspect("events", record(), Keyword.put(ctx.opts, :read, sealed)) == {:error, :no_such_topic}
    refute_received {:appended, _server, _range}
  end

  test "a refusal that proves nothing was stored is one, and anything else is not known, and never tried again", ctx do
    for reason <- [:overloaded, :insufficient_replicas, :policy_unavailable, :invalid_ttl, :no_such_topic] do
      assert TopicSend.send(ctx.user, "events", 0, record(), answering(ctx.opts, [{:error, reason}])) ==
               {:error, reason}
    end

    for {reason, told} <- [
          {{:no_answer, :timeout}, :timeout},
          {{:no_answer, :nodedown}, :nodedown},
          {:no_quorum, :no_quorum},
          {:flush_failed, :flush_failed},
          {{:storage, :enospc}, :storage},
          {{:unroutable, "k"}, :unroutable},
          {"odd", :failed}
        ] do
      assert TopicSend.send(ctx.user, "events", 0, record(), answering(ctx.opts, [{:error, reason}])) ==
               {:unknown, told}
    end

    refute_received {:appended, _server, _range}
  end

  test "the leader is asked, wherever it is", ctx do
    {:ok, _first} = TopicSend.send(ctx.user, "events", 0, record(), ctx.opts)
    assert_received {:appended, {Malachi.LogBroker, here}, _range} when here == node()

    elsewhere = fn _topic ->
      metadata = BrokerServer.metadata(ctx.broker)
      [segment] = Metadata.segments_of_range(metadata, ctx.root)
      {:ok, put_in(metadata.segments[segment.id].replica_set, [{Malachi.LogReplication, :other@host}])}
    end

    opts = Keyword.put(ctx.opts, :read, elsewhere)
    assert {:ok, %{node: :other@host}} = TopicSend.inspect("events", record(), opts)
    assert {:ok, _stored} = TopicSend.send(ctx.user, "events", 0, record(), opts)
    assert_received {:appended, {Malachi.LogBroker, :other@host}, _range}
  end

  # The table of verdicts is written by its owner alone.
  defp verdict(write) do
    :sys.replace_state(Malachi.Retention.BacklogQuota, fn state ->
      write.(:malachi_backlog_quota)
      state
    end)
  end

  describe "quotas" do
    test "the send is charged once, however often its route moved, and refused with how long to wait", ctx do
      env(publish_rate_limit: 1, publish_rate_window_ms: 3_600_000)
      moved = answering(ctx.opts, [{:error, :not_primary}])
      assert {:ok, _stored} = TopicSend.send(ctx.user, "events", 0, record(), moved)
      assert {:error, {:rate_limited, wait}} = TopicSend.send(ctx.user, "events", 0, record(), ctx.opts)
      assert wait > 0
      # looking spends nothing, and says nothing of a window that will have passed
      assert {:ok, _route} = TopicSend.inspect("events", record(), ctx.opts)
    end

    test "a record no window could take is told before it is sent, by its size in a batch", ctx do
      record = record(value: String.duplicate("x", 100))
      size = TopicSend.charged_bytes(record)
      assert size > 100
      env(publish_bytes_rate_limit: size, publish_bytes_rate_window_ms: 3_600_000)
      assert {:ok, _route} = TopicSend.inspect("events", record, ctx.opts)
      env(publish_bytes_rate_limit: size - 1)
      assert TopicSend.inspect("events", record, ctx.opts) == {:error, :quota_too_small}
      assert TopicSend.send(ctx.user, "events", 0, record, ctx.opts) == {:error, :quota_too_small}
      assert RateLimiter.enabled?()
    end

    test "a topic over its backlog quota takes no record, and none is charged", ctx do
      env(publish_rate_limit: 1, publish_rate_window_ms: 3_600_000)
      over = {"events", System.monotonic_time(:millisecond) + 60_000}
      verdict(&:ets.insert(&1, over))
      on_exit(fn -> verdict(&:ets.delete(&1, "events")) end)

      assert TopicSend.inspect("events", record(), ctx.opts) == {:error, :backlog_full}
      assert TopicSend.send(ctx.user, "events", 0, record(), ctx.opts) == {:error, :backlog_full}
      verdict(&:ets.delete(&1, "events"))
      assert {:ok, _stored} = TopicSend.send(ctx.user, "events", 0, record(), ctx.opts)
    end
  end

  test "its span and its count say how much, never what", ctx do
    :otel_simple_processor.set_exporter(:otel_exporter_pid, self())
    on_exit(fn -> :otel_simple_processor.set_exporter(:none) end)
    :telemetry.attach("topic-send-test", [:malachi, :produce], &__MODULE__.told/4, self())
    on_exit(fn -> :telemetry.detach("topic-send-test") end)
    secret = record(key: "canary-key", value: "canary-value", headers: [{"canary-name", "canary-header"}])

    {:ok, _stored} = TopicSend.send(ctx.user, "events", 0, secret, ctx.opts)
    assert_received {:produced, %{count: 1, bytes: 12}, %{topic: "events"}}
    assert_receive {:span, span(name: "malachi.console.send", attributes: attributes)}
    assert %{"malachi.bytes": 12, "malachi.result": "ok"} = atoms(:otel_attributes.map(attributes))

    {:unknown, :unroutable} =
      TopicSend.send(ctx.user, "events", 0, secret, answering(ctx.opts, [{:error, {:unroutable, "canary-key"}}]))

    assert_receive {:span, span(name: "malachi.console.send") = failed}
    refute inspect(failed, limit: :infinity) =~ "canary"
    refute_received {:produced, _count, _topic}
  end

  def told(_event, measured, metadata, test), do: send(test, {:produced, measured, metadata})

  defp atoms(attributes), do: Map.new(attributes, fn {name, value} -> {:"#{name}", value} end)

  test "an append says how the broker failed to answer, and not with what it was asked", ctx do
    record = record(value: "canary")
    assert BrokerServer.append(:nobody_here, ctx.root, [record]) == {:error, {:no_answer, :noproc}}

    assert BrokerServer.append({Malachi.LogBroker, :nowhere@nohost}, ctx.root, [record]) in [
             {:error, {:no_answer, :nodedown}},
             {:error, {:no_answer, :noproc}},
             {:error, {:no_answer, :crashed}}
           ]

    :sys.suspend(ctx.broker)
    assert BrokerServer.append(ctx.broker, ctx.root, [record], 20) == {:error, {:no_answer, :timeout}}
    :sys.resume(ctx.broker)
  end
end
