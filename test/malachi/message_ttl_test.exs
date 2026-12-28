defmodule Malachi.MessageTtlTest do
  # The per-message TTL through a whole broker, on a clock the tests move: what the broker stamps, what it takes
  # the topic's default from, and what a reader still gets afterwards.
  use ExUnit.Case, async: true

  import Malachi.Test.PollingHelper
  import Malachi.Test.TeardownHelper

  alias Malachi.BrokerServer
  alias Malachi.Log.Expiry
  alias Malachi.Log.Record

  @moduletag :tmp_dir

  @start 1_800_000_000_000
  @stamp Expiry.stamp_header()
  @ttl Expiry.ttl_header()

  setup do
    clock = start_supervised!({Agent, fn -> @start end}, id: :clock)
    policies = start_supervised!({Agent, fn -> %{} end}, id: :policies)
    {:ok, clock: clock, policies: policies}
  end

  defp start(ctx, opts \\ []) do
    clock = ctx.clock
    opts = Keyword.merge([clock: fn -> Agent.get(clock, & &1) end, policy_reader: reader(ctx)], opts)
    {:ok, server} = BrokerServer.start_link(ctx.tmp_dir, opts)
    on_exit(fn -> stop_quietly(server) end)
    {:ok, root} = BrokerServer.create_topic(server, "events", 4)
    {server, root}
  end

  # Reads the policies of the test and counts how often it was asked. A policy held as a function is what it answers.
  defp reader(ctx) do
    policies = ctx.policies
    test = self()

    fn name ->
      send(test, {:policy_read, name})

      case Agent.get(policies, &Map.get(&1, name)) do
        answer when is_function(answer, 0) -> answer.()
        policy -> {:ok, policy}
      end
    end
  end

  defp define(ctx, policy), do: Agent.update(ctx.policies, &Map.put(&1, "p", policy))

  defp bind(server), do: :ok = BrokerServer.bind_topic_policy(server, "events", "p")

  defp record(value, headers \\ []), do: Record.new(value, key: "k", headers: headers, timestamp: 1)

  defp stream_append(server, root, records) do
    reqids =
      BrokerServer.send_stream_produce(server, root, records, :label, :gen_server.reqids_new(), :otel_ctx.get_current())

    {{:reply, {reply, scale}}, :label, _reqids} = :gen_server.receive_response(reqids, 5_000, true)
    assert is_float(scale)
    reply
  end

  defp stored(server, root) do
    {:ok, records} = BrokerServer.read(server, root, 0, 100)
    records
  end

  describe "the stamp" do
    test "is written by the broker's clock on both ways in, and a forged one is dropped", ctx do
      {server, root} = start(ctx)
      {:ok, _} = BrokerServer.produce(server, "events", [record("a", [{@ttl, "1000"}, {@stamp, "1"}])])
      {:ok, _} = stream_append(server, root, [record("b", [{@ttl, "2000"}]), record("c", [{@stamp, "1"}, {"x", "y"}])])

      assert Enum.map(stored(server, root), & &1.headers) == [
               [{@ttl, "1000"}, {@stamp, "#{@start + 1000}"}],
               [{@ttl, "2000"}, {@stamp, "#{@start + 2000}"}],
               [{"x", "y"}]
             ]
    end

    test "a lifetime that is not one refuses the whole append and stores nothing", ctx do
      {server, root} = start(ctx)
      records = [record("a"), record("b", [{@ttl, "soon"}])]
      assert BrokerServer.produce(server, "events", records) == {:error, :invalid_ttl}
      assert stream_append(server, root, records) == {:error, :invalid_ttl}

      {:ok, placements} = BrokerServer.produce(server, "events", [record("c")])
      assert placements == %{root => {0, 0}}
    end

    test "group commit stores the same stamp", ctx do
      {server, root} = start(ctx, group_commit: true)
      {:ok, _} = BrokerServer.produce(server, "events", [record("a", [{@ttl, "1000"}])])
      assert [%Record{headers: [_ttl, {@stamp, stamp}]}] = stored(server, root)
      assert stamp == "#{@start + 1000}"
    end
  end

  describe "the topic's default" do
    test "stamps a message that asks for nothing, and cuts one that asks for more", ctx do
      define(ctx, %{default_ttl_ms: 500})
      {server, root} = start(ctx)
      bind(server)

      records = [record("a"), record("b", [{@ttl, "9000"}]), record("c", [{@ttl, "20"}])]
      {:ok, _} = BrokerServer.produce(server, "events", records)
      assert Enum.map(stored(server, root), &Expiry.expires_at(&1.headers)) == [@start + 500, @start + 500, @start + 20]
    end

    test "is read once for many produces, and never for a topic with no policy", ctx do
      {server, _root} = start(ctx)
      {:ok, _} = BrokerServer.produce(server, "events", [record("a")])
      refute_received {:policy_read, _name}

      define(ctx, %{retention: %{max_bytes: 1}})
      bind(server)
      for _ <- 1..5, do: {:ok, _} = BrokerServer.produce(server, "events", [record("a")])
      assert_received {:policy_read, "p"}
      refute_received {:policy_read, "p"}
    end

    test "a name nothing defines sets no lifetime", ctx do
      {server, root} = start(ctx)
      bind(server)
      {:ok, _} = BrokerServer.produce(server, "events", [record("a")])
      assert [%Record{headers: []}] = stored(server, root)
    end

    test "produces wait for the first read in order, and the loop goes on meanwhile", ctx do
      test = self()

      define(ctx, fn ->
        send(test, {:reading, self()})
        receive do: (:go -> {:ok, %{default_ttl_ms: 5}})
      end)

      {server, root} = start(ctx)
      bind(server)

      waiting =
        for value <- ["a", "b"] do
          task = Task.async(fn -> BrokerServer.produce(server, "events", [record(value)]) end)
          wait_until!(fn -> waiting_count(server) >= if(value == "a", do: 1, else: 2) end)
          task
        end

      streamed = Task.async(fn -> stream_append(server, root, [record("c")]) end)
      wait_until!(fn -> waiting_count(server) == 3 end)
      assert_receive {:reading, reader}

      # the loop answers while the store does not
      assert BrokerServer.active_range_ids(server, "events") == [root]

      send(reader, :go)
      for task <- waiting ++ [streamed], do: assert({:ok, _} = Task.await(task))
      assert Enum.map(stored(server, root), & &1.value) == ["a", "b", "c"]
      assert Enum.all?(stored(server, root), &(Expiry.expires_at(&1.headers) == @start + 5))
      refute_received {:reading, _again}
    end

    test "a policy that was never read refuses the produce, and a later one succeeds", ctx do
      {server, root} = start(ctx)
      bind(server)

      for failure <- [fn -> {:error, :timeout} end, fn -> exit(:boom) end] do
        define(ctx, failure)
        assert BrokerServer.produce(server, "events", [record("a")]) == {:error, :policy_unavailable}
        assert stream_append(server, root, [record("a")]) == {:error, :policy_unavailable}
      end

      define(ctx, %{default_ttl_ms: 5})
      assert {:ok, _} = BrokerServer.produce(server, "events", [record("a")])
    end
  end

  defp waiting_count(server),
    do:
      server
      |> :sys.get_state()
      |> Map.fetch!(:ttl_defaults)
      |> Map.fetch!(:waiting)
      |> Map.values()
      |> List.flatten()
      |> length()
end
