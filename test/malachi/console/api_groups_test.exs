defmodule Malachi.Console.ApiGroupsTest do
  # `GET /api/v1/groups` and `GET /api/v1/groups/:group?topic=` against the test node's own broker and
  # node-wide group coordinator: a member joined through the group keys shows up with its ranges.
  # `Malachi.Console.GroupsViewTest` covers the shapes.
  #
  # async: false. The coordinator, the broker and the sampler are the node's.
  use ExUnit.Case, async: false

  alias Malachi.BrokerServer
  alias Malachi.Cluster.PolicyStore
  alias Malachi.Console.Reads
  alias Malachi.Console.Sampler
  alias Malachi.Console.Samples
  alias Malachi.Consumer.GroupCoordinator
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Policies
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.PollingHelper

  # The join below asks the node's own group coordinator, which refuses with `:not_owner` under a router
  # topology a sharded broker of another test left behind.
  setup {Malachi.Test.RouterTopology, :clear}

  setup do
    Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)
    Sampler.clear()
    on_exit(fn -> Sampler.clear() end)

    topic = "api_groups_#{System.unique_integer([:positive])}"
    {:ok, _root} = BrokerServer.create_topic(Malachi.LogBroker, topic, 4)
    {:ok, %{ranges: [_ | _]}} = GroupCoordinator.join_group(Malachi.LogGroupCoordinator, "api-group", topic, "member-1")
    on_exit(fn -> GroupCoordinator.leave(Malachi.LogGroupCoordinator, "api-group", topic, "member-1") end)

    %{topic: topic, token: AccessHelper.account!("groups_viewer", [], :viewer)}
  end

  defp get(path, token), do: AccessHelper.call("GET", path, token, [])

  test "a group with a member is listed with its coordinator and generation", %{topic: topic, token: token} do
    assert %{status: 200, json: body} = get("/api/v1/groups?topic=#{topic}", token)

    assert [%{"group" => "api-group", "topic" => ^topic, "members" => 1, "generation" => generation} = row] =
             body["groups"]

    assert is_integer(generation)
    assert row["coordinator"] == Atom.to_string(node())
    assert %{"unanswered_coordinators" => 0, "unanswered_nodes" => [], "complete" => true} = body

    # a second group pages after the first by token
    {:ok, _} = GroupCoordinator.join_group(Malachi.LogGroupCoordinator, "api-group-2", topic, "member-2")
    on_exit(fn -> GroupCoordinator.leave(Malachi.LogGroupCoordinator, "api-group-2", topic, "member-2") end)
    Sampler.clear()
    assert %{status: 200, json: first} = get("/api/v1/groups?topic=#{topic}&page_size=1", token)
    assert [%{"group" => "api-group"}] = first["groups"]

    assert %{status: 200, json: second} =
             get("/api/v1/groups?topic=#{topic}&page_size=1&page_token=" <> first["next_page_token"], token)

    assert [%{"group" => "api-group-2"}] = second["groups"]
    assert second["next_page_token"] == ""

    # without the filter it is one of every group on the node
    assert %{status: 200, json: %{"groups" => all}} = get("/api/v1/groups?page_size=1000", token)
    assert Enum.any?(all, &(&1["topic"] == topic))
  end

  test "a group's detail names its member's ranges, and positions it has not committed are absent",
       %{topic: topic, token: token} do
    assert %{status: 200, json: detail} = get("/api/v1/groups/api-group?topic=#{topic}", token)
    assert [%{"member" => "member-1", "ranges" => ranges, "idle_ms" => idle}] = detail["members"]
    assert ranges != [] and Enum.all?(ranges, &is_integer/1)
    assert is_integer(idle) and idle >= 0
    assert detail["positions"] == []
    assert {:ok, _at, 0} = DateTime.from_iso8601(detail["sampled_at"])
  end

  test "a committed range comes with how far behind its reader is and what retention would do to it",
       %{topic: topic, token: token} do
    :ok = BrokerServer.commit_offset(Malachi.LogBroker, "api-group", topic, %{{topic, 0} => {0, 0}}, committing(topic))
    Sampler.clear()

    assert %{status: 200, json: detail} = get("/api/v1/groups/api-group?topic=#{topic}", token)
    assert is_integer(detail["last_commit_age_ms"])
    assert [%{"range" => 0} = position] = detail["positions"]
    refute is_map_key(position, "time_lag_ms")

    assert position["behind"] == %{
             "records" => %{"count" => 0, "estimate" => false},
             "sealed_bytes" => %{"count" => 0, "estimate" => true}
           }

    assert position["headroom"] == %{"state" => "reserved", "reason" => nil}
  end

  describe "a group part of the way through a range's active segment" do
    setup ctx do
      {:ok, _placements} =
        BrokerServer.produce(
          Malachi.LogBroker,
          ctx.topic,
          for(i <- 0..99, do: %{Record.new("v#{i}", key: "k#{i}") | timestamp: 1_000 + i})
        )

      commit(ctx.topic, {0, 40})
    end

    defp commit(topic, position) do
      :ok =
        BrokerServer.commit_offset(Malachi.LogBroker, "api-group", topic, %{{topic, 0} => position}, committing(topic))

      Sampler.clear()
    end

    defp only_position(ctx, query \\ "") do
      assert %{status: 200, json: %{"positions" => [position]} = detail} =
               get("/api/v1/groups/api-group?topic=#{ctx.topic}" <> query, ctx.token)

      {position, detail}
    end

    # Answers the reads of this node as `:erpc` would, but for `function`, which `failing` stands in for.
    defp with_failing(function, failing) do
      rpc = fn
        _node, _module, ^function, _args, _timeout -> failing.()
        node, module, other, args, timeout -> :erpc.call(node, module, other, args, timeout)
      end

      Application.put_env(:malachi, :console_fanout, rpc: rpc)
      on_exit(fn -> Application.delete_env(:malachi, :console_fanout) end)
    end

    test "has the rest of its records behind, exactly, and no bytes of a segment that did not seal", ctx do
      assert {%{"behind" => behind}, detail} = only_position(ctx)
      assert behind["records"] == %{"count" => 60, "estimate" => false}
      assert behind["sealed_bytes"] == %{"count" => 0, "estimate" => true}
      assert %{"unanswered_nodes" => [], "unsupported_nodes" => []} = detail
    end

    test "its time lag is the age of the first record it has not read, read only when asked for", ctx do
      before = System.system_time(:millisecond)
      assert {%{"time_lag_ms" => lag}, _detail} = only_position(ctx, "&time_lag=true")
      assert lag in (before - 1_040)..(System.system_time(:millisecond) - 1_040)

      Sampler.clear()
      test = self()

      with_failing(:first_unread_times, fn ->
        send(test, :read)
        %{}
      end)

      for query <- ["", "&time_lag=false"], do: refute(is_map_key(elem(only_position(ctx, query), 0), "time_lag_ms"))
      refute_received :read
      # the stand-in is what a request that asks for it reaches
      only_position(ctx, "&time_lag=true")
      assert_received :read

      commit(ctx.topic, {0, 100})
      assert {%{"time_lag_ms" => nil, "behind" => behind}, _detail} = only_position(ctx, "&time_lag=true")
      assert behind["records"]["count"] == 0
      refute_received :read
      assert %{status: 400} = get("/api/v1/groups/api-group?topic=#{ctx.topic}&time_lag=yes", ctx.token)
    end

    test "how far behind it is is worked out once however many ask, and again from other positions", ctx do
      Application.put_env(:malachi, :console_sample_ms, 60_000)
      on_exit(fn -> Application.delete_env(:malachi, :console_sample_ms) end)
      asked = :counters.new(1, [])

      with_failing(:range_ends, fn ->
        :counters.add(asked, 1, 1)
        Reads.range_ends([ctx.topic])
      end)

      for _tab <- 1..8, do: assert({%{"behind" => %{"records" => %{"count" => 60}}}, _detail} = only_position(ctx))
      assert :counters.get(asked, 1) == 1

      moved = %{{ctx.topic, 0} => {0, 70}}

      assert {:ok, %{value: %{"api-group" => %{positions: ^moved}}}} =
               Samples.group_standings(ctx.topic, 0, {"api-group", moved}, fn ->
                 {:ok, %{"api-group" => %{positions: moved}}}
               end)
    end

    test "the groups of a topic are worked out together, each from its own positions", ctx do
      for {group, offset} <- [{"api-near", 10}, {"api-near-2", 90}],
          do: :ok = BrokerServer.commit_offset(Malachi.LogBroker, group, ctx.topic, %{{ctx.topic, 0} => {0, offset}}, 0)

      Application.put_env(:malachi, :console_sample_ms, 60_000)
      on_exit(fn -> Application.delete_env(:malachi, :console_sample_ms) end)
      Sampler.clear()
      asked = :counters.new(1, [])

      with_failing(:range_ends, fn ->
        :counters.add(asked, 1, 1)
        Reads.range_ends([ctx.topic])
      end)

      for {group, behind} <- [{"api-group", 60}, {"api-near", 90}, {"api-near-2", 10}] do
        assert %{status: 200, json: %{"positions" => [position]}} =
                 get("/api/v1/groups/#{group}?topic=#{ctx.topic}", ctx.token)

        assert position["behind"]["records"]["count"] == behind
      end

      assert :counters.get(asked, 1) == 1
    end

    test "a request that joins a read of other positions does not answer with them", ctx do
      stale = %{{ctx.topic, 0} => {0, 1}}
      test = self()

      other =
        Task.async(fn ->
          Samples.group_standings(ctx.topic, 0, {"api-group", stale}, fn ->
            send(test, {:reading, self()})
            receive do: (:go -> {:ok, %{"api-group" => %{positions: stale, standings: %{}, missing: []}}})
          end)
        end)

      assert_receive {:reading, reader}, 5_000
      asked = Task.async(fn -> only_position(ctx) end)
      Process.sleep(200)
      send(reader, :go)
      assert {:ok, %{value: %{"api-group" => %{positions: ^stale}}}} = Task.await(other)
      assert {%{"behind" => %{"records" => %{"count" => 60}}}, _detail} = Task.await(asked)
    end

    test "what the sampler could not work out is worked out for the request", ctx do
      # a failed read inside the sample's interval leaves nothing current to serve
      {:error, :unavailable} =
        Samples.group_standings(ctx.topic, 0, {"api-group", %{}}, fn -> {:error, :refused} end)

      assert {%{"behind" => %{"records" => %{"count" => 60}}}, _detail} = only_position(ctx)
    end

    test "a time that could not be read is null, with the records still counted", ctx do
      with_failing(:first_unread_times, fn -> exit({:erpc, :timeout}) end)
      assert {%{"time_lag_ms" => nil, "behind" => behind}, detail} = only_position(ctx, "&time_lag=true")
      assert behind["records"]["count"] == 60
      assert detail["unanswered_nodes"] == [Atom.to_string(node())]
    end

    test "where the leader does not answer the records are null, and the node is named", ctx do
      me = Atom.to_string(node())
      with_failing(:range_ends, fn -> exit({:erpc, :noconnection}) end)

      assert {%{"behind" => %{"records" => nil, "sealed_bytes" => %{"count" => 0}}, "headroom" => %{}},
              %{"unanswered_nodes" => [^me]}} = only_position(ctx)

      with_failing(:range_ends, fn ->
        :erlang.error({:exception, :undef, [{Reads, :range_ends, [[]], []}]})
      end)

      Sampler.clear()

      assert {%{"behind" => %{"records" => nil}}, %{"unanswered_nodes" => [], "unsupported_nodes" => [^me]}} =
               only_position(ctx)
    end

    test "after a split it is behind in the range that split, until it commits in a child", ctx do
      {:ok, {_topic, left}, _right} = BrokerServer.split_range(Malachi.LogBroker, {ctx.topic, 0})
      Sampler.clear()
      assert {%{"range" => 0, "behind" => behind}, _detail} = only_position(ctx, "&time_lag=true")
      assert behind["records"] == %{"count" => 60, "estimate" => false}

      # the child's reader is still in the records of the range that split, which its sibling shares
      {:ok, %{generation: generation}} =
        GroupCoordinator.join_group(Malachi.LogGroupCoordinator, "api-group", ctx.topic, "member-1")

      positions = %{{ctx.topic, left} => {0, 50}}
      :ok = BrokerServer.commit_offset(Malachi.LogBroker, "api-group", ctx.topic, positions, generation)
      Sampler.clear()
      assert {%{"range" => ^left} = position, _detail} = only_position(ctx, "&time_lag=true")
      assert position["behind"]["records"] == %{"count" => 50, "estimate" => true}
      assert is_integer(position["time_lag_ms"])
    end
  end

  describe "under a policy" do
    setup ctx do
      policy = "#{ctx.topic}_policy"
      retention = %{max_age_ms: 1, max_pin_age_ms: 3_600_000, max_pin_bytes: 1_000_000}
      :ok = Policies.define(policy, %{consumer_groups: ["api-group"], retention: retention}, "tester")
      :ok = Policies.bind(ctx.topic, policy, "tester")
      on_exit(fn -> PolicyStore.delete(policy) end)

      positions = %{{ctx.topic, 0} => {0, 0}}
      :ok = BrokerServer.commit_offset(Malachi.LogBroker, "api-group", ctx.topic, positions, committing(ctx.topic))
      {:ok, _placements} = BrokerServer.produce(Malachi.LogBroker, ctx.topic, [Record.new("v", key: "k")])
      segments = fn -> Malachi.LogBroker |> BrokerServer.metadata() |> Metadata.segments_of_range({ctx.topic, 0}) end
      :ok = BrokerServer.request_rolls(Malachi.LogBroker, segments.())
      PollingHelper.wait_until!(fn -> Enum.any?(segments.(), &(&1.state == :sealed)) end)

      # past the age rule's millisecond
      Process.sleep(5)
      Sampler.clear()
    end

    defp position(ctx) do
      assert %{status: 200, json: %{"positions" => [position]}} =
               get("/api/v1/groups/api-group?topic=#{ctx.topic}", ctx.token)

      position
    end

    test "a segment only the pin keeps shows as extended", ctx do
      assert %{"headroom" => %{"state" => "extended", "reason" => "pin"}, "behind" => behind} = position(ctx)
      assert behind["sealed_bytes"]["count"] > 0
      assert behind["records"] == %{"count" => 1, "estimate" => false}
    end

    test "with the policy store not answering, how far behind it is is still served, without a headroom", ctx do
      server_id = {Malachi.LogPolicies, node()}
      :ok = :ra.stop_server(:default, server_id)
      on_exit(fn -> :ra.restart_server(:default, server_id) end)
      assert %{"range" => 0, "behind" => %{"records" => %{"count" => 1}}, "headroom" => nil} = position(ctx)
    end
  end

  # The generation the group's member commits at.
  defp committing(topic) do
    {:ok, %{generation: generation}} =
      GroupCoordinator.join_group(Malachi.LogGroupCoordinator, "api-group", topic, "member-1")

    generation
  end

  test "an unknown group, a missing topic and a malformed name are refused", %{topic: topic, token: token} do
    assert %{status: 404, json: %{"type" => "errors.groups.not_found", "group" => "nope", "topic" => ^topic}} =
             get("/api/v1/groups/nope?topic=#{topic}", token)

    for path <- [
          "/api/v1/groups/api-group",
          "/api/v1/groups/api-group?topic=",
          "/api/v1/groups/bad%zz?topic=t",
          "/api/v1/groups/bad%FF?topic=t"
        ] do
      assert %{status: 400, json: %{"type" => "errors.http.invalid_request"}} = get(path, token), path
    end

    assert %{status: 400} = get("/api/v1/groups?topic[]=x", token)
    b64 = &Base.url_encode64(&1, padding: false)
    assert %{status: 400} = get("/api/v1/groups?page_token=" <> b64.("v1.groups.0." <> b64.("only-one")), token)
  end

  describe "when a node does not answer" do
    setup do
      real = node()

      Application.put_env(:malachi, :console_fanout,
        nodes: [real, :ghost@h],
        rpc: fn
          ^real, module, function, args, timeout -> :erpc.call(real, module, function, args, timeout)
          _ghost, _module, _function, _args, _timeout -> exit({:erpc, :noconnection})
        end
      )

      on_exit(fn -> Application.delete_env(:malachi, :console_fanout) end)
    end

    test "the listing is a lower bound and the walk incomplete", %{topic: topic, token: token} do
      assert %{status: 200, json: body} = get("/api/v1/groups?topic=#{topic}", token)
      assert [%{"group" => "api-group"}] = body["groups"]
      assert %{"total" => %{"relation" => "gte"}, "complete" => false, "unanswered_nodes" => ["ghost@h"]} = body
    end

    test "a group not found is unavailable rather than missing, and one found is still served",
         %{topic: topic, token: token} do
      assert %{status: 503, json: %{"type" => "errors.http.unavailable", "unanswered_nodes" => ["ghost@h"]}} =
               get("/api/v1/groups/nope?topic=#{topic}", token)

      assert %{status: 200, json: %{"group" => "api-group", "unanswered_nodes" => ["ghost@h"]}} =
               get("/api/v1/groups/api-group?topic=#{topic}", token)
    end
  end

  describe "when every node answers but a coordinator does not" do
    setup do
      Sampler.clear()
      :ok = :sys.suspend(Malachi.LogGroupCoordinator)
      on_exit(fn -> :sys.resume(Malachi.LogGroupCoordinator) end)
      :ok
    end

    test "the listing is a lower bound and a missing group is unavailable, not missing",
         %{topic: topic, token: token} do
      assert %{status: 200, json: body} = get("/api/v1/groups?topic=#{topic}", token)

      assert %{"total" => %{"relation" => "gte"}, "complete" => false, "unanswered_coordinators" => 1} = body
      assert body["unanswered_nodes"] == []

      assert %{status: 503, json: %{"type" => "errors.http.unavailable", "unanswered_coordinators" => 1}} =
               get("/api/v1/groups/nope?topic=#{topic}", token)
    end
  end

  describe "when the membership cannot be read" do
    setup do
      Application.put_env(:malachi, :console_sample_ms, 60_000)
      on_exit(fn -> Application.delete_env(:malachi, :console_sample_ms) end)
      Sampler.clear()
      # a first read that failed: no sample, and none is tried again within the interval
      {:error, :unavailable} = Sampler.fetch(:membership, fn -> {:error, :down} end, interval_ms: 0)
      :ok
    end

    test "the listing is a lower bound and a missing group is unavailable, not missing",
         %{topic: topic, token: token} do
      assert %{status: 200, json: body} = get("/api/v1/groups?topic=#{topic}", token)

      assert %{"total" => %{"relation" => "gte"}, "complete" => false, "membership" => %{"state" => "unavailable"}} =
               body

      assert %{status: 503, json: %{"type" => "errors.http.unavailable", "membership" => %{"state" => "unavailable"}}} =
               get("/api/v1/groups/nope?topic=#{topic}", token)
    end
  end

  test "the group routes take a viewer", %{topic: topic} do
    wire_only = AccessHelper.account!("groups_wire_only", [:consume], nil)

    for path <- ["/api/v1/groups", "/api/v1/groups/api-group?topic=#{topic}"] do
      assert %{status: 401} = get(path, nil)
      assert %{status: 403} = get(path, wire_only)
    end
  end
end
