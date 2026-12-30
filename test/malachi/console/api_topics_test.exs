defmodule Malachi.Console.ApiTopicsTest do
  # `GET /api/v1/topics`, `/topics/:topic/ranges` and `/topics/:topic/segments`, read from a metadata sample
  # seeded into `Malachi.Console.Sampler`, so a topic of thousands of segments costs no producing.
  # `Malachi.Console.TopicsViewTest` covers the shapes; this covers the routes.
  #
  # async: false. The sampler and its interval are the node's.
  use ExUnit.Case, async: false

  alias Malachi.Broker
  alias Malachi.BrokerServer
  alias Malachi.Cluster.Policy
  alias Malachi.Console.Sampler
  alias Malachi.Console.Samples
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.SamplerHelper

  @local {Malachi.LogReplication, node()}

  defp apply!(state, command) do
    {state, reply} = Metadata.apply(state, command)
    assert reply == :ok or elem(reply, 0) == :ok, "#{inspect(command)}: #{inspect(reply)}"
    state
  end

  # "big" holds `count` sealed segments on this node; "payments" has a name that needs encoding.
  defp metadata(count) do
    {state, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "big", 4})

    state =
      Enum.reduce(0..(count - 1), state, fn seq, acc ->
        acc
        |> apply!({:register_segment, root, {root, seq}, [@local], seq * 10})
        |> apply!({:seal_segment, {root, seq}, 10, 100, 1_791_720_000_000})
      end)

    {state, {:ok, _root}} = Metadata.apply(state, {:create_topic, "payments", 4})
    state
  end

  # Seeds the samples the routes read, and keeps them for the test.
  defp seed!(metadata, failed \\ MapSet.new()) do
    Application.put_env(:malachi, :console_sample_ms, 600_000)
    Sampler.clear()
    SamplerHelper.seed!(:metadata, metadata)
    SamplerHelper.seed_failed!(failed)
    SamplerHelper.seed!(:damaged, [])
  end

  setup do
    Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)
    Application.put_env(:malachi, :console_fanout, nodes: [node()])

    on_exit(fn ->
      Application.delete_env(:malachi, :console_sample_ms)
      Application.delete_env(:malachi, :console_fanout)
      Sampler.clear()
    end)

    %{token: AccessHelper.account!("topics_viewer", [], :viewer)}
  end

  defp get(path, token), do: AccessHelper.call("GET", path, token, [])

  defp walk(path, token, size) do
    Stream.unfold({"page_size=#{size}", false}, fn
      :done ->
        nil

      {query, _} ->
        assert %{status: 200, json: body} = get(path <> "?" <> query, token)

        case body["next_page_token"] do
          "" -> {body, :done}
          next -> {body, {"page_size=#{size}&page_token=" <> next, true}}
        end
    end)
    |> Enum.to_list()
  end

  test "domain violations are counted per topic, and null where nobody could count", %{token: token} do
    seed!(metadata(3))
    violations = fn -> for topic <- get("/api/v1/topics", token).json["topics"], do: topic["domain_violations"] end

    SamplerHelper.seed!(:domain_violations, %{"big" => 2})
    assert violations.() == [2, 0]
    SamplerHelper.seed!(:domain_violations, :off)
    assert violations.() == [nil, nil]
  end

  test "the violations are counted here over the metadata sample, with the broker's policy", %{token: token} do
    broker = Malachi.LogBroker

    set = fn key, min ->
      :sys.replace_state(broker, &%{&1 | broker: %{&1.broker | spread_by: key, min_domains: min}})
    end

    %{broker: %{spread_by: key, min_domains: min}} = :sys.get_state(broker)
    on_exit(fn -> set.(key, min) end)
    listed = fn -> Map.new(get("/api/v1/topics", token).json["topics"], &{&1["name"], &1["domain_violations"]}) end

    set.(nil, nil)
    seed!(metadata(3))
    assert BrokerServer.failure_domains(broker) == nil
    assert listed.() == %{"big" => nil, "payments" => nil}

    # one replica never spans two domains
    set.("rack", 2)
    seed!(metadata(3))
    assert %{spread_by: "rack", min_domains: 2} = BrokerServer.failure_domains(broker)
    {:ok, violations} = Broker.domain_violations_of(metadata(3), BrokerServer.failure_domains(broker))
    assert listed.() == %{"big" => Map.get(violations, "big", 0), "payments" => 0}
  end

  test "a policy that cannot be read leaves the violations uncounted, everywhere they are shown", %{token: token} do
    broker = Malachi.LogBroker
    name = "violations_#{System.unique_integer([:positive])}"
    {:ok, _root} = BrokerServer.create_topic(broker, name, 4)
    {:ok, _placements} = BrokerServer.produce(broker, name, [Record.new("v", key: "k")])

    set = fn changes -> :sys.replace_state(broker, &%{&1 | broker: Map.merge(&1.broker, changes)}) end
    before = Map.take(:sys.get_state(broker).broker, [:spread_by, :min_domains, :policy_fun])
    on_exit(fn -> set.(before) end)

    shown = fn accept ->
      Sampler.clear()
      AccessHelper.call("GET", "/metrics", token, headers: [{"Accept", accept}])
    end

    in_json = fn -> Enum.find(shown.("application/json").json["topics"], &(&1["name"] == name))["domain_violations"] end

    # every page: the node holds the topics of the tests before, and a topic past the first page is not one uncounted
    listed = fn ->
      topics = Enum.flat_map(walk("/api/v1/topics", token, 500), & &1["topics"])
      assert %{"domain_violations" => violations} = Enum.find(topics, &(&1["name"] == name))
      violations
    end

    series = ~s(malachi_domain_violations{topic="#{name}"})

    set.(%{min_domains: nil})
    assert in_json.() == 0
    assert shown.("text/plain").body =~ series <> " 0"

    # one replica never spans two domains
    set.(%{spread_by: "rack", min_domains: 2, policy_fun: fn _name -> {:ok, nil} end})
    assert in_json.() == 1
    assert shown.("text/plain").body =~ series <> " 1"
    assert listed.() == 1

    set.(%{policy_fun: fn _name -> {:error, :noproc} end})
    assert in_json.() == nil
    refute shown.("text/plain").body =~ series
    assert listed.() == nil
    signals = get("/api/v1/signals", token).json["signals"]
    assert %{"state" => "not_measured"} = Enum.find(signals, &(&1["key"] == "single_failure_domain"))
  end

  test "with no failure domain asked for, the count reads no metadata" do
    Sampler.clear()
    assert BrokerServer.failure_domains(Malachi.LogBroker) == nil
    assert {:ok, %{value: :off}} = Samples.domain_violations()
    assert Sampler.fetch(:metadata, fn -> {:error, :not_read} end, interval_ms: 0) == {:error, :unavailable}
  end

  test "a topic that is not there is refused from the read that said so", %{token: token} do
    # between two reads the topic could appear, and the structure would then list it with no segments
    seed!(metadata(3))
    structure = {Samples, :structure, 0}
    :erlang.trace_pattern(structure, true, [:call_count])
    on_exit(fn -> :erlang.trace_pattern(structure, false, [:call_count]) end)

    assert %{status: 404, json: %{"type" => "errors.topics.not_found"}} = get("/api/v1/topics/late/segments", token)
    assert :erlang.trace_info(structure, :call_count) == {:call_count, 1}
  end

  test "the policies, and the one a topic is under, are read under the API too", %{token: token} do
    assert %{status: 200, json: %{"policies" => policies, "fields" => fields}} = get("/api/v1/policies", token)
    assert policies == get("/policies", token).json["policies"]

    # Every field a policy can set, as a form needs it, and never its path in the policy map.
    assert Enum.map(fields, & &1["name"]) == Enum.map(Policy.fields(), & &1.name)

    assert %{"type" => "bound", "min" => 0, "since" => 3, "policy_only" => false, "requires" => []} =
             Enum.find(fields, &(&1["name"] == "retention.max_age_ms"))

    assert %{"type" => "attribute", "min" => nil} = Enum.find(fields, &(&1["name"] == "spread_by"))
    assert Enum.all?(fields, &(Map.keys(&1) |> Enum.sort() == ~w(min name policy_only requires since type)))

    for field <- Policy.fields(), json = Enum.find(fields, &(&1["name"] == field.name)) do
      assert json["requires"] == Map.get(field, :requires, [])
      assert json["policy_only"] == Map.get(field, :policy_only, false)
      if field.type == :bound, do: assert(json["min"] == Map.get(field, :min, 0))
    end

    assert %{status: 404, json: %{"type" => "errors.policies.no_such_topic"}} =
             get("/api/v1/topics/absent_topic/policy", token)

    assert %{status: 400, json: %{"type" => "errors.http.invalid_request"}} = get("/api/v1/topics/%ZZ/policy", token)

    name = "policy_read_#{System.unique_integer([:positive])}"
    {:ok, _root} = BrokerServer.create_topic(Malachi.LogBroker, name, 4)

    assert %{status: 200, json: %{"topic" => ^name, "policy" => nil, "effective" => [%{"origin" => _} | _]}} =
             get("/api/v1/topics/#{name}/policy", token)
  end

  test "topics are listed by name with their counts and the sample's age", %{token: token} do
    seed!(metadata(3))
    assert %{status: 200, json: body} = get("/api/v1/topics", token)
    assert [%{"name" => "big", "segments" => %{"total" => 3}}, %{"name" => "payments"}] = body["topics"]
    assert %{"total" => %{"count" => 2, "relation" => "eq"}, "complete" => true, "stale" => false} = body
    assert {:ok, _at, 0} = DateTime.from_iso8601(body["sampled_at"])

    pages = walk("/api/v1/topics", token, 1)
    assert Enum.flat_map(pages, & &1["topics"]) |> Enum.map(& &1["name"]) == ["big", "payments"]
  end

  test "a topic of several thousand segments is paged, never returned whole", %{token: token} do
    seed!(metadata(5_000))

    assert %{status: 200, json: first} = get("/api/v1/topics/big/segments?page_size=5000", token)
    assert length(first["segments"]) == 1_000
    assert first["next_page_token"] != ""
    assert first["total"] == %{"count" => 5_000, "relation" => "eq"}

    segments = walk("/api/v1/topics/big/segments", token, 1_000) |> Enum.flat_map(& &1["segments"])
    assert Enum.map(segments, & &1["segment"]) == Enum.to_list(0..4_999)

    name = Atom.to_string(node())

    assert %{
             "primary" => ^name,
             "replica_set" => [^name],
             "copies" => [%{"node" => ^name, "conditions" => ["sealed"]}],
             "health" => %{"severity" => "ok"}
           } = hd(segments)
  end

  test "a topic with no segments has an empty, complete listing", %{token: token} do
    seed!(metadata(1))

    assert %{status: 200, json: %{"segments" => [], "complete" => true, "total" => %{"count" => 0}}} =
             get("/api/v1/topics/payments/segments", token)
  end

  test "a copy that failed on its node is shown failed", %{token: token} do
    seed!(metadata(2), MapSet.new([{{"big", 0}, 1}]))
    assert %{status: 200, json: %{"segments" => [ok, failed]}} = get("/api/v1/topics/big/segments", token)
    assert ok["health"]["severity"] == "ok"
    assert %{"health" => %{"label" => "sealed+failed", "severity" => "error"}} = failed
  end

  test "ranges are listed in sequence order, and a name is percent-decoded", %{token: token} do
    seed!(metadata(1))
    assert %{status: 200, json: body} = get("/api/v1/topics/big/ranges", token)

    assert %{
             "topic" => "big",
             "ranges" => [%{"range" => 0, "parents" => [], "state" => "active", "logical_start" => 0}]
           } =
             body

    assert %{status: 200, json: %{"topic" => "big", "ranges" => [_root]}} = get("/api/v1/topics/%62ig/ranges", token)
  end

  test "an unknown topic is a 404 naming it, and a name that does not decode a 400", %{token: token} do
    seed!(metadata(1))

    for route <- ["ranges", "segments"] do
      assert %{status: 404, json: %{"type" => "errors.topics.not_found", "topic" => "nope"}} =
               get("/api/v1/topics/nope/#{route}", token)

      for malformed <- ["bad%zz", "bad%2", "bad%"] do
        assert %{status: 400, json: %{"type" => "errors.http.invalid_request"}} =
                 get("/api/v1/topics/#{malformed}/#{route}", token),
               malformed
      end
    end

    assert %{status: 400} = get("/api/v1/topics?page_size=-1", token)
    b64 = &Base.url_encode64(&1, padding: false)
    # a topics token with two fields, a segments token with one
    assert %{status: 400} =
             get("/api/v1/topics?page_token=" <> b64.("v1.topics.0." <> b64.("a") <> "." <> b64.("b")), token)

    assert %{status: 400} = get("/api/v1/topics/big/segments?page_token=" <> b64.("v1.segments.0." <> b64.("1")), token)

    assert %{status: 400} =
             get(
               "/api/v1/topics/big/segments?page_token=" <> b64.("v1.segments.0." <> b64.("1") <> "." <> b64.("x")),
               token
             )

    token_of_other = Base.url_encode64("v1.vnodes.0." <> Base.url_encode64("1", padding: false), padding: false)
    assert %{status: 400} = get("/api/v1/topics/big/segments?page_token=" <> token_of_other, token)
  end

  test "metadata that cannot be read is a 503, not an empty listing", %{token: token} do
    Application.put_env(:malachi, :console_sample_ms, 0)
    Sampler.clear()
    :ok = :sys.suspend(Malachi.LogBroker)

    try do
      assert %{status: 503, json: %{"type" => "errors.http.unavailable"}} = get("/api/v1/topics", token)
    after
      :sys.resume(Malachi.LogBroker)
    end
  end

  test "with the membership unreadable, no segment is called under replicated and the response says why", %{
    token: token
  } do
    seed!(metadata(1))
    # the fan-out picks its own nodes, from a membership whose first read failed
    Application.delete_env(:malachi, :console_fanout)
    {:error, :unavailable} = Sampler.fetch(:membership, fn -> {:error, :down} end, interval_ms: 0)

    assert %{status: 200, json: body} = get("/api/v1/topics/big/segments", token)
    assert %{"membership" => %{"state" => "unavailable"}, "complete" => _} = body
    assert [%{"under_replicated" => nil}] = body["segments"]
  end

  test "the topic routes take a viewer" do
    wire_only = AccessHelper.account!("topics_wire_only", [:produce], nil)

    for path <- ["/api/v1/topics", "/api/v1/topics/big/ranges", "/api/v1/topics/big/segments"] do
      assert %{status: 401} = get(path, nil)
      assert %{status: 403} = get(path, wire_only)
    end
  end

  test "the name of a topic nobody created leaves no sample behind", %{token: token} do
    for listing <- ["segments", "ranges"],
        do: assert(%{status: 404} = get("/api/v1/topics/never-created/#{listing}", token))

    assert :ets.lookup(:malachi_console_samples, {:derived, {:topic_segments, "never-created"}}) == []
  end
end
