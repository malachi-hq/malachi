defmodule Malachi.Console.ApiContractTest do
  # `docs/api/openapi.json` against the node: the routes, roles and error types it lists are the ones served, its
  # examples obey its own schemas, and every read answers what it says. The tests of each route hold their own
  # answers against it too, through `Malachi.Test.AccessHelper`.
  #
  # async: false. The endpoint, the broker and the samples are the node's.
  use ExUnit.Case, async: false

  alias Malachi.AuditLog
  alias Malachi.BrokerServer
  alias Malachi.Console.Access
  alias Malachi.Console.Reads
  alias Malachi.Console.Signals
  alias Malachi.Consumer.GroupCoordinator
  alias Malachi.HTTP.Problem
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.ApiContract
  alias Malachi.Test.SamplerHelper

  # The group the reads are asked about joins the node's own coordinator, which refuses with `:not_owner` under a
  # router topology a sharded broker of another test left behind.
  setup {Malachi.Test.RouterTopology, :clear}

  defp schemas, do: ApiContract.document()["components"]["schemas"]

  describe "the document" do
    test "lists the API's routes and the login's, each with the role it takes, and no other" do
      served =
        for {method, path, level} <- Access.routes(),
            match?(["api", "v1" | _rest], path) or
              path in [["login"], ["token"], ["logout"], ["csrf"], ["cli", "authorize"], ["cli", "token"]],
            do: {method, Enum.map(path, &if(&1 == :param, do: "{}", else: &1)), Atom.to_string(level)}

      documented =
        for {method, path, op} <- ApiContract.operations() do
          {method, path |> String.replace(~r/{\w+}/, "{}") |> String.split("/", trim: true), op["x-required-role"]}
        end

      assert Enum.sort(documented) == Enum.sort(served)
    end

    test "lists every error type a response can carry, and no other" do
      assert Enum.sort(schemas()["Problem"]["properties"]["type"]["enum"]) ==
               Problem.types() |> Map.keys() |> Enum.sort()
    end

    test "lists every signal, history series and capability, and no other" do
      signals = Signals.catalogue()
      signal = schemas()["Signal"]["properties"]
      assert Enum.sort(signal["key"]["enum"]) == signals |> Enum.map(&elem(&1, 0)) |> Enum.sort()

      assert Enum.sort(signal["actions"]["items"]["enum"]) ==
               signals |> Enum.flat_map(&elem(&1, 2)) |> Enum.uniq() |> Enum.sort()

      assert schemas()["HistorySeries"]["enum"] == Reads.history_series()

      assert Enum.sort(schemas()["Me"]["properties"]["capabilities"]["items"]["enum"]) ==
               :admin |> Access.capabilities() |> Enum.map(&to_string/1) |> Enum.sort()
    end

    test "names each operation once, and marks a route public only when it takes no credentials" do
      operations = ApiContract.operations()
      ids = Enum.map(operations, fn {_method, _path, op} -> op["operationId"] end)
      assert ids == Enum.uniq(ids)

      for {method, path, op} <- operations do
        assert {method, path, op["security"] == []} == {method, path, op["x-required-role"] == "public"}
      end
    end

    test "gives every read an example, and each example obeys its schema" do
      examples =
        for {"GET", path, op} <- ApiContract.operations(),
            %{"schema" => %{"$ref" => "#/components/schemas/" <> name}} = media <-
              [op["responses"]["200"]["content"]["application/json"]] do
          assert is_map(media["example"]), "GET #{path} has no example"
          assert :ok = ApiContract.valid!(name, media["example"])
          name
        end

      assert length(examples) > 15
    end
  end

  describe "the check itself" do
    test "refuses a member the document does not name, a missing one and a value of the wrong type" do
      assert ApiContract.valid?("Total", %{count: 1, relation: "eq"})
      refute ApiContract.valid?("Total", %{count: 1, relation: "eq", more: true})
      refute ApiContract.valid?("Total", %{count: 1})
      refute ApiContract.valid?("Total", %{count: "1", relation: "eq"})
      refute ApiContract.valid?("Total", %{count: 1, relation: "about"})
    end

    test "fails on a status, a content type or an event that is not documented" do
      refused = fn check -> assert_raise ExUnit.AssertionError, check end
      json = [{"Content-Type", "application/json; charset=utf-8"}]
      assert :ok = ApiContract.check!("GET", "/csrf", %{status: 200, headers: json}, %{csrf_token: "t"})
      assert :ok = ApiContract.check!("GET", "/not/covered", %{status: 200, headers: json}, %{})
      refused.(fn -> ApiContract.check!("GET", "/csrf", %{status: 418, headers: json}, %{}) end)

      refused.(fn ->
        ApiContract.check!("GET", "/csrf", %{status: 200, headers: [{"content-type", "text/html"}]}, nil)
      end)

      refused.(fn -> ApiContract.check!("GET", "/csrf", %{status: 200, headers: json}, %{}) end)
      refused.(fn -> ApiContract.check_event!("/api/v1/stream", "unheard_of", %{}) end)
    end
  end

  describe "every read" do
    setup do
      Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)
      Application.put_env(:malachi, :console_sample_ms, 1)
      on_exit(fn -> Application.delete_env(:malachi, :console_sample_ms) end)
      %{token: AccessHelper.account!("contract_admin", [:admin], nil)}
    end

    @no_entry String.duplicate("A", 22)

    # A console request in the audit log, with an outcome linked to it, whose id names it.
    defp mutation_entry! do
      admin = %{username: "contract_admin"}
      apply = %{mutation: "policies.define"}

      {:ok, audit_id} =
        AuditLog.log_event_durably(:mutation_requested, admin, "policies.define.apply", :success, apply)

      {:ok, _outcome} =
        AuditLog.log_event_durably(:policy_defined, admin, "define_policy", :failure, %{audit_id: audit_id})

      audit_id
    end

    # The JSON reads of the document, with their parameters filled in. `AccessHelper` holds each answer against it.
    defp read_all(token, params) do
      for {"GET", path, op} <- ApiContract.operations(),
          op["responses"]["200"]["content"]["application/json"],
          not String.contains?(path, "{cursor}") do
        target = Regex.replace(~r/{(\w+)}/, path, fn _all, name -> params[name] end)
        query = if String.contains?(path, "{group}"), do: "?topic=#{params["topic"]}", else: ""
        {path, AccessHelper.call("GET", target <> query, token, timeout: 10_000).status}
      end
    end

    test "answers as documented on a node with a topic and a consumer group", ctx do
      audit_id = mutation_entry!()
      topic = "contract_#{System.unique_integer([:positive])}"
      {:ok, _root} = BrokerServer.create_topic(Malachi.LogBroker, topic, 4)
      {:ok, _placements} = BrokerServer.produce(Malachi.LogBroker, topic, [Record.new("v", key: "k")])
      {:ok, _joined} = GroupCoordinator.join_group(Malachi.LogGroupCoordinator, "contract_group", topic, "member-1")
      on_exit(fn -> GroupCoordinator.leave(Malachi.LogGroupCoordinator, "contract_group", topic, "member-1") end)

      for {path, status} <-
            read_all(ctx.token, %{"topic" => topic, "group" => "contract_group", "audit_id" => audit_id}) do
        assert {path, status} == {path, 200}
      end
    end

    test "answers as documented on a cluster with nothing in it", ctx do
      SamplerHelper.seed!(:metadata, Metadata.new())
      Application.put_env(:malachi, :console_sample_ms, 600_000)

      statuses = Map.new(read_all(ctx.token, %{"topic" => "nothing", "group" => "nobody", "audit_id" => @no_entry}))
      assert statuses["/api/v1/topics"] == 200
      assert statuses["/api/v1/audit/{audit_id}"] == 404
      assert statuses["/api/v1/topics/{topic}/ranges"] == 404
      assert statuses["/api/v1/groups/{group}"] == 404
    end

    test "answers as documented when no other node answers", ctx do
      Application.put_env(:malachi, :console_fanout, nodes: [node(), :"gone@127.0.0.1"])
      on_exit(fn -> Application.delete_env(:malachi, :console_fanout) end)

      answer = AccessHelper.call("GET", "/api/v1/sessions", ctx.token)
      assert answer.json["unanswered_nodes"] == ["gone@127.0.0.1"]
      assert answer.json["complete"] == false

      for {path, status} <- read_all(ctx.token, %{"topic" => "nothing", "group" => "nobody", "audit_id" => @no_entry}) do
        # a group nobody here knows may be one the silent node coordinates, and an entry one it holds
        expected = %{"/api/v1/groups/{group}" => 503, "/api/v1/audit/{audit_id}" => 503}
        assert {path, status} == {path, Map.get(expected, path, if(path =~ "{topic}", do: 404, else: 200))}
      end
    end

    test "answers as documented without credentials", _ctx do
      for {path, status} <- read_all(nil, %{"topic" => "t", "group" => "g", "audit_id" => @no_entry}),
          path != "/csrf" do
        assert {path, status} == {path, 401}
      end
    end
  end
end
