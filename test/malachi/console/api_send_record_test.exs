defmodule Malachi.Console.ApiSendRecordTest do
  # `POST /api/v1/topics/:topic/records/send` and its dry run over real HTTP, on the node's own broker. Every
  # answer is checked against the OpenAPI document by `AccessHelper.call/4`.
  # async: false. ra, users, the audit log, the quotas and the application env are the node's.
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Malachi.AuditLog
  alias Malachi.Auth
  alias Malachi.BrokerServer
  alias Malachi.Cluster.PolicyStore
  alias Malachi.Console.Access
  alias Malachi.Console.Mutations.SendRecord
  alias Malachi.Metadata
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.RouterTopology

  @broker Malachi.LogBroker
  @canary "canary-of-a-customer"

  setup do
    :ok = RouterTopology.clear()
    Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)
    topic = "api_send_#{System.unique_integer([:positive])}"
    {:ok, {_topic, root}} = BrokerServer.create_topic(@broker, topic, 4)
    on_exit(fn -> Application.delete_env(:malachi, :topic_sends) end)

    %{
      topic: topic,
      root: root,
      path: "/api/v1/topics/#{topic}/records/send",
      editor: AccessHelper.account!("send_editor", [:produce, :consume], :editor)
    }
  end

  defp utf8(text), do: %{"encoding" => "utf8", "data" => text}
  defp base64(bytes), do: %{"encoding" => "base64", "data" => Base.encode64(bytes)}
  defp post(path, token, body), do: AccessHelper.call("POST", path, token, body: body)

  defp expected(ctx), do: %{"topic" => %{"root" => ctx.root}}

  defp send!(ctx, record) do
    assert %{status: 200, json: %{"expected" => expected}} = post(ctx.path <> "/dry_run", ctx.editor, record)
    assert %{status: 200, json: sent} = post(ctx.path, ctx.editor, Map.put(record, "expected", expected))
    sent
  end

  defp stored(ctx) do
    metadata = BrokerServer.metadata(@broker)
    for range <- Metadata.ranges_of_topic(metadata, ctx.topic), do: BrokerServer.read(@broker, range.id, 0, 100)
  end

  defp nothing_stored(ctx), do: assert(Enum.all?(stored(ctx), &(&1 in [:eof, {:ok, []}])), inspect(stored(ctx)))

  defp env(changes) do
    prior = for {key, _value} <- changes, do: {key, Application.get_env(:malachi, key)}
    for {key, value} <- changes, do: Application.put_env(:malachi, key, value)

    on_exit(fn ->
      for {key, value} <- prior,
          do:
            if(value == nil,
              do: Application.delete_env(:malachi, key),
              else: Application.put_env(:malachi, key, value)
            )
    end)
  end

  describe "a dry run and the apply of its expected" do
    test "say where the record goes and how big it is, store nothing, and then store it as it was given", ctx do
      binary = <<0, 255, 254, 10>>

      record = %{
        "key" => base64(binary),
        "value" => base64(binary <> "x"),
        "headers" => [%{"name" => utf8("h"), "value" => base64(binary)}, %{"name" => utf8("h"), "value" => utf8("é")}]
      }

      assert %{status: 200, json: body} = post(ctx.path <> "/dry_run", ctx.editor, record)
      nothing_stored(ctx)

      assert %{"mutation" => "topics.records.send", "target" => %{"topic" => topic}, "audit_id" => _id} = body
      assert topic == ctx.topic
      assert body["expected"] == expected(ctx)

      assert body["plan"] == %{
               "state_machines" => [],
               "changes" => [],
               "segments_sealed" => [],
               "copies_fenced" => [],
               "cursors_moved" => [],
               "topics" => %{"count" => 1, "names" => [topic]},
               "records" => %{"count" => 0, "relation" => "eq"},
               "record" => %{
                 "range" => ctx.root,
                 "key_bytes" => 4,
                 "value_bytes" => 5,
                 "headers" => 2,
                 "headers_bytes" => 8,
                 "ttl_ms" => nil
               }
             }

      before = System.system_time(:millisecond)
      assert %{status: 200, json: sent} = post(ctx.path, ctx.editor, Map.put(record, "expected", body["expected"]))
      assert %{"topic" => ^topic, "offset" => 0, "cursor" => cursor, "timestamp_ms" => at} = sent["result"]
      assert at in before..System.system_time(:millisecond)

      # the cursor opens it, and its parts are the ones sent, in the shape they were sent in
      assert %{status: 200, json: read} =
               AccessHelper.call("GET", "/api/v1/topics/#{topic}/records/#{cursor}", ctx.editor)

      assert Map.take(read, ["key", "value", "headers", "timestamp_ms"]) == Map.put(record, "timestamp_ms", at)
    end

    test "a record needs no key and no headers, and an empty key is not a missing one", ctx do
      send!(ctx, %{"value" => utf8("")})
      send!(ctx, %{"key" => nil, "value" => utf8("b"), "headers" => []})
      send!(ctx, %{"key" => utf8(""), "value" => utf8("c")})
      assert [{:ok, records}] = stored(ctx)
      assert Enum.map(records, &{&1.key, &1.value, &1.headers}) == [{nil, "", []}, {nil, "b", []}, {"", "c", []}]
    end

    test "a range that split since the dry run takes it in the child that owns its key", ctx do
      record = %{"key" => utf8("k1"), "value" => utf8("v")}
      assert %{status: 200, json: %{"expected" => expected}} = post(ctx.path <> "/dry_run", ctx.editor, record)
      {:ok, {_, left}, {_, right}} = BrokerServer.split_range(@broker, {ctx.topic, ctx.root})

      assert %{status: 200, json: %{"result" => %{"range" => range}}} =
               post(ctx.path, ctx.editor, Map.put(record, "expected", expected))

      assert range in [left, right]
    end

    test "a topic created again under the name since the dry run is another one", ctx do
      stale = %{"value" => utf8("v"), "expected" => %{"topic" => %{"root" => ctx.root + 7}}}
      assert %{status: 409, json: problem} = post(ctx.path, ctx.editor, stale)
      assert %{"type" => "errors.mutations.state_changed", "changes" => [%{"path" => ["topic", "root"]}]} = problem

      # and so it is when it happens after the check, on the way to the append
      real = &Malachi.Routing.read_topic_metadata/1
      {:ok, reads} = Agent.start_link(fn -> 0 end)

      read = fn topic ->
        {:ok, metadata} = real.(topic)
        id = {topic, ctx.root}

        if Agent.get_and_update(reads, &{&1, &1 + 1}) == 1 do
          other = {topic, ctx.root + 7}

          {:ok,
           %{
             metadata
             | topic_ranges: %{topic => MapSet.new([other])},
               ranges: %{other => %{metadata.ranges[id] | id: other}}
           }}
        else
          {:ok, metadata}
        end
      end

      Application.put_env(:malachi, :topic_sends, read: read)
      body = %{"value" => utf8("v"), "expected" => expected(ctx)}
      assert %{status: 409, json: %{"type" => "errors.mutations.state_changed"}} = post(ctx.path, ctx.editor, body)
      nothing_stored(ctx)
    end
  end

  describe "the lifetime" do
    test "is the lower of what the record asks and what the policy sets, as the broker stamps it", ctx do
      name = "api_send_ttl_#{System.unique_integer([:positive])}"
      :ok = PolicyStore.define(name, %{default_ttl_ms: 60_000})
      :ok = Malachi.Policies.bind(ctx.topic, name, "test")

      ttl = fn ms ->
        %{"value" => utf8("v"), "headers" => [%{"name" => utf8("malachi-ttl-ms"), "value" => utf8(ms)}]}
      end

      for {record, lifetime} <- [{%{"value" => utf8("v")}, 60_000}, {ttl.("500"), 500}, {ttl.("90000"), 60_000}] do
        assert %{status: 200, json: %{"plan" => %{"record" => %{"ttl_ms" => ^lifetime}}}} =
                 post(ctx.path <> "/dry_run", ctx.editor, record)
      end

      assert %{status: 400, json: %{"type" => "errors.records.invalid_parameter", "parameter" => "malachi-ttl-ms"}} =
               post(ctx.path <> "/dry_run", ctx.editor, ttl.("soon"))
    end
  end

  test "a body that is not a record is refused by the part that is wrong", ctx do
    value = %{"value" => utf8("v")}

    for {body, type, parameter} <- [
          {%{}, "errors.records.invalid_parameter", "value"},
          {%{"value" => nil}, "errors.records.invalid_parameter", "value"},
          {%{"value" => "v"}, "errors.records.invalid_parameter", "value"},
          {%{"value" => %{"encoding" => "base64", "data" => "***"}}, "errors.records.invalid_parameter", "value"},
          {%{"value" => %{"encoding" => "hex", "data" => "00"}}, "errors.records.invalid_parameter", "value"},
          {%{"value" => Map.put(utf8("v"), "more", 1)}, "errors.records.invalid_parameter", "value"},
          {Map.put(value, "key", 7), "errors.records.invalid_parameter", "key"},
          {Map.put(value, "headers", %{}), "errors.records.invalid_parameter", "headers"},
          {Map.put(value, "headers", [1]), "errors.records.invalid_parameter", "headers"},
          {Map.put(value, "headers", [%{"name" => utf8("a")}]), "errors.records.invalid_parameter", "headers"},
          {Map.put(value, "headers", [%{"name" => utf8("a"), "value" => nil}]), "errors.records.invalid_parameter",
           "headers"},
          {Map.put(value, "headers", [%{"name" => utf8("malachi-expires-at-ms"), "value" => utf8("1")}]),
           "errors.records.invalid_parameter", "malachi-expires-at-ms"},
          {Map.put(value, "timestamp", 1), "errors.http.invalid_request", nil}
        ] do
      assert %{status: 400, json: json} = post(ctx.path <> "/dry_run", ctx.editor, body), inspect(body)
      assert {json["type"], json["parameter"]} == {type, parameter}, inspect(body)
    end

    assert %{status: 413} = post(ctx.path <> "/dry_run", ctx.editor, %{"value" => utf8(String.duplicate("x", 65_536))})
    nothing_stored(ctx)
  end

  describe "who may send" do
    test "takes the topic's produce permission, and says the same of a topic that does not exist", ctx do
      reader = AccessHelper.account!("send_reader", [:consume], :editor)
      missing = "/api/v1/topics/api_send_missing/records/send"
      record = %{"value" => utf8(@canary)}
      with_expected = Map.put(record, "expected", expected(ctx))

      answers =
        for path <- [ctx.path, missing], {route, body} <- [{"/dry_run", record}, {"", record}, {"", with_expected}] do
          %{status: status, json: json} = post(path <> route, reader, body)
          {status, Map.delete(json, "audit_id")}
        end

      assert [{403, %{"type" => "errors.records.produce_forbidden"}}] = Enum.uniq(answers)

      # one grant on the topic is enough, and gives nothing of another
      :ok = Auth.grant_acl("send_reader", :produce, ctx.topic)
      assert %{status: 200} = post(ctx.path <> "/dry_run", reader, record)
      assert %{status: 428} = post(ctx.path, reader, record)
      assert %{status: 403} = post(missing <> "/dry_run", reader, record)

      assert %{status: 404, json: %{"type" => "errors.topics.not_found"}} =
               post(missing <> "/dry_run", ctx.editor, record)
    end

    test "nobody with authentication disabled, or without the role", ctx do
      viewer = AccessHelper.account!("send_viewer", [:produce], :viewer)
      assert %{status: 403, json: %{"type" => "errors.auth.missing_role"}} = post(ctx.path, viewer, %{})

      request = %{topic: ctx.topic, record: nil, username: nil}

      for subject <- [%{authenticated: false, username: nil}, %{authenticated: true, username: nil}],
          do: assert(SendRecord.authorize(request, subject) == {:error, {:send, :produce_forbidden}})
    end
  end

  describe "a topic that cannot take it" do
    test "is a refusal with nothing stored, or an outcome nobody knows", ctx do
      body = %{"value" => utf8("v"), "expected" => expected(ctx)}
      session = Access.session_digest(ctx.editor)

      for {reply, status, type, reason} <- [
            {:overloaded, 503, "errors.records.not_stored", "overloaded"},
            {:insufficient_replicas, 503, "errors.records.not_stored", "insufficient_replicas"},
            {:no_quorum, 503, "errors.records.send_unknown", "outcome_unknown"},
            {{:no_answer, :nodedown}, 503, "errors.records.send_unknown", "outcome_unknown"}
          ] do
        Application.put_env(:malachi, :topic_sends,
          append: fn _server, _range, _records, _timeout -> {:error, reply} end
        )

        assert %{status: ^status, json: json} = post(ctx.path, ctx.editor, body)
        assert %{"type" => ^type, "reason" => ^reason, "audit_id" => audit_id} = json

        AuditLog.flush()
        {_request, [failed], _more?} = AuditLog.linked(audit_id, 10)
        assert %{event_type: :mutation_failed, metadata: %{reason: ^type, outcome_unknown: unknown} = metadata} = failed
        assert %{session: ^session, via: :login} = metadata
        assert unknown == (reason == "outcome_unknown")
      end

      Application.put_env(:malachi, :topic_sends, read: fn _topic -> {:error, :unavailable} end)

      assert %{status: 503, json: %{"type" => "errors.records.not_stored", "reason" => "unavailable"}} =
               post(ctx.path <> "/dry_run", ctx.editor, Map.delete(body, "expected"))
    end

    test "spends the same publish quota a producer does, on the apply alone", ctx do
      env(publish_rate_limit: 1, publish_rate_window_ms: 3_600_000)
      body = %{"value" => utf8("v"), "expected" => expected(ctx)}
      for _ <- 1..3, do: assert(%{status: 200} = post(ctx.path <> "/dry_run", ctx.editor, %{"value" => utf8("v")}))
      # what this user spent before, in this window, is not this test's to say
      assert %{status: 429, json: json} = Enum.find_value(1..3, &over_quota(ctx, body, &1))
      assert %{"type" => "errors.records.publish_rate_limited", "retry_after_ms" => wait} = json
      assert wait > 0

      env(publish_bytes_rate_limit: 50, publish_bytes_rate_window_ms: 3_600_000)
      large = %{"value" => utf8(String.duplicate("x", 60))}

      assert %{status: 413, json: %{"type" => "errors.records.quota_too_small"}} =
               post(ctx.path <> "/dry_run", ctx.editor, large)
    end

    defp over_quota(ctx, body, _try) do
      response = post(ctx.path, ctx.editor, body)
      if response.status == 429, do: response
    end
  end

  test "neither the audit log nor a log line has any of the record, whatever happens to it", ctx do
    record = %{
      "key" => utf8(@canary),
      "value" => utf8(@canary),
      "headers" => [%{"name" => utf8(@canary), "value" => utf8(@canary)}]
    }

    log =
      capture_log(fn ->
        %{"audit_id" => audit_id} = send!(ctx, record)
        AuditLog.flush()
        assert {_request, [%{event_type: :record_sent, metadata: outcome}], _more?} = AuditLog.linked(audit_id, 10)
        assert %{target: topic, range: range, offset: 0} = outcome
        assert {topic, range} == {ctx.topic, ctx.root}
        assert {outcome.session, outcome.via} == {Access.session_digest(ctx.editor), :login}
        size = byte_size(@canary)
        request = AuditLog.get_event(audit_id).metadata
        assert %{key_bytes: ^size, value_bytes: ^size, headers: 1, target: ^topic, range: ^range} = request

        body = Map.put(record, "expected", expected(ctx))
        crash = fn _server, _range, records, _timeout -> raise "could not store #{inspect(records)}" end
        Application.put_env(:malachi, :topic_sends, append: crash)

        assert %{status: 503, json: %{"type" => "errors.records.send_unknown", "cause" => "crashed"}} =
                 post(ctx.path, ctx.editor, body)

        Application.put_env(:malachi, :topic_sends, read: fn _topic -> raise "no metadata for #{inspect(record)}" end)
        assert %{status: 500} = post(ctx.path <> "/dry_run", ctx.editor, record)
      end)

    AuditLog.flush()
    assert log =~ "topics.records.send crashed in apply"
    assert log =~ "topics.records.send crashed in plan"
    refute log =~ @canary
    refute inspect(AuditLog.get_events_by_user("send_editor"), limit: :infinity, printable_limit: :infinity) =~ @canary
  end
end
