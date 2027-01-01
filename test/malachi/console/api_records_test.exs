defmodule Malachi.Console.ApiRecordsTest do
  # `GET /api/v1/records` over a real socket to the console endpoint, reading topics the test produced to
  # through the application's broker.
  #
  # async: false. The endpoint, the broker, the governor and the ACL mode are the node's.
  use ExUnit.Case, async: false

  alias Malachi.AuditLog
  alias Malachi.Auth.AclStore
  alias Malachi.BrokerServer
  alias Malachi.Cluster.HashRing
  alias Malachi.Console.Access
  alias Malachi.Console.Endpoint
  alias Malachi.Console.Sampler
  alias Malachi.Console.Samples
  alias Malachi.Consumer.CoordinatorRouter
  alias Malachi.DataPlaneRouter
  alias Malachi.Keyspace
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Position
  alias Malachi.RecordScan.Events
  alias Malachi.RecordScan.Governor
  alias Malachi.Routing
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.ApiContract
  alias Malachi.Test.HttpClient
  alias Malachi.Test.PollingHelper

  # a topology another test left behind would send the read of a topic to a vnode this node does not hold
  setup {Malachi.Test.RouterTopology, :clear}

  setup do
    Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)
    # every read of the metadata is fresh, so a topic created by the test is seen at once
    Application.put_env(:malachi, :console_sample_ms, 1)
    on_exit(fn -> Application.delete_env(:malachi, :console_sample_ms) end)
    %{token: AccessHelper.account!("records_reader", [:consume], :editor)}
  end

  defp topic_with(records) do
    topic = "records_#{System.unique_integer([:positive])}"
    shard = DataPlaneRouter.shard_for(topic)
    {:ok, _root} = BrokerServer.create_topic(shard, topic, 4)
    if records != [], do: {:ok, _placements} = BrokerServer.produce(shard, topic, records)
    topic
  end

  defp produce(topic, records), do: {:ok, _} = BrokerServer.produce(DataPlaneRouter.shard_for(topic), topic, records)

  # The whole response: status, headers, and the events of its body.
  defp search(token, query, headers \\ []) do
    {:ok, socket} = HttpClient.connect(Endpoint.port())
    auth = if token, do: [{"Authorization", "Bearer #{token}"}], else: []

    :ok =
      HttpClient.send_raw(
        socket,
        HttpClient.encode("GET", "/api/v1/records?" <> URI.encode_query(query), auth ++ headers)
      )

    {head, rest} = read_head(socket, "")
    [status_line | header_lines] = String.split(head, "\r\n")
    [_version, status | _reason] = String.split(status_line, " ")

    headers =
      Map.new(
        header_lines,
        &(&1 |> String.split(":", parts: 2) |> then(fn [k, v] -> {String.downcase(k), String.trim(v)} end))
      )

    status = String.to_integer(status)

    body =
      cond do
        headers["transfer-encoding"] == "chunked" -> read_chunked(socket, rest, "")
        length = headers["content-length"] -> read_length(socket, rest, String.to_integer(length))
        true -> ""
      end

    :gen_tcp.close(socket)
    response = %{status: status, headers: headers, body: body, events: events(headers, body), json: json(headers, body)}
    ApiContract.check!("GET", "/api/v1/records", response, response.json)
    Enum.each(response.events || [], &ApiContract.check_event!("/api/v1/records", &1["event"], &1["data"]))
    response
  end

  defp read_head(socket, buffer) do
    case String.split(buffer, "\r\n\r\n", parts: 2) do
      [head, rest] -> {head, rest}
      [_partial] -> read_head(socket, buffer <> recv!(socket))
    end
  end

  defp read_length(_socket, buffer, length) when byte_size(buffer) >= length, do: binary_part(buffer, 0, length)
  defp read_length(socket, buffer, length), do: read_length(socket, buffer <> recv!(socket), length)

  defp read_chunked(socket, buffer, acc) do
    with [size_line, rest] <- String.split(buffer, "\r\n", parts: 2),
         {size, ""} <- Integer.parse(size_line, 16) do
      case rest do
        _ when size == 0 -> acc
        <<data::binary-size(size), "\r\n", more::binary>> -> read_chunked(socket, more, acc <> data)
        _incomplete -> read_chunked(socket, buffer <> recv!(socket), acc)
      end
    else
      _incomplete -> read_chunked(socket, buffer <> recv!(socket), acc)
    end
  end

  defp recv!(socket) do
    {:ok, data} = :gen_tcp.recv(socket, 0, 10_000)
    data
  end

  defp events(%{"content-type" => "text/event-stream"}, body) do
    for block <- String.split(body, "\n\n", trim: true), not String.starts_with?(block, "retry:") do
      for line <- String.split(block, "\n"), [key, value] = String.split(line, ": ", parts: 2), into: %{} do
        if key == "data", do: {key, Jason.decode!(value)}, else: {key, value}
      end
    end
  end

  defp events(_headers, _body), do: []

  defp json(%{"content-type" => "application/problem+json"}, body), do: Jason.decode!(body)
  defp json(_headers, _body), do: nil

  defp records(response) do
    for %{"event" => "data", "data" => %{"records" => records}} <- response.events, record <- records, do: record
  end

  defp done(response), do: Enum.find(response.events, &(&1["event"] == "done"))

  defp values(response), do: Enum.map(records(response), & &1["value"]["data"])

  test "finds every record of a topic, oldest first, and says it reached the end", ctx do
    topic = topic_with(for i <- 0..4, do: Record.new("v#{i}", key: "k#{i}", timestamp: 1_000 + i))
    response = search(ctx.token, topic: topic, seek: "earliest")

    assert response.status == 200
    assert response.headers["content-type"] == "text/event-stream"
    assert response.headers["cache-control"] == "no-store"
    assert response.body =~ ~r/\Aretry: 5000\n\n/
    assert values(response) == ["v0", "v1", "v2", "v3", "v4"]

    assert [first | _] = records(response)

    assert %{
             "range" => 0,
             "key" => %{"encoding" => "utf8", "data" => "k0"},
             "timestamp" => "1970-01-01T00:00:01.000Z",
             "timestamp_ms" => 1_000,
             "size" => 2,
             "too_large" => false,
             "headers" => []
           } = first

    assert %{"event" => "done", "id" => "end", "data" => %{"reason" => "exhausted", "matching" => 5, "scanned" => 5}} =
             done(response)
  end

  test "the latest records come newest first, and a limit stops the search with a next that goes on", ctx do
    topic = topic_with(for i <- 0..4, do: Record.new("v#{i}", key: "k#{i}"))

    response = search(ctx.token, topic: topic, limit: "2")
    assert values(response) == ["v4", "v3"]
    assert %{"data" => %{"reason" => "limit", "next" => next}} = done(response)

    rest = search(ctx.token, topic: topic, next: next, limit: "10")
    assert values(rest) == ["v2", "v1", "v0"]
    assert %{"data" => %{"reason" => "exhausted"}} = done(rest)
  end

  test "an exact key, a prefix and a binary key", ctx do
    binary = <<0xFF, 0x00>>

    topic =
      topic_with([
        Record.new("a", key: "user-1"),
        Record.new("b", key: "user-2"),
        Record.new("c", key: "order-1"),
        Record.new("d", key: binary)
      ])

    assert values(search(ctx.token, topic: topic, seek: "earliest", key: "user-2")) == ["b"]
    assert values(search(ctx.token, topic: topic, seek: "earliest", key_prefix: "user-")) == ["a", "b"]

    response = search(ctx.token, topic: topic, seek: "earliest", key: Base.encode64(binary), key_encoding: "base64")
    assert [%{"key" => %{"encoding" => "base64", "data" => encoded}, "value" => %{"data" => "d"}}] = records(response)
    assert Base.decode64!(encoded) == binary
  end

  test "a timestamp seek starts at the first record at or after the time, and says it is approximate", ctx do
    now = System.system_time(:millisecond)

    topic =
      topic_with(
        for {v, dt} <- [{"a", 10_000}, {"b", 20_000}, {"c", 30_000}], do: Record.new(v, key: v, timestamp: now + dt)
      )

    at = (now + 15_000) |> DateTime.from_unix!(:millisecond) |> DateTime.to_iso8601()

    response = search(ctx.token, topic: topic, seek: "timestamp", at: at)
    assert values(response) == ["b", "c"]
    # the first read still looks for where the time starts
    assert %{"data" => %{"ranges" => [0], "seeking" => true}} = Enum.find(response.events, &(&1["event"] == "phase"))
    assert %{"data" => %{"approximate" => true}} = done(response)
  end

  test "a record's cursor starts a search at it or after it", ctx do
    topic = topic_with(for i <- 0..3, do: Record.new("v#{i}", key: "k#{i}"))
    [_, second | _] = records(search(ctx.token, topic: topic, seek: "earliest"))

    assert values(search(ctx.token, topic: topic, seek: "at_cursor", cursor: second["cursor"])) == ["v1", "v2", "v3"]
    assert values(search(ctx.token, topic: topic, seek: "after_cursor", cursor: second["cursor"])) == ["v2", "v3"]

    assert %{status: 400, json: %{"type" => "errors.records.invalid_cursor"}} =
             search(ctx.token, topic: topic, seek: "at_cursor", cursor: "not-a-cursor")
  end

  test "a search across a split reads the parent once, then its children, with a seam", ctx do
    topic = topic_with(for i <- 0..3, do: Record.new("p#{i}", key: "k#{i}"))
    {:ok, _left, _right} = BrokerServer.split_range(DataPlaneRouter.shard_for(topic), {topic, 0})
    produce(topic, for(i <- 0..3, do: Record.new("c#{i}", key: "k#{i}")))

    response = search(ctx.token, topic: topic, seek: "earliest")
    found = values(response)
    assert Enum.take(found, 4) == ["p0", "p1", "p2", "p3"]
    assert found |> Enum.drop(4) |> Enum.sort() == ["c0", "c1", "c2", "c3"]
    assert %{"data" => %{"range" => 0, "opened" => opened}} = Enum.find(response.events, &(&1["event"] == "seam"))
    assert length(opened) == 2
    assert %{"data" => %{"reason" => "exhausted"}} = done(response)
  end

  # A topic split once, with records in the parent and in both children: what each child's history holds.
  defp split_topic do
    topic = topic_with(for i <- 0..15, do: Record.new("p#{i}", key: "k#{i}"))
    shard = DataPlaneRouter.shard_for(topic)
    {:ok, _left, _right} = BrokerServer.split_range(shard, {topic, 0})
    produce(topic, for(i <- 0..15, do: Record.new("c#{i}", key: "k#{i}")))
    children = shard |> BrokerServer.metadata() |> Metadata.ranges_of_topic(topic) |> Enum.filter(&(&1.parents != []))
    {topic, children}
  end

  # What a consumer of `child` reads: the parent's records and its own, each with a key in its slice.
  defp history_of(child) do
    keys = for i <- 0..15, key = "k#{i}", Keyspace.owns?(child, key), do: key
    Enum.map(keys, &String.replace(&1, "k", "p")) ++ Enum.map(keys, &String.replace(&1, "k", "c"))
  end

  test "a range's history is its slice of the parent, as its consumers read it", ctx do
    {topic, children} = split_topic()

    for %{id: {_topic, seq}} = child <- children do
      found = values(search(ctx.token, topic: topic, seek: "earliest", range: seq))
      assert Enum.sort(found) == Enum.sort(history_of(child))
    end
  end

  test "a cursor a child issued into its parent follows the child, never its sibling", ctx do
    {topic, [%{id: {_topic, seq}} = child | _]} = split_topic()
    # a group of the child committed at the parent's first record: index 0 of its history is the parent
    cursor = Base.url_encode64(Position.encode({topic, seq}, {0, 0}), padding: false)

    response = search(ctx.token, topic: topic, seek: "at_cursor", cursor: cursor, limit: 1)
    assert [first] = values(response)
    assert first in history_of(child)

    # resumed, the URL holds no cursor and the next alone keeps the child's history
    rest = values(search(ctx.token, topic: topic, next: done(response)["data"]["next"]))
    assert Enum.sort([first | rest]) == Enum.sort(history_of(child))
  end

  test "a value above the inline limit goes out by size, with the URL that serves it", ctx do
    topic = topic_with([Record.new(String.duplicate("x", 2_000), key: "big")])
    response = search(ctx.token, topic: topic, seek: "earliest", max_inline_bytes: "1000")

    assert [%{"too_large" => true, "value" => nil, "size" => 2_000, "value_url" => url, "cursor" => cursor}] =
             records(response)

    assert url == "/api/v1/topics/#{topic}/records/#{cursor}/value"
  end

  test "a reconnection with the id of the end is told there is nothing more", ctx do
    topic = topic_with([Record.new("a", key: "a")])
    assert %{status: 204, body: ""} = search(ctx.token, [topic: topic], [{"Last-Event-ID", "end"}])
  end

  test "a reconnection with an event id resumes from it, whatever the URL says, and keeps the count", ctx do
    topic = topic_with(for i <- 0..2, do: Record.new("v#{i}", key: "k#{i}"))
    first = search(ctx.token, topic: topic, seek: "earliest", limit: "10")
    assert values(first) == ["v0", "v1", "v2"]
    %{"id" => id} = Enum.find(first.events, &(&1["event"] == "data"))
    assert String.ends_with?(id, ".7")

    produce(topic, [Record.new("v3", key: "k3")])
    resumed = search(ctx.token, [topic: topic, seek: "latest", limit: "1"], [{"Last-Event-ID", id}])
    assert values(resumed) == ["v3"]
    # the smaller of the URL's limit and what the id still owed
    assert %{"data" => %{"reason" => "limit"}} = done(resumed)

    # a search that handed out all it was asked for is over for a client that reconnects
    limited = search(ctx.token, topic: topic, seek: "earliest", limit: "1")
    %{"id" => owed_nothing} = Enum.find(limited.events, &(&1["event"] == "data"))
    assert String.ends_with?(owed_nothing, ".0")
    assert %{status: 204} = search(ctx.token, [topic: topic], [{"Last-Event-ID", owed_nothing}])
  end

  test "parameters that are wrong are refused before the stream opens", ctx do
    topic = topic_with([])

    assert %{status: 400, json: %{"type" => "errors.records.invalid_parameter", "parameter" => "topic"}} =
             search(ctx.token, seek: "earliest")

    assert %{status: 400, json: %{"parameter" => "bogus", "reason" => "unknown_parameter"}} =
             search(ctx.token, topic: topic, bogus: "1")

    assert %{status: 400, json: %{"reason" => "conflicting_parameters"}} =
             search(ctx.token, topic: topic, key: "a", key_prefix: "b")

    assert %{status: 400, json: %{"parameter" => "next", "reason" => "invalid_parameter"}} =
             search(ctx.token, topic: topic, next: "AAAA")

    assert %{status: 400, json: %{"type" => "errors.records.unknown_range"}} =
             search(ctx.token, topic: topic, range: "99")

    # a live tail is not served yet, and says so rather than reading the topic from its oldest record
    assert %{status: 400, json: %{"parameter" => "tail", "reason" => "unsupported_parameter"}} =
             search(ctx.token, topic: topic, tail: "true")
  end

  test "a next from another search is refused", ctx do
    topic = topic_with(for i <- 0..2, do: Record.new("v#{i}", key: "k#{i}"))
    %{"data" => %{"next" => next}} = done(search(ctx.token, topic: topic, limit: "1"))

    assert %{status: 400, json: %{"type" => "errors.records.invalid_next"}} =
             search(ctx.token, topic: topic, next: next, key: "k1")
  end

  test "a topic that does not exist is 404 to a reader of every topic" do
    token = AccessHelper.account!("records_global", [:consume], :editor)
    assert %{status: 404, json: %{"type" => "errors.topics.not_found"}} = search(token, topic: "records_absent_topic")
  end

  test "without the consume permission, an editor and an admin are refused, and the refusal is audited" do
    topic = topic_with([Record.new("secret", key: "k")])

    for {name, role} <- [records_editor: :editor, records_admin: :admin] do
      token = AccessHelper.account!(Atom.to_string(name), [], role)
      response = search(token, topic: topic)
      assert %{status: 403, json: %{"type" => "errors.records.forbidden"}} = response
      refute response.body =~ "secret"
    end

    assert %{status: 403, json: %{"type" => "errors.auth.missing_role"}} =
             search(AccessHelper.account!("records_viewer", [:consume], :viewer), topic: topic)
  end

  test "with strict ACLs the topic's own grant decides", ctx do
    prior = Application.get_env(:malachi, :acl_strict)

    on_exit(fn ->
      if prior == nil,
        do: Application.delete_env(:malachi, :acl_strict),
        else: Application.put_env(:malachi, :acl_strict, prior)
    end)

    Application.put_env(:malachi, :acl_strict, true)

    topic = topic_with([Record.new("a", key: "a")])
    assert %{status: 403} = search(ctx.token, topic: topic)

    :ok = AclStore.grant("records_reader", :consume, {:literal, topic})
    on_exit(fn -> AclStore.revoke_user("records_reader") end)
    assert values(search(ctx.token, topic: topic, seek: "earliest")) == ["a"]
  end

  test "an ACL store that does not answer is 503, and nothing is read", ctx do
    prior = Application.get_env(:malachi, :acl_strict)

    on_exit(fn ->
      if prior == nil,
        do: Application.delete_env(:malachi, :acl_strict),
        else: Application.put_env(:malachi, :acl_strict, prior)
    end)

    Application.put_env(:malachi, :acl_strict, true)
    topic = topic_with([Record.new("a", key: "a")])
    :ok = :sys.suspend(AclStore.cluster_name())

    try do
      response = search(ctx.token, topic: topic)
      assert %{status: 503, json: %{"type" => "errors.auth.unavailable"}} = response
    after
      :ok = :sys.resume(AclStore.cluster_name())
    end
  end

  test "a broker that does not answer, with no sample of its metadata yet, is 503", ctx do
    Sampler.clear()
    :ok = :sys.suspend(Malachi.LogBroker)

    try do
      assert %{status: 503, json: %{"type" => "errors.records.unavailable"}} = search(ctx.token, topic: "anything")
    after
      :ok = :sys.resume(Malachi.LogBroker)
    end
  end

  test "a node that cannot read the topic's metadata answers 503", ctx do
    # two data shards without a cluster (the measurement mode): the topic's shard is asked, and this node
    # runs only the first
    for {key, value} <- [data_shards: 2, log_cluster: nil] do
      original = Application.fetch_env(:malachi, key)
      Application.put_env(:malachi, key, value)

      on_exit(fn ->
        case original do
          {:ok, value} -> Application.put_env(:malachi, key, value)
          :error -> Application.delete_env(:malachi, key)
        end
      end)
    end

    assert %{status: 503, json: %{"type" => "errors.records.unavailable"}} =
             search(ctx.token, topic: "records_shard_3")
  end

  test "with authentication disabled the route is refused" do
    Application.put_env(:malachi, :dashboard_auth_enabled, false)
    on_exit(fn -> Application.delete_env(:malachi, :dashboard_auth_enabled) end)

    assert %{status: 403, json: %{"type" => "errors.records.forbidden"}} = search(nil, topic: "anything")
  end

  test "a node with no search slot left answers 429 before the stream opens", ctx do
    topic = topic_with([Record.new("a", key: "a")])
    test = self()

    holders =
      for i <- 1..8 do
        spawn_link(fn ->
          :ok = Governor.admit(:search, "holder-#{i}", i)
          send(test, :held)
          receive do: (:release -> :ok)
        end)
      end

    for _ <- holders, do: assert_receive(:held)

    assert %{status: 429, json: %{"type" => "errors.records.busy", "reason" => "busy"}} =
             search(ctx.token, topic: topic)

    for pid <- holders, do: send(pid, :release)
  end

  test "the search is audited when it opens and when it ends, without the key", ctx do
    topic = topic_with([Record.new("a", key: "a-secret-key")])
    test = self()
    handler = "records-audit-#{System.unique_integer()}"

    :telemetry.attach(
      handler,
      [:malachi, :record_scan, :admitted],
      fn _e, _m, meta, _c -> send(test, {:admitted, meta.kind}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)

    response = search(ctx.token, topic: topic, seek: "earliest", key: "a-secret-key")
    assert %{"data" => %{"reason" => "exhausted"}} = done(response)
    assert_received {:admitted, :search}
    assert_received {:admitted, :reader}

    AuditLog.flush()

    entries =
      AuditLog.get_events_by_type(:records_inspected, 50) ++ AuditLog.get_events_by_type(:records_inspection_ended, 50)

    session = Access.session_digest(ctx.token)

    for type <- [:records_inspected, :records_inspection_ended] do
      assert %{metadata: %{session: ^session, via: :login}} =
               Enum.find(entries, &(&1.event_type == type and &1.metadata.topic == topic))
    end

    refute inspect(entries) =~ "a-secret-key"
  end

  test "every slot is given back when the search ends", ctx do
    topic = topic_with([Record.new("a", key: "a")])
    for _ <- 1..3, do: assert(%{"data" => %{"reason" => "exhausted"}} = done(search(ctx.token, topic: topic)))
    PollingHelper.wait_until!(fn -> match?(%{search: 0, reader: 0}, Governor.in_use()) end)
  end

  describe "one record by its cursor" do
    # The value route answers raw bytes, which the shared helper would try to read as JSON. A read of a large
    # value leaves the node's read budget below zero, so the next one waits for it to refill: longer than the
    # shared helper waits for an answer.
    defp get(token, path) do
      {:ok, socket} = HttpClient.connect(Endpoint.port())
      :ok = HttpClient.send_raw(socket, HttpClient.encode("GET", path, [{"Authorization", "Bearer #{token}"}]))
      {:ok, response, ""} = HttpClient.recv(socket, "", timeout: 15_000)
      :gen_tcp.close(socket)
      headers = Map.new(response.headers)
      json = if headers["content-type"] =~ ~r/json/, do: Jason.decode!(response.body)
      %{status: response.status, headers: headers, body: response.body, json: json}
    end

    defp record_path(topic, cursor),
      do: "/api/v1/topics/#{URI.encode(topic, &URI.char_unreserved?/1)}/records/#{cursor}"

    defp first_record(token, topic), do: token |> search(topic: topic, seek: "earliest") |> records() |> hd()

    test "a record's cursor answers it as JSON, and its value whole", ctx do
      topic = topic_with([Record.new("hello", key: "k", headers: [{"trace", "t1"}], timestamp: 5_000)])
      %{"cursor" => cursor} = first_record(ctx.token, topic)

      response = get(ctx.token, record_path(topic, cursor))
      assert response.status == 200
      assert response.headers["cache-control"] == "no-store"

      assert %{
               "topic" => ^topic,
               "range" => 0,
               "cursor" => ^cursor,
               "timestamp_ms" => 5_000,
               "key" => %{"data" => "k"},
               "headers" => [%{"name" => %{"data" => "trace"}, "value" => %{"data" => "t1"}}],
               "value" => %{"encoding" => "utf8", "data" => "hello"},
               "too_large" => false
             } = response.json

      value = get(ctx.token, record_path(topic, cursor) <> "/value")
      assert value.status == 200
      assert value.body == "hello"
      assert value.headers["content-type"] =~ "application/octet-stream"
      assert value.headers["content-disposition"] == ~s(attachment; filename="record-value.bin")
      assert value.headers["x-content-type-options"] == "nosniff"
      assert value.headers["cache-control"] == "no-store"
    end

    test "a record stored since the last sample of the metadata opens at once", ctx do
      Sampler.clear()
      Application.put_env(:malachi, :console_sample_ms, 60_000)
      on_exit(&Sampler.clear/0)
      {:ok, _before} = Samples.metadata()
      topic = topic_with([Record.new("new", key: "k")])
      cursor = Events.cursor(%{id: {topic, 0}, parents: []}, 0)

      assert %{status: 200, json: %{"value" => %{"data" => "new"}}} = get(ctx.token, record_path(topic, cursor))
    end

    test "a record still opens from the sample when the control plane does not answer", ctx do
      topic = topic_with([Record.new("known", key: "k")])
      %{"cursor" => cursor} = first_record(ctx.token, topic)
      # a ring that routes the topic nowhere, as one read while it changes
      key = {CoordinatorRouter, :topology}
      original = :persistent_term.get(key, nil)

      on_exit(fn ->
        if original, do: :persistent_term.put(key, original), else: :persistent_term.erase(key)
      end)

      :ok = CoordinatorRouter.put_topology(HashRing.new(), %{})
      assert {:error, :unavailable} = Routing.read_topic_metadata(topic)

      assert %{status: 200, json: %{"value" => %{"data" => "known"}}} = get(ctx.token, record_path(topic, cursor))
    end

    test "a value too large to inline has its URL, which serves it byte for byte", ctx do
      big = :crypto.strong_rand_bytes(2 * 1024 * 1024)
      topic = topic_with([Record.new(big, key: "big")])
      %{"cursor" => cursor, "too_large" => true, "value_url" => url} = first_record(ctx.token, topic)

      assert %{status: 200, json: %{"too_large" => true, "value" => nil, "size" => 2_097_152, "value_url" => ^url}} =
               get(ctx.token, record_path(topic, cursor))

      assert %{status: 200, body: ^big} = get(ctx.token, url)
    end

    test "a value larger than what a node reads whole is refused, not cut", ctx do
      topic = topic_with([Record.new(:binary.copy(<<1>>, 2 * 1024 * 1024), key: "big")])
      %{"cursor" => cursor} = first_record(ctx.token, topic)
      prior = Application.fetch_env(:malachi, :max_inflated_batch_bytes)

      on_exit(fn ->
        case prior do
          {:ok, value} -> Application.put_env(:malachi, :max_inflated_batch_bytes, value)
          :error -> Application.delete_env(:malachi, :max_inflated_batch_bytes)
        end
      end)

      Application.put_env(:malachi, :max_inflated_batch_bytes, 1024 * 1024)

      assert %{status: 503, json: %{"type" => "errors.records.read_failed"}} =
               get(ctx.token, record_path(topic, cursor) <> "/value")
    end

    test "a cursor still opens its record after the range split", ctx do
      topic = topic_with(for i <- 0..2, do: Record.new("p#{i}", key: "k#{i}"))
      %{"cursor" => cursor} = first_record(ctx.token, topic)
      {:ok, _l, _r} = BrokerServer.split_range(DataPlaneRouter.shard_for(topic), {topic, 0})

      assert %{status: 200, json: %{"value" => %{"data" => "p0"}, "range" => 0}} =
               get(ctx.token, record_path(topic, cursor))
    end

    test "a purged record is gone, never the record after it", ctx do
      topic = topic_with(for i <- 0..3, do: Record.new("v#{i}", key: "k#{i}"))
      [first, second | _] = ctx.token |> search(topic: topic, seek: "earliest") |> records()
      shard = DataPlaneRouter.shard_for(topic)
      {:ok, _moved} = BrokerServer.purge(shard, topic, {:position, Position.encode({topic, 0}, {0, 1})})

      assert %{status: 410, json: %{"type" => "errors.records.gone", "reason" => "purged"}} =
               get(ctx.token, record_path(topic, first["cursor"]))

      assert %{status: 200, json: %{"value" => %{"data" => "v1"}}} =
               get(ctx.token, record_path(topic, second["cursor"]))
    end

    test "a position where no record was written is 404", ctx do
      topic = topic_with([Record.new("only", key: "k")])
      range = %{id: {topic, 0}, parents: []}

      assert %{status: 404, json: %{"type" => "errors.records.not_found"}} =
               get(ctx.token, record_path(topic, Events.cursor(range, 1)))

      assert %{status: 404} =
               get(ctx.token, record_path(topic, Events.cursor(range, 1_000)) <> "/value")
    end

    test "a cursor that is not the topic's is 400, and a topic that does not exist 404", ctx do
      topic = topic_with([Record.new("a", key: "a")])
      other = topic_with([Record.new("b", key: "b")])
      %{"cursor" => cursor} = first_record(ctx.token, other)

      for bad <- [cursor, "not-a-cursor", "AAAA"] do
        assert %{status: 400, json: %{"type" => "errors.records.invalid_cursor"}} =
                 get(ctx.token, record_path(topic, bad))
      end

      assert %{status: 404, json: %{"type" => "errors.topics.not_found"}} =
               get(ctx.token, record_path("records_absent_topic", cursor))

      assert %{status: 400, json: %{"type" => "errors.http.invalid_request"}} =
               get(ctx.token, "/api/v1/topics/bad%zz/records/#{cursor}")
    end

    test "without the consume permission the record is refused, even to an admin", ctx do
      topic = topic_with([Record.new("secret", key: "k")])
      %{"cursor" => cursor} = first_record(ctx.token, topic)
      admin = AccessHelper.account!("records_record_admin", [], :admin)

      for path <- [record_path(topic, cursor), record_path(topic, cursor) <> "/value"] do
        response = get(admin, path)
        assert %{status: 403, json: %{"type" => "errors.records.forbidden"}} = response
        refute response.body =~ "secret"
      end
    end

    test "each read is audited durably before it reads, and refused when it cannot be", ctx do
      topic = topic_with([Record.new("a", key: "a-key")])
      %{"cursor" => cursor} = first_record(ctx.token, topic)

      assert %{status: 200} = get(ctx.token, record_path(topic, cursor) <> "/value")
      session = Access.session_digest(ctx.token)
      AuditLog.flush()

      assert Enum.any?(
               AuditLog.get_events_by_type(:records_inspected, 50),
               &match?(%{topic: ^topic, mode: "record_value", session: ^session, via: :login}, &1.metadata)
             )

      pid = Process.whereis(Malachi.AuditLog)
      true = Process.unregister(Malachi.AuditLog)

      try do
        assert %{status: 503, json: %{"type" => "errors.records.audit_unavailable"}} =
                 get(ctx.token, record_path(topic, cursor))
      after
        true = Process.register(pid, Malachi.AuditLog)
      end

      PollingHelper.wait_until!(fn -> match?(%{record: 0}, Governor.in_use()) end)
    end

    test "with no record slot left the read answers 429", ctx do
      topic = topic_with([Record.new("a", key: "a")])
      %{"cursor" => cursor} = first_record(ctx.token, topic)
      test = self()

      holders =
        for i <- 1..4 do
          spawn_link(fn ->
            :ok = Governor.admit(:record, "holder-#{i}", i)
            send(test, :held)
            receive do: (:release -> :ok)
          end)
        end

      for _ <- holders, do: assert_receive(:held)

      assert %{status: 429, json: %{"type" => "errors.records.busy"}} = get(ctx.token, record_path(topic, cursor))
      for pid <- holders, do: send(pid, :release)
    end
  end
end
