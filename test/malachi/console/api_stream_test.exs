defmodule Malachi.Console.ApiStreamTest do
  # `GET /api/v1/stream` over a real socket to the console endpoint, against a hub of the test's own that
  # reads overviews the test sets, so every event is one the test caused.
  #
  # async: false. The endpoint and its stream options are the node's.
  use ExUnit.Case, async: false

  import Malachi.Test.HubHelper, only: [never_answers: 0]

  alias Malachi.Auth
  alias Malachi.Auth.SessionManager
  alias Malachi.Console.Access
  alias Malachi.Console.Endpoint
  alias Malachi.Console.Slots
  alias Malachi.Console.Stream, as: ConsoleStream
  alias Malachi.Console.StreamAccess
  alias Malachi.Console.StreamHub
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.ApiContract
  alias Malachi.Test.DashboardHelper
  alias Malachi.Test.HttpClient

  doctest Malachi.Console.Stream

  setup do
    Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)
    {:ok, source} = Agent.start_link(fn -> {:ok, overview(0)} end)
    name = :"stream_hub_#{System.unique_integer([:positive])}"

    start_supervised!(
      {StreamHub,
       name: name,
       read: fn -> Agent.get(source, & &1) end,
       read_serving: &never_answers/0,
       interval_ms: 3_600_000,
       ring_size: 3}
    )

    Application.put_env(:malachi, :console_stream, hub: name, heartbeat_ms: 200)
    on_exit(fn -> Application.delete_env(:malachi, :console_stream) end)

    %{hub: name, source: source, token: AccessHelper.account!("stream_viewer", [], :viewer)}
  end

  defp overview(run_queue), do: %{"system" => %{"run_queue" => run_queue}, "topics" => %{}}

  # Sets the next overview and lets the hub sample it, waiting until it has.
  defp next!(%{hub: hub, source: source}, run_queue) do
    Agent.update(source, fn _ -> {:ok, overview(run_queue)} end)
    send(Process.whereis(hub), :tick)
    _ = :sys.get_state(hub)
  end

  # A stream kept open by another client, so the hub goes on sampling while the one under test is away (with
  # nobody watching it samples nothing, and a returning client gets what changed as a single delta).
  defp keep_watching(token) do
    stream = open(token)
    {_retry, stream} = next_block(stream)
    {_snapshot, stream} = next_block(stream)
    on_exit(fn -> :gen_tcp.close(stream.socket) end)
    stream
  end

  # Opens the stream and answers the status line, the headers and a reader of what follows.
  defp open(token, headers \\ [], port \\ Endpoint.port()) do
    {:ok, socket} = HttpClient.connect(port)
    auth = if token, do: [{"Authorization", "Bearer #{token}"}], else: []
    :ok = HttpClient.send_raw(socket, HttpClient.encode("GET", "/api/v1/stream", auth ++ headers))
    {head, rest} = read_head(socket, "")
    [status_line | header_lines] = String.split(head, "\r\n")
    [_version, status | _reason] = String.split(status_line, " ")

    headers =
      Map.new(header_lines, fn line ->
        [name, value] = String.split(line, ":", parts: 2)
        {String.downcase(name), String.trim(value)}
      end)

    %{socket: socket, status: String.to_integer(status), headers: headers, buffer: rest}
  end

  defp read_head(socket, buffer) do
    case String.split(buffer, "\r\n\r\n", parts: 2) do
      [head, rest] -> {head, rest}
      [_partial] -> read_head(socket, buffer <> recv!(socket))
    end
  end

  defp recv!(socket) do
    {:ok, data} = :gen_tcp.recv(socket, 0, 2_000)
    data
  end

  # The next Server-Sent Events block (up to a blank line) of a chunked body, as `{block, stream}`.
  defp next_block(%{socket: socket, buffer: buffer} = stream) do
    {body, rest} = dechunk(buffer)

    case String.split(body, "\n\n", parts: 2) do
      [block, more] -> {block, %{stream | buffer: rechunk(more) <> rest}}
      [_partial] -> next_block(%{stream | buffer: buffer <> recv!(socket)})
    end
  end

  # Takes every complete chunk off the front of `buffer`, joined, and what is left.
  defp dechunk(buffer, acc \\ "") do
    with [size_line, rest] <- String.split(buffer, "\r\n", parts: 2),
         {size, ""} <- Integer.parse(size_line, 16),
         <<data::binary-size(size), "\r\n", more::binary>> <- rest do
      dechunk(more, acc <> data)
    else
      _incomplete -> {acc, buffer}
    end
  end

  defp rechunk(""), do: ""
  defp rechunk(data), do: Integer.to_string(byte_size(data), 16) <> "\r\n" <> data <> "\r\n"

  # The next block that is an event, past any heartbeat.
  defp next_event(stream) do
    case next_block(stream) do
      {": " <> _heartbeat, stream} -> next_event(stream)
      found -> found
    end
  end

  defp event(block) do
    event =
      for line <- String.split(block, "\n"), [key, value] = String.split(line, ": ", parts: 2), into: %{} do
        if key == "data", do: {key, Jason.decode!(value)}, else: {key, value}
      end

    ApiContract.check_event!("/api/v1/stream", event["event"], event["data"])
    event
  end

  test "the stream opens with an explicit retry and a snapshot, then carries numbered deltas", ctx do
    stream = open(ctx.token)
    assert stream.status == 200
    assert stream.headers["content-type"] =~ "text/event-stream"
    assert stream.headers["cache-control"] == "no-store"

    assert {"retry: 5000", stream} = next_block(stream)
    assert {snapshot, stream} = next_block(stream)
    assert %{"event" => "snapshot", "id" => snapshot_id, "data" => %{"system" => %{"run_queue" => 0}}} = event(snapshot)

    next!(ctx, 1)
    assert {delta, _stream} = next_block(stream)
    assert %{"event" => "overview", "id" => id, "data" => %{"system" => %{"run_queue" => 1}}} = event(delta)
    assert id != snapshot_id
    :gen_tcp.close(stream.socket)
  end

  test "a dropped connection resumes from its last id with nothing skipped or repeated", ctx do
    keep_watching(ctx.token)
    stream = open(ctx.token)
    {_retry, stream} = next_block(stream)
    {snapshot, stream} = next_block(stream)
    %{"id" => seen} = event(snapshot)
    :gen_tcp.close(stream.socket)

    # what happened while it was away
    next!(ctx, 1)
    next!(ctx, 2)

    resumed = open(ctx.token, [{"Last-Event-ID", seen}])
    {_retry, resumed} = next_block(resumed)
    {first, resumed} = next_block(resumed)
    {second, _resumed} = next_block(resumed)
    assert %{"data" => %{"system" => %{"run_queue" => 1}}} = event(first)
    assert %{"data" => %{"system" => %{"run_queue" => 2}}} = event(second)
    :gen_tcp.close(resumed.socket)
  end

  test "an id the ring no longer holds is reported as a gap, then a snapshot", ctx do
    keep_watching(ctx.token)
    stream = open(ctx.token)
    {_retry, stream} = next_block(stream)
    {snapshot, stream} = next_block(stream)
    %{"id" => seen} = event(snapshot)
    :gen_tcp.close(stream.socket)

    # the ring holds 3: five events lose the first two
    for n <- 1..5, do: next!(ctx, n)

    resumed = open(ctx.token, [{"Last-Event-ID", seen}])
    {_retry, resumed} = next_block(resumed)
    {gap, resumed} = next_block(resumed)
    {snapshot, _resumed} = next_block(resumed)
    assert %{"event" => "gap", "data" => %{"dropped" => 2, "reason" => "expired", "from" => ^seen}} = event(gap)
    assert %{"event" => "snapshot", "data" => %{"system" => %{"run_queue" => 5}}} = event(snapshot)
    :gen_tcp.close(resumed.socket)
  end

  test "a quiet stream sends a heartbeat comment", ctx do
    stream = open(ctx.token)
    {_retry, stream} = next_block(stream)
    {_snapshot, stream} = next_block(stream)
    assert {": heartbeat", _stream} = next_block(stream)
    :gen_tcp.close(stream.socket)
  end

  test "an error after the stream opened is an event on it, not a change of status", ctx do
    stream = open(ctx.token)
    {_retry, stream} = next_block(stream)
    {_snapshot, stream} = next_block(stream)

    Agent.update(ctx.source, fn _ -> {:error, :down} end)
    send(Process.whereis(ctx.hub), :tick)
    assert {error, _stream} = next_block(stream)
    assert %{"event" => "error", "data" => %{"type" => "errors.http.unavailable"}} = event(error)
    :gen_tcp.close(stream.socket)
  end

  test "before the stream opens a refusal keeps its status, as a problem" do
    assert %{status: 401, headers: %{"content-type" => "application/problem+json"}} = open(nil)
    wire_only = AccessHelper.account!("stream_wire_only", [:produce], nil)
    assert %{status: 403, headers: %{"content-type" => "application/problem+json"}} = open(wire_only)
  end

  test "a client that returns after nobody watched gets what changed as one delta", ctx do
    stream = open(ctx.token)
    {_retry, stream} = next_block(stream)
    {snapshot, stream} = next_block(stream)
    %{"id" => seen} = event(snapshot)
    :gen_tcp.close(stream.socket)
    wait_until(fn -> :sys.get_state(ctx.hub).subscribers == %{} end)

    # nobody is watching: these are not sampled one by one
    next!(ctx, 1)
    next!(ctx, 2)

    resumed = open(ctx.token, [{"Last-Event-ID", seen}])
    {_retry, resumed} = next_block(resumed)
    {delta, _resumed} = next_block(resumed)
    assert %{"event" => "overview", "data" => %{"system" => %{"run_queue" => 2}}} = event(delta)
    :gen_tcp.close(resumed.socket)
  end

  defp wait_until(check, attempts \\ 100) do
    cond do
      check.() ->
        :ok

      attempts == 0 ->
        flunk("condition never held")

      true ->
        Process.sleep(20)
        wait_until(check, attempts - 1)
    end
  end

  test "a stream whose hub restarts goes on from the new hub with a gap and a snapshot", ctx do
    stream = open(ctx.token)
    {_retry, stream} = next_block(stream)
    {snapshot, stream} = next_block(stream)
    %{"id" => seen} = event(snapshot)

    old = Process.whereis(ctx.hub)
    Process.exit(old, :kill)
    wait_until(fn -> Process.whereis(ctx.hub) not in [nil, old] end)

    {gap, stream} = next_block(stream)
    {resync, stream} = next_block(stream)
    assert %{"event" => "gap", "data" => %{"reason" => "unknown", "from" => ^seen, "dropped" => nil}} = event(gap)
    assert %{"event" => "snapshot"} = event(resync)

    # and it carries the new hub's events
    next!(ctx, 7)
    {delta, _stream} = next_block(stream)
    assert %{"event" => "overview", "data" => %{"system" => %{"run_queue" => 7}}} = event(delta)
    :gen_tcp.close(stream.socket)
  end

  test "a heartbeat setting that is not a positive integer falls back to 15 s" do
    for invalid <- [0, -1, "x"] do
      Application.put_env(:malachi, :console_stream_heartbeat_ms, invalid)
      assert ConsoleStream.heartbeat_ms() == 15_000
    end

    Application.delete_env(:malachi, :console_stream_heartbeat_ms)
  end

  describe "the bounds on open streams" do
    setup do
      # A stream another test left open would still hold its slot.
      :ok = Supervisor.terminate_child(Malachi.Supervisor, Slots)
      {:ok, _pid} = Supervisor.restart_child(Malachi.Supervisor, Slots)

      on_exit(fn ->
        for key <- [:console_max_streams_per_user, :console_max_streams], do: Application.delete_env(:malachi, key)
      end)
    end

    defp refused(token) do
      stream = open(token)
      length = String.to_integer(stream.headers["content-length"])
      assert byte_size(stream.buffer) <= length
      body = if byte_size(stream.buffer) < length, do: stream.buffer <> recv!(stream.socket), else: stream.buffer
      :gen_tcp.close(stream.socket)
      {stream.status, stream.headers["content-type"], Jason.decode!(body)}
    end

    test "a user past theirs is a 429 before the stream opens, another is not, and a closed one frees its slot", ctx do
      Application.put_env(:malachi, :console_max_streams_per_user, 1)
      first = open(ctx.token)
      assert %{status: 200, headers: %{"connection" => "close"}} = first
      {_retry, _stream} = next_block(first)

      assert {429, "application/problem+json" <> _charset, problem} = refused(ctx.token)
      assert %{"type" => "errors.streams.limit_reached", "scope" => "user", "limit" => 1} = problem

      other = open(AccessHelper.account!("stream_other", [], :viewer))
      assert other.status == 200
      :gen_tcp.close(other.socket)

      :gen_tcp.close(first.socket)
      wait_until(fn -> Slots.in_use(:streams) == %{} end)
      assert %{status: 200, socket: socket} = open(ctx.token)
      :gen_tcp.close(socket)
    end

    test "an open stream counts as a stream, and no longer as a connection of its address", ctx do
      connections = fn -> Slots.in_use(:connections) |> Map.values() |> Enum.sum() end
      before = connections.()
      {:ok, idle} = HttpClient.connect(Endpoint.port())
      wait_until(fn -> connections.() == before + 1 end)

      stream = open(ctx.token)
      {_retry, stream} = next_block(stream)
      assert map_size(Slots.in_use(:streams)) == 1
      assert connections.() == before + 1

      :gen_tcp.close(stream.socket)
      :gen_tcp.close(idle)
    end

    test "a client that leaves a quiet stream frees its slot at once, not at the next write", ctx do
      Application.put_env(:malachi, :console_stream, hub: ctx.hub, heartbeat_ms: 60_000)
      stream = open(ctx.token)
      {_retry, stream} = next_block(stream)
      {_snapshot, stream} = next_block(stream)
      assert map_size(Slots.in_use(:streams)) == 1

      :gen_tcp.close(stream.socket)
      wait_until(fn -> Slots.in_use(:streams) == %{} end)
    end

    test "what a client sends while its stream runs changes nothing", ctx do
      stream = open(ctx.token)
      {_retry, stream} = next_block(stream)
      {_snapshot, stream} = next_block(stream)
      for _request <- 1..3, do: :ok = HttpClient.send_raw(stream.socket, HttpClient.encode("GET", "/health", []))

      next!(ctx, 5)
      {delta, stream} = next_event(stream)
      assert %{"event" => "overview", "data" => %{"system" => %{"run_queue" => 5}}} = event(delta)
      :gen_tcp.close(stream.socket)
    end

    test "a connection that breaks ends its stream" do
      {:ok, subject} = Access.resolve(AccessHelper.account!("stream_broken", [], :viewer), {127, 0, 0, 1}, "")
      access = StreamAccess.watch(subject, :viewer, %{token: "any", ip: "127.0.0.1", user_agent: ""})
      # a plug test is no connection, so the stream watches the socket `nil`
      send(self(), {:tcp_error, nil, :etimedout})
      assert ConsoleStream.serve(Plug.Test.conn(:get, "/api/v1/stream"), access, heartbeat_ms: 60_000).halted
      refute Map.has_key?(Slots.in_use(:streams), {:user, "stream_broken"})
    end

    test "the node has a bound of its own", ctx do
      Application.put_env(:malachi, :console_max_streams, 1)
      first = open(ctx.token)
      other = AccessHelper.account!("stream_other", [], :viewer)
      assert {429, _type, %{"scope" => "node", "limit" => 1}} = refused(other)
      # what serves no stream still answers
      assert %{status: 200} = HttpClient.get(Endpoint.port(), "/health")
      :gen_tcp.close(first.socket)
    end

    test "a stream the server ends frees its slot, and its connection closes" do
      {:ok, subject} = Access.resolve(AccessHelper.account!("stream_ended", [], :viewer), {127, 0, 0, 1}, "")
      access = StreamAccess.watch(subject, :viewer, %{token: "not a session", ip: "127.0.0.1", user_agent: ""})

      conn =
        ConsoleStream.serve(
          Plug.Test.conn(:get, "/api/v1/stream"),
          %{access | due: System.monotonic_time(:millisecond)},
          heartbeat_ms: 5_000
        )

      assert conn.halted
      assert Plug.Conn.get_resp_header(conn, "connection") == ["close"]
      refute Map.has_key?(Slots.in_use(:streams), {:user, "stream_ended"})
    end

    test "without authentication a stream is counted by address" do
      Application.put_env(:malachi, :console_max_streams_per_user, 1)
      access = StreamAccess.watch(Access.anonymous(), :viewer, %{token: nil, ip: "10.9.9.9", user_agent: ""})

      task =
        Task.async(fn ->
          Slots.take(:streams, {:address, "10.9.9.9"}, ConsoleStream.limits()) && Process.sleep(:infinity)
        end)

      wait_until(fn -> Map.has_key?(Slots.in_use(:streams), {:address, "10.9.9.9"}) end)
      conn = ConsoleStream.serve(Plug.Test.conn(:get, "/api/v1/stream"), access)
      assert %{"scope" => "address", "limit" => 1} = Jason.decode!(conn.resp_body)
      Task.shutdown(task, :brutal_kill)
    end

    test "a stream nobody can count is a 503" do
      :ok = Supervisor.terminate_child(Malachi.Supervisor, Slots)

      try do
        access = StreamAccess.watch(Access.anonymous(), :viewer, %{token: nil, ip: "10.9.9.9", user_agent: ""})
        assert %{status: 503} = ConsoleStream.serve(Plug.Test.conn(:get, "/api/v1/stream"), access)
        # and the probes go on being answered
        assert %{status: 200} = HttpClient.get(Endpoint.port(), "/health")
      after
        {:ok, _pid} = Supervisor.restart_child(Malachi.Supervisor, Slots)
      end
    end
  end

  test "an endpoint that stops ends its streams at once, each to its end", ctx do
    Application.put_env(:malachi, :console_stream, hub: ctx.hub, heartbeat_ms: 60_000)
    name = :"stream_stop_#{System.unique_integer([:positive])}"
    start_supervised!({Endpoint, {0, name: name}}, id: name)

    streams =
      for _tab <- 1..4 do
        {_retry, stream} = ctx.token |> open([], Endpoint.port(name)) |> next_block()
        {_snapshot, stream} = next_block(stream)
        stream
      end

    {stopped_us, :ok} = :timer.tc(fn -> stop_supervised(name) end)
    # one connection killed at the shutdown timeout would take 2 s by itself
    assert stopped_us < 1_500_000
    for stream <- streams, do: assert({:ok, "0\r\n\r\n"} = :gen_tcp.recv(stream.socket, 0, 1_000))
  end

  test "a closed stream leaves the hub", ctx do
    stream = open(ctx.token)
    {_retry, stream} = next_block(stream)
    {_snapshot, stream} = next_block(stream)
    assert map_size(:sys.get_state(ctx.hub).subscribers) == 1
    :gen_tcp.close(stream.socket)

    # the closed socket shows on the next write, the heartbeat at the latest
    next!(ctx, 1)
    wait_until(fn -> :sys.get_state(ctx.hub).subscribers == %{} end)
  end

  describe "access checked while it runs" do
    setup do
      Application.put_env(:malachi, :stream_recheck_ms, 100)
      on_exit(fn -> Application.delete_env(:malachi, :stream_recheck_ms) end)
      %{secret: AccessHelper.api_token!("stream_viewer", "stream")}
    end

    defp read_to_end(socket, buffer) do
      case :gen_tcp.recv(socket, 0, 5_000) do
        {:ok, data} -> read_to_end(socket, buffer <> data)
        {:error, reason} -> {reason, buffer}
      end
    end

    # Reads all along rather than once at the end: a stream that was closed still has its last events to read, so
    # only a reader that has caught up can tell.
    defp assert_open_for(socket, ms, started \\ System.monotonic_time(:millisecond)) do
      assert {:ok, _events} = :gen_tcp.recv(socket, 0, 5_000)
      if System.monotonic_time(:millisecond) - started < ms, do: assert_open_for(socket, ms, started)
    end

    # The last chunk of a chunked body is empty: the response ended, rather than the connection breaking.
    defp ended?(stream), do: await_end(stream.socket, stream.buffer)

    defp await_end(socket, buffer) do
      if String.ends_with?(buffer, "0\r\n\r\n") do
        true
      else
        case :gen_tcp.recv(socket, 0, 5_000) do
          {:ok, data} -> await_end(socket, buffer <> data)
          {:error, _reason} -> false
        end
      end
    end

    test "it goes on across checks while the token lives, and ends once it is revoked", ctx do
      stream = open(ctx.secret)
      assert stream.status == 200
      {_retry, stream} = next_block(stream)
      {_snapshot, stream} = next_block(stream)

      # Several checks pass, each one a heartbeat on a quiet stream, and events still arrive.
      stream = Enum.reduce(1..4, stream, fn _check, stream -> stream |> next_block() |> elem(1) end)

      :ok = Auth.revoke_api_token("stream_viewer", "stream", "test")
      assert ended?(stream)

      # The connection stopped counting against its address when the stream took over, so it closes with it.
      assert :sys.get_state(ctx.hub).subscribers == %{}
      assert {:error, :closed} = :gen_tcp.recv(stream.socket, 0, 2_000)
      assert open(ctx.secret).status == 401
    end

    test "it ends even when events never stop arriving", ctx do
      stream = open(ctx.secret)
      :ok = Auth.revoke_api_token("stream_viewer", "stream", "test")
      # Events for far longer than a check takes to come due, and closer together than a heartbeat.
      busy = Task.async(fn -> for n <- 1..320, do: next!(ctx, n) && Process.sleep(25) end)
      assert ended?(stream)
      assert Task.yield(busy, 0) == nil, "the stream ended only once the events had stopped"
      Task.shutdown(busy, :brutal_kill)
    end

    # Served in this process, so what the stream leaves in its mailbox can be seen: over a socket the
    # connection process would throw it away unread.
    test "it takes the events still queued for it along when it ends", ctx do
      # The task below has until the first check to catch the stream, which a loaded machine can take a while to do.
      Application.put_env(:malachi, :stream_recheck_ms, 1_000)
      {:ok, subject} = Access.resolve(ctx.secret, {127, 0, 0, 1}, "")
      :ok = Auth.revoke_api_token("stream_viewer", "stream", "test")
      streaming = self()

      queueing =
        Task.async(fn ->
          wait_until(fn -> Map.has_key?(:sys.get_state(ctx.hub).subscribers, streaming) end)
          # Held past the check with events waiting, it writes one at most before it finds its access gone.
          true = :erlang.suspend_process(streaming)
          for n <- 1..5, do: next!(ctx, n)
          Process.sleep(1_100)
          queued = streaming |> Process.info(:message_queue_len) |> elem(1)
          true = :erlang.resume_process(streaming)
          queued
        end)

      access = StreamAccess.watch(subject, :viewer, %{token: ctx.secret, ip: "127.0.0.1", user_agent: ""})

      conn =
        ConsoleStream.serve(Plug.Test.conn(:get, "/api/v1/stream"), access, hub: ctx.hub, heartbeat_ms: 5_000)

      assert conn.halted
      assert Task.await(queueing) >= 5
      refute_received {:console_stream_event, _event}
    end

    test "a login session's stream goes on across checks, and ends with the session", ctx do
      stream = open(ctx.token)
      {_retry, stream} = next_block(stream)
      {_snapshot, stream} = next_block(stream)
      stream = Enum.reduce(1..4, stream, fn _check, stream -> stream |> next_block() |> elem(1) end)

      :ok = Auth.logout(ctx.token)
      assert ended?(stream)
      :gen_tcp.close(stream.socket)
    end

    test "a login session's stream ends when its user loses the role", ctx do
      stream = open(ctx.token)
      :ok = Auth.set_role("stream_viewer", nil, "test")
      assert ended?(stream)
      :gen_tcp.close(stream.socket)
    end

    test "with authentication disabled a stream has nothing that can end it", ctx do
      prior = Application.fetch_env(:malachi, :dashboard_auth_enabled)

      on_exit(fn ->
        case prior do
          {:ok, value} -> Application.put_env(:malachi, :dashboard_auth_enabled, value)
          :error -> Application.delete_env(:malachi, :dashboard_auth_enabled)
        end
      end)

      Application.put_env(:malachi, :dashboard_auth_enabled, false)

      console = open(nil)
      assert console.status == 200
      {_retry, console} = next_block(console)
      {_snapshot, console} = next_block(console)
      # An event past several checks' time still arrives.
      Process.sleep(300)
      next!(ctx, 1)
      {_event, console} = next_block(console)
      :gen_tcp.close(console.socket)
    end

    test "a session bound to its User-Agent keeps the stream it opened with it", _ctx do
      binding = Application.fetch_env(:malachi, :session_ua_binding)
      Application.put_env(:malachi, :session_ua_binding, true)

      on_exit(fn ->
        case binding do
          {:ok, value} -> Application.put_env(:malachi, :session_ua_binding, value)
          :error -> Application.delete_env(:malachi, :session_ua_binding)
        end
      end)

      {:ok, token} = SessionManager.create_session("stream_viewer", [], "127.0.0.1", "browser/1")
      stream = open(token, [{"User-Agent", "browser/1"}])
      assert stream.status == 200
      assert_open_for(stream.socket, 500)
      :ok = Auth.logout(token)
      assert ended?(stream)
      :gen_tcp.close(stream.socket)
    end
  end
end
