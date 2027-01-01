defmodule Malachi.Auth.SessionRevocationTest do
  @moduledoc """
  Revoking a session by its digest, or every session of a user, on the node that holds them: what is found,
  what is refused as changed, and the wire connections that end with it, those included whose session was
  already gone.
  """
  # async: false: the sessions and connections are the node's, and the timeout is application env.
  use ExUnit.Case, async: false

  import Malachi.Test.PollingHelper, only: [wait_until!: 1]

  alias Malachi.Auth
  alias Malachi.Auth.SessionManager
  alias Malachi.ConnectionLimiter
  alias Malachi.ConnectionRegistry
  alias Malachi.Console.Access
  alias Malachi.RateLimiter
  alias Malachi.Test.RouterTopology
  alias Malachi.Test.StreamTCP
  alias Malachi.Test.TCPHelper
  alias Malachi.Wire

  @sessions :malachi_sessions
  @ip "127.0.0.1"
  @password "session-revocation-pass"

  setup do
    RateLimiter.reset_bucket(@ip, :auth)
    username = "revocation_#{System.unique_integer([:positive])}"
    :ok = Auth.add_user(username, @password, [:produce, :consume])
    on_exit(fn -> Auth.remove_user(username) end)
    %{username: username}
  end

  defp digest(token), do: Access.session_digest(token)
  defp find(token), do: SessionManager.find_identified(&Access.session_digest/1, digest(token))
  defp revoke(token, expected), do: SessionManager.revoke_identified(&Access.session_digest/1, digest(token), expected)
  defp sessions(username), do: SessionManager.user_sessions(&Access.session_digest/1, username)

  defp session!(username) do
    {:ok, token} = SessionManager.create_session(username, [:consume], @ip)
    on_exit(fn -> :ets.delete(@sessions, token) end)
    token
  end

  defp expire(token) do
    [{^token, session}] = :ets.lookup(@sessions, token)
    :ets.insert(@sessions, {token, %{session | expires_at: System.system_time(:second) - 10}})
  end

  defp wire!(username) do
    {:ok, socket} = TCPHelper.connect()
    {:ok, token} = TCPHelper.authenticate_wire(socket, username, @password)
    on_exit(fn -> :gen_tcp.close(socket) end)
    {socket, token}
  end

  defp traced_calls do
    receive do
      {:trace, pid, :call, call} -> [{pid, call} | traced_calls()]
    after
      200 -> []
    end
  end

  defp assert_closed(socket), do: assert({:error, :closed} = :gen_tcp.recv(socket, 0, 2_000))

  defp assert_serving(socket),
    do: assert({_code, _payload} = TCPHelper.request(socket, Wire.list_policies_key(), 9, ""))

  describe "by digest" do
    test "a live session is found by its digest and by nothing else, and stops validating once revoked", ctx do
      token = session!(ctx.username)
      assert %{username: username, created_at: created_at} = found = find(token)
      assert username == ctx.username
      assert_in_delta created_at, System.system_time(:second), 5

      assert SessionManager.find_identified(&Access.session_digest/1, token) == nil

      assert revoke(token, found) == {:ok, %{connections_closed: 0}}
      assert find(token) == nil
      assert Auth.validate_token(token, @ip) == {:error, :invalid_session}
      assert revoke(token, found) == {:error, :session_changed}
    end

    test "one that is not the session expected is left alone", ctx do
      token = session!(ctx.username)
      found = find(token)
      assert revoke(token, %{found | username: "someone else"}) == {:error, :session_changed}
      assert revoke(token, %{found | created_at: found.created_at - 1}) == {:error, :session_changed}
      assert find(token) == found
    end

    test "an expired session is not found", ctx do
      token = session!(ctx.username)
      expire(token)
      assert find(token) == nil
    end

    test "the scan finds a session among more than one batch of them", ctx do
      tokens = for _ <- 1..1_100, do: session!(ctx.username)
      for token <- Enum.take_random(tokens, 5), do: assert(find(token).username == ctx.username)
      assert SessionManager.find_identified(&Access.session_digest/1, "no such digest") == nil
      refute :ets.info(@sessions, :safe_fixed_monotonic_time)
    end
  end

  describe "a wire connection" do
    test "ends with its session, and leaves the user's others and the limiter's count right", ctx do
      {socket, token} = wire!(ctx.username)
      {other, _token} = wire!(ctx.username)
      before = ConnectionLimiter.get_connection_count(@ip)

      assert revoke(token, find(token)) == {:ok, %{connections_closed: 1}}
      assert_closed(socket)
      assert_serving(other)
      assert ConnectionRegistry.sessions_of({:session, digest(token)}) == []
      wait_until!(fn -> ConnectionLimiter.get_connection_count(@ip) < before end)
    end

    test "ends while it is streaming", ctx do
      # a stream opens by the topic's routes, which a topology another suite published would send elsewhere
      :ok = RouterTopology.clear()
      {socket, token} = wire!(ctx.username)
      topic = "revocation_#{System.unique_integer([:positive])}"
      {code, _} = TCPHelper.request(socket, Wire.create_topic_key(), 2, Wire.encode_create_topic_req(topic, 4))
      assert code == Wire.ok_code()
      assert {:ok, %{stream_id: _id}} = StreamTCP.open_consume(socket, topic)

      assert {:ok, %{connections_closed: 1}} = revoke(token, find(token))
      assert_closed(socket)
    end

    test "is still found and ended by digest after its session logged out", ctx do
      {socket, token} = wire!(ctx.username)
      found = find(token)
      :ok = Auth.logout(token)
      assert_serving(socket)

      assert find(token) == found
      assert revoke(token, found) == {:ok, %{connections_closed: 1}}
      assert_closed(socket)
      assert find(token) == nil
    end

    test "is linked before the login is answered, and unlinked when the client leaves", ctx do
      {socket, token} = wire!(ctx.username)
      assert [%{username: username}] = ConnectionRegistry.sessions_of({:session, digest(token)})
      assert username == ctx.username

      :gen_tcp.close(socket)

      wait_until!(fn -> ConnectionRegistry.sessions_of({:user, ctx.username}) == [] end)
    end
  end

  describe "every session of a user" do
    test "is listed once each, oldest first, and is revoked with its connections", ctx do
      {socket, wire_token} = wire!(ctx.username)
      http_token = session!(ctx.username)
      [{^http_token, row}] = :ets.lookup(@sessions, http_token)
      :ets.insert(@sessions, {http_token, %{row | created_at: row.created_at - 60}})
      other = session!("someone else")

      assert Enum.map(sessions(ctx.username), & &1.session) == [digest(http_token), digest(wire_token)]
      assert SessionManager.revoke_user_sessions(ctx.username) == %{sessions_revoked: 2, connections_closed: 1}
      assert_closed(socket)
      assert sessions(ctx.username) == []
      assert Auth.validate_token(http_token, @ip) == {:error, :invalid_session}
      assert {:ok, _session} = Auth.validate_token(other, @ip)
      assert SessionManager.revoke_user_sessions(ctx.username) == %{sessions_revoked: 0, connections_closed: 0}
    end

    test "reaches a connection whose session is gone: logged out, or expired and presented again", ctx do
      {logged_out, first} = wire!(ctx.username)
      {expired, second} = wire!(ctx.username)
      :ok = Auth.logout(first)
      expire(second)
      assert Auth.validate_token(second, @ip) == {:error, :session_expired}

      assert length(sessions(ctx.username)) == 2
      assert SessionManager.revoke_user_sessions(ctx.username) == %{sessions_revoked: 0, connections_closed: 2}
      for socket <- [logged_out, expired], do: assert_closed(socket)
    end

    test "takes expired rows along without counting them", ctx do
      token = session!(ctx.username)
      expire(token)
      assert sessions(ctx.username) == []
      assert SessionManager.revoke_user_sessions(ctx.username) == %{sessions_revoked: 0, connections_closed: 0}
      assert :ets.lookup(@sessions, token) == []
    end
  end

  test "a connection is still found, and still forgotten when it ends, after the registry crashes", ctx do
    {socket, token} = wire!(ctx.username)
    {leaving, left} = wire!(ctx.username)
    before = Process.whereis(ConnectionRegistry)
    monitor = Process.monitor(before)
    Process.exit(before, :kill)
    assert_receive {:DOWN, ^monitor, :process, ^before, :killed}
    wait_until!(fn -> Process.whereis(ConnectionRegistry) not in [nil, before] end)

    [%{pid: leaving_pid}] = ConnectionRegistry.sessions_of({:session, digest(left)})
    # killed, so it does not take itself out of the tables: the new registry has to be watching it
    Process.exit(leaving_pid, :kill)
    assert_closed(leaving)
    wait_until!(fn -> ConnectionRegistry.sessions_of({:session, digest(left)}) == [] end)

    assert revoke(token, find(token)) == {:ok, %{connections_closed: 1}}
    assert_closed(socket)
  end

  test "a wire login links its connection before it validates the session", ctx do
    # Seen from outside, on the connection's own process: the two calls of a real login, in the order it made them.
    calls = [{ConnectionRegistry, :authenticated, 4}, {Auth, :validate_token, 2}]

    on_exit(fn ->
      for call <- calls, do: :erlang.trace_pattern(call, false, [])
    end)

    for call <- calls, do: 1 = :erlang.trace_pattern(call, true, [])
    :erlang.trace(:new_processes, true, [:call])
    {_socket, token} = wire!(ctx.username)
    :erlang.trace(:new_processes, false, [:call])

    # Taken in the order they arrived: two `assert_receive` would match them in any.
    username = ctx.username
    digest = digest(token)

    assert [
             {pid, {ConnectionRegistry, :authenticated, [pid, {^username, _user_created_at}, ^digest, _created_at]}},
             {pid, {Auth, :validate_token, [^token, _ip]}}
           ] = traced_calls()
  end

  test "a revocation that follows the link ends the login, and its validation fails", ctx do
    token = session!(ctx.username)
    {:valid, session} = SessionManager.classify_session(token, @ip)
    test = self()

    login =
      spawn_monitor(fn ->
        :ok =
          ConnectionRegistry.authenticated(
            self(),
            {session.username, session.user_created_at},
            digest(token),
            session.created_at
          )

        send(test, :linked)
        Process.sleep(:infinity)
      end)

    assert_receive :linked
    {pid, monitor} = login
    assert revoke(token, find(token)) == {:ok, %{connections_closed: 1}}
    assert_receive {:DOWN, ^monitor, :process, ^pid, :shutdown}
    assert Auth.validate_token(token, @ip) == {:error, :invalid_session}
  end
end
