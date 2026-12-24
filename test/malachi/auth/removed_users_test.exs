defmodule Malachi.Auth.RemovedUsersTest do
  # What a removed user leaves open on a node, ended by the removal and by the node's own sweep. The user store is
  # written directly where the node is one that was not told. Two real nodes are in the sessions multinode test.
  #
  # async: false. The user store, the sessions and the connections are the node's.
  use ExUnit.Case, async: false

  alias Malachi.AuditLog
  alias Malachi.Auth
  alias Malachi.Auth.RemovedUsers
  alias Malachi.Auth.UserStore
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.TCPHelper
  alias Malachi.Wire

  @ip "127.0.0.1"
  @password "Removed-user-1"

  setup do
    username = "removed_#{System.unique_integer([:positive])}"
    :ok = Auth.add_user(username, @password, [:admin])
    on_exit(fn -> Auth.remove_user(username) end)
    # its own, so what it remembers is this test's
    server = start_supervised!({RemovedUsers, name: :removed_users_under_test, sweep_ms: :infinity})
    %{username: username, server: server}
  end

  defp wire!(username) do
    {:ok, socket} = TCPHelper.connect()
    {:ok, token} = TCPHelper.authenticate_wire(socket, username, @password)
    on_exit(fn -> :gen_tcp.close(socket) end)
    {socket, token}
  end

  defp assert_closed(socket), do: assert({:error, :closed} = :gen_tcp.recv(socket, 0, 2_000))
  defp assert_open(socket), do: assert({:error, :timeout} = :gen_tcp.recv(socket, 0, 100))

  defp ended(username) do
    _ = :sys.get_state(AuditLog)
    for event <- AuditLog.get_events_by_user(username), event.event_type == :session_revoked, do: event
  end

  test "removing a user ends their connection, even one whose session had logged out, and is audited", ctx do
    {socket, token} = wire!(ctx.username)
    {logged_out, second} = wire!(ctx.username)
    :ok = Auth.logout(second)

    actor = "remover_#{ctx.username}"
    assert :ok = Auth.remove_user(ctx.username, actor)
    for socket <- [socket, logged_out], do: assert_closed(socket)
    assert Auth.validate_token(token, @ip) == {:error, :invalid_session}

    here = Atom.to_string(node())
    assert %{metadata: metadata} = Enum.find(ended(ctx.username), &(&1.action == "revoke_all_sessions"))
    assert %{session_count: 1, connections_closed: 2, node: ^here, removed_by: ^actor} = metadata

    assert [%{event_type: :user_removed, status: :success, metadata: %{target: target}}] =
             AuditLog.get_events_by_user(actor)

    assert target == ctx.username
  end

  test "a removal through the dashboard is recorded under who asked", ctx do
    admin = "dashboard_#{ctx.username}"
    token = AccessHelper.account!(admin, [], :admin)
    assert %{status: 200} = AccessHelper.call(:dashboard, "DELETE", "/users/#{ctx.username}", token)
    _ = :sys.get_state(AuditLog)

    assert [%{metadata: %{target: target}}] =
             for(e <- AuditLog.get_events_by_user(admin), e.event_type == :user_removed, do: e)

    assert target == ctx.username
  end

  test "a user with nothing open is removed without an entry", ctx do
    assert :ok = Auth.remove_user(ctx.username)
    assert ended(ctx.username) == []
  end

  test "an administrator who removes themselves over the wire reads the answer, and then loses the connection", ctx do
    {socket, _token} = wire!(ctx.username)
    {other, _token} = wire!(ctx.username)

    assert {code, <<>>} =
             TCPHelper.request(socket, Wire.delete_user_key(), 1, Wire.encode_delete_user_req(ctx.username))

    assert code == Wire.ok_code()
    for socket <- [other, socket], do: assert_closed(socket)
    assert UserStore.get_principal(ctx.username) == {:error, :user_not_found}
    assert [%{metadata: %{connections_closed: 2, removed_by: name}}] = ended(ctx.username)
    assert name == ctx.username
  end

  test "the sweep ends what a removal this node was not told of left, and nothing else", ctx do
    {socket, token} = wire!(ctx.username)
    {other, other_token} = wire_as_app!()

    :ok = RemovedUsers.sweep(ctx.server)
    assert_open(socket)

    :ok = UserStore.delete_user(ctx.username)
    assert_open(socket)
    :ok = RemovedUsers.sweep(ctx.server)
    assert_closed(socket)
    assert Auth.validate_token(token, @ip) == {:error, :invalid_session}

    assert_open(other)
    assert {:ok, _session} = Auth.validate_token(other_token, @ip)
  end

  test "the sweep finds a connection whose only session had logged out", ctx do
    {socket, token} = wire!(ctx.username)
    :ok = Auth.logout(token)
    :ok = UserStore.delete_user(ctx.username)
    :ok = RemovedUsers.sweep(ctx.server)
    assert_closed(socket)
  end

  test "a user created again under the name does not inherit what the one before opened", ctx do
    {socket, token} = wire!(ctx.username)
    :ok = RemovedUsers.sweep(ctx.server)
    :ok = UserStore.delete_user(ctx.username)
    :ok = Auth.add_user(ctx.username, @password, [:consume])

    :ok = RemovedUsers.sweep(ctx.server)
    assert_closed(socket)
    assert Auth.validate_token(token, @ip) == {:error, :invalid_session}

    {again, _token} = wire!(ctx.username)
    :ok = RemovedUsers.sweep(ctx.server)
    assert_open(again)
  end

  test "a store that cannot be read ends nothing", ctx do
    {socket, _token} = wire!(ctx.username)
    server = {UserStore.cluster_name(), node()}
    :ok = :ra.stop_server(:default, server)
    on_exit(fn -> :ra.restart_server(:default, server) end)

    :ok = RemovedUsers.sweep(ctx.server)
    assert_open(socket)

    actor = "remover_#{ctx.username}"
    assert {:error, :persist_failed} = Auth.remove_user(ctx.username, actor)
    _ = :sys.get_state(AuditLog)
    assert [%{event_type: :user_removed, status: :failure}] = AuditLog.get_events_by_user(actor)
    assert_open(socket)
    :ok = :ra.restart_server(:default, server)
  end

  test "it sweeps by itself, again and again, and ignores what is not for it", ctx do
    sweeper = start_supervised!({RemovedUsers, name: :removed_users_by_itself, sweep_ms: 20}, id: :by_itself)
    send(sweeper, :stray)

    for _round <- 1..2 do
      {socket, _token} = wire!(ctx.username)
      :ok = UserStore.delete_user(ctx.username)
      assert_closed(socket)
      :ok = Auth.add_user(ctx.username, @password, [:admin])
    end

    assert Process.alive?(sweeper)
  end

  defp wire_as_app! do
    {:ok, socket} = TCPHelper.connect()
    {:ok, token} = TCPHelper.authenticate_wire(socket, "app", "app123")
    on_exit(fn -> :gen_tcp.close(socket) end)
    {socket, token}
  end
end
