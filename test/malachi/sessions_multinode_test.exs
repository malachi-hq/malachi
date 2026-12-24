defmodule Malachi.SessionsMultinodeTest do
  # Sessions held by another node, a real one with its own wire server: listed, revoked and audited from here, and
  # what is said when that node is old, gone, suspected, or lost halfway.
  use ExUnit.Case, async: false

  @moduletag :multinode
  @moduletag timeout: 180_000

  alias Malachi.AuditLog
  alias Malachi.Auth
  alias Malachi.Auth.RemovedUsers
  alias Malachi.Auth.UserStore
  alias Malachi.Cluster.Membership
  alias Malachi.Console.Access
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.AppPeer
  alias Malachi.Test.Distribution
  alias Malachi.Test.TCPHelper

  @ip "127.0.0.1"

  setup do
    Distribution.ensure_started()
    Malachi.RateLimiter.reset_bucket(@ip, :dashboard_auth)
    on_exit(fn -> Application.delete_env(:malachi, :console_fanout) end)
    peer = AppPeer.start("sessions")
    fanout(nodes: [node(), peer.node])
    %{peer: peer, admin: AccessHelper.account!("sessions_mn_admin", [], :admin)}
  end

  defp fanout(opts), do: Application.put_env(:malachi, :console_fanout, [timeout_ms: 5_000] ++ opts)
  defp post(path, token, body \\ %{}), do: AccessHelper.call(:console, "POST", "/api/v1" <> path, token, body: body)
  defp session_path(token), do: "/sessions/#{Access.session_digest(token)}/revoke"

  defp wire!(port) do
    {:ok, socket} = TCPHelper.connect(port: port)
    {:ok, token} = TCPHelper.authenticate_wire(socket, "app", "app123")
    on_exit(fn -> :gen_tcp.close(socket) end)
    {socket, token}
  end

  defp valid_there?(peer, token), do: :erpc.call(peer.node, Auth, :session_valid?, [token, @ip, ""])
  defp assert_closed(socket), do: assert({:error, :closed} = :gen_tcp.recv(socket, 0, 5_000))

  test "a wire session of another node is listed here, and revoked and audited there", ctx do
    {socket, token} = wire!(ctx.peer.wire_port)
    digest = Access.session_digest(token)
    there = Atom.to_string(ctx.peer.node)

    assert %{status: 200, json: %{"sessions" => sessions}} =
             AccessHelper.call(:console, "GET", "/api/v1/sessions?limit=500", ctx.admin)

    assert %{"node" => ^there, "username" => "app"} = Enum.find(sessions, &(&1["session"] == digest))

    assert %{status: 200, json: %{"expected" => expected, "plan" => %{"connections_closed" => 1}}} =
             post(session_path(token) <> "/dry_run", ctx.admin)

    assert expected["session"]["node"] == there
    assert valid_there?(ctx.peer, token)

    assert %{status: 200, json: %{"result" => %{"revoked" => true, "connections_closed" => 1}, "audit_id" => id}} =
             post(session_path(token), ctx.admin, %{"expected" => expected})

    assert_closed(socket)
    refute valid_there?(ctx.peer, token)

    :erpc.call(ctx.peer.node, :sys, :get_state, [AuditLog])
    events = :erpc.call(ctx.peer.node, AuditLog, :get_events_by_user, ["sessions_mn_admin"])
    assert [%{event_type: :session_revoked, status: :success, metadata: metadata}] = events
    assert %{audit_id: ^id, target: "app", session: ^digest, node: ^there} = metadata
    refute inspect(events, limit: :infinity) =~ String.slice(token, 0, 8)

    assert %{status: 409} = post(session_path(token), ctx.admin, %{"expected" => expected})
  end

  test "a user's sessions end on every node at once", ctx do
    {here, _token} = wire!(Malachi.TCPAcceptorPool.port())
    {there, token} = wire!(ctx.peer.wire_port)
    # out of the listing, and still connected
    :ok = :erpc.call(ctx.peer.node, Auth, :logout, [token])

    path = "/users/app/sessions/revoke"
    assert %{status: 200, json: %{"expected" => expected}} = post(path <> "/dry_run", ctx.admin)
    assert %{status: 200, json: %{"result" => result}} = post(path, ctx.admin, %{"expected" => expected})
    assert %{"complete" => true, "connections_closed" => closed} = result
    assert closed >= 2
    for socket <- [here, there], do: assert_closed(socket)
  end

  describe "a user removed" do
    @password "Removed-everywhere-1"

    setup ctx do
      name = "removed_mn_#{System.unique_integer([:positive])}"
      for node <- [node(), ctx.peer.node], do: :ok = :erpc.call(node, Auth, :add_user, [name, @password, [:admin]])
      on_exit(fn -> Auth.remove_user(name) end)
      {:ok, socket} = TCPHelper.connect(port: ctx.peer.wire_port)
      {:ok, token} = TCPHelper.authenticate_wire(socket, name, @password)
      on_exit(fn -> :gen_tcp.close(socket) end)
      %{name: name, socket: socket, token: token}
    end

    defp ended_there(ctx) do
      # it closes the connection first and records it after
      :erpc.call(ctx.peer.node, :sys, :get_state, [RemovedUsers])
      :erpc.call(ctx.peer.node, :sys, :get_state, [AuditLog])

      :erpc.call(ctx.peer.node, AuditLog, :get_events_by_user, [ctx.name])
      |> Enum.filter(&(&1.event_type == :session_revoked))
    end

    test "here loses their session and connection there, without waiting for its sweep", ctx do
      assert valid_there?(ctx.peer, ctx.token)
      :ok = Auth.remove_user(ctx.name, "ops")

      assert_closed(ctx.socket)
      refute valid_there?(ctx.peer, ctx.token)
      there = Atom.to_string(ctx.peer.node)

      assert [%{metadata: %{node: ^there, session_count: 1, connections_closed: 1, removed_by: "ops"}}] =
               ended_there(ctx)
    end

    test "while a node could not be told loses them there once its replica knows", ctx do
      # The peer never hears of the removal: only its user store does.
      :ok = :erpc.call(ctx.peer.node, UserStore, :delete_user, [ctx.name])
      assert {:error, :timeout} = :gen_tcp.recv(ctx.socket, 0, 100)
      assert valid_there?(ctx.peer, ctx.token)

      :ok = :erpc.call(ctx.peer.node, RemovedUsers, :sweep, [])
      assert_closed(ctx.socket)
      refute valid_there?(ctx.peer, ctx.token)
      assert [%{metadata: %{removed_by: nil}}] = ended_there(ctx)
    end
  end

  test "a suspected member that holds the session is named, and the session is not said to be gone", ctx do
    {socket, token} = wire!(ctx.peer.wire_port)
    view = Membership.new({Malachi.LogMembership, node()})
    {view, _effect} = Membership.apply_update(view, {{Malachi.LogMembership, ctx.peer.node}, :suspect, 1, %{}})
    fanout(membership: fn -> {:ok, %{value: view, sampled_at: 0, stale: false}} end)

    assert %{status: 503, json: json} = post(session_path(token) <> "/dry_run", ctx.admin)
    assert %{"type" => "errors.http.unavailable", "unanswered_nodes" => [missing]} = json
    assert missing == Atom.to_string(ctx.peer.node)
    assert {:error, :timeout} = :gen_tcp.recv(socket, 0, 100)
  end

  test "a node of an older release is named as unsupported", ctx do
    {_socket, token} = wire!(ctx.peer.wire_port)
    :erpc.call(ctx.peer.node, :code, :purge, [Malachi.Console.Reads])

    {:module, _} =
      :erpc.call(ctx.peer.node, :code, :load_binary, [Malachi.Console.Reads, ~c"reads.beam", older_reads()])

    there = Atom.to_string(ctx.peer.node)

    assert %{status: 503, json: %{"unsupported_nodes" => [^there], "unanswered_nodes" => []}} =
             post(session_path(token) <> "/dry_run", ctx.admin)

    assert %{status: 200, json: %{"expected" => %{"unreached_nodes" => [^there]}}} =
             post("/users/app/sessions/revoke/dry_run", ctx.admin)
  end

  test "a node lost while it revokes leaves the outcome unknown, and gone it is named", ctx do
    {_socket, token} = wire!(ctx.peer.wire_port)
    there = Atom.to_string(ctx.peer.node)
    %{json: %{"expected" => expected}} = post(session_path(token) <> "/dry_run", ctx.admin)

    # It dies between the check, which it answered, and the revocation.
    rpc = fn node, module, function, args, timeout ->
      if function == :revoke_here, do: Distribution.stop_peer(ctx.peer.peer)
      :erpc.call(node, module, function, args, timeout)
    end

    fanout(nodes: [node(), ctx.peer.node], rpc: rpc)

    assert %{status: 503, json: json} = post(session_path(token), ctx.admin, %{"expected" => expected})
    assert %{"type" => "errors.sessions.node_unavailable", "node" => ^there, "reason" => "outcome_unknown"} = json

    assert %{status: 503, json: %{"type" => "errors.http.unavailable", "unanswered_nodes" => [^there]}} =
             post(session_path(token) <> "/dry_run", ctx.admin)
  end

  # A `Malachi.Console.Reads` from before the two reads, compiled without loading it here.
  defp older_reads do
    forms = [
      {:attribute, 1, :module, Malachi.Console.Reads},
      {:attribute, 1, :export, [other: 0]},
      {:function, 1, :other, 0, [{:clause, 1, [], [], [{:atom, 1, :ok}]}]}
    ]

    {:ok, Malachi.Console.Reads, binary} = :compile.forms(forms)
    binary
  end
end
