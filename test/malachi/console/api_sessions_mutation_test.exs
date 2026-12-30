defmodule Malachi.Console.ApiSessionsMutationTest do
  # `POST /api/v1/sessions/:digest/revoke` and `POST /api/v1/users/:username/sessions/revoke`, each with its dry run,
  # over real HTTP on one node: the plan, `expected`, what the apply ends, the audit entries, and what a node
  # that does not answer does to each. The other nodes are stood in for by the `:console_fanout` env; real ones
  # are `Malachi.SessionsMultinodeTest`'s.
  #
  # async: false. The sessions, the audit log and the application env are the node's.
  use ExUnit.Case, async: false

  alias Malachi.AuditLog
  alias Malachi.Auth
  alias Malachi.Auth.SessionManager
  alias Malachi.Console.Access
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.TCPHelper

  @moduletag :capture_log
  @ip "127.0.0.1"
  @silent :"silent@sessions.test"

  setup do
    for bucket <- [:dashboard_auth, :auth], do: Malachi.RateLimiter.reset_bucket(@ip, bucket)
    on_exit(fn -> Application.delete_env(:malachi, :console_fanout) end)
    admin = AccessHelper.account!("sessions_admin", [], :admin)
    %{admin: admin, token: AccessHelper.account!("sessions_target", [:consume], nil)}
  end

  defp post(path, token, body \\ %{}), do: AccessHelper.call("POST", "/api/v1" <> path, token, body: body)
  defp session_path(token), do: "/sessions/#{Access.session_digest(token)}/revoke"
  defp valid?(token), do: Auth.session_valid?(token, @ip, "")

  # Another node that is asked and does not answer, next to this one.
  defp with_silent_node do
    rpc = fn
      @silent, _module, _function, _args, _timeout -> :erlang.error({:erpc, :noconnection})
      _node, module, function, args, _timeout -> apply(module, function, args)
    end

    Application.put_env(:malachi, :console_fanout, nodes: [node(), @silent], rpc: rpc)
  end

  # This node answers what it holds, and is lost once it is told to revoke.
  defp lost_on_revoke(before \\ fn -> :ok end) do
    rpc = fn
      _node, Malachi.Sessions, _function, _args, _timeout ->
        before.()
        :erlang.error({:erpc, :timeout})

      _node, module, function, args, _timeout ->
        apply(module, function, args)
    end

    Application.put_env(:malachi, :console_fanout, nodes: [node()], rpc: rpc)
  end

  defp entries(audit_id) do
    _ = :sys.get_state(AuditLog)
    request = AuditLog.get_event(audit_id)

    outcomes =
      for event <- AuditLog.get_events_by_user("sessions_admin"), event.metadata[:audit_id] == audit_id, do: event

    {request, outcomes}
  end

  # The rows of the audit listing with the id `audit_id`, filtered by `query` too.
  defp audit_rows(admin, audit_id, query) do
    _ = :sys.get_state(AuditLog)

    %{status: 200, json: %{"entries" => entries}} =
      AccessHelper.call("GET", "/api/v1/audit?actor=sessions_admin&" <> query, admin)

    Enum.filter(entries, &(&1["audit_id"] == audit_id))
  end

  defp refute_secret(term, token) do
    text = inspect(term, limit: :infinity, printable_limit: :infinity)
    refute text =~ String.slice(token, 0, 8), "part of the token is in #{text}"
  end

  describe "one session" do
    test "the dry run names it and changes nothing; the apply of its expected ends it", ctx do
      digest = Access.session_digest(ctx.token)
      assert %{status: 200, json: preview} = post(session_path(ctx.token) <> "/dry_run", ctx.admin)
      node = Atom.to_string(node())

      assert %{
               "mutation" => "sessions.revoke",
               "target" => %{"session" => ^digest},
               "own_session" => false,
               "expected" => %{"session" => %{"username" => "sessions_target", "node" => ^node, "created_at" => _}},
               "plan" => %{
                 "state_machines" => [],
                 "changes" => [%{"object" => "session:" <> ^digest, "from" => "active", "to" => "revoked"}],
                 "segments_sealed" => [],
                 "copies_fenced" => [],
                 "cursors_moved" => [],
                 "topics" => %{"count" => 0, "names" => []},
                 "records" => %{"count" => 0, "relation" => "eq"},
                 "connections_closed" => 0
               }
             } = preview

      assert valid?(ctx.token)

      # Activity since the dry run does not make it stale.
      {:ok, _session} = Auth.validate_token(ctx.token, @ip)
      assert %{status: 200, json: applied} = post(session_path(ctx.token), ctx.admin, Map.take(preview, ["expected"]))
      assert applied["result"] == %{"revoked" => true, "connections_closed" => 0, "own_session" => false}

      refute valid?(ctx.token)
      assert %{status: 401} = AccessHelper.call("GET", "/api/v1/me", ctx.token)

      {%{event_type: :mutation_dry_run, status: :success} = asked, []} = entries(preview["audit_id"])
      {%{event_type: :mutation_requested, status: :success} = request, [outcome]} = entries(applied["audit_id"])
      assert %{event_type: :session_revoked, status: :success, username: "sessions_admin"} = outcome
      assert %{target: "sessions_target", session: ^digest, node: ^node, connections_closed: 0} = outcome.metadata
      assert request.metadata.target == digest

      for seen <- [preview, applied, asked, request, outcome], do: refute_secret(seen, ctx.token)
    end

    test "its wire connection is announced and closed", ctx do
      {:ok, socket} = TCPHelper.connect()
      {:ok, token} = TCPHelper.authenticate_wire(socket, "app", "app123")

      assert %{json: %{"plan" => %{"connections_closed" => 1}, "expected" => expected}} =
               post(session_path(token) <> "/dry_run", ctx.admin)

      assert %{status: 200, json: %{"result" => %{"connections_closed" => 1}}} =
               post(session_path(token), ctx.admin, %{"expected" => expected})

      assert {:error, :closed} = :gen_tcp.recv(socket, 0, 2_000)
    end

    test "one that ended since the dry run is refused with the difference", ctx do
      %{json: %{"expected" => %{"session" => seen} = expected}} = post(session_path(ctx.token) <> "/dry_run", ctx.admin)
      :ok = Auth.logout(ctx.token)

      assert %{status: 409, json: json} = post(session_path(ctx.token), ctx.admin, %{"expected" => expected})
      assert %{"type" => "errors.mutations.state_changed", "reason" => "changed"} = json
      assert json["changes"] == [%{"path" => ["session"], "expected" => seen, "actual" => nil}]
    end

    test "one that ends between the check and the revocation is refused the same way", ctx do
      %{json: %{"expected" => expected}} = post(session_path(ctx.token) <> "/dry_run", ctx.admin)

      rpc = fn _node, module, function, args, _timeout ->
        if function == :revoke_here, do: Auth.logout(ctx.token)
        apply(module, function, args)
      end

      Application.put_env(:malachi, :console_fanout, nodes: [node()], rpc: rpc)
      assert %{status: 409, json: json} = post(session_path(ctx.token), ctx.admin, %{"expected" => expected})
      assert %{"type" => "errors.mutations.state_changed", "changes" => [%{"actual" => nil}]} = json

      {_request, outcomes} = entries(json["audit_id"])
      assert [outcome] = Enum.filter(outcomes, &(&1.event_type == :session_revoked))
      assert %{status: :failure} = outcome
      assert outcome.metadata.reason =~ "session_changed"

      # The answer the client got is its own entry: a stale refusal, so nothing may have applied.
      assert [answered] = Enum.filter(outcomes, &(&1.event_type == :mutation_failed))
      assert %{reason: "errors.mutations.state_changed", outcome_unknown: false} = answered.metadata

      Application.delete_env(:malachi, :console_fanout)
      assert [row] = audit_rows(ctx.admin, json["audit_id"], "outcome=failure&mutation=sessions.revoke")
      assert %{"reason" => "errors.mutations.state_changed", "outcome_unknown" => false} = row
      assert audit_rows(ctx.admin, json["audit_id"], "outcome=success") == []
    end

    test "one no node has changes nothing and is 200", ctx do
      path = "/sessions/#{String.duplicate("A", 22)}/revoke"
      assert %{status: 200, json: preview} = post(path <> "/dry_run", ctx.admin)
      assert %{"expected" => %{"session" => nil}, "plan" => %{"changes" => []}} = preview

      assert %{status: 200, json: %{"result" => %{"revoked" => false}}} =
               post(path, ctx.admin, %{"expected" => preview["expected"]})
    end

    test "the caller's own is said to be, and ends once the answer is out", ctx do
      assert %{json: %{"own_session" => true, "expected" => expected}} =
               post(session_path(ctx.admin) <> "/dry_run", ctx.admin)

      assert %{status: 200, json: %{"result" => %{"revoked" => true, "own_session" => true}}} =
               post(session_path(ctx.admin), ctx.admin, %{"expected" => expected})

      assert %{status: 401} = AccessHelper.call("GET", "/api/v1/me", ctx.admin)
    end

    test "a digest is no credential, and only a digest names a session", ctx do
      digest = Access.session_digest(ctx.token)
      assert %{status: 401} = AccessHelper.call("GET", "/api/v1/me", digest)
      assert %{status: 401} = AccessHelper.call("GET", "/metrics", digest)

      for bad <- [ctx.token, "short", digest <> "A", String.duplicate("%20", 22)] do
        assert %{status: 400, json: %{"type" => "errors.http.invalid_request"}} =
                 post("/sessions/#{bad}/revoke/dry_run", ctx.admin)
      end

      assert %{status: 400} = post(session_path(ctx.token) <> "/dry_run", ctx.admin, %{"force" => true})
      assert valid?(ctx.token)
    end

    test "an apply needs the expected, and only an admin may ask", ctx do
      assert %{status: 428} = post(session_path(ctx.token), ctx.admin)
      editor = AccessHelper.account!("sessions_editor", [], :editor)

      for path <- [session_path(ctx.token), "/users/sessions_target/sessions/revoke"], suffix <- ["", "/dry_run"] do
        assert %{status: 403, json: %{"required_role" => "admin"}} = post(path <> suffix, editor)
      end

      assert valid?(ctx.token)
    end

    test "not found while a node is silent is not 'no such session'", ctx do
      with_silent_node()
      path = "/sessions/#{String.duplicate("A", 22)}/revoke"

      for {suffix, body} <- [{"/dry_run", %{}}, {"", %{"expected" => %{"session" => nil}}}] do
        assert %{status: 503, json: json} = post(path <> suffix, ctx.admin, body)
        assert %{"type" => "errors.http.unavailable", "unanswered_nodes" => ["silent@sessions.test"]} = json
      end

      # Found here, it does not matter who is silent.
      assert %{status: 200, json: %{"expected" => expected}} = post(session_path(ctx.token) <> "/dry_run", ctx.admin)
      assert %{status: 200} = post(session_path(ctx.token), ctx.admin, %{"expected" => expected})
      refute valid?(ctx.token)
    end

    test "a node lost while it revokes leaves the outcome unknown, and says so", ctx do
      %{json: %{"expected" => expected}} = post(session_path(ctx.token) <> "/dry_run", ctx.admin)
      lost_on_revoke()

      assert %{status: 503, json: json} = post(session_path(ctx.token), ctx.admin, %{"expected" => expected})
      node = Atom.to_string(node())
      assert %{"type" => "errors.sessions.node_unavailable", "node" => ^node, "reason" => "outcome_unknown"} = json

      {_request, outcomes} = entries(json["audit_id"])
      assert [outcome] = Enum.filter(outcomes, &(&1.event_type == :session_revoked))
      assert %{status: :failure, metadata: %{node: ^node}} = outcome
      refute_secret(outcome, ctx.token)

      assert [answered] = Enum.filter(outcomes, &(&1.event_type == :mutation_failed))
      assert %{reason: "errors.sessions.node_unavailable", outcome_unknown: true} = answered.metadata
    end
  end

  describe "every session of a user" do
    @path "/users/sessions_target/sessions/revoke"

    test "the dry run lists them, and the apply ends them and one created since", ctx do
      {:ok, second} = SessionManager.create_session("sessions_target", [:consume], @ip)
      assert %{status: 200, json: preview} = post(@path <> "/dry_run", ctx.admin)

      assert %{
               "mutation" => "users.revoke_sessions",
               "target" => %{"username" => "sessions_target"},
               "own_session" => false,
               "expected" => %{"has_sessions" => true, "unreached_nodes" => []},
               "plan" => %{"sessions" => %{"count" => 2, "items" => items}, "changes" => [_, _]}
             } = preview

      assert Enum.sort(Enum.map(items, & &1["session"])) ==
               Enum.sort(Enum.map([ctx.token, second], &Access.session_digest/1))

      {:ok, third} = SessionManager.create_session("sessions_target", [:consume], @ip)
      assert %{status: 200, json: applied} = post(@path, ctx.admin, Map.take(preview, ["expected"]))

      assert applied["result"] == %{
               "sessions_revoked" => 3,
               "connections_closed" => 0,
               "complete" => true,
               "unreached_nodes" => [],
               "own_session" => false
             }

      for token <- [ctx.token, second, third], do: refute(valid?(token))
      assert valid?(ctx.admin)

      {_request, [outcome]} = entries(applied["audit_id"])
      assert %{event_type: :session_revoked, metadata: %{target: "sessions_target", sessions_revoked: 3}} = outcome
      for token <- [ctx.token, second, third], do: refute_secret([preview, applied, outcome], token)
    end

    test "a user with none is 200, writes no outcome, and an earlier expected is refused", ctx do
      %{json: %{"expected" => expected}} = post(@path <> "/dry_run", ctx.admin)
      :ok = Auth.logout(ctx.token)

      assert %{status: 409, json: %{"changes" => [%{"path" => ["has_sessions"]}]}} =
               post(@path, ctx.admin, %{"expected" => expected})

      %{json: %{"expected" => none}} = post(@path <> "/dry_run", ctx.admin)
      assert none == %{"has_sessions" => false, "unreached_nodes" => []}
      assert %{status: 200, json: applied} = post(@path, ctx.admin, %{"expected" => none})
      assert %{"sessions_revoked" => 0, "complete" => true} = applied["result"]
      assert {_request, []} = entries(applied["audit_id"])
    end

    test "a hundred are listed, and all are revoked", ctx do
      for _ <- 1..104, do: SessionManager.create_session("sessions_target", [:consume], @ip)
      assert %{json: %{"plan" => plan, "expected" => expected}} = post(@path <> "/dry_run", ctx.admin)
      assert %{"sessions" => %{"count" => 105, "items" => items}, "changes" => changes} = plan
      assert {length(items), length(changes)} == {100, 100}

      assert %{json: %{"result" => %{"sessions_revoked" => 105}}} =
               post(@path, ctx.admin, %{"expected" => expected})
    end

    test "one's own are allowed, and said to be", ctx do
      path = "/users/sessions_admin/sessions/revoke"
      assert %{json: %{"own_session" => true, "expected" => expected}} = post(path <> "/dry_run", ctx.admin)

      assert %{status: 200, json: %{"result" => %{"own_session" => true}}} =
               post(path, ctx.admin, %{"expected" => expected})

      refute valid?(ctx.admin)
    end

    test "a silent node is accepted by its name, and the result is not complete", ctx do
      with_silent_node()
      assert %{status: 200, json: %{"expected" => expected}} = post(@path <> "/dry_run", ctx.admin)
      assert expected == %{"has_sessions" => true, "unreached_nodes" => ["silent@sessions.test"]}

      assert %{status: 409, json: %{"changes" => [%{"path" => ["unreached_nodes"]}]}} =
               post(@path, ctx.admin, %{"expected" => %{expected | "unreached_nodes" => []}})

      assert valid?(ctx.token)
      assert %{status: 200, json: %{"result" => result}} = post(@path, ctx.admin, %{"expected" => expected})
      assert %{"complete" => false, "unreached_nodes" => ["silent@sessions.test"], "sessions_revoked" => 1} = result
      refute valid?(ctx.token)
    end

    test "a node lost while it revokes is named, not counted as done", ctx do
      %{json: %{"expected" => expected}} = post(@path <> "/dry_run", ctx.admin)
      lost_on_revoke()
      assert %{status: 200, json: applied} = post(@path, ctx.admin, %{"expected" => expected})
      node = Atom.to_string(node())
      assert %{"complete" => false, "unreached_nodes" => [^node], "sessions_revoked" => 0} = applied["result"]
      assert {_request, [%{event_type: :session_revoked, status: :failure}]} = entries(applied["audit_id"])

      # Answered 200, yet its row is a failure that may have applied, as a single revoke's is.
      Application.delete_env(:malachi, :console_fanout)
      assert [row] = audit_rows(ctx.admin, applied["audit_id"], "outcome=failure")
      assert %{"reason" => "errors.sessions.node_unavailable", "outcome_unknown" => true} = row
    end

    test "a node already silent at the plan writes no outcome: its row succeeds, the node in its details", ctx do
      with_silent_node()
      %{json: %{"expected" => expected}} = post(@path <> "/dry_run", ctx.admin)
      assert %{status: 200, json: applied} = post(@path, ctx.admin, %{"expected" => expected})
      Application.delete_env(:malachi, :console_fanout)

      assert [%{"outcome" => "success", "reason" => nil}] =
               audit_rows(ctx.admin, applied["audit_id"], "outcome=success")

      assert %{status: 200, json: %{"request" => %{"details" => details}}} =
               AccessHelper.call("GET", "/api/v1/audit/#{applied["audit_id"]}", ctx.admin)

      assert inspect(details) =~ "silent@sessions.test"
    end

    test "a name no user can have, and a body with anything in it, are refused", ctx do
      assert %{status: 400} = post("/users/a%0Ab/sessions/revoke/dry_run", ctx.admin)
      assert %{status: 400} = post(@path <> "/dry_run", ctx.admin, %{"all" => true})
    end
  end
end
