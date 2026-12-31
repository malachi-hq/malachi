defmodule Malachi.Console.CliLoginTest do
  @moduledoc "Signing a terminal in through the browser: the codes, the routes, and the session they buy."

  # async: false. Sessions, accounts, the login budget and the audit log are the node's.
  use ExUnit.Case, async: false

  alias Malachi.AuditLog
  alias Malachi.Auth
  alias Malachi.Auth.SessionManager
  alias Malachi.Auth.UserStore
  alias Malachi.Console.Access
  alias Malachi.Console.CliLogin
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.RaPeers

  @client %{ip: "127.0.0.1", user_agent: "malachi-tui/test"}
  @isolated {Malachi.Auth.Isolation, :isolated}

  setup do
    reset = fn -> Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth) end
    reset.()
    on_exit(reset)
    :ok
  end

  defp call(method, path, token, body, headers \\ []),
    do: AccessHelper.call(method, path, token, body: body, headers: headers)

  defp pkce do
    verifier = Base.url_encode64(:crypto.strong_rand_bytes(32), padding: false)
    {verifier, Base.url_encode64(:crypto.hash(:sha256, verifier), padding: false)}
  end

  defp holder(opts \\ []) do
    name = :"cli_login_#{System.unique_integer([:positive])}"
    start_supervised!({CliLogin, Keyword.put(opts, :name, name)}, id: name)
    name
  end

  # A signed in operator, as `approve/3` takes them, and their token.
  defp operator(username, role \\ :admin) do
    token = AccessHelper.account!(username, [], role)
    {%{username: username, session: Access.session_digest(token), ip: "10.0.0.9"}, token}
  end

  defp events(username) do
    _ = :sys.get_state(AuditLog)
    AuditLog.flush()
    AuditLog.get_events_by_user(username)
  end

  defp failures(username),
    do: for(%{event_type: :cli_login_failure} = event <- events(username), do: to_string(event.metadata[:reason]))

  describe "a code" do
    test "buys the terminal that holds the verifier a session that carries no permission" do
      {approver, _token} = operator("cli_buyer")
      {verifier, challenge} = pkce()

      assert {:ok, %{code: code, expires_in_ms: 120_000}} = CliLogin.approve(challenge, approver)
      assert {:ok, token} = CliLogin.redeem(code, verifier, @client)

      assert {:valid, session} = SessionManager.classify_session(token, "127.0.0.1", @client.user_agent)
      assert %{username: "cli_buyer", permissions: [], via: :terminal, user_agent: "malachi-tui/test"} = session
      assert is_integer(session.user_created_at)
      assert {:mismatch, _session, [:ip]} = SessionManager.classify_session(token, "10.0.0.9", "")
    end

    test "is spent by its first use, right or wrong" do
      {approver, _token} = operator("cli_once")
      {verifier, challenge} = pkce()
      {other, _challenge} = pkce()

      {:ok, %{code: code}} = CliLogin.approve(challenge, approver)
      assert {:ok, _token} = CliLogin.redeem(code, verifier, @client)
      assert {:error, :cli_code_invalid} = CliLogin.redeem(code, verifier, @client)

      for wrong <- [other, "short", nil, 7, challenge] do
        {:ok, %{code: code}} = CliLogin.approve(challenge, approver)
        assert {:error, :cli_code_invalid} = CliLogin.redeem(code, wrong, @client)
        assert {:error, :cli_code_invalid} = CliLogin.redeem(code, verifier, @client)
      end

      assert Enum.count(failures("cli_once"), &(&1 == "wrong_verifier")) == 5
    end

    test "raced for by many is won by one" do
      {approver, _token} = operator("cli_race")
      {verifier, challenge} = pkce()
      {:ok, %{code: code}} = CliLogin.approve(challenge, approver)

      results =
        1..20
        |> Enum.map(fn _ -> Task.async(fn -> CliLogin.redeem(code, verifier, @client) end) end)
        |> Task.await_many()

      assert Enum.count(results, &match?({:ok, _token}, &1)) == 1
      assert Enum.count(results, &(&1 == {:error, :cli_code_invalid})) == 19
    end

    test "expires, is unknown to another node, and is nothing if it is not text" do
      {approver, _token} = operator("cli_expiry")
      {verifier, challenge} = pkce()

      expired = holder(ttl_ms: 0)
      {:ok, %{code: code}} = CliLogin.approve(challenge, approver, expired)
      assert {:error, :cli_code_invalid} = CliLogin.redeem(code, verifier, @client, expired)
      assert "expired_code" in failures("cli_expiry")

      {:ok, %{code: code}} = CliLogin.approve(challenge, approver, holder())
      assert {:error, :cli_code_invalid} = CliLogin.redeem(code, verifier, @client, holder())

      for code <- [nil, 1, %{}, "", <<0xFF>>] do
        assert {:error, :cli_code_invalid} = CliLogin.redeem(code, verifier, @client)
      end
    end

    test "dies with the session that approved it, even while a wire connection of that session is open" do
      {approver, token} = operator("cli_ended")
      {verifier, challenge} = pkce()
      {:ok, %{code: code}} = CliLogin.approve(challenge, approver)

      # A wire connection of the same session outlives its logout.
      created = System.system_time(:second)
      connection = spawn(fn -> receive do: (:stop -> :ok) end)

      Malachi.ConnectionRegistry.authenticated(connection, {"cli_ended", created}, approver.session, created)
      on_exit(fn -> Malachi.ConnectionRegistry.unregister(connection) end)

      Auth.logout(token)
      assert SessionManager.find_identified(&Access.session_digest/1, approver.session)
      assert {:error, :cli_code_invalid} = CliLogin.redeem(code, verifier, @client)
      assert failures("cli_ended") == ["approval_ended"]
    end

    test "looks at the session that approved it last, so that one ended meanwhile opens nothing" do
      {approver, _token} = operator("cli_order")
      {verifier, challenge} = pkce()
      {:ok, %{code: code}} = CliLogin.approve(challenge, approver)

      reads = [{Malachi.Auth.UserStore, :created_at, 1}, {SessionManager, :live_session, 2}]
      for read <- reads, do: :erlang.trace_pattern(read, true, [])
      on_exit(fn -> for read <- reads, do: :erlang.trace_pattern(read, false, []) end)

      redeeming =
        Task.async(fn ->
          receive do: (:go -> CliLogin.redeem(code, verifier, @client))
        end)

      :erlang.trace(redeeming.pid, true, [:call])
      send(redeeming.pid, :go)
      assert {:ok, _token} = Task.await(redeeming)

      called = for _read <- reads, do: assert_receive({:trace, _pid, :call, {_module, _function, _arguments}})

      assert [:created_at, :live_session] =
               for({:trace, _pid, :call, {_module, function, _arguments}} <- called, do: function)
    end

    test "is refused when the user was removed, or replaced by another of the same name" do
      {verifier, challenge} = pkce()

      for removed <- [true, false] do
        username = "cli_removed_#{removed}"
        {approver, _token} = operator(username)
        if removed, do: Auth.remove_user(username)
        # A session of the user before this one, on a node that has not ended it yet.
        {:ok, stale} = SessionManager.create_session(username, [], "127.0.0.1", "", 1)

        {:ok, %{code: code}} = CliLogin.approve(challenge, %{approver | session: Access.session_digest(stale)})
        assert {:error, :cli_code_invalid} = CliLogin.redeem(code, verifier, @client)
        assert "user_changed" in failures(username)
        Auth.logout(stale)
      end
    end

    test "survives a node that cannot answer for its accounts" do
      {approver, _token} = operator("cli_isolated")
      {verifier, challenge} = pkce()
      {:ok, %{code: code}} = CliLogin.approve(challenge, approver)

      on_exit(fn -> :persistent_term.erase(@isolated) end)
      :persistent_term.put(@isolated, true)
      assert {:error, :principal_unavailable} = CliLogin.redeem(code, verifier, @client)

      :persistent_term.erase(@isolated)
      assert {:ok, _token} = CliLogin.redeem(code, verifier, @client)
    end

    test "is refused, and says why, when the accounts cannot be read" do
      {approver, _token} = operator("cli_unreadable")
      {verifier, challenge} = pkce()
      {:ok, %{code: code}} = CliLogin.approve(challenge, approver)

      member = {UserStore.cluster_name(), node()}
      :ok = :ra.stop_server(:default, member)
      on_exit(fn -> :ra.restart_server(:default, member) end)
      assert {:error, :principal_unavailable} = CliLogin.redeem(code, verifier, @client)

      :ok = :ra.restart_server(:default, member)
      assert RaPeers.eventually(fn -> match?({:ok, _created}, UserStore.created_at(["cli_unreadable"])) end)
    end

    test "is kept only as its hash" do
      server = holder()
      {approver, _token} = operator("cli_hash")
      {_verifier, challenge} = pkce()
      {:ok, %{code: code}} = CliLogin.approve(challenge, approver, server)
      refute inspect(:sys.get_state(server), limit: :infinity) =~ code
    end
  end

  describe "approving" do
    test "takes a SHA-256 in base64url and nothing else" do
      {approver, _token} = operator("cli_challenge")

      for challenge <- [nil, 1, "", String.duplicate("a", 42), String.duplicate("a", 44), String.duplicate("=", 43)] do
        assert CliLogin.approve(challenge, approver) == {:error, :invalid_request}
      end
    end

    test "is bounded per user, and expired codes make room" do
      server = holder()
      {approver, _token} = operator("cli_many")
      {_verifier, challenge} = pkce()

      for _ <- 1..5, do: assert({:ok, _code} = CliLogin.approve(challenge, approver, server))
      assert {:error, {:rate_limited, wait}} = CliLogin.approve(challenge, approver, server)
      assert wait in 1..120_000
      assert failures("cli_many") == ["too_many_pending"]
      assert {:ok, _code} = CliLogin.approve(challenge, %{approver | username: "someone_else"}, server)

      lapsing = holder(ttl_ms: 0)
      for _ <- 1..7, do: assert({:ok, _code} = CliLogin.approve(challenge, approver, lapsing))
      assert map_size(:sys.get_state(lapsing).pending) == 1
    end

    test "is bounded for the node" do
      server = holder()
      {_verifier, challenge} = pkce()
      approver = fn n -> %{username: "cli_node_#{n}", session: "s", ip: "127.0.0.1"} end

      for n <- 1..1_000, do: {:ok, _code} = CliLogin.approve(challenge, approver.(n), server)
      assert {:error, {:rate_limited, _wait}} = CliLogin.approve(challenge, approver.(0), server)
    end
  end

  describe "over HTTP" do
    test "the operator approves with their session and the terminal is let in as them, with nothing secret audited" do
      token = AccessHelper.account!("cli_http", [:consume], :editor)
      {verifier, challenge} = pkce()

      assert %{status: 200, json: %{"s" => "ok", "code" => code, "expires_in_ms" => 120_000}} =
               call("POST", "/cli/authorize", nil, %{challenge: challenge}, [{"Cookie", "malachi_token=#{token}"}])

      response = call("POST", "/cli/token", nil, %{code: code, verifier: verifier})
      assert %{status: 200, json: %{"s" => "ok", "token" => terminal}} = response
      assert AccessHelper.header(response, "set-cookie") == nil

      assert %{status: 200, json: me} = AccessHelper.call("GET", "/api/v1/me", terminal)
      assert %{"username" => "cli_http", "role" => "editor", "permissions" => ["consume"], "read_only" => false} = me
      assert me["node"] == Atom.to_string(node())

      audited = events("cli_http")
      approval = Enum.find(audited, &(&1.event_type == :cli_login_approved))
      success = Enum.find(audited, &(&1.event_type == :cli_login_success))
      assert approval.metadata[:session] == Access.session_digest(token)
      assert success.metadata[:session] == Access.session_digest(terminal)
      assert success.metadata[:approved_by] == Access.session_digest(token)
      assert success.metadata[:approved_from] == "127.0.0.1"

      for secret <- [code, verifier, terminal, token], do: refute(inspect(audited, limit: :infinity) =~ secret)
    end

    # A terminal's session of `username`, approved by the web session `web`.
    defp terminal!(web) do
      {verifier, challenge} = pkce()
      %{json: %{"code" => code}} = call("POST", "/cli/authorize", web, %{challenge: challenge})
      %{json: %{"token" => terminal}} = call("POST", "/cli/token", nil, %{code: code, verifier: verifier})
      terminal
    end

    # What an answer says, but for what is another each time it is asked.
    defp said(%{status: status, json: json}),
      do: {status, if(is_map(json), do: Map.take(json, ["type", "required_role"]))}

    for role <- [:admin, :editor, :viewer, nil] do
      test "a terminal's session of a user with the role #{inspect(role)} is answered as their web session, on every route" do
        Application.put_env(:malachi, :dashboard_api_rate_limit, 10_000)
        on_exit(fn -> Application.delete_env(:malachi, :dashboard_api_rate_limit) end)
        web = AccessHelper.account!("cli_same", [], unquote(role))
        terminal = terminal!(web)

        for {method, pattern, level} <- Access.routes(), level != :public, pattern != ["logout"] do
          path = "/" <> Enum.map_join(pattern, "/", &if(&1 == :param, do: "cli_absent", else: &1))

          ask = fn token ->
            if(method == "GET", do: AccessHelper.call(method, path, token), else: call(method, path, token, %{}))
          end

          answer = ask.(terminal)

          if pattern == ["cli", "authorize"],
            do: assert(said(answer) == {403, %{"type" => "errors.auth.terminal_cannot_approve"}}),
            else: assert(said(answer) == said(ask.(web)), "#{method} #{path}")
        end
      end
    end

    test "what a terminal changes is recorded with its session, on every route, and stops when it is revoked" do
      web = AccessHelper.account!("cli_changer", [], :admin)
      terminal = terminal!(web)
      digest = Access.session_digest(terminal)
      # the oldest come first, and other tests leave theirs: the default page may end before these two
      %{json: %{"sessions" => sessions}} = AccessHelper.call("GET", "/api/v1/sessions?page_size=1000", web)
      assert %{"via" => "terminal"} = Enum.find(sessions, &(&1["session"] == digest))
      assert %{"via" => "login"} = Enum.find(sessions, &(&1["session"] == Access.session_digest(web)))

      # one that goes through the mutation contract, one that does not, and one that is refused
      assert %{status: 200} =
               call("POST", "/api/v1/policies/cli_policy/define/dry_run", terminal, %{
                 fields: %{"retention.max_age_ms" => 60_000}
               })

      on_exit(fn -> Malachi.Auth.remove_user("cli_made") end)
      assert %{status: 201} = call("POST", "/users", terminal, %{username: "cli_made", password: "a-long-password"})
      assert %{status: 403} = call("POST", "/cli/authorize", terminal, %{})

      audited = events("cli_changer")

      by = fn type, action ->
        Enum.find(
          audited,
          &(&1.event_type == type and &1.action =~ action and &1.metadata[:via] in [:terminal, "terminal"])
        )
      end

      assert by.(:mutation_dry_run, "policies.define").metadata.session == digest
      assert by.(:dashboard_access, "POST_/users").metadata.session == digest
      # and what it did to the account, not only that it asked
      assert %{target: "cli_made", session: ^digest} = by.(:user_created, "add_user").metadata
      refusal = by.(:dashboard_auth_failure, "cli/authorize")
      assert refusal.metadata.session == digest
      assert to_string(refusal.metadata.reason) == "terminal_cannot_approve"

      assert %{status: 200} = call("POST", "/api/v1/sessions/#{digest}/revoke", web, %{expected: revoking(web, digest)})
      assert %{status: 401} = AccessHelper.call("GET", "/api/v1/me", terminal)
      assert %{status: 200} = AccessHelper.call("GET", "/api/v1/me", web)
    end

    defp revoking(web, digest),
      do: call("POST", "/api/v1/sessions/#{digest}/revoke/dry_run", web, %{}).json["expected"]

    test "a terminal's session ends with a logout" do
      terminal = "cli_leaver" |> AccessHelper.account!([], :viewer) |> terminal!()
      assert %{status: 200} = call("POST", "/logout", terminal, %{})
      assert %{status: 401} = AccessHelper.call("GET", "/api/v1/me", terminal)
    end

    test "approving takes a session, from this site, and never an API token" do
      token = AccessHelper.account!("cli_guard", [], :admin)
      {_verifier, challenge} = pkce()
      body = %{challenge: challenge}
      api_token = AccessHelper.api_token!("cli_guard")

      assert %{status: 401} = call("POST", "/cli/authorize", nil, body)

      assert %{status: 403, json: %{"type" => "errors.auth.read_only_token"}} =
               call("POST", "/cli/authorize", api_token, body)

      assert %{status: 403, json: %{"type" => "errors.auth.csrf_rejected"}} =
               call("POST", "/cli/authorize", token, body, [{"Sec-Fetch-Site", "cross-site"}])

      assert %{status: 415} = AccessHelper.call("POST", "/cli/authorize", token)
      assert %{status: 400} = call("POST", "/cli/authorize", token, %{})
      assert %{status: 400} = call("POST", "/cli/authorize", token, [1])

      for _ <- 1..5, do: assert(%{status: 200} = call("POST", "/cli/authorize", token, body))
      assert %{status: 429} = response = call("POST", "/cli/authorize", token, body)
      assert String.to_integer(AccessHelper.header(response, "retry-after")) in 1..120
    end

    test "with authentication disabled there is nothing to approve" do
      Application.put_env(:malachi, :dashboard_auth_enabled, false)
      on_exit(fn -> Application.delete_env(:malachi, :dashboard_auth_enabled) end)
      {_verifier, challenge} = pkce()
      assert %{status: 400} = call("POST", "/cli/authorize", nil, %{challenge: challenge}, [{"Host", "localhost"}])
    end

    test "redeeming takes JSON and spends the address's login budget" do
      assert %{status: 415} = AccessHelper.call("POST", "/cli/token", nil)
      assert %{status: 400} = call("POST", "/cli/token", nil, [1])

      for _attempt <- 1..Access.login_bucket_config().limit do
        assert %{status: 401, json: %{"type" => "errors.auth.cli_code_invalid"}} =
                 call("POST", "/cli/token", nil, %{code: "x", verifier: "y"})
      end

      assert %{status: 429} = call("POST", "/cli/token", nil, %{code: "x", verifier: "y"})
    end
  end
end
