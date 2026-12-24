defmodule Malachi.Console.AccessTest do
  # Resolution reads the shared session table, the user registry and the rate limiter.
  use ExUnit.Case, async: false

  alias Malachi.AuditLog
  alias Malachi.Auth
  alias Malachi.Auth.ApiToken
  alias Malachi.Auth.UserStore
  alias Malachi.Console.Access
  alias Malachi.Dashboard.Assets
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.RaPeers

  doctest Access

  @request %{ip: "127.0.0.1", user_agent: "", method: "GET", path: "/metrics"}

  describe "required_role/2" do
    test "public routes need no credentials" do
      for {method, path} <- [
            {"GET", "/login"},
            {"POST", "/login"},
            {"GET", "/logout"},
            {"GET", "/health"},
            {"GET", "/ready"},
            {"GET", "/logo.svg"},
            {"GET", "/app.css"},
            {"GET", "/app.js"},
            {"GET", "/login.js"},
            {"OPTIONS", "/metrics"},
            {"OPTIONS", "/anything/at/all"}
          ],
          do: assert(Access.required_role(method, path) == :public, "#{method} #{path}")
    end

    test "reads need a viewer, storage policy writes an editor, users and ACLs an admin" do
      assert Access.required_role("GET", "/") == :viewer
      assert Access.required_role("GET", "/stream") == :viewer
      assert Access.required_role("GET", "/topic") == :viewer
      assert Access.required_role("GET", "/rate_limits") == :viewer
      assert Access.required_role("GET", "/policies") == :viewer
      assert Access.required_role("GET", "/topics/orders/policy") == :viewer
      assert Access.required_role("POST", "/api/v1/policies/hot/define") == :editor
      assert Access.required_role("POST", "/api/v1/policies/hot/delete/dry_run") == :editor
      assert Access.required_role("POST", "/api/v1/topics/orders/policy/bind") == :editor
      # The writes the dashboard used to take are gone: no row, so the default.
      assert Access.required_role("PUT", "/policies/hot") == :admin
      assert Access.required_role("DELETE", "/topics/orders/policy") == :admin
      assert Access.required_role("GET", "/users") == :admin
      assert Access.required_role("PUT", "/users/alice/role") == :admin
      assert Access.required_role("DELETE", "/users/alice/acls") == :admin
      assert Access.required_role("GET", "/api/v1/me") == :authenticated
    end

    test "a path no row matches requires admin, so a forgotten row denies" do
      assert Access.required_role("GET", "/topics/orders") == :admin
      assert Access.required_role("POST", "/metrics") == :admin
      assert Access.required_role("GET", "/api/v1/unknown") == :admin
      assert Access.required_role("POST", "/api/v1/policies//define") == :admin
      assert Access.required_role("POST", "/api/v1/topics//policy/bind") == :admin
    end

    test "every dashboard asset is public for GET and for nothing else, and its neighbors are not" do
      # The login page loads its assets before there is a session, so a forgotten row would break login.
      for path <- Assets.paths() do
        assert Access.required_role("GET", path) == :public, "GET #{path}"
        assert Access.required_role("POST", path) == :admin, "POST #{path}"
        assert Access.required_role("PUT", path) == :admin, "PUT #{path}"
      end

      assert Access.required_role("GET", "/app.js.map") == :admin
      assert Access.required_role("GET", "/static/app.js") == :admin
      assert Access.required_role("GET", "/foo.js") == :admin
    end

    test "every row has a known method and level" do
      for {method, pattern, level} <- Access.routes() do
        assert method in ~w(GET POST PUT DELETE OPTIONS)
        assert pattern == :any or is_list(pattern)
        assert level in [:public, :authenticated, :viewer, :editor, :admin]
      end
    end
  end

  describe "effective_role/2 and capabilities/1" do
    test "wire permissions grant no console role except the superuser" do
      assert Access.effective_role([:produce, :consume], nil) == nil
      assert Access.effective_role([:produce], :viewer) == :viewer
      assert Access.effective_role([:admin], nil) == :admin
      assert Access.effective_role([:admin, :produce], :editor) == :admin
    end

    test "capabilities accumulate up the nesting" do
      assert Access.capabilities(:viewer) == [:read_cluster]
      assert Access.capabilities(:editor) == [:read_cluster, :manage_policies, :inspect_records]

      assert Access.capabilities(:admin) ==
               [:read_cluster, :manage_policies, :inspect_records, :manage_users, :manage_acls, :diagnostics]
    end
  end

  describe "authorize/2" do
    test "names what is missing" do
      viewer = %{Access.anonymous() | role: :viewer, authenticated: true}

      assert Access.authorize(nil, :public) == :ok
      assert Access.authorize(nil, :authenticated) == {:error, :authentication_required}
      assert Access.authorize(nil, :viewer) == {:error, :authentication_required}
      assert Access.authorize(%{viewer | role: nil}, :authenticated) == :ok
      assert Access.authorize(%{viewer | role: nil}, :viewer) == {:error, {:missing_role, :viewer, nil}}
      assert Access.authorize(viewer, :viewer) == :ok
      assert Access.authorize(viewer, :editor) == {:error, {:missing_role, :editor, :viewer}}
      assert Access.authorize(Access.anonymous(), :admin) == :ok
    end
  end

  describe "token/2" do
    test "Bearer first, then the cookie, and nothing empty" do
      assert Access.token("Bearer abc", "malachi_token=def") == "abc"
      assert Access.token(nil, "theme=dark; malachi_token=def") == "def"
      assert Access.token("Basic xyz", "malachi_token=def") == "def"
      assert Access.token("Bearer ", nil) == nil
      assert Access.token(nil, "malachi_token=") == nil
      assert Access.token(nil, "theme=dark") == nil
      assert Access.token(nil, nil) == nil
    end
  end

  describe "resolve/3 and admit/3" do
    setup do
      Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)
      :ok
    end

    test "no token is authentication_required" do
      assert Access.resolve(nil, "127.0.0.1", "") == {:error, :authentication_required}
      assert Access.admit(nil, :viewer, @request) == {:error, :authentication_required}
    end

    test "the role comes from the registry on every request, not from the session" do
      token = AccessHelper.account!("access_fresh", [:produce], nil)

      assert {:ok, %{username: "access_fresh", role: nil, permissions: [:produce], authenticated: true}} =
               Access.resolve(token, "127.0.0.1", "")

      :ok = Auth.set_role("access_fresh", :editor, "test")
      assert {:ok, %{role: :editor}} = Access.resolve(token, "127.0.0.1", "")
      assert {:ok, %{role: :editor}} = Access.admit(token, :editor, @request)

      :ok = Auth.set_role("access_fresh", nil, "test")
      assert Access.admit(token, :viewer, @request) == {:error, {:missing_role, :viewer, nil}}
    end

    test "a session whose user is gone from the registry is an invalid session" do
      token = AccessHelper.account!("access_gone", [], :viewer)
      # Delete from the store only, as a removal on another node leaves this node's session in place.
      :ok = UserStore.delete_user("access_gone")

      assert Access.resolve(token, "127.0.0.1", "") == {:error, :invalid_session}
    end

    test "an unknown token is refused and spends the address's login bucket" do
      Malachi.RateLimiter.reset_bucket("10.9.9.9", :dashboard_auth)
      assert {:error, _reason} = Access.resolve("not-a-session", "10.9.9.9", "")

      limit = Access.login_bucket_config().limit

      results = for _attempt <- 1..limit, do: Access.resolve("not-a-session", "10.9.9.9", "")
      assert {:error, :rate_limit_exceeded, _retry_after_ms} = List.last(results)
    end

    test "with authentication disabled every request is the anonymous admin" do
      Application.put_env(:malachi, :dashboard_auth_enabled, false)
      on_exit(fn -> Application.put_env(:malachi, :dashboard_auth_enabled, true) end)

      assert Access.admit(nil, :admin, @request) == {:ok, Access.anonymous()}
      assert %{username: nil, role: :admin, authenticated: false} = Access.anonymous()
    end
  end

  describe "API tokens" do
    @ip "10.7.7.7"

    setup do
      for ip <- ["127.0.0.1", @ip], do: Malachi.RateLimiter.reset_bucket(ip, :dashboard_auth)
      username = "access_token_#{System.unique_integer([:positive])}"
      _session = AccessHelper.account!(username, [:admin, :consume], :admin)
      secret = AccessHelper.api_token!(username, "robot")
      origin = %{token: secret, ip: @ip, user_agent: ""}
      %{username: username, secret: secret, origin: origin, request: %{@request | ip: @ip}}
    end

    defp put_env(key, value) do
      previous = Application.fetch_env(:malachi, key)
      Application.put_env(:malachi, key, value)

      on_exit(fn ->
        case previous do
          {:ok, old} -> Application.put_env(:malachi, key, old)
          :error -> Application.delete_env(:malachi, key)
        end
      end)
    end

    defp event(type, digest) do
      :ok = AuditLog.flush()
      Enum.find(AuditLog.get_events_by_type(type, 200), &(&1.metadata[:token_digest] == digest))
    end

    test "admits as its owner, read-only, with none of the owner's permissions, from any address", ctx do
      for ip <- ["127.0.0.1", @ip] do
        assert {:ok, subject} = Access.resolve(ctx.secret, ip, "some agent")
        assert %{username: username, role: :viewer, permissions: [], authenticated: true} = subject
        assert username == ctx.username
        assert subject.session == Access.session_digest(ctx.secret)
        assert Access.read_only?(subject)
      end

      assert Access.admit(ctx.secret, :editor, ctx.request) == {:error, {:missing_role, :editor, :viewer}}
    end

    test "a session and the anonymous subject are not read-only", ctx do
      {:ok, session} = Auth.authenticate(ctx.username, "access-helper-pass", {127, 0, 0, 1})
      {:ok, subject} = Access.resolve(session, "127.0.0.1", "")
      refute Access.read_only?(subject)
      refute Access.read_only?(Access.anonymous())
    end

    test "follows its owner down: demoted to no role, then removed", ctx do
      :ok = Auth.remove_user(ctx.username)
      assert Access.resolve(ctx.secret, @ip, "") == {:error, :invalid_api_token}

      _session = AccessHelper.account!(ctx.username, [], :viewer)
      secret = AccessHelper.api_token!(ctx.username, "robot")
      :ok = Auth.set_role(ctx.username, nil, "test")

      assert {:ok, %{role: nil}} = Access.admit(secret, :authenticated, ctx.request)
      assert Access.admit(secret, :viewer, ctx.request) == {:error, {:missing_role, :viewer, nil}}
    end

    test "an expired one and a revoked one are refused, each with its own reason", ctx do
      expiring = AccessHelper.api_token!(ctx.username, "expiring", 1)
      Process.sleep(5)
      assert Access.resolve(expiring, @ip, "") == {:error, :api_token_expired}

      :ok = Auth.revoke_api_token(ctx.username, "robot", "test")
      assert Access.resolve(ctx.secret, @ip, "") == {:error, :invalid_api_token}
    end

    test "a live one spends its own bucket, and not its address's or its owner's session's", ctx do
      put_env(:api_token_rate_limit, 2)
      other = AccessHelper.api_token!(ctx.username, "other")

      assert {:ok, _subject} = Access.resolve(ctx.secret, @ip, "")
      assert {:ok, _subject} = Access.resolve(ctx.secret, @ip, "")
      digest = Access.session_digest(ctx.secret)

      assert {:error, :api_rate_limit_exceeded, retry_after_ms, ^digest, username} =
               Access.admit(ctx.secret, :viewer, ctx.request)

      assert retry_after_ms > 0 and username == ctx.username
      assert {:ok, _subject} = Access.resolve(other, @ip, "")
      assert Access.check_login_bucket(@ip) == :ok

      assert %{username: ^username, status: :rate_limited} = event(:dashboard_api_rate_limited, digest)
    end

    test "the limit of the token bucket is its own: 0 turns it off, and the console's does not reach it", ctx do
      put_env(:dashboard_api_rate_limit, 1)
      put_env(:api_token_rate_limit, 0)
      for _request <- 1..5, do: assert({:ok, _subject} = Access.resolve(ctx.secret, @ip, ""))
    end

    test "an unknown one spends the address's login bucket until it is refused there", ctx do
      {invented, _hash} = ApiToken.generate()
      limit = Access.login_bucket_config().limit
      for _attempt <- 1..limit, do: assert(Access.resolve(invented, @ip, "") == {:error, :invalid_api_token})

      assert {:error, :rate_limit_exceeded, _retry} = Access.admit(invented, :viewer, ctx.request)
      # The address is out of budget; a token that proves itself is not.
      assert {:ok, _subject} = Access.resolve(ctx.secret, @ip, "")
    end

    test "one that is the wrong shape is judged as a session", ctx do
      assert Access.resolve(ctx.secret <> "a", @ip, "") == {:error, :invalid_session}
    end

    test "is audited by name and digest on success, and by digest alone when refused", ctx do
      digest = Access.session_digest(ctx.secret)
      username = ctx.username

      {:ok, _subject} = Access.admit(ctx.secret, :viewer, ctx.request)
      assert %{username: ^username, metadata: %{token_name: "robot"}} = access = event(:dashboard_access, digest)

      {:error, _missing} = Access.admit(ctx.secret, :admin, ctx.request)
      assert %{username: ^username, metadata: %{reason: reason}} = refused = event(:dashboard_auth_failure, digest)
      assert reason == {:missing_role, :admin, :viewer}

      {invented, hash} = ApiToken.generate()
      {:error, :invalid_api_token} = Access.admit(invented, :viewer, ctx.request)

      assert %{metadata: %{reason: :invalid_api_token}} =
               unknown = event(:dashboard_auth_failure, ApiToken.digest(hash))

      for {recorded, secret} <- [{access, ctx.secret}, {refused, ctx.secret}, {unknown, invented}],
          do: refute(inspect(recorded) =~ secret)
    end

    test "an unreadable replica answers 503 rather than unknown, and a recheck ends on it", ctx do
      {:ok, subject} = Access.resolve(ctx.secret, @ip, "")
      member = {UserStore.cluster_name(), node()}
      :ok = :ra.stop_server(:default, member)
      on_exit(fn -> :ra.restart_server(:default, member) end)

      # More times than the address may log in: none of them is charged to it, so logging in still works.
      for _poll <- 0..Access.login_bucket_config().limit,
          do: assert(Access.resolve(ctx.secret, @ip, "") == {:error, :principal_unavailable})

      assert Access.check_login_bucket(@ip) == :ok

      # They are still rationed, by the token's own budget, which names no user it could not read.
      put_env(:api_token_rate_limit, 1)
      digest = Access.session_digest(ctx.secret)
      Malachi.RateLimiter.reset_bucket(digest, :api_token)
      assert Access.resolve(ctx.secret, @ip, "") == {:error, :principal_unavailable}
      assert {:error, :api_rate_limit_exceeded, _ms, ^digest, nil} = Access.admit(ctx.secret, :viewer, ctx.request)

      assert Access.recheck(subject, :viewer, ctx.origin) == {:error, :principal_unavailable}

      :ok = :ra.restart_server(:default, member)
      put_env(:api_token_rate_limit, 300)
      Malachi.RateLimiter.reset_bucket(digest, :api_token)
      assert RaPeers.eventually(fn -> match?({:ok, _subject}, Access.resolve(ctx.secret, @ip, "")) end)
    end

    test "recheck sees a revocation and a lost role, and spends nothing", ctx do
      put_env(:api_token_rate_limit, 1)
      {:ok, subject} = Access.resolve(ctx.secret, @ip, "")
      for _check <- 1..5, do: assert(Access.recheck(subject, :viewer, ctx.origin) == {:ok, subject})
      assert Access.recheck(Access.anonymous(), :viewer, ctx.origin) == {:ok, Access.anonymous()}

      :ok = Auth.revoke_api_token(ctx.username, "robot", "test")
      assert Access.recheck(subject, :viewer, ctx.origin) == {:error, :invalid_api_token}

      _session = AccessHelper.account!("access_demoted", [], :viewer)
      put_env(:api_token_rate_limit, 300)
      {:ok, subject} = "access_demoted" |> AccessHelper.api_token!() |> Access.resolve(@ip, "")
      :ok = Auth.set_role("access_demoted", nil, "test")
      assert Access.recheck(subject, :viewer, ctx.origin) == {:error, {:missing_role, :viewer, nil}}
    end

    test "recheck of a session sees its new role, a lost one, its end, and spends and audits nothing" do
      token = AccessHelper.account!("access_rechecked", [], :admin)
      origin = %{token: token, ip: "127.0.0.1", user_agent: ""}
      {:ok, subject} = Access.resolve(token, "127.0.0.1", "")

      put_env(:dashboard_api_rate_limit, 1)
      for _check <- 1..5, do: assert(Access.recheck(subject, :viewer, origin) == {:ok, subject})

      :ok = Auth.set_role("access_rechecked", :viewer, "test")
      assert {:ok, %{role: :viewer}} = Access.recheck(subject, :viewer, origin)
      assert Access.recheck(subject, :admin, origin) == {:error, {:missing_role, :admin, :viewer}}

      # From elsewhere the binding does not hold, as it would not for a request.
      assert Access.recheck(subject, :viewer, %{origin | ip: "10.9.9.9"}) == {:error, :invalid_session}

      :ok = Auth.logout(token)
      assert Access.recheck(subject, :viewer, origin) == {:error, :invalid_session}
    end
  end
end
