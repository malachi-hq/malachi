defmodule Malachi.Console.RootTest do
  @moduledoc "The routes outside /api/v1, over the wire on the console endpoint."

  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Malachi.Auth
  alias Malachi.Auth.AclStore
  alias Malachi.Auth.UserStore
  alias Malachi.Console.Access
  alias Malachi.Console.Admission
  alias Malachi.Console.Endpoint
  alias Malachi.Console.Exposition
  alias Malachi.Console.Probes
  alias Malachi.Console.Root
  alias Malachi.Console.Sampler
  alias Malachi.Console.Users
  alias Malachi.HTTP.Problem
  alias Malachi.HTTP.SessionCookie
  alias Malachi.Metrics
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.HttpClient

  doctest Admission
  doctest Exposition

  @password "access-helper-pass"

  setup do
    keys = [:dashboard_secure_cookie, :dashboard_auth_enabled, :dashboard_recv_timeout_ms]
    originals = Map.new(keys, &{&1, Application.fetch_env(:malachi, &1)})
    reset = fn -> Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth) end
    reset.()

    on_exit(fn ->
      reset.()

      Enum.each(originals, fn
        {key, {:ok, value}} -> Application.put_env(:malachi, key, value)
        {key, :error} -> Application.delete_env(:malachi, key)
      end)
    end)
  end

  defp call(method, path, token \\ nil, opts \\ []), do: AccessHelper.call(method, path, token, opts)
  defp audited_failures, do: Metrics.get_system_metrics().security.audit_events.dashboard_auth_failure
  defp header(response, name), do: AccessHelper.header(response, name)

  # The form's token and the cookie that goes with it, as a browser holds them.
  defp csrf do
    response = call("GET", "/csrf")
    assert response.status == 200
    [cookie | _attributes] = response |> header("set-cookie") |> String.split(";")
    {response.json["csrf_token"], cookie, response}
  end

  defp browser_login(username, password, headers \\ []) do
    {token, cookie, _response} = csrf()

    call("POST", "/login", nil,
      body: %{username: username, password: password, csrf_token: token},
      headers: [{"Cookie", cookie} | headers]
    )
  end

  describe "the login" do
    test "GET /csrf hands out a fresh token in the body and an HttpOnly cookie, never cached" do
      {token, cookie, response} = csrf()
      assert cookie == "malachi_csrf=#{token}"
      assert header(response, "set-cookie") =~ "HttpOnly; Path=/; SameSite=Strict"
      assert header(response, "cache-control") == "no-store"
      {other, _cookie, _response} = csrf()
      refute other == token
    end

    test "a browser login sets the session cookie, says nothing of the token, and the cookie works" do
      AccessHelper.account!("root_browser", [], :viewer)
      response = browser_login("root_browser", @password)

      assert %{status: 200, json: %{"s" => "ok"} = body} = response
      assert map_size(body) == 1
      assert ["malachi_token=" <> _token = session | attributes] = String.split(header(response, "set-cookie"), "; ")
      assert attributes == ["HttpOnly", "Path=/", "SameSite=Strict"]

      assert %{status: 200, json: %{"username" => "root_browser"}} =
               call("GET", "/api/v1/me", nil, headers: [{"Cookie", session}])
    end

    test "is refused without the form's token, from another site, or as a form post" do
      AccessHelper.account!("root_csrf", [], :viewer)
      {token, cookie, _response} = csrf()
      body = %{username: "root_csrf", password: @password}

      for {body, headers} <- [
            {body, [{"Cookie", cookie}]},
            {Map.put(body, :csrf_token, token), []},
            {Map.put(body, :csrf_token, token <> "x"), [{"Cookie", cookie}]},
            {Map.put(body, :csrf_token, token), [{"Cookie", cookie}, {"Sec-Fetch-Site", "cross-site"}]}
          ] do
        response = call("POST", "/login", nil, body: body, headers: headers)
        assert %{status: 403, json: %{"type" => "errors.auth.csrf_rejected"}} = response
        assert header(response, "set-cookie") == nil
      end

      assert %{status: 415} =
               call("POST", "/login", nil,
                 headers: [{"Content-Type", "application/x-www-form-urlencoded"}, {"Content-Length", "0"}]
               )
    end

    test "POST /token answers a Bearer token and sets no cookie" do
      AccessHelper.account!("root_script", [], :viewer)
      response = call("POST", "/token", nil, body: %{username: "root_script", password: @password})
      assert %{status: 200, json: %{"s" => "ok", "token" => token}} = response
      assert header(response, "set-cookie") == nil
      assert %{status: 200} = call("GET", "/api/v1/me", token)
    end

    test "a wrong password is 401, and past the budget 429, on both" do
      for _attempt <- 1..Access.login_bucket_config().limit do
        response = call("POST", "/token", nil, body: %{username: "root_nobody", password: "wrong"})
        assert %{status: 401, json: %{"type" => "errors.auth.invalid_credentials"}} = response
      end

      assert %{status: 429} = response = call("POST", "/token", nil, body: %{username: "root_nobody", password: "w"})
      assert String.to_integer(header(response, "retry-after")) > 0
      assert %{status: 429} = browser_login("root_nobody", "wrong")
    end

    test "credentials that are not text, a body that is not an object and a body too large are refused" do
      before = audited_failures()
      malformed = [{1, "p"}, {"u", ["p"]}, {%{"a" => 1}, "p"}, {[%{}], "p"}, {[-1], "p"}, {nil, "p"}]

      for {username, password} <- malformed do
        response = call("POST", "/token", nil, body: %{username: username, password: password})
        assert %{status: 401, json: %{"type" => "errors.auth.invalid_credentials"}} = response
      end

      # each one is audited as the failed login it is
      assert audited_failures() - before == length(malformed)

      for body <- [%{username: "u"}, [1]] do
        assert %{status: 400, json: %{"type" => "errors.http.invalid_request"}} =
                 call("POST", "/token", nil, body: body)
      end

      big = %{username: "u", password: String.duplicate("p", 70_000)}
      assert %{status: 413} = response = call("POST", "/token", nil, body: big)
      assert header(response, "connection") == "close"
    end

    test "a body sent a byte at a time is cut off at the deadline" do
      Application.put_env(:malachi, :dashboard_recv_timeout_ms, 300)
      {:ok, socket} = HttpClient.connect(Endpoint.port())

      :ok =
        HttpClient.send_raw(
          socket,
          HttpClient.encode("POST", "/token", [{"Content-Type", "application/json"}, {"Content-Length", "1000"}])
        )

      trickle =
        spawn_link(fn ->
          for _byte <- 1..30 do
            Process.sleep(50)
            HttpClient.send_raw(socket, " ")
          end
        end)

      assert {:ok, %{status: 408}, _rest} = HttpClient.recv(socket, "", timeout: 1_200)
      Process.unlink(trickle)
      Process.exit(trickle, :kill)
    end

    test "the cookies follow the Secure setting, and a mismatch with the proxy is reported" do
      AccessHelper.account!("root_secure", [], :viewer)
      Application.put_env(:malachi, :dashboard_secure_cookie, true)
      :persistent_term.erase(SessionCookie.csrf_warning_key())

      {token, cookie, _response} = csrf()
      assert cookie == "__Host-malachi_csrf=#{token}"
      body = %{username: "root_secure", password: @password, csrf_token: token}
      proto = {"X-Forwarded-Proto", "http"}

      log =
        capture_log(fn ->
          response = call("POST", "/login", nil, body: body, headers: [{"Cookie", cookie}, proto])
          assert header(response, "set-cookie") =~ "; Secure"
        end)

      assert log =~ "http"

      dropped = fn ->
        capture_log(fn -> assert call("POST", "/login", nil, body: body, headers: [proto]).status == 403 end)
      end

      warning = Malachi.I18n.t(:dashboard_cookie_secure_over_plain, proto: "http")
      assert dropped.() =~ warning
      refute dropped.() =~ warning
    end
  end

  describe "POST /logout" do
    test "ends the session and clears the cookie" do
      token = AccessHelper.account!("root_leaver", [], :viewer)
      cookie = {"Cookie", "malachi_token=#{token}"}

      response = call("POST", "/logout", nil, body: %{}, headers: [cookie])
      assert %{status: 200, json: %{"s" => "ok"}} = response
      assert header(response, "set-cookie") == "malachi_token=; HttpOnly; Path=/; SameSite=Strict; Max-Age=0"
      assert %{status: status} = call("GET", "/api/v1/me", nil, headers: [cookie])
      assert status in [401, 403]
    end

    test "works with no session, and is refused to another site, which ends nothing" do
      assert %{status: 200} = call("POST", "/logout", nil, body: %{})

      token = AccessHelper.account!("root_stayer", [], :viewer)
      headers = [{"Cookie", "malachi_token=#{token}"}, {"Sec-Fetch-Site", "cross-site"}]
      assert %{status: 403} = call("POST", "/logout", nil, body: %{}, headers: headers)
      assert %{status: 415} = call("POST", "/logout", token)
      assert %{status: 200} = call("GET", "/api/v1/me", token)
    end
  end

  describe "the probes and the exposition" do
    test "the probes need no credentials, and HEAD says what GET does" do
      assert %{status: 200, json: %{"status" => "ok"}} = call("GET", "/health")
      assert %{status: status, json: %{"status" => word}} = call("GET", "/ready")
      assert {status, word} in [{200, "ready"}, {503, "not_ready"}]

      for {path, status} <- [{"/health", 200}, {"/ready", status}] do
        {:ok, socket} = HttpClient.connect(Endpoint.port())
        assert {:ok, %{status: ^status, body: ""}} = HttpClient.request(socket, "HEAD", path)
      end
    end

    test "/ready asks the broker once a second at most, and says no while nobody can answer" do
      Sampler.clear()
      Application.put_env(:malachi, :console_sample_ms, 600_000)
      on_exit(fn -> Application.delete_env(:malachi, :console_sample_ms) end)
      ready = Probes.ready?()

      # within the second it answers without the broker's loop, and past it, whatever the sampling interval, asks again
      :ok = :sys.suspend(Malachi.LogBroker)

      try do
        assert Probes.ready?() == ready
        Process.sleep(1_050)
        refute Probes.ready?()
      after
        :sys.resume(Malachi.LogBroker)
      end

      Sampler.clear()
      assert Probes.ready?() == ready
      :ok = Supervisor.terminate_child(Malachi.Supervisor, Sampler)

      try do
        refute Probes.ready?()
      after
        {:ok, _pid} = Supervisor.restart_child(Malachi.Supervisor, Sampler)
      end
    end

    test "/metrics is JSON, or the Prometheus text for a scraper" do
      token = AccessHelper.account!("root_metrics", [], :viewer)
      assert %{status: 200, json: %{"system" => %{}, "topics" => topics}} = call("GET", "/metrics", token)
      assert is_list(topics)

      # a topic just created: one active root range and no segments, there and in its own detail
      name = "root_topic_#{System.unique_integer([:positive])}"
      {:ok, _root} = Malachi.BrokerServer.create_topic(Malachi.LogBroker, name, 8)
      %{json: %{"topics" => topics}} = call("GET", "/metrics", token)

      assert %{"state" => "active", "range_count" => 1, "segment_count" => 0} =
               Enum.find(topics, &(&1["name"] == name))

      assert %{status: 200, json: %{"name" => ^name, "ranges" => [%{"state" => "active", "segments" => []}]}} =
               call("GET", "/topic?name=#{name}", token)

      scrape = call("GET", "/metrics", token, headers: [{"Accept", "text/plain"}])
      assert scrape.status == 200
      assert header(scrape, "content-type") =~ "text/plain"
      assert scrape.body =~ "# TYPE malachi_up gauge"
      assert scrape.body =~ ~s(malachi_topic_ranges{topic="#{name}"} 1)
    end

    test "/topic is 404 for a topic that does not exist or is not named, and /rate_limits lists the limits" do
      token = AccessHelper.account!("root_topic", [], :viewer)
      assert %{status: 404} = call("GET", "/topic?name=root_absent", token)
      assert %{status: 404} = call("GET", "/topic", token)

      assert %{status: 200, json: %{"config" => %{"dashboard_auth" => %{}, "dashboard_api" => %{}}}} =
               call("GET", "/rate_limits", token)
    end
  end

  describe "users and ACLs" do
    setup do
      %{admin: AccessHelper.account!("root_admin", [], :admin)}
    end

    test "an admin creates, lists, changes and deletes a user", %{admin: admin} do
      name = "root team/#{System.unique_integer([:positive])}"
      on_exit(fn -> Auth.remove_user(name) end)
      path = "/users/" <> URI.encode(name, &URI.char_unreserved?/1)

      assert %{status: 201} = call("POST", "/users", admin, body: %{username: name, password: "Old-Pass-111"})
      assert %{status: 409} = call("POST", "/users", admin, body: %{username: name, password: "Old-Pass-111"})
      assert %{status: 200, json: %{"users" => users}} = call("GET", "/users", admin)
      assert %{"permissions" => ["produce", "consume"], "role" => nil} = Enum.find(users, &(&1["username"] == name))

      assert %{status: 200} = call("PUT", path <> "/password", admin, body: %{password: "New-Pass-222"})
      assert {:ok, _token} = Auth.authenticate(name, "New-Pass-222", {127, 0, 0, 1})
      assert %{status: 200} = call("PUT", path <> "/role", admin, body: %{role: "viewer"})
      assert {:ok, %{role: :viewer}} = UserStore.get_principal(name)

      grant = %{operation: "produce", pattern: "t.*"}
      assert %{status: 201} = call("POST", path <> "/acls", admin, body: grant)

      assert %{json: %{"acls" => [%{"operation" => "produce", "resource" => "t.*"}]}} =
               call("GET", path <> "/acls", admin)

      assert %{status: 200} = call("DELETE", path <> "/acls", admin, body: grant)
      assert AclStore.list_grants(name) == []

      assert %{status: 200} = call("DELETE", path, admin, headers: [{"Content-Type", "application/json"}])
      assert {:error, :user_not_found} = UserStore.get_user(name)
    end

    test "accounts and grants that cannot be read are a 503, never an empty list" do
      for {store, read} <- [
            {Malachi.LogUsers, fn -> Users.list() end},
            {Malachi.LogAcls, fn -> Users.list_acls("root_admin") end}
          ] do
        :ok = :sys.suspend({store, node()})

        try do
          assert {:error, reason} = read.()
          assert {503, "errors.http.unavailable", %{}} = Problem.from_error(reason)
        after
          :sys.resume({store, node()})
        end
      end
    end

    test "a user stored under a name that is not text can still be deleted by it", %{admin: admin} do
      name = <<0xFF>> <> "root_#{System.unique_integer([:positive])}"
      on_exit(fn -> Auth.remove_user(name) end)
      :ok = UserStore.insert_user(name, "hash", [:consume])
      path = "/users/%FF" <> binary_part(name, 1, byte_size(name) - 1)
      assert %{status: 200} = call("DELETE", path, admin, headers: [{"Content-Type", "application/json"}])
      assert {:error, :user_not_found} = UserStore.get_user(name)
    end

    test "malformed writes are 400 with the reason", %{admin: admin} do
      for {method, path, body, type} <- [
            {"POST", "/users", %{username: "u"}, "errors.http.invalid_request"},
            {"POST", "/users", %{username: "u", password: "p", permissions: ["root"]},
             "errors.users.invalid_permissions"},
            {"POST", "/users", %{username: "u", password: "p", role: "root"}, "errors.users.invalid_role"},
            {"PUT", "/users/u/role", %{role: "root"}, "errors.users.invalid_role"},
            {"PUT", "/users/u/role", %{}, "errors.http.invalid_request"},
            {"PUT", "/users/u/password", %{password: 1}, "errors.http.invalid_request"},
            {"POST", "/users/u/acls", %{operation: "root", pattern: "t"}, "errors.acls.invalid_operation"},
            {"DELETE", "/users/u/acls", %{pattern: "t"}, "errors.http.invalid_request"},
            {"PUT", "/users/%zz/role", %{role: nil}, "errors.http.invalid_request"}
          ] do
        assert %{status: 400, json: %{"type" => ^type}} = call(method, path, admin, body: body), "#{method} #{path}"
      end
    end

    test "a write from another site or not sent as JSON is refused and changes nothing", %{admin: admin} do
      AccessHelper.account!("root_target", [], nil)
      cookie = {"Cookie", "malachi_token=#{admin}"}

      assert %{status: 403, json: %{"type" => "errors.auth.csrf_rejected"}} =
               call("PUT", "/users/root_target/role", nil,
                 body: %{role: "admin"},
                 headers: [cookie, {"Sec-Fetch-Site", "same-site"}]
               )

      assert %{status: 415} = call("DELETE", "/users/root_target", nil, headers: [cookie])
      assert {:ok, %{role: nil}} = UserStore.get_principal("root_target")
    end

    test "with authentication off, a write must address the node by localhost or an IP" do
      AccessHelper.account!("root_rebound", [], nil)
      Application.put_env(:malachi, :dashboard_auth_enabled, false)
      role = %{role: "viewer"}

      assert %{status: 403, json: %{"type" => "errors.auth.host_rejected"}} =
               call("PUT", "/users/root_rebound/role", nil, body: role, headers: [{"Host", "evil.example"}])

      assert %{status: 200} = call("PUT", "/users/root_rebound/role", nil, body: role)
    end
  end

  test "the policies are listed, and a topic that does not exist has none" do
    token = AccessHelper.account!("root_policies", [], :viewer)
    assert %{status: 200, json: %{"s" => "ok", "policies" => policies}} = call("GET", "/policies", token)
    assert is_list(policies)
    assert %{status: 404} = call("GET", "/topics/root_absent/policy", token)
    assert %{status: 400} = call("GET", "/topics/%FF/policy", token)
  end

  test "no route here is a page of the console: those fall through to the application" do
    paths = for {"GET", pattern, _level} <- Root.routes(), do: pattern
    for page <- [[], ["login"], ["topics"], ["access"]], do: refute(page in paths)
  end

  test "HEAD is answered on the reads and refused on the stream and the records" do
    token = AccessHelper.account!("root_head", [:consume], :editor)
    auth = [{"Authorization", "Bearer #{token}"}]

    for {path, status} <- [
          {"/api/v1/topics", 200},
          {"/policies", 200},
          {"/api/v1/stream", 405},
          {"/api/v1/records?topic=t", 405}
        ] do
      {:ok, socket} = HttpClient.connect(Endpoint.port())
      assert {:ok, %{status: ^status, body: ""}} = HttpClient.request(socket, "HEAD", path, auth)
    end
  end
end
