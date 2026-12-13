defmodule Malachi.DashboardLoginCsrfTest do
  use ExUnit.Case, async: false

  alias Malachi.Dashboard.SecurityHeaders
  alias Malachi.Test.DashboardHelper

  # Login CSRF: another site must not be able to make a browser log in to the dashboard. POST /login takes
  # only JSON, refuses a browser that says the request came from another site, and wants the token of the
  # login page in its body and in its cookie (Malachi.Dashboard.LoginGuard). Scripts log in on POST /token,
  # which answers with a Bearer token and sets no cookie. Every refusal here also checks that no session
  # cookie was set, which is the outcome the attack is after.

  @admin "csrf_admin"
  @password "csrf_pass_123"

  setup do
    Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)
    _ = Malachi.Auth.remove_user(@admin)
    :ok = Malachi.Auth.add_user(@admin, @password, [:admin])

    secure_cookie = Application.get_env(:malachi, :dashboard_secure_cookie)
    Application.put_env(:malachi, :dashboard_secure_cookie, false)

    on_exit(fn ->
      Application.put_env(:malachi, :dashboard_secure_cookie, secure_cookie)
      _ = Malachi.Auth.remove_user(@admin)
      Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)
    end)

    :ok
  end

  describe "POST /login refuses a login that did not come from the login page" do
    test "the cross-site form attack: a JSON body sent as text/plain" do
      # What a page on another site can send without a preflight: a text/plain form whose body parses as JSON.
      body = Jason.encode!(%{"username" => @admin, "password" => @password})
      response = post("/login", body, %{"Content-Type" => "text/plain"})

      assert_refused(response, 415, "errors.http.unsupported_media_type")
    end

    test "a JSON login with no token and no cookie" do
      response = post("/login", login_body(), %{})
      assert_refused(response, 403, "errors.auth.csrf_rejected")
    end

    test "the page's token without its cookie" do
      form = DashboardHelper.login_form()
      response = post("/login", login_body(form.token), %{})
      assert_refused(response, 403, "errors.auth.csrf_rejected")
    end

    test "the page's cookie without its token" do
      form = DashboardHelper.login_form()
      response = post("/login", login_body(), %{"Cookie" => form.cookie})
      assert_refused(response, 403, "errors.auth.csrf_rejected")
    end

    test "a token that does not match the cookie, same length or not" do
      form = DashboardHelper.login_form()
      other = DashboardHelper.login_form()

      for token <- [other.token, form.token <> "x", "", String.slice(form.token, 0, 10)] do
        response = post("/login", login_body(token), %{"Cookie" => form.cookie})
        assert_refused(response, 403, "errors.auth.csrf_rejected")
      end
    end

    test "a token that is not a string" do
      form = DashboardHelper.login_form()
      body = Jason.encode!(%{"username" => @admin, "password" => @password, "csrf_token" => 123})
      response = post("/login", body, %{"Cookie" => form.cookie})
      assert_refused(response, 403, "errors.auth.csrf_rejected")
    end

    for site <- ["cross-site", "same-site", "Cross-Site"] do
      test "a browser that says the request came from #{site}, even with a valid token" do
        form = DashboardHelper.login_form()

        response =
          post("/login", login_body(form.token), %{"Cookie" => form.cookie, "Sec-Fetch-Site" => unquote(site)})

        assert_refused(response, 403, "errors.auth.csrf_rejected")
      end
    end

    test "a refused login spends none of the login rate limit" do
      limit = Application.get_env(:malachi, :dashboard_auth_rate_limit, 10)

      for _attempt <- 1..(limit * 2) do
        assert_refused(post("/login", login_body(), %{}), 403, "errors.auth.csrf_rejected")
      end

      {:ok, response} = DashboardHelper.browser_login(@admin, @password)
      assert response =~ "200 OK"
    end
  end

  describe "POST /login from the login page" do
    for site <- ["same-origin", "none"] do
      test "logs in with the page's token and cookie when the browser says #{site}" do
        {:ok, response} =
          DashboardHelper.browser_login(@admin, @password, headers: %{"Sec-Fetch-Site" => unquote(site)})

        assert response =~ "200 OK"
        assert response =~ "Set-Cookie: malachi_token="
      end
    end

    test "every login page carries a token of its own, in the form and in the cookie" do
      forms = for _page <- 1..3, do: DashboardHelper.login_form()

      assert forms |> Enum.map(& &1.token) |> Enum.uniq() |> length() == 3

      for form <- forms do
        assert byte_size(form.token) == 43
        assert form.cookie == "malachi_csrf=#{form.token}"
      end
    end

    test "the cookie is HttpOnly and SameSite=Strict, and __Host- and Secure when cookies are Secure" do
      assert set_cookie_of_login_page() =~ ~r/\Amalachi_csrf=[A-Za-z0-9_-]{43}; HttpOnly; Path=\/; SameSite=Strict\z/

      Application.put_env(:malachi, :dashboard_secure_cookie, true)
      cookie = set_cookie_of_login_page()
      assert cookie =~ ~r/\A__Host-malachi_csrf=[A-Za-z0-9_-]{43}; HttpOnly; Path=\/; SameSite=Strict; Secure\z/
    end

    test "with Secure cookies, a cookie without the __Host- prefix is not accepted" do
      Application.put_env(:malachi, :dashboard_secure_cookie, true)
      form = DashboardHelper.login_form()
      [_name, value] = String.split(form.cookie, "=", parts: 2)

      response = post("/login", login_body(form.token), %{"Cookie" => "malachi_csrf=#{value}"})
      assert_refused(response, 403, "errors.auth.csrf_rejected")

      response = post("/login", login_body(form.token), %{"Cookie" => form.cookie})
      assert response.status == 200
    end
  end

  describe "POST /token, the scripts' login" do
    test "returns a Bearer token that works, and sets no cookie" do
      response = post("/token", login_body(), %{})

      assert response.status == 200
      assert header_values(response, "set-cookie") == []
      assert %{"s" => "ok", "token" => token} = Jason.decode!(response.body)
      assert {:ok, _session} = Malachi.Auth.validate_token(token, {127, 0, 0, 1})
    end

    test "takes only JSON" do
      for type <- ["text/plain", "application/x-www-form-urlencoded", "application/jsonx", ""] do
        response = post("/token", login_body(), %{"Content-Type" => type})
        assert_refused(response, 415, "errors.http.unsupported_media_type")
      end
    end

    test "answers wrong credentials with 401 and no cookie" do
      body = Jason.encode!(%{"username" => @admin, "password" => "wrong"})
      assert_refused(post("/token", body, %{}), 401, "errors.auth.invalid_credentials")
    end

    test "a password that is not text is a wrong one, whether the username exists or not" do
      for username <- [@admin, "absent_#{System.unique_integer([:positive])}"], password <- [nil, 42, ["p"]] do
        body = Jason.encode!(%{"username" => username, "password" => password})
        assert_refused(post("/token", body, %{}), 401, "errors.auth.invalid_credentials")
      end
    end

    test "is public, so a script needs nothing but the credentials" do
      assert Malachi.Console.Access.required_role("POST", "/token") == :public
    end
  end

  test "the login page's policy forbids framing, foreign form targets, <base> and plugins" do
    csp = SecurityHeaders.default_csp()

    for directive <- ["frame-ancestors 'none'", "form-action 'self'", "base-uri 'none'", "object-src 'none'"] do
      assert csp =~ directive
    end
  end

  defp login_body(token \\ nil) do
    base = %{"username" => @admin, "password" => @password}
    Jason.encode!(if token, do: Map.put(base, "csrf_token", token), else: base)
  end

  defp post(path, body, headers) do
    {:ok, socket} = DashboardHelper.connect()
    :ok = DashboardHelper.send_request(socket, :POST, path, headers: headers, body: body)
    {:ok, response} = DashboardHelper.recv_framed(socket)
    :gen_tcp.close(socket)
    response
  end

  defp assert_refused(response, status, type) do
    assert response.status == status
    assert Jason.decode!(response.body)["type"] == type
    assert header_values(response, "set-cookie") == []
  end

  defp set_cookie_of_login_page do
    {:ok, socket} = DashboardHelper.connect()
    :ok = DashboardHelper.send_request(socket, :GET, "/login")
    {:ok, response} = DashboardHelper.recv_framed(socket)
    :gen_tcp.close(socket)
    [cookie] = header_values(response, "set-cookie")
    cookie
  end

  defp header_values(response, name), do: for({^name, value} <- response.headers, do: value)
end
