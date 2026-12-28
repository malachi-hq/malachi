defmodule Malachi.DashboardContentLengthTest do
  use ExUnit.Case, async: false

  alias Malachi.Test.DashboardHelper

  # Every response is read by its framing (DashboardHelper.recv_framed/2), on a connection the request asks to
  # be closed after it: exactly Content-Length bytes of body, and then nothing. A byte after the declared body
  # would be read as the start of the next response on a connection kept alive, so each route that answers with
  # a body has its own row here. Two responses are framed otherwise and have tests of their own: the event
  # stream, in chunks, and the preflight 204, which has no body and must not declare a Content-Length.

  @admin "content_length_admin"
  @password "content_length_pass_123"

  setup do
    Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)
    _ = Malachi.Auth.remove_user(@admin)
    :ok = Malachi.Auth.add_user(@admin, @password, [:admin])
    {:ok, token} = Malachi.Auth.authenticate(@admin, @password, {127, 0, 0, 1})

    # The cookie rows below expect no Secure attribute. config/runtime.exs reads the policy from
    # MALACHI_DASHBOARD_SECURE_COOKIE even under test, so it is pinned here rather than inherited from the
    # shell that runs the suite.
    secure_cookie = Application.get_env(:malachi, :dashboard_secure_cookie)
    Application.put_env(:malachi, :dashboard_secure_cookie, false)

    on_exit(fn ->
      Application.put_env(:malachi, :dashboard_secure_cookie, secure_cookie)
      _ = Malachi.Auth.remove_user(@admin)
      Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)
    end)

    {:ok, token: token}
  end

  @json %{"content-type" => "application/json"}
  @json_no_store Map.put(@json, "cache-control", "no-store")
  @problem %{"content-type" => "application/problem+json", "cache-control" => "no-store"}
  @problem_401 Map.put(@problem, "www-authenticate", ~s(Bearer realm="Malachi"))

  # {label, method, path, credentials, extra request headers, request body, expected status, expected
  # response headers}. A header value is matched exactly, {:wraps, prefix, suffix} matches its start and end
  # around a value that changes per request (the session token), and :integer asks for a non-negative integer.
  # The cookies expect the Secure policy off, which setup pins.
  @framed [
    {"login token", :GET, "/csrf", :none, %{}, nil, 200, @json_no_store},
    {"browser login", :POST, "/login", :login_form, %{}, :valid_login, 200,
     Map.put(@json_no_store, "set-cookie", {:wraps, "malachi_token=", "; HttpOnly; Path=/; SameSite=Strict"})},
    {"script login", :POST, "/token", :none, %{}, :valid_login, 200, @json_no_store},
    {"wrong password", :POST, "/login", :login_form, %{}, :wrong_login, 401, @problem_401},
    {"no login token", :POST, "/login", :none, %{}, :valid_login, 403, @problem},
    {"login not sent as JSON", :POST, "/token", :none, %{"Content-Type" => "text/plain"}, :valid_login, 415, @problem},
    {"invalid token", :GET, "/metrics", :bogus_bearer, %{}, nil, 401, @problem_401},
    {"no credentials", :GET, "/metrics", :none, %{}, nil, 401, @problem_401},
    {"metrics", :GET, "/metrics", :cookie, %{}, nil, 200, @json_no_store},
    {"exposition", :GET, "/metrics", :cookie, %{"Accept" => "text/plain"}, nil, 200,
     %{"content-type" => Malachi.Metrics.Prometheus.content_type(), "cache-control" => "no-store"}},
    {"liveness", :GET, "/health", :none, %{}, nil, 200, @json_no_store},
    {"readiness", :GET, "/ready", :none, %{}, nil, 200, @json_no_store},
    {"rate limits", :GET, "/rate_limits", :cookie, %{}, nil, 200, @json_no_store},
    {"users", :GET, "/users", :cookie, %{}, nil, 200, @json_no_store},
    {"unknown API path", :GET, "/api/v1/no-such-route", :cookie, %{}, nil, 404, @problem},
    {"no bundle", :GET, "/", :none, %{}, nil, 503,
     %{"content-type" => "text/plain; charset=utf-8", "cache-control" => "no-store"}}
  ]

  for {label, method, path, credentials, headers, body, status, expected_headers} <- @framed do
    test "#{method} #{path} (#{label}) sends exactly the Content-Length it declares", %{token: token} do
      response =
        request(
          unquote(method),
          unquote(path),
          unquote(credentials),
          unquote(Macro.escape(headers)),
          unquote(body),
          token
        )

      assert_framed(response, unquote(status))
      assert_headers(response, unquote(Macro.escape(expected_headers)))
    end
  end

  test "the event stream declares no Content-Length, since it is sent in chunks", %{token: token} do
    {:ok, socket} = DashboardHelper.connect()
    :ok = DashboardHelper.send_request(socket, :GET, "/api/v1/stream", headers: %{"Cookie" => "malachi_token=#{token}"})
    {:ok, response} = DashboardHelper.recv_framed(socket)
    :gen_tcp.close(socket)

    assert response.status == 200
    refute List.keymember?(response.headers, "content-length", 0)
  end

  test "OPTIONS /metrics (CORS preflight) is a 204 with no Content-Length and nothing after the head" do
    {:ok, socket} = DashboardHelper.connect()

    :ok =
      DashboardHelper.send_request(socket, :OPTIONS, "/metrics", headers: %{"Origin" => "https://app.example"})

    {:ok, response} = DashboardHelper.recv_bodyless(socket)
    :gen_tcp.close(socket)

    assert response.status == 204
    refute List.keymember?(response.headers, "content-length", 0)
    assert response.trailing == ""
  end

  @tag :slow
  test "a 429 sends exactly the Content-Length it declares, as does every 401 before it" do
    limit = Application.get_env(:malachi, :dashboard_auth_rate_limit, 10)

    rate_limited =
      Enum.find_value(1..(limit * 2), fn _attempt ->
        response = request(:GET, "/metrics", :bogus_bearer, %{}, nil, nil)
        assert_framed(response, response.status)
        if response.status == 429, do: response
      end)

    assert rate_limited, "expected the dashboard auth rate limit to trip within #{limit * 2} requests"
    assert_headers(rate_limited, Map.put(@problem, "retry-after", :integer))
  end

  # :login_form asks for the form's token first, as a browser does, and sends it in the body and its cookie
  # back, which is what POST /login asks of a browser (Malachi.HTTP.LoginGuard).
  defp request(method, path, :login_form, headers, body, _token) do
    form = DashboardHelper.login_form()
    body = body |> request_body() |> Jason.decode!() |> Map.put("csrf_token", form.token) |> Jason.encode!()
    send_and_read(method, path, Map.put(headers, "Cookie", form.cookie), body)
  end

  defp request(method, path, credentials, headers, body, token),
    do: send_and_read(method, path, Map.merge(credential_headers(credentials, token), headers), request_body(body))

  defp send_and_read(method, path, headers, body) do
    {:ok, socket} = DashboardHelper.connect()
    :ok = DashboardHelper.send_request(socket, method, path, headers: headers, body: body)

    {:ok, response} = DashboardHelper.recv_framed(socket)
    :gen_tcp.close(socket)
    response
  end

  defp credential_headers(:none, _token), do: %{}
  defp credential_headers(:cookie, token), do: %{"Cookie" => "malachi_token=#{token}"}
  defp credential_headers(:bogus_bearer, _token), do: %{"Authorization" => "Bearer bogus_token"}

  defp request_body(nil), do: nil
  defp request_body(:valid_login), do: Jason.encode!(%{"username" => @admin, "password" => @password})
  defp request_body(:wrong_login), do: Jason.encode!(%{"username" => @admin, "password" => "wrong"})

  defp assert_framed(response, expected_status) do
    assert response.status == expected_status

    lengths = for {"content-length", value} <- response.headers, do: value
    assert [_one] = lengths, "expected exactly one Content-Length header, got #{inspect(lengths)}"

    assert response.trailing == "",
           "#{byte_size(response.trailing)} byte(s) after the declared body: #{inspect(response.trailing)}"
  end

  defp assert_headers(response, expected) do
    for {name, expectation} <- expected do
      values = for {^name, value} <- response.headers, do: value
      assert [value] = values, "expected exactly one #{name} header, got #{inspect(values)}"
      assert header_matches?(value, expectation), "#{name}: #{inspect(value)} does not match #{inspect(expectation)}"
    end
  end

  defp header_matches?(value, :integer), do: match?({n, ""} when n >= 0, Integer.parse(value))

  defp header_matches?(value, {:wraps, prefix, suffix}) do
    byte_size(value) > byte_size(prefix) + byte_size(suffix) and String.starts_with?(value, prefix) and
      String.ends_with?(value, suffix)
  end

  defp header_matches?(value, exact), do: value == exact
end
