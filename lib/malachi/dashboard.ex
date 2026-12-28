defmodule Malachi.Dashboard do
  @moduledoc """
  The built-in HTTP dashboard: a `GenServer` that listens on a port and serves the operational UI and
  metrics endpoints over plain HTTP.

  It accepts connections on its listen socket and handles each request in a spawned process, wrapping
  the routed handlers with authentication (`Malachi.Auth`), per-IP rate limiting
  (`Malachi.RateLimiter`), security headers (`Malachi.HTTP.SecurityHeaders`), and audit logging
  (`Malachi.AuditLog`).
  """
  use GenServer
  require Logger
  alias Malachi.Auth
  alias Malachi.Console.Access
  alias Malachi.Console.Exposition
  alias Malachi.Console.Login
  alias Malachi.Console.PoliciesView
  alias Malachi.Console.Probes
  alias Malachi.Console.StreamAccess
  alias Malachi.Console.Users
  alias Malachi.Dashboard.Assets
  alias Malachi.HTTP.Limits
  alias Malachi.HTTP.LoginGuard
  alias Malachi.HTTP.Problem
  alias Malachi.HTTP.SecurityHeaders
  alias Malachi.HTTP.SessionCookie
  alias Malachi.I18n
  alias Malachi.IPAddress
  alias Malachi.Metrics
  alias Malachi.Metrics.Prometheus
  alias Plug.Conn.Status

  @doc """
  Starts the dashboard HTTP server listening on `port`, registered under the module name.
  `{port, name: name}` registers it under `name` instead, which is how a test runs one beside the
  application's. Port 0 asks the operating system for a free port; `port/1` answers which.
  """
  @spec start_link(:inet.port_number() | {:inet.port_number(), keyword()}) :: GenServer.on_start()
  def start_link({port, opts}) do
    name = Keyword.get(opts, :name, __MODULE__)
    GenServer.start_link(__MODULE__, {port, name}, name: name)
  end

  def start_link(port), do: start_link({port, []})

  @doc """
  The port the dashboard registered as `name` bound, which differs from the configured one when that was
  0. After the dashboard stops this is still the last port it bound; nil if it never started. Read from
  `:persistent_term` rather than asked of the server, which spends its life blocked in `accept`.
  """
  @spec port(atom()) :: :inet.port_number() | nil
  def port(name \\ __MODULE__), do: :persistent_term.get({__MODULE__, name}, nil)

  @impl true
  def init({port, name}) do
    limits = Limits.headers()

    # packet_size bounds every line the :http decoder returns, the request line included, before it reaches
    # this process. The bound is exact only while the driver's buffer is larger than it; with a buffer at or
    # below packet_size the cut-off drifts by a byte or so, hence the buffer is pinned one byte above. A line
    # past it makes the driver close the connection itself ({:error, :emsgsize}), so it gets no 431.
    opts = [
      :binary,
      packet: :http,
      packet_size: limits.line,
      buffer: limits.line + 1,
      active: false,
      reuseaddr: true
    ]

    case :gen_tcp.listen(port, opts) do
      {:ok, socket} ->
        {:ok, port} = :inet.port(socket)
        :persistent_term.put({__MODULE__, name}, port)
        Logger.info(I18n.t(:dashboard_started, port: port))
        # Stating the cookie policy at boot is part of the fix rather than decoration: the failure it
        # guards against is a login that cannot work, which is hard to read from the outside (the browser
        # drops a Secure cookie served over plain HTTP, the login page's CSRF cookie with it, and every
        # login is refused as if the page had expired).
        # The two states need different advice, not one sentence with a boolean in it, so they are two
        # messages: one names the variable to set, the other names the assumption being made.
        Logger.info(
          if SessionCookie.secure?(),
            do: I18n.t(:dashboard_cookie_secure),
            else: I18n.t(:dashboard_cookie_plain)
        )

        warn_on_weak_csp()

        send(self(), :accept)
        {:ok, %{socket: socket, port: port, limits: limits}}

      {:error, reason} ->
        {:stop, reason}
    end
  end

  @impl true
  def handle_info(:accept, %{socket: socket, limits: limits} = state) do
    case :gen_tcp.accept(socket) do
      {:ok, client} ->
        hand_off(client, limits)
        send(self(), :accept)
        {:noreply, state}

      {:error, _} ->
        send(self(), :accept)
        {:noreply, state}
    end
  end

  # The accepted socket belongs to this process until it is handed over: a handler that ended without
  # closing it (an exit on an error path) left it open, owned here, for as long as the dashboard lived.
  # The handler takes it before it reads a byte, so a socket goes with the process that holds it. The
  # socket is passive, so one the client already closed is handed over all the same, and the handler finds
  # the close on its first read. Only a port already gone cannot be handed over (`einval`), which no path
  # here produces; should it happen, the handler is stopped and the socket closed rather than the
  # dashboard taken down.
  defp hand_off(client, limits) do
    handler = spawn(fn -> receive(do: (:go -> handle_http(client, limits))) end)

    case :gen_tcp.controlling_process(client, handler) do
      :ok ->
        send(handler, :go)

      {:error, _closed} ->
        Process.exit(handler, :kill)
        :gen_tcp.close(client)
    end
  end

  defp handle_http(socket, limits) do
    # The client address is canonicalized here, at the edge, so everything downstream (the auth rate
    # limiter, Auth.authenticate/4, Auth.validate_token/3 and every audit event) sees the same binary
    # form the TCP acceptor produces. Reading it through IPAddress.from_socket/2 also drops a hard
    # match that raised a MatchError whenever a client closed the socket between the accept and here.
    client_ip = IPAddress.from_socket(socket, :gen_tcp)
    deadline = System.monotonic_time(:millisecond) + Limits.recv_timeout_ms()

    with {:ok, {:http_request, method, target, _version}} <- :gen_tcp.recv(socket, 0, remaining(deadline)),
         {:ok, path} <- request_path(target) do
      case parse_headers(socket, limits, deadline, {%{}, 0, 0}) do
        {:ok, headers} ->
          handle_route_with_auth(socket, %{method: method, path: path}, headers, client_ip)

        {:error, :too_large} ->
          send_problem(socket, :header_fields_too_large, "/")

        {:error, :closed} ->
          :gen_tcp.close(socket)
      end
    else
      _ -> :gen_tcp.close(socket)
    end
  end

  defp request_path({:abs_path, path}), do: {:ok, to_string(path)}
  defp request_path(:*), do: {:ok, "*"}
  defp request_path(_other), do: :error

  defp remaining(deadline), do: max(deadline - System.monotonic_time(:millisecond), 0)

  # Reads header lines until the blank line, counting lines (a repeated name counts each time) and the bytes
  # of names and values against `limits`. Past either limit the request is refused rather than routed with
  # the headers read so far. A read that times out against the deadline, a line longer than the socket
  # allows (the driver has already closed the connection) or a closed socket ends the request unanswered.
  defp parse_headers(socket, limits, deadline, {headers_map, count, bytes}) do
    case :gen_tcp.recv(socket, 0, remaining(deadline)) do
      {:ok, :http_eoh} ->
        {:ok, headers_map}

      {:ok, {:http_header, _, header_name, _, value}} ->
        # The decoder returns a well-known header name as an atom (`:Cookie`, `:"User-Agent"`, and note the
        # hyphen: there is no `:Content_Type` form) and anything outside its table, such as `Origin`, as a
        # binary or charlist. Normalizing every shape to a lowercase string gives one key format to look up.
        key =
          case header_name do
            atom when is_atom(atom) -> atom |> to_string() |> String.downcase()
            string when is_binary(string) -> String.downcase(string)
            charlist when is_list(charlist) -> charlist |> to_string() |> String.downcase()
          end

        value = value |> to_string() |> trim_trailing_ows()
        count = count + 1
        bytes = bytes + byte_size(key) + byte_size(value)

        if count > limits.count or bytes > limits.total do
          {:error, :too_large}
        else
          parse_headers(socket, limits, deadline, {Map.put(headers_map, key, value), count, bytes})
        end

      {:ok, {:http_error, _}} ->
        {:ok, headers_map}

      {:error, _} ->
        {:error, :closed}
    end
  end

  # RFC 9110 section 5.5: whitespace (space or tab) after a field value is not part of it. The decoder
  # drops it before the value but keeps it after, so it is dropped here, before the value is counted or
  # stored. Bandit does the same since 1.14.1, so the console and the dashboard count the same bytes and
  # refuse the same requests (the transport contract pins it).
  defp trim_trailing_ows(value) do
    size = byte_size(value)

    if size > 0 and :binary.at(value, size - 1) in [?\s, ?\t] do
      trim_trailing_ows(binary_part(value, 0, size - 1))
    else
      value
    end
  end

  defp handle_route_with_auth(socket, request, headers, client_ip) do
    # Split the query string off the path (e.g. /topic?name=x → path "/topic", query "name=x"), so routes
    # match on the bare path and a handler can still read its query.
    {path, query} =
      case String.split(request.path, "?", parts: 2) do
        [path, query] -> {path, query}
        [path] -> {path, ""}
      end

    request = request |> Map.put(:path, path) |> Map.put(:query, query)

    # What the route requires, and whether this request has it, is decided by Malachi.Console.Access, the
    # module both HTTP endpoints call. It also writes the audit events and counters of the decision.
    case Access.required_role(request.method, path) do
      :public -> handle_route(socket, request, headers, client_ip, nil)
      required -> admit_and_route(socket, request, headers, client_ip, required)
    end
  end

  defp admit_and_route(socket, request, headers, client_ip, required) do
    %{path: path} = request
    origin = extract_origin(headers)
    token = Access.token(Map.get(headers, "authorization"), Map.get(headers, "cookie"))
    access = %{ip: client_ip, user_agent: extract_user_agent(headers), method: request.method, path: path}

    case Access.admit(token, required, access) do
      {:ok, subject} ->
        handle_route(socket, request, headers, client_ip, subject)

      {:error, :authentication_required} ->
        # For HTML page routes, redirect to login page instead of returning a 401
        if html_route?(path, origin),
          do: send_redirect_to_login(socket),
          else: send_problem(socket, :authentication_required, path, origin)

      {:error, :api_rate_limit_exceeded, retry_after_ms, _digest, _username} ->
        send_problem(socket, {:rate_limited, retry_after_ms}, path, origin)

      {:error, :rate_limit_exceeded, retry_after_ms} ->
        send_problem(socket, {:rate_limited, retry_after_ms}, path, origin)

      {:error, reason} ->
        send_auth_failure(socket, reason, path, origin)
    end
  end

  defp send_auth_failure(socket, reason, path, request_origin) do
    if stale_session?(reason) and html_route?(path, request_origin) do
      # The browser keeps replaying the very cookie that fails, so a bare refusal on a page route strands the
      # user there with no way back to the login form. This happens to legitimate users: IP binding is on by
      # default and a changed address (mobile, a rotating NAT) reads as a hijack, as does a browser updating
      # its User-Agent when UA binding is enabled. Clear the cookie and send them to log in again, exactly as
      # logout does.
      send_clearing_redirect(socket)
    else
      send_problem(socket, reason, path, request_origin)
    end
  end

  # A session that no longer validates, as opposed to a valid session that simply lacks a role.
  defp stale_session?(reason), do: reason in [:session_expired, :session_hijack_attempt, :invalid_session]

  # Redirecting to the HTML login page only helps a browser navigating to a page. The two page routes are
  # GET, and a browser omits Origin on a same-origin GET navigation or EventSource, so "no Origin" is a
  # sound proxy for "this navigation can follow the redirect" while these routes stay GET-only. A request
  # that does carry an Origin is a cross-origin fetch or EventSource, which cannot follow a redirect into an
  # HTML page: answer those with the 401 problem instead, so the caller sees why it failed rather than an
  # opaque error. This makes the failure legible, not the flow possible: a cross-origin session is not
  # supported at all, since the cookie is SameSite=Strict and no Access-Control-Allow-Credentials is sent.
  # Cross-origin /metrics works with a Bearer token.
  defp html_route?(path, request_origin), do: is_nil(request_origin) and path in ["/", "/stream"]

  # The User-Agent is compared against the one captured at login only when session_ua_binding is enabled
  # (opt-in). Missing header -> "", which still binds consistently (login and validation both see "").
  defp extract_user_agent(headers), do: Map.get(headers, "user-agent", "")

  # nil (no Origin header) is not a cross-origin request, so it never matches a whitelist entry.
  defp extract_origin(headers), do: Map.get(headers, "origin")

  # The two redirects to the login form. Both carry the usual security headers (CSP, HSTS, frame and
  # sniffing guards): the synthetic /login path passed to add_security_headers keeps CORS out, since these
  # only ever answer a same-origin navigation. The plain one is for an unauthenticated browser; the cookie
  # clearing one is for logout and for the stale-session path (where it stands in for the 403 that route
  # used to return), so an unusable token is expired rather than replayed.
  defp send_redirect_to_login(socket) do
    send_login_redirect(
      socket,
      "HTTP/1.1 302 Found\r\nLocation: /login\r\nCache-Control: no-store\r\nContent-Length: 0\r\n\r\n"
    )
  end

  defp send_clearing_redirect(socket) do
    send_login_redirect(socket, redirect_clearing_cookie())
  end

  defp send_login_redirect(socket, base_response) do
    :gen_tcp.send(socket, SecurityHeaders.add_security_headers(base_response, "/login"))
    :gen_tcp.close(socket)
  end

  defp redirect_clearing_cookie do
    "HTTP/1.1 302 Found\r\nLocation: /login\r\nSet-Cookie: #{SessionCookie.clear()}\r\nCache-Control: no-store\r\nContent-Length: 0\r\n\r\n"
  end

  # The browser gets the session only as the HttpOnly cookie: no script on the page ever holds it. A script
  # gets it only in the body, and no cookie, so a forged /token request leaves nothing in the browser.
  defp send_login_success(socket, token, headers, :browser) do
    SessionCookie.warn_on_proto_mismatch(headers)

    headers = [
      {"Content-Type", "application/json"},
      {"Set-Cookie", SessionCookie.set(token)}
    ]

    send_response(socket, "200 OK", headers, Jason.encode!(%{"s" => "ok"}), "/login")
  end

  defp send_login_success(socket, token, _headers, :token) do
    body = Jason.encode!(%{"s" => "ok", "token" => token})
    send_response(socket, "200 OK", [{"Content-Type", "application/json"}], body, "/token")
  end

  # Every error leaves as an application/problem+json body built by Malachi.HTTP.Problem, the shape the
  # console shares. The request path and Origin go along so a cross-origin caller can actually read the
  # failure: without the CORS headers the browser turns a 401/403/429 on /metrics or /stream into an opaque
  # network error. Callers off a CORS route (login, user management) keep the synthetic defaults.
  defp send_problem(socket, error, path, request_origin \\ nil) do
    {status, headers, body} = Problem.for_error(error)
    send_response(socket, status_line(status), headers, body, path, request_origin)
  end

  defp status_line(status), do: "#{status} #{Status.reason_phrase(status)}"

  # The preflight carries the same security headers as every other dashboard response, on purpose: the rule
  # holds without an exception a reader has to discover, and a probe with OPTIONS sees what a GET sees. The
  # set adds about 530 bytes to a head that still fits in one TCP segment, on a connection that is closed
  # after this response anyway. Its CORS headers come from the same builder the real responses use (inside
  # add_security_headers/3), so it can never advertise a permission the actual request would not get. No
  # CORS headers back (CORS disabled, a non-CORS path, or an origin outside the whitelist) is a 204 the
  # browser reads as not allowed. A 204 carries no Content-Length (RFC 9110, section 8.6).
  defp serve_cors_preflight(socket, headers, path) do
    response =
      SecurityHeaders.add_security_headers("HTTP/1.1 204 No Content\r\n\r\n", path, extract_origin(headers))

    :gen_tcp.send(socket, response)
    :gen_tcp.close(socket)
  end

  # The default policy has no 'unsafe-inline' (#38). An operator may still loosen it through
  # MALACHI_DASHBOARD_CSP, and that is their call, but it reopens the dashboard to injected script, so it is
  # said once, at boot, where it is read.
  defp warn_on_weak_csp do
    case SecurityHeaders.csp_override() do
      nil ->
        :ok

      csp ->
        if SecurityHeaders.weak_csp?(csp), do: Logger.warning(I18n.t(:dashboard_csp_weak_override, csp: csp))
    end
  end

  # The browser's login (POST /login) and the scripts' one (POST /token) share the credential check and
  # differ in what they prove first and what they answer: the browser proves the request came from the
  # login page (Malachi.HTTP.LoginGuard) and gets only the HttpOnly session cookie; a script gets the
  # Bearer token in the body and no cookie, which is why it needs no proof that another site could forge.
  defp handle_login(socket, headers, client_ip, kind) do
    with :ok <- check_login_headers(headers, kind),
         {:ok, %{"username" => username, "password" => password} = body} <- read_json_body(socket, headers),
         :ok <- check_login_token(headers, body, kind) do
      case Login.authenticate(username, password, client_ip, extract_user_agent(headers)) do
        {:ok, token} -> send_login_success(socket, token, headers, kind)
        {:error, reason} -> send_problem(socket, reason, login_path(kind))
      end
    else
      {:error, :csrf_rejected} ->
        SessionCookie.warn_on_dropped_csrf_cookie(headers)
        Metrics.increment_dashboard_auth_blocked()
        send_problem(socket, :csrf_rejected, login_path(kind))

      {:error, :unsupported_media_type} ->
        Metrics.increment_dashboard_auth_blocked()
        send_problem(socket, :unsupported_media_type, login_path(kind))

      _malformed ->
        send_problem(socket, :invalid_request, login_path(kind))
    end
  end

  defp check_login_headers(headers, :browser), do: LoginGuard.check_headers(headers)

  defp check_login_headers(headers, :token),
    do: if(LoginGuard.json?(headers), do: :ok, else: {:error, :unsupported_media_type})

  defp check_login_token(headers, body, :browser), do: LoginGuard.check_token(headers, body, SessionCookie.secure?())
  defp check_login_token(_headers, _body, :token), do: :ok

  defp login_path(:browser), do: "/login"
  defp login_path(:token), do: "/token"

  # The asset routes, matched by exact path in handle_route/5; every other path goes on to the routes after them.
  @asset_paths Assets.paths()

  # The two HTML pages, the login form and the dashboard, are never cached. Each one names its assets by a
  # versioned URL (Assets.versioned_path/1), and only a request for this build's version is cached, so a
  # browser keeps no stale script after an upgrade, rolling ones included (Assets.cache_control/2).
  @html_headers [
    {"Content-Type", "text/html; charset=utf-8"},
    {"Cache-Control", "no-store, no-cache, must-revalidate"}
  ]

  # Every login page carries a fresh token, in its form and in a cookie (Malachi.HTTP.LoginGuard).
  defp serve_login_page(socket) do
    token = LoginGuard.new_token()
    headers = [{"Set-Cookie", LoginGuard.set_cookie(token, SessionCookie.secure?())} | @html_headers]
    send_response(socket, "200 OK", headers, login_page_html(token), "/login")
  end

  # --- users, ACLs and storage policies: `Malachi.Console.Users` and `Malachi.Console.PoliciesView` do the work
  # for both HTTP servers; what is here is this one's framing. ---

  defp handle_users(socket, method, rest, headers, subject) do
    path = rest |> String.split("/", trim: true) |> Enum.map(&URI.decode/1)

    cond do
      not users_route?(method, path) -> serve_404(socket)
      method == "GET" and path == [] -> respond(socket, Users.list(), "/users")
      method == "GET" -> respond(socket, Users.list_acls(hd(path)), "/users")
      true -> respond(socket, Users.write(method, path, body_or_nil(socket, headers), Access.actor(subject)), "/users")
    end
  end

  defp users_route?(method, path) do
    Enum.any?(Access.routes(), fn {route_method, pattern, _level} ->
      route_method == method and pattern != :any and Access.matches?(pattern, ["users" | path])
    end)
  end

  defp body_or_nil(socket, headers) do
    case read_json_body(socket, headers) do
      {:ok, body} -> body
      {:error, _malformed} -> nil
    end
  end

  defp handle_list_policies(socket) do
    with {:ok, policies} <- PoliciesView.list() do
      {:ok, 200, %{"s" => "ok", "policies" => policies}}
    end
    |> then(&respond(socket, &1, "/policies"))
  end

  defp handle_topic_policy(socket, topic) do
    with {:ok, policy} <- PoliciesView.topic(topic) do
      {:ok, 200, Map.put(policy, "s", "ok")}
    end
    |> then(&respond(socket, &1, "/policies"))
  end

  defp respond(socket, {:ok, status, body}, _route), do: send_json(socket, status_line(status), body)
  defp respond(socket, {:error, reason}, route), do: send_problem(socket, reason, route)

  # A single request body is capped at 1 MiB. The dashboard only ever receives small JSON payloads (login,
  # user, ACL), so anything larger is malformed or hostile and is not read.
  @max_body_bytes 1_048_576

  # Reads the request body (bounded by Content-Length) and JSON-decodes it: `{:ok, map}` or `{:error, _}`.
  defp read_json_body(socket, headers) do
    # Parse Content-Length defensively: String.to_integer/1 raises on any non-numeric or negative value,
    # which would kill the handler and leave the socket open. Treat a malformed length as no body.
    content_length =
      case Integer.parse(Map.get(headers, "content-length", "0")) do
        {n, ""} when n >= 0 -> n
        _ -> 0
      end

    body =
      if content_length > 0 and content_length <= @max_body_bytes do
        :inet.setopts(socket, packet: :raw)

        case :gen_tcp.recv(socket, content_length, 5000) do
          {:ok, data} -> data
          _ -> ""
        end
      else
        ""
      end

    Jason.decode(body)
  end

  defp send_json(socket, status, body_map) do
    send_response(socket, status, [{"Content-Type", "application/json"}], Jason.encode!(body_map), "/users")
  end

  # Apart from serve_sse/3, every response with a non-empty body is framed here, the dashboard assets and the
  # logo included, so the Content-Length a client reads is the size of exactly the bytes that follow the
  # blank line. Callers never pass Content-Length: this function owns it. serve_sse/3 sends a security-headed
  # head with no Content-Length and then an event stream that the closing connection ends.
  # serve_cors_preflight/3 has no body at all: its 204 head goes through add_security_headers/3 directly and
  # carries no Content-Length, which a 204 must not send.
  # The security headers go on the head alone, so the body is sent as built and never rewritten.
  defp send_response(socket, status, headers, body, route, request_origin \\ nil) do
    header_lines = Enum.map_join(headers, fn {name, value} -> "#{name}: #{value}\r\n" end)
    head = "HTTP/1.1 #{status}\r\n#{header_lines}Content-Length: #{byte_size(body)}\r\n\r\n"

    :gen_tcp.send(socket, [SecurityHeaders.add_security_headers(head, route, request_origin), body])
    :gen_tcp.close(socket)
  end

  defp handle_route(socket, %{method: :GET, path: "/"}, _headers, _client_ip, _session),
    do: serve_html(socket)

  defp handle_route(socket, %{method: :GET, path: "/login"}, _headers, _client_ip, _session),
    do: serve_login_page(socket)

  defp handle_route(socket, %{method: :POST, path: "/login"}, headers, client_ip, _session),
    do: handle_login(socket, headers, client_ip, :browser)

  defp handle_route(socket, %{method: :POST, path: "/token"}, headers, client_ip, _session),
    do: handle_login(socket, headers, client_ip, :token)

  defp handle_route(socket, %{method: :GET, path: "/health"}, _headers, _client_ip, _session),
    do: serve_health(socket)

  defp handle_route(socket, %{method: :GET, path: "/ready"}, _headers, _client_ip, _session),
    do: serve_ready(socket)

  # /metrics serves the Prometheus text exposition to a scraper (Accept: text/plain/openmetrics) and the
  # JSON dashboard payload otherwise: same auth (any authenticated user), one conventional path.
  defp handle_route(socket, %{method: :GET, path: "/metrics"}, headers, _client_ip, _session) do
    origin = extract_origin(headers)

    if Exposition.prometheus?(Map.get(headers, "accept")),
      do: serve_prometheus(socket, origin),
      else: serve_metrics(socket, origin)
  end

  defp handle_route(socket, %{method: :GET, path: "/topic"} = request, _headers, _client_ip, _session),
    do: serve_topic_detail(socket, request.query)

  defp handle_route(socket, %{method: :GET, path: "/stream"}, headers, client_ip, subject) do
    token = Access.token(Map.get(headers, "authorization"), Map.get(headers, "cookie"))
    origin = %{token: token, ip: client_ip, user_agent: extract_user_agent(headers)}
    access = StreamAccess.watch(subject, Access.required_role(:GET, "/stream"), origin)
    serve_sse(socket, extract_origin(headers), access)
  end

  defp handle_route(socket, %{method: :GET, path: "/rate_limits"}, _headers, _client_ip, _session),
    do: serve_rate_limits(socket)

  defp handle_route(socket, %{method: :GET, path: "/logout"}, headers, _client_ip, _session),
    do: serve_logout(socket, headers)

  defp handle_route(socket, %{method: :GET, path: "/logo.svg"}, _headers, _client_ip, _session),
    do: serve_logo(socket)

  defp handle_route(socket, %{method: :GET, path: path, query: query}, _headers, _client_ip, _session)
       when path in @asset_paths,
       do: serve_asset(socket, path, query)

  defp handle_route(socket, %{method: :OPTIONS, path: path}, headers, _client_ip, _session),
    do: serve_cors_preflight(socket, headers, path)

  # User and ACL management: gated to the console :admin role by the auth stage above.
  defp handle_route(socket, %{method: method, path: "/users" <> rest}, headers, _client_ip, session)
       when rest == "" or binary_part(rest, 0, 1) == "/",
       do: handle_users(socket, to_string(method), rest, headers, session)

  # Storage policies, read by a console :viewer: /policies lists them and /topics/:name/policy reads a
  # topic's effective retention. Defining, deleting and binding are mutations of `/api/v1`
  # (`Malachi.Console.Mutation`), with a dry run and a compare and set.
  defp handle_route(socket, %{method: :GET, path: "/policies"}, _headers, _client_ip, _session),
    do: handle_list_policies(socket)

  defp handle_route(socket, %{method: :GET, path: "/topics/" <> rest}, _headers, _client_ip, _session) do
    case String.split(rest, "/") do
      [topic, "policy"] when topic != "" ->
        handle_topic_policy(socket, URI.decode(topic))

      _other ->
        serve_404(socket)
    end
  end

  defp handle_route(socket, _, _headers, _client_ip, _session), do: serve_404(socket)

  defp serve_html(socket), do: send_response(socket, "200 OK", @html_headers, dashboard_html(), "/")

  defp serve_metrics(socket, request_origin) do
    serve_json(socket, "/metrics", Exposition.snapshot(), request_origin)
  end

  defp serve_prometheus(socket, request_origin) do
    headers = [{"Content-Type", Prometheus.content_type()}, {"Cache-Control", "no-cache"}]
    send_response(socket, "200 OK", headers, Exposition.prometheus(), "/metrics", request_origin)
  end

  # On-demand drill-down for one topic (its ranges and segments), read from `?name=`. 404 for an unknown
  # or missing topic. Keeps the per-second stream light: segment detail is fetched only on expand.
  defp serve_topic_detail(socket, query) do
    name = query |> URI.decode_query() |> Map.get("name")
    detail = Exposition.topic_detail(name)

    if detail do
      serve_json(socket, "/topic", detail)
    else
      serve_404(socket)
    end
  end

  defp serve_json(socket, route, data, request_origin \\ nil) do
    headers = [{"Content-Type", "application/json"}, {"Cache-Control", "no-cache"}]
    send_response(socket, "200 OK", headers, Jason.encode!(data), route, request_origin)
  end

  # Liveness: the HTTP server answered, so the node is up. Always 200, unauthenticated (probes).
  defp serve_health(socket), do: serve_status(socket, "/health", 200, "ok")

  # Readiness: `Malachi.Console.Probes`.
  defp serve_ready(socket) do
    if Probes.ready?(),
      do: serve_status(socket, "/ready", 200, "ready"),
      else: serve_status(socket, "/ready", 503, "not_ready")
  end

  defp serve_status(socket, route, code, status) do
    reason = if code == 200, do: "OK", else: "Service Unavailable"
    headers = [{"Content-Type", "application/json"}, {"Cache-Control", "no-store"}]
    send_response(socket, "#{code} #{reason}", headers, Jason.encode!(%{status: status}), route)
  end

  defp serve_sse(socket, request_origin, access) do
    response = """
    HTTP/1.1 200 OK\r
    Content-Type: text/event-stream\r
    Cache-Control: no-cache\r
    Connection: keep-alive\r
    \r
    """

    response_with_headers =
      SecurityHeaders.add_security_headers(response, "/stream", request_origin)

    :gen_tcp.send(socket, response_with_headers)
    :inet.setopts(socket, packet: :raw)

    stream_metrics(socket, access)
  end

  # Checked before each event rather than after, so nothing is written on access that has ended.
  defp stream_metrics(socket, access) do
    case StreamAccess.check(access) do
      {:ok, access} -> send_metrics(socket, access)
      {:error, _no_longer_admitted} -> :gen_tcp.close(socket)
    end
  end

  defp send_metrics(socket, access) do
    json = Jason.encode!(Exposition.snapshot())
    event = "data: #{json}\n\n"

    update_interval = Application.get_env(:malachi, :dashboard_update_interval_ms, 1000)

    case :gen_tcp.send(socket, event) do
      :ok ->
        Process.sleep(StreamAccess.wait_ms(access, update_interval))
        stream_metrics(socket, access)

      {:error, _} ->
        :gen_tcp.close(socket)
    end
  end

  defp serve_rate_limits(socket), do: serve_json(socket, "/rate_limits", Exposition.rate_limits())

  defp serve_logout(socket, headers) do
    # Revoke the session if a token is present
    case Access.token(Map.get(headers, "authorization"), Map.get(headers, "cookie")) do
      nil -> :ok
      token -> Auth.logout(token)
    end

    send_clearing_redirect(socket)
  end

  # The script and the stylesheet the two HTML pages load (Malachi.Dashboard.Assets), framed by send_response/6
  # so they carry the security headers, X-Content-Type-Options: nosniff among them: with it a browser runs
  # /app.js only while its Content-Type says JavaScript.
  # The cache policy follows the request's v (Assets.cache_control/2): only this build's own version is cached.
  defp serve_asset(socket, path, query) do
    {:ok, %{body: body, content_type: content_type}} = Assets.fetch(path)
    headers = [{"Content-Type", content_type}, {"Cache-Control", Assets.cache_control(path, query)}]
    send_response(socket, "200 OK", headers, body, path)
  end

  # Framed by send_response/6 like the other static files, so the logo carries the security headers too. An SVG
  # renders as a document when opened directly, which is where the CSP and nosniff apply; inside the pages'
  # <img> and favicon links they change nothing.
  defp serve_logo(socket) do
    logo_path = Path.join(:code.priv_dir(:malachi), "static/logo.svg")

    case File.read(logo_path) do
      {:ok, data} ->
        headers = [{"Content-Type", "image/svg+xml; charset=utf-8"}, {"Cache-Control", "public, max-age=86400"}]
        send_response(socket, "200 OK", headers, data, "/logo.svg")

      {:error, _} ->
        serve_404(socket)
    end
  end

  defp serve_404(socket), do: send_problem(socket, :not_found, "/404")

  defp dashboard_html do
    """
    <!DOCTYPE html>
    <html>
    <head>
      <meta charset="utf-8">
      <title>Malachi Dashboard</title>
      <link rel="icon" type="image/svg+xml" href="/logo.svg">
      <link rel="stylesheet" href="#{Assets.versioned_path("/app.css")}">
      <script src="#{Assets.versioned_path("/app.js")}" defer></script>
    </head>
    <body>
      <div class="dashboard-header">
        <h1><img src="/logo.svg" alt="Malachi" class="brand-logo">Malachi Dashboard</h1>
        <a href="/logout" class="logout-btn">Logout</a>
      </div>
      <div class="card">
        <h2>System Status</h2>
        <div class="metric">
          <span>Processes:</span>
          <span class="metric-value" id="processes">-</span>
        </div>
        <div class="metric">
          <span>Memory:</span>
          <span class="metric-value" id="memory">-</span>
        </div>
      </div>
      <div class="card">
        <h2>Topics</h2>
        <div id="topics">Loading...</div>
      </div>
    </body>
    </html>
    """
  end

  # The form names POST and /login although login.js submits it: if the script ever fails to load (a policy
  # that blocks it, a network error), the browser falls back to submitting the form itself, and a form with no
  # method is a GET that puts the password in the URL, where history, proxies and access logs keep it. As a POST
  # it gets a 415 problem instead, since
  # the browser sends it form-encoded and the route takes only JSON.
  defp login_page_html(csrf_token) do
    """
    <!DOCTYPE html>
    <html>
    <head>
      <meta charset="utf-8">
      <title>Malachi - Login</title>
      <link rel="icon" type="image/svg+xml" href="/logo.svg">
      <link rel="stylesheet" href="#{Assets.versioned_path("/app.css")}">
      <script src="#{Assets.versioned_path("/login.js")}" defer></script>
    </head>
    <body class="login-page">
      <div class="login-container">
        <h1><img src="/logo.svg" alt="Malachi" class="brand-logo">Malachi</h1>
        <div id="error" class="error"></div>
        <form id="loginForm" method="post" action="/login">
          <input type="hidden" id="csrfToken" name="#{LoginGuard.field()}" value="#{csrf_token}">
          <div class="form-group">
            <label for="username">Username</label>
            <input type="text" id="username" name="username" autocomplete="username" required autofocus>
          </div>
          <div class="form-group">
            <label for="password">Password</label>
            <input type="password" id="password" name="password" autocomplete="current-password" required>
          </div>
          <button type="submit" id="loginBtn">Login</button>
        </form>
      </div>
    </body>
    </html>
    """
  end
end
