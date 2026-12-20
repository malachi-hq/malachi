defmodule Malachi.Dashboard do
  @moduledoc """
  The built-in HTTP dashboard: a `GenServer` that listens on a port and serves the operational UI and
  metrics endpoints over plain HTTP.

  It accepts connections on its listen socket and handles each request in a spawned process, wrapping
  the routed handlers with authentication (`Malachi.Auth`), per-IP rate limiting
  (`Malachi.RateLimiter`), security headers (`Malachi.Dashboard.SecurityHeaders`), and audit logging
  (`Malachi.AuditLog`).
  """
  use GenServer
  require Logger
  alias Malachi.AuditLog
  alias Malachi.Auth
  alias Malachi.Auth.ConsoleRole
  alias Malachi.BrokerServer
  alias Malachi.Cluster.Policy
  alias Malachi.Console.Access
  alias Malachi.Console.Reads
  alias Malachi.Console.StreamAccess
  alias Malachi.Dashboard.Assets
  alias Malachi.Dashboard.LoginGuard
  alias Malachi.Dashboard.SecurityHeaders
  alias Malachi.HTTP.Limits
  alias Malachi.HTTP.Problem
  alias Malachi.I18n
  alias Malachi.IPAddress
  alias Malachi.Metadata
  alias Malachi.Metrics
  alias Malachi.Metrics.Prometheus
  alias Malachi.Policies
  alias Malachi.RateLimiter
  alias Malachi.Text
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
          if secure_cookie?(),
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
    "HTTP/1.1 302 Found\r\nLocation: /login\r\nSet-Cookie: malachi_token=; HttpOnly; Path=/; SameSite=Strict; Max-Age=0#{secure_cookie_flag()}\r\nCache-Control: no-store\r\nContent-Length: 0\r\n\r\n"
  end

  # "; Secure" comes from the dashboard's own setting, and from nothing else. This module listens with
  # `:gen_tcp.listen` and has no TLS path, so the transport it serves is always plain HTTP; the only way it
  # is reached over HTTPS is behind a proxy that terminates TLS, and that is a fact about the deployment
  # which only the operator can state. It used to read `:enable_tls`, the broker's switch for another port,
  # which marked the cookie Secure over plain HTTP: browsers refuse to store that, so login failed for
  # anyone not on localhost (once with a 200 that did nothing; since the login page's CSRF cookie is Secure
  # too, with a 403 that blames an expired page). Shared by the login cookie and the cookie-clearing
  # redirects, so a change to the policy cannot make them disagree.
  defp secure_cookie_flag do
    if secure_cookie?(), do: "; Secure", else: ""
  end

  defp secure_cookie?, do: Application.get_env(:malachi, :dashboard_secure_cookie, false)

  # `X-Forwarded-Proto` is read here to REPORT, never to decide. The cookie policy comes from configuration
  # and nothing a client sends can change it, which is why this needs no trusted-proxy gate. What it buys is
  # the one diagnosis the server can otherwise not make: whether the policy matches how the browser actually
  # reached the dashboard. Only a header that is present and disagrees is worth a line, in either direction.
  # A proxy that forwards nothing is ordinary, so its absence has to stay silent or the warning becomes
  # noise and stops being read.
  defp warn_on_proto_mismatch(headers) do
    case {secure_cookie?(), Map.get(headers, "x-forwarded-proto")} do
      {_same, nil} -> :ok
      {true, "https"} -> :ok
      {false, proto} when proto != "https" -> :ok
      {true, proto} -> Logger.warning(I18n.t(:dashboard_cookie_secure_over_plain, proto: proto))
      {false, _https} -> Logger.warning(I18n.t(:dashboard_cookie_plain_over_https))
    end
  end

  # The one refusal a misconfigured cookie policy also causes: a browser drops the CSRF cookie when it is
  # Secure and the page came over plain HTTP, so this login never reaches the success that says so. Only that
  # case is said here (a plain cookie over HTTPS is kept, and never causes the refusal). The refusal comes
  # before the login rate limit, from anyone, with a header the client sets itself, so the line is said at
  # most once an interval (`:dashboard_csrf_warning_interval_ms`, a minute by default): enough to diagnose,
  # never a flood.
  defp warn_on_dropped_csrf_cookie(headers) do
    proto = Map.get(headers, "x-forwarded-proto")

    if secure_cookie?() and is_binary(proto) and proto != "https" and claim_csrf_warning() do
      Logger.warning(I18n.t(:dashboard_cookie_secure_over_plain, proto: proto))
    end

    :ok
  end

  # True when the interval since the last such warning has passed, and marks now as the last. Two refusals
  # racing may both win once; the bound is on the rate, not an exact count. :persistent_term is written at most
  # once an interval, so its global cost on update stays negligible.
  defp claim_csrf_warning do
    key = {__MODULE__, :csrf_proto_warning}
    now = System.monotonic_time(:millisecond)
    interval = Application.get_env(:malachi, :dashboard_csrf_warning_interval_ms, 60_000)

    case :persistent_term.get(key, nil) do
      last when is_integer(last) and now - last < interval ->
        false

      _never_or_stale ->
        :persistent_term.put(key, now)
        true
    end
  end

  # The browser gets the session only as the HttpOnly cookie: no script on the page ever holds it. A script
  # gets it only in the body, and no cookie, so a forged /token request leaves nothing in the browser.
  defp send_login_success(socket, token, headers, :browser) do
    warn_on_proto_mismatch(headers)

    headers = [
      {"Content-Type", "application/json"},
      {"Set-Cookie", "malachi_token=#{token}; HttpOnly; Path=/; SameSite=Strict#{secure_cookie_flag()}"}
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
  # login page (Malachi.Dashboard.LoginGuard) and gets only the HttpOnly session cookie; a script gets the
  # Bearer token in the body and no cookie, which is why it needs no proof that another site could forge.
  defp handle_login(socket, headers, client_ip, kind) do
    with :ok <- check_login_headers(headers, kind),
         {:ok, %{"username" => username, "password" => password} = body} <- read_json_body(socket, headers),
         :ok <- check_login_token(headers, body, kind) do
      authenticate_login(socket, headers, client_ip, kind, username, password)
    else
      {:error, :csrf_rejected} ->
        warn_on_dropped_csrf_cookie(headers)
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

  defp check_login_token(headers, body, :browser), do: LoginGuard.check_token(headers, body, secure_cookie?())
  defp check_login_token(_headers, _body, :token), do: :ok

  defp login_path(:browser), do: "/login"
  defp login_path(:token), do: "/token"

  defp authenticate_login(socket, headers, client_ip, kind, username, password) do
    case Access.check_login_bucket(client_ip) do
      :ok ->
        case Auth.authenticate(username, password, client_ip, extract_user_agent(headers)) do
          {:ok, token} ->
            Metrics.increment_dashboard_auth_success()

            AuditLog.log_event(
              :dashboard_login_success,
              %{username: username, ip: client_ip},
              "login",
              :success,
              %{}
            )

            send_login_success(socket, token, headers, kind)

          {:error, _reason} ->
            Metrics.increment_dashboard_auth_failed()

            AuditLog.log_event(
              :dashboard_auth_failure,
              %{username: username, ip: client_ip},
              "login",
              :failure,
              %{reason: :invalid_credentials}
            )

            send_problem(socket, :invalid_credentials, login_path(kind))
        end

      {:error, :rate_limit_exceeded, retry_after_ms} ->
        Metrics.increment_dashboard_auth_blocked()
        send_problem(socket, {:rate_limited, retry_after_ms}, login_path(kind))
    end
  end

  # The asset routes, matched by exact path in handle_route/5; every other path goes on to the routes after them.
  @asset_paths Assets.paths()

  # The two HTML pages, the login form and the dashboard, are never cached. Each one names its assets by a
  # versioned URL (Assets.versioned_path/1), and only a request for this build's version is cached, so a
  # browser keeps no stale script after an upgrade, rolling ones included (Assets.cache_control/2).
  @html_headers [
    {"Content-Type", "text/html; charset=utf-8"},
    {"Cache-Control", "no-store, no-cache, must-revalidate"}
  ]

  # Every login page carries a fresh token, in its form and in a cookie (Malachi.Dashboard.LoginGuard).
  defp serve_login_page(socket) do
    token = LoginGuard.new_token()
    headers = [{"Set-Cookie", LoginGuard.set_cookie(token, secure_cookie?())} | @html_headers]
    send_response(socket, "200 OK", headers, login_page_html(token), "/login")
  end

  # --- user management: REST CRUD over the replicated user store. The auth stage already gated these to
  # the console :admin role (Malachi.Console.Access), so the handlers run only for console admins.
  # Passwords arrive in the JSON body in the clear, so run the dashboard over TLS in production. ---

  defp handle_list_users(socket) do
    users =
      Enum.map(Auth.list_users(), fn %{username: u, permissions: perms, role: role} ->
        %{
          "username" => Text.printable(u),
          "permissions" => Enum.map(perms, &to_string/1),
          "role" => role && to_string(role)
        }
      end)

    send_json(socket, "200 OK", %{"s" => "ok", "users" => users})
  end

  defp handle_create_user(socket, headers) do
    with {:ok, %{"username" => username, "password" => password} = body} <- read_json_body(socket, headers),
         {:permissions, {:ok, permissions}} <-
           {:permissions, Auth.parse_permissions(Map.get(body, "permissions", ["produce", "consume"]))},
         {:role, {:ok, role}} <- {:role, ConsoleRole.parse(Map.get(body, "role"))} do
      respond_user_result(socket, Auth.add_user(username, password, permissions, role), "201 Created")
    else
      {:permissions, :error} -> send_problem(socket, :invalid_permissions, "/users")
      {:role, :error} -> send_problem(socket, :invalid_role, "/users")
      _malformed -> send_problem(socket, :invalid_request, "/users")
    end
  end

  # PUT /users/:username/password rotates a user's password; PUT /users/:username/role sets its console role.
  defp handle_user_update(socket, rest, headers, actor) do
    case String.split(rest, "/") do
      [name, "password"] -> with_path_name(socket, name, &handle_change_password(socket, &1, headers))
      [name, "role"] -> with_path_name(socket, name, &handle_set_role(socket, &1, headers, actor))
      _other -> serve_404(socket)
    end
  end

  # The body names the role, or `null` (or "none") to remove it. `Auth.set_role/3` audits the change.
  defp handle_set_role(socket, username, headers, actor) do
    with {:ok, %{"role" => raw}} <- read_json_body(socket, headers),
         {:ok, role} <- ConsoleRole.parse(raw) do
      respond_user_result(socket, Auth.set_role(username, role, actor), "200 OK")
    else
      :error -> send_problem(socket, :invalid_role, "/users")
      _malformed -> send_problem(socket, :invalid_request, "/users")
    end
  end

  defp handle_change_password(socket, username, headers) do
    case read_json_body(socket, headers) do
      {:ok, %{"password" => password}} ->
        respond_user_result(socket, Auth.change_password(username, password), "200 OK")

      _malformed ->
        send_problem(socket, :invalid_request, "/users")
    end
  end

  defp handle_delete_user(socket, username), do: respond_user_result(socket, Auth.remove_user(username), "200 OK")

  # --- per-topic ACL management: /users/:username/acls, gated to the console :admin role. ---

  # Routes a /users/<rest> request: `acl_fun.(username)` when `rest` is `"<username>/acls"`, else `fallback`.
  defp route_acl(socket, rest, acl_fun, fallback) do
    case String.split(rest, "/") do
      [name, "acls"] -> with_path_name(socket, name, acl_fun)
      _other -> fallback.()
    end
  end

  defp handle_list_acls(socket, username) do
    acls =
      Enum.map(Auth.list_acls(username), fn %{operation: operation, resource: resource} ->
        %{"operation" => to_string(operation), "resource" => Text.printable(resource)}
      end)

    send_json(socket, "200 OK", %{"s" => "ok", "acls" => acls})
  end

  defp handle_grant_acl(socket, username, headers) do
    with_acl_body(socket, headers, fn operation, pattern ->
      respond_user_result(socket, Auth.grant_acl(username, operation, pattern), "201 Created")
    end)
  end

  defp handle_revoke_acl(socket, username, headers) do
    with_acl_body(socket, headers, fn operation, pattern ->
      respond_user_result(socket, Auth.revoke_acl(username, operation, pattern), "200 OK")
    end)
  end

  # Reads `{operation, pattern}` from the JSON body, parsing the operation string; runs `fun` or answers 400.
  defp with_acl_body(socket, headers, fun) do
    case read_json_body(socket, headers) do
      {:ok, %{"operation" => operation, "pattern" => pattern}} when is_binary(pattern) ->
        case Auth.parse_acl_operation(operation) do
          {:ok, op} -> fun.(op, pattern)
          :error -> send_problem(socket, :invalid_operation, "/users")
        end

      _malformed ->
        send_problem(socket, :invalid_request, "/users")
    end
  end

  # --- storage policies: thin adapters over Malachi.Policies, which validates, audits and names every
  # refusal. A policy's fields travel as a JSON object keyed by the flat field name: a key left out
  # inherits the global value, `null` turns that rule off, and 0 is a real budget. ---

  # A path segment is percent-decoded (leniently: a malformed escape stays as typed); an empty one is not
  # a name.
  defp with_path_name(socket, segment, fun) do
    case URI.decode(segment) do
      "" -> serve_404(socket)
      name -> fun.(name)
    end
  end

  # Who changed it, for the audit log: the session's user, or "dashboard" with authentication disabled.
  defp actor(%{username: username}) when is_binary(username), do: username
  defp actor(_anonymous), do: "dashboard"

  defp handle_list_policies(socket) do
    case Policies.list() do
      {:ok, policies} ->
        listed =
          policies
          |> Enum.sort_by(&elem(&1, 0))
          |> Enum.map(fn {name, policy} -> %{"name" => name, "fields" => Map.new(Policy.to_pairs(policy))} end)

        send_json(socket, "200 OK", %{"s" => "ok", "policies" => listed})

      error ->
        respond_policy_result(socket, error, "200 OK")
    end
  end

  defp handle_policy(socket, :PUT, name, _request, headers, actor) do
    case read_json_body(socket, headers) do
      {:ok, %{"fields" => fields}} when is_map(fields) ->
        respond_policy_result(socket, Policies.define(name, Enum.to_list(fields), actor), "200 OK")

      _malformed ->
        send_problem(socket, :invalid_request, "/users")
    end
  end

  defp handle_policy(socket, :DELETE, name, request, _headers, actor) do
    force = URI.decode_query(request.query)["force"] == "true"
    respond_policy_result(socket, Policies.delete(name, actor, force: force), "200 OK")
  end

  defp handle_topic_policy(socket, :GET, topic, _headers, _actor) do
    case Policies.topic_policy(topic) do
      {:ok, topic_policy} ->
        send_json(socket, "200 OK", %{
          "s" => "ok",
          "topic" => topic_policy.topic,
          "policy" => topic_policy.policy,
          "resolution" => Atom.to_string(topic_policy.resolution),
          "definition" => topic_policy.definition && Map.new(Policy.to_pairs(topic_policy.definition)),
          "effective" =>
            Enum.map(Policies.effective_pairs(topic_policy), fn {field, value, origin} ->
              %{"field" => field, "value" => value, "origin" => Atom.to_string(origin)}
            end),
          "unknown_groups" => topic_policy.unknown_groups
        })

      error ->
        respond_policy_result(socket, error, "200 OK")
    end
  end

  defp handle_topic_policy(socket, :PUT, topic, headers, actor) do
    case read_json_body(socket, headers) do
      {:ok, %{"policy" => name}} when is_binary(name) ->
        respond_policy_result(socket, Policies.bind(topic, name, actor), "200 OK")

      _malformed ->
        send_problem(socket, :invalid_request, "/users")
    end
  end

  defp handle_topic_policy(socket, :DELETE, topic, _headers, actor),
    do: respond_policy_result(socket, Policies.bind(topic, nil, actor), "200 OK")

  defp respond_policy_result(socket, :ok, ok_status), do: send_json(socket, ok_status, %{"s" => "ok"})

  defp respond_policy_result(socket, {:error, reason}, _ok_status), do: send_problem(socket, reason, "/policies")

  defp respond_user_result(socket, :ok, ok_status), do: send_json(socket, ok_status, %{"s" => "ok"})

  defp respond_user_result(socket, {:error, reason}, _ok_status), do: send_problem(socket, reason, "/users")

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
    if prometheus_scrape?(headers), do: serve_prometheus(socket, origin), else: serve_metrics(socket, origin)
  end

  defp handle_route(socket, %{method: :GET, path: "/topic"} = request, _headers, _client_ip, _session),
    do: serve_topic_detail(socket, request.query)

  defp handle_route(socket, %{method: :GET, path: "/stream"}, headers, _client_ip, subject),
    do: serve_sse(socket, extract_origin(headers), StreamAccess.watch(subject, Access.required_role(:GET, "/stream")))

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

  # User management: gated to the console :admin role by the auth stage above.
  defp handle_route(socket, %{method: :GET, path: "/users"}, _headers, _client_ip, _session),
    do: handle_list_users(socket)

  defp handle_route(socket, %{method: :POST, path: "/users"}, headers, _client_ip, _session),
    do: handle_create_user(socket, headers)

  defp handle_route(socket, %{method: :PUT, path: "/users/" <> rest}, headers, _client_ip, session),
    do: handle_user_update(socket, rest, headers, actor(session))

  # Per-topic ACL management: /users/:username/acls: GET lists, POST grants, DELETE revokes. A DELETE
  # on a bare /users/:username (no /acls suffix) falls back to deleting the user.
  defp handle_route(socket, %{method: :GET, path: "/users/" <> rest}, _headers, _client_ip, _session),
    do: route_acl(socket, rest, &handle_list_acls(socket, &1), fn -> serve_404(socket) end)

  defp handle_route(socket, %{method: :POST, path: "/users/" <> rest}, headers, _client_ip, _session),
    do: route_acl(socket, rest, &handle_grant_acl(socket, &1, headers), fn -> serve_404(socket) end)

  defp handle_route(socket, %{method: :DELETE, path: "/users/" <> rest}, headers, _client_ip, _session),
    do:
      route_acl(socket, rest, &handle_revoke_acl(socket, &1, headers), fn ->
        with_path_name(socket, rest, &handle_delete_user(socket, &1))
      end)

  # Storage policies (#194), read by a console :viewer and written by an :editor: /policies lists, /policies/:name
  # defines (PUT) or deletes (DELETE, `?force=true` for a policy topics are bound to), and
  # /topics/:name/policy reads a topic's effective retention (GET), binds it (PUT) or detaches it (DELETE).
  defp handle_route(socket, %{method: :GET, path: "/policies"}, _headers, _client_ip, _session),
    do: handle_list_policies(socket)

  defp handle_route(socket, %{method: method, path: "/policies/" <> name} = request, headers, _client_ip, session)
       when method in [:PUT, :DELETE],
       do: with_path_name(socket, name, &handle_policy(socket, method, &1, request, headers, actor(session)))

  defp handle_route(socket, %{method: method, path: "/topics/" <> rest}, headers, _client_ip, session)
       when method in [:GET, :PUT, :DELETE] do
    case String.split(rest, "/") do
      [topic, "policy"] ->
        with_path_name(socket, topic, &handle_topic_policy(socket, method, &1, headers, actor(session)))

      _other ->
        serve_404(socket)
    end
  end

  defp handle_route(socket, _, _headers, _client_ip, _session), do: serve_404(socket)

  defp serve_html(socket), do: send_response(socket, "200 OK", @html_headers, dashboard_html(), "/")

  # The light payload served by both /metrics (one-shot) and /stream (per-tick): the BEAM/security system
  # snapshot plus a per-topic log-stack summary (counts/bytes/groups). The per-range/segment drill-down is
  # NOT here: it is fetched on demand per topic via /topic, so the stream stays small as segments grow.
  defp dashboard_metrics do
    %{system: Metrics.get_system_metrics(), topics: topics_overview()}
  end

  # A read-only summary of the live log stack (each topic annotated with its failure-domain violation
  # count), or [] when the broker is not running (e.g. a minimal test boot) so the dashboard degrades
  # gracefully instead of crashing the connection.
  defp topics_overview do
    case Process.whereis(Malachi.LogBroker) do
      nil -> []
      _pid -> BrokerServer.topics_overview(Malachi.LogBroker)
    end
  end

  defp serve_metrics(socket, request_origin) do
    serve_json(socket, "/metrics", dashboard_metrics(), request_origin)
  end

  # True when the caller wants the Prometheus exposition format rather than the JSON dashboard payload.
  defp prometheus_scrape?(headers) do
    accept = Map.get(headers, "accept", "")
    String.contains?(accept, "text/plain") or String.contains?(accept, "openmetrics")
  end

  defp serve_prometheus(socket, request_origin) do
    text =
      Metrics.get_system_metrics()
      |> Prometheus.export(
        topics_overview(),
        Metrics.storage_flush_histogram(),
        Metrics.retention_snapshot(),
        Reads.machine_versions(),
        Metrics.group_lag_snapshot()
      )
      |> IO.iodata_to_binary()

    headers = [{"Content-Type", Prometheus.content_type()}, {"Cache-Control", "no-cache"}]
    send_response(socket, "200 OK", headers, text, "/metrics", request_origin)
  end

  # On-demand drill-down for one topic (its ranges and segments), read from `?name=`. 404 for an unknown
  # or missing topic. Keeps the per-second stream light: segment detail is fetched only on expand.
  defp serve_topic_detail(socket, query) do
    name = query |> URI.decode_query() |> Map.get("name")
    detail = name && with_metadata(nil, &Metadata.topic_detail(&1, name))

    if detail do
      serve_json(socket, "/topic", detail)
    else
      serve_404(socket)
    end
  end

  # Runs `fun` against the live broker's metadata, or returns `default` when the broker is not running.
  defp with_metadata(default, fun) do
    case Process.whereis(Malachi.LogBroker) do
      nil -> default
      _pid -> Malachi.LogBroker |> BrokerServer.metadata() |> fun.()
    end
  end

  defp serve_json(socket, route, data, request_origin \\ nil) do
    headers = [{"Content-Type", "application/json"}, {"Cache-Control", "no-cache"}]
    send_response(socket, "200 OK", headers, Jason.encode!(data), route, request_origin)
  end

  # Liveness: the HTTP server answered, so the node is up. Always 200, unauthenticated (probes).
  defp serve_health(socket), do: serve_status(socket, "/health", 200, "ok")

  # Readiness: 200 once the log broker is running AND has read every metadata vnode at least once, else
  # 503, so a load balancer / k8s stops routing to a node that is still booting, has lost its broker, or
  # holds an empty placeholder for a vnode and would answer reads of its topics with an empty page.
  defp serve_ready(socket) do
    if broker_ready?(),
      do: serve_status(socket, "/ready", 200, "ready"),
      else: serve_status(socket, "/ready", 503, "not_ready")
  end

  # A short timeout, and a busy broker counts as not ready: a readiness check that blocks on the loop it
  # reports on would hang exactly when the node is under the pressure worth reporting.
  #
  # Readiness deliberately does NOT wait on the cluster feature flags. A node that has not read them is
  # not yet sure what the cluster has committed to, and gating on that sounds right until you follow it
  # through the release that introduces the flag store: the store cannot reach a quorum until enough
  # nodes run a build that has its machine module, and a StatefulSet rolling update will not start the
  # second pod until the first is Ready, so the rollout would stall on its first step. See
  # `Malachi.Cluster.ClusterFlagsCache.read?/0`, which is the hook the first feature to need one will
  # use, once the store is already formed cluster-wide and there is no bootstrap left to deadlock.
  defp broker_ready? do
    case Process.whereis(Malachi.LogBroker) do
      nil -> false
      pid -> BrokerServer.metadata_ready?(pid, 1_000)
    end
  catch
    :exit, _reason -> false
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
    json = Jason.encode!(dashboard_metrics())
    event = "data: #{json}\n\n"

    update_interval = Application.get_env(:malachi, :dashboard_update_interval_ms, 1000)

    case :gen_tcp.send(socket, event) do
      :ok ->
        Process.sleep(update_interval)
        stream_metrics(socket, access)

      {:error, _} ->
        :gen_tcp.close(socket)
    end
  end

  # The enforced limit for an opt-in action, or nulls when it is not limited.
  defp action_config_json(action) do
    RateLimiter.action_config(action) || %{limit: nil, window_ms: nil}
  end

  defp serve_rate_limits(socket) do
    rate_limits = %{
      enabled: Application.get_env(:malachi, :rate_limit_enabled, true),
      top_blocked: %{
        auth: format_top_blocked(RateLimiter.get_top_blocked(:auth, 20)),
        dashboard_auth: format_top_blocked(RateLimiter.get_top_blocked(:dashboard_auth, 20)),
        dashboard_api: format_top_blocked(RateLimiter.get_top_blocked(:dashboard_api, 20)),
        api_token: format_top_blocked(RateLimiter.get_top_blocked(:api_token, 20)),
        publish: format_top_blocked(RateLimiter.get_top_blocked(:publish, 20)),
        publish_bytes: format_top_blocked(RateLimiter.get_top_blocked(:publish_bytes, 20)),
        subscribe: format_top_blocked(RateLimiter.get_top_blocked(:subscribe, 20)),
        channel_publish: format_top_blocked(RateLimiter.get_top_blocked(:channel_publish, 20)),
        channel_subscribe: format_top_blocked(RateLimiter.get_top_blocked(:channel_subscribe, 20))
      },
      config: %{
        auth: %{
          limit: Application.get_env(:malachi, :auth_rate_limit, 10),
          window_ms: Application.get_env(:malachi, :auth_rate_window_ms, 60_000)
        },
        # Read through the limiter so the dashboard cannot disagree with what is actually enforced;
        # an unconfigured action reports a null limit rather than a default nobody applies.
        dashboard_auth: Access.login_bucket_config(),
        publish: action_config_json(:publish),
        publish_bytes: action_config_json(:publish_bytes),
        subscribe: action_config_json(:subscribe),
        dashboard_api: action_config_json(:dashboard_api),
        api_token: action_config_json(:api_token)
      }
    }

    serve_json(socket, "/rate_limits", rate_limits)
  end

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

  # Convert list of {identifier, count} tuples to JSON-encodable list of maps
  defp format_top_blocked(entries) do
    Enum.map(entries, fn {identifier, count} ->
      %{"identifier" => to_string(identifier), "count" => count}
    end)
  end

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
