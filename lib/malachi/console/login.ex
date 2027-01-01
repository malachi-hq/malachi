defmodule Malachi.Console.Login do
  @moduledoc """
  Signing in and out over HTTP.

    * `GET /csrf` answers `{"csrf_token": "..."}` and sets the same value in a cookie, which is what the login
      form needs before it can be sent (`Malachi.HTTP.LoginGuard`). It is a request of its own because the page
      is a static file, cached by its `ETag`, that carries nothing of any visitor.
    * `POST /login` is the browser's: it proves it came from the node's own page and gets the session only as
      the HttpOnly cookie, so no script ever holds it.
    * `POST /token` is a script's: the same credentials, and the Bearer token in the body with no cookie, so a
      forged request leaves nothing in the browser.
    * `POST /logout` ends the session the request carries, if any, and clears the cookie. It needs no valid
      session, since an expired one is the usual reason to leave, and takes the same headers as a login, so
      another site cannot sign an operator out.

  A terminal signs in through the browser instead (`Malachi.Console.CliLogin`):

    * `POST /cli/authorize`, sent by the console's page with the operator's session, answers the code for the
      challenge the terminal showed. Nothing is approved while authentication is disabled, since no terminal needs it.
    * `POST /cli/token` is the terminal's: the code and the verifier for the Bearer token of a session that only
      reads. It spends the address's login budget, as a password does.
  """

  import Plug.Conn

  alias Malachi.AuditLog
  alias Malachi.Auth
  alias Malachi.Auth.Isolation
  alias Malachi.Console.Access
  alias Malachi.Console.Admission
  alias Malachi.Console.CliLogin
  alias Malachi.Console.RequestBody
  alias Malachi.Console.RequestGuard
  alias Malachi.Console.Response
  alias Malachi.HTTP.LoginGuard
  alias Malachi.HTTP.SessionCookie
  alias Malachi.IPAddress
  alias Malachi.Metrics

  @doc "Answers `GET /csrf`."
  @spec csrf(Plug.Conn.t()) :: Plug.Conn.t()
  def csrf(conn) do
    token = LoginGuard.new_token()

    conn
    |> put_resp_header("set-cookie", LoginGuard.set_cookie(token, SessionCookie.secure?()))
    |> Response.json(200, %{LoginGuard.field() => token})
  end

  @doc "Answers `POST /login` (`:browser`) and `POST /token` (`:token`)."
  @spec login(Plug.Conn.t(), :browser | :token) :: Plug.Conn.t()
  def login(conn, kind) do
    headers = RequestGuard.headers(conn)

    with :ok <- check_headers(headers, kind),
         {:ok, body, conn} <- RequestBody.read_json(conn),
         {:ok, username, password} <- credentials(body),
         :ok <- check_token(headers, body, kind),
         {:ok, token} <-
           authenticate(username, password, IPAddress.format(conn.remote_ip), Map.get(headers, "user-agent", "")) do
      signed_in(conn, token, headers, kind)
    else
      {:error, reason, %Plug.Conn{} = conn} -> Response.problem(conn, reason)
      {:error, reason} -> conn |> refused(headers, reason) |> Response.problem(reason)
    end
  end

  @doc "Answers `POST /logout`."
  @spec logout(Plug.Conn.t()) :: Plug.Conn.t()
  def logout(conn) do
    case LoginGuard.check_headers(RequestGuard.headers(conn)) do
      :ok ->
        token = Access.token(Admission.header(conn, "authorization"), Admission.header(conn, "cookie"))
        if token, do: Auth.logout(token)
        conn |> put_resp_header("set-cookie", SessionCookie.clear()) |> Response.json(200, %{"s" => "ok"})

      {:error, reason} ->
        Response.problem(conn, reason)
    end
  end

  @doc "Answers `POST /cli/authorize` for `subject`, who the request was admitted as."
  @spec authorize_cli(Plug.Conn.t(), Access.subject()) :: Plug.Conn.t()
  def authorize_cli(conn, subject) do
    with :ok <- RequestGuard.check(conn, subject),
         :ok <- if(subject.authenticated, do: :ok, else: {:error, :invalid_request}),
         {:ok, body, conn} <- RequestBody.read_json(conn),
         approver = %{username: subject.username, session: subject.session, ip: Admission.origin(conn).ip},
         {:ok, %{code: code, expires_in_ms: expires_in_ms}} <- CliLogin.approve(body["challenge"], approver) do
      Response.json(conn, 200, %{"s" => "ok", "code" => code, "expires_in_ms" => expires_in_ms})
    else
      {:error, reason, %Plug.Conn{} = conn} -> Response.problem(conn, reason)
      {:error, reason} -> Response.problem(conn, reason)
    end
  end

  @doc "Answers `POST /cli/token`."
  @spec redeem_cli(Plug.Conn.t()) :: Plug.Conn.t()
  def redeem_cli(conn) do
    headers = RequestGuard.headers(conn)
    client = %{ip: IPAddress.format(conn.remote_ip), user_agent: Map.get(headers, "user-agent", "")}

    with :ok <- check_headers(headers, :token),
         {:ok, body, conn} <- RequestBody.read_json(conn),
         :ok <- spend_bucket(client.ip),
         {:ok, token} <- CliLogin.redeem(body["code"], body["verifier"], client) do
      signed_in(conn, token, headers, :token)
    else
      {:error, reason, %Plug.Conn{} = conn} -> Response.problem(conn, reason)
      {:error, reason} -> conn |> refused(headers, reason) |> Response.problem(reason)
    end
  end

  @doc """
  Checks the credentials of a login from `client_ip` and opens a session: `{:ok, token}`, or
  `:principal_unavailable` when this node has been cut off for too long to answer for its accounts (the
  password is not looked at, so nothing counts against it or the address), `{:rate_limited, retry_after_ms}`
  or `:invalid_credentials`.
  """
  @spec authenticate(term(), term(), String.t(), String.t()) :: {:ok, String.t()} | {:error, term()}
  def authenticate(username, password, client_ip, user_agent) do
    with :ok <- if(Isolation.isolated?(), do: {:error, :principal_unavailable}, else: :ok),
         :ok <- spend_bucket(client_ip) do
      outcome = Auth.authenticate(username, password, client_ip, user_agent)
      record(outcome, %{username: username, ip: client_ip})
    end
  end

  defp spend_bucket(client_ip) do
    with {:error, :rate_limit_exceeded, retry_after_ms} <- Access.check_login_bucket(client_ip) do
      Metrics.increment_dashboard_auth_blocked()
      {:error, {:rate_limited, retry_after_ms}}
    end
  end

  defp record({:ok, token}, who) do
    Metrics.increment_dashboard_auth_success()
    AuditLog.log_event(:dashboard_login_success, who, "login", :success, %{})
    {:ok, token}
  end

  defp record({:error, _reason}, who) do
    Metrics.increment_dashboard_auth_failed()
    AuditLog.log_event(:dashboard_auth_failure, who, "login", :failure, %{reason: :invalid_credentials})
    {:error, :invalid_credentials}
  end

  defp check_headers(headers, :browser), do: LoginGuard.check_headers(headers)

  defp check_headers(headers, :token),
    do: if(LoginGuard.json?(headers), do: :ok, else: {:error, :unsupported_media_type})

  defp check_token(headers, body, :browser), do: LoginGuard.check_token(headers, body, SessionCookie.secure?())
  defp check_token(_headers, _body, :token), do: :ok

  # Credentials that are not text are wrong ones, answered and audited like any other. No account has an empty name, and
  # what was sent in place of a name is not text to log.
  defp credentials(%{"username" => username, "password" => password}),
    do: {:ok, if(is_binary(username), do: username, else: ""), password}

  defp credentials(_body), do: {:error, :invalid_request}

  defp refused(conn, headers, reason) when reason in [:csrf_rejected, :unsupported_media_type] do
    if reason == :csrf_rejected, do: SessionCookie.warn_on_dropped_csrf_cookie(headers)
    Metrics.increment_dashboard_auth_blocked()
    conn
  end

  defp refused(conn, _headers, _reason), do: conn

  defp signed_in(conn, token, headers, :browser) do
    SessionCookie.warn_on_proto_mismatch(headers)
    conn |> put_resp_header("set-cookie", SessionCookie.set(token)) |> Response.json(200, %{"s" => "ok"})
  end

  defp signed_in(conn, token, _headers, :token), do: Response.json(conn, 200, %{"s" => "ok", "token" => token})
end
