defmodule Malachi.Console.Router do
  @moduledoc """
  The HTTP endpoint's request pipeline, in the order a request meets it:

    1. **Header budget.** Bandit already bounds the header count and each header's length; the bytes of
       names plus values across all headers are bounded here (`Malachi.HTTP.Limits`), and past it the
       answer is a 431 problem.
    2. **Security headers.** From `Malachi.HTTP.SecurityHeaders.headers/2`, including the configurable
       CSP. CORS is granted on `/metrics` alone, and only when configured.
    3. **Without the console.** On a node with `MALACHI_CONSOLE_ENABLED=false`, everything under `/api/v1`
       and the logins that go through the browser (`GET /csrf`, `POST /login`, and the terminal's
       `POST /cli/authorize` and `POST /cli/token`) is the not found problem. `POST /logout` stays, so
       that a session opened by `POST /token` can still be ended.
    4. **API.** A path under `/api/v1` goes to `Malachi.Console.Api`, which authorizes it through
       `Malachi.Console.Access` and answers every error as `application/problem+json`. It is matched
       before the static steps, because the single page application fallback answers any extensionless
       path with `index.html`.
    5. **Routes outside `/api/v1`.** What `Malachi.Console.Root` matches: signing in, the probes, the
       exposition, users and policies. Matched before the shell for the same reason.
    6. **Preflight.** Any other `OPTIONS` is a 204 with the security headers, and the CORS ones where they
       apply, from the same builder as the real response, so it never advertises what that would not get.
    7. **Method.** `GET` and `HEAD` only; anything else is 405 with `Allow`.
    8. **Bundle.** Without the console, 404 saying it is switched off; with no bundle built into the
       release, 503 saying so. Neither is cached.
    9. **Static.** `Malachi.Console.Static` answers everything else from the manifest.

  Nothing in this module touches the filesystem.
  """

  import Plug.Conn

  alias Malachi.Console.Admission
  alias Malachi.Console.Api
  alias Malachi.Console.Assets
  alias Malachi.Console.HeaderDeadline
  alias Malachi.Console.Response
  alias Malachi.Console.Root
  alias Malachi.Console.Static
  alias Malachi.HTTP.SecurityHeaders

  @behaviour Plug

  @allowed_methods ["GET", "HEAD"]

  @typedoc """
  What the endpoint hands the router at start: where the manifest is published, the header byte budget and
  whether this node serves the console.
  """
  @type opts :: %{manifest: Assets.key(), max_header_bytes: pos_integer(), console: boolean()}

  @impl true
  def init(%{manifest: _, max_header_bytes: _, console: _} = opts), do: opts

  @impl true
  def call(conn, opts) do
    # Every header has been read by the time a request gets here, so the connection's header
    # deadline stops, and it starts again once the response is out (Malachi.Console.HeaderDeadline).
    HeaderDeadline.disarm()

    try do
      route(conn, opts)
    after
      HeaderDeadline.arm()
    end
  end

  defp route(conn, %{manifest: key, max_header_bytes: max_header_bytes, console: console}) do
    manifest = Assets.published(key)

    cond do
      header_bytes(conn) > max_header_bytes ->
        conn |> security_headers() |> Response.problem(:header_fields_too_large)

      not console and console_only?(conn) ->
        conn |> security_headers() |> Response.problem(:not_found)

      Api.api_request?(conn) ->
        conn |> security_headers() |> Api.call()

      (matched = Root.match(conn)) != :none ->
        {:ok, level} = matched
        conn |> security_headers() |> Root.call(level)

      conn.method == "OPTIONS" ->
        conn |> security_headers() |> send_resp(204, "") |> halt()

      conn.method not in @allowed_methods ->
        conn
        |> security_headers()
        |> put_resp_header("allow", Enum.join(@allowed_methods, ", "))
        |> Static.plain(:method_not_allowed)

      not console ->
        conn |> security_headers() |> Static.plain(:switched_off)

      manifest == :absent ->
        conn |> security_headers() |> Static.plain(:not_built)

      true ->
        conn |> security_headers() |> Static.call(Static.init(manifest))
    end
  end

  @browser_login [
    {"GET", ["csrf"]},
    {"POST", ["login"]},
    {"POST", ["cli", "authorize"]},
    {"POST", ["cli", "token"]}
  ]

  defp console_only?(conn),
    do: Api.api_request?(conn) or {Admission.route_method(conn), conn.path_info} in @browser_login

  # The bytes of every name and value, a repeated header counted each time.
  defp header_bytes(conn) do
    Enum.reduce(conn.req_headers, 0, fn {name, value}, acc -> acc + byte_size(name) + byte_size(value) end)
  end

  defp security_headers(conn) do
    origin = conn |> get_req_header("origin") |> List.first()
    merge_resp_headers(conn, SecurityHeaders.headers(conn.request_path, origin))
  end
end
