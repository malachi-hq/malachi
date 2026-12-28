defmodule Malachi.Console.Root do
  @moduledoc """
  The routes outside `/api/v1`, dispatched to the module that serves each: signing in and out
  (`Malachi.Console.Login`), the probes (`Malachi.Console.Probes`), the exposition
  (`Malachi.Console.Exposition`), users and ACLs (`Malachi.Console.Users`) and the storage policies
  (`Malachi.Console.PoliciesView`).

  A route is served here only if `Malachi.Console.Access.routes/0` lists it, which is also where the role it
  requires is. A `HEAD` is answered as the `GET` it stands for. A request no row matches is not refused here:
  `match/1` answers `:none` and the router goes on to the application shell, whose own paths (`/topics`,
  `/access`) must therefore never be one of these.
  """

  alias Malachi.Console.Access
  alias Malachi.Console.Admission
  alias Malachi.Console.Exposition
  alias Malachi.Console.Login
  alias Malachi.Console.PoliciesView
  alias Malachi.Console.Probes
  alias Malachi.Console.Response
  alias Malachi.Console.Users

  # Served by `Malachi.Dashboard` alone: its pages, their assets, and the two the console replaces.
  @dashboard_only [
    {"GET", []},
    {"GET", ["login"]},
    {"GET", ["logout"]},
    {"GET", ["stream"]},
    {"GET", ["logo.svg"]},
    {"GET", ["app.css"]},
    {"GET", ["app.js"]},
    {"GET", ["login.js"]}
  ]

  @routes for {method, pattern, level} <- Access.routes(),
              pattern != :any,
              not match?(["api", "v1" | _rest], pattern),
              {method, pattern} not in @dashboard_only,
              do: {method, pattern, level}

  @doc "Every route served here, as `Malachi.Console.Access.routes/0` lists it."
  @spec routes() :: [{String.t(), Access.pattern(), Access.level()}]
  def routes, do: @routes

  @doc "The level of the route `conn` addresses, or `:none` when no row here matches it."
  @spec match(Plug.Conn.t()) :: {:ok, Access.level()} | :none
  def match(conn) do
    method = Admission.route_method(conn)

    Enum.find_value(@routes, :none, fn {route_method, pattern, level} ->
      if route_method == method and Access.matches?(pattern, conn.path_info), do: {:ok, level}
    end)
  end

  @doc "Answers a request `match/1` found at `level`."
  @spec call(Plug.Conn.t(), Access.level()) :: Plug.Conn.t()
  def call(conn, :public), do: public(conn, Admission.route_method(conn), conn.path_info)

  def call(conn, _level) do
    with {:ok, subject, conn} <- Admission.admit(conn),
         {:ok, path} <- decode(conn.path_info) do
      serve(conn, Admission.route_method(conn), path, subject)
    else
      :error -> Response.problem(conn, :invalid_request)
      {:error, reason} -> Response.problem(conn, reason)
    end
  end

  # An account stored under a name that is not text, from before names were checked, can still be named here, to
  # be deleted. Everything else is named by text.
  defp decode(["users" | _rest] = segments), do: decode(segments, &Admission.unescape/1)
  defp decode(segments), do: decode(segments, &Admission.decode_segment/1)

  defp decode(segments, decoder) do
    Enum.reduce_while(Enum.reverse(segments), {:ok, []}, fn raw, {:ok, acc} ->
      case decoder.(raw) do
        {:ok, segment} -> {:cont, {:ok, [segment | acc]}}
        :error -> {:halt, :error}
      end
    end)
  end

  defp public(conn, "GET", ["csrf"]), do: Login.csrf(conn)
  defp public(conn, "POST", ["login"]), do: Login.login(conn, :browser)
  defp public(conn, "POST", ["token"]), do: Login.login(conn, :token)
  defp public(conn, "POST", ["logout"]), do: Login.logout(conn)
  defp public(conn, "GET", ["health"]), do: Probes.health(conn)
  defp public(conn, "GET", ["ready"]), do: Probes.ready(conn)

  defp serve(conn, "GET", ["metrics"], _subject), do: Exposition.metrics(conn)
  defp serve(conn, "GET", ["topic"], _subject), do: Exposition.topic(conn)
  defp serve(conn, "GET", ["rate_limits"], _subject), do: Exposition.rate_limits(conn)
  defp serve(conn, "GET", ["policies"], _subject), do: respond(conn, policies())
  defp serve(conn, "GET", ["topics", topic, "policy"], _subject), do: respond(conn, PoliciesView.topic(topic))
  defp serve(conn, method, ["users" | path], subject), do: Users.call(conn, method, path, subject)

  defp policies, do: with({:ok, policies} <- PoliciesView.list(), do: {:ok, %{"policies" => policies}})

  defp respond(conn, {:ok, body}), do: Response.json(conn, 200, Map.put(body, "s", "ok"))
  defp respond(conn, {:error, reason}), do: Response.problem(conn, reason)
end
