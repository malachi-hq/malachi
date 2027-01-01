defmodule Malachi.Console.Admission do
  @moduledoc """
  Asks `Malachi.Console.Access` whether a request on the HTTP endpoint may go on, for the routes under
  `/api/v1` (`Malachi.Console.Api`) and those outside it (`Malachi.Console.Root`), and holds what both need
  to read out of a request: a header, a path segment, the method a route is looked up by.
  """

  import Plug.Conn

  alias Malachi.Console.Access
  alias Malachi.IPAddress

  @doc """
  The subject behind `conn`, if it may reach the route its method and path name. The error is one
  `Malachi.HTTP.Problem.from_error/1` classifies. The credential and where it came from are kept in the
  connection (`origin/1`) for work that checks them again.
  """
  @spec admit(Plug.Conn.t()) :: {:ok, Access.subject(), Plug.Conn.t()} | {:error, term()}
  def admit(conn) do
    token = Access.token(header(conn, "authorization"), header(conn, "cookie"))
    origin = %{token: token, ip: IPAddress.format(conn.remote_ip), user_agent: header(conn, "user-agent") || ""}
    request = %{ip: origin.ip, user_agent: origin.user_agent, method: conn.method, path: conn.request_path}

    case Access.admit(token, Access.required_role(route_method(conn), conn.request_path), request) do
      {:ok, subject} ->
        {:ok, subject, put_private(conn, :malachi_console_origin, origin)}

      {:error, :api_rate_limit_exceeded, retry_after_ms, _digest, _user, _via} ->
        {:error, {:rate_limited, retry_after_ms}}

      {:error, :rate_limit_exceeded, retry_after_ms} ->
        {:error, {:rate_limited, retry_after_ms}}

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc "Where the admitted request came from."
  @spec origin(Plug.Conn.t()) :: Access.origin()
  def origin(conn), do: conn.private.malachi_console_origin

  @doc "The method a route is looked up by: a `HEAD` is a `GET` whose body the server does not send."
  @spec route_method(Plug.Conn.t()) :: String.t()
  def route_method(%Plug.Conn{method: "HEAD"}), do: "GET"
  def route_method(%Plug.Conn{method: method}), do: method

  @doc "The value of the first request header called `name` (lowercase), or `nil`."
  @spec header(Plug.Conn.t(), String.t()) :: String.t() | nil
  def header(conn, name), do: conn |> get_req_header(name) |> List.first()

  @doc """
  A path segment as the text it names. It arrives percent-encoded (`path_info` is not decoded). A malformed
  escape is refused (`unescape/1`), and so is a name that is not UTF-8, which no answer could carry back.

      iex> Malachi.Console.Admission.decode_segment("a%2Fb")
      {:ok, "a/b"}

      iex> Malachi.Console.Admission.decode_segment("a%zz")
      :error

      iex> Malachi.Console.Admission.decode_segment("%FF")
      :error

  """
  @spec decode_segment(String.t()) :: {:ok, String.t()} | :error
  def decode_segment(raw) do
    with {:ok, name} <- unescape(raw), do: if(String.valid?(name), do: {:ok, name}, else: :error)
  end

  @doc """
  The bytes a path segment names, text or not. `URI.decode/1` leaves a malformed escape such as `%zz` as it
  is, which would then be looked up as a name, so a `%` not followed by two hex digits is refused.

      iex> Malachi.Console.Admission.unescape("%FF")
      {:ok, <<0xFF>>}

      iex> Malachi.Console.Admission.unescape("50%")
      :error

  """
  @spec unescape(String.t()) :: {:ok, binary()} | :error
  def unescape(raw), do: if(raw =~ ~r/%(?![0-9A-Fa-f]{2})/, do: :error, else: {:ok, URI.decode(raw)})
end
