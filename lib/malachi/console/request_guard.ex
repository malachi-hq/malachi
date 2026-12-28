defmodule Malachi.Console.RequestGuard do
  @moduledoc """
  What a request that changes state must prove about where it came from, before its body is read: the
  mutations of `/api/v1` (`Malachi.Console.Mutation`) and the user routes (`Malachi.Console.Users`) both ask
  here.

    1. **Host.** With authentication disabled, the request must address the node as `localhost` or by an IP
       literal (`host_allowed?/1`); anything else is `:host_rejected`. A page that reached the node through DNS
       rebinding has a name of its own as its host. This is not access control: whoever can reach the port can
       set the header.
    2. **Headers.** `Malachi.HTTP.LoginGuard.check_headers/1`: `application/json` only, which a cross-origin
       page cannot send without a preflight the node never grants, and `Sec-Fetch-Site` `cross-site` or
       `same-site` refused.
  """

  alias Malachi.Console.Access
  alias Malachi.HTTP.LoginGuard

  @doc "Whether `conn`, from `subject`, may go on to have its body read."
  @spec check(Plug.Conn.t(), Access.subject()) :: :ok | {:error, :host_rejected | LoginGuard.refusal()}
  def check(conn, subject) do
    with :ok <- check_host(conn, subject), do: LoginGuard.check_headers(headers(conn))
  end

  @doc "The request's headers as a map with lowercase names, the shape `Malachi.HTTP.LoginGuard` reads."
  @spec headers(Plug.Conn.t()) :: map()
  def headers(conn), do: Map.new(conn.req_headers)

  @doc """
  Whether `host` (the request's, without its port) may address a write while authentication is
  disabled: `localhost`, with or without a trailing dot and in any case, or an IP literal, which DNS
  rebinding cannot produce.

      iex> Malachi.Console.RequestGuard.host_allowed?("LOCALHOST.")
      true

      iex> Malachi.Console.RequestGuard.host_allowed?("[::1]")
      true

      iex> Malachi.Console.RequestGuard.host_allowed?("10.0.0.7")
      true

      iex> Malachi.Console.RequestGuard.host_allowed?("localhost.attacker.example")
      false

      iex> Malachi.Console.RequestGuard.host_allowed?("")
      false

  """
  @spec host_allowed?(String.t()) :: boolean()
  def host_allowed?(host) when is_binary(host) do
    name = host |> String.downcase() |> String.trim_trailing(".")
    name == "localhost" or ip_literal?(name)
  end

  defp check_host(_conn, %{authenticated: true}), do: :ok
  defp check_host(conn, _anonymous), do: if(host_allowed?(conn.host), do: :ok, else: {:error, :host_rejected})

  defp ip_literal?(name) do
    literal = name |> String.trim_leading("[") |> String.trim_trailing("]")
    match?({:ok, _address}, :inet.parse_strict_address(String.to_charlist(literal)))
  end
end
