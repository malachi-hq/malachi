defmodule Malachi.Console.Response do
  @moduledoc """
  How the console's API (`Malachi.Console.Api`, `Malachi.Console.Mutation`) answers: a JSON body, or an
  `application/problem+json` one from `Malachi.HTTP.Problem`. Responses are about one operator and change
  with every role change, so nothing caches them (`cache-control: no-store`), and each halts the
  connection's pipeline.
  """

  import Plug.Conn

  alias Malachi.HTTP.Problem

  @doc "Sends `body` as JSON with `status`."
  @spec json(Plug.Conn.t(), pos_integer(), term()) :: Plug.Conn.t()
  def json(conn, status, body) do
    conn
    |> put_resp_header("content-type", "application/json")
    |> put_resp_header("cache-control", "no-store")
    |> send_resp(status, Jason.encode!(body))
    |> halt()
  end

  @doc """
  Sends the problem `Malachi.HTTP.Problem.from_error/1` classifies `error` as, with `members` added to its
  extension members. A refusal that left the request's body unread, or read in part, closes the connection:
  what is still on it would be taken for the next request.
  """
  @spec problem(Plug.Conn.t(), term(), map()) :: Plug.Conn.t()
  def problem(conn, error, members \\ %{}) do
    {_status, type, classified} = Problem.from_error(error)
    {status, headers, body} = Problem.build(type, Map.merge(classified, members))

    headers
    |> Enum.reduce(conn, fn {name, value}, acc -> put_resp_header(acc, String.downcase(name), value) end)
    |> put_resp_header("cache-control", "no-store")
    |> close_after(error)
    |> send_resp(status, body)
    |> halt()
  end

  defp close_after(conn, error) when error in [:payload_too_large, :request_timeout, :length_required],
    do: put_resp_header(conn, "connection", "close")

  defp close_after(conn, _error), do: conn
end
