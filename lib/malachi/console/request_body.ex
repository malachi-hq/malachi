defmodule Malachi.Console.RequestBody do
  @moduledoc """
  The one reader of request bodies on the HTTP endpoint: the login (`Malachi.Console.Login`), the user routes
  (`Malachi.Console.Users`) and every mutation (`Malachi.Console.Mutation`).

  At most #{64 * 1024} bytes, with the length stated: a `content-length` above that is refused before anything
  is read, and so is a chunked body, whose pieces each restart the server's wait for the next and would let a
  body sent a byte at a time hold the connection for hours. The stated length is read in pieces against a
  deadline for the whole of it (`Malachi.HTTP.Limits.recv_timeout_ms/0`), so it cannot hold the connection
  longer than headers may. The body must be a JSON object; an empty one is `{}`.
  """

  import Plug.Conn

  alias Malachi.HTTP.Limits

  @max_body_bytes 64 * 1024
  @read_length 16 * 1024

  @doc "The largest request body that is read, in bytes."
  @spec max_bytes() :: pos_integer()
  def max_bytes, do: @max_body_bytes

  @doc """
  Reads the body of `conn` as a JSON object: `{:ok, map, conn}`, or `{:error, reason, conn}` with
  `:length_required`, `:payload_too_large`, `:request_timeout` or `:invalid_request`.
  """
  @spec read_json(Plug.Conn.t()) :: {:ok, map(), Plug.Conn.t()} | {:error, atom(), Plug.Conn.t()}
  def read_json(conn) do
    with {:ok, conn} <- check_length(conn),
         {:ok, raw, conn} <- read_all(conn, [], 0, System.monotonic_time(:millisecond) + Limits.recv_timeout_ms()) do
      decode(raw, conn)
    end
  end

  defp check_length(conn) do
    case get_req_header(conn, "content-length") do
      [] ->
        if get_req_header(conn, "transfer-encoding") == [], do: {:ok, conn}, else: {:error, :length_required, conn}

      [value | _rest] ->
        case Integer.parse(value) do
          {length, ""} when length > @max_body_bytes -> {:error, :payload_too_large, conn}
          {length, ""} when length >= 0 -> {:ok, conn}
          _malformed -> {:error, :invalid_request, conn}
        end
    end
  end

  defp read_all(conn, acc, size, deadline) do
    remaining = deadline - System.monotonic_time(:millisecond)

    if remaining <= 0 do
      {:error, :request_timeout, conn}
    else
      case read_piece(conn, remaining) do
        {:ok, data, conn} -> collect(conn, [acc, data], size + byte_size(data), :done, deadline)
        {:more, data, conn} -> collect(conn, [acc, data], size + byte_size(data), :more, deadline)
        {:error, :timeout} -> {:error, :request_timeout, conn}
        {:error, _reason} -> {:error, :invalid_request, conn}
      end
    end
  end

  # Bandit raises rather than answers when a read times out, which would skip the refusal's audit entry and
  # its problem: the timeout is answered here like any other.
  defp read_piece(conn, remaining) do
    read_body(conn, length: @read_length, read_length: @read_length, read_timeout: remaining)
  rescue
    error in Bandit.HTTPError ->
      if error.plug_status == :request_timeout, do: {:error, :timeout}, else: reraise(error, __STACKTRACE__)
  end

  defp collect(conn, _acc, size, _state, _deadline) when size > @max_body_bytes, do: {:error, :payload_too_large, conn}
  defp collect(conn, acc, _size, :done, _deadline), do: {:ok, IO.iodata_to_binary(acc), conn}
  defp collect(conn, acc, size, :more, deadline), do: read_all(conn, acc, size, deadline)

  defp decode("", conn), do: {:ok, %{}, conn}

  defp decode(raw, conn) do
    case Jason.decode(raw) do
      {:ok, %{} = body} -> {:ok, body, conn}
      _not_an_object -> {:error, :invalid_request, conn}
    end
  end
end
