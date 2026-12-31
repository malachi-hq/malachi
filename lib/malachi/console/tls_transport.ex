defmodule Malachi.Console.TLSTransport do
  @moduledoc """
  The transport of the console's listener when it serves HTTPS: Thousand Island's own TLS transport, with what a
  handshake with an unknown client needs around it.

    * The connection is counted against its address (`Malachi.Console.ConnectionCap`) **before** the handshake.
      `Malachi.Console.HeaderDeadline` counts it only once the handshake is done, and a client that opens connections
      and never finishes one would hold the whole listener until then. Counting twice is harmless: a process holds one
      slot. The handshake itself is bounded by `:handshake_timeout`, which `Malachi.Console.Endpoint` sets.
    * A plain HTTP request on this port is refused, since answering it would teach a client to send its password in the
      clear. The node says so in its log, at most once a minute, because the usual cause is a proxy or a probe nobody
      moved to HTTPS and the client only sees a broken connection. Not for this machine's own address: the image's
      health check tries HTTP first, on every node.

  After refusing a handshake Erlang gives the client up to five seconds to read the alert and close, and the
  connection stays counted meanwhile.
  """

  @behaviour ThousandIsland.Transport

  alias Malachi.Console.ConnectionCap
  alias Malachi.HTTP.Limits
  alias Malachi.I18n
  alias Malachi.IPAddress
  alias Malachi.LogThrottle
  alias ThousandIsland.Transports.SSL

  require Logger

  @warning_interval_ms 60_000

  @impl true
  def handshake(socket), do: handshake(socket, Limits.recv_timeout_ms())

  @impl true
  def handshake(socket, timeout) do
    peer = SSL.peername(socket)

    case ConnectionCap.admit_peer(peer) do
      :ok -> socket |> SSL.handshake(timeout) |> tap(&warn_on_plain_http(&1, peer))
      :refused -> {:error, :too_many_connections_from_address}
    end
  end

  @doc false
  # Public so a test can say who the peer was: a refusal of this machine's own address is not logged.
  def warn_on_plain_http({:error, {:tls_alert, {:unexpected_message, description}}}, {:ok, {address, _port}}) do
    if plain_http?(description) and not loopback?(address) and
         LogThrottle.claim?(plain_http_warning_key(), @warning_interval_ms) do
      Logger.warning(I18n.t(:console_plain_http_refused, address: IPAddress.format(address)))
    end
  end

  def warn_on_plain_http(_result, _peer), do: :ok

  @doc """
  Whether the text of a TLS alert says that the client opened with an HTTP request. Erlang describes the first byte
  it could not take as a record, which in HTTP is the first letter of the method.

      iex> Malachi.Console.TLSTransport.plain_http?(~c"TLS server: In state hello ... {unsupported_record_type,71}")
      true

      iex> Malachi.Console.TLSTransport.plain_http?(~c"TLS server: In state hello ... {unsupported_record_type,0}")
      false

  """
  @spec plain_http?(charlist()) :: boolean()
  def plain_http?(description) do
    case Regex.run(~r/unsupported_record_type,(\d+)/, to_string(description)) do
      [_match, byte] -> String.to_integer(byte) in ?A..?Z
      nil -> false
    end
  end

  @doc "Whether `address` is this machine's own."
  @spec loopback?(:inet.ip_address()) :: boolean()
  def loopback?(address) do
    case ConnectionCap.key(address) do
      {127, _, _, _} -> true
      _other -> address == {0, 0, 0, 0, 0, 0, 0, 1}
    end
  end

  @doc false
  # Public so a test can forget the last warning.
  def plain_http_warning_key, do: {__MODULE__, :plain_http_warning}

  @impl true
  defdelegate listen(port, options), to: SSL
  @impl true
  defdelegate accept(listener_socket), to: SSL
  @impl true
  defdelegate upgrade(socket, options), to: SSL
  @impl true
  defdelegate controlling_process(socket, pid), to: SSL
  @impl true
  defdelegate recv(socket, length, timeout), to: SSL
  @impl true
  defdelegate send(socket, data), to: SSL
  @impl true
  defdelegate sendfile(socket, filename, offset, length), to: SSL
  @impl true
  defdelegate getopts(socket, options), to: SSL
  @impl true
  defdelegate setopts(socket, options), to: SSL
  @impl true
  defdelegate shutdown(socket, way), to: SSL
  @impl true
  defdelegate close(socket), to: SSL
  @impl true
  defdelegate sockname(socket), to: SSL
  @impl true
  defdelegate peername(socket), to: SSL
  @impl true
  defdelegate peercert(socket), to: SSL
  @impl true
  defdelegate secure?(), to: SSL
  @impl true
  defdelegate getstat(socket), to: SSL
  @impl true
  defdelegate negotiated_protocol(socket), to: SSL
  @impl true
  defdelegate connection_information(socket), to: SSL
end
