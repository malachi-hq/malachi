defmodule Malachi.Console.ConnectionCap do
  @moduledoc """
  How many connections one address may hold open on the console endpoint, so a client with no credentials cannot
  take the whole listener and leave an orchestrator's `/health` unanswered.

  The bound is `:console_max_connections_per_ip`, 128 by default. An IPv6 client is counted by its /64, the
  block one host is given. A connection past the bound is closed unanswered, and counted in
  `malachi_connection_limit_blocked_total`.

  Behind a proxy, every client arrives from the proxy's address. The addresses in `:console_proxy_addresses` are
  therefore bounded by what the listener takes less one address's share, which leaves room for a client that
  does not come through the proxy.

  A connection that was admitted as a stream stops counting here (`release/0`): it has a bound of its own, by
  user (`Malachi.Console.Stream`).

  This bounds one address, not many: eight addresses holding their share fill the default listener.
  The port is an internal one.
  """

  alias Malachi.Console.Slots
  alias Malachi.Metrics

  @pool :connections
  @default_per_ip 128

  @doc "Counts the calling process as a connection from `address`, or refuses it."
  @spec admit(:inet.ip_address()) :: :ok | :refused
  def admit(address) do
    case Slots.take(@pool, key(address), %{key: bound(address)}) do
      {:error, :key} ->
        Metrics.increment_connection_limit_blocked()
        :refused

      # with nobody to count, the listener's bound is the one left, and the probes have to be answered
      _taken_or_uncounted ->
        :ok
    end
  end

  @doc """
  `admit/1` for what a socket answers when asked for its peer. One that cannot be read has already gone, which the
  connection finds out by itself.
  """
  @spec admit_peer({:ok, {:inet.ip_address() | term(), term()}} | {:error, term()}) :: :ok | :refused
  def admit_peer({:ok, {address, _port}}) when is_tuple(address), do: admit(address)
  def admit_peer(_gone), do: :ok

  @doc "Stops counting the calling connection."
  @spec release() :: :ok
  def release, do: Slots.give_back(@pool)

  @doc """
  What an address is counted under.

      iex> Malachi.Console.ConnectionCap.key({10, 0, 0, 7})
      {10, 0, 0, 7}

      iex> Malachi.Console.ConnectionCap.key({0x2001, 0xDB8, 1, 2, 3, 4, 5, 6})
      {0x2001, 0xDB8, 1, 2}

  An IPv4 client that reaches an IPv6 listener is the IPv4 address it is:

      iex> Malachi.Console.ConnectionCap.key({0, 0, 0, 0, 0, 0xFFFF, 0x0A00, 0x0007})
      {10, 0, 0, 7}

  """
  @spec key(:inet.ip_address()) :: tuple()
  def key({0, 0, 0, 0, 0, 0xFFFF, high, low}), do: {div(high, 256), rem(high, 256), div(low, 256), rem(low, 256)}
  def key({a, b, c, d, _e, _f, _g, _h}), do: {a, b, c, d}
  def key(address), do: address

  defp bound(address) do
    per_ip = Application.get_env(:malachi, :console_max_connections_per_ip, @default_per_ip)
    proxies = Application.get_env(:malachi, :console_proxy_addresses, [])

    if key(address) in Enum.map(proxies, &key/1),
      do: max(Application.get_env(:malachi, :console_max_connections, 1_024) - per_ip, per_ip),
      else: per_ip
  end
end
