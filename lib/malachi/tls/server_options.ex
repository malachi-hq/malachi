defmodule Malachi.TLS.ServerOptions do
  @moduledoc """
  The TLS options every listener of the node serves with: one certificate, one set of protocol versions and
  ciphers, set by the `MALACHI_TLS_*` variables, so the client protocol and the console cannot come to differ.

  Whether a client is asked for a certificate is not here: it belongs to the client protocol
  (`Malachi.TCPAcceptorPool`), and the console never asks for one.
  """

  @default_certfile "priv/cert/server.crt"
  @default_keyfile "priv/cert/server.key"

  @doc """
  The options, for `:ssl.listen/2`. The paths are absolute, since `Plug.SSL` refuses a relative one.

  The CA file, when there is one, is here for the chain the server presents: a certificate file with the leaf alone
  has its intermediates read from there.
  """
  @spec listener() :: [:ssl.tls_server_option()]
  def listener do
    versions = Application.get_env(:malachi, :tls_versions, [:"tlsv1.3", :"tlsv1.2"])

    [
      certfile: file(:tls_certfile, @default_certfile),
      keyfile: file(:tls_keyfile, @default_keyfile),
      versions: versions,
      ciphers: Enum.flat_map(versions, &:ssl.cipher_suites(:default, &1)),
      honor_cipher_order: true
    ] ++ tls_1_2(versions) ++ ca()
  end

  # The options TLS 1.3 has no use for, and which OTP refuses to listen with when 1.3 is the only version.
  # Renegotiation is refused: a client that wants new keys opens a new connection.
  defp tls_1_2(versions) do
    if :"tlsv1.2" in versions,
      do: [secure_renegotiate: true, client_renegotiation: false, reuse_sessions: true],
      else: []
  end

  defp ca do
    case Application.get_env(:malachi, :tls_cacertfile) do
      nil -> []
      path -> [cacertfile: Path.expand(path)]
    end
  end

  # `config/runtime.exs` sets the key to nil when the variable is absent, so the default is taken for nil too.
  defp file(key, default), do: Path.expand(Application.get_env(:malachi, key) || default)
end
