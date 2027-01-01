defmodule Malachi.HTTP.Scheme do
  @moduledoc """
  Whether HTTPS carries what the console sends, asked in one place, so the session cookie's `Secure`
  (`Malachi.HTTP.SessionCookie`) and the HSTS header (`Malachi.HTTP.SecurityHeaders`) cannot come to disagree.
  """

  @doc """
  Whether the listener itself terminates TLS (`:dashboard_tls`, which `Malachi.Config.dashboard_tls/2` settles from
  `MALACHI_DASHBOARD_TLS` and the node's own TLS).
  """
  @spec tls?() :: boolean()
  def tls?, do: Application.get_env(:malachi, :dashboard_tls, false)

  @doc """
  Whether a browser reaches the console over HTTPS: the listener serves it itself, or a proxy that terminates TLS
  stands in front of it, which only the operator can say (`:dashboard_secure_cookie`,
  `MALACHI_DASHBOARD_SECURE_COOKIE`). Nothing a client sends, `X-Forwarded-Proto` included, has a say.
  """
  @spec https?() :: boolean()
  def https?, do: tls?() or Application.get_env(:malachi, :dashboard_secure_cookie, false)
end
