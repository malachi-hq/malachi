defmodule Malachi.HTTP.Scheme do
  @moduledoc "Whether the node's HTTP listener serves HTTPS."

  @doc """
  Whether the listener itself terminates TLS (`:dashboard_tls`, which `Malachi.Config.dashboard_tls/2` settles from
  `MALACHI_DASHBOARD_TLS` and the node's own TLS).
  """
  @spec tls?() :: boolean()
  def tls?, do: Application.get_env(:malachi, :dashboard_tls, false)
end
