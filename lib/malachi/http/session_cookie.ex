defmodule Malachi.HTTP.SessionCookie do
  @moduledoc """
  The `malachi_token` cookie a browser login sets: how it is written, how it is cleared, and the warnings
  about a `Secure` setting that does not match how the browser reached the node.

  `; Secure` comes from the node's own setting (`:dashboard_secure_cookie`, `MALACHI_DASHBOARD_SECURE_COOKIE`)
  and from nothing else. The HTTP listener serves plain HTTP, so it is reached over HTTPS only behind a proxy
  that terminates TLS, and that is a fact about the deployment which only the operator can state. Reading
  `:enable_tls`, the broker's switch for another port, would mark the cookie `Secure` over plain HTTP, which
  browsers refuse to store.

  `X-Forwarded-Proto` is read here to report, never to decide: nothing a client sends can change the policy.
  """

  alias Malachi.I18n

  require Logger

  @doc "Whether the cookies the node sets are marked `Secure`."
  @spec secure?() :: boolean()
  def secure?, do: Application.get_env(:malachi, :dashboard_secure_cookie, false)

  @doc "The `Set-Cookie` value that hands the session `token` to the browser."
  @spec set(String.t()) :: String.t()
  def set(token), do: "malachi_token=#{token}; HttpOnly; Path=/; SameSite=Strict#{secure_flag()}"

  @doc "The `Set-Cookie` value that makes the browser drop the session."
  @spec clear() :: String.t()
  def clear, do: "malachi_token=; HttpOnly; Path=/; SameSite=Strict; Max-Age=0#{secure_flag()}"

  defp secure_flag, do: if(secure?(), do: "; Secure", else: "")

  @doc """
  After a login, warns when the policy and the `x-forwarded-proto` of the request (`headers`, a map with
  lowercase names) disagree, in either direction. A proxy that forwards nothing is ordinary, so its absence
  stays silent.
  """
  @spec warn_on_proto_mismatch(map()) :: :ok
  def warn_on_proto_mismatch(headers) do
    case {secure?(), Map.get(headers, "x-forwarded-proto")} do
      {_same, nil} -> :ok
      {true, "https"} -> :ok
      {false, proto} when proto != "https" -> :ok
      {true, proto} -> Logger.warning(I18n.t(:dashboard_cookie_secure_over_plain, proto: proto))
      {false, _https} -> Logger.warning(I18n.t(:dashboard_cookie_plain_over_https))
    end
  end

  @doc """
  The one refusal a misconfigured cookie policy also causes: a browser drops the CSRF cookie when it is
  `Secure` and the page came over plain HTTP, so that login never reaches the success that would say so. The
  refusal comes before the login rate limit, from anyone, with a header the client sets itself, so the line is
  said at most once an interval (`:dashboard_csrf_warning_interval_ms`, a minute by default).
  """
  @spec warn_on_dropped_csrf_cookie(map()) :: :ok
  def warn_on_dropped_csrf_cookie(headers) do
    proto = Map.get(headers, "x-forwarded-proto")

    if secure?() and is_binary(proto) and proto != "https" and claim_csrf_warning() do
      Logger.warning(I18n.t(:dashboard_cookie_secure_over_plain, proto: proto))
    end

    :ok
  end

  # True when the interval since the last such warning has passed, and marks now as the last. Two refusals
  # racing may both win once; the bound is on the rate, not an exact count. :persistent_term is written at most
  # once an interval, so its global cost on update stays negligible.
  defp claim_csrf_warning do
    now = System.monotonic_time(:millisecond)
    interval = Application.get_env(:malachi, :dashboard_csrf_warning_interval_ms, 60_000)

    case :persistent_term.get(csrf_warning_key(), nil) do
      last when is_integer(last) and now - last < interval ->
        false

      _never_or_stale ->
        :persistent_term.put(csrf_warning_key(), now)
        true
    end
  end

  @doc false
  # Public so a test can forget the last warning.
  def csrf_warning_key, do: {__MODULE__, :csrf_proto_warning}
end
