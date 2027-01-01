defmodule Malachi.HTTP.SecurityHeaders do
  @moduledoc """
  Security headers for every response of the HTTP endpoint (`Malachi.Console.Router`).

  Implements defense-in-depth security controls:
  - Content Security Policy (CSP)
  - HTTP Strict Transport Security (HSTS)
  - X-Frame-Options (clickjacking prevention)
  - X-Content-Type-Options (MIME sniffing prevention)
  - X-XSS-Protection
  - Referrer-Policy
  - Permissions-Policy (powerful browser features)
  - CORS (Cross-Origin Resource Sharing)
  """

  alias Malachi.HTTP.Scheme

  # The console's own JavaScript only issues fetch calls, so it needs none of these
  # browser features. Denying every one of them keeps an injected script from reaching the camera, the
  # credential API or geolocation on the console's origin. Deprecated names (interest-cohort) are left
  # out on purpose: browsers that dropped them answer with an unrecognized-feature console warning.
  @permissions_policy Enum.map_join(
                        ~w(accelerometer autoplay camera display-capture encrypted-media fullscreen
                           geolocation gyroscope magnetometer microphone midi payment
                           picture-in-picture publickey-credentials-get screen-wake-lock usb
                           xr-spatial-tracking),
                        ", ",
                        &"#{&1}=()"
                      )

  @doc """
  The security headers for a response to `request_path`, as `{name, value}` tuples with lowercase
  names, which is the shape `Plug.Conn` takes.

  The CSP comes from `build_csp_header/0`, HSTS from `build_hsts_header/0`, and CORS from
  `build_cors_headers/2`.

  ## Examples

      iex> headers = Malachi.HTTP.SecurityHeaders.headers("/")
      iex> List.keyfind(headers, "x-frame-options", 0)
      {"x-frame-options", "DENY"}

  """
  @spec headers(String.t(), String.t() | nil) :: [{String.t(), String.t()}]
  def headers(request_path, request_origin \\ nil) do
    base_headers = [
      {"x-content-type-options", "nosniff"},
      {"x-frame-options", "DENY"},
      {"x-xss-protection", "1; mode=block"},
      {"referrer-policy", "no-referrer"},
      {"permissions-policy", @permissions_policy}
    ]

    base_headers ++ build_csp_header() ++ build_hsts_header() ++ build_cors_headers(request_path, request_origin)
  end

  # Nothing loads unless its kind is listed, and only from the node itself. No 'unsafe-inline' and no
  # 'unsafe-eval': the console's script and stylesheet are files of their own, and it writes no inline block, no
  # inline handler and no style attribute in markup. The last four directives have no fallback to default-src, so
  # each is spelled out: no page may be framed (frame-ancestors, the CSP form of X-Frame-Options: DENY), a form may
  # only post back to the node (form-action), an injected <base> cannot move relative URLs (base-uri), and no plugin
  # content loads (object-src).
  @default_csp "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; font-src 'self'; " <>
                 "connect-src 'self'; frame-ancestors 'none'; form-action 'self'; base-uri 'none'; object-src 'none'"

  # Source keywords that let injected markup run or style the page. Matched case-insensitively, as browsers do.
  @weak_keywords ["'unsafe-inline'", "'unsafe-eval'", "'unsafe-hashes'"]

  @doc """
  The Content-Security-Policy sent when `MALACHI_DASHBOARD_CSP` is not set.

  ## Examples

      iex> Malachi.HTTP.SecurityHeaders.default_csp()
      "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; font-src 'self'; connect-src 'self'; frame-ancestors 'none'; form-action 'self'; base-uri 'none'; object-src 'none'"

  """
  @spec default_csp() :: String.t()
  def default_csp, do: @default_csp

  @doc """
  The operator's policy from `:dashboard_csp` (`MALACHI_DASHBOARD_CSP`), or `nil` when there is none. A value
  that is empty or only whitespace counts as none: sent as is it would be an empty header, which is no policy at
  all, the opposite of what anyone setting the variable wants.
  """
  @spec csp_override() :: String.t() | nil
  def csp_override do
    case Application.get_env(:malachi, :dashboard_csp) do
      csp when is_binary(csp) -> if String.trim(csp) == "", do: nil, else: csp
      _unset -> nil
    end
  end

  @doc """
  Whether `csp` allows any of `'unsafe-inline'`, `'unsafe-eval'` or `'unsafe-hashes'`, in any letter case.
  `Malachi.Console.Endpoint` warns at boot when the operator's policy does.

  ## Examples

      iex> Malachi.HTTP.SecurityHeaders.weak_csp?("script-src 'self' 'UNSAFE-INLINE'")
      true

      iex> Malachi.HTTP.SecurityHeaders.weak_csp?(Malachi.HTTP.SecurityHeaders.default_csp())
      false

  """
  @spec weak_csp?(String.t()) :: boolean()
  def weak_csp?(csp) do
    lowered = String.downcase(csp)
    Enum.any?(@weak_keywords, &String.contains?(lowered, &1))
  end

  @doc """
  Builds the Content-Security-Policy header: the operator's policy when `csp_override/0` has one, otherwise
  `default_csp/0`, which allows nothing inline.
  """
  def build_csp_header do
    [{"content-security-policy", csp_override() || @default_csp}]
  end

  @doc """
  Builds HTTP Strict Transport Security header.

  Only included when the browser arrives over HTTPS (`Malachi.HTTP.Scheme.https?/0`), since browsers ignore it
  otherwise. It tells them to use nothing else for the given time (a year by default), on **every port of the host
  name**, and `includeSubDomains`, off by default, extends that to names the node knows nothing about.
  """
  def build_hsts_header do
    hsts_enabled = Application.get_env(:malachi, :hsts_enabled, true)

    if Scheme.https?() and hsts_enabled do
      max_age = Application.get_env(:malachi, :hsts_max_age, 31_536_000)
      include_subdomains = Application.get_env(:malachi, :hsts_include_subdomains, false)

      hsts_value =
        if include_subdomains do
          "max-age=#{max_age}; includeSubDomains"
        else
          "max-age=#{max_age}"
        end

      [{"strict-transport-security", hsts_value}]
    else
      []
    end
  end

  @doc """
  Builds CORS headers for API endpoints.

  CORS is only enabled for `/metrics`, and only when explicitly configured. With the default
  wildcard whitelist every origin gets `*`; with an explicit whitelist the request's own `Origin` is echoed
  back, and only when it is listed, since `Access-Control-Allow-Origin` accepts a single origin. An origin
  outside the whitelist (or a request with no `Origin`) gets no allow header, which the browser reads as not
  allowed, but still gets `Vary: origin` so a cache cannot reuse that denial for a whitelisted origin.

  Returns a list of `{name, value}` tuples, empty when CORS does not apply at all. The real responses and the
  `OPTIONS` preflight both take their headers from `headers/2`, so a preflight can never advertise a permission
  the actual request would not receive, and it carries the rest of the security headers like any other response.

  ## Configuration

      export MALACHI_DASHBOARD_CORS_ENABLED=true
      export MALACHI_DASHBOARD_CORS_ORIGINS="https://app.example.com,https://admin.example.com"
  """
  def build_cors_headers(request_path, request_origin \\ nil) do
    if request_path == "/metrics" and Application.get_env(:malachi, :dashboard_cors_enabled, false) do
      origins = Application.get_env(:malachi, :dashboard_cors_origins, ["*"])

      cors_headers_for(origins, allowed_origin(origins, request_origin))
    else
      []
    end
  end

  defp cors_headers_for(origins, allowed) do
    # Under a wildcard every origin gets the same answer, so the response does not vary. Under an explicit
    # whitelist it does, and `Vary` has to be there even when the origin is refused: otherwise a cache can
    # store the header-less denial and later replay it to a whitelisted origin.
    vary = if "*" in origins, do: [], else: [{"vary", "origin"}]

    allow =
      case allowed do
        nil ->
          []

        origin ->
          [
            {"access-control-allow-origin", origin},
            {"access-control-allow-methods", "GET, OPTIONS"},
            {"access-control-allow-headers", "Authorization, Content-Type"},
            {"access-control-max-age", "86400"}
          ]
      end

    allow ++ vary
  end

  # A wildcard whitelist answers "*" to everyone. Otherwise the request's own Origin is echoed back, and only
  # when it is whitelisted: `Access-Control-Allow-Origin` takes a single origin, so listing several of them
  # (the previous behavior) produced a header browsers reject, which silently broke a multi-origin whitelist.
  # nil means not allowed: no Origin on the request, or one outside the list.
  defp allowed_origin(origins, request_origin) do
    cond do
      "*" in origins -> "*"
      request_origin in origins -> request_origin
      true -> nil
    end
  end
end
