defmodule Malachi.Dashboard.LoginGuard do
  @moduledoc """
  The checks that keep another site from logging a browser in to the dashboard (login CSRF).

  `POST /login` is the browser's login: it answers with the `malachi_token` session cookie and nothing a
  script can read. A page on another site that makes the victim's browser send that request would leave the
  browser signed in as the attacker, so the request has to prove it came from the dashboard's own login
  page. Three checks do that, each enough on its own against a browser that follows the standards:

    1. **Media type.** The body must be sent as `application/json`. A cross-site form can only send
       `application/x-www-form-urlencoded`, `multipart/form-data` or `text/plain`; anything else needs a
       CORS preflight, and the dashboard grants none on `/login`.
    2. **Fetch metadata.** A browser that sends `Sec-Fetch-Site` and names another site (`cross-site`) or a
       sibling subdomain (`same-site`) is refused. Clients that send no such header (scripts) pass, which is
       why this check is a second layer and not the only one.
    3. **Double-submit token.** `GET /login` sets a fresh random value both in the `csrf_token` field of the
       form and in a cookie that is `HttpOnly` and `SameSite=Strict`. The login must carry the same value in
       both. Another site can neither read the field nor set the cookie, and the check needs no server
       state, so a page served by one node and a login sent to another agree.

  Scripts and API clients do not use this route: `POST /token` takes the same credentials and returns a
  Bearer token, and sets no cookie, so forging it from another site gains the attacker nothing it can read.
  `POST /token` still requires the JSON media type (check 1), so both routes read their bodies the same way.

  Checks 1 and 2 (`check_headers/1`) also guard every mutation of the console (`Malachi.Console.Mutation`),
  where the credential is a cookie a browser sends on its own as well as a Bearer token.
  """

  @field "csrf_token"
  @plain_cookie "malachi_csrf"
  # The __Host- prefix makes a browser refuse the cookie unless it is Secure, has Path=/ and no Domain, so a
  # sibling subdomain cannot plant one. It needs Secure, so it is only used when the session cookie is.
  @host_cookie "__Host-malachi_csrf"
  @token_bytes 32
  @refused_fetch_sites ["cross-site", "same-site"]

  @typedoc "Why a login request was refused before its credentials were looked at."
  @type refusal :: :unsupported_media_type | :csrf_rejected

  @doc "The name of the form field that carries the token."
  @spec field() :: String.t()
  def field, do: @field

  @doc """
  A fresh token: #{@token_bytes} random bytes, base64url without padding, so it fits in a cookie and an
  HTML attribute without escaping.

  ## Examples

      iex> token = Malachi.Dashboard.LoginGuard.new_token()
      iex> byte_size(token)
      43
      iex> token =~ ~r/\\A[A-Za-z0-9_-]+\\z/
      true

  """
  @spec new_token() :: String.t()
  def new_token, do: @token_bytes |> :crypto.strong_rand_bytes() |> Base.url_encode64(padding: false)

  @doc """
  The cookie's name: `#{@host_cookie}` when cookies are marked `Secure`, `#{@plain_cookie}` otherwise.

  ## Examples

      iex> Malachi.Dashboard.LoginGuard.cookie_name(true)
      "__Host-malachi_csrf"

      iex> Malachi.Dashboard.LoginGuard.cookie_name(false)
      "malachi_csrf"

  """
  @spec cookie_name(boolean()) :: String.t()
  def cookie_name(true), do: @host_cookie
  def cookie_name(false), do: @plain_cookie

  @doc """
  The `Set-Cookie` value that hands `token` to the browser with the login page.

  ## Examples

      iex> Malachi.Dashboard.LoginGuard.set_cookie("abc", false)
      "malachi_csrf=abc; HttpOnly; Path=/; SameSite=Strict"

      iex> Malachi.Dashboard.LoginGuard.set_cookie("abc", true)
      "__Host-malachi_csrf=abc; HttpOnly; Path=/; SameSite=Strict; Secure"

  """
  @spec set_cookie(String.t(), boolean()) :: String.t()
  def set_cookie(token, secure?) do
    "#{cookie_name(secure?)}=#{token}; HttpOnly; Path=/; SameSite=Strict#{if secure?, do: "; Secure", else: ""}"
  end

  @doc """
  Whether the request's `content-type` names `application/json`, in any letter case and with or without
  parameters such as `charset`. `headers` is the request's header map with lowercase names.

  ## Examples

      iex> Malachi.Dashboard.LoginGuard.json?(%{"content-type" => "Application/JSON; charset=utf-8"})
      true

      iex> Malachi.Dashboard.LoginGuard.json?(%{"content-type" => "text/plain"})
      false

      iex> Malachi.Dashboard.LoginGuard.json?(%{})
      false

  """
  @spec json?(map()) :: boolean()
  def json?(headers) do
    case Map.get(headers, "content-type") do
      value when is_binary(value) ->
        value |> String.split(";", parts: 2) |> hd() |> String.trim() |> String.downcase() == "application/json"

      _absent ->
        false
    end
  end

  @doc """
  Checks 1 and 2, which need only the headers, so the body of a refused request is never read.

  ## Examples

      iex> Malachi.Dashboard.LoginGuard.check_headers(%{"content-type" => "application/json"})
      :ok

      iex> Malachi.Dashboard.LoginGuard.check_headers(%{"content-type" => "text/plain"})
      {:error, :unsupported_media_type}

      iex> Malachi.Dashboard.LoginGuard.check_headers(%{"content-type" => "application/json", "sec-fetch-site" => "cross-site"})
      {:error, :csrf_rejected}

  """
  @spec check_headers(map()) :: :ok | {:error, refusal()}
  def check_headers(headers) do
    cond do
      not json?(headers) -> {:error, :unsupported_media_type}
      cross_site?(headers) -> {:error, :csrf_rejected}
      true -> :ok
    end
  end

  defp cross_site?(headers) do
    case Map.get(headers, "sec-fetch-site") do
      value when is_binary(value) -> String.downcase(String.trim(value)) in @refused_fetch_sites
      _absent -> false
    end
  end

  @doc """
  Check 3: the `csrf_token` of the decoded `body` matches the cookie the login page set. Both must be
  present and non-empty, and they are compared in constant time.

  ## Examples

      iex> headers = %{"cookie" => "malachi_csrf=abc; other=1"}
      iex> Malachi.Dashboard.LoginGuard.check_token(headers, %{"csrf_token" => "abc"}, false)
      :ok
      iex> Malachi.Dashboard.LoginGuard.check_token(headers, %{"csrf_token" => "abd"}, false)
      {:error, :csrf_rejected}
      iex> Malachi.Dashboard.LoginGuard.check_token(headers, %{}, false)
      {:error, :csrf_rejected}

  """
  @spec check_token(map(), map(), boolean()) :: :ok | {:error, :csrf_rejected}
  def check_token(headers, body, secure?) do
    with sent when is_binary(sent) and sent != "" <- Map.get(body, @field),
         stored when is_binary(stored) and stored != "" <- cookie_value(headers, cookie_name(secure?)),
         true <- byte_size(sent) == byte_size(stored) and :crypto.hash_equals(sent, stored) do
      :ok
    else
      _refused -> {:error, :csrf_rejected}
    end
  end

  # The value of the cookie `name` in the request's Cookie header, or nil. A browser sends each cookie once;
  # if a name appears twice the first one counts, as RFC 6265 orders the more specific path first.
  defp cookie_value(headers, name) do
    case Map.get(headers, "cookie") do
      cookie when is_binary(cookie) ->
        cookie
        |> String.split(";")
        |> Enum.find_value(fn pair ->
          case pair |> String.trim() |> String.split("=", parts: 2) do
            [^name, value] -> String.trim(value)
            _other -> nil
          end
        end)

      _absent ->
        nil
    end
  end
end
