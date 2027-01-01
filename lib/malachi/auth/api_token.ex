defmodule Malachi.Auth.ApiToken do
  @moduledoc """
  The rules of an **API token**, the long-lived, read-only HTTP credential of a machine (a scraper, a CI
  job, an agent). Pure: the token's record is replicated by `Malachi.Auth.UserRegistry`, written through
  `Malachi.Auth`, and turned into a caller by `Malachi.Console.Access`, which is where read-only is enforced.

  A token is `mlc_` followed by 43 base64url characters (32 random bytes), 47 characters in all. The prefix
  lets a secret scanner recognize a leaked one. The length is checked with it because a login session is 43
  base64url characters, one of which can start with `mlc_` by chance and must still be read as a session.

  Only the SHA-256 of a token is ever stored, and it is the key the token is looked up by. A slow password
  hash would add nothing: the secret carries 256 random bits, so there is no dictionary to run against it.

  The name alphabet and the longest lifetime are checked inside the replicated `apply/3`. They are **frozen
  at machine version 16**: members that disagreed on them would accept different commands from the same log
  and diverge. Changing either one is a new command shape (`Malachi.Cluster.MachineVersion`).
  """

  @prefix "mlc_"
  @random_bytes 32
  @hash_bytes 32
  @digest_bytes 16
  @shape ~r/\Amlc_[A-Za-z0-9_-]{43}\z/

  # Frozen at machine version 16, see the moduledoc.
  @name ~r/\A[A-Za-z0-9._-]{1,64}\z/
  @max_ttl_ms 3650 * 86_400_000

  @ttl ~r/\A([1-9][0-9]{0,8})([mhd])\z/
  @unit_ms %{"m" => 60_000, "h" => 3_600_000, "d" => 86_400_000}

  @typedoc "The token itself, shown once to whoever creates it and never stored."
  @type secret :: String.t()
  @typedoc "The SHA-256 of a token, 32 raw bytes."
  @type hash :: <<_::256>>

  @doc "A new random token and the hash to store for it."
  @spec generate() :: {secret(), hash()}
  def generate do
    secret = @prefix <> Base.url_encode64(:crypto.strong_rand_bytes(@random_bytes), padding: false)
    {secret, hash(secret)}
  end

  @doc "The SHA-256 of a presented credential."
  @spec hash(String.t()) :: hash()
  def hash(secret), do: :crypto.hash(:sha256, secret)

  @doc """
  The public name of a credential: the first 128 bits of its hash, as printed by `/rate_limits`, the audit
  log and the token list, so the three can be matched. It cannot be turned back into the credential.
  """
  @spec digest(hash()) :: String.t()
  def digest(hash), do: hash |> binary_part(0, @digest_bytes) |> Base.url_encode64(padding: false)

  @doc "Whether a presented credential has the shape of an API token (it says nothing about validity)."
  @spec api_token?(term()) :: boolean()
  def api_token?(credential), do: is_binary(credential) and credential =~ @shape

  @doc "Whether `hash` can be a token's hash."
  @spec valid_hash?(term()) :: boolean()
  def valid_hash?(hash), do: is_binary(hash) and byte_size(hash) == @hash_bytes

  @doc "Whether `name` can name a token: 1 to 64 letters, digits, `.`, `_` or `-`."
  @spec valid_name?(term()) :: boolean()
  def valid_name?(name), do: is_binary(name) and name =~ @name

  @doc "Whether `ttl_ms` can be a token's lifetime: `nil` (never expires) or up to 3650 days."
  @spec valid_ttl?(term()) :: boolean()
  def valid_ttl?(nil), do: true
  def valid_ttl?(ttl_ms), do: is_integer(ttl_ms) and ttl_ms > 0 and ttl_ms <= @max_ttl_ms

  @doc """
  Whether a token that expires at `expires_at` (`nil` for never) is expired at `now`, both in ms.

      iex> Malachi.Auth.ApiToken.expired?(nil, 1_000)
      false
      iex> Malachi.Auth.ApiToken.expired?(1_000, 1_000)
      true
  """
  @spec expired?(integer() | nil, integer()) :: boolean()
  def expired?(nil, _now), do: false
  def expired?(expires_at, now), do: now >= expires_at

  @doc """
  Parses a lifetime written as minutes, hours or days into ms.

      iex> Malachi.Auth.ApiToken.parse_ttl("90d")
      {:ok, 7_776_000_000}
      iex> Malachi.Auth.ApiToken.parse_ttl("0d")
      :error
  """
  @spec parse_ttl(String.t()) :: {:ok, pos_integer()} | :error
  def parse_ttl(text) do
    with [_all, count, unit] <- Regex.run(@ttl, text),
         ttl_ms = String.to_integer(count) * @unit_ms[unit],
         true <- valid_ttl?(ttl_ms) do
      {:ok, ttl_ms}
    else
      _invalid -> :error
    end
  end
end
