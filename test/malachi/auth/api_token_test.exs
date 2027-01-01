defmodule Malachi.Auth.ApiTokenTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.Auth.ApiToken

  doctest ApiToken

  @day_ms 86_400_000

  describe "the credential" do
    test "is mlc_ and 43 base64url characters, different every time, stored as its SHA-256" do
      {secret, hash} = ApiToken.generate()

      assert "mlc_" <> random = secret
      assert byte_size(secret) == 47
      assert {:ok, <<_::256>>} = Base.url_decode64(random, padding: false)
      assert hash == :crypto.hash(:sha256, secret)
      assert ApiToken.hash(secret) == hash
      assert ApiToken.valid_hash?(hash)
      assert {other, _hash} = ApiToken.generate()
      assert other != secret
    end

    property "every generated token is recognized, and no 43 character session is" do
      check all(bytes <- StreamData.binary(length: 32)) do
        random = Base.url_encode64(bytes, padding: false)
        assert ApiToken.api_token?("mlc_" <> random)
        refute ApiToken.api_token?(random)
        # A session that happens to start with the prefix is still a session.
        refute ApiToken.api_token?("mlc_" <> binary_part(random, 4, 39))
      end
    end

    test "nothing of another length, prefix or alphabet is taken for one" do
      {"mlc_" <> random = secret, _hash} = ApiToken.generate()

      for other <- [
            secret <> "a",
            secret <> "\n",
            binary_part(secret, 0, 46),
            "MLC_" <> random,
            "mlc_" <> String.duplicate("+", 43),
            "mlc_" <> String.duplicate("a", 42) <> "=",
            "",
            <<255, 254>>,
            nil,
            :mlc_
          ] do
        refute ApiToken.api_token?(other), "took #{inspect(other)} for an API token"
      end
    end

    test "the digest is the first 128 bits of the hash, and says nothing more" do
      {secret, hash} = ApiToken.generate()
      digest = ApiToken.digest(hash)

      assert Base.url_decode64!(digest, padding: false) == binary_part(hash, 0, 16)
      refute secret =~ digest
    end

    test "valid_hash? takes 32 bytes and nothing else" do
      assert ApiToken.valid_hash?(<<0::256>>)
      for bad <- [<<0::248>>, <<0::264>>, <<0::255>>, "", nil, :hash], do: refute(ApiToken.valid_hash?(bad))
    end
  end

  # These two are evaluated inside the replicated apply/3. If this test has to change, the rule changed for
  # a log that is already written: that takes a new command shape at a new machine version.
  describe "the rules frozen at machine version 16" do
    test "a name is 1 to 64 letters, digits, dots, underscores or hyphens" do
      for good <- ["a", "A-z_0.9", "prometheus", String.duplicate("a", 64)], do: assert(ApiToken.valid_name?(good))

      for bad <- ["", String.duplicate("a", 65), "a b", "a/b", "a\n", "é", "a\"", <<255>>, nil, :name],
          do: refute(ApiToken.valid_name?(bad), "accepted #{inspect(bad)}")
    end

    test "a lifetime is nil, or 1 ms to 3650 days" do
      for good <- [nil, 1, 3650 * @day_ms], do: assert(ApiToken.valid_ttl?(good))
      for bad <- [0, -1, 3650 * @day_ms + 1, 1.5, "90d", :never], do: refute(ApiToken.valid_ttl?(bad))
    end
  end

  test "a token is expired from the very instant it expires at" do
    refute ApiToken.expired?(1_000, 999)
    assert ApiToken.expired?(1_000, 1_000)
    assert ApiToken.expired?(1_000, 1_001)
    refute ApiToken.expired?(nil, 9_999_999_999_999)
  end

  test "parse_ttl reads minutes, hours and days, and refuses everything else" do
    assert ApiToken.parse_ttl("30m") == {:ok, 30 * 60_000}
    assert ApiToken.parse_ttl("12h") == {:ok, 12 * 3_600_000}
    assert ApiToken.parse_ttl("3650d") == {:ok, 3650 * @day_ms}

    for bad <- ["", "90", "d", "0d", "-1d", "+1d", "1.5d", "90 d", "90d\n", "90D", "1w", "3651d", "999999999999d"],
        do: assert(ApiToken.parse_ttl(bad) == :error, "accepted #{inspect(bad)}")
  end
end
