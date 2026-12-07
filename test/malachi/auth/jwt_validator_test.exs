defmodule Malachi.Auth.JwtValidatorTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.Auth.JwtValidator
  alias Malachi.Test.JwtFixtures

  @issuer "https://idp.example"
  @audience "malachi"

  setup do
    {sign, verify} = JwtFixtures.rs256_keypair()
    config = %{signer: verify, issuer: @issuer, audience: @audience}
    now = System.system_time(:second)
    claims = %{"iss" => @issuer, "aud" => @audience, "sub" => "alice", "exp" => now + 300}
    {:ok, sign: sign, config: config, claims: claims, now: now}
  end

  describe "validate/2, happy path" do
    test "accepts a well-formed token and returns its claims", %{sign: sign, config: config, claims: claims} do
      token = JwtFixtures.sign(sign, claims)
      assert {:ok, decoded} = JwtValidator.validate(token, config)
      assert decoded["sub"] == "alice"
      assert decoded["iss"] == @issuer
    end
  end

  describe "validate/2, claim validation" do
    test "rejects an expired token", %{sign: sign, config: config, claims: claims, now: now} do
      token = JwtFixtures.sign(sign, %{claims | "exp" => now - 10})
      assert {:error, :token_expired} = JwtValidator.validate(token, config)
    end

    test "rejects a wrong issuer", %{sign: sign, config: config, claims: claims} do
      token = JwtFixtures.sign(sign, %{claims | "iss" => "https://evil.example"})
      assert {:error, :invalid_issuer} = JwtValidator.validate(token, config)
    end

    test "rejects a wrong audience", %{sign: sign, config: config, claims: claims} do
      token = JwtFixtures.sign(sign, %{claims | "aud" => "someone-else"})
      assert {:error, :invalid_audience} = JwtValidator.validate(token, config)
    end

    test "rejects a token with no exp claim (never-expiring tokens are not allowed)", %{
      sign: sign,
      config: config,
      claims: claims
    } do
      token = JwtFixtures.sign(sign, Map.delete(claims, "exp"))
      assert {:error, :missing_expiry} = JwtValidator.validate(token, config)
    end
  end

  # A token whose `exp` is present but not an integer has no usable expiry. It is rejected as
  # `:missing_expiry` whether joken refuses the value itself (a non-number, or a number in the past) or lets
  # it through to the validator's own integer check (a float in the future). `iss` and `aud` stay valid so
  # the reason cannot depend on which claim is checked first.
  describe "validate/2, malformed exp" do
    for {label, exp} <- [
          {"a numeric string", "9999999999"},
          {"a word", "soon"},
          {"null", nil},
          {"a boolean", true},
          {"an object", %{}},
          {"an array", []},
          {"an empty string", ""}
        ] do
      test "rejects an exp that is #{label} as :missing_expiry", %{sign: sign, config: config, claims: claims} do
        token = JwtFixtures.sign(sign, %{claims | "exp" => unquote(Macro.escape(exp))})
        assert {:error, :missing_expiry} = JwtValidator.validate(token, config)
      end
    end

    test "rejects a float exp in the future as :missing_expiry", %{sign: sign, config: config, claims: claims, now: now} do
      token = JwtFixtures.sign(sign, %{claims | "exp" => now + 300.5})
      assert {:error, :missing_expiry} = JwtValidator.validate(token, config)
    end

    test "rejects a float exp in the past as :missing_expiry", %{sign: sign, config: config, claims: claims, now: now} do
      token = JwtFixtures.sign(sign, %{claims | "exp" => now - 10.5})
      assert {:error, :missing_expiry} = JwtValidator.validate(token, config)
    end

    test "still reports an integer exp in the past as :token_expired", %{
      sign: sign,
      config: config,
      claims: claims,
      now: now
    } do
      token = JwtFixtures.sign(sign, %{claims | "exp" => now - 1})
      assert {:error, :token_expired} = JwtValidator.validate(token, config)
    end

    property "rejects any non-integer JSON value as exp with :missing_expiry", %{
      sign: sign,
      config: config,
      claims: claims,
      now: now
    } do
      check all(exp <- non_integer_json(now), max_runs: 50) do
        token = JwtFixtures.sign(sign, %{claims | "exp" => exp})
        assert {:error, :missing_expiry} = JwtValidator.validate(token, config)
      end
    end
  end

  describe "validate/2, signature attacks (security-critical)" do
    test "rejects a token signed by a different key", %{config: config, claims: claims} do
      {other_sign, _} = JwtFixtures.rs256_keypair()
      forged = JwtFixtures.sign(other_sign, claims)
      assert {:error, :invalid_signature} = JwtValidator.validate(forged, config)
    end

    test "rejects an unsigned alg:none token", %{config: config, claims: claims} do
      # Hand-crafted: header.payload. with an empty signature. Must never be trusted.
      b64 = fn map -> map |> Jason.encode!() |> Base.url_encode64(padding: false) end
      none_token = b64.(%{"alg" => "none", "typ" => "JWT"}) <> "." <> b64.(%{claims | "sub" => "admin"}) <> "."
      assert {:error, :invalid_signature} = JwtValidator.validate(none_token, config)
    end

    test "rejects an HS256/RS256 confusion token (HMAC using the public key as the secret)", %{
      config: config,
      claims: claims
    } do
      %Joken.Signer{} = verify = config.signer
      public_pem = verify.jwk |> JOSE.JWK.to_pem() |> elem(1)
      hs_signer = Joken.Signer.create("HS256", public_pem)
      confused = JwtFixtures.sign(hs_signer, claims)
      assert {:error, :invalid_signature} = JwtValidator.validate(confused, config)
    end

    test "rejects a malformed token", %{config: config} do
      assert {:error, :invalid_signature} = JwtValidator.validate("not.a.jwt", config)
    end
  end

  describe "validate/2, bad input" do
    test "rejects a non-binary token", %{config: config} do
      assert {:error, :invalid_token} = JwtValidator.validate(nil, config)
    end
  end

  describe "identity/2" do
    test "extracts the configured identity claim" do
      assert {:ok, "alice"} = JwtValidator.identity(%{"sub" => "alice"}, "sub")
      assert {:ok, "svc"} = JwtValidator.identity(%{"preferred_username" => "svc"}, "preferred_username")
    end

    test "rejects an absent or blank identity claim" do
      assert {:error, :missing_identity_claim} = JwtValidator.identity(%{"sub" => ""}, "sub")
      assert {:error, :missing_identity_claim} = JwtValidator.identity(%{}, "sub")
      assert {:error, :missing_identity_claim} = JwtValidator.identity(%{"sub" => 123}, "sub")
    end
  end

  # Every JSON value except an integer: strings (numeric ones included), floats on both sides of the clock,
  # booleans, null, arrays and objects. The floats come in two bounded branches around `now`, because an
  # unbounded float() rarely reaches the current Unix time within 50 runs, and only a future float gets past
  # joken to the validator's own integer check.
  defp non_integer_json(now) do
    one_of([
      string(:printable, max_length: 20),
      map(integer(), &Integer.to_string/1),
      float(min: now + 1),
      float(max: now - 1),
      boolean(),
      constant(nil),
      list_of(integer(), max_length: 3),
      map_of(string(:alphanumeric, max_length: 5), integer(), max_length: 2)
    ])
  end
end
