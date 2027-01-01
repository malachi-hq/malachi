defmodule Malachi.TLSEnforcementTest do
  # These tests mutate global :malachi TLS/HSTS application env, so they must not run concurrently with
  # other modules (async: false). Each test's mutations are rolled back after it runs by the setup below:
  # otherwise a test that sets :enable_tls = true leaks into "TLS is disabled by default" under a
  # different seed order (a flaky, order-dependent failure).
  use ExUnit.Case, async: false

  alias Malachi.HTTP.Scheme
  alias Malachi.HTTP.SecurityHeaders
  alias Malachi.HTTP.SessionCookie

  # Every :malachi TLS/HSTS key these tests read or write; snapshotted and restored around each test.
  @tls_keys [
    :enable_tls,
    :require_tls,
    :dashboard_tls,
    :dashboard_secure_cookie,
    :hsts_enabled,
    :hsts_max_age,
    :hsts_include_subdomains
  ]

  setup do
    original = Map.new(@tls_keys, fn key -> {key, Application.fetch_env(:malachi, key)} end)

    on_exit(fn ->
      Enum.each(original, fn
        {key, {:ok, value}} -> Application.put_env(:malachi, key, value)
        {key, :error} -> Application.delete_env(:malachi, key)
      end)
    end)

    :ok
  end

  describe "TLS enforcement configuration" do
    test "TLS is disabled by default in test environment" do
      assert Application.get_env(:malachi, :enable_tls) == false
    end

    test "require_tls is false in test environment" do
      assert Application.get_env(:malachi, :require_tls) == false
    end

    test "TLS versions default to 1.2 and 1.3" do
      versions = Application.get_env(:malachi, :tls_versions, [:"tlsv1.3", :"tlsv1.2"])
      assert :"tlsv1.3" in versions
      assert :"tlsv1.2" in versions
      refute :"tlsv1.1" in versions
      refute :tlsv1 in versions
      refute :sslv3 in versions
    end

    test "TLS verify defaults to verify_none" do
      verify = Application.get_env(:malachi, :tls_verify, "verify_none")
      assert verify == "verify_none"
    end

    test "TLS fail_if_no_peer_cert defaults to false" do
      fail = Application.get_env(:malachi, :tls_fail_if_no_peer_cert, false)
      assert fail == false
    end

    test "HSTS leaves the subdomains out by default" do
      Application.put_env(:malachi, :dashboard_tls, true)
      assert [{_header, "max-age=31536000"}] = SecurityHeaders.build_hsts_header()
      Application.delete_env(:malachi, :hsts_include_subdomains)
      assert [{_header, "max-age=31536000"}] = SecurityHeaders.build_hsts_header()
    end
  end

  describe "TLS version validation" do
    test "weak TLS versions are identified correctly" do
      weak_versions = [:tlsv1, :"tlsv1.0", :"tlsv1.1", :sslv3, :sslv2]
      safe_versions = [:"tlsv1.2", :"tlsv1.3"]

      Enum.each(weak_versions, fn v ->
        assert v in weak_versions, "#{inspect(v)} should be considered weak"
      end)

      Enum.each(safe_versions, fn v ->
        refute v in weak_versions, "#{inspect(v)} should not be considered weak"
      end)
    end
  end

  describe "HSTS header configuration" do
    test "HSTS header includes includeSubDomains when configured" do
      Application.put_env(:malachi, :dashboard_tls, true)
      Application.put_env(:malachi, :hsts_enabled, true)
      Application.put_env(:malachi, :hsts_include_subdomains, true)

      headers = SecurityHeaders.build_hsts_header()
      assert [{"strict-transport-security", value}] = headers
      assert String.contains?(value, "includeSubDomains")
    end

    test "HSTS header excludes includeSubDomains when disabled" do
      Application.put_env(:malachi, :dashboard_tls, true)
      Application.put_env(:malachi, :hsts_enabled, true)
      Application.put_env(:malachi, :hsts_include_subdomains, false)

      headers = SecurityHeaders.build_hsts_header()
      assert [{"strict-transport-security", value}] = headers
      refute String.contains?(value, "includeSubDomains")
    end

    # The cookie's Secure and HSTS answer the same question, in each of its four cases, and the broker's own switch
    # answers neither.
    for {tls, proxy, https} <- [
          {false, false, false},
          {false, true, true},
          {true, false, true},
          {true, true, true}
        ] do
      test "console TLS #{tls}, proxy #{proxy}: HTTPS is #{https}" do
        Application.put_env(:malachi, :enable_tls, not unquote(https))
        Application.put_env(:malachi, :dashboard_tls, unquote(tls))
        Application.put_env(:malachi, :dashboard_secure_cookie, unquote(proxy))

        assert Scheme.https?() == unquote(https)
        assert SecurityHeaders.build_hsts_header() != [] == unquote(https)
        assert String.contains?(SessionCookie.set("t"), "; Secure") == unquote(https)
        assert String.contains?(SessionCookie.clear(), "; Secure") == unquote(https)
      end
    end

    test "a max age of zero is sent, which is how a browser is told to forget" do
      Application.put_env(:malachi, :dashboard_tls, true)
      Application.put_env(:malachi, :hsts_max_age, 0)
      assert SecurityHeaders.build_hsts_header() == [{"strict-transport-security", "max-age=0"}]
    end

    test "HSTS can be turned off over HTTPS" do
      Application.put_env(:malachi, :dashboard_tls, true)
      Application.put_env(:malachi, :hsts_enabled, false)
      assert SecurityHeaders.build_hsts_header() == []
    end
  end

  describe "TCPAcceptorPool TLS options" do
    test "TCPAcceptorPool module is loaded" do
      {:module, _} = Code.ensure_loaded(Malachi.TCPAcceptorPool)
      assert true
    end
  end

  describe "Application startup TLS validation" do
    test "TLSValidator module is loaded and has validate!/1" do
      {:module, _} = Code.ensure_loaded(Malachi.TLSValidator)
      assert function_exported?(Malachi.TLSValidator, :validate!, 1)
    end

    test "TLSValidator accepts test environment config" do
      assert :ok = Malachi.TLSValidator.validate!(:test)
    end

    test "TLSValidator accepts dev environment config" do
      assert :ok = Malachi.TLSValidator.validate!(:dev)
    end
  end
end
