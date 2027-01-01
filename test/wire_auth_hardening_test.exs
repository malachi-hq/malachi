defmodule Malachi.WireAuthHardeningTest do
  # The authentication and authorization controls of the wire listener, exercised over a real socket where
  # their other suites stop short of one: the account lockout and the auth rate limit as a client sees them,
  # an mTLS handshake that succeeds end to end on a listener that verifies peers, and the per-topic ACL of
  # every topic operation under strict ACLs.
  #
  # async: false: it changes global configuration (`:auth_rate_limit`, `:acl_strict`, the TLS and mTLS
  # settings) and shares the running acceptors. ExUnit runs no other test beside a synchronous module.
  use ExUnit.Case, async: false

  import Malachi.Test.PollingHelper

  alias Malachi.Auth
  alias Malachi.Auth.LockoutManager
  alias Malachi.Auth.SessionManager
  alias Malachi.RateLimiter
  alias Malachi.TCPAcceptorPool
  alias Malachi.Test.BackgroundWrites
  alias Malachi.Test.CertFixtures
  alias Malachi.Test.JwtFixtures
  alias Malachi.Test.RouterTopology
  alias Malachi.Test.StreamTCP
  alias Malachi.Test.TCPHelper
  alias Malachi.Test.TmpDir
  alias Malachi.Wire

  @moduletag :security

  # The failures `Malachi.Auth.LockoutManager` locks an account after, the first time.
  @lockout_threshold 5
  @loopback "127.0.0.1"
  @password "Wire-Hardening-1!"
  @issuer "https://idp.wire-hardening.test"
  @audience "malachi"

  setup do
    keys = [
      :auth_rate_limit,
      :acl_strict,
      :enable_tls,
      :tls_certfile,
      :tls_keyfile,
      :tls_cacertfile,
      :tls_verify,
      :tls_fail_if_no_peer_cert,
      :mtls_auth,
      :oidc_auth,
      :oidc_public_key,
      :oidc_issuer,
      :oidc_audience
    ]

    prior = Map.new(keys, &{&1, Application.get_env(:malachi, &1)})

    on_exit(fn ->
      Enum.each(prior, fn {key, value} -> restore(key, value) end)
      RateLimiter.reset_bucket(@loopback, :auth)
    end)

    :ok
  end

  defp restore(key, nil), do: Application.delete_env(:malachi, key)
  defp restore(key, value), do: Application.put_env(:malachi, key, value)

  # A user of its own for each test, removed afterwards with any lockout it collected.
  defp user!(permissions) do
    username = "wirehard_#{System.unique_integer([:positive])}"
    :ok = Auth.add_user(username, @password, permissions)

    on_exit(fn ->
      Auth.remove_user(username)
      LockoutManager.unlock_account(username)
    end)

    username
  end

  # Waits for every task running now on `Malachi.TaskSupervisor`, where `LockoutManager` writes: a handshake
  # starts its lockout write before it answers, so once these are gone every write the handshakes before this
  # call started has committed.
  # One token handshake on a fresh connection: `{ok?, session token or refusal}`.
  defp token_login(jwt) do
    {:ok, socket} = TCPHelper.connect()
    {code, payload} = TCPHelper.request(socket, Wire.token_auth_key(), 1, Wire.encode_token_auth_req(jwt))
    :gen_tcp.close(socket)
    {code == Wire.ok_code(), Wire.decode_auth_resp(payload)}
  end

  # Turns token logins on, for tokens signed with the key it answers.
  defp accept_tokens! do
    {sign, verify} = JwtFixtures.rs256_keypair()
    Application.put_env(:malachi, :oidc_auth, true)
    Application.put_env(:malachi, :oidc_public_key, verify.jwk |> JOSE.JWK.to_pem() |> elem(1))
    Application.put_env(:malachi, :oidc_issuer, @issuer)
    Application.put_env(:malachi, :oidc_audience, @audience)
    sign
  end

  # One password handshake on a fresh connection: `:ok` or `{:error, reason}`.
  defp login(username, password) do
    {:ok, socket} = TCPHelper.connect()

    result =
      case TCPHelper.authenticate_wire(socket, username, password) do
        {:ok, _token} -> :ok
        {:error, reason} -> {:error, reason}
      end

    :gen_tcp.close(socket)
    result
  end

  describe "account lockout over the wire" do
    test "repeated wrong passwords lock the account, and then even the right one is refused" do
      username = user!([:produce])

      for _attempt <- 1..@lockout_threshold do
        assert login(username, "wrong-password") == {:error, "invalid_credentials"}
      end

      # the lockout is written to the replicated store in the background: wait for it, then knock
      wait_until!(fn -> match?({:locked, _}, LockoutManager.locked?(username, @loopback)) end)
      assert login(username, @password) == {:error, "account_locked"}
    end

    test "a login without a password is a wrong password: the same answer for any username, and counted" do
      username = user!([:produce])
      absent = "absent_#{System.unique_integer([:positive])}"
      on_exit(fn -> LockoutManager.unlock_account(absent) end)

      for name <- [username, absent] do
        {:ok, socket} = TCPHelper.connect()
        request = Wire.encode_request(Wire.auth_key(), 7, Wire.encode_auth_req(name, nil))
        :ok = :gen_tcp.send(socket, request)
        {:ok, frame} = TCPHelper.recv_frame(socket)
        :gen_tcp.close(socket)

        {correlation_id, code, payload} = Wire.decode_response(frame)
        assert {correlation_id, code} == {7, Wire.error_code()}, name
        assert Wire.decode_error_reason(payload) == "invalid_credentials", name
        wait_until!(fn -> LockoutManager.get_failed_attempts(name, @loopback) == 1 end)
      end
    end

    test "the lockout is per account: another user from the same address still logs in" do
      locked = user!([:produce])
      other = user!([:produce])

      for _attempt <- 1..@lockout_threshold, do: login(locked, "wrong-password")
      wait_until!(fn -> match?({:locked, _}, LockoutManager.locked?(locked, @loopback)) end)

      assert login(other, @password) == :ok
    end

    test "fewer failures than the threshold, then the right password, logs in" do
      username = user!([:produce])

      for _attempt <- 1..(@lockout_threshold - 1) do
        assert login(username, "wrong-password") == {:error, "invalid_credentials"}
      end

      wait_until!(fn -> LockoutManager.get_failed_attempts(username, @loopback) == @lockout_threshold - 1 end)
      assert login(username, @password) == :ok
    end
  end

  describe "auth rate limit over the wire" do
    test "past the limit a handshake is refused before the password is checked, right or wrong" do
      username = user!([:produce])
      RateLimiter.reset_bucket(@loopback, :auth)
      Application.put_env(:malachi, :auth_rate_limit, 2)

      assert login(username, @password) == :ok
      assert login(username, "wrong-password") == {:error, "invalid_credentials"}
      wait_until!(fn -> LockoutManager.get_failed_attempts(username, @loopback) == 1 end)

      assert login(username, @password) == {:error, "rate_limit_exceeded"}
      assert login(username, "wrong-password") == {:error, "rate_limit_exceeded"}

      # A refused handshake is not a failed password: it does not count toward the lockout. The lockout writes
      # in the background, so every write those two handshakes could have started is awaited before the count
      # is read; reading it at once would pass whatever they wrote.
      BackgroundWrites.await()
      assert LockoutManager.get_failed_attempts(username, @loopback) == 1
    end

    test "the limit counts mTLS handshakes too" do
      RateLimiter.reset_bucket(@loopback, :auth)
      Application.put_env(:malachi, :auth_rate_limit, 1)
      Application.put_env(:malachi, :mtls_auth, true)
      Application.put_env(:malachi, :tls_verify, "verify_peer")

      {:ok, socket} = TCPHelper.connect()
      {_code, payload} = TCPHelper.request(socket, Wire.mtls_auth_key(), 1, Wire.encode_mtls_auth_req())
      # the first one spends the only token and fails on its own: a plain connection has no certificate
      assert Wire.decode_auth_resp(payload) == "no_peer_certificate"
      :gen_tcp.close(socket)

      {:ok, socket} = TCPHelper.connect()
      {_code, payload} = TCPHelper.request(socket, Wire.mtls_auth_key(), 1, Wire.encode_mtls_auth_req())
      assert Wire.decode_auth_resp(payload) == "rate_limit_exceeded"
      :gen_tcp.close(socket)
    end

    # A console session is a bearer token of the HTTP side, and one a terminal obtained is read only: neither is a
    # credential here, as a token or as a password, so it never produces and never commits a position.
    test "the token of a console session opens no connection" do
      accept_tokens!()
      username = user!([:produce, :consume])

      for via <- [:login, :terminal] do
        {:ok, session} = SessionManager.create_session(username, [], "127.0.0.1", "test", nil, via)
        assert {false, "invalid_credentials"} = token_login(session)
        assert login(username, session) == {:error, "invalid_credentials"}
      end
    end

    # A token handshake is refused before its token is checked once the limit is spent, so it never reaches
    # the identity provider's key; the limit is the address's, shared with the password handshakes.
    test "the limit counts token handshakes too, in the same bucket as passwords" do
      sign = accept_tokens!()
      username = user!([:produce])
      claims = %{"iss" => @issuer, "aud" => @audience, "sub" => username, "exp" => System.system_time(:second) + 300}
      jwt = JwtFixtures.sign(sign, claims)

      RateLimiter.reset_bucket(@loopback, :auth)
      Application.put_env(:malachi, :auth_rate_limit, 3)

      assert {true, _session} = token_login(jwt)
      assert {false, "invalid_credentials"} = token_login("not.a.jwt")
      assert login(username, @password) == :ok
      # the bucket is spent: the token that logged in a moment ago is refused now, by the limit, and so is a password
      assert {false, "rate_limit_exceeded"} = token_login(jwt)
      assert login(username, @password) == {:error, "rate_limit_exceeded"}
    end
  end

  describe "mTLS end to end, on a listener that verifies peers" do
    setup do
      dir = TmpDir.path("wire_mtls")
      File.mkdir_p!(dir)
      on_exit(fn -> File.rm_rf!(dir) end)
      ca = CertFixtures.ca!(dir)
      server = CertFixtures.leaf!(ca, dir, "server", "localhost", ["DNS:localhost", "IP:127.0.0.1"])
      foreign_ca = CertFixtures.ca!(dir, "foreign")

      Application.put_env(:malachi, :enable_tls, true)
      Application.put_env(:malachi, :tls_certfile, server.cert)
      Application.put_env(:malachi, :tls_keyfile, server.key)
      Application.put_env(:malachi, :tls_cacertfile, ca.cert)
      Application.put_env(:malachi, :tls_verify, "verify_peer")
      Application.put_env(:malachi, :tls_fail_if_no_peer_cert, true)
      Application.put_env(:malachi, :mtls_auth, true)

      # a pool of its own beside the application's plain one, which keeps the module name
      name = :"wire_mtls_pool_#{System.unique_integer([:positive])}"
      {:ok, _pool} = start_supervised({TCPAcceptorPool, {0, name: name}}, id: name)

      %{dir: dir, ca: ca, foreign_ca: foreign_ca, port: TCPAcceptorPool.port(name)}
    end

    test "a client certificate whose name is a user authenticates, and the session serves requests", ctx do
      username = user!([:produce, :consume])
      client = CertFixtures.leaf!(ctx.ca, ctx.dir, "client", username, ["DNS:client.internal"])

      {:ok, socket} = tls_connect(ctx, client)
      assert {0, _token} = tls_request(socket, Wire.mtls_auth_key(), 1, Wire.encode_mtls_auth_req())
      assert {0, _state} = tls_request(socket, Wire.cluster_state_key(), 2, Wire.encode_cluster_state_req())
      :ssl.close(socket)
    end

    test "a certificate the CA signed for a name that is no user is refused", ctx do
      client =
        CertFixtures.leaf!(ctx.ca, ctx.dir, "stranger", "nobody_#{System.unique_integer([:positive])}", [
          "DNS:stranger.internal"
        ])

      {:ok, socket} = tls_connect(ctx, client)
      assert {1, reason} = tls_request(socket, Wire.mtls_auth_key(), 1, Wire.encode_mtls_auth_req())
      refute reason == ""
      :ssl.close(socket)
    end

    test "a client without a certificate does not finish the handshake", ctx do
      assert refused?(ctx, nil)
    end

    test "a certificate from another CA does not finish the handshake", ctx do
      username = user!([:produce])
      forged = CertFixtures.leaf!(ctx.foreign_ca, ctx.dir, "forged", username, ["DNS:forged.internal"])
      assert refused?(ctx, forged)
    end
  end

  describe "the per-topic ACL of every topic operation, under strict ACLs" do
    # Each operation and the topic permission it needs. `topic_routes` serves a producer and a consumer
    # alike, so either grant opens it.
    @operations [
      create_topic: [:produce],
      open_stream: [:produce],
      topic_routes: [:produce, :consume],
      open_consume: [:consume],
      fetch_range: [:consume],
      join_group: [:consume],
      group_heartbeat: [:consume],
      commit_offsets: [:consume],
      leave_group: [:consume]
    ]

    setup do
      :ok = RouterTopology.clear()
      Application.put_env(:malachi, :acl_strict, true)

      admin = user!([:admin])
      topic = "wireacl_#{System.unique_integer([:positive])}"
      {:ok, socket} = TCPHelper.connect()
      {:ok, _token} = TCPHelper.authenticate_wire(socket, admin, @password)
      {code, _payload} = TCPHelper.request(socket, Wire.create_topic_key(), 1, Wire.encode_create_topic_req(topic, 8))
      assert code == Wire.ok_code()
      %{version: version} = StreamTCP.routes(socket, topic)
      :gen_tcp.close(socket)

      %{topic: topic, version: version}
    end

    for grants <- [[], [:produce], [:consume], [:produce, :consume]] do
      test "with topic grants #{inspect(grants)}, each operation is allowed exactly when a grant covers it", ctx do
        grants = unquote(grants)
        # a global produce and consume, which strict ACLs do not let reach a topic without a grant
        username = user!([:produce, :consume])
        for grant <- grants, do: :ok = Auth.grant_acl(username, grant, ctx.topic)

        {:ok, socket} = TCPHelper.connect()
        {:ok, _token} = TCPHelper.authenticate_wire(socket, username, @password)

        for {operation, needs} <- @operations do
          expected = if Enum.any?(needs, &(&1 in grants)), do: :allowed, else: :denied

          assert attempt(socket, operation, ctx) == expected,
                 "#{operation} with grants #{inspect(grants)} should be #{expected}"
        end

        :gen_tcp.close(socket)
      end
    end

    test "an admin passes every operation without a grant", ctx do
      admin = user!([:admin])
      {:ok, socket} = TCPHelper.connect()
      {:ok, _token} = TCPHelper.authenticate_wire(socket, admin, @password)

      for {operation, _needs} <- @operations do
        assert attempt(socket, operation, ctx) == :allowed, "#{operation} refused an admin"
      end

      :gen_tcp.close(socket)
    end
  end

  # Runs `operation` on the topic and says whether the permission check let it through. Any answer other than
  # `permission_denied` counts as through: an operation may still fail for its own reasons (a member that
  # never joined, a topic that already exists), past the check this suite is about.
  defp attempt(socket, operation, %{topic: topic, version: version}) do
    group = %{topic: topic, group: "g", member: "m"}

    reply =
      case operation do
        :create_topic ->
          request(socket, Wire.create_topic_key(), Wire.encode_create_topic_req(topic, 8))

        :topic_routes ->
          request(socket, Wire.topic_routes_key(), Wire.encode_topic_routes_req(topic))

        :open_stream ->
          StreamTCP.open(socket, topic, routes_version: version)

        :open_consume ->
          StreamTCP.open_consume(socket, topic, routes_version: version)

        :fetch_range ->
          StreamTCP.fetch_range(socket, topic, routes_version: version)

        :join_group ->
          request(socket, Wire.join_group_key(), Wire.encode_join_group_req(group))

        :group_heartbeat ->
          request(socket, Wire.group_heartbeat_key(), Wire.encode_group_heartbeat_req(Map.put(group, :generation, 1)))

        :commit_offsets ->
          request(
            socket,
            Wire.commit_offsets_key(),
            Wire.encode_commit_offsets_req(Map.merge(group, %{generation: 1, positions: []}))
          )

        :leave_group ->
          request(socket, Wire.leave_group_key(), Wire.encode_leave_group_req(topic, "g", "m"))
      end

    if reply == {:error, "permission_denied"}, do: :denied, else: :allowed
  end

  defp request(socket, key, payload) do
    case TCPHelper.request(socket, key, 5, payload) do
      {0, _payload} -> :ok
      {1, payload} -> {:error, Wire.decode_error_reason(payload)}
    end
  end

  defp tls_connect(ctx, client) do
    identity =
      if client, do: [certfile: String.to_charlist(client.cert), keyfile: String.to_charlist(client.key)], else: []

    :ssl.connect(
      ~c"localhost",
      ctx.port,
      [
        :binary,
        packet: 0,
        active: false,
        verify: :verify_peer,
        cacertfile: String.to_charlist(ctx.ca.cert),
        server_name_indication: ~c"localhost"
      ] ++ identity,
      5_000
    )
  end

  # Whether the listener refuses `client` (a certificate, or nil for none). TLS 1.3 lets the client finish its
  # side of the handshake before the server has checked the client's certificate, so a refusal may arrive as an
  # alert on the first read rather than from `connect`: the first frame, the mTLS handshake, must then fail.
  defp refused?(ctx, client) do
    case tls_connect(ctx, client) do
      {:error, _reason} ->
        true

      {:ok, socket} ->
        result = tls_request(socket, Wire.mtls_auth_key(), 1, Wire.encode_mtls_auth_req())
        :ssl.close(socket)
        match?({:error, _reason}, result)
    end
  end

  # Sends a request over TLS and reads its response: `{code, payload}` or `{:error, reason}`.
  defp tls_request(socket, key, correlation, payload) do
    with :ok <- :ssl.send(socket, Wire.encode_request(key, correlation, payload)),
         {:ok, body} <- tls_frame(socket, <<>>) do
      {^correlation, code, rest} = Wire.decode_response(body)
      {code, decode_reply(code, rest)}
    end
  end

  defp decode_reply(0, payload), do: payload
  defp decode_reply(_error, payload), do: Wire.decode_error_reason(payload)

  defp tls_frame(socket, buffer) do
    case Wire.decode_frame(buffer) do
      {:ok, body, _rest} ->
        {:ok, body}

      :incomplete ->
        case :ssl.recv(socket, 0, 5_000) do
          {:ok, data} -> tls_frame(socket, buffer <> data)
          {:error, reason} -> {:error, reason}
        end
    end
  end
end
