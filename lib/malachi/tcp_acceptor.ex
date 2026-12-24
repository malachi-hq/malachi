defmodule Malachi.TCPAcceptor do
  @moduledoc """
  One acceptor of the `Malachi.TCPAcceptorPool`: a `GenServer` that owns a listen socket on a port and
  accepts client connections in a loop, one at a time.

  Each accepted connection is handed to a fresh process that runs `Malachi.TCPProtocol` for that client.
  For `:ssl` that process performs the TLS handshake (recording the negotiated version and success/failure
  metrics) with a dedicated `:tls_handshake_timeout_ms`, so a slow or malicious peer cannot stall the
  accept loop; for `:gen_tcp` the raw socket is used as-is. The accept loop self-schedules with an idle
  backoff: the poll timeout grows as consecutive accepts time out (capped at 30s), so an idle server does
  not busy-wait. Several acceptors share the same port (`reuseport`), spreading accepts across schedulers.
  """
  use GenServer
  require Logger
  alias Malachi.Auth.Isolation
  alias Malachi.Auth.JwtProvider
  alias Malachi.Auth.LockoutManager
  alias Malachi.Auth.MtlsProvider
  alias Malachi.Auth.OidcConfig
  alias Malachi.Auth.SessionManager
  alias Malachi.ConnectionRegistry
  alias Malachi.ConnectionStreams
  alias Malachi.Console.Access
  alias Malachi.I18n
  alias Malachi.IPAddress
  alias Malachi.TCPProtocol
  alias Malachi.Wire

  # How long a freshly spawned connection process waits for the acceptor to hand it the socket.
  @hand_off_timeout_ms 5_000

  @doc """
  Starts an acceptor for `{port, opts, id, transport}`: `opts` are the `:gen_tcp`/`:ssl` listen
  options, `id` labels this acceptor in logs, and `transport` is `:gen_tcp` or `:ssl`.
  """
  def start_link({port, opts, id, transport}) do
    GenServer.start_link(__MODULE__, {port, opts, id, transport})
  end

  @impl true
  def init({port, opts, id, transport}) do
    listen_result =
      case transport do
        :ssl -> :ssl.listen(port, opts)
        :gen_tcp -> :gen_tcp.listen(port, opts)
      end

    case listen_result do
      {:ok, socket} ->
        Logger.info(I18n.t(:acceptor_started, id: id))
        send(self(), :accept)
        {:ok, %{socket: socket, id: id, connections: 0, idle_count: 0, transport: transport}}

      {:error, reason} ->
        {:stop, reason}
    end
  end

  @impl true
  def handle_info(:accept, %{socket: socket, idle_count: idle_count, transport: transport} = state) do
    timeout = min(100 + idle_count * 50, 30_000)

    accept_result =
      case transport do
        :ssl -> :ssl.transport_accept(socket, timeout)
        :gen_tcp -> :gen_tcp.accept(socket, timeout)
      end

    case accept_result do
      {:ok, client} ->
        # Hand the raw (not-yet-handshaken) socket to a fresh process and go back to accepting at once.
        # The TLS handshake then runs in that process, so a slow or malicious peer cannot stall this
        # acceptor for the whole handshake. A failed hand-off is released, counted and logged inside it.
        _ = hand_off_client(client, transport)

        send(self(), :accept)
        {:noreply, %{state | connections: state.connections + 1, idle_count: 0}}

      {:error, :timeout} ->
        send(self(), :accept)
        {:noreply, %{state | idle_count: min(idle_count + 1, 20)}}

      {:error, reason} ->
        Logger.error(I18n.t(:accept_error, reason: inspect(reason)))
        Process.sleep(10)
        send(self(), :accept)
        {:noreply, state}
    end
  end

  # Completes the accepted client socket, in the connection process (not the acceptor). For TLS, performs
  # the handshake with the dedicated handshake timeout (recording success/failure metrics and the
  # negotiated version) and returns the TLS socket, or nil when the handshake fails; for plain TCP,
  # returns the accepted socket as-is.
  defp establish_client_socket(client, :gen_tcp), do: client

  defp establish_client_socket(client, :ssl) do
    case :ssl.handshake(client, tls_handshake_timeout()) do
      {:ok, tls_socket} ->
        Malachi.Metrics.increment_tls_handshake_success()
        record_negotiated_tls_version(tls_socket)
        tls_socket

      {:error, reason} ->
        Malachi.Metrics.increment_tls_handshake_failed()
        Logger.warning(I18n.t(:tls_handshake_failed, reason: inspect(reason)))
        :ssl.close(client)
        nil
    end
  end

  # Records the negotiated TLS protocol version in metrics (best-effort).
  defp record_negotiated_tls_version(tls_socket) do
    case :ssl.connection_information(tls_socket, [:protocol]) do
      {:ok, [{:protocol, version}]} -> Malachi.Metrics.record_tls_version(version)
      _ -> :ok
    end
  end

  @doc false
  # Hands the raw accepted socket to a fresh process, transferring socket ownership to it and then
  # signaling that the transfer is complete. That process performs the TLS handshake (for `:ssl`) and
  # serves the client, so neither the handshake nor request handling runs in the acceptor.
  #
  # When the transfer fails, the waiting process is told so and exits without touching the socket, the
  # failure is counted and logged, and a `:gen_tcp` socket is closed here: it is still owned by the
  # acceptor, which outlives every connection, so nothing else would ever release its descriptor.
  # Public only so the failure path can be driven from a test.
  @spec hand_off_client(term(), :gen_tcp | :ssl) :: {:ok, pid()} | {:error, term()}
  def hand_off_client(client, transport) do
    pid = spawn(fn -> await_socket_ready(client, transport, @hand_off_timeout_ms) end)

    case transfer_ownership(client, transport, pid) do
      :ok ->
        send(pid, :socket_ready)
        {:ok, pid}

      {:error, reason} ->
        release_failed_socket(client, transport)
        send(pid, :hand_off_failed)
        Malachi.Metrics.increment_socket_hand_off_failed()
        Logger.warning(I18n.t(:socket_hand_off_failed, reason: inspect(reason)))
        {:error, reason}
    end
  end

  @doc false
  # The connection process's side of the hand-off: wait for the acceptor to say the socket is ours, then
  # serve the client. A failed transfer ends the wait at once. A wait that expires means the acceptor never
  # finished the hand-off, so the socket is released before exiting. Public only for tests.
  @spec await_socket_ready(term(), :gen_tcp | :ssl, timeout()) :: :ok
  def await_socket_ready(client, transport, timeout) do
    receive do
      :socket_ready ->
        case establish_client_socket(client, transport) do
          nil -> :ok
          client_socket -> handle_client(client_socket, transport)
        end

        :ok

      :hand_off_failed ->
        :ok
    after
      timeout ->
        release_failed_socket(client, transport)
    end
  end

  defp transfer_ownership(client, :gen_tcp, pid), do: :gen_tcp.controlling_process(client, pid)
  defp transfer_ownership(client, :ssl, pid), do: :ssl.controlling_process(client, pid)

  # Releases an accepted socket whose hand-off did not complete. A port can be closed by any process, so
  # this works whether or not the caller owns it. A socket from `:ssl.transport_accept/2` needs nothing:
  # its connection process ends the socket when the process that owns it exits, the only error its
  # `controlling_process/2` returns means that process is already gone, and `:ssl.close/1` refuses to act
  # on a socket that has not been through `:ssl.handshake/2`.
  defp release_failed_socket(client, :gen_tcp) do
    :gen_tcp.close(client)
    :ok
  end

  defp release_failed_socket(_client, :ssl), do: :ok

  # Budget for the TLS handshake, run in the connection process. Dedicated (not the accept idle-backoff,
  # which is inverted: long when idle, short when busy) so a stalled handshake is bounded regardless of load.
  defp tls_handshake_timeout, do: Application.get_env(:malachi, :tls_handshake_timeout_ms, 5_000)

  defp handle_client(socket, transport) do
    # The client address is read and formatted exactly once, here, and travels as a binary from this
    # point on: it keys the connection limiter, the auth rate limiter and the replicated lockout store,
    # and it is the value session binding compares.
    client_ip = IPAddress.from_socket(socket, transport)

    # Check connection limits
    case Malachi.ConnectionLimiter.register_connection(self(), client_ip) do
      :ok ->
        # Register connection for graceful shutdown tracking
        ConnectionRegistry.register(self(), socket, transport, client_ip)

        try do
          # Create initial state
          state = %{
            socket: socket,
            transport: transport,
            client_ip: client_ip,
            session: nil,
            buffer: ""
          }

          case authenticate_client(state) do
            {:ok, updated_state} ->
              receive_loop(updated_state)

            # the auth flow already answered an error frame (with the real correlation id) where it
            # could; here we just close the connection.
            {:error, _reason} ->
              close_socket(socket, transport)
          end
        after
          # Unregister on exit (normal or error)
          ConnectionRegistry.unregister(self())
          Malachi.ConnectionLimiter.unregister_connection(self())
        end

      {:error, :connection_limit_exceeded} ->
        Malachi.Metrics.increment_connection_limit_blocked()
        send_error(socket, :connection_limit_exceeded, transport)
        close_socket(socket, transport)

      {:error, :global_limit_exceeded} ->
        Malachi.Metrics.increment_connection_limit_blocked()
        send_error(socket, :global_limit_exceeded, transport)
        close_socket(socket, transport)
    end
  end

  # The auth handshake is a binary frame: read one, and (if it is an auth request) validate it. The client has
  # not proved anything yet, so what it can make the server hold is bounded three ways:
  #
  #   * in time: `auth_timeout_ms` is the budget of the whole handshake, not of each read, so bytes dripped
  #     one at a time cannot hold a connection open past it;
  #   * in size: the frame may be no larger than `max_auth_frame_size` (a password, an mTLS request or a
  #     JWT all fit in a few KiB), checked as soon as its length prefix is read;
  #   * in work: the reads are kept as a list and joined into one binary at most twice (once to read the
  #     length prefix, once when the frame is whole), so a frame split across many reads costs its size in
  #     copies, never its size times the number of reads.
  defp authenticate_client(%{socket: socket, transport: transport} = state) do
    set_socket_opts(socket, transport, active: false)
    deadline = System.monotonic_time(:millisecond) + Application.get_env(:malachi, :auth_timeout_ms, 10_000)
    read_auth_frame(state, {[], 0, nil}, deadline)
  end

  # `pending` is `{reads, bytes, length}`: the reads so far as iodata, their size, and the frame's declared
  # length once its prefix has arrived (`nil` before).
  defp read_auth_frame(%{socket: socket, transport: transport} = state, pending, deadline) do
    case recv_data(socket, transport, 0, max(deadline - System.monotonic_time(:millisecond), 0)) do
      {:ok, data} ->
        case auth_frame_progress(pending, data, max_auth_frame_size()) do
          {:more, pending} ->
            read_auth_frame(state, pending, deadline)

          {:whole, buffer} ->
            {:ok, frame_body, rest} = Wire.decode_frame(buffer)
            process_auth_frame(frame_body, %{state | buffer: rest})

          :frame_too_large ->
            send_oversized_error(socket, transport)
            {:error, :frame_too_large}
        end

      {:error, _} ->
        {:error, :connection_error}
    end
  end

  @doc false
  # Adds one read to the pending auth frame: `{:more, pending}` while it is not whole, `{:whole, buffer}` (the
  # frame and whatever followed it) once it is, and `:frame_too_large` when its length prefix declares more
  # than `max_size`. Public for its tests only.
  @spec auth_frame_progress({iodata(), non_neg_integer(), non_neg_integer() | nil}, binary(), non_neg_integer()) ::
          {:more, {iodata(), non_neg_integer(), non_neg_integer() | nil}} | {:whole, binary()} | :frame_too_large
  def auth_frame_progress({reads, bytes, length}, data, max_size) do
    reads = [reads | data]
    bytes = bytes + byte_size(data)

    cond do
      is_nil(length) and bytes < 4 ->
        {:more, {reads, bytes, nil}}

      is_nil(length) ->
        <<length::32, _::binary>> = buffer = IO.iodata_to_binary(reads)
        auth_frame_length_known(buffer, bytes, length, max_size)

      bytes >= 4 + length ->
        {:whole, IO.iodata_to_binary(reads)}

      true ->
        {:more, {reads, bytes, length}}
    end
  end

  defp auth_frame_length_known(_buffer, _bytes, length, max_size) when length > max_size, do: :frame_too_large
  defp auth_frame_length_known(buffer, bytes, length, _max_size) when bytes >= 4 + length, do: {:whole, buffer}
  defp auth_frame_length_known(buffer, bytes, length, _max_size), do: {:more, {buffer, bytes, length}}

  # The largest frame a client may send before it has authenticated: never more than `max_frame_size`.
  defp max_auth_frame_size,
    do: min(Application.get_env(:malachi, :max_auth_frame_size, 65_536), max_frame_size())

  # The first frame must be an auth request: password (`auth`) or mTLS-identity (`mtls_auth`); any other
  # api_key or a malformed frame is rejected.
  defp process_auth_frame(frame_body, %{socket: socket, transport: transport} = state) do
    {api_key, correlation_id, payload} = Wire.decode_request(frame_body)

    cond do
      # said as what it is, so no login is counted as a failed attempt for it
      Isolation.isolated?() ->
        transport.send(socket, Wire.encode_error(correlation_id, :node_isolated))
        {:error, :node_isolated}

      api_key == Wire.auth_key() ->
        {username, password} = Wire.decode_auth_req(payload)
        validate_and_authenticate(username, password, correlation_id, state)

      api_key == Wire.mtls_auth_key() ->
        authenticate_mtls(correlation_id, state)

      api_key == Wire.token_auth_key() ->
        authenticate_token(Wire.decode_token_auth_req(payload), correlation_id, state)

      true ->
        transport.send(socket, Wire.encode_error(correlation_id, :auth_required))
        {:error, :auth_required}
    end
  rescue
    _malformed ->
      transport.send(socket, Wire.encode_error(0, :auth_required))
      {:error, :auth_required}
  end

  defp validate_and_authenticate(
         username,
         password,
         correlation_id,
         %{socket: socket, transport: transport, client_ip: client_ip} = state
       ) do
    # STEP 1: Check account lockout (OWASP: most specific control first)
    case LockoutManager.locked?(username, client_ip) do
      {:locked, _time_remaining_ms} ->
        Malachi.Metrics.increment_account_lockout_blocked()
        transport.send(socket, Wire.encode_error(correlation_id, :account_locked))
        {:error, :account_locked}

      :not_locked ->
        # STEP 2: Check rate limit (network-level control)
        case check_auth_rate_limit(client_ip) do
          :ok ->
            # STEP 3: Perform authentication
            case Malachi.Auth.authenticate(username, password, client_ip) do
              {:ok, token} ->
                LockoutManager.record_successful_auth(username, client_ip)
                validate_token_and_respond(token, correlation_id, state, client_ip)

              {:error, _reason} ->
                LockoutManager.record_failed_attempt(username, client_ip)
                transport.send(socket, Wire.encode_error(correlation_id, :invalid_credentials))
                {:error, :invalid_credentials}
            end

          {:error, :rate_limit_exceeded} ->
            transport.send(socket, Wire.encode_error(correlation_id, :rate_limit_exceeded))
            {:error, :rate_limit_exceeded}
        end
    end
  end

  defp validate_token_and_respond(token, correlation_id, %{socket: socket, transport: transport} = state, client_ip) do
    link_session(token, client_ip)

    case Malachi.Auth.validate_token(token, client_ip) do
      {:ok, session} ->
        transport.send(socket, Wire.encode_ok(correlation_id, Wire.encode_auth_resp(token)))
        {:ok, %{state | session: session}}

      {:error, _} ->
        {:error, :invalid_token}
    end
  end

  # Links this connection to its session, so revoking the session ends the connection. Before the validation
  # above, never after: a revocation that lands in between then fails the login or finds the link.
  defp link_session(token, client_ip) do
    with {:valid, session} <- SessionManager.classify_session(token, client_ip) do
      ConnectionRegistry.authenticated(self(), session.username, Access.session_digest(token), session.created_at)
    end
  end

  # mTLS-identity auth: authenticate the client from the certificate it presented at the TLS handshake
  # instead of a password. Gated so an unverified certificate can never authenticate (see `ensure_mtls_allowed/0`).
  # On success the session is minted exactly like the password path (SessionManager.create_session). Failed
  # attempts are not fed to the lockout manager (there is no password to brute-force); the rate limit still
  # applies for DoS protection.
  defp authenticate_mtls(correlation_id, %{socket: socket, transport: transport, client_ip: client_ip} = state) do
    with :ok <- ensure_mtls_allowed(),
         :ok <- check_auth_rate_limit(client_ip),
         {:ok, der} <- peer_certificate(transport, socket),
         {:ok, %{username: username, permissions: permissions}} <-
           MtlsProvider.authenticate(der, %{policy: mtls_identity_policy()}) do
      {:ok, token} = SessionManager.create_session(username, permissions, client_ip, "")
      Logger.info(I18n.t(:auth_success, username: username))

      Malachi.AuditLog.log_event(
        :auth_success,
        %{username: username, ip: client_ip},
        "mtls_authenticate",
        :success,
        %{}
      )

      validate_token_and_respond(token, correlation_id, state, client_ip)
    else
      {:error, reason} ->
        Malachi.AuditLog.log_event(:auth_failure, %{ip: client_ip}, "mtls_authenticate", :failure, %{reason: reason})
        transport.send(socket, Wire.encode_error(correlation_id, mtls_client_error(reason)))
        {:error, reason}
    end
  end

  # Applies the per-IP auth rate limit (network-level control), shared by the password and mTLS handshakes.
  defp check_auth_rate_limit(client_ip) do
    auth_limit = Application.get_env(:malachi, :auth_rate_limit, 10)
    auth_window_ms = Application.get_env(:malachi, :auth_rate_window_ms, 60_000)

    case Malachi.RateLimiter.check_limit(client_ip, :auth, %{limit: auth_limit, window_ms: auth_window_ms}) do
      :ok ->
        :ok

      {:error, :rate_limit_exceeded, _retry_after_ms} ->
        Malachi.Metrics.increment_rate_limit_blocked(:auth)
        {:error, :rate_limit_exceeded}
    end
  end

  # mTLS auth is honored only when explicitly enabled AND the listener verifies peer certs, under
  # verify_none a client could present a forged certificate, so it must never authenticate.
  defp ensure_mtls_allowed do
    cond do
      not Application.get_env(:malachi, :mtls_auth, false) -> {:error, :mtls_auth_disabled}
      not tls_verify_peer?() -> {:error, :mtls_auth_unavailable}
      true -> :ok
    end
  end

  defp tls_verify_peer? do
    Application.get_env(:malachi, :tls_verify, "verify_none") in ["verify_peer", :verify_peer]
  end

  defp mtls_identity_policy do
    Application.get_env(:malachi, :mtls_identity_policy, :cn)
  end

  # The DER peer certificate, or an error. Only a TLS transport can carry one.
  defp peer_certificate(:ssl, socket) do
    case :ssl.peercert(socket) do
      {:ok, der} -> {:ok, der}
      {:error, _reason} -> {:error, :no_peer_certificate}
    end
  end

  defp peer_certificate(_transport, _socket), do: {:error, :no_peer_certificate}

  # An identity-mapping failure collapses to :invalid_credentials so we never reveal which certificate
  # identities are provisioned; config/protocol errors (feature off, no cert, rate limit) are surfaced as-is.
  defp mtls_client_error(reason) when reason in [:malformed_certificate, :no_identity, :unknown_identity] do
    :invalid_credentials
  end

  defp mtls_client_error(reason), do: reason

  # OIDC/JWT auth: authenticate the client from a signed JWT (bearer token) instead of a password. The
  # token is self-contained (signed by the IdP), so it needs no TLS peer cert, but operators should run TLS
  # to keep the bearer token confidential in transit (documented). Gated behind an opt-in flag; on success the
  # session is minted exactly like the password path. No lockout (nothing to brute-force); the rate limit
  # still applies. `OidcConfig.load/0` fails closed when the deployment is not fully configured.
  defp authenticate_token(jwt, correlation_id, %{socket: socket, transport: transport, client_ip: client_ip} = state) do
    with :ok <- ensure_oidc_allowed(),
         :ok <- check_auth_rate_limit(client_ip),
         {:ok, config} <- OidcConfig.load(),
         {:ok, %{username: username, permissions: permissions}} <- JwtProvider.authenticate(jwt, config) do
      {:ok, token} = SessionManager.create_session(username, permissions, client_ip, "")
      Logger.info(I18n.t(:auth_success, username: username))

      Malachi.AuditLog.log_event(
        :auth_success,
        %{username: username, ip: client_ip},
        "token_authenticate",
        :success,
        %{}
      )

      validate_token_and_respond(token, correlation_id, state, client_ip)
    else
      {:error, reason} ->
        Malachi.AuditLog.log_event(:auth_failure, %{ip: client_ip}, "token_authenticate", :failure, %{reason: reason})
        transport.send(socket, Wire.encode_error(correlation_id, oidc_client_error(reason)))
        {:error, reason}
    end
  end

  defp ensure_oidc_allowed do
    if Application.get_env(:malachi, :oidc_auth, false), do: :ok, else: {:error, :oidc_auth_disabled}
  end

  # A token-validation or identity-mapping failure collapses to :invalid_credentials so we never reveal why a
  # token was rejected or which identities exist; config/protocol errors (feature off, misconfigured) surface.
  # The rate limit is no secret about the token either: it names itself, as on the password and mTLS paths,
  # so a client knows to back off.
  defp oidc_client_error(reason) when reason in [:oidc_auth_disabled, :oidc_misconfigured, :rate_limit_exceeded],
    do: reason

  defp oidc_client_error(_validation_or_identity_error), do: :invalid_credentials

  # Reads request frames and dispatches each; loops until the socket closes or errors. A frame that opens a
  # producer or consume stream switches the connection into `streams_loop/2` for the rest of its life.
  defp receive_loop(%{socket: socket, transport: transport, buffer: buffer} = state) do
    recv_timeout = Application.get_env(:malachi, :tcp_recv_timeout, 30_000)

    case recv_data(socket, transport, 0, recv_timeout) do
      {:ok, data} ->
        case process_buffered_frames(buffer <> data, state) do
          {:more, remaining} -> receive_loop(%{state | buffer: remaining})
          {:streams, streams, remaining} -> streams_loop(%{state | buffer: remaining}, streams)
          {:close, _reason} -> close_oversized(state)
        end

      {:error, _} ->
        close_socket(socket, transport)
    end
  end

  # Processes complete frames until the buffer is exhausted (`{:more, trailing}`), a frame opens a stream
  # (`{:streams, streams, trailing}`, carrying any frames buffered after it), or an oversized frame is seen
  # (`{:close, reason}`).
  defp process_buffered_frames(buffer, state) do
    case Wire.decode_frame(buffer, max_frame_size()) do
      {:ok, frame_body, rest} ->
        case process_authenticated(frame_body, state) do
          :ok ->
            process_buffered_frames(rest, state)

          {:opened, kind, corr, opened} ->
            streams =
              TCPProtocol.stream_opened(
                state.socket,
                state.transport,
                ConnectionStreams.new(state.client_ip),
                kind,
                corr,
                opened
              )

            {:streams, streams, rest}
        end

      :incomplete ->
        {:more, buffer}

      {:error, :frame_too_large} ->
        {:close, :frame_too_large}
    end
  end

  @compile {:inline, process_authenticated: 2}
  defp process_authenticated(frame_body, %{socket: socket, session: session, transport: transport}) do
    TCPProtocol.process_frame(socket, frame_body, session, transport)
  end

  # A connection holding streams (`Malachi.ConnectionStreams`), producer and consume streams alike: switched
  # to active mode so a single `receive` takes the client's frames (appends, read acks, closes, opens and any
  # other request) and the broker's messages: answers to the appends in flight, views to read consume pages
  # from, and moves. The socket is read only while every producer stream has room in its window, so a
  # producer that outruns its grant is held back by TCP. Idle (no append in flight, no consume stream open
  # and no frame) for the request timeout, the connection closes, as one in request mode does.
  defp streams_loop(%{buffer: buffer} = state, streams) do
    state = active(state)

    case handle_streams_buffer(buffer, state, streams) do
      {:more, remaining, streams} -> streams_recv(%{state | buffer: remaining}, arm_if_room(state, streams))
      {:close, _reason, streams} -> close_streams(state, streams)
    end
  end

  # An oversized frame ends the connection like a close does: the in-order jobs the client sent before it
  # still run (`Malachi.ConnectionStreams.hand_off/1`).
  defp close_streams(state, streams) do
    :ok = ConnectionStreams.hand_off(streams)
    close_oversized(state)
  end

  defp streams_closed(socket, transport, streams) do
    :ok = ConnectionStreams.hand_off(streams)
    close_socket(socket, transport)
  end

  # The connection is idle from the last thing that was about its streams: a frame from the client or a
  # message for its streams. An operator's listing (`Malachi.ProducerDirectory`) is answered without
  # counting, so watching a node does not keep its idle connections open.
  defp active(state), do: Map.put(state, :idle_since, System.monotonic_time(:millisecond))

  defp idle_left(state) do
    idle_timeout = Application.get_env(:malachi, :tcp_recv_timeout, 30_000)
    max(idle_timeout - (System.monotonic_time(:millisecond) - state.idle_since), 0)
  end

  defp streams_recv(%{socket: socket, transport: transport, buffer: buffer} = state, streams) do
    receive do
      {tag, ^socket, data} when tag in [:tcp, :ssl] ->
        state = active(state)

        case handle_streams_buffer(buffer <> data, state, streams) do
          {:more, remaining, streams} -> streams_recv(%{state | buffer: remaining}, arm_if_room(state, streams))
          {:close, _reason, streams} -> close_streams(state, streams)
        end

      # the client's leave or commit still waiting behind a running one is run all the same
      {tag, ^socket} when tag in [:tcp_closed, :ssl_closed] ->
        streams_closed(socket, transport, streams)

      {tag, ^socket, _reason} when tag in [:tcp_error, :ssl_error] ->
        streams_closed(socket, transport, streams)

      {:describe_producer_streams, _from, _ref} = asked ->
        :ok = Malachi.ProducerDirectory.answer(asked, streams)
        streams_recv(state, streams)

      message ->
        state = active(state)

        case ConnectionStreams.handle_message(streams, message) do
          # a job that ended may have made room for frames left in the buffer
          {streams, frames} ->
            Enum.each(frames, &transport.send(socket, &1))

            case handle_streams_buffer(buffer, state, streams) do
              {:more, remaining, streams} -> streams_recv(%{state | buffer: remaining}, arm_if_room(state, streams))
              {:close, _reason, streams} -> close_streams(state, streams)
            end

          :no ->
            streams_recv(state, streams)
        end
    after
      idle_left(state) ->
        if ConnectionStreams.busy?(streams),
          do: streams_recv(active(state), streams),
          else: close_socket(socket, transport)
    end
  end

  # A connection at its cap of jobs (`Malachi.ConnectionStreams.job_room?/1`) leaves the rest of the buffer
  # unread; the end of a job reads it on.
  defp handle_streams_buffer(buffer, state, streams) do
    if ConnectionStreams.job_room?(streams),
      do: handle_streams_frame(buffer, state, streams),
      else: {:more, buffer, streams}
  end

  defp handle_streams_frame(buffer, %{socket: socket, session: session, transport: transport} = state, streams) do
    case Wire.decode_frame(buffer, max_frame_size()) do
      {:ok, frame_body, rest} ->
        streams = TCPProtocol.process_streams_frame(socket, frame_body, session, transport, streams)
        handle_streams_buffer(rest, state, streams)

      :incomplete ->
        {:more, buffer, streams}

      {:error, :frame_too_large} ->
        {:close, :frame_too_large, streams}
    end
  end

  # Re-arms the socket for one more delivery only while every producer stream has room: a full window stops
  # the reads, and the ack that frees it arms them again.
  defp arm_if_room(state, streams) do
    if ConnectionStreams.room?(streams), do: arm_active(state)
    streams
  end

  # The largest request frame the server will accept. A declared length beyond this is rejected as soon as
  # the length prefix arrives, bounding the memory a single connection can force the server to buffer.
  defp max_frame_size, do: Application.get_env(:malachi, :max_frame_size, 16_777_216)

  # Answers an oversized frame with a single error response (no correlation id is trustworthy on a hostile
  # frame, so 0), best-effort: the caller then closes the connection.
  defp send_oversized_error(socket, transport), do: transport.send(socket, Wire.encode_error(0, :frame_too_large))

  defp close_oversized(%{socket: socket, transport: transport}) do
    send_oversized_error(socket, transport)
    close_socket(socket, transport)
  end

  defp arm_active(%{socket: socket, transport: transport}), do: set_socket_opts(socket, transport, active: :once)

  defp close_socket(socket, :ssl), do: :ssl.close(socket)
  defp close_socket(socket, :gen_tcp), do: :gen_tcp.close(socket)

  # Pre-auth errors (limits) have no correlation id yet, so they use 0.
  defp send_error(socket, reason, transport) do
    transport.send(socket, Wire.encode_error(0, reason))
  end

  # Socket helper functions
  defp recv_data(socket, :ssl, length, timeout), do: :ssl.recv(socket, length, timeout)
  defp recv_data(socket, :gen_tcp, length, timeout), do: :gen_tcp.recv(socket, length, timeout)

  defp set_socket_opts(socket, :ssl, opts), do: :ssl.setopts(socket, opts)
  defp set_socket_opts(socket, :gen_tcp, opts), do: :inet.setopts(socket, opts)
end
