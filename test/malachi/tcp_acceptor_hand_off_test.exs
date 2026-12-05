defmodule Malachi.TCPAcceptorHandOffTest do
  # The acceptor hands each accepted socket to a fresh connection process. These tests drive the failure
  # paths of that hand-off with real sockets: a `:gen_tcp` transfer fails for real when the caller is not
  # the socket's owner, which is arranged by letting a helper process accept the socket and keep it. The
  # observable that matters is the descriptor: a failed hand-off must leave no port open behind it.
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Malachi.TCPAcceptor
  alias Malachi.Test.CertFixtures
  alias Malachi.Test.TmpDir
  alias Malachi.Wire

  @tcp_opts [:binary, packet: 0, active: false, reuseaddr: true]

  setup do
    # Keep this IP's auth rate limit clear so the bogus-credentials probes reach authentication.
    Malachi.RateLimiter.reset_bucket("127.0.0.1", :auth)
    :ok
  end

  describe "metric" do
    test "increment_socket_hand_off_failed/0 bumps the counter the system snapshot reports" do
      before = hand_off_failures()

      assert :ok = Malachi.Metrics.increment_socket_hand_off_failed()

      assert hand_off_failures() == before + 1
      assert Malachi.Metrics.get_system_metrics().connections.hand_off_failed == before + 1
    end
  end

  describe "gen_tcp" do
    setup do
      {:ok, listen} = :gen_tcp.listen(0, @tcp_opts)
      {:ok, port} = :inet.port(listen)
      on_exit(fn -> :gen_tcp.close(listen) end)
      %{listen: listen, port: port}
    end

    test "a failed transfer closes the socket, ends the waiting process and is counted", ctx do
      {client, socket, _owner} = accept_owned_elsewhere(ctx)
      before = hand_off_failures()

      {{result, waiter}, log} = with_log(fn -> traced_hand_off(socket, :gen_tcp) end)

      assert {:error, :not_owner} = result
      assert log =~ "Failed to hand the accepted socket to its connection process: :not_owner"
      ref = Process.monitor(waiter)
      # It exits on the failure signal, long before its own 5s wait would expire.
      assert_receive {:DOWN, ^ref, :process, ^waiter, _}, 1_000
      # The port is gone, so no active-mode message for it can ever reach the acceptor.
      assert Port.info(socket) == nil
      # Well under the 10s auth timeout, so a connection process still serving the socket would show up
      # here as a timeout rather than as a close.
      assert {:error, :closed} = :gen_tcp.recv(client, 0, 2_000)
      assert hand_off_failures() == before + 1
    end

    test "a wait that expires closes the socket", ctx do
      {:ok, client} = :gen_tcp.connect(~c"127.0.0.1", ctx.port, @tcp_opts)
      {:ok, socket} = :gen_tcp.accept(ctx.listen, 1_000)

      # The test keeps ownership and never signals, as when the acceptor fails to finish a hand-off.
      waiter = spawn(fn -> TCPAcceptor.await_socket_ready(socket, :gen_tcp, 50) end)
      ref = Process.monitor(waiter)

      assert_receive {:DOWN, ^ref, :process, ^waiter, :normal}, 1_000
      assert {:error, :closed} = :gen_tcp.recv(client, 0, 1_000)
      assert Port.info(socket) == nil
    end

    test "the failure signal ends the wait without touching the socket", ctx do
      {:ok, client} = :gen_tcp.connect(~c"127.0.0.1", ctx.port, @tcp_opts)
      {:ok, socket} = :gen_tcp.accept(ctx.listen, 1_000)

      waiter = spawn(fn -> TCPAcceptor.await_socket_ready(socket, :gen_tcp, 5_000) end)
      ref = Process.monitor(waiter)
      send(waiter, :hand_off_failed)
      assert_receive {:DOWN, ^ref, :process, ^waiter, :normal}, 1_000

      # Closing is the acceptor's job on that path; the waiting process must leave the socket alone.
      assert :ok = :gen_tcp.send(socket, "ping")
      assert {:ok, "ping"} = :gen_tcp.recv(client, 4, 1_000)
      assert :ok = :gen_tcp.send(client, "pong")
      assert {:ok, "pong"} = :gen_tcp.recv(socket, 4, 1_000)

      :gen_tcp.close(socket)
      :gen_tcp.close(client)
    end

    test "a burst of failed hand-offs leaves no descriptor behind", ctx do
      accepted = for _ <- 1..20, do: accept_owned_elsewhere(ctx)
      before = hand_off_failures()

      {results, _log} =
        with_log(fn ->
          for {_client, socket, _owner} <- accepted, do: TCPAcceptor.hand_off_client(socket, :gen_tcp)
        end)

      assert Enum.all?(results, &match?({:error, :not_owner}, &1))
      # Every helper owner is still alive here: before the fix their sockets stayed open with them.
      assert Enum.all?(accepted, fn {_client, _socket, owner} -> Process.alive?(owner) end)
      assert Enum.all?(accepted, fn {_client, socket, _owner} -> Port.info(socket) == nil end)
      assert hand_off_failures() == before + 20

      for {client, _socket, _owner} <- accepted, do: :gen_tcp.close(client)
    end

    test "a successful hand-off serves the client", ctx do
      {:ok, client} = :gen_tcp.connect(~c"127.0.0.1", ctx.port, @tcp_opts)
      {:ok, socket} = :gen_tcp.accept(ctx.listen, 1_000)

      assert {:ok, pid} = TCPAcceptor.hand_off_client(socket, :gen_tcp)
      assert is_pid(pid)

      assert {:ok, body} = bogus_auth(client, &:gen_tcp.send/2, &:gen_tcp.recv/3)
      assert {1, error_code, _payload} = Wire.decode_response(body)
      assert error_code != 0

      :gen_tcp.close(client)
    end
  end

  describe "ssl" do
    setup do
      dir = TmpDir.path("malachi_hand_off_test")
      on_exit(fn -> File.rm_rf!(dir) end)
      %{certfile: certfile, keyfile: keyfile} = CertFixtures.server_cert!(dir)

      opts =
        @tcp_opts ++
          [
            certfile: String.to_charlist(certfile),
            keyfile: String.to_charlist(keyfile),
            versions: [:"tlsv1.3", :"tlsv1.2"]
          ]

      {:ok, listen} = :ssl.listen(0, opts)
      {:ok, {_ip, port}} = :ssl.sockname(listen)
      on_exit(fn -> :ssl.close(listen) end)
      %{listen: listen, port: port}
    end

    test "a transfer that finds the TLS connection gone is counted and never reaches the handshake", ctx do
      {:ok, client} = :gen_tcp.connect(~c"127.0.0.1", ctx.port, @tcp_opts)
      test = self()

      # The helper is the socket's owner; when it exits, ssl ends the not-yet-handshaken socket.
      owner =
        spawn(fn ->
          {:ok, socket} = :ssl.transport_accept(ctx.listen, 1_000)
          send(test, {:accepted, socket})
        end)

      assert_receive {:accepted, socket}, 1_000
      ref = Process.monitor(owner)
      assert_receive {:DOWN, ^ref, :process, ^owner, _}, 1_000
      await_ssl_connection_gone(socket)

      failures = hand_off_failures()
      handshake_failures = metric(:tls_handshake_failed)

      {{result, waiter}, log} = with_log(fn -> traced_hand_off(socket, :ssl) end)

      assert {:error, :closed} = result
      ref = Process.monitor(waiter)
      assert_receive {:DOWN, ^ref, :process, ^waiter, _}, 1_000
      assert log =~ "Failed to hand the accepted socket to its connection process: :closed"
      assert hand_off_failures() == failures + 1
      # The connection process exited on the failure signal instead of attempting the handshake.
      assert metric(:tls_handshake_failed) == handshake_failures
      assert_peer_closed(client)
    end

    test "a wait that expires leaves nothing open: ssl ends the socket with its owner", ctx do
      {:ok, client} = :gen_tcp.connect(~c"127.0.0.1", ctx.port, @tcp_opts)
      {:ok, socket} = :ssl.transport_accept(ctx.listen, 1_000)

      waiter = spawn(fn -> TCPAcceptor.await_socket_ready(socket, :ssl, 50) end)
      ref = Process.monitor(waiter)
      assert :ok = :ssl.controlling_process(socket, waiter)

      assert_receive {:DOWN, ^ref, :process, ^waiter, :normal}, 1_000
      assert_peer_closed(client)
    end

    test "a successful hand-off completes the handshake and serves the client", ctx do
      client_opts = [:binary, packet: 0, active: false, verify: :verify_none, versions: [:"tlsv1.3", :"tlsv1.2"]]
      test = self()

      # The client side is connected in a task (the handshake needs the server side running) and then
      # handed to the test, since a socket would close with the task that owns it.
      connect =
        Task.async(fn ->
          with {:ok, client} <- :ssl.connect(~c"127.0.0.1", ctx.port, client_opts, 5_000),
               :ok <- :ssl.controlling_process(client, test) do
            {:ok, client}
          end
        end)

      {:ok, socket} = :ssl.transport_accept(ctx.listen, 1_000)
      assert {:ok, pid} = TCPAcceptor.hand_off_client(socket, :ssl)
      assert is_pid(pid)

      assert {:ok, client} = Task.await(connect)
      # The handshake ran in the connection process, which now owns the client side of the hand-off.
      assert {:ok, body} = bogus_auth(client, &:ssl.send/2, &:ssl.recv/3)
      assert {1, error_code, _payload} = Wire.decode_response(body)
      assert error_code != 0

      :ssl.close(client)
    end
  end

  # Connects a client and lets a helper process accept it and stay alive as the socket's owner, so a
  # hand-off attempted from the test process fails for real with `{:error, :not_owner}`.
  defp accept_owned_elsewhere(%{listen: listen, port: port}) do
    test = self()

    owner =
      spawn(fn ->
        {:ok, socket} = :gen_tcp.accept(listen, 1_000)
        send(test, {:accepted, self(), socket})

        receive do
          :stop -> :ok
        end
      end)

    {:ok, client} = :gen_tcp.connect(~c"127.0.0.1", port, @tcp_opts)
    assert_receive {:accepted, ^owner, socket}, 1_000
    on_exit(fn -> send(owner, :stop) end)
    {client, socket, owner}
  end

  # Runs a hand-off from a stand-in for the acceptor, traced so the connection process it spawns is
  # caught (a process cannot trace itself). Returns the hand-off result and that process.
  defp traced_hand_off(socket, transport) do
    test = self()

    stand_in =
      spawn(fn ->
        receive do
          :go -> send(test, {:result, TCPAcceptor.hand_off_client(socket, transport)})
        end
      end)

    :erlang.trace(stand_in, true, [:procs])
    send(stand_in, :go)
    assert_receive {:result, result}, 1_000
    assert_receive {:trace, ^stand_in, :spawn, waiter, _}, 1_000
    {result, waiter}
  end

  # Reads from the client side until the server end is gone. ssl may say goodbye first (an alert and a
  # close_notify), so data before the close is skipped; a timeout means the socket is still open.
  defp assert_peer_closed(client) do
    case :gen_tcp.recv(client, 0, 2_000) do
      {:ok, _goodbye} -> assert_peer_closed(client)
      other -> assert other == {:error, :closed}
    end
  end

  # Sends a bogus-credentials auth request and reads the framed answer.
  defp bogus_auth(client, send_fun, recv_fun) do
    frame = Wire.encode_request(Wire.auth_key(), 1, Wire.encode_auth_req("nobody", "nope"))
    :ok = send_fun.(client, frame)
    recv_frame(client, recv_fun, "")
  end

  defp recv_frame(client, recv_fun, buffer) do
    case Wire.decode_frame(buffer) do
      {:ok, body, _rest} ->
        {:ok, body}

      :incomplete ->
        case recv_fun.(client, 0, 5_000) do
          {:ok, data} -> recv_frame(client, recv_fun, buffer <> data)
          other -> other
        end
    end
  end

  # While its connection process lives, a not-yet-handshaken ssl socket answers every query with
  # `notsup_on_transport_accept_socket`; once that process is gone the answer is `{:error, :closed}`.
  defp await_ssl_connection_gone(socket, attempts \\ 100)

  defp await_ssl_connection_gone(_socket, 0), do: flunk("the ssl connection process never stopped")

  defp await_ssl_connection_gone(socket, attempts) do
    case :ssl.connection_information(socket) do
      {:error, :closed} ->
        :ok

      {:error, :notsup_on_transport_accept_socket} ->
        Process.sleep(10)
        await_ssl_connection_gone(socket, attempts - 1)
    end
  end

  defp hand_off_failures, do: metric(:socket_hand_off_failed)

  defp metric(key) do
    case :ets.lookup(:malachi_metrics, key) do
      [{^key, value}] -> value
      [] -> 0
    end
  end
end
