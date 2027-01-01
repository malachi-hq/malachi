defmodule Malachi.Console.TLSTest do
  # The console's listener over real TLS, with the certificate a node would serve its clients with.
  #
  # async: false. The endpoint reads its settings from the application, and the slots are the node's.
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog
  import Malachi.Test.HubHelper, only: [never_answers: 0]

  alias Malachi.Console.Endpoint
  alias Malachi.Console.HeaderDeadline
  alias Malachi.Console.Slots
  alias Malachi.Console.StreamHub
  alias Malachi.Console.TLSTransport
  alias Malachi.HTTP.Limits
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.CertFixtures
  alias Malachi.Test.ConsoleFixture
  alias Malachi.Test.HttpClient
  alias Malachi.Test.PollingHelper
  alias Malachi.Test.TmpDir
  alias Malachi.TLS.ServerOptions

  doctest Malachi.Console.TLSTransport

  @moduletag :tmp_dir

  @keys [
    :enable_tls,
    :dashboard_tls,
    :tls_certfile,
    :tls_keyfile,
    :tls_cacertfile,
    :tls_verify,
    :tls_fail_if_no_peer_cert,
    :dashboard_recv_timeout_ms,
    :console_max_connections_per_ip,
    :console_stream
  ]

  setup_all do
    dir = TmpDir.path("console_tls")
    on_exit(fn -> File.rm_rf!(dir) end)
    %{certs: CertFixtures.ca_signed!(dir)}
  end

  setup %{certs: certs} do
    previous = for key <- @keys, do: {key, Application.fetch_env(:malachi, key)}

    on_exit(fn ->
      for {key, value} <- previous do
        case value do
          {:ok, value} -> Application.put_env(:malachi, key, value)
          :error -> Application.delete_env(:malachi, key)
        end
      end
    end)

    put(enable_tls: true, dashboard_tls: true, tls_certfile: certs.cert, tls_keyfile: certs.key)
    # a connection another test left closing would still be counted
    eventually(fn -> held() == 0 end)
    :ok
  end

  defp put(settings), do: for({key, value} <- settings, do: Application.put_env(:malachi, key, value))

  defp start!,
    do: ConsoleFixture.start_endpoint!(:"tls_#{System.unique_integer([:positive])}", ConsoleFixture.bundle!())

  defp eventually(condition), do: assert(PollingHelper.wait_until(condition, timeout: 8_000) == :ok)

  defp held, do: Map.get(Slots.in_use(:connections), {127, 0, 0, 1}, 0)

  defp tls!(port) do
    {:ok, socket} = HttpClient.connect_tls(port)
    socket
  end

  # The server's process for the client `socket`, once it is registered.
  defp connection!(socket) do
    {:ok, local} = :ssl.sockname(socket)

    eventually(fn -> connection(local) != nil end)
    connection(local)
  end

  defp connection(local) do
    HeaderDeadline.registry()
    |> Registry.select([{{:"$1", :"$2", :"$3"}, [], [{{:"$1", :"$3"}}]}])
    |> Enum.find_value(fn {pid, {_watchdog, socket}} ->
      if Process.alive?(pid) and ThousandIsland.Socket.peername(socket) == {:ok, local}, do: pid
    end)
  end

  describe "a client" do
    test "that trusts the CA is served, on one connection for several requests", %{certs: certs} do
      port = start!()
      {:ok, socket} = HttpClient.connect_tls(port, verify: :verify_peer, cacertfile: certs.ca)

      assert {:ok, %{status: 200}} = HttpClient.request(socket, "GET", "/health")
      assert {:ok, %{status: 200, body: body}} = HttpClient.request(socket, "GET", "/assets/app-3f2aB9x1.js")
      assert body == ConsoleFixture.script_body()
      HttpClient.close(socket)
    end

    test "is never asked for a certificate, though the client protocol demands one", %{certs: certs} do
      put(tls_verify: "verify_peer", tls_fail_if_no_peer_cert: true, tls_cacertfile: certs.ca)
      socket = tls!(start!())
      assert {:ok, %{status: 200}} = HttpClient.request(socket, "GET", "/health")
      HttpClient.close(socket)
    end

    test "gets Secure cookies and is told to stay on HTTPS" do
      socket = tls!(start!())
      {:ok, csrf} = HttpClient.request(socket, "GET", "/csrf")
      assert HttpClient.header(csrf, "strict-transport-security") == "max-age=31536000"
      assert HttpClient.header(csrf, "set-cookie") =~ "; Secure"
      HttpClient.close(socket)
    end

    test "that offers HTTP/2 gets HTTP/1.1, which the header deadline relies on" do
      options = [verify: :verify_none, alpn_advertised_protocols: ["h2", "http/1.1"]]
      {:ok, socket} = HttpClient.connect_tls(start!(), options)
      assert :ssl.negotiated_protocol(socket) == {:ok, "http/1.1"}
      HttpClient.close(socket)
    end

    test "that asks for less than TLS 1.2 is refused" do
      options = [verify: :verify_none, versions: [:"tlsv1.1"]]
      port = start!()
      capture_log(fn -> assert {:error, _refused} = HttpClient.connect_tls(port, options) end)
    end
  end

  describe "plain HTTP on the port" do
    test "is refused without an HTTP answer, and Erlang writes nothing of its own about it" do
      port = start!()

      log =
        capture_log(fn ->
          {:ok, socket} = HttpClient.connect(port)
          :ok = HttpClient.send_raw(socket, HttpClient.encode("POST", "/login"))
          assert {:ok, answer} = :gen_tcp.recv(socket, 0, 2_000)
          # a TLS alert, record type 21
          assert <<21, _rest::binary>> = answer
          HttpClient.close(socket)
          eventually(fn -> held() == 0 end)
        end)

      refute log =~ "TLS :server"
      # nor does the node: the health check of this very machine tries HTTP first
      refute log =~ "plain HTTP request"
    end

    test "from elsewhere is warned about, once an interval", %{certs: certs} do
      :persistent_term.erase(TLSTransport.plain_http_warning_key())
      on_exit(fn -> :persistent_term.erase(TLSTransport.plain_http_warning_key()) end)
      # The alert Erlang really gives for one, so a release that words it otherwise fails here.
      refused = refused_handshake(certs, HttpClient.encode("GET", "/metrics"))
      elsewhere = {:ok, {{10, 1, 2, 3}, 5_000}}

      log = capture_log(fn -> for _ <- 1..3, do: TLSTransport.warn_on_plain_http(refused, elsewhere) end)
      assert [_once] = Regex.scan(~r/A plain HTTP request from 10\.1\.2\.3 was refused/, log)
    end

    test "is not what a client that speaks something else is taken for", %{certs: certs} do
      refused = refused_handshake(certs, <<0x05, 0x01, 0x00, 0::64>>)
      assert {:error, {:tls_alert, _alert}} = refused
      :persistent_term.erase(TLSTransport.plain_http_warning_key())
      elsewhere = {:ok, {{10, 1, 2, 3}, 5_000}}
      assert capture_log(fn -> TLSTransport.warn_on_plain_http(refused, elsewhere) end) == ""
    end

    test "loopback is this machine, in each of its spellings" do
      for address <- [{127, 0, 0, 1}, {127, 8, 8, 8}, {0, 0, 0, 0, 0, 0, 0, 1}, {0, 0, 0, 0, 0, 0xFFFF, 0x7F00, 1}],
          do: assert(TLSTransport.loopback?(address))

      for address <- [{10, 0, 0, 1}, {0x2001, 0xDB8, 0, 0, 0, 0, 0, 1}], do: refute(TLSTransport.loopback?(address))
    end

    # What a handshake answers when the client opens with `bytes`.
    defp refused_handshake(certs, bytes) do
      options = [certfile: certs.cert, keyfile: certs.key, active: false, mode: :binary, log_level: :none]
      {:ok, listener} = TLSTransport.listen(0, options)
      {:ok, {_address, port}} = TLSTransport.sockname(listener)
      {:ok, client} = HttpClient.connect(port)
      :ok = HttpClient.send_raw(client, bytes)
      {:ok, socket} = TLSTransport.accept(listener)
      result = TLSTransport.handshake(socket)
      HttpClient.close(client)
      TLSTransport.close(listener)
      result
    end
  end

  describe "a handshake nobody finishes" do
    test "counts against its address from the start, and one past the bound is closed" do
      put(console_max_connections_per_ip: 2, dashboard_recv_timeout_ms: 30_000)
      port = start!()
      stalled = for _ <- 1..2, do: elem(HttpClient.connect(port), 1)
      eventually(fn -> held() == 2 end)

      {:ok, third} = HttpClient.connect(port)
      # told so in TLS (alerts, record type 21) before anything was read from it, and closed
      alerts = until_closed(third)
      assert alerts != [] and Enum.all?(alerts, &match?(<<21, _rest::binary>>, &1))
      assert held() == 2

      Enum.each(stalled, &HttpClient.close/1)
      eventually(fn -> held() == 0 end)
      socket = tls!(port)
      assert {:ok, %{status: 200}} = HttpClient.request(socket, "GET", "/health")
      HttpClient.close(socket)
    end

    # What comes before the connection closes: one alert or two, together or apart.
    defp until_closed(socket) do
      case :gen_tcp.recv(socket, 0, 2_000) do
        {:ok, bytes} -> [bytes | until_closed(socket)]
        {:error, :closed} -> []
      end
    end

    test "ends at the deadline a request's headers have" do
      put(dashboard_recv_timeout_ms: 200)
      {:ok, socket} = HttpClient.connect(start!())
      assert {:error, :closed} = :gen_tcp.recv(socket, 0, 2_000)
      eventually(fn -> held() == 0 end)
    end
  end

  describe "the header deadline" do
    test "stops a connection idle between requests, though its socket says nothing when closed" do
      put(dashboard_recv_timeout_ms: 400)
      socket = tls!(start!())
      assert {:ok, %{status: 200}} = HttpClient.request(socket, "GET", "/health")

      connection = connection!(socket)
      ref = Process.monitor(connection)
      # Bandit's own timeout is twice the deadline: the reason says which of the two it was
      assert_receive {:DOWN, ^ref, :process, ^connection, {:shutdown, :header_deadline}}, 3_000
      assert HttpClient.closed?(socket)
    end

    test "cuts off a request whose headers never finish" do
      put(dashboard_recv_timeout_ms: 300)
      socket = tls!(start!())
      :ok = HttpClient.send_raw(socket, "GET / HTTP/1.1\r\nHost: localhost\r\nX-Slow: 1\r\n")
      assert HttpClient.closed?(socket, 2_000)
      eventually(fn -> held() == 0 end)
    end
  end

  describe "a stream" do
    setup do
      name = :"tls_hub_#{System.unique_integer([:positive])}"
      read = fn -> {:ok, %{"system" => %{"run_queue" => 0}, "topics" => %{}}} end

      start_supervised!({StreamHub, name: name, read: read, read_serving: &never_answers/0, interval_ms: 3_600_000})
      # no heartbeat inside the test, so nothing but the client's own leaving can end one
      put(console_stream: [hub: name, heartbeat_ms: 60_000])
      eventually(fn -> Slots.in_use(:streams) == %{} end)
      %{token: AccessHelper.account!("tls_stream_viewer", [], :viewer)}
    end

    defp open_stream!(port, token) do
      socket = tls!(port)
      headers = [{"Authorization", "Bearer #{token}"}]
      :ok = HttpClient.send_raw(socket, HttpClient.encode("GET", "/api/v1/stream", headers))
      read_until!(socket, "event: ")
      socket
    end

    defp read_until!(socket, text, read \\ "") do
      if read =~ text do
        read
      else
        {:ok, more} = :ssl.recv(socket, 0, 2_000)
        read_until!(socket, text, read <> more)
      end
    end

    test "whose client leaves frees its slot at once, not at the next write", ctx do
      socket = open_stream!(start!(), ctx.token)
      assert map_size(Slots.in_use(:streams)) == 1
      HttpClient.close(socket)
      eventually(fn -> Slots.in_use(:streams) == %{} end)
    end

    test "goes on when its client sends something, and ends when the endpoint stops", ctx do
      name = :"tls_stop_#{System.unique_integer([:positive])}"
      start_supervised!({Endpoint, {0, name: name}}, id: name)
      socket = open_stream!(Endpoint.port(name), ctx.token)

      :ok = HttpClient.send_raw(socket, HttpClient.encode("GET", "/health"))
      Process.sleep(100)
      assert map_size(Slots.in_use(:streams)) == 1

      {stopped_us, :ok} = :timer.tc(fn -> stop_supervised(name) end)
      assert stopped_us < 1_500_000
      assert read_until!(socket, "0\r\n\r\n")
      HttpClient.close(socket)
    end
  end

  describe "the listener" do
    test "takes the node's certificate, versions and ciphers, and asks for no certificate", %{certs: certs} do
      options = Endpoint.bandit_options(0, :absent)
      island = options[:thousand_island_options]
      transport = island[:transport_options]

      assert options[:scheme] == :https
      assert island[:transport_module] == TLSTransport
      assert island[:handshake_timeout] == Limits.recv_timeout_ms()
      assert Keyword.take(transport, [:certfile, :keyfile]) == [certfile: certs.cert, keyfile: certs.key]
      assert transport[:versions] == ServerOptions.listener()[:versions]
      assert transport[:ciphers] == ServerOptions.listener()[:ciphers]
      assert transport[:verify] == :verify_none
      assert transport[:hibernate_after] == 5_000
    end

    test "says at start that it serves HTTPS, and warns when it was told not to" do
      log = capture_log(&start!/0)
      assert log =~ "serving at https://localhost:"
      assert log =~ "this port serves HTTPS"

      put(dashboard_tls: false)
      log = capture_log(&start!/0)
      assert log =~ "serving at http://localhost:"
      assert log =~ "The console serves plain HTTP because of MALACHI_DASHBOARD_TLS=false"

      put(enable_tls: false)
      refute capture_log(&start!/0) =~ "MALACHI_DASHBOARD_TLS"
    end

    test "a certificate that cannot be read stops the boot, with its path" do
      put(tls_certfile: "/nonexistent/server.crt")
      name = :"tls_bad_#{System.unique_integer([:positive])}"
      assert {:error, {{:EXIT, {error, _stack}}, _child}} = start_supervised({Endpoint, {0, name: name}})
      assert Exception.message(error) =~ "/nonexistent/server.crt"
      assert Endpoint.port(name) == nil
    end
  end
end
