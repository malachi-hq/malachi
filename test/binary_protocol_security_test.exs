defmodule Malachi.BinaryProtocolSecurityTest do
  # Security surface of the binary Malachi.Wire log protocol over the real TCP server: authentication,
  # permissions, malformed frames, and fuzzing/robustness. Replaces the old JSON queue/channel protocol
  # security suites (removed in B3a) with coverage of the protocol that actually ships (B1b-ii). The
  # underlying infra (Auth/RateLimiter/LockoutManager) keeps its own unit tests.
  use ExUnit.Case, async: false

  alias Malachi.Test.StreamTCP
  alias Malachi.Test.TCPHelper
  alias Malachi.Wire

  # the stream keys route through the group router's topology, which another test's sharded broker can
  # leave naming vnodes this broker does not hold
  setup {Malachi.Test.RouterTopology, :clear}

  defp uniq, do: System.unique_integer([:positive])

  defp connect do
    {:ok, socket} = TCPHelper.connect()
    socket
  end

  defp connect_auth(user \\ "app", pass \\ "app123") do
    socket = connect()
    {:ok, _token} = TCPHelper.authenticate_wire(socket, user, pass)
    socket
  end

  # decodes an error response payload (the reason travels as a length-prefixed string)
  defp reason(payload), do: Wire.decode_auth_resp(payload)

  describe "authentication" do
    test "rejects invalid credentials" do
      socket = connect()
      assert {:error, _reason} = TCPHelper.authenticate_wire(socket, "app", "wrong-password")
      :gen_tcp.close(socket)
    end

    test "requires auth as the first frame: a non-auth frame is rejected" do
      socket = connect()
      # a producer stream's open before authenticating
      :ok = :gen_tcp.send(socket, Wire.encode_request(Wire.open_stream_key(), 7, <<>>))

      assert {:ok, body} = TCPHelper.recv_frame(socket, timeout: 1_000)
      assert {7, code, payload} = Wire.decode_response(body)
      assert code == Wire.error_code()
      assert reason(payload) == "auth_required"
      :gen_tcp.close(socket)
    end

    test "a malformed first frame does not crash the server" do
      socket = connect()
      # a frame whose body is too short to be a request envelope
      :ok = :gen_tcp.send(socket, Wire.encode_frame(<<0, 1>>))
      # the server answers an error and/or closes; either way it must stay up
      _ = TCPHelper.recv_frame(socket, timeout: 500)
      :gen_tcp.close(socket)

      TCPHelper.assert_server_alive()
    end
  end

  describe "permissions" do
    test "a producer stream requires :produce" do
      socket = connect_auth("consumer", "consumer123")
      assert StreamTCP.open(socket, "t_#{uniq()}", routes_version: 0) == {:error, "permission_denied"}
      :gen_tcp.close(socket)
    end

    test "a range read requires :consume" do
      socket = connect_auth("producer", "producer123")
      assert StreamTCP.fetch_range(socket, "t_#{uniq()}", routes_version: 0) == {:error, "permission_denied"}
      assert StreamTCP.open_consume(socket, "t_#{uniq()}", routes_version: 0) == {:error, "permission_denied"}
      :gen_tcp.close(socket)
    end
  end

  describe "malformed frames (authenticated)" do
    test "an unknown api_key errors and the connection keeps serving" do
      socket = connect_auth()

      {code, payload} = TCPHelper.request(socket, 99, 7, <<>>)
      assert code == Wire.error_code()
      assert reason(payload) == "unknown_api_key"

      # the retired data keys (produce, fetch, commit, subscribe, stream_ack) are unknown keys like any other
      for api_key <- 2..6 do
        {code, payload} = TCPHelper.request(socket, api_key, 70 + api_key, <<"anything">>)
        assert code == Wire.error_code()
        assert reason(payload) == "unknown_api_key"
      end

      # the same connection still serves a valid request (framing/state intact)
      {ok_code, _} =
        TCPHelper.request(socket, Wire.create_topic_key(), 8, Wire.encode_create_topic_req("surv_#{uniq()}", 8))

      assert ok_code == Wire.ok_code()
      :gen_tcp.close(socket)
    end

    test "a truncated payload errors (malformed_request) with the correlation id preserved" do
      socket = connect_auth()

      # an open_stream payload cut after its range: put_str("t") <> <<range::32>>, no routes version on
      truncated = <<1::8, 1::32, "t", 5::32>>
      :ok = :gen_tcp.send(socket, Wire.encode_request(Wire.open_stream_key(), 4242, truncated))

      assert {:ok, body} = TCPHelper.recv_frame(socket, timeout: 1_000)
      assert {4242, code, payload} = Wire.decode_response(body)
      assert code == Wire.error_code()
      assert reason(payload) == "malformed_request"
      :gen_tcp.close(socket)
    end
  end

  describe "fuzzing / robustness" do
    test "random bytes and a lying length prefix do not crash the server" do
      socket = connect()
      # garbage that is not a valid frame, then a header claiming 1MB but sending 3 bytes
      :ok = :gen_tcp.send(socket, :crypto.strong_rand_bytes(64))
      :ok = :gen_tcp.send(socket, <<1_000_000::32, 1, 2, 3>>)
      :gen_tcp.close(socket)

      TCPHelper.assert_server_alive()
    end
  end

  # A hostile client can announce a huge frame length and dribble bytes; without a cap the server would
  # buffer unbounded memory. The length prefix is rejected before the body is accumulated.
  describe "frame size limit (DoS guard)" do
    test "an oversized frame on an authenticated connection is rejected, not buffered" do
      socket = connect_auth()
      # claim a 100 MB frame (over the 16 MiB default) and send only a few body bytes
      :ok = :gen_tcp.send(socket, <<100_000_000::32, 0, 1, 2>>)

      assert {:ok, body} = TCPHelper.recv_frame(socket, timeout: 1_000)
      assert {_corr, code, payload} = Wire.decode_response(body)
      assert code == Wire.error_code()
      assert reason(payload) == "frame_too_large"

      :gen_tcp.close(socket)
      TCPHelper.assert_server_alive()
    end

    test "an oversized first (auth) frame is rejected at the handshake" do
      socket = connect()
      :ok = :gen_tcp.send(socket, <<100_000_000::32, 0, 1, 2>>)

      # the server answers an error frame and/or closes; either way it must stay up
      _ = TCPHelper.recv_frame(socket, timeout: 1_000)
      :gen_tcp.close(socket)

      TCPHelper.assert_server_alive()
    end

    test "the boundary: a frame at the cap is processed, one over is rejected" do
      original = Application.get_env(:malachi, :max_frame_size)

      on_exit(fn ->
        if original,
          do: Application.put_env(:malachi, :max_frame_size, original),
          else: Application.delete_env(:malachi, :max_frame_size)
      end)

      socket = connect_auth()
      # shrink the cap after auth (the auth frame used the default) so we can exercise the boundary cheaply
      Application.put_env(:malachi, :max_frame_size, 64)

      # an envelope (6 bytes) + 58-byte payload = a 64-byte body, exactly at the cap: decoded and
      # dispatched (unknown api_key), not a size rejection
      {_c1, at_cap} = TCPHelper.request(socket, 99, 1, :binary.copy(<<0>>, 58))
      assert reason(at_cap) == "unknown_api_key"

      # a 65-byte body is one over the cap: rejected at the length prefix
      :ok = :gen_tcp.send(socket, Wire.encode_frame(:binary.copy(<<0>>, 65)))
      assert {:ok, body} = TCPHelper.recv_frame(socket, timeout: 1_000)
      assert {_corr, code, payload} = Wire.decode_response(body)
      assert code == Wire.error_code()
      assert reason(payload) == "frame_too_large"

      :gen_tcp.close(socket)
    end
  end

  # Before a client has authenticated it has proved nothing, so what it can make the server hold is bounded:
  # the handshake has one budget however its bytes are split, and its frame a size of its own.
  describe "the auth handshake's bounds" do
    setup do
      keys = [:auth_timeout_ms, :max_auth_frame_size, :max_frame_size]
      prior = Map.new(keys, &{&1, Application.get_env(:malachi, &1)})

      on_exit(fn ->
        for {key, value} <- prior,
            do: if(value, do: Application.put_env(:malachi, key, value), else: Application.delete_env(:malachi, key))
      end)

      :ok
    end

    test "bytes dripped slower than the budget do not keep the connection open past it" do
      Application.put_env(:malachi, :auth_timeout_ms, 400)
      socket = connect()
      frame = Wire.encode_request(Wire.auth_key(), 1, Wire.encode_auth_req("app", "app123"))
      started = System.monotonic_time(:millisecond)

      # one byte every 100 ms: each read arrives well inside 400 ms, the whole frame would take seconds
      closed_at =
        Enum.reduce_while(:binary.bin_to_list(frame), nil, fn byte, nil ->
          Process.sleep(100)

          case :gen_tcp.send(socket, <<byte>>) do
            :ok -> if closed?(socket), do: {:halt, System.monotonic_time(:millisecond)}, else: {:cont, nil}
            {:error, _} -> {:halt, System.monotonic_time(:millisecond)}
          end
        end)

      assert closed_at, "the server read the whole dripped frame, #{byte_size(frame)} bytes over seconds"
      assert closed_at - started < 2_000
      TCPHelper.assert_server_alive()
    end

    test "a frame split into one read a byte, inside the budget, still authenticates" do
      socket = connect()
      frame = Wire.encode_request(Wire.auth_key(), 1, Wire.encode_auth_req("app", "app123"))
      :ok = :inet.setopts(socket, nodelay: true)
      for byte <- :binary.bin_to_list(frame), do: :ok = :gen_tcp.send(socket, <<byte>>)

      assert {:ok, body} = TCPHelper.recv_frame(socket, timeout: 2_000)
      assert {1, code, _payload} = Wire.decode_response(body)
      assert code == Wire.ok_code()
      :gen_tcp.close(socket)
    end

    test "a first frame over the auth cap is refused at its length prefix, under a far larger frame cap" do
      Application.put_env(:malachi, :max_auth_frame_size, 1_024)
      socket = connect()
      :ok = :gen_tcp.send(socket, <<1_025::32, 0, 1, 2>>)

      assert {:ok, body} = TCPHelper.recv_frame(socket, timeout: 1_000)
      assert {0, code, payload} = Wire.decode_response(body)
      assert code == Wire.error_code()
      assert reason(payload) == "frame_too_large"
      :gen_tcp.close(socket)
    end

    test "a first frame at the auth cap is read whole" do
      Application.put_env(:malachi, :max_auth_frame_size, 1_024)
      socket = connect()
      # a 1024-byte body: an auth request for a user that does not exist, its name long enough to fill the
      # frame, answered under its own correlation id (a refusal, read from a whole frame)
      fixed = byte_size(Wire.encode_auth_req("", "x"))
      name = "ghost_" <> String.duplicate("g", 1_024 - 6 - fixed - 6)
      body = <<Wire.auth_key()::16, 5::32, Wire.encode_auth_req(name, "x")::binary>>
      assert byte_size(body) == 1_024
      :ok = :gen_tcp.send(socket, Wire.encode_frame(body))

      assert {:ok, answer} = TCPHelper.recv_frame(socket, timeout: 1_000)
      assert {5, code, payload} = Wire.decode_response(answer)
      assert code == Wire.error_code()
      assert reason(payload) == "invalid_credentials"
      :gen_tcp.close(socket)
    end

    test "the auth cap is never larger than the frame cap" do
      Application.put_env(:malachi, :max_auth_frame_size, 1_000_000)
      Application.put_env(:malachi, :max_frame_size, 512)
      socket = connect()
      :ok = :gen_tcp.send(socket, <<513::32, 0>>)

      assert {:ok, body} = TCPHelper.recv_frame(socket, timeout: 1_000)
      assert {0, _code, payload} = Wire.decode_response(body)
      assert reason(payload) == "frame_too_large"
      :gen_tcp.close(socket)
    end
  end

  # true once the server has closed its end: a read sees the close at once, or nothing within 20 ms
  defp closed?(socket) do
    case :gen_tcp.recv(socket, 0, 20) do
      {:error, :closed} -> true
      {:error, :timeout} -> false
      {:ok, _bytes} -> closed?(socket)
    end
  end
end
