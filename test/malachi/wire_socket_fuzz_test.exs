defmodule Malachi.WireSocketFuzzTest do
  # The frame decoder fuzzer over a real socket, against the server the application starts: damaged frames
  # (`Malachi.Test.WireGenerators`) in each mode a connection goes through, then proof the server still serves.
  #
  #   * The first frame, before authentication: `TCPAcceptor`'s auth frame path, whose rescue answers
  #     `auth_required`. No case may crash the connection process (`refute_crash/1`).
  #   * After authenticating: the request mode, `TcpProtocol.process_frame/4`. Every damaged request is
  #     framed correctly, so it reaches the dispatch: the server must answer it under its own correlation id,
  #     ok or error, and keep serving the connection.
  #   * After opening a producer stream: the streams mode, `TcpProtocol.process_streams_frame/5`, with damaged
  #     appends, acks and closes beside the other keys.
  #
  # The decoders themselves are fuzzed without a socket, many more times, in `Malachi.WireFuzzTest`. This suite
  # proves the connection handling around them: a hostile client gets an error or a closed socket, and every
  # other client keeps being served.
  #
  # The authenticated cases run as `app`, which holds produce and consume and not admin, so a damaged admin
  # request is refused before it could change a user, a policy or a topic's data. The auth samples name a user
  # that does not exist, so no damaged password can lock out a test user. MALACHI_SOCKET_FUZZ_RUNS sets the
  # runs of each property (50 by default).
  use ExUnit.Case, async: false
  use ExUnitProperties

  import ExUnit.CaptureLog

  alias Malachi.Test.StreamTCP
  alias Malachi.Test.TCPHelper
  alias Malachi.Test.WireGenerators
  alias Malachi.Wire

  @runs String.to_integer(System.get_env("MALACHI_SOCKET_FUZZ_RUNS") || "50")
  @moduletag timeout: if(@runs > 200, do: :infinity, else: 120_000)

  # How long a case waits for what the server sends back before it closes the connection. A damaged frame
  # that lies about its length leaves the server waiting for bytes that never come, so the case cannot wait
  # for an answer to every frame.
  @drain_ms 50
  @correlation 7
  @stream_id 1

  # the stream keys route through the group router's topology, which another test's sharded broker can
  # leave naming vnodes this broker does not hold
  setup {Malachi.Test.RouterTopology, :clear}

  property "the first frame, before authentication: an error or a closed socket, and the server lives on" do
    refute_crash(fn ->
      check all(buffer <- WireGenerators.frame_buffer_gen(), max_runs: @runs) do
        {:ok, socket} = TCPHelper.connect()
        :ok = :gen_tcp.send(socket, buffer)
        assert drain(socket) in [:closed, :quiet]
        :gen_tcp.close(socket)
      end

      TCPHelper.assert_server_alive()
    end)
  end

  property "request mode: every framed request is answered under its own id, and the connection keeps serving" do
    check all({_decoder, key, payload} <- request_mode_case_gen(), max_runs: @runs) do
      socket = authenticated()
      :ok = :gen_tcp.send(socket, Wire.encode_request(key, @correlation, payload))

      case TCPHelper.recv_frame(socket, timeout: 2_000) do
        {:ok, body} ->
          {correlation, code, _payload} = Wire.decode_response(body)
          assert correlation == @correlation
          assert code in [Wire.ok_code(), Wire.error_code()]

        {:error, :closed} ->
          flunk("the server closed an authenticated connection on a framed request (api key #{key})")

        {:error, :timeout} ->
          flunk("no answer to a framed request (api key #{key})")
      end

      assert {code, _payload} = TCPHelper.request(socket, Wire.cluster_state_key(), 8, Wire.encode_cluster_state_req())
      assert code == Wire.ok_code()
      :gen_tcp.close(socket)
    end

    TCPHelper.assert_server_alive()
  end

  property "streams mode: damaged appends, acks and closes beside the other keys, and the server lives on" do
    socket = authenticated()
    topic = "fuzz_stream_#{System.unique_integer([:positive])}"
    {code, _payload} = TCPHelper.request(socket, Wire.create_topic_key(), 1, Wire.encode_create_topic_req(topic, 8))
    assert code == Wire.ok_code()
    :gen_tcp.close(socket)

    refute_crash(fn ->
      check all(buffer <- streams_mode_buffer_gen(), max_runs: @runs) do
        socket = authenticated()
        # a connection numbers its streams from 1, so the first one it opens is the one the frames name
        assert {:ok, %{stream_id: @stream_id}} = StreamTCP.open(socket, topic)
        :ok = :gen_tcp.send(socket, buffer)
        assert drain(socket) in [:closed, :quiet]
        :gen_tcp.close(socket)
      end

      TCPHelper.assert_server_alive()
    end)
  end

  # A connection is an unlinked process: when one crashes its socket closes, which `drain/1` reads as the
  # server refusing, and the acceptor lives on, which `assert_server_alive/0` reads as fine. The crash report
  # in the log is the one trace it leaves, so every case runs under a captured log that must hold none. That
  # is what catches a damaged frame reaching a decoder outside the rescue that answers it.
  defp refute_crash(fun) do
    log = capture_log(fun)
    refute log =~ ~r/raised an exception|Error in process|terminating|\*\* \(EXIT/, log
  end

  # The request mode cases: every sample but the auth ones, which this mode answers as unknown keys.
  defp request_mode_case_gen do
    auth_keys = [Wire.auth_key(), Wire.token_auth_key(), Wire.mtls_auth_key()]
    filter(WireGenerators.request_case_gen(), fn {_decoder, key, _payload} -> key not in auth_keys end, 100)
  end

  # What a client holding a producer stream may send: one to four frames, each a damaged append of a real
  # batch, consume ack or close of the stream, or any damaged request buffer.
  defp streams_mode_buffer_gen do
    stream_frame =
      gen all(
            kind <- member_of([:append, :consume_ack, :close_stream]),
            entries <- WireGenerators.entries_gen(max_length: 4, value_max: 32),
            payload <- kind |> stream_payload(entries) |> WireGenerators.mutated_gen()
          ) do
        Wire.encode_request(stream_key(kind), @correlation, payload)
      end

    map(
      list_of(frequency([{3, stream_frame}, {1, WireGenerators.frame_buffer_gen()}]), min_length: 1, max_length: 4),
      &IO.iodata_to_binary/1
    )
  end

  defp stream_key(:append), do: Wire.append_key()
  defp stream_key(:consume_ack), do: Wire.consume_ack_key()
  defp stream_key(:close_stream), do: Wire.close_stream_key()

  defp stream_payload(:append, entries) do
    batch = StreamTCP.batch(for {record, _tombstone} <- entries, do: record.value)
    IO.iodata_to_binary(Wire.encode_append_req(@stream_id, 0, batch))
  end

  defp stream_payload(:consume_ack, _entries),
    do: Wire.encode_consume_ack_req(%{stream_id: @stream_id, position: {0, 0}, window: 1})

  defp stream_payload(:close_stream, _entries), do: Wire.encode_close_stream_req(@stream_id)

  defp authenticated do
    {:ok, socket} = TCPHelper.connect()
    {:ok, _token} = TCPHelper.authenticate_wire(socket, "app", "app123")
    socket
  end

  # Reads what the server sends until it closes the connection (`:closed`) or stays quiet for `@drain_ms`
  # (`:quiet`). Anything else is a failure of the socket itself.
  defp drain(socket) do
    case :gen_tcp.recv(socket, 0, @drain_ms) do
      {:ok, _bytes} -> drain(socket)
      {:error, :closed} -> :closed
      {:error, :timeout} -> :quiet
      {:error, :econnreset} -> :closed
      {:error, other} -> {:error, other}
    end
  end
end
