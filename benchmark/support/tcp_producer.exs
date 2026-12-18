# Closed-loop producers over the wire protocol, for an A/B that times appends in the node's own BEAM: each
# connection opens one stream on a topic's first range and sends its next append once the last is
# acknowledged. Their own client rather than the in-tree generator, whose histogram buckets are 9% wide.
# The same client as consumer_retention_ab.exs, kept here for the harnesses written after it.
#
#   Code.require_file("support/tcp_producer.exs", __DIR__)

defmodule Malachi.Bench.TcpProducer do
  alias Malachi.Log.Record
  alias Malachi.Wire
  alias Malachi.Wire.Batch

  @producers 32
  @batch 10
  @warmup_us 3_000_000

  @doc "How many records each append carries."
  def batch, do: @batch

  @doc """
  Runs #{@producers} producers on `topic` for `seconds` after a three second warmup, and answers the latency
  of every append sent after it, in us. Anything but an append's acknowledgement ends the run.
  """
  def run(topic, seconds) do
    values = for i <- 1..@batch, do: {Record.new(:binary.copy(<<i>>, 256), key: "k#{i}"), false}
    batch = Batch.encode(values, :none)
    # one at a time: the first open places the range's segment, which is a new version of the routes
    streams =
      for _ <- 1..@producers, socket = connect(), do: {socket, open_stream(socket, topic, routes_version(topic))}

    producers =
      for {socket, id} <- streams do
        Task.async(fn ->
          receive(do: (:go -> :ok))
          from = now_us() + @warmup_us
          append(socket, id, 0, batch, from, from + seconds * 1_000_000, [])
        end)
      end

    Process.sleep(1_000)
    for %{pid: pid} <- producers, do: send(pid, :go)
    producers |> Task.await_many(:infinity) |> Enum.concat()
  end

  defp append(socket, id, sequence, batch, from, until, latencies) do
    started = now_us()

    if started >= until do
      latencies
    else
      frame = Wire.encode_append_req(id, sequence, batch)
      :ok = :gen_tcp.send(socket, Wire.encode_request(Wire.append_key(), 2, IO.iodata_to_binary(frame)))
      {:append_ack, %{errors: [], acked_sequence: acked}} = socket |> answer() |> Wire.decode_push()
      true = acked == sequence + 1
      latencies = if started >= from, do: [now_us() - started | latencies], else: latencies
      append(socket, id, sequence + 1, batch, from, until, latencies)
    end
  end

  defp connect do
    {:ok, socket} = :gen_tcp.connect(~c"127.0.0.1", 4040, [:binary, packet: :raw, active: false, nodelay: true])
    _token = request(socket, Wire.auth_key(), Wire.encode_auth_req("admin", "admin123"))
    socket
  end

  defp routes_version(topic) do
    connect()
    |> request(Wire.topic_routes_key(), Wire.encode_topic_routes_req(topic))
    |> Wire.decode_topic_routes_resp()
    |> Map.fetch!(:version)
  end

  defp open_stream(socket, topic, version) do
    req = %{
      topic: topic,
      range: 0,
      routes_version: version,
      codec: :none,
      window_appends: 4,
      window_bytes: 1_048_576,
      producer_id: nil,
      label: nil
    }

    payload = request(socket, Wire.open_stream_key(), Wire.encode_open_stream_req(req))
    Wire.decode_open_stream_resp(payload).stream_id
  end

  defp request(socket, key, payload) do
    :ok = :gen_tcp.send(socket, Wire.encode_request(key, 1, payload))
    answer(socket)
  end

  defp answer(socket) do
    {:ok, <<size::32>>} = :gen_tcp.recv(socket, 4)
    {:ok, body} = :gen_tcp.recv(socket, size)
    {_corr, 0, payload} = Wire.decode_response(body)
    payload
  end

  defp now_us, do: System.monotonic_time(:microsecond)
end
