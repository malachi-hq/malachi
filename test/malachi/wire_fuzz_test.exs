defmodule Malachi.WireFuzzTest do
  # Property fuzzer of everything the server decodes from a client's bytes, without a socket: the frame
  # splitter, the request envelope, every request payload decoder the server dispatches to, and the batch
  # reader behind a stream append. The inputs are frames a client can really send, damaged
  # (`Malachi.Test.WireGenerators`), so the decoders behind the first length check are reached.
  #
  # What the server relies on, per decoder:
  #
  #   * `Wire.decode_frame/2` never raises, and a frame it returns fits the limit it was given.
  #   * `Wire.decode_request/1` never raises on a body of six bytes or more. `TcpProtocol.process_frame/4`
  #     calls it outside its `try`, behind a match that only guarantees those six bytes.
  #   * A request payload decoder may raise any exception, which the bare `rescue` around the dispatch turns
  #     into `malformed_request` (`TcpProtocol.process_frame/4`, `process_streams_frame/5`, and the acceptor's
  #     auth frame). It must never exit or throw: those escape a `rescue`.
  #   * `Wire.Batch.decode/2` and `validate/2` (through `Malachi.BatchCodec`) never raise and never hand back
  #     more than the cap they were given.
  #
  # Every case runs in a process of its own under a heap limit derived from the input size and the cap, with
  # shared binaries counted, and under a time limit: a decoder that allocates without bound or loops fails the
  # property instead of taking the test node down. The response decoders are not covered: the server never
  # runs them on a client's bytes.
  #
  # MALACHI_FUZZ_RUNS sets the runs of each property (200 by default); the release pull request's long run
  # sets it to its share of a million.
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.BatchCodec.Validated
  alias Malachi.Log.Record
  alias Malachi.Test.WireGenerators
  alias Malachi.Wire
  alias Malachi.Wire.Batch

  @runs String.to_integer(System.get_env("MALACHI_FUZZ_RUNS") || "200")
  @moduletag timeout: if(@runs > 1_000, do: :infinity, else: 120_000)

  # The frame size limit and the inflated size cap the cases are read under: small, so a case that breaks
  # them does so cheaply.
  @max_frame 16_384
  @cap 65_536
  # A zstd block the codec may inflate past the size a batch declares before it notices (`Malachi.BatchCodec`).
  @block 131_072
  @word :erlang.system_info(:wordsize)
  # Terms cost more than the bytes they are read from (a record struct, its list cell, its header tuples),
  # and a process starts with a heap of its own: the limit is a multiple of the bytes, plus a base.
  @term_factor 8
  @base_words 250_000
  @case_timeout_ms 5_000

  describe "Wire.decode_frame/2" do
    property "never raises, returns frames within the limit, and splits the buffer exactly" do
      check all(
              buffer <- WireGenerators.frame_buffer_gen(),
              max_size <- member_of([0, 6, 64, @max_frame]),
              max_runs: @runs
            ) do
        {outcome, memory} = bounded(fn -> split_all(buffer, max_size, []) end, byte_size(buffer))
        assert_within_heap(memory, byte_size(buffer))
        assert {:returned, {frames, ending, rest}} = outcome

        assert Enum.all?(frames, &(byte_size(&1) <= max_size))

        # Exactly: the frames, framed again, followed by what is left, are the buffer, byte for byte.
        assert IO.iodata_to_binary([Enum.map(frames, &Wire.encode_frame/1), rest]) == buffer

        # And it stopped for the reason it gave: what is left holds no whole frame, or opens with a length past
        # the limit.
        case {ending, rest} do
          {:incomplete, rest} -> refute whole_frame?(rest)
          {:frame_too_large, <<len::32, _::binary>>} -> assert len > max_size
          {:frame_too_large, short} -> flunk("frame_too_large on #{byte_size(short)} bytes, too few for a length")
        end
      end
    end
  end

  describe "Wire.decode_request/1" do
    property "reads every body of six bytes or more, losing nothing" do
      check all(
              {_decoder, key, payload} <- WireGenerators.request_case_gen(),
              correlation <- integer(0..0xFFFF_FFFF),
              body <- WireGenerators.mutated_gen(<<key::16, correlation::32, payload::binary>>),
              byte_size(body) >= 6,
              max_runs: @runs
            ) do
        {outcome, memory} = bounded(fn -> Wire.decode_request(body) end, byte_size(body))
        assert_within_heap(memory, byte_size(body))
        assert {:returned, {api_key, correlation_id, rest}} = outcome
        assert <<api_key::16, correlation_id::32, rest::binary>> == body
      end
    end
  end

  describe "the request payload decoders" do
    test "the samples cover every request decoder the wire module defines" do
      defined =
        for {name, 1} <- Wire.__info__(:functions),
            name |> Atom.to_string() |> String.match?(~r/^decode_\w+_req$/),
            do: name

      sampled = for {decoder, _key, _payload} <- WireGenerators.request_samples(), uniq: true, do: decoder
      assert Enum.sort(sampled) == Enum.sort(defined)
    end

    test "every sample is valid: it decodes without raising" do
      for {decoder, _key, payload} <- WireGenerators.request_samples() do
        assert {{:returned, :decoded}, _memory} =
                 bounded(fn -> decode_payload(decoder, payload) end, byte_size(payload)),
               "#{decoder} refused its own sample"
      end
    end

    property "raise an exception at worst, never exit or throw, within the heap and time limits" do
      check all({decoder, _key, payload} <- WireGenerators.request_case_gen(), max_runs: @runs) do
        {outcome, memory} = bounded(fn -> decode_payload(decoder, payload) end, byte_size(payload))
        assert_within_heap(memory, byte_size(payload))

        case outcome do
          {:returned, :decoded} -> :ok
          {:raised, _exception} -> :ok
          other -> flunk("#{decoder} on #{inspect(payload, limit: 64)}: #{inspect(other)}")
        end
      end
    end
  end

  describe "Wire.Batch, through Malachi.BatchCodec" do
    property "decode/2 reads a batch within the cap or refuses it, never raising" do
      check all(
              batch <- WireGenerators.batch_gen(@cap),
              layout <- member_of([:plain, :positioned]),
              max_runs: @runs
            ) do
        read = fn ->
          case Batch.decode(batch, max_inflated_bytes: @cap, layout: layout) do
            {:ok, entries} -> {:ok, entries |> Enum.map(&record_bytes/1) |> Enum.sum()}
            {:error, reason} -> {:error, reason}
          end
        end

        {outcome, memory} = bounded(read, byte_size(batch))
        assert_within_heap(memory, byte_size(batch))

        case outcome do
          {:returned, {:ok, bytes}} -> assert bytes <= @cap
          {:returned, {:error, _reason}} -> :ok
          other -> flunk("decode/2 on #{inspect(batch, limit: 64)}: #{inspect(other)}")
        end
      end
    end

    property "validate/2 builds a batch within the cap or refuses it, never raising" do
      check all(batch <- WireGenerators.batch_gen(@cap), max_runs: @runs) do
        read = fn ->
          case Batch.validate(batch, @cap) do
            {:ok, %Validated{inflated_size: size, count: count}, entries} -> {:ok, size, count, length(entries)}
            {:error, reason} -> {:error, reason}
          end
        end

        {outcome, memory} = bounded(read, byte_size(batch))
        assert_within_heap(memory, byte_size(batch))

        case outcome do
          {:returned, {:ok, size, count, entries}} ->
            assert size <= @cap
            assert count == entries and count > 0

          {:returned, {:error, _reason}} ->
            :ok

          other ->
            flunk("validate/2 on #{inspect(batch, limit: 64)}: #{inspect(other)}")
        end
      end
    end

    test "an inflation bomb that claims to fit the cap is refused within the heap limit" do
      record = %Record{value: :binary.copy(<<0>>, 16 * @cap), key: nil, headers: [], timestamp: 0}
      <<code::8, count::32, _inflated::32, rest::binary>> = Batch.encode([{record, false}], :zstd)
      bomb = <<code::8, count::32, @cap::32, rest::binary>>
      assert byte_size(bomb) < @cap

      {outcome, memory} = bounded(fn -> Batch.decode(bomb, max_inflated_bytes: @cap) end, byte_size(bomb))
      assert_within_heap(memory, byte_size(bomb))
      assert {:returned, {:error, _reason}} = outcome
    end
  end

  # Splits `buffer` into frames the way a connection reads its buffer, until it holds no whole frame.
  # Returns the frames, why it stopped, and the bytes it did not consume.
  defp split_all(buffer, max_size, frames) do
    case Wire.decode_frame(buffer, max_size) do
      {:ok, body, rest} -> split_all(rest, max_size, [body | frames])
      :incomplete -> {Enum.reverse(frames), :incomplete, buffer}
      {:error, :frame_too_large} -> {Enum.reverse(frames), :frame_too_large, buffer}
    end
  end

  defp whole_frame?(<<len::32, body::binary>>), do: byte_size(body) >= len
  defp whole_frame?(_short), do: false

  defp decode_payload(decoder, payload) do
    _decoded = apply(Wire, decoder, [payload])
    :decoded
  end

  defp record_bytes({%Record{} = record, _tombstone}), do: Record.encoded_size(record)
  defp record_bytes({_position, %Record{} = record, _tombstone}), do: Record.encoded_size(record)

  defp heap_words(input_bytes), do: div(input_bytes + @cap + @block, @word) * @term_factor + @base_words

  defp assert_within_heap(nil, _input_bytes), do: :ok

  defp assert_within_heap(memory, input_bytes) do
    limit = heap_words(input_bytes) * @word
    assert memory <= limit, "the case used #{memory} bytes, over its #{limit} byte limit"
  end

  # Runs `fun` in a process of its own, under the heap limit of `input_bytes` (shared binaries counted) and a
  # time limit. Returns `{outcome, memory}`: the outcome is `{:returned, value}`, `{:raised, module}`,
  # `{:escaped, kind, reason}`, `:heap_exceeded` or `:timeout`; the memory is what the process held at the end,
  # `nil` when it did not get there.
  defp bounded(fun, input_bytes) do
    parent = self()
    ref = make_ref()

    {pid, monitor} =
      spawn_monitor(fn ->
        Process.flag(:max_heap_size, %{
          size: heap_words(input_bytes),
          kill: true,
          error_logger: false,
          include_shared_binaries: true
        })

        outcome =
          try do
            {:returned, fun.()}
          rescue
            exception -> {:raised, exception.__struct__}
          catch
            kind, reason -> {:escaped, kind, inspect(reason, limit: 8)}
          end

        {:memory, memory} = Process.info(self(), :memory)
        send(parent, {ref, outcome, memory})
      end)

    receive do
      {^ref, outcome, memory} ->
        Process.demonitor(monitor, [:flush])
        {outcome, memory}

      {:DOWN, ^monitor, :process, ^pid, :killed} ->
        {:heap_exceeded, nil}

      {:DOWN, ^monitor, :process, ^pid, reason} ->
        {{:died, reason}, nil}
    after
      @case_timeout_ms ->
        Process.exit(pid, :kill)
        Process.demonitor(monitor, [:flush])
        {:timeout, nil}
    end
  end
end
