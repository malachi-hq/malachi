defmodule Malachi.Test.WireGenerators do
  @moduledoc """
  StreamData generators for the binary wire protocol, shared by the property tests that build records and
  batches (`Malachi.BatchCodecTest`, `Malachi.Log.BatchFrameTest`, `Malachi.Storage.ElixirStoreTest`) and by the
  frame decoder fuzzers (`Malachi.WireFuzzTest`, `Malachi.WireSocketFuzzTest`).

  The fuzzers start from frames a client can really send and damage them, rather than from random bytes:
  a random buffer almost never gets past the first length check, while a mutated valid frame reaches the
  decoders behind it. Pure random bytes stay in the mix as a minority.

    * `record_gen/1` and `entries_gen/1`: records and produce batch entries.
    * `request_samples/0`: one valid payload per request decoder the server runs, with its api key.
    * `mutated_gen/1`: a binary damaged by one or more mutations (bit flip, cut, lying length or count,
      oversized token length, inserted or appended bytes, a repeated slice).
    * `request_case_gen/0`: a request decoder and a payload for it, mostly mutated samples.
    * `frame_buffer_gen/0`: what a connection's receive buffer may hold: framed requests, damaged.
    * `batch_gen/1`: a batch as `Malachi.Wire.Batch` reads one, valid or damaged, including batches that
      inflate past the cap they are read under.
  """

  use ExUnitProperties

  alias Malachi.Log.Record
  alias Malachi.Wire
  alias Malachi.Wire.Batch

  @fixtures Path.expand("fixtures/wire", __DIR__)
  @stream_fixtures ~w(route_frames.json stream_frames.json consume_frames.json group_frames.json)
  for fixture <- @stream_fixtures, do: @external_resource(Path.join(@fixtures, fixture))

  # The golden request frames of the stream, consume, group and routing keys, which every client reads:
  # {codec name, payload}. The codec name is the decoder's name without `decode_`.
  @stream_requests (for fixture <- @stream_fixtures,
                        %{"codec" => codec, "hex" => hex} <-
                          @fixtures |> Path.join(fixture) |> File.read!() |> Jason.decode!() |> Map.fetch!("cases"),
                        String.ends_with?(codec, "_req") do
                      {codec, Base.decode16!(hex, case: :lower)}
                    end)

  @doc """
  A record. Options, for the sizes a suite wants (defaults in brackets):

    * `:value_max` [64], `:key_max` [16], `:header_max` [8]: the longest value, key and header name or value.
    * `:headers_max` [3]: how many headers at most.
    * `:timestamp`: `:random` [default] draws one; `:now` leaves it to `Malachi.Log.Record.new/2`.
  """
  def record_gen(opts \\ []) do
    value_max = Keyword.get(opts, :value_max, 64)
    key_max = Keyword.get(opts, :key_max, 16)
    header_max = Keyword.get(opts, :header_max, 8)
    headers_max = Keyword.get(opts, :headers_max, 3)

    fields =
      gen all(
            value <- binary(max_length: value_max),
            key <- one_of([constant(nil), binary(max_length: key_max)]),
            headers <-
              list_of(tuple({binary(max_length: header_max), binary(max_length: header_max)}), max_length: headers_max)
          ) do
        {value, key, headers}
      end

    case Keyword.get(opts, :timestamp, :random) do
      :random ->
        gen all({value, key, headers} <- fields, timestamp <- integer(0..4_000_000_000_000)) do
          %Record{value: value, key: key, headers: headers, timestamp: timestamp}
        end

      :now ->
        map(fields, fn {value, key, headers} -> Record.new(value, key: key, headers: headers) end)
    end
  end

  @doc """
  The entries of a produce batch: `{record, tombstone?}`, at least one. Takes `:max_length` [20] and the
  options of `record_gen/1`.
  """
  def entries_gen(opts \\ []) do
    {max_length, record_opts} = Keyword.pop(opts, :max_length, 20)
    list_of(tuple({record_gen(record_opts), boolean()}), min_length: 1, max_length: max_length)
  end

  @doc """
  One valid payload per request decoder the server runs: `{decoder, api_key, payload}`, the decoder a
  `Malachi.Wire` function of arity 1. The stream keys come from the golden frames; the auth and admin keys are
  encoded here, with names no test uses (`fuzz_*`), so a mutation cannot authenticate as, or lock out, a real
  test user.
  """
  def request_samples do
    stream =
      for {codec, payload} <- @stream_requests do
        base = String.replace_suffix(codec, "_req", "")
        {String.to_existing_atom("decode_" <> codec), apply(Wire, String.to_existing_atom(base <> "_key"), []), payload}
      end

    stream ++ admin_samples()
  end

  defp admin_samples do
    [
      {:decode_auth_req, Wire.auth_key(), Wire.encode_auth_req("fuzz_nobody", "not-a-password")},
      {:decode_token_auth_req, Wire.token_auth_key(), Wire.encode_token_auth_req("eyJhbGciOiJub25lIn0.e30.")},
      {:decode_create_topic_req, Wire.create_topic_key(), Wire.encode_create_topic_req("fuzz_topic", 8)},
      {:decode_leave_group_req, Wire.leave_group_key(), Wire.encode_leave_group_req("fuzz_topic", "g", "m")},
      {:decode_create_user_req, Wire.create_user_key(),
       Wire.encode_create_user_req("fuzz_user", "Fuzz-Pass-123", [:produce, :consume])},
      {:decode_delete_user_req, Wire.delete_user_key(), Wire.encode_delete_user_req("fuzz_user")},
      {:decode_change_password_req, Wire.change_password_key(),
       Wire.encode_change_password_req("fuzz_user", "Fuzz-Pass-456")},
      {:decode_set_role_req, Wire.set_role_key(), Wire.encode_set_role_req("fuzz_user", :viewer)},
      {:decode_acl_req, Wire.grant_acl_key(), Wire.encode_acl_req("fuzz_user", :produce, "fuzz.*")},
      {:decode_acl_req, Wire.revoke_acl_key(), Wire.encode_acl_req("fuzz_user", :consume, "fuzz.topic")},
      {:decode_list_acls_req, Wire.list_acls_key(), Wire.encode_list_acls_req("fuzz_user")},
      {:decode_define_policy_req, Wire.define_policy_key(),
       Wire.encode_define_policy_req("fuzz_policy", [{"retention.ms", 60_000}, {"cleanup.policy", "delete"}, {"x", nil}])},
      {:decode_delete_policy_req, Wire.delete_policy_key(), Wire.encode_delete_policy_req("fuzz_policy", true)},
      {:decode_list_policies_req, Wire.list_policies_key(), <<>>},
      {:decode_bind_topic_policy_req, Wire.bind_topic_policy_key(),
       Wire.encode_bind_topic_policy_req("fuzz_topic", "fuzz_policy")},
      {:decode_get_topic_policy_req, Wire.get_topic_policy_key(), Wire.encode_get_topic_policy_req("fuzz_topic")},
      {:decode_purge_topic_req, Wire.purge_topic_key(),
       Wire.encode_purge_topic_req("fuzz_topic", {:before, 1_700_000_000_000}, "req-1", "erasure")},
      {:decode_purge_topic_req, Wire.purge_topic_key(), Wire.encode_purge_topic_req("fuzz_topic", {:group, "g"})},
      {:decode_set_topic_hold_req, Wire.set_topic_hold_key(), Wire.encode_set_topic_hold_req("fuzz_topic", "audit")},
      {:decode_topic_hold_topic_req, Wire.release_topic_hold_key(), Wire.encode_topic_hold_topic_req("fuzz_topic")},
      {:decode_topic_hold_topic_req, Wire.get_topic_hold_key(), Wire.encode_topic_hold_topic_req("fuzz_topic")}
    ]
  end

  @doc """
  `binary` damaged by one to three mutations, applied in turn:

    * a bit flipped;
    * cut to a shorter length;
    * a 32-bit field overwritten with a lying length or count (0, 1, the length plus one, 2^31, 2^32 - 1);
    * a byte overwritten with 0xFF or 65, the lengths just past a token's 64-byte limit;
    * random bytes inserted, or appended;
    * a slice repeated.
  """
  def mutated_gen(binary) when is_binary(binary) do
    bind(integer(1..3), fn rounds ->
      Enum.reduce(1..rounds, constant(binary), fn _round, acc -> bind(acc, &one_mutation_gen/1) end)
    end)
  end

  defp one_mutation_gen(<<>>), do: binary(min_length: 1, max_length: 16)

  defp one_mutation_gen(binary) do
    size = byte_size(binary)

    # a byte of `binary`, where a mutation lands
    position = integer(0..(size - 1))
    lying = member_of([0, 1, size + 1, 0x8000_0000, 0xFFFF_FFFF])

    one_of([
      map(tuple({position, integer(0..7)}), fn {at, bit} -> flip(binary, at, bit) end),
      map(position, &binary_part(binary, 0, &1)),
      map(tuple({position, lying}), fn {at, value} -> overwrite(binary, at, <<value::32>>) end),
      map(tuple({position, member_of([0xFF, 65])}), fn {at, value} -> overwrite(binary, at, <<value>>) end),
      map(tuple({integer(0..size), binary(min_length: 1, max_length: 32)}), fn {at, bytes} ->
        insert(binary, at, bytes)
      end),
      map(binary(min_length: 1, max_length: 64), &(binary <> &1)),
      map(tuple({position, integer(1..16)}), fn {at, len} -> repeat(binary, at, len) end)
    ])
  end

  @doc """
  `{decoder, api_key, payload}`: a sample of `request_samples/0`, damaged in nine cases out of ten and left
  valid otherwise, or, in one case out of eight, random bytes under a random sample's decoder.
  """
  def request_case_gen do
    sample = member_of(request_samples())

    frequency([
      {7,
       bind(sample, fn {decoder, key, payload} ->
         map(frequency([{9, mutated_gen(payload)}, {1, constant(payload)}]), &{decoder, key, &1})
       end)},
      {1,
       bind(sample, fn {decoder, key, _payload} ->
         map(resize(binary(), 512), &{decoder, key, &1})
       end)}
    ])
  end

  @doc """
  What a connection's receive buffer may hold: one or two framed requests (length prefix, api key,
  correlation id, payload), damaged as a whole by `mutated_gen/1`, or random bytes.
  """
  def frame_buffer_gen do
    framed =
      map(list_of(request_case_gen(), min_length: 1, max_length: 2), fn cases ->
        for {_decoder, key, payload} <- cases, into: <<>>, do: Wire.encode_request(key, 7, payload)
      end)

    frequency([
      {7, bind(framed, &mutated_gen/1)},
      {2, framed},
      {1, resize(binary(), 256)}
    ])
  end

  @doc """
  A batch as `Malachi.Wire.Batch.decode/2` reads one, for a reader whose cap is `cap` bytes: valid batches in
  either codec and layout, the same damaged, batches whose header lies about the inflated size or the count,
  and compressed batches whose payload inflates past `cap` while the header claims it fits.
  """
  def batch_gen(cap) do
    valid =
      gen all(
            entries <- entries_gen(max_length: 8, value_max: 48, key_max: 8, header_max: 4, headers_max: 2),
            codec <- member_of(Batch.codecs())
          ) do
        Batch.encode(entries, codec)
      end

    lying_header =
      gen all(
            batch <- valid,
            count <- member_of([0, 1, 0xFFFF_FFFF]),
            inflated <- member_of([0, 1, cap, cap + 1, 0xFFFF_FFFF])
          ) do
        <<code::8, _count::32, _inflated::32, rest::binary>> = batch
        <<code::8, count::32, inflated::32, rest::binary>>
      end

    frequency([
      {3, valid},
      {4, bind(valid, &mutated_gen/1)},
      {2, lying_header},
      {1, inflation_bomb_gen(cap)}
    ])
  end

  # A zstd batch whose one record, once inflated, holds many times `cap` bytes, under a header that claims
  # it inflates to at most `cap`. Compressing a run of zeros keeps the payload tiny.
  defp inflation_bomb_gen(cap) do
    gen all(factor <- integer(2..8), claimed <- integer(1..cap)) do
      record = %Record{value: :binary.copy(<<0>>, factor * cap), key: nil, headers: [], timestamp: 0}
      <<code::8, count::32, _inflated::32, rest::binary>> = Batch.encode([{record, false}], :zstd)
      <<code::8, count::32, claimed::32, rest::binary>>
    end
  end

  defp flip(binary, at, bit) do
    <<head::binary-size(at), byte, tail::binary>> = binary
    <<head::binary, Bitwise.bxor(byte, Bitwise.bsl(1, bit)), tail::binary>>
  end

  # Overwrites from `at`, cut at the end of `binary` so the length stays the same.
  defp overwrite(binary, at, bytes) do
    len = min(byte_size(bytes), byte_size(binary) - at)
    <<head::binary-size(at), _old::binary-size(len), tail::binary>> = binary
    <<head::binary, binary_part(bytes, 0, len)::binary, tail::binary>>
  end

  defp insert(binary, at, bytes) do
    <<head::binary-size(at), tail::binary>> = binary
    <<head::binary, bytes::binary, tail::binary>>
  end

  defp repeat(binary, at, len) do
    len = min(len, byte_size(binary) - at)
    <<head::binary-size(at), slice::binary-size(len), tail::binary>> = binary
    <<head::binary, slice::binary, slice::binary, tail::binary>>
  end
end
