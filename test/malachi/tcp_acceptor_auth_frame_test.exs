defmodule Malachi.TCPAcceptorAuthFrameTest do
  # `Malachi.TCPAcceptor.auth_frame_progress/3`, the reader of the first frame a client sends: however the
  # frame is split across reads it must give what `Malachi.Wire.decode_frame/2` gives for the whole buffer,
  # and it must refuse an oversized frame as soon as the length prefix is whole.
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.TCPAcceptor
  alias Malachi.Wire

  # Feeds the reads one at a time, as the connection does, until the reader stops asking for more.
  defp feed(reads, max_size) do
    Enum.reduce_while(reads, {:more, {[], 0, nil}}, fn read, {:more, pending} ->
      case TCPAcceptor.auth_frame_progress(pending, read, max_size) do
        {:more, _pending} = more -> {:cont, more}
        done -> {:halt, done}
      end
    end)
  end

  # Splits a binary at the given cut points.
  defp split(binary, cuts) do
    cuts = cuts |> Enum.map(&rem(&1, byte_size(binary) + 1)) |> Enum.uniq() |> Enum.sort()

    {parts, last, _at} =
      Enum.reduce(cuts, {[], binary, 0}, fn cut, {parts, rest, at} ->
        <<part::binary-size(cut - at), rest::binary>> = rest
        {[part | parts], rest, cut}
      end)

    Enum.reverse([last | parts]) |> Enum.reject(&(&1 == ""))
  end

  property "any split gives what decoding the whole buffer gives" do
    check all(
            body <- binary(max_length: 200),
            trailing <- binary(max_length: 20),
            cuts <- list_of(non_negative_integer(), max_length: 30),
            max_size <- member_of([0, 16, 64, 1_024])
          ) do
      buffer = Wire.encode_frame(body) <> trailing

      case {Wire.decode_frame(buffer, max_size), feed(split(buffer, cuts), max_size)} do
        # it stops at the read that completed the frame: what it holds is the buffer up to there, whose
        # frame is the one the whole buffer opens with
        {{:ok, ^body, _rest}, {:whole, read}} ->
          assert String.starts_with?(buffer, read)
          assert {:ok, ^body, _rest} = Wire.decode_frame(read)

        {{:error, :frame_too_large}, outcome} ->
          assert outcome == :frame_too_large

        other ->
          flunk("disagrees with decode_frame/2: #{inspect(other)}")
      end
    end
  end

  test "asks for more until the length prefix is whole, then until the frame is" do
    assert {:more, {_, 3, nil}} = feed([<<0, 0, 0>>], 64)
    assert {:more, {_, 6, 4}} = feed([<<0, 0, 0>>, <<4, 1, 2>>], 64)
    assert {:whole, <<0, 0, 0, 4, 1, 2, 3, 4, 9>>} = feed([<<0, 0, 0>>, <<4, 1, 2>>, <<3, 4, 9>>], 64)
  end

  test "refuses a frame over the cap at its length prefix, before its body" do
    assert feed([<<0, 0>>, <<0, 65>>], 64) == :frame_too_large
    assert {:more, _} = feed([<<0, 0>>, <<0, 64>>], 64)
  end

  # The bound on work: the reads are joined once to read the prefix and once when the frame is whole, never in
  # between, or a frame sent a byte a read would cost its size times the number of reads in copies.
  test "between the prefix and the whole frame, the reads are kept, not joined" do
    {:more, {prefix_buffer, 4, 1_000} = pending} = TCPAcceptor.auth_frame_progress({[], 0, nil}, <<1_000::32>>, 4_096)
    assert is_binary(prefix_buffer)

    {:more, {reads, bytes, 1_000}} =
      Enum.reduce(1..999, {:more, pending}, fn _byte, {:more, pending} ->
        TCPAcceptor.auth_frame_progress(pending, <<7>>, 4_096)
      end)

    assert bytes == 4 + 999
    assert is_list(reads), "the reads were joined into one binary before the frame was whole"
    assert :erts_debug.same(innermost(reads), prefix_buffer), "the prefix's binary was copied again"

    assert {:whole, whole} = TCPAcceptor.auth_frame_progress({reads, bytes, 1_000}, <<7>>, 4_096)
    assert whole == <<1_000::32, :binary.copy(<<7>>, 1_000)::binary>>
  end

  # The first element of the nested list the reads are kept in: what was there before every later read.
  defp innermost([head | _tail]), do: innermost(head)
  defp innermost(binary) when is_binary(binary), do: binary

  test "an empty frame is whole at its prefix" do
    assert feed([<<0, 0, 0, 0>>], 0) == {:whole, <<0, 0, 0, 0>>}
  end
end
