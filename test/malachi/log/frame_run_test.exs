defmodule Malachi.Log.FrameRunTest do
  # Not async: the batch bound is application configuration.
  use ExUnit.Case, async: false
  use ExUnitProperties

  alias Malachi.BatchCodec
  alias Malachi.Log.Expiry
  alias Malachi.Log.FrameRun
  alias Malachi.Log.Frames
  alias Malachi.Log.Record

  defp rec(value), do: Record.new(value, key: "k", timestamp: 1)

  defp bytes(framed), do: framed |> Enum.map(&elem(&1, 1)) |> IO.iodata_to_binary()

  test "a record segment gets one frame per record, at consecutive offsets" do
    framed = FrameRun.build(:record, [rec("a"), rec("b")], 7)

    assert [{7, first, _, _}, {8, second, _, _}] = framed
    assert first == Record.encode(%{rec("a") | offset: 7})
    assert second == Record.encode(%{rec("b") | offset: 8})
  end

  test "a batch segment gets the whole call as one frame" do
    assert [{7, _frame, _size, %{count: 3}}] = FrameRun.build(:batch, [rec("a"), rec("b"), rec("c")], 7)
  end

  test "a batch past the inflate bound is cut into several consecutive frames" do
    previous = Application.fetch_env(:malachi, :max_inflated_batch_bytes)
    Application.put_env(:malachi, :max_inflated_batch_bytes, 256)

    on_exit(fn ->
      case previous do
        {:ok, value} -> Application.put_env(:malachi, :max_inflated_batch_bytes, value)
        :error -> Application.delete_env(:malachi, :max_inflated_batch_bytes)
      end
    end)

    framed = FrameRun.build(:batch, for(_ <- 1..8, do: rec(String.duplicate("x", 60))), 5)

    assert length(framed) > 1
    assert Enum.sum(for {_, _, _, summary} <- framed, do: summary.count) == 8

    assert Enum.reduce(framed, 5, fn {offset, _, _, summary}, expected ->
             assert offset == expected
             offset + summary.count
           end) == 13

    # One record past the bound by itself still gets a frame: there is nothing left to cut.
    assert [{0, _, _, %{count: 1}}] = FrameRun.build(:batch, [rec(String.duplicate("x", 600))], 0)
  end

  test "a batch that was already compressed is framed as it is" do
    validated = BatchCodec.build([{rec(String.duplicate("a", 500)), false}], :zstd)

    assert {9, frame, size, summary} = FrameRun.frame(validated, 9)
    assert size == byte_size(frame)
    assert {:ok, ^summary, ^size, <<>>} = Frames.summarize_one(:batch, frame)
  end

  test "a batch cut to its first records keeps its offset and codec, and what is not a batch is an error" do
    entries = for v <- ~w(a b c), do: {rec(String.duplicate(v, 100)), false}
    {4, frame, size, _summary} = FrameRun.frame(BatchCodec.build(entries, :zstd), 4)

    assert FrameRun.cut(frame, 2) == {:ok, FrameRun.frame(BatchCodec.build(Enum.take(entries, 2), :zstd), 4)}
    assert FrameRun.cut(binary_part(frame, 0, size - 1), 2) == {:error, :incomplete}
    assert FrameRun.cut(<<0::800>>, 2) == {:error, :blank}
    assert {:error, :bad_magic} = FrameRun.cut(Record.encode(%{rec("a") | offset: 0}), 1)
  end

  describe "a run" do
    test "joins its frames, and checks back into the same frames" do
      for format <- [:record, :batch] do
        framed = FrameRun.build(format, [rec("a"), rec("b")], 7) ++ FrameRun.build(format, [rec("c")], 9)
        run = FrameRun.new(format, framed)

        assert %{format: ^format, first: 7, last: 9, count: 3} = run
        assert run.bytes == bytes(framed)
        assert FrameRun.check(run) == {:ok, framed}
      end
    end

    test "says so when no record is stamped, and only then" do
      stamped = Record.new("v", timestamp: 1, headers: [{Expiry.stamp_header(), "900"}])

      for format <- [:record, :batch] do
        assert %{stamped: 0} = FrameRun.new(format, FrameRun.build(format, [rec("a")], 0))

        framed = FrameRun.build(format, [rec("a"), stamped], 0)
        run = FrameRun.new(format, framed)
        refute Map.has_key?(run, :stamped)
        assert FrameRun.check(run) == {:ok, framed}
        assert framed |> Enum.map(&elem(&1, 3).expiry) |> Enum.reduce(&Expiry.merge/2) == {1, 900}
      end
    end

    test "a receiver looks for itself unless it was told there is no stamp" do
      stamped = Record.new("v", timestamp: 1, headers: [{Expiry.stamp_header(), "900"}])
      run = FrameRun.new(:batch, FrameRun.build(:batch, [stamped], 0))

      for claim <- [%{}, %{stamped: 1}, %{stamped: nil}] do
        assert {:ok, [{0, _, _, %{expiry: {1, 900}}}]} = FrameRun.check(Map.merge(run, claim))
      end

      assert {:ok, [{0, _, _, %{expiry: {0, nil}}}]} = FrameRun.check(Map.put(run, :stamped, 0))
    end

    test "every claim that does not hold is refused" do
      framed = FrameRun.build(:record, [rec("a"), rec("b")], 7)
      run = FrameRun.new(:record, framed)

      assert FrameRun.check(%{run | last: 9}) == {:error, {:wrong_count, 2}}
      assert FrameRun.check(%{run | last: 9, count: 3}) == {:error, {:wrong_count, 2}}
      assert FrameRun.check(%{run | count: 3}) == {:error, {:wrong_count, 2}}
      assert FrameRun.check(%{run | first: 6}) == {:error, {:offset_gap, 6, 7}}
      assert FrameRun.check(%{run | format: :batch}) == {:error, :bad_magic}
      assert FrameRun.check(%{run | bytes: <<>>}) == {:error, :incomplete}
      assert FrameRun.check(%{run | bytes: run.bytes <> <<0::400>>}) == {:error, :blank}

      # A batch's base offset is outside its CRC, so only the order of the offsets catches a wrong one.
      [first, second] = for {v, offset} <- [{"a", 0}, {"b", 1}], do: hd(FrameRun.build(:batch, [rec(v)], offset))
      <<magic::16, _base::64, rest::binary>> = elem(second, 1)
      moved = put_elem(second, 1, <<magic::16, 4::64, rest::binary>>)
      assert FrameRun.check(FrameRun.new(:batch, [first, moved])) == {:error, {:offset_gap, 1, 4}}
    end

    property "a flipped bit, a missing end or extra bytes are refused, and nothing raises" do
      check all(
              format <- member_of([:record, :batch]),
              values <- list_of(binary(), min_length: 1, max_length: 8),
              offset <- integer(0..1_000_000),
              where <- integer(0..1_000_000),
              bit <- integer(0..7),
              extra <- binary(min_length: 1)
            ) do
        framed = Enum.flat_map(Enum.with_index(values, offset), fn {v, o} -> FrameRun.build(format, [rec(v)], o) end)
        run = FrameRun.new(format, framed)
        assert FrameRun.check(run) == {:ok, framed}

        at = rem(where, byte_size(run.bytes))
        <<head::binary-size(at), byte, tail::binary>> = run.bytes

        for wrong <- [<<head::binary, Bitwise.bxor(byte, Bitwise.bsl(1, bit)), tail::binary>>, head, run.bytes <> extra] do
          assert {:error, _reason} = FrameRun.check(%{run | bytes: wrong})
        end
      end
    end
  end

  property "every frame carries the size and summary a scan reads back from its bytes" do
    check all(
            format <- member_of([:record, :batch]),
            values <- list_of(binary(), min_length: 1, max_length: 20),
            offset <- integer(0..1_000_000)
          ) do
      records = Enum.map(values, &rec/1)
      framed = FrameRun.build(format, records, offset)

      rest =
        Enum.reduce(framed, bytes(framed), fn {frame_offset, _frame, size, summary}, binary ->
          assert {:ok, ^summary, ^size, rest} = Frames.summarize_one(format, binary)
          assert summary.base_offset == frame_offset
          rest
        end)

      assert rest == <<>>
      {decoded, _consumed} = Frames.decode_all(format, bytes(framed))

      assert Enum.map(decoded, &{&1.offset, &1.value}) ==
               values |> Enum.with_index(offset) |> Enum.map(fn {v, o} -> {o, v} end)
    end
  end
end
