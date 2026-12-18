defmodule Malachi.RecordScan.CursorTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.Position
  alias Malachi.RecordScan.Cursor

  defp decoded(positions, opts \\ []) do
    %{
      direction: Keyword.get(opts, :direction, :forward),
      digest: Cursor.digest("orders", nil, nil),
      time: Keyword.get(opts, :time),
      focus: Keyword.get(opts, :focus),
      positions: positions
    }
  end

  property "a next decodes to what it was encoded from" do
    check all(
            direction <- member_of([:forward, :backward]),
            time <- one_of([constant(nil), integer(0..0xFFFF_FFFF_FFFF)]),
            focus <- one_of([constant(nil), integer(0..0xFFFF_FFFF)]),
            positions <-
              map_of(
                integer(0..0xFFFF_FFFF),
                fixed_map(%{at: integer(0..0xFFFF_FFFF_FFFF_FFFF), seeking: boolean()}),
                max_length: 128
              )
          ) do
      original = decoded(positions, direction: direction, time: time, focus: focus)
      assert {:ok, token} = Cursor.encode(original)
      assert {:ok, ^original} = Cursor.decode(token)
      assert token =~ ~r/\A[A-Za-z0-9_-]*\z/
    end
  end

  test "128 ranges fit a request line and 129 are refused" do
    positions = Map.new(0..127, &{&1, %{at: 0xFFFF_FFFF_FFFF_FFFF, seeking: true}})
    assert {:ok, token} = Cursor.encode(decoded(positions))
    assert byte_size(token) < 2_300
    assert Cursor.max_ranges() == 128

    assert {:error, :too_many_ranges} = Cursor.encode(decoded(Map.put(positions, 128, %{at: 0, seeking: false})))
  end

  test "anything that is not a version 1 next is refused" do
    {:ok, token} = Cursor.encode(decoded(%{3 => %{at: 9, seeking: false}}))
    {:ok, binary} = Base.url_decode64(token, padding: false)

    <<version, direction, digest::binary-16, has_time, time::64, has_focus, focus::32, count::16, entry::binary>> =
      binary

    reencode = &Base.url_encode64(&1, padding: false)

    for broken <- [
          "",
          "!!!",
          reencode.(
            <<2, direction, digest::binary, has_time, time::64, has_focus, focus::32, count::16, entry::binary>>
          ),
          reencode.(<<version, 7, digest::binary, has_time, time::64, has_focus, focus::32, count::16, entry::binary>>),
          reencode.(
            <<version, direction, digest::binary, 2, time::64, has_focus, focus::32, count::16, entry::binary>>
          ),
          reencode.(<<version, direction, digest::binary, has_time, time::64, 2, focus::32, count::16, entry::binary>>),
          reencode.(
            <<version, direction, digest::binary, has_time, time::64, has_focus, focus::32, 2::16, entry::binary>>
          ),
          reencode.(<<version, direction, digest::binary, has_time, time::64, has_focus, focus::32, 129::16>>),
          reencode.(binary_part(binary, 0, byte_size(binary) - 1)),
          reencode.(
            <<version, direction, digest::binary, has_time, time::64, has_focus, focus::32, 1::16, 3::32, 9::64, 2>>
          ),
          reencode.(
            <<version, direction, digest::binary, has_time, time::64, has_focus, focus::32, 2::16, entry::binary,
              entry::binary>>
          )
        ] do
      assert {:error, :invalid_next} = Cursor.decode(broken)
    end

    assert {:error, :invalid_next} = Cursor.decode(nil)
  end

  test "the digest tells topics, ranges and key filters apart" do
    digests = [
      Cursor.digest("orders", nil, nil),
      Cursor.digest("orders2", nil, nil),
      Cursor.digest("orders", 1, nil),
      Cursor.digest("orders", nil, {:exact, "a"}),
      Cursor.digest("orders", nil, {:prefix, "a"})
    ]

    assert Enum.uniq(digests) == digests
    assert Enum.all?(digests, &(byte_size(&1) == 16))
    assert Cursor.digest("orders", nil, nil) == Cursor.digest("orders", nil, nil)
  end

  test "event ids carry the next and what the limit still owes" do
    assert Cursor.event_id("abc", 4) == "abc.4"
    assert Cursor.event_id("abc", nil) == "abc."
    assert {:ok, %{next: "abc", remaining: 4}} = Cursor.parse_event_id("abc.4")
    assert {:ok, %{next: "abc", remaining: nil}} = Cursor.parse_event_id("abc.")
    assert :finished = Cursor.parse_event_id(Cursor.finished_event_id())
    assert :finished = Cursor.parse_event_id("abc.0")

    for broken <- ["abc", ".4", "abc.-1", "abc.x", "a.b.c"] do
      assert {:error, :invalid_next} = Cursor.parse_event_id(broken)
    end
  end

  describe "a record's cursor" do
    setup do
      root = %{id: {"orders", 0}, parents: []}
      left = %{id: {"orders", 1}, parents: [{"orders", 0}]}
      merged = %{id: {"orders", 3}, parents: [{"orders", 0}, {"orders", 1}, {"orders", 2}]}
      right = %{id: {"orders", 2}, parents: [{"orders", 0}]}
      %{ranges: Map.new([root, left, right, merged], &{&1.id, &1}), left: left}
    end

    test "names the record's own range and offset", %{ranges: ranges, left: left} do
      token = Cursor.record_token(left, 42)
      assert {:ok, {"orders", 1}, 42} = Cursor.resolve_record(token, "orders", ranges)
    end

    test "a token a protocol read minted on a child resolves to the ancestor it points into", %{ranges: ranges} do
      assert {:ok, {"orders", 0}, 7} = Cursor.resolve_record(Position.encode({"orders", 3}, {0, 7}), "orders", ranges)
      assert {:ok, {"orders", 2}, 1} = Cursor.resolve_record(Position.encode({"orders", 3}, {2, 1}), "orders", ranges)
    end

    test "refuses another topic's token, an unknown issuer, an index past the history and garbage", %{ranges: ranges} do
      for token <- [
            Position.encode({"other", 1}, {1, 0}),
            Position.encode({"orders", 9}, {0, 0}),
            Position.encode({"orders", 1}, {2, 0}),
            "garbage"
          ] do
        assert {:error, :invalid_position} = Cursor.resolve_record(token, "orders", ranges)
      end

      purged_ancestor = Map.delete(ranges, {"orders", 0})

      assert {:error, :invalid_position} =
               Cursor.resolve_record(Position.encode({"orders", 1}, {0, 0}), "orders", purged_ancestor)
    end
  end
end
