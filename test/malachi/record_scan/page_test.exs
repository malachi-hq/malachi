defmodule Malachi.RecordScan.PageTest do
  use ExUnit.Case, async: true

  alias Malachi.Log.Record
  alias Malachi.RecordScan.Item
  alias Malachi.RecordScan.Page

  defp record(offset, opts \\ []) do
    %{Record.new(Keyword.get(opts, :value, "v"), key: Keyword.get(opts, :key, "k"), timestamp: 1) | offset: offset}
  end

  test "asks for a few records first, then as many as fill the target" do
    assert Page.target_bytes() == 262_144
    assert Page.max_records(nil) == 16
    assert Page.max_records(1) == 1_000
    assert Page.max_records(1_024) == 256
    assert Page.max_records(1_000_000) == 1
  end

  test "the key filter keeps every record, one exact key, or a prefix, and tells no key from an empty one" do
    keyed = record(0, key: "user-1")
    empty = record(1, key: "")
    none = %{record(2) | key: nil}

    assert Enum.all?([keyed, empty, none], &Page.keep?(&1, nil))
    assert Page.keep?(keyed, {:exact, "user-1"})
    refute Page.keep?(keyed, {:exact, "user"})
    assert Page.keep?(empty, {:exact, ""})
    refute Page.keep?(none, {:exact, ""})
    assert Page.keep?(keyed, {:prefix, "user-"})
    assert Page.keep?(empty, {:prefix, ""})
    refute Page.keep?(none, {:prefix, ""})
  end

  test "the slice keeps the records whose key a range owns, and every record without one" do
    owner = %{keyspace_size: 16, key_start: 0, key_end: 8}

    [mine, theirs] =
      Enum.map([0, 8], fn start ->
        Enum.find(0..1000, &(Malachi.Keyspace.position_of("k#{&1}", 16) in start..(start + 7)))
      end)

    assert Page.in_slice?(record(0, key: "k#{mine}"), owner)
    refute Page.in_slice?(record(1, key: "k#{theirs}"), owner)
    assert Page.in_slice?(record(2, key: "k#{theirs}"), nil)
  end

  test "an item copies the record out of the block it came from, and keeps a large value by size only" do
    # slices above 64 bytes: smaller ones the runtime copies onto the heap by itself
    block = :binary.copy(String.duplicate("b", 65_536))
    <<key::binary-size(100), value::binary-size(200), header::binary-size(100), _rest::binary>> = block
    record = %{record(7) | key: key, value: value, headers: [{"h", header}]}

    item = Page.item(record, 200)
    assert %Item{offset: 7, timestamp: 1, value_size: 200, headers: [{"h", _header}]} = item
    assert {item.key, item.value} == {key, value}

    # a slice of the block keeps the whole block alive; the item's copies do not
    assert :binary.referenced_byte_size(record.value) == 65_536
    assert :binary.referenced_byte_size(item.value) == 200
    assert :binary.referenced_byte_size(item.key) == 100
    assert [{_name, copied}] = item.headers
    assert :binary.referenced_byte_size(copied) == 100

    assert %Item{value: nil, value_size: 200} = Page.item(record, 199)
    assert %Item{key: nil} = Page.item(%{record | key: nil}, 200)
  end

  test "an item's size is what it holds" do
    item = Page.item(%{record(0, key: "kk", value: "vvv") | headers: [{"a", "bc"}]}, 10)
    assert Item.size(item) == 2 + 3 + 3
    assert Item.size(%{item | key: nil, value: nil, headers: []}) == 0
  end

  test "a page is cut at the target, keeping at least one, and says where the range stands" do
    big = String.duplicate("x", 100 * 1024)
    items = for offset <- 10..14, do: Page.item(record(offset, value: big), byte_size(big))

    assert {[_, _, _] = kept, 13} = Page.cut(items, :forward)
    assert Enum.map(kept, & &1.offset) == [10, 11, 12]

    backward = Enum.reverse(items)
    assert {[_, _, _] = kept, 12} = Page.cut(backward, :backward)
    assert Enum.map(kept, & &1.offset) == [14, 13, 12]

    huge = Page.item(record(1, value: String.duplicate("y", 300 * 1024)), 1_000_000)
    assert Page.cut([huge], :forward) == {[huge], nil}
    assert {[^huge], 2} = Page.cut([huge, huge], :forward)
    assert Page.cut([], :forward) == {[], nil}
    assert {[_, _], nil} = Page.cut(Enum.take(items, 2), :forward)
  end
end
