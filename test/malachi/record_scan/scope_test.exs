defmodule Malachi.RecordScan.ScopeTest do
  use ExUnit.Case, async: true

  alias Malachi.Keyspace
  alias Malachi.RecordScan.Scope

  @size 1024

  defp range(seq, parents, key_start, key_end, state \\ :active) do
    %{
      id: {"t", seq},
      topic: "t",
      parents: Enum.map(parents, &{"t", &1}),
      key_start: key_start,
      key_end: key_end,
      keyspace_size: @size,
      state: state
    }
  end

  # 0 split into 1 and 2; 2 split into 3 and 4.
  defp topic do
    [
      range(0, [], 0, @size, :sealed),
      range(1, [0], 0, 512),
      range(2, [0], 512, @size, :sealed),
      range(3, [0, 2], 512, 768),
      range(4, [0, 2], 768, @size)
    ]
  end

  defp graph(ranges, narrowing \\ []) do
    Scope.graph(ranges, Map.merge(%{range: nil, key: nil, from: nil, focus: nil}, Map.new(narrowing)))
  end

  defp key_in(key_start, key_end) do
    Stream.iterate(0, &(&1 + 1))
    |> Stream.map(&"key-#{&1}")
    |> Enum.find(&Keyspace.within?(Keyspace.position_of(&1, @size), key_start, key_end))
  end

  test "a search with no filter covers every range, each with its ancestors among them" do
    assert {:ok, graph} = graph(topic())
    assert graph == %{0 => [], 1 => [0], 2 => [0], 3 => [0, 2], 4 => [0, 2]}
  end

  test "an exact key covers only the history of the range that owns it now" do
    key = key_in(768, @size)
    assert {:ok, graph} = graph(topic(), key: {:exact, key})
    assert graph == %{0 => [], 2 => [0], 4 => [0, 2]}
    assert Scope.owner(topic(), key).id == {"t", 4}
  end

  test "a prefix cannot narrow by owner, and covers every range" do
    assert {:ok, graph} = graph(topic(), key: {:prefix, "key"})
    assert map_size(graph) == 5
  end

  test "range restricts to that range's history, and an unknown one is refused" do
    assert {:ok, %{0 => [], 1 => [0]}} = graph(topic(), range: 1)
    assert {:ok, %{0 => []}} = graph(topic(), range: 0)
    assert {:error, :unknown_range} = graph(topic(), range: 9)
    assert {:error, :unknown_range} = graph([], range: 0)
  end

  test "a range restriction comes before the key: the key's owner must be inside it" do
    key = key_in(768, @size)
    assert {:ok, %{0 => [], 2 => [0], 4 => [0, 2]}} = graph(topic(), range: 4, key: {:exact, key})
    assert {:ok, %{0 => [], 1 => [0]}} = graph(topic(), range: 1, key: {:exact, key})
  end

  test "a topic with no active range owns no key, and the search covers nothing" do
    sealed = Enum.map(topic(), &%{&1 | state: :sealed})
    assert {:ok, graph} = graph(sealed, key: {:exact, "a"})
    assert graph == %{}
    assert Scope.owner(sealed, "a") == nil
  end

  test "a cursor seek covers the record's range and what descends from it" do
    assert {:ok, graph} = graph(topic(), from: {"t", 2}, focus: 2)
    assert graph == %{2 => [], 3 => [2], 4 => [2]}
  end

  test "a cursor a child issued into its parent follows the child, not the sibling" do
    # range 3's committed position in range 0: 0, then 2, then 3, and never 1 or 4
    assert {:ok, graph} = graph(topic(), from: {"t", 0}, focus: 3)
    assert graph == %{0 => [], 2 => [0], 3 => [0, 2]}
    # resumed, the cursor is gone and the focus alone says which history
    assert {:ok, %{0 => [], 2 => [0], 3 => [0, 2]}} = graph(topic(), focus: 3)
    # and it goes on into what descends from it
    assert {:ok, %{0 => [], 2 => [0], 3 => [0, 2], 4 => [0, 2]}} = graph(topic(), focus: 2)
    assert {:error, :unknown_range} = graph(topic(), focus: 9)
  end

  test "the slice is the range's, else the focus's, else none" do
    assert Scope.slice(topic(), 1, nil).id == {"t", 1}
    assert Scope.slice(topic(), nil, 3).id == {"t", 3}
    assert Scope.slice(topic(), 1, 3).id == {"t", 1}
    assert Scope.slice(topic(), nil, nil) == nil
  end

  test "more than 32 active ranges need a range or an exact key" do
    many_active = for seq <- 0..32, do: range(seq, [], seq, seq + 1)
    assert {:error, :too_many_active_ranges} = graph(many_active)
    assert {:error, :too_many_active_ranges} = graph(many_active, key: {:prefix, "a"})
    assert Scope.max_active() == 32

    # one history with more than 32 active ranges in it: only a range or an exact key may read it
    root = range(0, [], 0, 33, :sealed)
    children = for seq <- 1..33, do: range(seq, [0], seq - 1, seq)
    wide = [root | children]
    assert {:error, :too_many_active_ranges} = graph(wide)
    assert {:ok, %{0 => [], 5 => [0]}} = graph(wide, range: 5)
    key = Enum.find(Stream.map(0..10_000, &"k#{&1}"), &(Keyspace.position_of(&1, @size) < 33))
    assert {:ok, %{0 => []} = by_key} = graph(wide, key: {:exact, key})
    assert map_size(by_key) == 2
  end

  test "more than 128 ranges are refused, with or without data, a range or a key" do
    retired = for seq <- 1..128, do: range(seq, [], 0, 1, :sealed)
    many = [range(0, [], 0, 1) | retired]
    assert {:error, :too_many_ranges} = graph(many)

    # a history 129 ranges long: a range or an exact key no longer lifts the limit
    chain = for seq <- 0..128, do: range(seq, Enum.to_list(0..(seq - 1)//1), 0, 1, :sealed)
    chain = List.update_at(chain, 128, &%{&1 | state: :active})
    assert {:error, :too_many_ranges} = graph(chain, range: 128)
    assert {:error, :too_many_ranges} = graph(chain, key: {:exact, key_in(0, 1)})
    assert {:ok, graph} = graph(chain, range: 127)
    assert map_size(graph) == 128
  end
end
