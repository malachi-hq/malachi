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

  defp all_data(ranges), do: MapSet.new(ranges, fn %{id: {_, seq}} -> seq end)

  defp key_in(key_start, key_end) do
    Stream.iterate(0, &(&1 + 1))
    |> Stream.map(&"key-#{&1}")
    |> Enum.find(&Keyspace.within?(Keyspace.position_of(&1, @size), key_start, key_end))
  end

  test "a search with no filter covers every range, each with its ancestors among them" do
    assert {:ok, graph} = Scope.graph(topic(), nil, nil, nil, all_data(topic()))
    assert graph == %{0 => [], 1 => [0], 2 => [0], 3 => [0, 2], 4 => [0, 2]}
  end

  test "an exact key covers only the history of the range that owns it now" do
    key = key_in(768, @size)
    assert {:ok, graph} = Scope.graph(topic(), nil, {:exact, key}, nil, all_data(topic()))
    assert graph == %{0 => [], 2 => [0], 4 => [0, 2]}
    assert Scope.owner(topic(), key).id == {"t", 4}
  end

  test "a prefix cannot narrow by owner, and covers every range" do
    assert {:ok, graph} = Scope.graph(topic(), nil, {:prefix, "key"}, nil, all_data(topic()))
    assert map_size(graph) == 5
  end

  test "range restricts to that range's history, and an unknown one is refused" do
    assert {:ok, %{0 => [], 1 => [0]}} = Scope.graph(topic(), 1, nil, nil, all_data(topic()))
    assert {:ok, %{0 => []}} = Scope.graph(topic(), 0, nil, nil, all_data(topic()))
    assert {:error, :unknown_range} = Scope.graph(topic(), 9, nil, nil, all_data(topic()))
    assert {:error, :unknown_range} = Scope.graph([], 0, nil, nil, MapSet.new())
  end

  test "a range restriction comes before the key: the key's owner must be inside it" do
    key = key_in(768, @size)
    assert {:ok, %{0 => [], 2 => [0], 4 => [0, 2]}} = Scope.graph(topic(), 4, {:exact, key}, nil, all_data(topic()))
    assert {:ok, %{0 => [], 1 => [0]}} = Scope.graph(topic(), 1, {:exact, key}, nil, all_data(topic()))
  end

  test "a topic with no active range owns no key, and the search covers nothing" do
    sealed = Enum.map(topic(), &%{&1 | state: :sealed})
    assert {:ok, graph} = Scope.graph(sealed, nil, {:exact, "a"}, nil, all_data(sealed))
    assert graph == %{}
    assert Scope.owner(sealed, "a") == nil
  end

  test "a cursor seek covers the record's range and what descends from it" do
    assert {:ok, graph} = Scope.graph(topic(), nil, nil, {"t", 2}, all_data(topic()))
    assert graph == %{2 => [], 3 => [2], 4 => [2]}
  end

  test "more than 32 active ranges, or 128 that hold data, need a range or a key" do
    many_active = for seq <- 0..32, do: range(seq, [], seq, seq + 1)
    assert {:error, :too_many_active_ranges} = Scope.graph(many_active, nil, nil, nil, all_data(many_active))
    assert {:ok, _graph} = Scope.graph(many_active, 3, nil, nil, all_data(many_active))
    assert Scope.max_active() == 32

    retired = for seq <- 1..128, do: range(seq, [], 0, 1, :sealed)
    many = [range(0, [], 0, 1) | retired]
    assert {:error, :too_many_ranges} = Scope.graph(many, nil, nil, nil, all_data(many))
    assert {:ok, _graph} = Scope.graph(many, nil, nil, nil, MapSet.new(0..100))
    assert {:ok, _graph} = Scope.graph(many, nil, {:exact, "a"}, nil, all_data(many))
  end
end
