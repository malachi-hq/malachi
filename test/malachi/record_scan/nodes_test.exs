defmodule Malachi.RecordScan.NodesTest do
  use ExUnit.Case, async: true

  alias Malachi.RecordScan.Nodes

  defp range(seq, state, parents \\ []),
    do: %{id: {"t", seq}, state: state, parents: Enum.map(parents, &{"t", &1})}

  defp segment(seq, state, replica_set), do: %{id: {{"t", seq}, 0}, state: state, replica_set: replica_set}

  test "the node of a replica reference" do
    assert Nodes.node_of({:repl, :a@host}) == :a@host
    assert Nodes.node_of(self()) == node()
    assert Nodes.node_of(:local_name) == node()
  end

  test "an active range is read where its active segment is led, or here without one" do
    ranges = [range(0, :active), range(1, :active)]
    segments = %{{"t", 0} => [segment(0, :sealed, [{:r, :old@h}]), segment(0, :active, [{:r, :a@h}, {:r, :b@h}])]}

    assert Nodes.assign(ranges, segments, [0, 1], :here@h) == %{a@h: [0], here@h: [1]}
  end

  test "a retired range is read with its active descendant of lowest sequence, or here without one" do
    # 0 split into 1 and 2; 2 split into 3 and 4; 5 is retired with no active descendant
    ranges = [
      range(0, :sealed),
      range(1, :active, [0]),
      range(2, :sealed, [0]),
      range(3, :active, [0, 2]),
      range(4, :active, [0, 2]),
      range(5, :sealed)
    ]

    segments = %{
      {"t", 1} => [segment(1, :active, [{:r, :one@h}])],
      {"t", 3} => [segment(3, :active, [{:r, :three@h}])],
      {"t", 4} => [segment(4, :active, [{:r, :four@h}])]
    }

    assert Nodes.assign(ranges, segments, [5, 4, 3, 2, 1, 0], :here@h) == %{
             one@h: [0, 1],
             three@h: [2, 3],
             four@h: [4],
             here@h: [5]
           }

    assert Nodes.assign(ranges, segments, [], :here@h) == %{}
  end
end
