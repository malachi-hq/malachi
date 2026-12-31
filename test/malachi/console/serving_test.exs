defmodule Malachi.Console.ServingTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.Console.Serving
  alias Malachi.Metadata

  doctest Malachi.Console.Serving

  @well %{metadata: {:read, 40}, below_replica_floor: false}

  property "a node takes writes only when nothing fails, and never writes without reads" do
    check all(failing <- list_of(member_of(Serving.checks()))) do
      told = Serving.judge(failing)
      assert told["writes"] == (failing == [])
      assert told["reads"] or not told["writes"]
      assert Enum.sort(told["failing"]) == failing |> Enum.uniq() |> Enum.sort()
    end
  end

  test "what each broker says of itself is a check that fails, or none" do
    for {standing, failing} <- [
          {@well, []},
          {%{@well | metadata: :local}, []},
          {%{@well | metadata: {:read, 10_000}}, []},
          {%{@well | metadata: {:read, 10_001}}, ["control_plane"]},
          {%{@well | metadata: :unread}, ["metadata_read", "control_plane"]},
          {%{@well | below_replica_floor: true}, ["replica_floor"]},
          {:unanswered, ["metadata_read", "control_plane", "replica_floor"]}
        ] do
      assert Serving.of_brokers([standing]) == failing, inspect(standing)
      # one shard of several is enough, and a check that two of them fail is named once
      assert Serving.of_brokers([@well, standing, standing]) == failing
    end
  end

  test "only the active segments whose primary is here are looked at" do
    {metadata, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "orders", 16})
    {metadata, _reply} = Metadata.apply(metadata, {:register_segment, root, {root, 0}, [:here, :there], 0})
    assert Serving.led(metadata, &(&1 == :here)) == [{:here, {root, 0}, [:here, :there]}]
    assert Serving.led(metadata, &(&1 == :there)) == []

    {metadata, _reply} = Metadata.apply(metadata, {:seal_segment, {root, 0}, 10, 100, 0})
    assert Serving.led(metadata, &(&1 == :here)) == []
  end

  test "a segment takes writes with its copy here in order and most of its replicas alive" do
    alive = fn nodes -> &(&1 in nodes) end
    led = [{:a, 1, [:a, :b, :c]}, {:a, 2, [:a]}]
    none = MapSet.new()

    assert Serving.all_writable?([], none, alive.([]))
    assert Serving.all_writable?(led, none, alive.([:a, :b, :c]))
    assert Serving.all_writable?(led, none, alive.([:a, :c]))
    refute Serving.all_writable?(led, none, alive.([:a]))
    refute Serving.all_writable?(led, MapSet.new([2]), alive.([:a, :b, :c]))
    refute Serving.all_writable?([{:a, 1, [:a, :b]}], none, alive.([:a]))
  end
end
