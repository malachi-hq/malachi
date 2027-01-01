defmodule Malachi.MetadataSealBlockedTest do
  # The control plane's half of the seal an operator orders for a blocked segment: the command
  # `:seal_blocked_segment`, the mark it leaves, and what reads that mark. Every refusal leaves the state as it was.
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.Cluster.MachineVersion
  alias Malachi.Cluster.MetadataMachine
  alias Malachi.Cluster.RottedTail
  alias Malachi.Cluster.SealedOverrun
  alias Malachi.Log.Holes
  alias Malachi.Metadata

  @start 100
  @set [:a, :b, :c]

  defp active(format \\ :record, replicas \\ @set) do
    {state, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "events", 2})
    id = {root, 0}
    {state, :ok} = Metadata.apply(state, Metadata.register_command(root, id, replicas, @start, format), 1_000)
    {state, id}
  end

  defp command(id, opts \\ []) do
    {:seal_blocked_segment, id, opts[:set] || @set, opts[:head] || :b, opts[:accept] || 150, opts[:next] || 900,
     Keyword.get(opts, :sizes, 4_000), 77}
  end

  describe "the seal" do
    test "ends the segment where the next one may start, with everything past the accepted offset declared lost" do
      {state, id} = active()
      assert {state, :ok} = Metadata.apply(state, command(id))
      segment = Metadata.get_segment(state, id)

      assert %{state: :sealed, length: 800, byte_size: 4_000, sealed_at: 77, replica_set: [:b, :a, :c]} = segment
      assert Metadata.lost(segment) == [{150, 750, :upper_bound}]
      assert Holes.valid?(Metadata.lost(segment), @start, 800)
      assert Metadata.sealed_blocked?(segment)
      assert Metadata.readable_end(segment) == 150

      # the range takes a new segment there and nowhere else
      root = elem(id, 0)
      register = &Metadata.apply(state, {:register_segment, root, {root, 1}, [:d, :e, :b], &1})
      assert {_state, {:error, :segment_overlap}} = register.(150)
      assert {_state, :ok} = register.(900)
    end

    test "with nothing lost declares nothing, and keeps both sizes of a batch segment" do
      {state, id} = active(:batch)
      sizes = %{logical: 4_000, stored: 900}
      assert {state, :ok} = Metadata.apply(state, command(id, next: 150, sizes: sizes))
      segment = Metadata.get_segment(state, id)
      assert %{length: 50, byte_size: 4_000, stored_bytes: 900} = segment
      assert Metadata.lost(segment) == []
      assert Metadata.readable_end(segment) == 150
    end

    test "may end where the segment starts" do
      {state, id} = active()
      assert {state, :ok} = Metadata.apply(state, command(id, accept: @start))
      assert %{lost: [{@start, 800, :upper_bound}]} = Metadata.get_segment(state, id)
    end

    test "is refused for a replica set that is not the one the operator saw" do
      {state, id} = active()
      assert {^state, {:error, :replica_set_changed}} = Metadata.apply(state, command(id, set: [:a, :b, :d]))
    end

    test "is refused when its numbers or its head do not fit the segment" do
      {state, id} = active()

      for opts <- [
            [accept: 99],
            [accept: 901],
            [next: :end],
            [accept: :x, next: :y],
            [head: :z],
            [sizes: -1],
            [sizes: :unknown]
          ] do
        assert {^state, {:error, :invalid_seal}} = Metadata.apply(state, command(id, opts)), inspect(opts)
      end
    end

    test "is refused for a segment that does not exist" do
      {state, {root, 0}} = active()
      assert {^state, {:error, :no_such_segment}} = Metadata.apply(state, command({root, 9}))
    end

    test "is refused while the topic is held or migrating" do
      {state, id} = active()
      hold = {:set_topic_hold, "events", %{reason: "case 1", actor: "ana"}}
      {held, :ok} = Metadata.apply(state, hold, 5)
      assert {^held, {:error, :legal_hold}} = Metadata.apply(held, command(id))

      {moving, :ok} = Metadata.apply(state, {:begin_migration, "events"})
      assert {^moving, {:error, :migrating}} = Metadata.apply(moving, command(id))
    end

    test "answers a retry ok, even after a heal pass moved the replica set" do
      {state, id} = active()
      {state, :ok} = Metadata.apply(state, command(id))
      {healed, :ok} = Metadata.apply(state, {:set_segment_replicas, id, [:b, :d, :e]})
      assert {^healed, :ok} = Metadata.apply(healed, command(id))
    end

    test "gives way to a seal that landed first" do
      {state, id} = active()
      {sealed, :ok} = Metadata.apply(state, {:seal_segment, id, 60, 1, 1})
      assert {^sealed, {:error, {:already_sealed, 60}}} = Metadata.apply(sealed, command(id))

      # the same end is not enough when the losses differ
      {sealed, :ok} = Metadata.apply(state, {:seal_segment, id, 800, 1, 1})
      assert {^sealed, {:error, {:already_sealed, 800}}} = Metadata.apply(sealed, command(id))
      refute Metadata.sealed_blocked?(Metadata.get_segment(sealed, id))
    end

    test "leaves the seals already in a log as they were" do
      {state, id} = active()

      assert {^state, {:error, :invalid_lost}} =
               Metadata.apply(state, {:seal_segment, id, 800, 1, 1, 77, [{150, 750, :upper_bound}]})
    end

    property "never ends below what it accepts, and the lost stretch is exactly the rest" do
      check all(accept <- integer(0..400), next <- integer(0..400)) do
        {state, id} = active()
        fits? = accept >= @start and next >= accept

        case Metadata.apply(state, command(id, accept: accept, next: next)) do
          {sealed, :ok} ->
            segment = Metadata.get_segment(sealed, id)
            assert fits?
            assert Metadata.readable_end(segment) == accept
            assert Holes.held(segment.length, Metadata.lost(segment)) == accept - @start

          {unchanged, {:error, :invalid_seal}} ->
            refute fits?
            assert unchanged == state
        end
      end
    end
  end

  describe "routing and versions" do
    test "the command is new at version 18, and an older group refuses it with the state unchanged" do
      {state, id} = active()
      assert Metadata.command_versions()[{:seal_blocked_segment, 8}] == 18
      assert MachineVersion.code_version() >= 18

      at = &MetadataMachine.apply(%{machine_version: &1, system_time: 1, index: 1}, command(id), state)
      assert {^state, {:error, {:unsupported_command, {:seal_blocked_segment, 8}, 18, 17}}} = at.(17)
      assert {_sealed, :ok} = at.(18)
    end

    test "is routed by its segment, and refused where another topic lives" do
      {_state, id} = active()
      assert Metadata.command_target_topic(command(id)) == "events"
      assert Metadata.routed_range_topics(command(id)) == ["events"]
      assert Metadata.routed_to_foreign_topic?(command(id), "other")
      assert Metadata.sealed_segment_id(command(id)) == id
    end
  end

  describe "what reads the mark" do
    test "a copy that returns is cut where the lost stretch starts, and never released over it" do
      {state, id} = active()
      {state, :ok} = Metadata.apply(state, command(id))
      assert SealedOverrun.plan(state, [{id, :a}], 10) == [{:a, id, @start, 150}]
      assert RottedTail.releases(state, @set) == []
    end

    test "with nothing lost, it is cut at the end of the segment" do
      {state, id} = active()
      {state, :ok} = Metadata.apply(state, command(id, next: 150))
      assert SealedOverrun.plan(state, [{id, :a}], 10) == [{:a, id, @start, 150}]
    end

    test "a rotted single copy is told apart after it was replicated" do
      {state, id} = active(:record, [:a])
      {state, :ok} = Metadata.apply(state, {:seal_segment, id, 50, 1, 1, 77, [{140, 10, :upper_bound}]})
      {state, :ok} = Metadata.apply(state, {:set_segment_replicas, id, [:a, :b, :c]})
      assert SealedOverrun.plan(state, [{id, :b}], 10) == []
      assert length(RottedTail.releases(state, @set)) == 3
    end

    test "a topic that has one needs a destination at version 18" do
      {state, id} = active()
      {state, :ok} = Metadata.apply(state, command(id, next: 150))
      export = Metadata.export_topic(state, "events")
      assert export.export_format == 18
      moved = Metadata.insert_topic(Metadata.new(), export)
      assert Metadata.sealed_blocked?(Metadata.get_segment(moved, id))
    end
  end
end
