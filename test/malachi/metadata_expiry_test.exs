defmodule Malachi.MetadataExpiryTest do
  @moduledoc "The control plane's half of the per-message TTL: what a seal says of when its messages expire."
  use ExUnit.Case, async: true

  alias Malachi.Cluster.MachineVersion
  alias Malachi.Cluster.MetadataMachine
  alias Malachi.Metadata

  @set [:a, :b, :c]

  defp active(format \\ :record, replicas \\ @set) do
    {state, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "events", 2})
    id = {root, 0}
    {state, :ok} = Metadata.apply(state, Metadata.register_command(root, id, replicas, 100, format), 1_000)
    {state, Metadata.get_segment(state, id)}
  end

  defp sizes(expiry), do: %{logical: 900, stored: 300, expiry: expiry}

  describe "a seal" do
    test "records what it says of expiry, in either format" do
      for {format, stored} <- [record: 900, batch: 300], expiry <- [:none, :some, {:all, 5_000}] do
        {state, segment} = active(format)
        command = Metadata.seal_command(segment, 110, sizes(expiry), 7)
        assert command == {:seal_segment, segment.id, 10, 900, stored, 7, [], expiry}

        assert {state, :ok} = Metadata.apply(state, command)
        sealed = Metadata.get_segment(state, segment.id)
        assert %{state: :sealed, length: 10, byte_size: 900, stored_bytes: ^stored, sealed_at: 7} = sealed
        assert Metadata.expiry(sealed) == expiry
        refute Map.has_key?(sealed, :lost)

        # a retry changes nothing, and another length gives way
        assert {^state, :ok} = Metadata.apply(state, command)
        assert {^state, {:error, {:already_sealed, 10}}} = Metadata.apply(state, put_elem(command, 2, 9))
      end
    end

    test "that does not say reads as some, and so does an active segment" do
      {state, segment} = active()
      assert Metadata.expiry(segment) == :some
      {state, :ok} = Metadata.apply(state, Metadata.seal_command(segment, 110, 900, 7))
      sealed = Metadata.get_segment(state, segment.id)
      refute Map.has_key?(sealed, :expiry)
      assert Metadata.expiry(sealed) == :some
    end

    test "that lost offsets never says every message expires" do
      {state, segment} = active(:record, [:a])
      lost = [{105, 2, :exact}]

      assert {:seal_segment, _, 10, 900, 900, 7, ^lost, :some} =
               command = Metadata.seal_command(segment, 110, sizes({:all, 5}), 7, lost)

      assert {^state, {:error, :invalid_expiry}} = Metadata.apply(state, put_elem(command, 7, {:all, 5}))
      assert {sealed, :ok} = Metadata.apply(state, command)
      assert Metadata.lost(Metadata.get_segment(sealed, segment.id)) == lost

      assert {:seal_segment, _, _, _, _, _, ^lost, :none} =
               Metadata.seal_command(segment, 110, sizes(:none), 7, lost)
    end

    test "is refused when it is malformed, with the state unchanged" do
      {state, segment} = active()
      command = Metadata.seal_command(segment, 110, sizes(:none), 7)

      for bad <- [nil, :all, {:all, nil}, {:all, -1}] do
        assert {^state, {:error, :invalid_expiry}} = Metadata.apply(state, put_elem(command, 7, bad))
      end

      # three copies: another one may hold what this one lost
      lost = put_elem(command, 6, [{105, 2, :exact}])
      assert {^state, {:error, :invalid_lost}} = Metadata.apply(state, lost)
      assert {^state, {:error, :no_such_segment}} = Metadata.apply(state, put_elem(command, 1, {{"events", 0}, 9}))
    end
  end

  describe "the seal of a blocked segment" do
    test "records what its head says when nothing was lost, and some when anything was" do
      {state, segment} = active()

      whole = Metadata.seal_blocked_command(segment, :b, 110, 110, sizes({:all, 5}), 7)

      assert whole ==
               {:seal_blocked_segment, segment.id, @set, :b, 110, 110, %{logical: 900, stored: 300}, 7, {:all, 5}}

      assert {sealed, :ok} = Metadata.apply(state, whole)
      assert Metadata.expiry(Metadata.get_segment(sealed, segment.id)) == {:all, 5}
      assert {^sealed, :ok} = Metadata.apply(sealed, whole)

      short = Metadata.seal_blocked_command(segment, :b, 110, 200, sizes({:all, 5}), 7)
      assert elem(short, 8) == :some
      assert {^state, {:error, :invalid_expiry}} = Metadata.apply(state, put_elem(short, 8, {:all, 5}))
      assert {sealed, :ok} = Metadata.apply(state, short)
      assert Metadata.expiry(Metadata.get_segment(sealed, segment.id)) == :some
    end

    test "seals as the narrower shape does, but for what it adds" do
      {state, segment} = active()
      wide = Metadata.seal_blocked_command(segment, :b, 110, 200, sizes(:none), 7)
      {with_expiry, :ok} = Metadata.apply(state, wide)
      {without, :ok} = Metadata.apply(state, Metadata.without_expiry(wide))

      assert Map.delete(Metadata.get_segment(with_expiry, segment.id), :expiry) ==
               Metadata.get_segment(without, segment.id)
    end

    test "is refused, never a crash, when its numbers or its expiry are malformed" do
      {state, segment} = active()
      wide = Metadata.seal_blocked_command(segment, :b, 110, 200, sizes(:none), 7)

      assert {^state, {:error, :invalid_seal}} = Metadata.apply(state, put_elem(wide, 5, :end))
      assert {^state, {:error, :invalid_expiry}} = Metadata.apply(state, put_elem(wide, 8, :soon))
      assert {^state, {:error, :no_such_segment}} = Metadata.apply(state, put_elem(wide, 1, {{"events", 0}, 9}))
      assert {^state, {:error, :replica_set_changed}} = Metadata.apply(state, put_elem(wide, 2, [:x]))
    end

    test "a retry over a seal that said nothing leaves it so" do
      {state, segment} = active()
      wide = Metadata.seal_blocked_command(segment, :b, 110, 200, sizes(:none), 7)
      {sealed, :ok} = Metadata.apply(state, Metadata.without_expiry(wide))
      assert {^sealed, :ok} = Metadata.apply(sealed, wide)
    end

    test "is built from a copy that says nothing in the shape older releases know" do
      {_state, segment} = active()

      assert Metadata.seal_blocked_command(segment, :b, 110, 200, 900, 7) ==
               {:seal_blocked_segment, segment.id, @set, :b, 110, 200, 900, 7}
    end
  end

  describe "an upgrade" do
    test "the wide shapes are refused below 21, unchanged, and the narrow ones they go back to are not" do
      for format <- [:record, :batch] do
        {state, segment} = active(format)
        seal = Metadata.seal_command(segment, 110, sizes({:all, 5}), 7)
        blocked = Metadata.seal_blocked_command(segment, :b, 110, 200, sizes(:none), 7)

        for {wide, below} <- [{seal, 10}, {blocked, 18}] do
          assert {^state, refusal} = MetadataMachine.apply(%{index: 1, machine_version: 20}, wide, state)
          assert MachineVersion.refusal?(refusal)

          narrow = Metadata.without_expiry(wide)
          assert {sealed, :ok} = MetadataMachine.apply(%{index: 1, machine_version: below}, narrow, state)
          assert %{state: :sealed, byte_size: 900} = Metadata.get_segment(sealed, segment.id)
        end
      end
    end

    test "each shape goes back to the narrowest one that says the rest" do
      assert Metadata.without_expiry({:seal_segment, :id, 5, 9, 9, 1, [], :none}) == {:seal_segment, :id, 5, 9, 1}
      assert Metadata.without_expiry({:seal_segment, :id, 5, 9, 4, 1, [], :none}) == {:seal_segment, :id, 5, 9, 4, 1}

      assert Metadata.without_expiry({:seal_segment, :id, 5, 9, 9, 1, [{1, 1, :exact}], :some}) ==
               {:seal_segment, :id, 5, 9, 9, 1, [{1, 1, :exact}]}

      assert Metadata.without_expiry({:seal_segment, :id, 5, 9, 1}) == nil
      assert Metadata.without_expiry({:delete_segment, :id}) == nil
    end
  end

  describe "removing a segment for its messages' TTL" do
    # Topic "events" with one sealed segment of ten offsets per expiry, and an active one after them unless `:idle`.
    defp sealed(expiries, tail \\ :active) do
      {state, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "events", 2})

      state =
        for {expiry, i} <- Enum.with_index(expiries), reduce: state do
          state ->
            state = apply!(state, Metadata.register_command(root, {root, i}, @set, i * 10, :record))
            segment = Metadata.get_segment(state, {root, i})
            apply!(state, Metadata.seal_command(segment, i * 10 + 10, sizes(expiry), 7))
        end

      next = length(expiries)
      open = Metadata.register_command(root, {root, next}, @set, next * 10, :record)
      {if(tail == :active, do: apply!(state, open), else: state), root}
    end

    defp apply!(state, command) do
      {state, :ok} = Metadata.apply(state, command)
      state
    end

    defp span(state, root), do: Metadata.ttl_span(state.ranges[root])

    test "remembers the stretch, longer with each segment next to it, on either side" do
      {state, root} = sealed([{:all, 1}, {:all, 2}, {:all, 3}, :none, {:all, 5}])
      assert span(state, root) == nil

      state = apply!(state, {:delete_segment, {root, 1}, :ttl})
      assert Metadata.get_segment(state, {root, 1}) == nil
      assert Enum.sort(Enum.map(Metadata.segments_of_range(state, root), & &1.start_offset)) == [0, 20, 30, 40, 50]
      assert span(state, root) == {10, 20}
      assert span(apply!(state, {:delete_segment, {root, 2}, :ttl}), root) == {10, 30}
      assert span(apply!(state, {:delete_segment, {root, 0}, :ttl}), root) == {0, 20}

      # one apart from it takes its place
      assert span(apply!(state, {:delete_segment, {root, 4}, :ttl}), root) == {40, 50}
    end

    test "is forgotten once records past the stretch go for another reason, not for one below it" do
      {state, root} = sealed([:none, {:all, 1}, :none])
      state = apply!(state, {:delete_segment, {root, 1}, :ttl})
      assert span(apply!(state, {:delete_segment, {root, 0}}), root) == {10, 20}

      state = apply!(state, {:delete_segment, {root, 2}})
      assert span(state, root) == nil
      refute Map.has_key?(state.ranges[root], :ttl_span)
    end

    test "is refused, with the state unchanged, for a segment that is active, unknown or not all expiring" do
      {state, root} = sealed([:none, :some])

      for {seq, reason} <- [{0, :not_all_expire}, {1, :not_all_expire}, {2, :segment_active}, {9, :no_such_segment}],
          do: assert({^state, {:error, ^reason}} = Metadata.apply(state, {:delete_segment, {root, seq}, :ttl}))
    end

    test "is refused for the segment an active range ends with, until another follows or the range retires" do
      {idle, root} = sealed([{:all, 1}, {:all, 1}], :idle)
      last = {:delete_segment, {root, 1}, :ttl}
      assert {^idle, {:error, :last_segment}} = Metadata.apply(idle, last)

      alone = apply!(idle, {:delete_segment, {root, 0}, :ttl})
      assert {^alone, {:error, :last_segment}} = Metadata.apply(alone, last)

      followed = apply!(alone, Metadata.register_command(root, {root, 2}, @set, 20, :record))
      assert span(apply!(followed, last), root) == {0, 20}

      {split, {:ok, _left, _right}} = Metadata.apply(alone, {:split_range, root})
      assert span(apply!(split, last), root) == {0, 20}
    end

    test "is refused under a legal hold, and while the topic is moving" do
      {state, root} = sealed([{:all, 1}])
      command = {:delete_segment, {root, 0}, :ttl}

      {held, :ok} = Metadata.apply(state, {:set_topic_hold, "events", %{reason: "case 1", actor: "ana"}}, 1)
      assert {^held, {:error, :legal_hold}} = Metadata.apply(held, command)

      moving = apply!(state, {:begin_migration, "events"})
      assert {^moving, {:error, :migrating}} = Metadata.apply(moving, command)
    end

    test "is refused below 21, and names its topic" do
      {state, root} = sealed([{:all, 1}])
      command = {:delete_segment, {root, 0}, :ttl}
      assert {^state, refusal} = MetadataMachine.apply(%{index: 1, machine_version: 20}, command, state)
      assert MachineVersion.refusal?(refusal)
      assert {_state, :ok} = MetadataMachine.apply(%{index: 1, machine_version: 21}, command, state)
      assert Metadata.routed_range_topics(command) == ["events"]
      assert Metadata.command_target_topic(command) == "events"
    end

    test "goes with the topic to another vnode, whose members must know it" do
      {state, root} = sealed([{:all, 1}])
      state = apply!(state, {:delete_segment, {root, 0}, :ttl})
      {_without, export} = Metadata.extract_topic(state, "events")
      assert export.export_format == 21
      {moved, :ok} = Metadata.apply(Metadata.new(), {:insert_topic, export})
      assert span(moved, root) == {0, 10}
    end
  end

  test "every seal shape names its segment and its topic" do
    {_state, segment} = active()
    seal = Metadata.seal_command(segment, 110, sizes(:none), 7)
    blocked = Metadata.seal_blocked_command(segment, :b, 110, 200, sizes(:none), 7)

    for command <- [seal, blocked, Metadata.without_expiry(seal), Metadata.without_expiry(blocked)] do
      assert Metadata.sealed_segment_id(command) == segment.id
      assert Metadata.routed_range_topics(command) == ["events"]
      assert Metadata.command_target_topic(command) == "events"
    end
  end

  test "a topic moves to another vnode with what its seals say" do
    {state, segment} = active()
    {state, :ok} = Metadata.apply(state, Metadata.seal_command(segment, 110, sizes({:all, 5}), 7))
    {_without, export} = Metadata.extract_topic(state, "events")
    assert export.export_format == 21

    assert {_empty, {:error, {:unsupported_export_format, 21, 20}}} =
             MetadataMachine.apply(%{index: 1, machine_version: 20}, {:insert_topic, export}, Metadata.new())

    assert {moved, :ok} = Metadata.apply(Metadata.new(), {:insert_topic, export})
    assert Metadata.expiry(Metadata.get_segment(moved, segment.id)) == {:all, 5}
  end
end
