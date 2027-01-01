defmodule Malachi.MetadataPropertyTest do
  @moduledoc """
  Model-based property tests for the metadata state machine: generate random sequences of
  operations, interpret them against the current state (always picking *valid* targets), and
  assert the structural invariants hold and that the machine is deterministic. This stands in
  for NorthGuard's deterministic-simulation testing of the control plane.
  """
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.Keyspace
  alias Malachi.Metadata
  alias Malachi.Test.KeyspaceHelper

  @keyspace_bits 4
  @topic_pool ["a", "b", "c"]

  property "structural invariants hold after any sequence of operations" do
    check all(ops <- StreamData.list_of(op(), max_length: 30), max_runs: 200) do
      state = run(ops)
      assert topics_cover_keyspace?(state), "active ranges must tile the keyspace per active topic"
      assert ranges_reference_topics?(state), "every range must belong to an existing topic"
      assert segments_reference_ranges?(state), "every segment must belong to an existing range"
      assert range_ids_well_formed?(state), "every range id must be {topic, seq} of its topic"
    end
  end

  # Only a registration reads the clock, and only the registration that created a segment: whatever else
  # happens to it afterwards (a seal, a refused second registration under the same id, a split around it),
  # the segment keeps the opening time it was registered at.
  property "every segment keeps the clock of the registration that created it" do
    check all(ops <- StreamData.list_of(op(), max_length: 30), max_runs: 200) do
      {state, opened} =
        Enum.reduce(ops, {Metadata.new(), %{}}, fn op, {state, opened} ->
          next = apply_op(state, op)
          {next, record_registration(opened, state, next, op)}
        end)

      for {id, segment} <- state.segments, do: assert(segment.opened_at == Map.fetch!(opened, id))
    end
  end

  # #198: a range's logical start only moves forward, a refused purge changes nothing, and on a range with
  # no active segment it never passes the sealed end the control plane knows.
  property "a range's logical start never moves backward, and never past a known sealed end" do
    check all(ops <- StreamData.list_of(op(), max_length: 40), max_runs: 200) do
      Enum.reduce(ops, Metadata.new(), fn op, state ->
        next = apply_op(state, op)

        for {id, range} <- next.ranges, previous = state.ranges[id], previous != nil do
          assert Metadata.logical_start(range) >= Metadata.logical_start(previous)
        end

        for {id, range} <- next.ranges,
            Metadata.logical_start(range) > Metadata.logical_start(state.ranges[id] || %{}) do
          assert within_known_end?(next, id, Metadata.logical_start(range))
        end

        next
      end)
    end
  end

  # #307: while a topic is held, no command removes its ranges or segments or moves its logical start, and
  # only a release (the one command that changes the hold) lifts that.
  property "no sequence of operations removes a held topic's data or moves its start" do
    check all(ops <- StreamData.list_of(op(), max_length: 40), max_runs: 300) do
      Enum.reduce(ops, Metadata.new(), fn op, state ->
        next = apply_op(state, op)

        for {topic, _meta} <- state.topics, Metadata.legal_hold(state, topic) != nil do
          assert Map.has_key?(next.topics, topic)

          for {id, %{topic: ^topic} = range} <- state.ranges do
            assert Map.has_key?(next.ranges, id)
            assert Metadata.logical_start(next.ranges[id]) == Metadata.logical_start(range)
          end

          for {id, segment} <- state.segments, elem(segment.range_id, 0) == topic do
            assert Map.has_key?(next.segments, id)
          end
        end

        next
      end)
    end
  end

  # A range id is what segments, their files, read positions and checkpoints are named by, so a topic created
  # under the name of a deleted one is another topic only while no range id is ever handed out twice.
  property "no range id is ever used twice, whatever is deleted and created again" do
    check all(ops <- StreamData.list_of(op(), max_length: 60), max_runs: 300) do
      Enum.reduce(ops, {Metadata.new(), MapSet.new()}, fn op, {state, seen} ->
        next = apply_op(state, op)
        born = MapSet.new(Map.keys(next.ranges) -- Map.keys(state.ranges))
        assert MapSet.disjoint?(born, seen), "#{inspect(op)} handed out #{inspect(born)} again"
        {next, MapSet.union(seen, born)}
      end)
    end
  end

  defp within_known_end?(state, range_id, start) do
    segments = Metadata.segments_of_range(state, range_id)
    sealed_ends = for %{length: length} = seg <- segments, is_integer(length), do: seg.start_offset + length

    Enum.any?(segments, &(&1.state == :active)) or sealed_ends == [] or start <= Enum.max(sealed_ends)
  end

  # The compare-and-set binding (machine version 17): from any state the operations reach, a binding that is
  # not the topic's current one is refused and changes nothing, and the current one does what the plain bind
  # does. The topic may have been retired and created again, which is what the root seq in the binding is for.
  property "a compare-and-set binding applies only against the topic's current binding" do
    check all(
            ops <- StreamData.list_of(op(), max_length: 30),
            topic <- StreamData.member_of(@topic_pool),
            name <- StreamData.member_of([nil, "p1", "p2"]),
            guessed <- binding_guess(),
            max_runs: 200
          ) do
      state = run(ops)
      current = Metadata.binding(state, topic)
      cas = {:bind_topic_policy, topic, name, guessed}

      cond do
        current == nil ->
          assert {^state, {:error, reply}} = Metadata.apply(state, cas)
          assert reply in [:no_such_topic, :migrating]

        guessed != current ->
          assert {^state, {:error, reply}} = Metadata.apply(state, cas)
          assert reply in [:binding_changed, :migrating]

        true ->
          assert Metadata.apply(state, cas) == Metadata.apply(state, {:bind_topic_policy, topic, name})
      end

      assert Metadata.apply(state, {:bind_topic_policy, topic, name, current || guessed}) ==
               if(current,
                 do: Metadata.apply(state, {:bind_topic_policy, topic, name}),
                 else: Metadata.apply(state, cas)
               )
    end
  end

  defp binding_guess do
    StreamData.fixed_map(%{
      root: StreamData.one_of([StreamData.constant(nil), StreamData.integer(0..6)]),
      policy: StreamData.member_of([nil, "p1", "p2"])
    })
  end

  # The delete an operator orders (machine version 20): from any state the operations reach, a root that is not the
  # topic's current one changes nothing, and the current one does what the delete by name does.
  property "a delete that names a root range applies only to the topic that has it" do
    check all(
            ops <- StreamData.list_of(op(), max_length: 30),
            topic <- StreamData.member_of(@topic_pool),
            guessed <- StreamData.integer(0..6),
            max_runs: 200
          ) do
      state = run(ops)
      by_name = Metadata.apply(state, {:retire_topic, topic})

      case state |> Metadata.ranges_of_topic(topic) |> Metadata.root_seq() do
        ^guessed ->
          assert Metadata.apply(state, {:retire_topic, topic, guessed}) == by_name

        current ->
          assert {^state, {:error, reply}} = Metadata.apply(state, {:retire_topic, topic, guessed})
          assert reply in if(current, do: [:topic_changed, :legal_hold], else: [:no_such_topic])
      end
    end
  end

  property "the machine is deterministic (same ops -> same state)" do
    check all(ops <- StreamData.list_of(op(), max_length: 30), max_runs: 100) do
      assert run(ops) == run(ops)
    end
  end

  # The reverse indexes (topic_ranges/range_segments) must stay exactly equal to what a scan of the
  # source-of-truth maps would produce: otherwise a future O(1) lookup over them would lie. Compares the
  # maintained index against one rebuilt from `ranges`/`segments`, which catches missing, extra, stale,
  # and lingering-empty entries at once. (V-idx-b then switches the readers to use the index.)
  property "the secondary indexes equal a scan-derived index after any sequence of operations" do
    check all(ops <- StreamData.list_of(op(), max_length: 40), max_runs: 200) do
      state = run(ops)

      expected_topic_ranges =
        state.ranges
        |> Enum.group_by(fn {_id, range} -> range.topic end, fn {id, _range} -> id end)
        |> Map.new(fn {topic, ids} -> {topic, MapSet.new(ids)} end)

      expected_range_segments =
        state.segments
        |> Enum.group_by(fn {_id, seg} -> seg.range_id end, fn {id, _seg} -> id end)
        |> Map.new(fn {range_id, ids} -> {range_id, MapSet.new(ids)} end)

      assert state.topic_ranges == expected_topic_ranges
      assert state.range_segments == expected_range_segments
    end
  end

  # --- op generator ---

  defp op do
    StreamData.one_of([
      StreamData.tuple({StreamData.constant(:create_topic), StreamData.member_of(@topic_pool)}),
      StreamData.tuple({StreamData.constant(:seal_topic), StreamData.member_of(@topic_pool)}),
      StreamData.tuple({StreamData.constant(:retire_topic), StreamData.member_of(@topic_pool)}),
      StreamData.tuple({StreamData.constant(:split), StreamData.positive_integer()}),
      StreamData.tuple({StreamData.constant(:merge), StreamData.positive_integer()}),
      StreamData.tuple(
        {StreamData.constant(:register), StreamData.positive_integer(), StreamData.positive_integer(), opened_at()}
      ),
      StreamData.tuple({StreamData.constant(:seal_seg), StreamData.positive_integer()}),
      StreamData.tuple({StreamData.constant(:delete_seg), StreamData.positive_integer()}),
      StreamData.tuple({StreamData.constant(:purge), StreamData.positive_integer(), StreamData.integer(0..3)}),
      StreamData.tuple({StreamData.constant(:hold), StreamData.member_of(@topic_pool), StreamData.boolean()})
    ])
  end

  # The clock a registration is applied at: a log entry's timestamp, or none at all (an apply with no clock).
  defp opened_at, do: StreamData.one_of([StreamData.constant(nil), StreamData.integer(0..2_000_000_000_000)])

  # --- interpreter (deterministic: targets chosen from current state) ---

  defp run(ops), do: Enum.reduce(ops, Metadata.new(), &apply_op(&2, &1))

  defp apply_op(state, {:create_topic, name}), do: command(state, {:create_topic, name, @keyspace_bits})
  defp apply_op(state, {:seal_topic, name}), do: command(state, {:seal_topic, name})
  defp apply_op(state, {:retire_topic, name}), do: command(state, {:retire_topic, name})

  defp apply_op(state, {:split, picker}) do
    case pick_active_range(state, picker) do
      nil -> state
      range_id -> command(state, {:split_range, range_id})
    end
  end

  defp apply_op(state, {:merge, picker}) do
    case pick_buddy_pair(state, picker) do
      nil -> state
      {a, b} -> command(state, {:merge_ranges, a, b})
    end
  end

  defp apply_op(state, {:register, picker, seg_seed, at_ms}) do
    case pick_active_range(state, picker) do
      nil -> state
      range_id -> state |> Metadata.apply({:register_segment, range_id, {:seg, seg_seed}, [:b1], 0}, at_ms) |> elem(0)
    end
  end

  defp apply_op(state, {:seal_seg, picker}) do
    case pick_segment(state, picker, :active) do
      nil -> state
      id -> command(state, {:seal_segment, id, 1, 100, 1_700_000_000_000})
    end
  end

  defp apply_op(state, {:delete_seg, picker}) do
    case pick_segment(state, picker, :sealed) do
      nil -> state
      id -> command(state, {:delete_segment, id})
    end
  end

  # A purge of any range, sealed ones included, to an offset that may be behind, at or past what it holds.
  defp apply_op(state, {:purge, picker, offset}) do
    case pick_any_range(state, picker) do
      nil -> state
      {topic, _seq} = range_id -> command(state, {:set_range_starts, topic, %{range_id => offset}})
    end
  end

  # Places (`true`) or releases (`false`) a hold; either may be refused (already held, not held, no topic).
  defp apply_op(state, {:hold, topic, true}),
    do: state |> Metadata.apply({:set_topic_hold, topic, %{reason: "r", actor: "a"}}, 1) |> elem(0)

  defp apply_op(state, {:hold, topic, false}), do: state |> Metadata.apply({:set_topic_hold, topic, nil}, 1) |> elem(0)

  defp command(state, command), do: state |> Metadata.apply(command) |> elem(0)

  defp pick_any_range(state, picker) do
    case state.ranges |> Map.keys() |> Enum.sort() do
      [] -> nil
      ids -> Enum.at(ids, rem(picker, length(ids)))
    end
  end

  # The clock a registration stamped, recorded when the op created a segment that did not exist before.
  defp record_registration(opened, before, next, {:register, _picker, _seed, at_ms}) do
    case Map.keys(next.segments) -- Map.keys(before.segments) do
      [id] -> Map.put(opened, id, at_ms)
      [] -> opened
    end
  end

  defp record_registration(opened, _before, _next, _op), do: opened

  defp pick_segment(state, picker, seg_state) do
    case for {id, s} <- state.segments, s.state == seg_state, do: id do
      [] -> nil
      ids -> Enum.at(Enum.sort(ids), rem(picker, length(ids)))
    end
  end

  defp pick_active_range(state, picker) do
    case active_range_ids(state) do
      [] -> nil
      ids -> Enum.at(ids, rem(picker, length(ids)))
    end
  end

  defp pick_buddy_pair(state, picker) do
    active = state.ranges |> Map.values() |> Enum.filter(&(&1.state == :active)) |> Enum.sort_by(& &1.id)

    pairs =
      for a <- active, b <- active, a.id < b.id, buddies?(a, b), do: {a.id, b.id}

    case pairs do
      [] -> nil
      _ -> Enum.at(pairs, rem(picker, length(pairs)))
    end
  end

  defp buddies?(a, b) do
    a.topic == b.topic and a.keyspace_size == b.keyspace_size and
      Keyspace.buddies?(a.key_start, a.key_end, b.key_start, b.key_end)
  end

  defp active_range_ids(state) do
    for {id, range} <- state.ranges, range.state == :active, do: id
  end

  # --- invariants ---

  defp topics_cover_keyspace?(state) do
    Enum.all?(state.topics, fn {name, topic} ->
      topic.state == :sealed or
        state
        |> Metadata.active_ranges_of_topic(name)
        |> Enum.sort_by(& &1.key_start)
        |> KeyspaceHelper.tiles?(0, topic.keyspace_size)
    end)
  end

  defp ranges_reference_topics?(state) do
    Enum.all?(state.ranges, fn {_id, range} -> Map.has_key?(state.topics, range.topic) end)
  end

  defp segments_reference_ranges?(state) do
    Enum.all?(state.segments, fn {_id, segment} -> Map.has_key?(state.ranges, segment.range_id) end)
  end

  defp range_ids_well_formed?(state) do
    Enum.all?(state.ranges, fn {{topic, seq}, range} ->
      range.topic == topic and is_integer(seq) and seq >= 0
    end)
  end
end
