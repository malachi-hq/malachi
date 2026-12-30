defmodule Malachi.MetadataTest do
  use ExUnit.Case, async: true

  alias Malachi.Cluster.MachineVersion
  alias Malachi.Metadata

  defp apply!(state, command) do
    {state, reply} = Metadata.apply(state, command)
    {state, reply}
  end

  defp create_topic(state \\ Metadata.new(), name \\ "events", bits \\ 4) do
    {state, {:ok, root_id}} = Metadata.apply(state, {:create_topic, name, bits})
    {state, root_id}
  end

  describe "create_topic" do
    test "creates the topic and a root range covering the keyspace" do
      {state, root_id} = create_topic()

      assert %{name: "events", keyspace_size: 16, state: :active} = Metadata.get_topic(state, "events")
      root = Metadata.get_range(state, root_id)
      assert {root.key_start, root.key_end} == {0, 16}
      assert root.state == :active
      assert root.parents == []
      assert root.topic == "events"
    end

    test "rejects a duplicate topic" do
      {state, _root_id} = create_topic()
      assert {_state, {:error, :already_exists}} = Metadata.apply(state, {:create_topic, "events", 4})
    end

    test "rejects invalid keyspace bits without raising" do
      assert {_state, {:error, :invalid_keyspace_bits}} =
               Metadata.apply(Metadata.new(), {:create_topic, "t", 33})
    end

    test "rejects unsafe/invalid topic names (path-traversal hardening)" do
      for bad <- ["../evil", "a/b", "..", ".", "", "with space", "tab\t"] do
        assert {_state, {:error, :invalid_topic_name}} =
                 Metadata.apply(Metadata.new(), {:create_topic, bad, 4})
      end

      # safe names are accepted
      for good <- ["events", "page_view.v2", "orders-2024"] do
        assert {_state, {:ok, _root}} = Metadata.apply(Metadata.new(), {:create_topic, good, 4})
      end
    end
  end

  describe "split_range" do
    test "refuses to retire a range that still has a write head" do
      # The obligation the data-plane fence carries, made binding where it is authoritative. A caller
      # reads which head to fence from a metadata cache, so a stale or raced view makes it fence nothing
      # and split anyway. That is not a bounded window: the split seals the RANGE and not its segments,
      # and nothing ever closes an active segment on a sealed range (failover only seals segments whose
      # primary is dead, retention and healing only touch sealed ones), so every frontend caching it
      # keeps appending to a range that is already history and a child reads those records ahead of its
      # own (issue #41). Refusing turns that into an error the operator retries.
      {state, root_id} = create_topic()
      {state, :ok} = apply!(state, {:register_segment, root_id, "seg1", [:b1], 0})

      assert {^state, {:error, :active_segment_exists}} = Metadata.apply(state, {:split_range, root_id})

      # Sealing the head is what makes room to retire the range, which is what the fence does first.
      {state, :ok} = apply!(state, {:seal_segment, "seg1", 3, 300, 1_700_000_000_000})
      assert {_state, {:ok, _left, _right}} = Metadata.apply(state, {:split_range, root_id})
    end

    test "refuses a merge while EITHER parent still has a write head" do
      # A merged child reads BOTH parents ahead of itself, so an append to either one after the merge
      # inverts the child's order just as a split's parent does.
      {state, root_id} = create_topic()
      {state, {:ok, left_id, right_id}} = apply!(state, {:split_range, root_id})
      {state, :ok} = apply!(state, {:register_segment, left_id, "left1", [:b1], 0})

      assert {^state, {:error, :active_segment_exists}} =
               Metadata.apply(state, {:merge_ranges, left_id, right_id})

      # And the same when it is the OTHER parent that is open, so neither is checked by accident.
      {state, :ok} = apply!(state, {:seal_segment, "left1", 2, 200, 1_700_000_000_000})
      {state, :ok} = apply!(state, {:register_segment, right_id, "right1", [:b1], 0})

      assert {^state, {:error, :active_segment_exists}} =
               Metadata.apply(state, {:merge_ranges, left_id, right_id})

      {state, :ok} = apply!(state, {:seal_segment, "right1", 2, 200, 1_700_000_000_000})
      assert {_state, {:ok, _child}} = Metadata.apply(state, {:merge_ranges, left_id, right_id})
    end

    test "seals the parent and creates two buddy children" do
      {state, root_id} = create_topic()
      {state, {:ok, left_id, right_id}} = apply!(state, {:split_range, root_id})

      assert Metadata.get_range(state, root_id).state == :sealed
      left = Metadata.get_range(state, left_id)
      right = Metadata.get_range(state, right_id)
      assert {left.key_start, left.key_end} == {0, 8}
      assert {right.key_start, right.key_end} == {8, 16}
      assert left.parents == [root_id]
      assert left.state == :active and right.state == :active

      active = Metadata.active_ranges_of_topic(state, "events")
      assert Enum.sort(Enum.map(active, & &1.id)) == Enum.sort([left_id, right_id])
    end

    test "errors on unknown, sealed, or unsplittable ranges" do
      {state, root_id} = create_topic()
      assert {^state, {:error, :no_such_range}} = Metadata.apply(state, {:split_range, 999})

      {state, {:ok, left_id, _right_id}} = apply!(state, {:split_range, root_id})
      assert {_state, {:error, :sealed}} = Metadata.apply(state, {:split_range, root_id})

      # split down to a size-1 range, then it can't split further: [0,8)->[0,4)->[0,2)->[0,1)
      {state, {:ok, quarter, _}} = apply!(state, {:split_range, left_id})
      {state, {:ok, eighth, _}} = apply!(state, {:split_range, quarter})
      {state, {:ok, unit, _}} = apply!(state, {:split_range, eighth})
      assert {_state, {:error, :cannot_split}} = Metadata.apply(state, {:split_range, unit})
    end
  end

  describe "merge_ranges" do
    test "merges buddies into a child covering their union" do
      {state, root_id} = create_topic()
      {state, {:ok, left_id, right_id}} = apply!(state, {:split_range, root_id})
      {state, {:ok, child_id}} = apply!(state, {:merge_ranges, left_id, right_id})

      child = Metadata.get_range(state, child_id)
      assert {child.key_start, child.key_end} == {0, 16}
      assert left_id in child.parents and right_id in child.parents
      assert Metadata.get_range(state, left_id).state == :sealed
      assert Metadata.get_range(state, right_id).state == :sealed
    end

    test "rejects non-buddies and unknown ranges" do
      {state, root_id} = create_topic()
      {state, {:ok, left_id, right_id}} = apply!(state, {:split_range, root_id})
      {state, {:ok, ll, _lr}} = apply!(state, {:split_range, left_id})

      assert {_state, {:error, :not_buddies}} = Metadata.apply(state, {:merge_ranges, ll, right_id})
      # right_id is still active, so the unknown second range is what fails
      assert {_state, {:error, :no_such_range}} = Metadata.apply(state, {:merge_ranges, right_id, 999})
    end
  end

  describe "seal_topic / delete_topic" do
    test "seal_topic seals the topic and all its ranges" do
      {state, root_id} = create_topic()
      {state, {:ok, left_id, right_id}} = apply!(state, {:split_range, root_id})
      {state, :ok} = apply!(state, {:seal_topic, "events"})

      assert Metadata.get_topic(state, "events").state == :sealed
      assert Metadata.get_range(state, left_id).state == :sealed
      assert Metadata.get_range(state, right_id).state == :sealed
    end

    test "delete_topic removes the topic, its ranges and their segments" do
      {state, root_id} = create_topic()
      {state, :ok} = apply!(state, {:register_segment, root_id, "seg1", [:b1, :b2], 0})
      {state, :ok} = apply!(state, {:delete_topic, "events"})

      assert Metadata.get_topic(state, "events") == nil
      assert Metadata.get_range(state, root_id) == nil
      assert Metadata.get_segment(state, "seg1") == nil
    end

    test "errors on unknown topics" do
      assert {_state, {:error, :no_such_topic}} = Metadata.apply(Metadata.new(), {:seal_topic, "nope"})
      assert {_state, {:error, :no_such_topic}} = Metadata.apply(Metadata.new(), {:delete_topic, "nope"})
    end
  end

  describe "a topic created under the name of a deleted one" do
    # "events" split once, with a segment, and a group opened twice that committed at its second epoch.
    defp used_topic do
      {state, root} = create_topic()
      {state, :ok} = apply!(state, {:register_segment, root, {root, 0}, [:b1], 0})
      {state, :ok} = apply!(state, {:seal_segment, {root, 0}, 5, 50, 1})
      {state, {:ok, left, _right}} = apply!(state, {:split_range, root})
      {state, {:ok, 1}} = apply!(state, {:open_group, "g", "events"})
      {state, {:ok, 2}} = apply!(state, {:open_group, "g", "events"})
      commit = {:commit_offset, "g", "events", %{left => {1, 7}}, Bitwise.bsl(2, 32) + 3}
      {state, :ok} = apply!(state, commit)
      %{state: state, root: root, left: left, commit: commit}
    end

    test "has none of the deleted topic's range ids, positions or fences" do
      %{state: state} = used_topic()
      old_ranges = Map.keys(state.ranges)
      {state, :ok} = apply!(state, {:retire_topic, "events"})

      assert {state.topics, state.ranges, state.segments} == {%{}, %{}, %{}}
      assert {state.topic_ranges, state.range_segments} == {%{}, %{}}
      refute Metadata.group_known?(state, "g", "events")

      {state, root} = create_topic(state)
      assert root == {"events", 3}
      refute root in old_ranges
      assert Metadata.committed_offsets(state, "g", "events") == %{}
      refute Metadata.group_known?(state, "g", "events")
      assert Metadata.group_active_at(state, "g", "events") == nil

      {_state, {:ok, left, right}} = apply!(state, {:split_range, root})
      assert {left, right} == {{"events", 4}, {"events", 5}}
    end

    test "refuses a commit a coordinator of the deleted topic still sends, before and after it opens again" do
      %{state: state, commit: commit} = used_topic()
      {state, :ok} = apply!(state, {:retire_topic, "events"})
      assert {^state, {:error, :stale_epoch}} = Metadata.apply(state, commit)

      {state, root} = create_topic(state)
      assert {^state, {:error, :stale_epoch}} = Metadata.apply(state, commit)

      {state, {:ok, epoch}} = apply!(state, {:open_group, "g", "events"})
      assert epoch > 2
      assert {^state, {:error, :stale_epoch}} = Metadata.apply(state, commit)

      fresh = {:commit_offset, "g", "events", %{root => {0, 1}}, Bitwise.bsl(epoch, 32) + 1}
      assert {state, :ok} = apply!(state, fresh)
      assert Metadata.committed_offsets(state, "g", "events") == %{root => {0, 1}}
    end

    test "a position of the deleted topic committed while the name is free is not kept for the next one" do
      %{state: state, left: left} = used_topic()
      {state, :ok} = apply!(state, {:retire_topic, "events"})
      {state, {:ok, epoch}} = apply!(state, {:open_group, "g", "events"})
      late = {:commit_offset, "g", "events", %{left => {1, 9}}, Bitwise.bsl(epoch, 32) + 1}

      {state, :ok} = apply!(state, late)
      assert Metadata.committed_offsets(state, "g", "events") == %{}

      # a range no topic had yet may still be the next one's, as before any topic was deleted
      next = {"events", state.range_seq_floor}
      ahead = {:commit_offset, "g", "events", %{next => {0, 1}, "odd" => 1}, Bitwise.bsl(epoch, 32) + 1}
      {state, :ok} = apply!(state, ahead)
      assert Metadata.committed_offsets(state, "g", "events") == %{next => {0, 1}, "odd" => 1}
    end

    test "deleting one topic leaves the others and their groups alone" do
      %{state: state} = used_topic()
      {state, other} = create_topic(state, "logs")
      {state, {:ok, 1}} = apply!(state, {:open_group, "g", "logs"})
      commit = {:commit_offset, "g", "logs", %{other => {0, 4}}, Bitwise.bsl(1, 32) + 1}
      {state, :ok} = apply!(state, commit)
      {state, :ok} = apply!(state, {:retire_topic, "events"})

      assert Metadata.committed_offsets(state, "g", "logs") == %{other => {0, 4}}
      assert Metadata.group_fence(state, "g", "logs").epoch == 1
      assert {_state, :ok} = Metadata.apply(state, commit)
      assert {_state, {:ok, {"logs", 1}, {"logs", 2}}} = Metadata.apply(state, {:split_range, other})
    end

    test "the floors only rise, whichever topic is deleted last" do
      %{state: state} = used_topic()
      {state, _root} = create_topic(state, "logs")
      {state, :ok} = apply!(state, {:retire_topic, "events"})
      {state, :ok} = apply!(state, {:retire_topic, "logs"})
      assert {state.range_seq_floor, state.group_epoch_floor} == {3, 3}

      assert {^state, :ok} = Metadata.apply(state, {:raise_floors, 1, 1})
      assert {%{range_seq_floor: 8, group_epoch_floor: 3}, :ok} = Metadata.apply(state, {:raise_floors, 8, 0})

      assert Metadata.apply(Metadata.new(), Metadata.floors_command(state)) ==
               {%{Metadata.new() | range_seq_floor: 3, group_epoch_floor: 3}, :ok}
    end

    test "floors that are no counts, and a topic that does not exist, are refused and change nothing" do
      state = Metadata.new()

      for command <- [{:raise_floors, -1, 0}, {:raise_floors, 0, nil}, {:raise_floors, 1.0, 0}],
          do: assert({^state, {:error, :unknown_command}} = Metadata.apply(state, command))

      assert {^state, {:error, :no_such_topic}} = Metadata.apply(state, {:retire_topic, "nope"})
    end

    test "a held topic and one a split is moving are not deleted" do
      {state, _root} = create_topic()
      {held, :ok} = Metadata.apply(state, {:set_topic_hold, "events", %{reason: "r", actor: "a"}}, 1)
      assert {^held, {:error, :legal_hold}} = Metadata.apply(held, {:retire_topic, "events"})

      {moving, :ok} = apply!(state, {:begin_migration, "events"})
      assert {^moving, {:error, :migrating}} = Metadata.apply(moving, {:retire_topic, "events"})
    end

    test "a delete that names the root range takes that topic and no other of the name" do
      %{state: state, root: {"events", root}} = used_topic()
      command = {:retire_topic, "events", root}
      assert Metadata.apply(state, command) == Metadata.apply(state, {:retire_topic, "events"})
      assert {^state, {:error, :topic_changed}} = Metadata.apply(state, {:retire_topic, "events", root + 1})

      {deleted, :ok} = apply!(state, command)
      assert {^deleted, {:error, :no_such_topic}} = Metadata.apply(deleted, command)

      {recreated, _root} = create_topic(deleted)
      assert {^recreated, {:error, :topic_changed}} = Metadata.apply(recreated, command)
    end

    test "a delete that names the root range is refused on a held topic and on one a split is moving" do
      {state, {"events", root}} = create_topic()
      {held, :ok} = Metadata.apply(state, {:set_topic_hold, "events", %{reason: "r", actor: "a"}}, 1)
      {moving, :ok} = apply!(state, {:begin_migration, "events"})

      for seq <- [root, root + 1] do
        assert {^held, {:error, :legal_hold}} = Metadata.apply(held, {:retire_topic, "events", seq})
        assert {^moving, {:error, :migrating}} = Metadata.apply(moving, {:retire_topic, "events", seq})
      end
    end

    test "it is introduced at machine version 20 and routed by its topic" do
      assert Metadata.command_versions()[{:retire_topic, 3}] == 20
      assert Metadata.command_target_topic({:retire_topic, "events", 0}) == "events"
    end

    test "a cache follows a delete by losing that topic or the one before it, never one created since" do
      %{state: state, root: {"events", root}} = used_topic()
      {deleted, :ok} = apply!(state, {:retire_topic, "events"})
      {held, :ok} = Metadata.apply(state, {:set_topic_hold, "events", %{reason: "r", actor: "a"}}, 1)

      assert Metadata.follow_retire(state, "events", root) == deleted
      assert Metadata.follow_retire(state, "events", root + 9) == deleted
      assert Metadata.follow_retire(held, "events", root).topics == %{}
      assert Metadata.follow_retire(deleted, "events", root) == deleted

      {recreated, _root} = create_topic(deleted)
      assert Metadata.follow_retire(recreated, "events", root) == recreated
    end

    test "the commands are introduced at machine version 14, and the older delete replays as it did" do
      versions = Metadata.command_versions()
      assert {versions[{:retire_topic, 2}], versions[{:raise_floors, 3}]} == {14, 14}
      assert Metadata.command_target_topic({:retire_topic, "events"}) == "events"
      assert Metadata.command_target_topic({:raise_floors, 1, 1}) == nil

      # what every replica of a log from before version 14 holds: the groups stay, and the ids start again
      %{state: state, left: left} = used_topic()
      {state, :ok} = apply!(state, {:delete_topic, "events"})
      assert Metadata.committed_offsets(state, "g", "events") == %{left => {1, 7}}
      assert {state, {"events", 0}} = create_topic(state)
      assert {state.range_seq_floor, state.group_epoch_floor} == {0, 0}

      older = Map.drop(Metadata.new(), [:range_seq_floor, :group_epoch_floor])
      assert Metadata.normalize(older) == Metadata.new()
    end
  end

  describe "segments" do
    test "register, seal, and reassign a segment" do
      {state, root_id} = create_topic()
      {state, :ok} = apply!(state, {:register_segment, root_id, "seg1", [:b1, :b2, :b3], 0})

      segment = Metadata.get_segment(state, "seg1")
      assert segment.state == :active
      assert segment.replica_set == [:b1, :b2, :b3]
      assert segment.length == nil
      assert Metadata.segments_of_range(state, root_id) |> length() == 1

      {state, :ok} = apply!(state, {:seal_segment, "seg1", 1024, 2048, 1_700_000_000_000})

      assert %{state: :sealed, length: 1024, byte_size: 2048, sealed_at: 1_700_000_000_000} =
               Metadata.get_segment(state, "seg1")

      {state, :ok} = apply!(state, {:set_segment_replicas, "seg1", [:b1, :b4]})
      assert Metadata.get_segment(state, "seg1").replica_set == [:b1, :b4]
    end

    test "a registered segment opens at the clock the apply was given" do
      {state, root_id} = create_topic()
      {state, :ok} = Metadata.apply(state, {:register_segment, root_id, "seg1", [:b1], 0}, 1_700_000_000_000)

      assert %{state: :active, opened_at: 1_700_000_000_000, sealed_at: nil} = Metadata.get_segment(state, "seg1")
    end

    test "an apply with no clock leaves opened_at unset, which the age roll reads as due" do
      {state, root_id} = create_topic()
      {state, :ok} = apply!(state, {:register_segment, root_id, "seg1", [:b1], 0})

      assert %{opened_at: nil} = Metadata.get_segment(state, "seg1")
    end

    test "only a registration reads the clock: a seal keeps the segment's opening time" do
      {state, root_id} = create_topic()
      {state, :ok} = Metadata.apply(state, {:register_segment, root_id, "seg1", [:b1], 0}, 1_000)
      {state, :ok} = Metadata.apply(state, {:seal_segment, "seg1", 10, 100, 5_000}, 9_999)

      assert %{opened_at: 1_000, sealed_at: 5_000} = Metadata.get_segment(state, "seg1")
    end

    test "a refused registration stamps nothing" do
      {state, root_id} = create_topic()
      {state, :ok} = Metadata.apply(state, {:register_segment, root_id, "seg1", [:b1], 0}, 1_000)

      assert {^state, {:error, :active_segment_exists}} =
               Metadata.apply(state, {:register_segment, root_id, "seg2", [:b1], 0}, 2_000)
    end

    test "a registration on a topic being migrated is fenced before the clock is read" do
      {state, root_id} = create_topic()
      {state, :ok} = apply!(state, {:begin_migration, "events"})

      assert {^state, {:error, :migrating}} =
               Metadata.apply(state, {:register_segment, root_id, "seg1", [:b1], 0}, 1_000)
    end

    test "a segment cannot start below where the range already ends" do
      # Two segments handing out the same offsets is how one acknowledged record quietly replaces
      # another. The start offset comes from the caller's own view, which can lag behind a seal applied
      # elsewhere (a failover on another node), so the control plane refuses it rather than trusting it.
      {state, root_id} = create_topic()
      {state, :ok} = apply!(state, {:register_segment, root_id, "seg1", [:b1], 0})
      {state, :ok} = apply!(state, {:seal_segment, "seg1", 5, 500, 1_700_000_000_000})

      assert {_state, {:error, :segment_overlap}} =
               Metadata.apply(state, {:register_segment, root_id, "seg2", [:b1], 0})

      assert {_state, {:error, :segment_overlap}} =
               Metadata.apply(state, {:register_segment, root_id, "seg2", [:b1], 4})

      # Continuing exactly where the sealed segment ended is the correct roll.
      {state, :ok} = apply!(state, {:register_segment, root_id, "seg2", [:b1], 5})
      assert Metadata.get_segment(state, "seg2").start_offset == 5
    end

    test "a segment cannot start above where the range ends either, because a gap wedges consumers" do
      # The same defect wearing the other sign, and the more damaging one. A read for an offset in the
      # gap resolves to the segment BEFORE it, since locate_segment takes the greatest start at or
      # below the offset, and that segment answers :eof. The consume cursor then stops there instead
      # of advancing, so every consumer of the range is stuck before the later segment forever. A
      # range's segments have to tile its offsets exactly.
      {state, root_id} = create_topic()
      {state, :ok} = apply!(state, {:register_segment, root_id, "seg1", [:b1], 0})
      {state, :ok} = apply!(state, {:seal_segment, "seg1", 5, 500, 1_700_000_000_000})

      for offset <- [6, 10, 1_000] do
        assert {_state, {:error, :segment_overlap}} =
                 Metadata.apply(state, {:register_segment, root_id, "seg2", [:b1], offset})
      end
    end

    test "a range with nothing left to be contiguous with imposes no offset" do
      # Retention drops sealed segments, and it can drop all of them. The frontend still counts from
      # where it left off, so demanding that the next segment restart at zero would break the range's
      # next produce for good. With nothing to tile against, any start is accepted.
      {state, root_id} = create_topic()
      {state, :ok} = apply!(state, {:register_segment, root_id, "seg1", [:b1], 0})
      {state, :ok} = apply!(state, {:seal_segment, "seg1", 200, 4096, 1_700_000_000_000})
      {state, :ok} = apply!(state, {:delete_segment, "seg1"})

      {state, :ok} = apply!(state, {:register_segment, root_id, "seg2", [:b1], 200})
      assert Metadata.get_segment(state, "seg2").start_offset == 200
    end

    test "an active segment blocks ANY further registration, at, below or above its start" do
      # A range has one write head. An active segment's end is exactly what the metadata does not
      # know, so an offset bound cannot police this: a rival registering at or above the active
      # start looks clean while claiming offsets the active segment is handing out right now. Two
      # frontends arrive here with different seq counters, so the duplicate-id check does not fire
      # either. Refusing outright is what keeps a range from growing a second write head.
      {state, root_id} = create_topic()
      {state, :ok} = apply!(state, {:register_segment, root_id, "seg1", [:b1], 10})

      for offset <- [9, 10, 11, 1_000] do
        assert {_state, {:error, :active_segment_exists}} =
                 Metadata.apply(state, {:register_segment, root_id, "seg2", [:b1], offset})
      end

      # Sealing the write head is what makes room for the next one, which is what the roll does.
      {state, :ok} = apply!(state, {:seal_segment, "seg1", 5, 500, 1_700_000_000_000})
      {state, :ok} = apply!(state, {:register_segment, root_id, "seg2", [:b1], 15})
      assert Metadata.get_segment(state, "seg2").start_offset == 15
    end

    test "errors registering a duplicate segment or on a sealed/unknown range" do
      {state, root_id} = create_topic()
      {state, :ok} = apply!(state, {:register_segment, root_id, "seg1", [:b1], 0})

      assert {_state, {:error, :segment_exists}} =
               Metadata.apply(state, {:register_segment, root_id, "seg1", [:b1], 0})

      assert {_state, {:error, :no_such_range}} =
               Metadata.apply(state, {:register_segment, 999, "seg2", [:b1], 0})

      # Sealed first: a split seals the parent's segment in the real path, and leaving it active here
      # would have the registration below fail on the write-head guard instead of on the sealed range.
      {state, :ok} = apply!(state, {:seal_segment, "seg1", 1, 0, 0})
      {state, {:ok, _l, _r}} = apply!(state, {:split_range, root_id})

      assert {_state, {:error, :sealed}} =
               Metadata.apply(state, {:register_segment, root_id, "seg3", [:b1], 0})
    end

    test "re-sealing at the same length is an idempotent no-op" do
      # The fence answers the same numbers every time, so a caller whose command timed out re-issues it.
      # Nothing may be rewritten: retention expires by `sealed_at`, and moving that clock on a retry
      # would quietly extend a segment's life every time a command was retried.
      {state, root_id} = create_topic()
      {state, :ok} = apply!(state, {:register_segment, root_id, "seg1", [:b1], 0})
      {state, :ok} = apply!(state, {:seal_segment, "seg1", 5, 500, 1_700_000_000_000})

      sealed = Metadata.get_segment(state, "seg1")
      {state, :ok} = apply!(state, {:seal_segment, "seg1", 5, 999, 1_800_000_000_000})

      assert Metadata.get_segment(state, "seg1") == sealed
    end

    test "re-sealing at a different length is refused and reports the existing one" do
      # Two authorities decided different edges for one segment (a roll fence racing a failover seal).
      # Overwriting would move the sealed edge after a successor may already have registered at the old
      # one, breaking the tiling rule; a SHRUNK length is worse still, because the read budget caps at
      # the sealed edge and would hide acknowledged records. The existing length travels back so the
      # loser converges on the winner instead of wedging its range.
      {state, root_id} = create_topic()
      {state, :ok} = apply!(state, {:register_segment, root_id, "seg1", [:b1], 0})
      {state, :ok} = apply!(state, {:seal_segment, "seg1", 5, 500, 1_700_000_000_000})

      sealed = Metadata.get_segment(state, "seg1")

      assert {state, {:error, {:already_sealed, 5}}} =
               Metadata.apply(state, {:seal_segment, "seg1", 9, 900, 1_800_000_000_000})

      assert {_state, {:error, {:already_sealed, 5}}} =
               Metadata.apply(state, {:seal_segment, "seg1", 2, 200, 1_800_000_000_000})

      assert Metadata.get_segment(state, "seg1") == sealed
    end

    test "a successor registers exactly at the sealed end, and nowhere else" do
      {state, root_id} = create_topic()
      {state, :ok} = apply!(state, {:register_segment, root_id, "seg1", [:b1], 0})
      {state, :ok} = apply!(state, {:seal_segment, "seg1", 5, 500, 0})

      assert {_state, {:error, :segment_overlap}} =
               Metadata.apply(state, {:register_segment, root_id, "seg2", [:b1], 4})

      assert {_state, {:error, :segment_overlap}} =
               Metadata.apply(state, {:register_segment, root_id, "seg2", [:b1], 6})

      assert {_state, :ok} = Metadata.apply(state, {:register_segment, root_id, "seg2", [:b1], 5})
    end

    test "seal_command/4 derives the length from the segment's own start offset" do
      # One constructor for both seal paths, so the subtraction cannot drift between the produce roll
      # and failover.
      segment = %{id: "seg1", start_offset: 40}

      assert Metadata.seal_command(segment, 47, 1024, 900) == {:seal_segment, "seg1", 7, 1024, 900}
      assert Metadata.seal_command(segment, 40, 0, 900) == {:seal_segment, "seg1", 0, 0, 900}
    end

    test "errors sealing/reassigning an unknown segment" do
      {state, _root_id} = create_topic()
      assert {_state, {:error, :no_such_segment}} = Metadata.apply(state, {:seal_segment, "nope", 1, 0, 0})

      assert {_state, {:error, :no_such_segment}} =
               Metadata.apply(state, {:set_segment_replicas, "nope", [:b1]})
    end

    test "the compare-and-swap form reassigns the set only while it is still the expected one" do
      {state, root_id} = create_topic()
      {state, :ok} = apply!(state, {:register_segment, root_id, "seg1", [:b1, :b2, :b3], 0})

      assert {state, :ok} = apply!(state, {:set_segment_replicas, "seg1", [:b1, :b2], [:b1, :b2, :b3]})
      assert Metadata.get_segment(state, "seg1").replica_set == [:b1, :b2]

      # Another writer moved the set first: the stale write is refused and the set stays where it was.
      assert {state, {:error, :replica_set_changed}} =
               apply!(state, {:set_segment_replicas, "seg1", [:b3, :b1], [:b1, :b2, :b3]})

      assert Metadata.get_segment(state, "seg1").replica_set == [:b1, :b2]
    end
  end

  describe "delete_segment (retention)" do
    test "deletes a sealed segment from the control plane" do
      {state, root_id} = create_topic()
      {state, :ok} = apply!(state, {:register_segment, root_id, "seg1", [:b1], 0})
      {state, :ok} = apply!(state, {:seal_segment, "seg1", 10, 0, 0})

      {state, :ok} = apply!(state, {:delete_segment, "seg1"})
      assert Metadata.get_segment(state, "seg1") == nil
      assert Metadata.segments_of_range(state, root_id) == []
    end

    test "refuses to delete the active segment (still being written)" do
      {state, root_id} = create_topic()
      {state, :ok} = apply!(state, {:register_segment, root_id, "seg1", [:b1], 0})

      assert {^state, {:error, :segment_active}} = Metadata.apply(state, {:delete_segment, "seg1"})
      assert Metadata.get_segment(state, "seg1").state == :active
    end

    test "errors deleting an unknown segment" do
      {state, _root_id} = create_topic()
      assert {^state, {:error, :no_such_segment}} = Metadata.apply(state, {:delete_segment, "nope"})
    end
  end

  describe "bind_topic_policy (the binding an operator emits, machine version 4)" do
    test "binds a policy NAME to a topic, and nil detaches" do
      {state, _root} = create_topic()

      {state, :ok} = apply!(state, {:bind_topic_policy, "events", "durable"})
      assert Metadata.topic_policy_name(state, "events") == "durable"

      {state, :ok} = apply!(state, {:bind_topic_policy, "events", nil})
      assert Metadata.topic_policy_name(state, "events") == nil
    end

    test "refuses an unknown topic or a name that cannot name a policy, leaving the state alone" do
      {state, _root} = create_topic()
      assert {^state, {:error, :no_such_topic}} = Metadata.apply(state, {:bind_topic_policy, "nope", "durable"})
      assert {^state, {:error, :invalid_policy}} = Metadata.apply(state, {:bind_topic_policy, "events", ""})
      assert {^state, {:error, :invalid_policy}} = Metadata.apply(state, {:bind_topic_policy, "events", :durable})
    end

    test "routes by its topic and is fenced while that topic migrates" do
      assert Metadata.command_target_topic({:bind_topic_policy, "events", "durable"}) == "events"
      assert Metadata.routed_range_topics({:bind_topic_policy, "events", "durable"}) == []

      {state, _root} = create_topic()
      {state, :ok} = apply!(state, {:begin_migration, "events"})
      assert {^state, {:error, :migrating}} = Metadata.apply(state, {:bind_topic_policy, "events", "durable"})
    end

    test "binding/2 is the topic's root seq and policy name, nil for a topic that does not exist" do
      {state, {"events", root_seq}} = create_topic()
      assert Metadata.binding(state, "events") == %{root: root_seq, policy: nil}

      {state, :ok} = apply!(state, {:bind_topic_policy, "events", "durable"})
      assert Metadata.binding(state, "events") == %{root: root_seq, policy: "durable"}
      assert Metadata.binding(state, "nope") == nil

      # what a reader that projected topics and topic_ranges out of a vnode computes is the same
      assert Metadata.topic_binding(state.topics["events"], state.topic_ranges["events"]) ==
               Metadata.binding(state, "events")
    end

    test "the compare-and-set form binds while the topic's binding is the expected one" do
      {state, _root} = create_topic()
      expected = Metadata.binding(state, "events")

      {state, :ok} = apply!(state, {:bind_topic_policy, "events", "durable", expected})
      assert Metadata.topic_policy_name(state, "events") == "durable"

      {state, :ok} = apply!(state, {:bind_topic_policy, "events", nil, Metadata.binding(state, "events")})
      assert Metadata.topic_policy_name(state, "events") == nil
    end

    test "the compare-and-set form refuses a binding that moved, state untouched" do
      {state, _root} = create_topic()
      stale = Metadata.binding(state, "events")
      {state, :ok} = apply!(state, {:bind_topic_policy, "events", "other"})

      assert {^state, {:error, :binding_changed}} =
               Metadata.apply(state, {:bind_topic_policy, "events", "durable", stale})
    end

    test "the compare-and-set form refuses a topic created again under the name it previewed" do
      {state, _root} = create_topic()
      previewed = Metadata.binding(state, "events")
      {state, :ok} = apply!(state, {:retire_topic, "events"})
      {state, _root} = create_topic(state)

      # same name, same (empty) policy, another topic: its root seq tells it apart
      assert Metadata.binding(state, "events").policy == previewed.policy
      refute Metadata.binding(state, "events").root == previewed.root

      assert {^state, {:error, :binding_changed}} =
               Metadata.apply(state, {:bind_topic_policy, "events", "durable", previewed})
    end

    test "the compare-and-set form refuses a topic that is gone, and an invalid name once it matches" do
      {state, _root} = create_topic()
      expected = Metadata.binding(state, "events")

      assert {^state, {:error, :no_such_topic}} =
               Metadata.apply(state, {:bind_topic_policy, "nope", "durable", expected})

      assert {^state, {:error, :invalid_policy}} = Metadata.apply(state, {:bind_topic_policy, "events", "", expected})
    end

    test "the compare-and-set form is a version 17 command routed by its topic and fenced while it migrates" do
      expected = %{root: 0, policy: nil}
      assert Metadata.command_versions()[{:bind_topic_policy, 4}] == 17
      assert Metadata.command_target_topic({:bind_topic_policy, "events", "durable", expected}) == "events"
      assert Metadata.routed_range_topics({:bind_topic_policy, "events", "durable", expected}) == []

      {state, _root} = create_topic()
      {state, :ok} = apply!(state, {:begin_migration, "events"})

      assert {^state, {:error, :migrating}} =
               Metadata.apply(state, {:bind_topic_policy, "events", "durable", Metadata.binding(state, "events")})
    end

    test "the binding travels with the topic across a vnode split, with no new export format" do
      {state, _root} = create_topic()
      {state, :ok} = apply!(state, {:bind_topic_policy, "events", "durable"})

      {_source, export} = Metadata.extract_topic(state, "events")
      assert export.export_format == 0
      assert Metadata.topic_policy_name(Metadata.insert_topic(Metadata.new(), export), "events") == "durable"
    end

    test "is introduced at version 4" do
      assert Metadata.command_versions()[{:bind_topic_policy, 3}] == 4
    end

    test "a name no definition backs is accepted here, because a vnode cannot see the cluster's policies" do
      {state, _root} = create_topic()

      # The definitions live in `Malachi.Cluster.PolicyRegistry`, which a ra machine may not read. Refusing
      # the binding here would refuse every binding; resolving to no policy is the documented fallback.
      assert {state, :ok} = Metadata.apply(state, {:bind_topic_policy, "events", "ghost"})
      assert Metadata.topic_policy_name(state, "events") == "ghost"
    end

    test "the retired shapes are refused as unknown, leaving the state alone" do
      {state, _root} = create_topic()

      assert {^state, {:error, :unknown_command}} = Metadata.apply(state, {:define_policy, "p", %{}})
      assert {^state, {:error, :unknown_command}} = Metadata.apply(state, {:set_topic_policy, "events", "p"})
    end

    test "the compare-and-swap form is introduced at version 7, so an older member refuses it" do
      table = Metadata.command_versions()
      introduced = table[{:set_segment_replicas, 4}]
      assert introduced == 7

      older = %{machine_version: introduced - 1, index: 1, term: 1, system_time: 0}
      command = {:set_segment_replicas, "seg1", [:b1], [:b2]}

      assert {:before, {:error, {:unsupported_command, {:set_segment_replicas, 4}, ^introduced, _effective}}} =
               MachineVersion.apply(older, command, :before, table, fn _meta, _command, state -> {state, :applied} end)
    end

    test "topics_bound_to/2 names the topics bound to a policy, sorted past the 32 keys a map keeps in order" do
      names = for i <- 0..39, do: "t#{String.pad_leading(to_string(i), 2, "0")}"

      state =
        Enum.reduce(names, Metadata.new(), fn topic, state ->
          {state, {:ok, _root}} = Metadata.apply(state, {:create_topic, topic, 4})
          policy = if rem(String.to_integer(String.trim_leading(topic, "t")), 2) == 0, do: "even", else: "odd"
          {state, :ok} = Metadata.apply(state, {:bind_topic_policy, topic, policy})
          state
        end)

      even = Metadata.topics_bound_to(state, "even")
      assert even == Enum.take_every(names, 2)
      assert Metadata.topics_bound_to(state, "ghost") == []
    end
  end

  describe "set_range_starts (the manual purge, machine version 9, #198)" do
    # A topic whose root range holds a sealed segment [0, 10) and an active one from 10.
    defp purgeable_topic do
      {state, root_id} = create_topic()
      {state, :ok} = apply!(state, {:register_segment, root_id, "s0", [:b1], 0})
      {state, :ok} = apply!(state, {:seal_segment, "s0", 10, 100, 1_700_000_000_000})
      {state, :ok} = apply!(state, {:register_segment, root_id, "s1", [:b1], 10})
      {state, root_id}
    end

    test "moves the start forward and answers each range's move" do
      {state, root_id} = purgeable_topic()
      assert Metadata.logical_start(state.ranges[root_id]) == 0

      {state, reply} = apply!(state, {:set_range_starts, "events", %{root_id => 7}})
      assert reply == {:ok, %{root_id => {0, 7}}}
      assert Metadata.logical_start(state.ranges[root_id]) == 7
    end

    test "accepts an offset inside the active segment: its end is the broker's to check" do
      {state, root_id} = purgeable_topic()
      assert {state, {:ok, _}} = apply!(state, {:set_range_starts, "events", %{root_id => 1_000}})
      assert Metadata.logical_start(state.ranges[root_id]) == 1_000
    end

    test "an equal start is accepted and moves nothing (a retry answers as the first)" do
      {state, root_id} = purgeable_topic()
      {state, {:ok, _}} = apply!(state, {:set_range_starts, "events", %{root_id => 5}})
      assert {^state, {:ok, %{^root_id => {5, 5}}}} = apply!(state, {:set_range_starts, "events", %{root_id => 5}})
    end

    test "never moves backward: a lower start moves nothing for that range" do
      {state, root_id} = purgeable_topic()
      {state, {:ok, _}} = apply!(state, {:set_range_starts, "events", %{root_id => 5}})
      assert {^state, {:ok, %{^root_id => {5, 5}}}} = apply!(state, {:set_range_starts, "events", %{root_id => 4}})
    end

    test "a range already purged further does not hold back the others (a cache behind the log)" do
      {state, root_id} = create_topic()
      {state, {:ok, left, right}} = apply!(state, {:split_range, root_id})
      {state, {:ok, _}} = apply!(state, {:set_range_starts, "events", %{right => 3}})

      assert {state, {:ok, moves}} = apply!(state, {:set_range_starts, "events", %{left => 9, right => 1}})
      assert moves == %{left => {0, 9}, right => {3, 3}}
      assert Metadata.logical_start(state.ranges[left]) == 9
      assert Metadata.logical_start(state.ranges[right]) == 3
    end

    test "a sealed range accepts it, bounded by its sealed end" do
      {state, root_id} = create_topic()
      {state, :ok} = apply!(state, {:register_segment, root_id, "s0", [:b1], 0})
      {state, :ok} = apply!(state, {:seal_segment, "s0", 10, 100, 1_700_000_000_000})
      {state, {:ok, _left, _right}} = apply!(state, {:split_range, root_id})
      assert state.ranges[root_id].state == :sealed

      assert {^state, {:error, :start_past_end}} = apply!(state, {:set_range_starts, "events", %{root_id => 11}})
      assert {state, {:ok, _}} = apply!(state, {:set_range_starts, "events", %{root_id => 10}})
      assert Metadata.logical_start(state.ranges[root_id]) == 10
    end

    test "a range with no segment left has no known end and is not bounded here" do
      {state, root_id} = create_topic()
      assert {_state, {:ok, %{^root_id => {0, 50}}}} = apply!(state, {:set_range_starts, "events", %{root_id => 50}})
    end

    test "is all or nothing: one refused range leaves every range as it was" do
      {state, root_id} = create_topic()
      {state, {:ok, left, right}} = apply!(state, {:split_range, root_id})
      {state, {:ok, _}} = apply!(state, {:set_range_starts, "events", %{right => 3}})

      assert {^state, {:error, :no_such_range}} =
               apply!(state, {:set_range_starts, "events", %{left => 9, {"events", 99} => 1}})

      assert Metadata.logical_start(state.ranges[left]) == 0
    end

    test "refuses an unknown topic, an unknown range, another topic's range and a bad offset" do
      {state, root_id} = create_topic()
      {state, other_root} = create_topic(state, "other")

      assert {^state, {:error, :no_such_topic}} = apply!(state, {:set_range_starts, "ghost", %{root_id => 1}})
      assert {^state, {:error, :no_such_range}} = apply!(state, {:set_range_starts, "events", %{{"events", 99} => 1}})

      assert {^state, {:error, :range_topic_mismatch}} =
               apply!(state, {:set_range_starts, "events", %{other_root => 1}})

      assert {^state, {:error, :invalid_offset}} = apply!(state, {:set_range_starts, "events", %{root_id => -1}})
      assert {^state, {:error, :invalid_offset}} = apply!(state, {:set_range_starts, "events", %{root_id => 1.5}})
    end

    test "an empty map is accepted and changes nothing" do
      {state, _root_id} = create_topic()
      assert {^state, {:ok, moves}} = apply!(state, {:set_range_starts, "events", %{}})
      assert moves == %{}
    end

    test "is fenced while the topic migrates" do
      {state, root_id} = create_topic()
      {state, :ok} = apply!(state, {:begin_migration, "events"})
      assert {^state, {:error, :migrating}} = apply!(state, {:set_range_starts, "events", %{root_id => 1}})
    end

    test "the start rides along a vnode split (extract and insert)" do
      {state, root_id} = create_topic()
      {state, {:ok, _}} = apply!(state, {:set_range_starts, "events", %{root_id => 4}})
      {_source, export} = Metadata.extract_topic(state, "events")
      inserted = Metadata.insert_topic(Metadata.new(), export)
      assert Metadata.logical_start(inserted.ranges[root_id]) == 4
    end

    test "is introduced at version 9 and routed by the topic it names" do
      assert Metadata.command_versions()[{:set_range_starts, 3}] == 9
      assert Metadata.command_target_topic({:set_range_starts, "events", %{}}) == "events"
    end
  end

  describe "unknown commands" do
    test "an unrecognized command is rejected, not crashed (replica safety)" do
      {state, _root_id} = create_topic()
      assert {^state, {:error, :unknown_command}} = Metadata.apply(state, {:bogus, 1, 2})
    end
  end

  describe "determinism (replication safety)" do
    test "replaying the same command log yields identical state" do
      commands = [
        {:create_topic, "events", 4},
        {:create_topic, "logs", 8},
        {:split_range, {"events", 0}},
        {:split_range, {"logs", 0}},
        {:merge_ranges, {"events", 1}, {"events", 2}},
        {:register_segment, {"events", 3}, "s1", [:b1, :b2], 0},
        {:seal_segment, "s1", 512, 0, 0},
        {:seal_topic, "logs"}
      ]

      replay = fn -> Enum.reduce(commands, Metadata.new(), fn cmd, st -> elem(Metadata.apply(st, cmd), 0) end) end

      assert replay.() == replay.()
    end
  end

  describe "consumer offsets" do
    test "commit_offset stores a group's position; committed_offsets reads it (last commit wins)" do
      metadata = Metadata.new()
      assert Metadata.committed_offsets(metadata, "g", "events") == %{}

      {metadata, :ok} = Metadata.apply(metadata, {:commit_offset, "g", "events", %{{"events", 0} => 5}})
      assert Metadata.committed_offsets(metadata, "g", "events") == %{{"events", 0} => 5}

      # last commit wins; groups and topics are independent
      {metadata, :ok} = Metadata.apply(metadata, {:commit_offset, "g", "events", %{{"events", 0} => 9}})
      {metadata, :ok} = Metadata.apply(metadata, {:commit_offset, "other", "events", %{{"events", 0} => 1}})
      assert Metadata.committed_offsets(metadata, "g", "events") == %{{"events", 0} => 9}
      assert Metadata.committed_offsets(metadata, "other", "events") == %{{"events", 0} => 1}
    end

    test "commit_offset merges per range so a member does not clobber other members' ranges" do
      metadata = Metadata.new()

      # a two-range group position
      {metadata, :ok} =
        Metadata.apply(metadata, {:commit_offset, "g", "events", %{{"events", 0} => 5, {"events", 1} => 6}})

      # a member owning only range 1 commits just its range; range 0 (another member's) is preserved
      {metadata, :ok} = Metadata.apply(metadata, {:commit_offset, "g", "events", %{{"events", 1} => 9}})

      assert Metadata.committed_offsets(metadata, "g", "events") == %{{"events", 0} => 5, {"events", 1} => 9}
    end

    test "commit_offset prunes the offset of a range that is no longer active (a split parent)" do
      {state, root} = create_topic(Metadata.new(), "events", 4)
      {state, :ok} = apply!(state, {:commit_offset, "g", "events", %{root => 5}})
      assert Metadata.committed_offsets(state, "g", "events") == %{root => 5}

      # the split seals the root (now inactive); its committed offset is dead: the active children resume
      # from :start, so the next commit prunes it instead of letting the map grow one dead key per split
      {state, {:ok, left, _right}} = apply!(state, {:split_range, root})
      {state, :ok} = apply!(state, {:commit_offset, "g", "events", %{left => 3}})

      assert Metadata.committed_offsets(state, "g", "events") == %{left => 3}
    end
  end

  describe "group fence" do
    test "open_group hands each opening the group's next epoch, per group and topic" do
      metadata = Metadata.new()
      assert Metadata.group_fence(metadata, "g", "events") == %{epoch: 0, generations: %{}}

      {metadata, {:ok, 1}} = Metadata.apply(metadata, {:open_group, "g", "events"})
      {metadata, {:ok, 2}} = Metadata.apply(metadata, {:open_group, "g", "events"})
      {metadata, {:ok, 1}} = Metadata.apply(metadata, {:open_group, "other", "events"})
      {metadata, {:ok, 1}} = Metadata.apply(metadata, {:open_group, "g", "logs"})
      assert Metadata.group_fence(metadata, "g", "events").epoch == 2
    end

    test "a fenced commit records its generation per range and refuses, whole, one below a range's" do
      {state, root} = create_topic(Metadata.new(), "events", 4)
      {state, {:ok, left, right}} = apply!(state, {:split_range, root})

      {state, :ok} = apply!(state, {:commit_offset, "g", "events", %{left => {0, 5}, right => {0, 1}}, 10})
      assert Metadata.group_fence(state, "g", "events").generations == %{left => 10, right => 10}

      # the range moved to a member of a later generation, which committed it
      {state, :ok} = apply!(state, {:commit_offset, "g", "events", %{right => {0, 7}}, 12})

      # a commit at 11 reaching the log after that one is refused whole, though its other range is fine
      assert {^state, {:error, :stale_generation}} =
               Metadata.apply(state, {:commit_offset, "g", "events", %{left => {0, 9}, right => {0, 2}}, 11})

      assert Metadata.committed_offsets(state, "g", "events") == %{left => {0, 5}, right => {0, 7}}

      # the same generation, or a range committed at a lower one, is taken
      {state, :ok} = apply!(state, {:commit_offset, "g", "events", %{right => {0, 8}}, 12})
      {state, :ok} = apply!(state, {:commit_offset, "g", "events", %{left => {0, 9}}, 11})
      assert Metadata.committed_offsets(state, "g", "events") == %{left => {0, 9}, right => {0, 8}}
      assert Metadata.group_fence(state, "g", "events").generations == %{left => 11, right => 12}
    end

    test "a fenced commit prunes the generations of retired ranges as it prunes their positions" do
      {state, root} = create_topic(Metadata.new(), "events", 4)
      {state, :ok} = apply!(state, {:commit_offset, "g", "events", %{root => {0, 5}}, 3})
      {state, {:ok, left, _right}} = apply!(state, {:split_range, root})
      {state, :ok} = apply!(state, {:commit_offset, "g", "events", %{left => {0, 1}}, 4})

      assert Metadata.group_fence(state, "g", "events").generations == %{left => 4}
      assert Metadata.committed_offsets(state, "g", "events") == %{left => {0, 1}}
    end

    test "a commit at an epoch below the group's last opening is refused apart, whatever its ranges" do
      {state, root} = create_topic(Metadata.new(), "events", 4)
      {state, {:ok, 1}} = apply!(state, {:open_group, "g", "events"})
      {state, {:ok, 2}} = apply!(state, {:open_group, "g", "events"})

      # epoch 1's coordinator was superseded by epoch 2's, though no range was committed at 2 yet
      assert {^state, {:error, :stale_epoch}} =
               Metadata.apply(state, {:commit_offset, "g", "events", %{root => {0, 1}}, Bitwise.bsl(1, 32) + 9})

      {state, :ok} = apply!(state, {:commit_offset, "g", "events", %{root => {0, 1}}, Bitwise.bsl(2, 32) + 1})
      assert Metadata.committed_offsets(state, "g", "events") == %{root => {0, 1}}
    end

    test "the plain commit neither reads nor moves the fence" do
      {state, root} = create_topic(Metadata.new(), "events", 4)
      {state, :ok} = apply!(state, {:commit_offset, "g", "events", %{root => {0, 5}}, 9})
      {state, :ok} = apply!(state, {:commit_offset, "g", "events", %{root => {0, 1}}})
      assert Metadata.group_fence(state, "g", "events").generations == %{root => 9}
    end

    test "a topic's fences ride along a vnode split, and leave the source with it" do
      {state, root} = create_topic(Metadata.new(), "events", 4)
      {state, {:ok, 1}} = apply!(state, {:open_group, "g", "events"})
      generation = Bitwise.bsl(1, 32) + 7
      {state, :ok} = apply!(state, {:commit_offset, "g", "events", %{root => {0, 5}}, generation})
      {state, {:ok, 1}} = apply!(state, {:open_group, "g", "other_topic"})

      {source, export} = Metadata.extract_topic(state, "events")
      assert export.export_format == 8
      destination = Metadata.insert_topic(Metadata.new(), export)

      assert Metadata.group_fence(destination, "g", "events") == %{epoch: 1, generations: %{root => generation}}
      assert Metadata.group_fence(source, "g", "events") == %{epoch: 0, generations: %{}}
      assert Metadata.group_fence(source, "g", "other_topic").epoch == 1

      # a topic no group fenced exports as format 0, which a vnode still below 8 takes
      {state, _} = create_topic(Metadata.new(), "plain", 4)
      {_source, plain} = Metadata.extract_topic(state, "plain")
      assert plain.export_format == 0
      refute Map.has_key?(plain, :fences)

      # an export from before fences rode along inserts none
      older = Map.delete(export, :fences)
      assert Metadata.group_fence(Metadata.insert_topic(Metadata.new(), older), "g", "events").epoch == 0
    end

    test "a group is timed by its first opening until it commits, then by its last commit" do
      {state, root} = create_topic(Metadata.new(), "events", 4)
      assert Metadata.group_active_at(state, "g", "events") == nil

      {state, {:ok, 1}} = Metadata.apply(state, {:open_group, "g", "events"}, 1_000)
      # a consumer that restarts over and over without committing does not look alive for it
      {state, {:ok, 2}} = Metadata.apply(state, {:open_group, "g", "events"}, 2_000)
      assert Metadata.group_active_at(state, "g", "events") == 1_000

      generation = Bitwise.bsl(2, 32)
      {state, :ok} = Metadata.apply(state, {:commit_offset, "g", "events", %{root => {0, 5}}, generation}, 3_000)
      assert Metadata.group_active_at(state, "g", "events") == 3_000
      {state, {:ok, 3}} = Metadata.apply(state, {:open_group, "g", "events"}, 4_000)
      assert Metadata.group_active_at(state, "g", "events") == 3_000
      assert Metadata.group_active_at(state, "g", "other_topic") == nil
    end

    test "a commit a cache follows moves the group's time forward only, and nothing else" do
      {empty, root} = create_topic(Metadata.new(), "events", 4)
      {state, :ok} = Metadata.apply(empty, {:commit_offset, "g", "events", %{root => {0, 5}}, 0}, 3_000)
      assert Metadata.follow_commit(state, "g", "events", 2_000) == state

      {later, :ok} = Metadata.apply(state, {:commit_offset, "g", "events", %{root => {0, 5}}, 0}, 4_000)
      assert Metadata.follow_commit(state, "g", "events", 4_000) == later

      # a group that a build from before the times wrote has none to compare with
      {untimed, :ok} = Metadata.apply(empty, {:commit_offset, "g", "events", %{root => {0, 5}}, 0}, nil)
      assert Metadata.group_active_at(untimed, "g", "events") == nil
      assert Metadata.group_active_at(Metadata.follow_commit(untimed, "g", "events", 4_000), "g", "events") == 4_000
    end

    test "a refused commit does not make a group look alive" do
      {state, root} = create_topic(Metadata.new(), "events", 4)
      {state, {:ok, 1}} = Metadata.apply(state, {:open_group, "g", "events"}, 1_000)

      assert {^state, {:error, :stale_epoch}} =
               Metadata.apply(state, {:commit_offset, "g", "events", %{root => {0, 1}}, 1}, 9_000)
    end

    test "the last commit's time outlives the range it was made on" do
      {state, root} = create_topic(Metadata.new(), "events", 4)
      {state, {:ok, 1}} = Metadata.apply(state, {:open_group, "g", "events"}, 1_000)
      {state, {:ok, _left, _right}} = apply!(state, {:split_range, root})

      # a member that has not heard of the split yet commits the range it retired
      commit = {:commit_offset, "g", "events", %{root => {0, 5}}, Bitwise.bsl(1, 32)}
      {state, :ok} = Metadata.apply(state, commit, 5_000)

      assert Metadata.committed_offsets(state, "g", "events") == %{}
      assert Metadata.group_active_at(state, "g", "events") == 5_000
    end

    test "without a clock, or through the plain commit, a group has no time" do
      {state, root} = create_topic(Metadata.new(), "events", 4)
      {state, {:ok, 1}} = apply!(state, {:open_group, "g", "events"})
      {state, :ok} = apply!(state, {:commit_offset, "g", "events", %{root => {0, 5}}, Bitwise.bsl(1, 32)})
      {state, :ok} = Metadata.apply(state, {:commit_offset, "old", "events", %{root => {0, 5}}}, 9_000)

      assert Metadata.group_active_at(state, "g", "events") == nil
      assert Metadata.group_active_at(state, "old", "events") == nil
      assert Metadata.group_known?(state, "old", "events")
    end

    test "a group's times ride along a vnode split at the fences' export format" do
      {state, root} = create_topic(Metadata.new(), "events", 4)
      {state, {:ok, 1}} = Metadata.apply(state, {:open_group, "g", "events"}, 1_000)
      commit = {:commit_offset, "g", "events", %{root => {0, 5}}, Bitwise.bsl(1, 32)}
      {state, :ok} = Metadata.apply(state, commit, 2_000)

      {_source, export} = Metadata.extract_topic(state, "events")
      assert export.export_format == 8

      destination = Metadata.insert_topic(Metadata.new(), export)
      assert %{opened_at: 1_000, last_commit_at: 2_000} = Metadata.group_fence(destination, "g", "events")
    end

    test "the group fence commands route to their topic and are fenced while it migrates" do
      assert Metadata.command_target_topic({:open_group, "g", "events"}) == "events"
      assert Metadata.command_target_topic({:commit_offset, "g", "events", %{}, 1}) == "events"

      {state, _root} = create_topic(Metadata.new(), "events", 4)
      {state, :ok} = apply!(state, {:begin_migration, "events"})
      assert {_, {:error, :migrating}} = Metadata.apply(state, {:open_group, "g", "events"})
      assert {_, {:error, :migrating}} = Metadata.apply(state, {:commit_offset, "g", "events", %{}, 1})
    end

    test "both commands are introduced at machine version 8" do
      versions = Metadata.command_versions()
      assert versions[{:open_group, 3}] == 8
      assert versions[{:commit_offset, 5}] == 8
    end
  end

  # Builds "events": root split into two children, two segments (one sealed) on the left child, and a
  # committed consumer group.
  defp events_with_segments do
    {state, root_id} = create_topic(Metadata.new(), "events", 4)
    {state, {:ok, left_id, _right_id}} = apply!(state, {:split_range, root_id})
    {state, :ok} = apply!(state, {:register_segment, left_id, "seg-a", [:b1], 0})
    {state, :ok} = apply!(state, {:seal_segment, "seg-a", 100, 4096, 1_700_000_000_000})
    {state, :ok} = apply!(state, {:register_segment, left_id, "seg-b", [:b1], 100})
    {state, :ok} = apply!(state, {:commit_offset, "group-1", "events", %{left_id => {0, 50}}})
    {state, left_id}
  end

  describe "group_known?/3" do
    test "a group is known once opened, or once it committed, for its own topic" do
      {state, _root} = create_topic(Metadata.new(), "events", 4)
      refute Metadata.group_known?(state, "g", "events")

      {opened, {:ok, 1}} = apply!(state, {:open_group, "g", "events"})
      {committed, :ok} = apply!(state, {:commit_offset, "g", "events", %{}})

      for state <- [opened, committed] do
        assert Metadata.group_known?(state, "g", "events")
        refute Metadata.group_known?(state, "g", "other")
        refute Metadata.group_known?(state, "other", "events")
      end
    end
  end

  describe "overview/1" do
    test "summarizes each topic with counts, bytes, and consumer groups (no per-range detail)" do
      {state, _left_id} = events_with_segments()

      assert [topic] = Metadata.overview(state)
      assert topic.name == "events"
      assert topic.state == :active
      assert topic.keyspace_size == 16
      # root range (sealed by the split) + two active children
      assert topic.range_count == 3
      assert topic.active_range_count == 2
      assert topic.segment_count == 2
      assert topic.active_segment_count == 1
      # only the sealed segment has a byte_size; the active one contributes 0
      assert topic.total_bytes == 4096
      assert topic.groups == ["group-1"]

      # the summary is light: the per-range/segment drill-down lives in topic_detail/2, not here
      refute Map.has_key?(topic, :ranges)
    end

    test "counts the segments of each storage format by state, in the topic and over every topic" do
      {state, root} = create_topic(Metadata.new(), "events", 4)
      {state, :ok} = apply!(state, Metadata.register_command(root, {root, 0}, [:a], 0, :record))

      {state, :ok} =
        apply!(state, Metadata.seal_command(Metadata.get_segment(state, {root, 0}), 5, %{logical: 50, stored: 50}, 1))

      {state, :ok} = apply!(state, Metadata.register_command(root, {root, 1}, [:a], 5, :batch))
      {state, _} = create_topic(state, "quiet", 4)

      assert [events, quiet] = topics = Metadata.overview(state)
      assert events.segment_formats == %{record: %{active: 0, sealed: 1}, batch: %{active: 1, sealed: 0}}
      assert {events.segment_count, events.active_segment_count, events.total_bytes} == {2, 1, 50}
      assert quiet.segment_formats == %{record: %{active: 0, sealed: 0}, batch: %{active: 0, sealed: 0}}

      assert Metadata.sum_segment_formats(topics ++ topics) == %{
               record: %{active: 0, sealed: 2},
               batch: %{active: 2, sealed: 0}
             }

      assert Metadata.sum_segment_formats([]) == quiet.segment_formats

      assert %{ranges: [%{segments: segments}]} = Metadata.topic_detail(state, "events")
      assert Enum.map(segments, & &1.format) == [:record, :batch]
    end

    test "a group whose name is not text renders as text, so the summary encodes" do
      {state, _root} = create_topic(Metadata.new(), "events", 4)
      {state, :ok} = apply!(state, {:commit_offset, <<"g", 0xFF>>, "events", %{}})

      assert [%{groups: ["g\uFFFD"]}] = overview = Metadata.overview(state)
      assert {:ok, _json} = overview |> Enum.map(&Map.take(&1, [:name, :groups])) |> Jason.encode()
    end

    test "sorts topics by name and returns [] for empty metadata" do
      assert Metadata.overview(Metadata.new()) == []

      {state, _} = create_topic(Metadata.new(), "zeta", 4)
      {state, _} = create_topic(state, "alpha", 4)
      assert ["alpha", "zeta"] == Enum.map(Metadata.overview(state), & &1.name)
    end
  end

  describe "broker_ref_string/1" do
    test "a replica is named by its node, a single node's pid included, never as an inspected pid" do
      assert Metadata.broker_ref_string({Malachi.LogReplication, :"malachi@10.0.0.1"}) == "malachi@10.0.0.1"
      assert Metadata.broker_ref_string(self()) == Atom.to_string(node())
      assert Metadata.broker_ref_string(:repl) == "repl"
      assert Metadata.broker_ref_string(nil) == nil
      refute Metadata.broker_ref_string(self()) =~ "#PID"
    end

    test "the topic drill-down names a pid replica set by its node" do
      {state, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "pids", 4})
      {state, :ok} = Metadata.apply(state, {:register_segment, root, {root, 0}, [self()], 0})
      name = Atom.to_string(node())

      assert %{ranges: [%{segments: [%{primary: ^name, replica_set: [^name]}]}]} = Metadata.topic_detail(state, "pids")
    end
  end

  describe "topic_detail/2" do
    test "returns the topic's ranges (by seq), each with its segments (by start_offset)" do
      {state, left_id} = events_with_segments()

      assert %{name: "events", ranges: ranges} = Metadata.topic_detail(state, "events")
      # root (#0) + two children, sorted by seq
      assert Enum.map(ranges, & &1.seq) == Enum.sort(Enum.map(ranges, & &1.seq))
      assert length(ranges) == 3

      range_with_segs = Enum.find(ranges, &(&1.segments != []))
      assert range_with_segs.seq == elem(left_id, 1)

      assert [
               %{start_offset: 0, state: :sealed, byte_size: 4096, sealed_at: 1_700_000_000_000},
               %{start_offset: 100, state: :active, byte_size: nil, opened_at: nil}
             ] = range_with_segs.segments
    end

    test "returns nil for an unknown topic" do
      {state, _} = create_topic(Metadata.new(), "events", 4)
      assert Metadata.topic_detail(state, "nope") == nil
    end

    test "exposes segment ownership as JSON-safe strings: primary is the replica set's head" do
      {state, root} = create_topic(Metadata.new(), "events", 4)
      replicas = [{Malachi.LogReplication, :malachi@node1}, {Malachi.LogReplication, :malachi@node2}]
      {state, :ok} = apply!(state, {:register_segment, root, "s1", replicas, 0})

      assert %{ranges: ranges} = Metadata.topic_detail(state, "events")
      assert [segment] = ranges |> Enum.flat_map(& &1.segments)
      # {name, node} collapses to the node string, the identity an operator maps to a host
      assert segment.primary == "malachi@node1"
      assert segment.replica_set == ["malachi@node1", "malachi@node2"]
    end
  end

  describe "secondary index under migration (extract/insert)" do
    test "extract scopes the removal to the topic; insert rebuilds its index entries" do
      {state, root} = create_topic(Metadata.new(), "events", 4)
      {state, {:ok, left, _right}} = apply!(state, {:split_range, root})
      {state, :ok} = apply!(state, {:register_segment, left, "s1", [:b1], 0})
      {state, _} = create_topic(state, "other", 4)

      assert Map.has_key?(state.topic_ranges, "events")
      assert Map.has_key?(state.range_segments, left)

      {without, export} = Metadata.extract_topic(state, "events")
      refute Map.has_key?(without.topic_ranges, "events")
      refute Map.has_key?(without.range_segments, left)
      # a different topic's index is untouched by the extraction
      assert Map.has_key?(without.topic_ranges, "other")
      assert index_matches_scan?(without)

      reinserted = Metadata.insert_topic(without, export)
      assert index_matches_scan?(reinserted)
      assert reinserted.range_segments[left] == MapSet.new(["s1"])
    end

    test "a segment keeps its opening time across a vnode split" do
      {state, root_id} = create_topic()
      {state, :ok} = Metadata.apply(state, {:register_segment, root_id, "seg1", [:b1], 0}, 1_000)

      {_source, export} = Metadata.extract_topic(state, "events")

      assert %{opened_at: 1_000} = Metadata.get_segment(Metadata.insert_topic(Metadata.new(), export), "seg1")
    end

    test "an export from before segments carried opened_at is completed with nil" do
      {state, root_id} = create_topic()
      {state, :ok} = Metadata.apply(state, {:register_segment, root_id, "seg1", [:b1], 0}, 1_000)

      {_source, export} = Metadata.extract_topic(state, "events")
      legacy = %{export | segments: Map.new(export.segments, fn {id, seg} -> {id, Map.delete(seg, :opened_at)} end)}

      assert %{opened_at: nil} = Metadata.get_segment(Metadata.insert_topic(Metadata.new(), legacy), "seg1")
    end

    test "insert_topic is idempotent: re-inserting the same export (a resumed migration) changes nothing" do
      {state, root} = create_topic(Metadata.new(), "events", 4)
      {state, {:ok, left, _right}} = apply!(state, {:split_range, root})
      {state, :ok} = apply!(state, {:register_segment, left, "s1", [:b1], 0})
      {state, :ok} = apply!(state, {:commit_offset, "workers", "events", %{left => 500}})

      {_source, export} = Metadata.extract_topic(state, "events")

      # a resumed (complete-forward) split may re-drive an already-migrated topic: the second insert of the
      # same export must be a no-op (Map.merge overwrites, MapSet indexes de-dup) so resume is safe.
      once = Metadata.insert_topic(Metadata.new(), export)
      twice = Metadata.insert_topic(once, export)
      assert twice == once
      assert index_matches_scan?(twice)
    end
  end

  describe "topic migration carries committed offsets (vnode split)" do
    test "extract carries the topic's offsets (keyed by group) and leaves a co-located topic's alone" do
      {state, root} = create_topic(Metadata.new(), "events", 4)
      {state, other_root} = create_topic(state, "other", 4)
      {state, :ok} = apply!(state, {:commit_offset, "g1", "events", %{root => 42}})
      {state, :ok} = apply!(state, {:commit_offset, "g2", "events", %{root => 7}})
      {state, :ok} = apply!(state, {:commit_offset, "g1", "other", %{other_root => 99}})

      {without, export} = Metadata.extract_topic(state, "events")

      # the export carries events' offsets, re-keyed by group (the topic is implied)
      assert export.offsets == %{"g1" => %{root => 42}, "g2" => %{root => 7}}
      # events' offsets are gone from the source; the co-located topic's remain
      assert Metadata.committed_offsets(without, "g1", "events") == %{}
      assert Metadata.committed_offsets(without, "g2", "events") == %{}
      assert Metadata.committed_offsets(without, "g1", "other") == %{other_root => 99}
    end

    test "a group's committed position survives a full extract/insert migration to a fresh vnode" do
      {state, root} = create_topic(Metadata.new(), "events", 4)
      {state, :ok} = apply!(state, {:commit_offset, "workers", "events", %{root => 500}})

      {_source, export} = Metadata.extract_topic(state, "events")
      dest = Metadata.insert_topic(Metadata.new(), export)

      assert Metadata.get_topic(dest, "events").name == "events"
      assert Metadata.committed_offsets(dest, "workers", "events") == %{root => 500}
    end

    test ":extract_topic / :insert_topic commands relocate a topic (with offsets) through the log" do
      {source, root} = create_topic(Metadata.new(), "events", 4)
      {source, :ok} = apply!(source, {:commit_offset, "g", "events", %{root => 3}})

      {source_after, export} = apply!(source, {:extract_topic, "events"})
      assert Metadata.get_topic(source_after, "events") == nil

      {dest, :ok} = apply!(Metadata.new(), {:insert_topic, export})
      assert Metadata.get_topic(dest, "events").name == "events"
      assert Metadata.committed_offsets(dest, "g", "events") == %{root => 3}
    end

    test ":extract_topic on an absent topic is a no-op returning nil" do
      {state, reply} = apply!(Metadata.new(), {:extract_topic, "ghost"})
      assert reply == nil
      assert state == Metadata.new()
    end

    test "export_topic returns the full export read-only (topic present after), nil for an absent topic" do
      {state, root} = create_topic(Metadata.new(), "events", 4)
      {state, :ok} = apply!(state, {:commit_offset, "g", "events", %{root => 9}})

      export = Metadata.export_topic(state, "events")
      assert export.topic.name == "events"
      assert export.offsets == %{"g" => %{root => 9}}
      # read-only: the topic is still there
      assert Metadata.get_topic(state, "events").name == "events"
      assert Metadata.export_topic(state, "ghost") == nil
    end
  end

  describe "migration fence (begin/end_migration)" do
    test "begin_migration rejects mutating commands on the fenced topic with :migrating" do
      {state, root} = create_topic(Metadata.new(), "events", 4)
      {state, :ok} = apply!(state, {:begin_migration, "events"})

      # a topic-scoped mutation is fenced, and the state is left unchanged
      assert {^state, {:error, :migrating}} = Metadata.apply(state, {:commit_offset, "g", "events", %{root => 5}})
      # a range/segment command resolves to its topic and is fenced too
      assert {^state, {:error, :migrating}} = Metadata.apply(state, {:split_range, root})
    end

    test "reads and the migration commands themselves are never fenced" do
      {state, _root} = create_topic(Metadata.new(), "events", 4)
      {state, :ok} = apply!(state, {:begin_migration, "events"})

      # a query is a plain function, unaffected
      assert Metadata.get_topic(state, "events").name == "events"
      # extract passes through and clears the fence (and the topic); its export re-inserts elsewhere
      {without, export} = apply!(state, {:extract_topic, "events"})
      assert export.topic.name == "events"
      assert Metadata.get_topic(without, "events") == nil
      {_dest, :ok} = apply!(Metadata.new(), {:insert_topic, export})
    end

    test "end_migration lifts the fence" do
      {state, root} = create_topic(Metadata.new(), "events", 4)
      {state, :ok} = apply!(state, {:begin_migration, "events"})
      assert {_s, {:error, :migrating}} = Metadata.apply(state, {:commit_offset, "g", "events", %{root => 5}})

      {state, :ok} = apply!(state, {:end_migration, "events"})
      assert {_s, :ok} = Metadata.apply(state, {:commit_offset, "g", "events", %{root => 5}})
    end

    test "a fence on one topic does not fence a co-located topic" do
      {state, _root} = create_topic(Metadata.new(), "events", 4)
      {state, other_root} = create_topic(state, "other", 4)
      {state, :ok} = apply!(state, {:begin_migration, "events"})

      assert {_s, :ok} = Metadata.apply(state, {:commit_offset, "g", "other", %{other_root => 1}})
    end

    test "begin_migration on an absent topic errors and leaves the state unchanged" do
      assert {state, {:error, :no_such_topic}} = Metadata.apply(Metadata.new(), {:begin_migration, "ghost"})
      assert state == Metadata.new()
    end
  end

  # The maintained index must equal one derived by scanning the source-of-truth maps.
  defp index_matches_scan?(state) do
    expected_tr =
      state.ranges
      |> Enum.group_by(fn {_id, r} -> r.topic end, fn {id, _r} -> id end)
      |> Map.new(fn {t, ids} -> {t, MapSet.new(ids)} end)

    expected_rs =
      state.segments
      |> Enum.group_by(fn {_id, s} -> s.range_id end, fn {id, _s} -> id end)
      |> Map.new(fn {r, ids} -> {r, MapSet.new(ids)} end)

    state.topic_ranges == expected_tr and state.range_segments == expected_rs
  end

  describe "command_target_topic/1" do
    test "reads the topic out of each command shape, structurally" do
      assert Metadata.command_target_topic({:create_topic, "events", 4}) == "events"
      assert Metadata.command_target_topic({:seal_topic, "events"}) == "events"
      assert Metadata.command_target_topic({:commit_offset, "g", "events", %{}}) == "events"
      assert Metadata.command_target_topic({:split_range, {"events", 3}}) == "events"
      assert Metadata.command_target_topic({:merge_ranges, {"events", 3}, {"events", 4}}) == "events"
      assert Metadata.command_target_topic({:register_segment, {"events", 3}, {{"events", 3}, 0}, [], 0}) == "events"
      assert Metadata.command_target_topic({:seal_segment, {{"events", 3}, 0}, 1, 2, 3}) == "events"
      assert Metadata.command_target_topic({:delete_segment, {{"events", 3}, 0}}) == "events"
    end

    test "returns nil where there is no range/segment to check, and never raises on an odd id shape" do
      # The migration commands are not range-scoped, so the mismatch guard skips them.
      assert Metadata.command_target_topic({:begin_migration, "events"}) == nil
      # A string segment id (some tests use these) carries no topic: nil, not a crash.
      assert Metadata.command_target_topic({:seal_segment, "s1", 1, 2, 3}) == nil
      assert Metadata.command_target_topic({:split_range, "not-a-tuple"}) == nil
    end
  end

  describe "an arc ceded to a vnode split" do
    # An arc that holds "moved" and not "kept", cut just below and at the position of "moved".
    @size 4_294_967_296
    defp arc_of(topic), do: {:erlang.phash2(topic, @size) - 1, :erlang.phash2(topic, @size), @size}

    defp topic_commands(topic) do
      range = {topic, 0}
      segment = {range, 0}

      [
        {:create_topic, topic, 4},
        {:seal_topic, topic},
        {:delete_topic, topic},
        {:retire_topic, topic},
        {:retire_topic, topic, 0},
        {:bind_topic_policy, topic, "p"},
        {:set_range_starts, topic, %{range => 1}},
        {:set_topic_hold, topic, %{reason: "r", actor: "a"}},
        {:commit_offset, "g", topic, %{range => {0, 1}}},
        {:commit_offset, "g", topic, %{range => {0, 1}}, Bitwise.bsl(1, 32) + 1},
        {:open_group, "g", topic},
        {:split_range, range},
        {:merge_ranges, range, {topic, 1}},
        {:register_segment, range, segment, [:a], 0},
        {:register_segment, range, segment, [:a], 0, :batch},
        {:seal_segment, segment, 1, 1, 0},
        {:seal_segment, segment, 1, 1, 1, 0},
        {:delete_segment, segment},
        {:set_segment_replicas, segment, [:a]},
        {:set_segment_replicas, segment, [:a], [:b]}
      ]
    end

    test "every command on a topic of it this vnode does not hold is refused, and changes nothing" do
      {state, :ok} = apply!(Metadata.new(), {:cede_arc, arc_of("moved")})

      for command <- topic_commands("moved"),
          do: assert(Metadata.apply(state, command, 1_700_000_000_000) == {state, {:error, :migrating}})
    end

    test "a topic outside it, and one of it this vnode still holds, take commands as before" do
      {held, _root} = create_topic(Metadata.new(), "moved", 4)
      {state, :ok} = apply!(held, {:cede_arc, arc_of("moved")})

      assert {_state, {:ok, 1}} = Metadata.apply(state, {:open_group, "g", "moved"})
      assert {_state, {:error, :already_exists}} = Metadata.apply(state, {:create_topic, "moved", 4})
      assert {_state, {:ok, _root}} = Metadata.apply(state, {:create_topic, "kept", 4})
      assert {_state, {:ok, 1}} = Metadata.apply(state, {:open_group, "g", "kept"})
    end

    test "a split moves a topic out of it, and a rollback back into it" do
      {held, _root} = create_topic(Metadata.new(), "moved", 4)
      {state, :ok} = apply!(held, {:cede_arc, arc_of("moved")})
      {state, :ok} = apply!(state, {:begin_migration, "moved"})
      {state, export} = apply!(state, {:extract_topic, "moved"})

      assert {^state, {:error, :migrating}} = Metadata.apply(state, {:commit_offset, "g", "moved", %{}})

      # what a rollback asks for a topic that is gone is answered as it always was
      assert {^state, {:error, :no_such_topic}} = Metadata.apply(state, {:begin_migration, "moved"})
      assert {^state, :ok} = Metadata.apply(state, {:end_migration, "moved"})

      {state, :ok} = apply!(state, {:insert_topic, export})
      assert {_state, :ok} = Metadata.apply(state, {:commit_offset, "g", "moved", %{}})
    end

    test "ceding twice records it once, and giving it back, once or twice, takes commands again" do
      arc = arc_of("moved")
      {once, :ok} = apply!(Metadata.new(), {:cede_arc, arc})
      assert Metadata.apply(once, {:cede_arc, arc}) == {once, :ok}

      {other, :ok} = apply!(once, {:cede_arc, arc_of("kept")})
      {state, :ok} = apply!(other, {:reclaim_arc, arc})
      assert Metadata.apply(state, {:reclaim_arc, arc}) == {state, :ok}
      assert {_state, {:ok, _root}} = Metadata.apply(state, {:create_topic, "moved", 4})
      assert {_state, {:error, :migrating}} = Metadata.apply(state, {:create_topic, "kept", 4})
    end

    test "an arc that wraps past the end of the ring holds the topics on both sides of it" do
      [low, high] = Enum.sort_by(["moved", "kept"], &:erlang.phash2(&1, @size))
      # everything above the higher position less one, round to the lower
      arc = {:erlang.phash2(high, @size) - 1, :erlang.phash2(low, @size), @size}
      {state, :ok} = apply!(Metadata.new(), {:cede_arc, arc})

      for topic <- [low, high],
          do: assert({^state, {:error, :migrating}} = Metadata.apply(state, {:create_topic, topic, 4}))
    end

    test "what is no arc is refused, and changes nothing" do
      state = Metadata.new()

      for arc <- [{2, 2, 8}, {-1, 2, 8}, {0, 8, 8}, {0, 1, 0}, {0, 1, 2 * @size}, {0.0, 1, 8}, {0, 1}, nil],
          do: assert(Metadata.apply(state, {:cede_arc, arc}) == {state, {:error, :invalid_arc}})
    end

    test "both commands are introduced at machine version 13, and an older state reads as having ceded nothing" do
      versions = Metadata.command_versions()
      assert versions[{:cede_arc, 2}] == 13
      assert versions[{:reclaim_arc, 2}] == 13

      older = Map.delete(Metadata.new(), :ceded_arcs)
      assert Metadata.normalize(older) == Metadata.new()
    end
  end
end
