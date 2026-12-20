defmodule Malachi.Retention.ConsumerMarksTest do
  use ExUnit.Case, async: true

  alias Malachi.Log.Holes
  alias Malachi.Metadata
  alias Malachi.Retention.ConsumerMarks

  doctest ConsumerMarks

  @root {"t", 0}
  @left {"t", 1}
  @right {"t", 2}

  # The slice of the keys each range has: the root's two children have half each.
  @slices %{@root => {0, 16}, @left => {0, 8}, @right => {8, 16}}

  defp range(id, parents, extra \\ %{}) do
    {key_start, key_end} = Map.get(@slices, id, {0, 4})
    Map.merge(%{id: id, parents: parents, key_start: key_start, key_end: key_end}, extra)
  end

  defp sealed(start, length, bytes), do: %{state: :sealed, start_offset: start, length: length, stored_bytes: bytes}

  # A root of 10 offsets in two segments, split into two children; only the left one sealed anything.
  defp split(root_extra \\ %{}) do
    ConsumerMarks.view(
      [range(@root, [], root_extra), range(@left, [@root]), range(@right, [@root])],
      %{@root => [sealed(0, 4, 40), sealed(4, 6, 60)], @left => [sealed(0, 5, 50)]}
    )
  end

  defp marks(view, commits, scope \\ :lineage), do: ConsumerMarks.marks(view, commits, scope)
  defp unread(view, commits, scope), do: ConsumerMarks.unread(view, marks(view, commits, scope))

  describe "marks/3" do
    test "an ancestor's mark is the least any reader has read of it" do
      assert marks(split(), %{@left => {0, 7}, @right => {0, 3}}) == %{@root => 3, @left => 0, @right => 0}
      assert marks(split(), %{@left => {1, 2}, @right => {0, 3}}) == %{@root => 3, @left => 2, @right => 0}
      assert marks(split(), %{@left => {1, 2}, @right => {1, 0}}) == %{@root => 10, @left => 2, @right => 0}
    end

    test "a child without a commit needs the whole history to lose nothing, and is behind on its own records" do
      commits = %{@left => {1, 5}}
      assert marks(split(), commits, :lineage) == %{@root => 0, @left => 5, @right => 0}
      assert marks(split(), commits, :own) == %{@root => 10, @left => 5, @right => 0}
      # a group that committed nowhere is behind by everything
      assert marks(split(), %{}, :own) == %{@root => 0, @left => 0, @right => 0}
    end

    test "until it commits in a child, a group is behind from where it stopped in the range that split" do
      assert marks(split(), %{@root => {0, 3}}, :own) == %{@root => 3, @left => 0, @right => 0}
      assert marks(split(), %{@root => {0, 10}}, :own) == %{@root => 10, @left => 0, @right => 0}
      # past a child's commit the one left in the root says nothing
      assert marks(split(), %{@root => {0, 3}, @left => {1, 0}}, :own) == %{@root => 10, @left => 0, @right => 0}
      assert marks(split(), %{@root => {0, 3}}, :lineage) == %{@root => 0, @left => 0, @right => 0}
    end

    test "a child that split again before anybody committed in it is still behind by its own records" do
      grandchild = {"t", 3}
      ranges = [range(@root, []), range(@left, [@root]), range(grandchild, [@root, @left])]
      view = ConsumerMarks.view(ranges, %{@root => [sealed(0, 10, 10)], @left => [sealed(0, 5, 5)]})

      assert marks(view, %{@root => {0, 10}}, :own) == %{@root => 10, @left => 0, grandchild => 0}
      assert ConsumerMarks.total_bytes(unread(view, %{@root => {0, 10}}, :own)) == 5
      assert unread(view, %{@left => {1, 5}}, :own) == %{}
    end

    test "a range that never split counts whole in both scopes while nobody committed" do
      view = ConsumerMarks.view([range(@root, [])], %{@root => [sealed(0, 4, 40)]})
      assert marks(view, %{}, :lineage) == %{@root => 0}
      assert marks(view, %{}, :own) == %{@root => 0}
    end

    test "a commit at the start, past the lineage, or in a range that was since split reads as nothing read" do
      assert marks(split(), %{@left => :start, @right => {1, 0}}) == %{@root => 0, @left => 0, @right => 0}
      assert marks(split(), %{@left => {2, 99}, @right => {1, 0}}) == %{@root => 0, @left => 0, @right => 0}
      assert marks(split(), %{@root => {0, 10}}) == marks(split(), %{})
    end

    test "a merge reads both parents, in order" do
      merged = {"t", 3}

      view =
        ConsumerMarks.view(
          [range(@root, []), range(@left, [@root]), range(@right, [@root]), range(merged, [@root, @left, @right])],
          %{@root => [sealed(0, 10, 10)], @left => [sealed(0, 5, 5)], @right => [sealed(0, 8, 8)]}
        )

      assert marks(view, %{merged => {2, 3}}) == %{@root => 10, @left => 5, @right => 3, merged => 0}
      assert marks(view, %{merged => {1, 2}}) == %{@root => 10, @left => 2, @right => 0, merged => 0}

      # idle since the merge: behind by what it had left in each parent
      assert unread(view, %{@left => {1, 5}, @right => {1, 8}}, :own) == %{}
      assert ConsumerMarks.total_bytes(unread(view, %{@left => {1, 5}, @right => {1, 2}}, :own)) == 6
      assert ConsumerMarks.total_bytes(unread(view, %{@left => {1, 5}}, :own)) == 8
    end

    test "a source some reader is past and that has nothing sealed left is nobody's need" do
      view = ConsumerMarks.view([range(@root, []), range(@left, [@root])], %{})
      assert marks(view, %{@left => {1, 2}}) == %{@left => 2}
    end
  end

  describe "unread/2" do
    test "only the segments with something unread, a partial one in proportion and rounded up" do
      assert unread(split(), %{@left => {1, 5}, @right => {0, 7}}, :lineage) == %{@root => [{sealed(4, 6, 60), 30}]}

      view = ConsumerMarks.view([range(@root, [])], %{@root => [sealed(0, 3, 10)]})
      assert unread(view, %{@root => {0, 1}}, :lineage) == %{@root => [{sealed(0, 3, 10), 7}]}
    end

    test "what lies below the logical start is nobody's to read" do
      purged = split(%{logical_start: 7})
      commits = %{@left => {1, 5}, @right => {0, 0}}
      assert unread(purged, commits, :lineage) == %{@root => [{sealed(4, 6, 60), 30}]}
      assert unread(split(%{logical_start: 10}), commits, :lineage) == %{}
    end

    test "a commit past the end leaves nothing unread, and an empty segment never holds anything" do
      view = ConsumerMarks.view([range(@root, [])], %{@root => [sealed(0, 4, 40), sealed(4, 0, 0)]})
      assert unread(view, %{@root => {0, 1_000}}, :lineage) == %{}
      assert unread(view, %{@root => {0, 4}}, :lineage) == %{}
    end

    test "a hole between segments holds nobody back" do
      # offsets 4 to 8 expired or were never sealed; a cursor inside the hole has read the first segment
      view = ConsumerMarks.view([range(@root, [])], %{@root => [sealed(0, 4, 40), sealed(8, 2, 20)]})
      assert unread(view, %{@root => {0, 6}}, :lineage) == %{@root => [{sealed(8, 2, 20), 20}]}
    end

    test "an uncommitted child after a split adds nothing for a group that had read everything" do
      assert unread(split(), %{@left => {1, 5}}, :own) == %{}
      assert ConsumerMarks.total_bytes(unread(split(), %{@left => {1, 5}}, :lineage)) == 100
    end
  end

  describe "unread_records/3" do
    defp records(view, commits, tails, scope \\ :lineage),
      do: ConsumerMarks.unread_records(view, marks(view, commits, scope), tails)

    # `view` as one reader of it sees it.
    defp reader(view, id), do: %{view | readers: Enum.filter(view.ranges, &(&1.id == id))}

    defp lost(segment, holes), do: Map.put(segment, :lost, holes)

    test "counts the active segment up to the range's end" do
      view = ConsumerMarks.view([range(@root, [])], %{})
      assert records(view, %{@root => {0, 40}}, %{@root => {0, 100}}) == %{count: 60, estimate: false}
      assert records(view, %{@root => {0, 100}}, %{@root => {0, 100}}) == %{count: 0, estimate: false}
      assert records(view, %{@root => :start}, %{@root => {0, 100}}) == %{count: 100, estimate: false}
    end

    test "a range with no active segment counts what is sealed, and one that is gone counts nothing" do
      view = ConsumerMarks.view([range(@root, [])], %{@root => [sealed(0, 4, 40), sealed(4, 6, 60)]})
      assert records(view, %{@root => {0, 3}}, %{}) == %{count: 7, estimate: false}
      assert ConsumerMarks.unread_records(view, %{{"t", 9} => 0}, %{}) == %{count: 0, estimate: false}
    end

    test "a commit ahead of the end it was read against is caught up, never below zero" do
      view = ConsumerMarks.view([range(@root, [])], %{@root => [sealed(0, 10, 10)]})
      assert records(view, %{@root => {0, 25}}, %{@root => {10, 20}}) == %{count: 0, estimate: false}
      # the end was read before the segment under it sealed
      assert records(view, %{@root => {0, 10}}, %{@root => {10, 8}}) == %{count: 0, estimate: false}
    end

    test "a segment that sealed after the metadata was read still counts, as the range's end passed it" do
      view = ConsumerMarks.view([range(@root, [])], %{@root => [sealed(0, 10, 10)]})
      assert records(view, %{@root => {0, 5}}, %{@root => {10, 35}}) == %{count: 30, estimate: false}
    end

    test "what retention or a purge removed is not counted" do
      # offsets 0 to 49 expired, 50 to 59 are in the active segment
      view = ConsumerMarks.view([range(@root, [])], %{})
      assert records(view, %{@root => {0, 20}}, %{@root => {50, 60}}) == %{count: 10, estimate: false}

      purged = ConsumerMarks.view([range(@root, [], %{logical_start: 7})], %{@root => [sealed(0, 10, 10)]})
      assert records(purged, %{@root => {0, 2}}, %{@root => {10, 12}}) == %{count: 5, estimate: false}
      purged_tail = ConsumerMarks.view([range(@root, [], %{logical_start: 55})], %{})
      assert records(purged_tail, %{@root => {0, 2}}, %{@root => {50, 60}}) == %{count: 5, estimate: false}
    end

    test "a stretch declared lost is not counted, and one that is a ceiling makes the count an estimate" do
      commits = %{@root => {0, 1}}
      exact = ConsumerMarks.view([range(@root, [])], %{@root => [lost(sealed(0, 10, 10), [{4, 3, :exact}])]})
      assert records(exact, commits, %{}) == %{count: 6, estimate: false}

      ceiling = ConsumerMarks.view([range(@root, [])], %{@root => [lost(sealed(0, 10, 10), [{4, 3, :upper_bound}])]})
      assert records(ceiling, commits, %{}) == %{count: 6, estimate: true}
      # past the lost stretch it says nothing about what is left
      assert records(ceiling, %{@root => {0, 7}}, %{}) == %{count: 3, estimate: false}
    end

    test "what is unread in an ancestor is an estimate for a child, and not for a reader still in it" do
      tails = %{@left => {5, 9}, @right => {0, 2}}
      left = reader(split(), @left)
      assert records(left, %{@left => {0, 4}}, tails) == %{count: 6 + 5 + 4, estimate: true}
      assert records(left, %{@left => {1, 5}}, tails) == %{count: 4, estimate: false}
      assert records(reader(split(), @root), %{@root => {0, 4}}, tails) == %{count: 6, estimate: false}
    end

    test "what is unread in an ancestor is exact for a range that merged all of it back" do
      [a, b, merged] = [{"t", 3}, {"t", 4}, {"t", 5}]

      # the left child split again, and its two halves merged: the merged range has the left child's keys
      ranges = [
        range(@root, []),
        range(@left, [@root]),
        range(@right, [@root]),
        range(a, [@root, @left]),
        range(b, [@root, @left], %{key_start: 4, key_end: 8}),
        range(merged, [@root, @left, a, b], %{key_start: 0, key_end: 8})
      ]

      sealed = for id <- [@root, @left, a, b], into: %{}, do: {id, [sealed(0, 10, 10)]}
      view = ConsumerMarks.view(ranges, sealed)
      mine = reader(view, merged)

      # the right child reads the root too, and nobody else the left child and its halves
      assert records(mine, %{merged => {0, 4}}, %{}) == %{count: 36, estimate: true}
      assert records(mine, %{merged => {1, 4}}, %{}) == %{count: 26, estimate: false}
      # one half alone has half of the left child, and a topic's readers together have all of every range
      assert records(reader(view, a), %{a => {1, 4}}, %{}) == %{count: 16, estimate: true}
      assert records(view, %{@root => {0, 4}}, %{}, :own) == %{count: 36, estimate: false}
      # a range the metadata does not have is shared for all it says
      gone = ConsumerMarks.view([range(@left, [@root])], %{@root => [sealed(0, 10, 10)]})
      assert records(gone, %{@left => {0, 4}}, %{}) == %{count: 6, estimate: true}
    end

    test "an unknown end makes the count unknown only for a reader that needs the range" do
      tails = %{@left => {5, :unknown}, @right => {0, 2}}
      assert records(reader(split(), @left), %{@left => {1, 5}}, tails) == :unknown
      assert records(reader(split(), @right), %{@right => {1, 0}}, tails) == %{count: 2, estimate: false}
      assert records(split(), %{@left => {1, 5}}, tails, :own) == :unknown
    end

    test "a topic's own count takes each ancestor record once, and is short of what an idle sibling had left" do
      tails = %{@left => {5, 5}, @right => {0, 0}}
      assert records(split(), %{@root => {0, 4}}, tails, :own).count == 6 + 5
      # right has yet to read its share of the 6 the root had left, and the control plane no longer says so
      assert records(split(), %{@left => {1, 5}}, tails, :own).count == 0
      assert records(split(), %{@left => {1, 5}}, tails, :lineage).count == 10
    end
  end

  describe "first_unread/4" do
    defp first(view, id, position, tails) do
      [reader] = Enum.filter(view.ranges, &(&1.id == id))
      ConsumerMarks.first_unread(view, reader, marks(%{view | readers: [reader]}, %{id => position}), tails)
    end

    test "goes through the history in order, the active segment last" do
      tails = %{@left => {5, 9}}
      assert first(split(), @left, {0, 2}, tails) == {@root, 2}
      assert first(split(), @left, {1, 0}, tails) == {@left, 0}
      assert first(split(), @left, {1, 5}, tails) == {@left, 5}
      assert first(split(), @left, {1, 9}, tails) == nil
      assert first(split(), @left, {1, 5}, %{@left => {5, :unknown}}) == nil
      assert first(split(), @left, {1, 3}, %{@left => {5, :unknown}}) == {@left, 3}
    end

    test "steps over what was purged, expired or declared lost" do
      purged = split(%{logical_start: 7})
      assert first(purged, @left, {0, 0}, %{}) == {@root, 7}

      view = ConsumerMarks.view([range(@root, [])], %{@root => [lost(sealed(5, 10, 10), [{5, 3, :exact}])]})
      assert first(view, @root, {0, 0}, %{}) == {@root, 8}
      assert first(view, @root, {0, 0}, %{@root => {15, 20}}) == {@root, 8}
      assert first(ConsumerMarks.view([range(@root, [])], %{}), @root, {0, 0}, %{@root => {50, 60}}) == {@root, 50}
    end
  end

  # A range as the log holds it: its offsets in sealed segments and an active tail, some of them lost when their
  # segment sealed, some removed by retention or purged. Every count is checked against one record at a time.
  describe "counting against the records themselves" do
    use ExUnitProperties

    defp source_gen do
      gen all(
            lengths <- list_of(integer(1..8), max_length: 4),
            tail <- integer(0..8),
            expired <- integer(0..2),
            start <- integer(0..12),
            holes <- list_of({integer(0..40), integer(1..3), member_of([:exact, :upper_bound])}, max_length: 3)
          ) do
        %{lengths: lengths, tail: tail, expired: expired, start: start, holes: holes}
      end
    end

    # The metadata of one range and the offsets of the records it still serves. `tail?` is false for a range
    # that split, which has no active segment.
    defp build(id, parents, source, tail?) do
      {segments, sealed_end} =
        Enum.map_reduce(source.lengths, 0, fn length, start ->
          holes =
            for {at, count, bound} <- Enum.sort(source.holes), at >= start, at < start + length do
              {at, min(count, start + length - at), bound}
            end

          {lost(sealed(start, length, length), apart(holes)), start + length}
        end)

      kept = Enum.drop(segments, source.expired)
      range_end = if tail?, do: sealed_end + source.tail, else: sealed_end
      logical_start = min(source.start, range_end)
      holes = Enum.flat_map(kept, & &1.lost)

      offsets =
        Enum.flat_map(kept, &Enum.to_list(&1.start_offset..(&1.start_offset + &1.length - 1))) ++
          if(tail?, do: Enum.to_list(sealed_end..(range_end - 1)//1), else: [])

      %{
        range: range(id, parents, %{logical_start: logical_start}),
        sealed: {id, kept},
        tails: if(tail?, do: %{id => {sealed_end, range_end}}, else: %{}),
        end: range_end,
        ceiling?: Enum.any?(holes, &(elem(&1, 2) == :upper_bound)),
        records: Enum.filter(offsets, &(&1 >= logical_start and Holes.next_readable(&1, holes) == &1))
      }
    end

    # Holes that overlap or touch are dropped: a seal declares none (`Malachi.Log.Holes.valid?/3`).
    defp apart(holes) do
      holes
      |> Enum.reduce([], fn
        {at, _, _}, [{before, count, _} | _] = acc when at <= before + count -> acc
        hole, acc -> [hole | acc]
      end)
      |> Enum.reverse()
    end

    defp view_of(built), do: ConsumerMarks.view(Enum.map(built, & &1.range), Map.new(built, & &1.sealed))
    defp tails_of(built), do: built |> Enum.map(& &1.tails) |> Enum.reduce(%{}, &Map.merge/2)

    property "a range that never split counts exactly the records left in it" do
      check all(source <- source_gen(), at <- integer(0..45)) do
        root = build(@root, [], source, true)
        left = Enum.count(root.records, &(&1 >= at))
        counted = records(view_of([root]), %{@root => {0, at}}, root.tails)

        assert counted.count == left
        if not root.ceiling?, do: assert(counted == %{count: left, estimate: false})

        assert first(view_of([root]), @root, {0, at}, root.tails) ==
                 (case Enum.find(root.records, &(&1 >= at)) do
                    nil -> nil
                    offset -> {@root, offset}
                  end)
      end
    end

    property "a child is never counted below what it has left, and a topic's own count takes no record twice" do
      check all(
              [root, left, right] <- fixed_list([source_gen(), source_gen(), source_gen()]),
              left_at <- {integer(0..1), integer(0..40)},
              right_at <- {integer(0..1), integer(0..40)},
              # whose key slice each record of the root falls in
              owners <- list_of(member_of([@left, @right]), length: 60)
            ) do
        root = build(@root, [], root, false)
        left = build(@left, [@root], left, true)
        right = build(@right, [@root], right, true)
        built = [root, left, right]
        view = view_of(built)

        for {child, {index, offset}} <- [{left, left_at}, {right, right_at}] do
          own = Enum.count(child.records, &(index == 0 or &1 >= offset))

          mine =
            Enum.count(root.records, &(index == 0 and &1 >= offset and Enum.at(owners, &1) == child.range.id))

          counted = records(reader(view, child.range.id), %{child.range.id => {index, offset}}, tails_of(built))
          assert counted.count >= own + mine
          if counted.count != own + mine, do: assert(counted.estimate)
        end

        for commits <- [%{}, %{@left => left_at}, %{@left => left_at, @right => right_at}] do
          total = built |> Enum.map(&length(&1.records)) |> Enum.sum()
          assert records(view, commits, tails_of(built), :own).count <= total
        end
      end
    end

    property "a merged range is never counted below what is left of both parents" do
      check all(
              [left, right, merged] <- fixed_list([source_gen(), source_gen(), source_gen()]),
              index <- integer(0..2),
              offset <- integer(0..40)
            ) do
        built = [
          build(@left, [], left, false),
          build(@right, [], right, false),
          build(@root, [@left, @right], merged, true)
        ]

        # every record of both parents is the merged range's own to read, so the count is exact
        left =
          built
          |> Enum.with_index()
          |> Enum.map(fn {source, at} ->
            Enum.count(source.records, &(at > index or (at == index and &1 >= offset)))
          end)
          |> Enum.sum()

        counted = records(reader(view_of(built), @root), %{@root => {index, offset}}, tails_of(built))
        assert counted.count == left
        if not Enum.any?(built, & &1.ceiling?), do: refute(counted.estimate)
      end
    end
  end

  # The control plane prunes what a group committed in a range that split or merged at its next commit on any
  # range of the topic, so these go through it instead of naming the commits.
  describe "a group that commits elsewhere after a range split or merged" do
    defp apply!(state, command) do
      {state, reply} = Metadata.apply(state, command, 1)
      refute match?({:error, _}, reply)
      {state, reply}
    end

    defp seal(state, range_id, length) do
      {state, _} = apply!(state, {:register_segment, range_id, {range_id, 0}, [:b1], 0})
      {state, _} = apply!(state, {:seal_segment, {range_id, 0}, length, length, 1})
      state
    end

    defp commit(state, range_id, position) do
      {state, :ok} = apply!(state, {:commit_offset, "g", "t", %{range_id => position}, Bitwise.bsl(1, 32)})
      state
    end

    defp topic do
      {state, {:ok, root}} = apply!(Metadata.new(), {:create_topic, "t", 4})
      {state, {:ok, 1}} = apply!(state, {:open_group, "g", "t"})
      {seal(state, root, 10), root}
    end

    defp behind(state) do
      ranges = Metadata.ranges_of_topic(state, "t")
      view = ConsumerMarks.view(ranges, Map.new(ranges, &{&1.id, Metadata.segments_of_range(state, &1.id)}))
      view |> unread(Metadata.last_positions(state, "g", "t"), :own) |> ConsumerMarks.total_bytes()
    end

    # a root split in two, its left child read to `left_at` of 5, then split as well
    defp left_split(left_at) do
      {state, root} = topic()
      {state, {:ok, left, right}} = apply!(state, {:split_range, root})
      state = state |> seal(left, 5) |> commit(left, {1, left_at}) |> commit(right, {1, 0})
      {state, {:ok, grandchild, _other}} = apply!(state, {:split_range, left})
      %{state: state, left: left, right: right, grandchild: grandchild}
    end

    test "is as far behind as it was, whether it had read everything or not" do
      for {left_at, left_over} <- [{5, 0}, {3, 2}] do
        %{state: state, left: left, right: right} = left_split(left_at)
        assert behind(state) == left_over

        state = commit(state, right, {1, 0})
        refute is_map_key(Metadata.committed_offsets(state, "g", "t"), left)
        assert behind(state) == left_over
        assert behind(commit(state, right, {1, 0})) == left_over
      end
    end

    test "is measured by its commit in the child from then on, and nothing of the old position is kept" do
      %{state: state, left: left, right: right, grandchild: grandchild} = left_split(3)
      state = commit(state, right, {1, 0})
      assert Metadata.last_positions(state, "g", "t") == %{left => {1, 3}, right => {1, 0}}

      state = commit(state, grandchild, {1, 4})
      assert Metadata.last_positions(state, "g", "t") == %{right => {1, 0}, grandchild => {1, 4}}
      refute is_map_key(Metadata.group_fence(state, "g", "t"), :left_at)
      assert behind(state) == 1
    end

    test "counts a late commit on the range that split itself" do
      {state, root} = topic()
      {state, {:ok, left, _right}} = apply!(commit(state, root, {0, 4}), {:split_range, root})

      state = commit(state, root, {0, 10})
      assert Metadata.committed_offsets(state, "g", "t") == %{}
      assert behind(state) == 0

      # one that comes after the group moved on to a child says nothing anymore
      state = state |> commit(left, {0, 10}) |> commit(root, {0, 4})
      assert Metadata.last_positions(state, "g", "t") == %{left => {0, 10}}
    end

    test "keeps a position per branch when two ranges it read merged" do
      {state, root} = topic()
      {state, {:ok, left, right}} = apply!(state, {:split_range, root})
      {state, {:ok, a, b}} = apply!(state, {:split_range, left})
      state = state |> seal(a, 3) |> seal(b, 3) |> commit(a, {2, 3}) |> commit(b, {2, 1}) |> commit(right, {1, 0})
      {state, {:ok, _merged}} = apply!(state, {:merge_ranges, a, b})

      state = commit(state, right, {1, 0})
      assert Metadata.last_positions(state, "g", "t") == %{a => {2, 3}, b => {2, 1}, right => {1, 0}}
      assert behind(state) == 2
    end

    test "keeps no position of a range the topic never had, and goes with the topic" do
      {state, root} = topic()
      state = commit(state, {"t", 99}, {0, 3})
      refute is_map_key(Metadata.group_fence(state, "g", "t"), :left_at)

      {state, {:ok, _left, right}} = apply!(commit(state, root, {0, 4}), {:split_range, root})
      state = commit(state, root, {0, 5})
      assert Metadata.last_positions(state, "g", "t") == %{root => {0, 5}}

      # a vnode split carries it
      {_source, export} = Metadata.extract_topic(state, "t")
      moved = Metadata.insert_topic(Metadata.new(), export)
      assert Metadata.last_positions(moved, "g", "t") == %{root => {0, 5}}
      assert Metadata.last_positions(commit(moved, right, {1, 0}), "g", "t") == %{right => {1, 0}}

      {state, :ok} = apply!(state, {:retire_topic, "t"})
      assert Metadata.last_positions(state, "g", "t") == %{}
    end
  end

  test "total_bytes/1 sums every range" do
    assert ConsumerMarks.total_bytes(unread(split(), %{}, :lineage)) == 150
    assert ConsumerMarks.total_bytes(%{}) == 0
  end
end
