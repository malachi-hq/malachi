defmodule Malachi.RecordScan.MergeTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.Log.Record
  alias Malachi.RecordScan.Merge

  # A topic as the tests model it: each range by its sequence number, with its ancestors (all of them, as
  # the control plane holds them), whether it is still active, its records in offset order, and where it
  # ends (its next offset, which can be past its last record: offsets may have holes).
  defmodule Topic do
    @moduledoc false
    defstruct ranges: %{}, next_seq: 0

    def new(roots) do
      Enum.reduce(roots, %__MODULE__{}, fn records, topic -> add(topic, [], records) end)
    end

    def add(topic, parents, records) do
      range = %{parents: parents, active: true, records: records, end: end_of(records)}
      %{topic | ranges: Map.put(topic.ranges, topic.next_seq, range), next_seq: topic.next_seq + 1}
    end

    def split(topic, seq, left, right) do
      parent = Map.fetch!(topic.ranges, seq)
      lineage = parent.parents ++ [seq]
      topic = put_in(topic.ranges[seq].active, false)
      topic |> add(lineage, left) |> add(lineage, right)
    end

    def merge(topic, a, b, records) do
      lineage = Enum.uniq(topic.ranges[a].parents ++ topic.ranges[b].parents ++ [a, b])

      topic =
        topic |> put_in([Access.key(:ranges), a, :active], false) |> put_in([Access.key(:ranges), b, :active], false)

      add(topic, lineage, records)
    end

    def append(topic, seq, records) do
      update_in(topic.ranges[seq], fn range ->
        records = range.records ++ records
        %{range | records: records, end: max(range.end, end_of(records))}
      end)
    end

    def active(topic), do: for({seq, %{active: true}} <- topic.ranges, do: seq)
    def graph(topic), do: Map.new(topic.ranges, fn {seq, range} -> {seq, range.parents} end)

    def starts(topic, :forward), do: Map.new(topic.ranges, fn {seq, _} -> {seq, %{at: 0, seeking: false}} end)

    def starts(topic, :backward),
      do: Map.new(topic.ranges, fn {seq, range} -> {seq, %{at: range.end, seeking: false}} end)

    def records(topic), do: for({seq, range} <- topic.ranges, record <- range.records, do: {seq, record.offset})

    defp end_of([]), do: 0
    defp end_of(records), do: List.last(records).offset + 1
  end

  # Drives a merge the way the reader does, reading pages of `page` records from the modelled topic and
  # keeping those `keep?` accepts. After `steps` steps (records, seams and reads alike) it stops at the next
  # read, as the reader's budget does: never between a read and the records it brought, and never before it
  # made progress (see `Malachi.RecordScan.Merge`). Answers what it handed out and how it ended:
  # `:exhausted`, or `{:stopped, merge}` when it stopped.
  defp drive(merge, topic, opts) do
    page = Keyword.get(opts, :page, 3)
    keep? = Keyword.get(opts, :keep, fn _record -> true end)
    steps = Keyword.get(opts, :steps, :infinity)
    drive(merge, topic, {page, keep?}, steps, false, [])
  end

  defp drive(merge, topic, reading, steps, progressed?, out) do
    case Merge.next(merge) do
      :exhausted ->
        {Enum.reverse(out), :exhausted}

      {:need, _seqs} when progressed? and steps != :infinity and steps <= 0 ->
        {Enum.reverse(out), {:stopped, merge}}

      {:need, seqs} ->
        {page, keep?} = reading
        read = Enum.reduce(seqs, merge, &read(&2, &1, topic, page, keep?))
        moved? = Merge.positions(read) != Merge.positions(merge)
        drive(read, topic, reading, dec(steps), progressed? or moved?, out)

      {:record, seq, record, merge} ->
        drive(merge, topic, reading, dec(steps), true, [{:record, seq, record.offset} | out])

      {:seam, seq, opened, merge} ->
        drive(merge, topic, reading, dec(steps), true, [{:seam, seq, opened} | out])
    end
  end

  defp dec(:infinity), do: :infinity
  defp dec(steps), do: steps - 1

  defp read(merge, seq, topic, page, keep?) do
    range = Map.fetch!(topic.ranges, seq)
    %{at: at} = Merge.positions(merge) |> Map.fetch!(seq)

    case merge.direction do
      :forward ->
        records = range.records |> Enum.filter(&(&1.offset >= at)) |> Enum.take(page)
        next = if records == [], do: max(at, range.end), else: List.last(records).offset + 1

        status =
          cond do
            records != [] and next < range.end -> :more
            range.active -> :caught_up
            true -> :end
          end

        Merge.put_page(merge, seq, Enum.filter(records, keep?), %{at: next, seeking: false}, status)

      :backward ->
        records = range.records |> Enum.filter(&(&1.offset < at)) |> Enum.take(-page) |> Enum.reverse()
        next = if records == [], do: 0, else: List.last(records).offset
        status = if next == 0 or not Enum.any?(range.records, &(&1.offset < next)), do: :end, else: :more
        Merge.put_page(merge, seq, Enum.filter(records, keep?), %{at: next, seeking: false}, status)
    end
  end

  defp records_out(out), do: for({:record, seq, offset} <- out, do: {seq, offset})

  defp record(offset, timestamp), do: %Record{offset: offset, timestamp: timestamp, key: "k#{offset}", value: "v"}

  defp records(spec), do: Enum.map(spec, fn {offset, timestamp} -> record(offset, timestamp) end)

  describe "a single range" do
    test "hands its records out in offset order and is exhausted at the end of an active range" do
      topic = Topic.new([records([{0, 5}, {1, 3}, {4, 9}])])
      merge = Merge.new(:forward, Topic.graph(topic), Topic.starts(topic, :forward))

      assert {out, :exhausted} = drive(merge, topic, page: 2)
      assert records_out(out) == [{0, 0}, {0, 1}, {0, 4}]
    end

    test "reads backwards from its end, newest first" do
      topic = Topic.new([records([{0, 1}, {1, 2}, {2, 3}])])
      merge = Merge.new(:backward, Topic.graph(topic), Topic.starts(topic, :backward))

      assert {out, :exhausted} = drive(merge, topic, page: 2)
      assert records_out(out) == [{0, 2}, {0, 1}, {0, 0}]
      assert {:seam, 0, []} in out
    end

    test "an empty active range is exhausted without handing anything out" do
      topic = Topic.new([[]])
      merge = Merge.new(:forward, Topic.graph(topic), Topic.starts(topic, :forward))

      assert {[], :exhausted} = drive(merge, topic, [])
      assert Merge.positions(merge) == %{0 => %{at: 0, seeking: false}}
    end
  end

  describe "a split" do
    setup do
      topic =
        [records([{0, 10}, {1, 20}])]
        |> Topic.new()
        |> Topic.split(0, records([{0, 15}, {1, 30}]), records([{0, 25}]))

      %{topic: topic}
    end

    test "reads the parent once and before its children, with a seam naming them", %{topic: topic} do
      merge = Merge.new(:forward, Topic.graph(topic), Topic.starts(topic, :forward))

      assert {out, :exhausted} = drive(merge, topic, page: 5)

      assert out == [
               {:record, 0, 0},
               {:record, 0, 1},
               {:seam, 0, [1, 2]},
               {:record, 1, 0},
               {:record, 2, 0},
               {:record, 1, 1}
             ]
    end

    test "backwards reads the children first, newest first, then the parent", %{topic: topic} do
      merge = Merge.new(:backward, Topic.graph(topic), Topic.starts(topic, :backward))

      assert {out, :exhausted} = drive(merge, topic, page: 5)
      assert records_out(out) == [{1, 1}, {2, 0}, {1, 0}, {0, 1}, {0, 0}]
      assert {:seam, 2, [0]} in out or {:seam, 1, [0]} in out
    end

    test "a child does not open while its parent still has records", %{topic: topic} do
      merge = Merge.new(:forward, Topic.graph(topic), Topic.starts(topic, :forward))
      assert Merge.open(merge) == [0]
      assert {:need, [0]} = Merge.next(merge)
    end
  end

  test "a merge child waits for both parents and two levels below wait for the level between" do
    topic =
      [records([{0, 1}]), records([{0, 2}])]
      |> Topic.new()
      |> Topic.merge(0, 1, records([{0, 3}]))
      |> Topic.split(2, records([{0, 4}]), records([{0, 5}]))

    merge = Merge.new(:forward, Topic.graph(topic), Topic.starts(topic, :forward))
    assert {out, :exhausted} = drive(merge, topic, page: 1)

    assert out == [
             {:record, 0, 0},
             {:seam, 0, []},
             {:record, 1, 0},
             {:seam, 1, [2]},
             {:record, 2, 0},
             {:seam, 2, [3, 4]},
             {:record, 3, 0},
             {:record, 4, 0}
           ]
  end

  test "interleaves by timestamp, keeping each range's own order even when its clock goes back" do
    topic = Topic.new([records([{0, 5}, {1, 1}]), records([{0, 3}])])
    merge = Merge.new(:forward, Topic.graph(topic), Topic.starts(topic, :forward))

    assert {out, :exhausted} = drive(merge, topic, page: 2)
    assert records_out(out) == [{1, 0}, {0, 0}, {0, 1}]
  end

  test "a range that is waiting to be read holds the others back" do
    topic = Topic.new([records([{0, 1}]), records([{0, 2}])])
    merge = Merge.new(:forward, Topic.graph(topic), Topic.starts(topic, :forward))
    merge = Merge.put_page(merge, 0, records([{0, 1}]), %{at: 1, seeking: false}, :caught_up)

    assert {:need, [1]} = Merge.next(merge)
  end

  test "past max_open the ranges wait in order, and one takes the place of a range that caught up" do
    topic = Topic.new([records([{0, 3}]), records([{0, 2}]), records([{0, 1}])])
    merge = Merge.new(:forward, Topic.graph(topic), Topic.starts(topic, :forward), max_open: 2)

    assert {:need, [0, 1]} = Merge.next(merge)
    assert {out, :exhausted} = drive(merge, topic, page: 1)
    assert records_out(out) == [{1, 0}, {2, 0}, {0, 0}]
  end

  test "positions name the first record still waiting, so a resume reads it again" do
    topic = Topic.new([records([{0, 1}, {1, 2}, {2, 3}])])
    merge = Merge.new(:forward, Topic.graph(topic), Topic.starts(topic, :forward))
    merge = Merge.put_page(merge, 0, records([{0, 1}, {2, 3}]), %{at: 3, seeking: false}, :caught_up)
    assert {:record, 0, _record, merge} = Merge.next(merge)
    assert Merge.positions(merge) == %{0 => %{at: 2, seeking: false}}

    backward = Merge.new(:backward, Topic.graph(topic), Topic.starts(topic, :backward))
    backward = Merge.put_page(backward, 0, records([{2, 3}, {1, 2}]), %{at: 1, seeking: false}, :more)
    assert {:record, 0, _record, backward} = Merge.next(backward)
    assert Merge.positions(backward) == %{0 => %{at: 2, seeking: false}}
  end

  test "a page that kept nothing still moves the position, and a range still seeking says so" do
    topic = Topic.new([records([{0, 1}])])
    merge = Merge.new(:forward, Topic.graph(topic), Topic.starts(topic, :forward))
    merge = Merge.put_page(merge, 0, [], %{at: 7, seeking: true}, :more)
    assert Merge.positions(merge) == %{0 => %{at: 7, seeking: true}}
  end

  test "wake reads a caught up range again, and leaves any other one as it was" do
    topic = Topic.new([records([{0, 1}])])
    merge = Merge.new(:forward, Topic.graph(topic), Topic.starts(topic, :forward))
    merge = Merge.put_page(merge, 0, [], %{at: 1, seeking: false}, :caught_up)
    assert Merge.next(merge) == :exhausted
    assert {:need, [0]} = merge |> Merge.wake(0) |> Merge.next()
    assert Merge.wake(merge, 9) == Merge.wake(merge, 9)

    more =
      Merge.put_page(
        Merge.new(:forward, %{0 => []}, %{0 => %{at: 0, seeking: false}}),
        0,
        [],
        %{at: 0, seeking: false},
        :more
      )

    assert Merge.wake(more, 0) == more
  end

  test "put_page refuses a range that is not open, or whose last page is still being handed out" do
    topic = [records([{0, 1}])] |> Topic.new() |> Topic.split(0, [], [])
    merge = Merge.new(:forward, Topic.graph(topic), Topic.starts(topic, :forward))
    assert_raise ArgumentError, fn -> Merge.put_page(merge, 1, [], %{at: 0, seeking: false}, :more) end

    merge = Merge.put_page(merge, 0, records([{0, 1}]), %{at: 1, seeking: false}, :end)
    assert_raise ArgumentError, fn -> Merge.put_page(merge, 0, [], %{at: 1, seeking: false}, :end) end
  end

  describe "resume" do
    test "a split after the search stopped is read from the parent's end into the children" do
      topic = Topic.new([records([{0, 1}])])
      merge = Merge.new(:forward, Topic.graph(topic), Topic.starts(topic, :forward))
      {[], {:stopped, stopped}} = drive_until_exhausted(merge, topic)
      positions = Merge.positions(stopped)
      assert positions == %{0 => %{at: 1, seeking: false}}

      topic = topic |> Topic.append(0, records([{1, 2}])) |> Topic.split(0, records([{0, 3}]), [])
      resumed = Merge.resume(:forward, Topic.graph(topic), Topic.starts(topic, :forward), positions)

      assert {out, :exhausted} = drive(resumed, topic, [])
      assert out == [{:record, 0, 1}, {:seam, 0, [1, 2]}, {:record, 1, 0}]

      assert {:need, [1, 2]} =
               resumed
               |> Merge.put_page(0, [], %{at: 2, seeking: false}, :end)
               |> Merge.next()
               |> elem(3)
               |> Merge.next()
    end

    test "a merge child whose one parent was done before the stop opens once the other is" do
      topic =
        [records([{0, 1}]), records([{0, 2}, {1, 3}])]
        |> Topic.new()
        |> Topic.merge(0, 1, records([{0, 4}]))

      merge = Merge.new(:forward, Topic.graph(topic), Topic.starts(topic, :forward))
      {_out, {:stopped, stopped}} = drive(merge, topic, steps: 4, page: 1)
      positions = Merge.positions(stopped)
      refute Map.has_key?(positions, 0)

      resumed = Merge.resume(:forward, Topic.graph(topic), Topic.starts(topic, :forward), positions)
      assert {out, :exhausted} = drive(resumed, topic, page: 1)
      assert List.last(records_out(out)) == {2, 0}
    end

    test "drops a range the topic no longer has, and a backward search ignores ranges created since" do
      topic = Topic.new([records([{0, 1}])])

      resumed =
        Merge.resume(:forward, Topic.graph(topic), Topic.starts(topic, :forward), %{
          0 => %{at: 1, seeking: false},
          7 => %{at: 0, seeking: false}
        })

      assert Merge.open(resumed) == [0]

      positions = %{0 => %{at: 1, seeking: false}}
      topic = Topic.split(topic, 0, records([{0, 9}]), [])
      resumed = Merge.resume(:backward, Topic.graph(topic), Topic.starts(topic, :backward), positions)
      assert {out, :exhausted} = drive(resumed, topic, [])
      assert records_out(out) == [{0, 0}]
    end
  end

  # A topic built by random splits and merges, with records of random timestamps and offsets with holes.
  defp topic_gen do
    gen all(
          roots <- integer(1..3),
          operations <- list_of(tuple({member_of([:split, :merge]), integer(0..20), integer(0..20)}), max_length: 6),
          seed <- integer()
        ) do
      :rand.seed(:exsss, {seed, seed, seed})
      topic = Topic.new(for _ <- 1..roots, do: random_records())

      Enum.reduce(operations, topic, fn {operation, a, b}, topic ->
        active = Topic.active(topic)
        pick = fn index -> Enum.at(active, rem(index, length(active))) end

        if operation == :merge and pick.(a) != pick.(b),
          do: Topic.merge(topic, pick.(a), pick.(b), random_records()),
          else: Topic.split(topic, pick.(a), random_records(), random_records())
      end)
    end
  end

  defp random_records do
    count = :rand.uniform(5) - 1

    {records, _offset} =
      Enum.map_reduce(1..count//1, 0, fn _, offset ->
        offset = offset + :rand.uniform(2) - 1
        {record(offset, :rand.uniform(30)), offset + 1}
      end)

    records
  end

  defp run(direction, topic, opts) do
    merge = Merge.new(direction, Topic.graph(topic), Topic.starts(topic, direction), Keyword.take(opts, [:max_open]))
    drive(merge, topic, opts)
  end

  # Stops after `every` steps and resumes from the positions alone, until the search is exhausted.
  defp run_interrupted(direction, topic, every, opts) do
    starts = Topic.starts(topic, direction)
    merge = Merge.new(direction, Topic.graph(topic), starts, Keyword.take(opts, [:max_open]))
    run_interrupted(merge, direction, topic, starts, every, opts, [], 0)
  end

  defp run_interrupted(merge, direction, topic, starts, every, opts, out, rounds) do
    case drive(merge, topic, Keyword.put(opts, :steps, every)) do
      {more, :exhausted} ->
        {out ++ more, rounds}

      {more, {:stopped, stopped}} ->
        resumed =
          Merge.resume(direction, Topic.graph(topic), starts, Merge.positions(stopped), Keyword.take(opts, [:max_open]))

        run_interrupted(resumed, direction, topic, starts, every, opts, out ++ more, rounds + 1)
    end
  end

  property "stopping anywhere and resuming gives the sequence of the search that never stopped" do
    check all(
            topic <- topic_gen(),
            direction <- member_of([:forward, :backward]),
            page <- integer(1..4),
            every <- integer(1..6),
            max_open <- integer(1..3)
          ) do
      opts = [page: page, max_open: max_open]
      {continuous, :exhausted} = run(direction, topic, opts)
      {interrupted, _rounds} = run_interrupted(direction, topic, every, opts)

      assert records_out(interrupted) == records_out(continuous)
    end
  end

  property "a whole search hands out every record of every range once, and keeps each range's order" do
    check all(topic <- topic_gen(), direction <- member_of([:forward, :backward]), page <- integer(1..4)) do
      {out, :exhausted} = run(direction, topic, page: page)
      delivered = records_out(out)

      assert Enum.sort(delivered) == Enum.sort(Topic.records(topic))
      assert Enum.uniq(delivered) == delivered

      for {seq, _range} <- topic.ranges do
        offsets = for {^seq, offset} <- delivered, do: offset
        assert offsets == if(direction == :forward, do: Enum.sort(offsets), else: Enum.sort(offsets, :desc))
      end
    end
  end

  property "forwards, every ancestor's records come before any of its descendants'" do
    check all(topic <- topic_gen(), page <- integer(1..4)) do
      {out, :exhausted} = run(:forward, topic, page: page)
      index = out |> records_out() |> Enum.with_index() |> Enum.group_by(fn {{seq, _}, _} -> seq end, &elem(&1, 1))

      for {seq, range} <- topic.ranges,
          parent <- range.parents,
          Map.has_key?(index, seq),
          Map.has_key?(index, parent) do
        assert Enum.max(index[parent]) < Enum.min(index[seq])
      end
    end
  end

  property "a filter that keeps nothing still reaches the end, however small each request is" do
    check all(topic <- topic_gen(), direction <- member_of([:forward, :backward]), every <- integer(1..3)) do
      {out, rounds} = run_interrupted(direction, topic, every, page: 1, keep: fn _record -> false end)

      assert records_out(out) == []
      total = topic |> Topic.records() |> length()
      assert rounds <= 4 * (total + 2 * map_size(topic.ranges)) + 2
    end
  end

  property "the history changing between stop and resume loses nothing and repeats nothing" do
    check all(
            topic <- topic_gen(),
            every <- integer(1..5),
            splits <- list_of(integer(0..20), max_length: 3),
            extra <- list_of(integer(0..20), max_length: 3)
          ) do
      starts = Topic.starts(topic, :forward)
      merge = Merge.new(:forward, Topic.graph(topic), starts)

      {first, ending} = drive(merge, topic, steps: every)

      changed =
        topic
        |> then(fn topic -> Enum.reduce(extra, topic, &append_one(&2, &1)) end)
        |> then(fn topic -> Enum.reduce(splits, topic, &split_one(&2, &1)) end)

      rest =
        case ending do
          :exhausted ->
            resumed =
              Merge.resume(
                :forward,
                Topic.graph(changed),
                Topic.starts(changed, :forward),
                Merge.positions(merge_after(merge, topic, first))
              )

            elem(drive(resumed, changed, []), 0)

          {:stopped, stopped} ->
            resumed =
              Merge.resume(:forward, Topic.graph(changed), Topic.starts(changed, :forward), Merge.positions(stopped))

            elem(drive(resumed, changed, []), 0)
        end

      delivered = records_out(first ++ rest)
      assert Enum.uniq(delivered) == delivered
      assert Enum.sort(delivered) == Enum.sort(Topic.records(changed))
    end
  end

  # The merge a search that was exhausted in its first request ended with.
  defp merge_after(merge, topic, _out) do
    {_out, {:stopped, stopped}} = drive_until_exhausted(merge, topic)
    stopped
  end

  defp drive_until_exhausted(merge, topic) do
    case Merge.next(merge) do
      :exhausted -> {[], {:stopped, merge}}
      {:need, seqs} -> drive_until_exhausted(Enum.reduce(seqs, merge, &read(&2, &1, topic, 3, fn _ -> true end)), topic)
      {_kind, _seq, _value, merge} -> drive_until_exhausted(merge, topic)
    end
  end

  defp append_one(topic, index) do
    active = Topic.active(topic)
    seq = Enum.at(active, rem(index, length(active)))
    range = topic.ranges[seq]
    Topic.append(topic, seq, [record(range.end, index)])
  end

  defp split_one(topic, index) do
    active = Topic.active(topic)
    Topic.split(topic, Enum.at(active, rem(index, length(active))), [record(0, index)], [])
  end
end
