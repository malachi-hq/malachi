defmodule Malachi.Console.GroupsViewTest do
  use ExUnit.Case, async: true

  alias Malachi.Console.GroupsView
  alias Malachi.Metadata
  alias Malachi.Position
  alias Malachi.RangeHistory
  alias Malachi.RecordScan.Lookup

  defp apply!(state, command) do
    {state, reply} = Metadata.apply(state, command)
    assert reply == :ok or elem(reply, 0) == :ok, "#{inspect(command)}: #{inspect(reply)}"
    state
  end

  # "billing" committed on two ranges of "orders" at epoch 2; "audit" never committed.
  defp metadata do
    {state, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "orders", 4})

    state
    |> apply!({:split_range, root})
    |> apply!({:open_group, "billing", "orders"})
    |> apply!({:open_group, "billing", "orders"})
    |> apply!({:commit_offset, "billing", "orders", %{{"orders", 1} => {0, 120}, {"orders", 2} => :start}})
  end

  defp coordinator(group, generation, members),
    do: %{group: group, topic: "orders", generation: generation, members: members}

  defp member(name, ranges), do: %{member: name, idle_ms: 5, ranges: ranges}

  defp fanout(answers), do: %{answers: answers, unanswered: [], unsupported: []}

  test "a group either source knows is listed, with what each knows of it" do
    held = [coordinator("audit", 7, [member("m-1", [{"orders", 1}])])]
    gathered = %{fanout: fanout([{:a@h, %{groups: held, unanswered: 0}}]), metadata: metadata()}

    assert [audit, billing] = GroupsView.groups(gathered)

    assert GroupsView.render_summary(audit) == %{
             "group" => "audit",
             "topic" => "orders",
             "coordinator" => "a@h",
             "generation" => 7,
             "members" => 1,
             "committed_ranges" => 0,
             "epoch" => 0
           }

    assert GroupsView.render_summary(billing) == %{
             "group" => "billing",
             "topic" => "orders",
             "coordinator" => nil,
             "generation" => nil,
             "members" => 0,
             "committed_ranges" => 2,
             "epoch" => 2
           }
  end

  test "a group's detail lists its members' ranges and each range's position, with no standing given" do
    held = [coordinator("billing", 9, [member("m-2", [{"orders", 2}]), member(:m1, [{"orders", 1}])])]
    gathered = %{fanout: fanout([{:a@h, %{groups: held, unanswered: 0}}]), metadata: metadata()}
    [billing] = GroupsView.groups(gathered)
    detail = GroupsView.render_detail(billing, %{}, 0)

    assert detail["members"] == [
             %{"member" => "m-2", "idle_ms" => 5, "ranges" => [2]},
             %{"member" => "m1", "idle_ms" => 5, "ranges" => [1]}
           ]

    assert detail["positions"] == [
             %{
               "range" => 1,
               "at" => "position",
               "source_index" => 0,
               "source_offset" => 120,
               "cursor" => Base.url_encode64(Position.encode({"orders", 1}, {0, 120}), padding: false),
               "behind" => nil,
               "headroom" => nil
             },
             %{
               "range" => 2,
               "at" => "start",
               "source_index" => nil,
               "source_offset" => nil,
               "cursor" => nil,
               "behind" => nil,
               "headroom" => nil
             }
           ]

    assert %{"generation" => 9, "epoch" => 2, "committed_ranges" => 2} = detail
  end

  test "a position's cursor names the record there, which the record routes resolve to its physical range" do
    gathered = %{fanout: fanout([]), metadata: metadata()}
    [billing] = GroupsView.groups(gathered)
    [%{"cursor" => cursor} | _] = GroupsView.render_detail(billing, %{}, 0)["positions"]
    ranges = Metadata.ranges_of_topic(metadata(), "orders")

    # index 0 of range 1's history is the physical range that holds the record
    range = Enum.find(ranges, &(&1.id == {"orders", 1}))
    source = range |> RangeHistory.sources() |> Enum.at(0)
    assert {:ok, %{id: ^source}, 120} = Lookup.resolve("orders", cursor, ranges)
  end

  test "a group no coordinator holds has no members in its detail" do
    gathered = %{fanout: fanout([]), metadata: metadata()}
    assert [billing] = GroupsView.groups(gathered)
    assert %{"members" => [], "coordinator" => nil} = GroupsView.render_detail(billing, %{}, 0)
  end

  test "of two coordinators holding a group the higher generation is current, and a missing one is the lowest" do
    answers = [
      {:a@h, %{groups: [coordinator("g", nil, [])], unanswered: 0}},
      {:b@h, %{groups: [coordinator("g", 4, [member("m", [{"orders", 0}])])], unanswered: 1}},
      {:c@h, %{groups: [coordinator("g", 3, [])], unanswered: 2}}
    ]

    gathered = %{fanout: fanout(answers), metadata: Metadata.new()}
    assert [%{coordinator: %{node: :b@h, generation: 4}}] = GroupsView.groups(gathered)
    assert GroupsView.unanswered_coordinators(fanout(answers)) == 3
  end

  test "a group or a member whose name is not text renders as text, and the listing encodes" do
    held = [coordinator("g" <> <<0xFF>>, 1, [member(<<0xFE>>, [{"orders", 1}])])]
    gathered = %{fanout: fanout([{:a@h, %{groups: held, unanswered: 0}}]), metadata: Metadata.new()}
    [group] = GroupsView.groups(gathered)

    assert %{"group" => "g\uFFFD", "members" => [%{"member" => "\uFFFD"}]} =
             detail = GroupsView.render_detail(group, %{}, 0)

    assert {:ok, _json} = Jason.encode(detail)
  end

  test "a range or member that is not the usual shape still renders" do
    held = [coordinator("odd", 1, [member({:pid, 1}, [:r0])])]
    gathered = %{fanout: fanout([{:a@h, %{groups: held, unanswered: 0}}]), metadata: Metadata.new()}
    [odd] = GroupsView.groups(gathered)
    assert [%{"member" => "{:pid, 1}", "ranges" => ["r0"]}] = GroupsView.render_detail(odd, %{}, 0)["members"]
  end

  describe "standings/4" do
    @root {"orders", 0}
    @left {"orders", 1}

    # "orders" with one sealed segment of 10 records and 100 bytes per entry of `spans`, as `{range, start}`,
    # each named by its entry.
    defp orders(spans, opts \\ []) do
      {state, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "orders", 4})

      # the root takes no segment once it is split
      {of_root, of_children} = Enum.split_with(spans, fn {range, _start} -> range == root end)
      state = seal_all(state, of_root)
      state = if opts[:split], do: apply!(state, {:split_range, root}), else: state
      state = seal_all(state, of_children)

      if starts = opts[:logical_start], do: apply!(state, {:set_range_starts, "orders", starts}), else: state
    end

    defp seal_all(state, spans) do
      Enum.reduce(spans, state, fn {range, start} = id, state ->
        state
        |> apply!({:register_segment, range, id, [:b1], start})
        |> apply!({:seal_segment, id, 10, 100, 1_000})
      end)
    end

    defp standing(metadata, positions, fates \\ %{}) do
      group = %{topic: "orders", positions: positions}
      GroupsView.standings(group, metadata, fates, %{records: %{}, times: %{}})
    end

    defp sealed_behind(bytes),
      do: %{
        records: :unknown,
        sealed_bytes: bytes,
        first_unread_at: nil,
        headroom: %{state: :reserved, reason: nil}
      }

    test "counts what the range's own reader has left, its ancestors' part included" do
      metadata = orders([{@root, 0}, {@left, 0}, {@left, 10}, {{"orders", 2}, 0}], split: true)

      # the sibling's segment is not this reader's, and a range with no commit has no standing
      assert standing(metadata, %{@left => {0, 5}}) == %{@left => sealed_behind(250)}
      assert standing(metadata, %{@left => {1, 5}}) == %{@left => sealed_behind(150)}
      assert standing(metadata, %{@left => {1, 20}}) == %{@left => sealed_behind(0)}
      assert standing(metadata, %{@left => :start}) == %{@left => sealed_behind(300)}
    end

    test "is the worst of what a sweep would do with its unread segments" do
      metadata = orders([{@root, 0}, {@root, 10}, {@root, 20}])
      state = fn fates, at -> standing(metadata, %{@root => {0, at}}, fates)[@root].headroom end

      fates = %{{@root, 0} => :expires, {@root, 10} => :pinned}
      assert state.(fates, 0) == %{state: :unreserved, reason: nil}
      # what it has read does not count
      assert state.(fates, 10) == %{state: :extended, reason: :pin}
      assert state.(fates, 20) == %{state: :reserved, reason: nil}
      assert state.(%{{@root, 0} => :held}, 0) == %{state: :extended, reason: :legal_hold}
    end

    test "is lost when what it still needs is gone, and says whether retention or a purge took it" do
      swept = orders([{@root, 10}])
      assert standing(swept, %{@root => {0, 9}})[@root].headroom == %{state: :lost, reason: :expired}
      assert standing(swept, %{@root => {0, 10}})[@root].headroom == %{state: :reserved, reason: nil}

      purged = orders([{@root, 0}, {@root, 10}], logical_start: %{@root => 5})

      assert %{sealed_bytes: 150, headroom: %{state: :lost, reason: :purged}} =
               standing(purged, %{@root => {0, 4}})[@root]

      assert standing(purged, %{@root => {0, 5}})[@root].headroom.state == :reserved
    end

    test "is not lost when what is gone was past its TTL, and is when anything else went with it" do
      swept = orders([{@root, 10}])
      spanned = fn span -> put_in(swept.ranges[@root][:ttl_span], span) end
      headroom = fn metadata -> standing(metadata, %{@root => {0, 4}})[@root].headroom end
      assert headroom.(spanned.({4, 10})) == %{state: :reserved, reason: nil}
      assert headroom.(spanned.({5, 10})) == %{state: :lost, reason: :expired}
      assert headroom.(spanned.({0, 9})) == %{state: :lost, reason: :expired}
    end

    test "does not call an ancestor with nothing left lost, whether the reader is in it or past it" do
      metadata = orders([{@left, 0}], split: true)
      for at <- [:start, {1, 0}], do: assert(standing(metadata, %{@left => at})[@left].headroom.state == :reserved)
    end

    test "cannot tell a range with no segment left from one the group finished, until another opens" do
      reserved = %{state: :reserved, reason: nil}
      emptied = orders([])
      for at <- [5, 100], do: assert(standing(emptied, %{@root => {0, at}})[@root] == sealed_behind(0))

      opened = apply!(emptied, {:register_segment, @root, "next", [:b1], 100})
      assert standing(opened, %{@root => {0, 5}})[@root].headroom == %{state: :lost, reason: :expired}
      assert standing(opened, %{@root => {0, 100}})[@root].headroom == reserved
    end

    test "carries the group's lag, and has no headroom when the policies could not be read" do
      group = %{topic: "orders", positions: %{@root => {0, 4}}}
      lag = %{records: %{@root => %{count: 9, estimate: false}}, times: %{@root => 500}}

      assert GroupsView.standings(group, orders([{@root, 0}]), nil, lag) == %{
               @root => %{records: %{count: 9, estimate: false}, sealed_bytes: 60, first_unread_at: 500, headroom: nil}
             }
    end

    test "leaves out a position in a range the topic no longer has" do
      assert standing(orders([]), %{{"orders", 9} => {0, 1}}) == %{}
    end
  end

  test "a detail shows the age of the last commit and each range's standing, with the estimate marked" do
    group = %{
      group: "billing",
      topic: "orders",
      coordinator: nil,
      positions: %{{"orders", 1} => {0, 3}, {"orders", 2} => :start},
      epoch: 1,
      last_commit_at: 900
    }

    standing = %{
      records: %{count: 6, estimate: true},
      sealed_bytes: 70,
      first_unread_at: 400,
      headroom: %{state: :extended, reason: :pin}
    }

    standings = %{{"orders", 1} => standing}
    detail = GroupsView.render_detail(group, standings, 1_000)
    assert detail["last_commit_age_ms"] == 100
    assert [first, second] = detail["positions"]

    assert first["behind"] == %{
             "records" => %{"count" => 6, "estimate" => true},
             "sealed_bytes" => %{"count" => 70, "estimate" => true}
           }

    assert first["headroom"] == %{"state" => "extended", "reason" => "pin"}
    assert %{"behind" => nil, "headroom" => nil} = second
    for position <- detail["positions"], do: refute(is_map_key(position, "time_lag_ms"))

    # asked for, it is how long ago the first unread record was produced
    lags = fn standing, now_ms ->
      for position <- GroupsView.render_detail(group, %{{"orders", 1} => standing}, now_ms, true)["positions"],
          do: Map.fetch!(position, "time_lag_ms")
    end

    assert lags.(standing, 1_000) == [600, nil]
    assert lags.(standing, 300) == [0, nil]
    assert lags.(%{standing | records: :unknown}, 1_000) == [600, nil]
    assert lags.(%{standing | records: %{count: 0, estimate: false}}, 1_000) == [nil, nil]
    assert lags.(%{standing | first_unread_at: nil}, 1_000) == [nil, nil]

    unknown = %{standing | records: :unknown, headroom: nil}
    assert [first, _] = GroupsView.render_detail(group, %{{"orders", 1} => unknown}, 1_000)["positions"]
    assert %{"behind" => %{"records" => nil, "sealed_bytes" => %{"count" => 70}}, "headroom" => nil} = first

    # a clock behind the leader's is not a negative age
    assert GroupsView.render_detail(group, standings, 800)["last_commit_age_ms"] == 0
    assert GroupsView.render_detail(%{group | last_commit_at: nil}, %{}, 1_000)["last_commit_age_ms"] == nil
  end
end
