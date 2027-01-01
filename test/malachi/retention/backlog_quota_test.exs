defmodule Malachi.Retention.BacklogQuotaTest do
  # The worker over injected policies, views and clock, each test with its own table; the one the application
  # started is driven by `Malachi.BacklogQuotaTCPTest`.
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias Malachi.Metadata
  alias Malachi.Retention.BacklogQuota
  alias Malachi.Test.PollingHelper
  alias Malachi.Test.UnknownMessages

  doctest BacklogQuota

  @now 1_000_000_000
  @max_age 60_000
  @root {"t", 0}

  setup context do
    table = :"backlog_quota_#{System.unique_integer([:positive])}"
    {:ok, source} = Agent.start_link(fn -> %{policies: {:ok, %{"p" => policy()}}, views: [], asked: []} end)

    if context[:worker] != false do
      start_supervised!(
        {BacklogQuota,
         table: table,
         name: table,
         interval: context[:interval] || 3_600_000,
         clock: fn -> @now end,
         policies: fn -> Agent.get(source, & &1.policies) end,
         views: fn groups ->
           Agent.get_and_update(source, fn state -> {state.views, %{state | asked: [groups | state.asked]}} end)
           |> case do
             fun when is_function(fun) -> fun.()
             views -> views
           end
         end}
      )
    end

    %{table: table, source: source}
  end

  defp policy(overrides \\ %{}) do
    Map.merge(
      %{consumer_groups: ["g"], backlog_max_bytes: 100, retention: %{max_pin_age_ms: @max_age, max_pin_bytes: 1_000}},
      overrides
    )
  end

  defp range(id, parents \\ [], logical_start \\ 0), do: %{id: id, parents: parents, logical_start: logical_start}

  defp group(name, commits, active_at \\ @now), do: %{name: name, stopped_at: commits, active_at: active_at}

  # One range with two sealed segments of 10 records and 100 bytes each.
  defp view(groups, overrides \\ %{}) do
    Map.merge(
      %{
        topic: "t",
        policy: "p",
        ranges: [range(@root)],
        sealed: %{@root => [{0, 10, 100, []}, {10, 10, 100, []}]},
        groups: groups,
        age_ms: 0
      },
      overrides
    )
  end

  defp put(ctx, key, value), do: Agent.update(ctx.source, &Map.put(&1, key, value))

  describe "backlog/3" do
    @describetag worker: false
    @quota %{max_age_ms: @max_age, limit: 100}

    defp bytes(view), do: BacklogQuota.backlog(view, @quota, @now).bytes

    test "is the slowest counted group's, and names it" do
      groups = [
        group("fast", %{@root => {0, 20}}),
        group("slow", %{@root => {0, 5}}),
        group("mid", %{@root => {0, 10}})
      ]

      assert BacklogQuota.backlog(view(groups), @quota, @now) == %{bytes: 150, limit: 100, group: "slow"}
    end

    test "is zero, with no group, when every one has read everything or none is known" do
      empty = %{bytes: 0, limit: 100, group: nil}
      assert BacklogQuota.backlog(view([]), @quota, @now) == empty
      assert BacklogQuota.backlog(view([group("g", %{@root => {0, 20}})]), @quota, @now) == empty
    end

    test "leaves out a group last seen longer ago than the pin age, and one with no time at all" do
      assert bytes(view([group("g", %{}, @now - @max_age)])) == 200
      assert bytes(view([group("g", %{}, @now - @max_age - 1)])) == 0
      assert bytes(view([group("g", %{}, nil)])) == 0
    end

    test "does not count what a purge already gave up, though no sweep has deleted it" do
      assert bytes(view([group("g", %{})], %{ranges: [range(@root, [], 10)]})) == 100
    end

    test "after a split, an idle child counts its own bytes and not its parent's" do
      [left, right] = [{"t", 1}, {"t", 2}]

      split = %{
        ranges: [range(@root), range(left, [@root]), range(right, [@root])],
        sealed: %{@root => [{0, 10, 100, []}], left => [{0, 10, 100, []}], right => [{0, 10, 30, []}]}
      }

      # the left child's reader is past the parent and done with its own; nothing was ever committed on the right
      assert bytes(view([group("g", %{left => {1, 10}})], split)) == 30
    end

    test "a split does not open the topic of a group that was behind, nor refuse one that had read it all" do
      [left, right] = [{"t", 1}, {"t", 2}]
      ranges = [range(@root), range(left, [@root]), range(right, [@root])]

      after_split = %{
        ranges: ranges,
        sealed: %{@root => [{0, 10, 100, []}, {10, 10, 100, []}], left => [], right => []}
      }

      for {at, unread} <- [{5, 150}, {20, 0}] do
        group = group("g", %{@root => {0, at}})
        assert bytes(view([group])) == unread
        assert bytes(view([group], after_split)) == unread
      end
    end
  end

  describe "a pass" do
    test "refuses a topic over its quota, and takes it again once the group has read enough", ctx do
      assert BacklogQuota.check("t", ctx.table) == :ok

      put(ctx, :views, [view([group("g", %{})]), view([group("g", %{@root => {0, 20}})], %{topic: "other"})])
      assert %{"t" => %{bytes: 200, group: "g"}, "other" => %{bytes: 0}} = BacklogQuota.run_now(ctx.table)
      assert BacklogQuota.check("t", ctx.table) == {:error, :backlog_full}
      assert BacklogQuota.check("other", ctx.table) == :ok

      # at the quota, not over it
      put(ctx, :views, [view([group("g", %{@root => {0, 10}})])])
      assert %{"t" => %{bytes: 100}} = BacklogQuota.run_now(ctx.table)
      assert BacklogQuota.check("t", ctx.table) == :ok
    end

    test "asks the broker only for the groups of policies with a quota, and for nothing when there is none", ctx do
      put(ctx, :policies, {:ok, %{"p" => policy(), "free" => %{retention: %{max_age_ms: 1}}}})
      BacklogQuota.run_now(ctx.table)
      assert Agent.get(ctx.source, & &1.asked) == [%{"p" => ["g"]}]

      put(ctx, :asked, [])
      put(ctx, :policies, {:ok, %{"p" => policy(%{backlog_max_bytes: nil})}})
      assert BacklogQuota.run_now(ctx.table) == %{}
      assert Agent.get(ctx.source, & &1.asked) == []
    end

    test "a quota taken off the policy opens the topic", ctx do
      put(ctx, :views, [view([group("g", %{})])])
      BacklogQuota.run_now(ctx.table)
      put(ctx, :policies, {:ok, %{}})
      BacklogQuota.run_now(ctx.table)
      assert BacklogQuota.check("t", ctx.table) == :ok
    end

    test "that cannot read the policies or the broker keeps the verdicts it had, and logs it once", ctx do
      put(ctx, :views, [view([group("g", %{})])])
      BacklogQuota.run_now(ctx.table)

      for {key, value} <- [policies: {:error, :timeout}, views: fn -> exit(:noproc) end] do
        put(ctx, :policies, {:ok, %{"p" => policy()}})
        put(ctx, key, value)

        log =
          capture_log(fn ->
            assert BacklogQuota.run_now(ctx.table) == %{}
            assert BacklogQuota.run_now(ctx.table) == %{}
          end)

        assert length(String.split(log, "backlog measurement skipped")) == 2 or
                 length(String.split(log, "medição de backlog pulada")) == 2

        assert BacklogQuota.check("t", ctx.table) == {:error, :backlog_full}
      end
    end

    test "logs each crossing once, with the group that is behind", ctx do
      put(ctx, :views, [view([group("slowpoke", %{})])])
      assert capture_log(fn -> BacklogQuota.run_now(ctx.table) end) =~ "slowpoke"
      refute capture_log(fn -> BacklogQuota.run_now(ctx.table) end) =~ "slowpoke"

      put(ctx, :views, [view([])])
      BacklogQuota.run_now(ctx.table)
      put(ctx, :views, [view([group("slowpoke", %{})])])
      assert capture_log(fn -> BacklogQuota.run_now(ctx.table) end) =~ "slowpoke"
    end
  end

  describe "a verdict lasts from when the metadata it rests on was read" do
    @describetag interval: 10_000

    defp lasts(ctx) do
      now = System.monotonic_time(:millisecond)
      for {"t", until} <- :ets.lookup(ctx.table, "t"), do: until - now
    end

    test "a minute, less the age the view already had", ctx do
      put(ctx, :views, [view([group("g", %{})])])
      BacklogQuota.run_now(ctx.table)
      assert [left] = lasts(ctx)
      assert left in 55_000..60_000

      put(ctx, :views, [view([group("g", %{})], %{age_ms: 40_000})])
      BacklogQuota.run_now(ctx.table)
      assert [left] = lasts(ctx)
      assert left in 15_000..20_000
    end

    test "a view read a minute ago refuses nothing, however often a pass repeats it, and says nothing", ctx do
      put(ctx, :views, [view([group("stale", %{})], %{age_ms: 60_000})])
      log = capture_log(fn -> assert %{"t" => %{bytes: 200}} = BacklogQuota.run_now(ctx.table) end)
      assert lasts(ctx) == []
      assert BacklogQuota.check("t", ctx.table) == :ok
      refute log =~ "stale"
    end

    @tag interval: 40_000
    test "three intervals, when those are longer", ctx do
      put(ctx, :views, [view([group("g", %{})])])
      BacklogQuota.run_now(ctx.table)
      assert [left] = lasts(ctx)
      assert left in 115_000..120_000
    end
  end

  describe "check/2 errs towards taking the write" do
    @describetag worker: false

    test("with no table", ctx, do: assert(BacklogQuota.check("t", ctx.table) == :ok))

    test "with a verdict past its time", ctx do
      :ets.new(ctx.table, [:named_table, :public])
      now = System.monotonic_time(:millisecond)
      :ets.insert(ctx.table, [{"old", now - 1}, {"fresh", now + 60_000}])
      assert BacklogQuota.check("old", ctx.table) == :ok
      assert BacklogQuota.check("fresh", ctx.table) == {:error, :backlog_full}
    end
  end

  test "survives messages it does not know", ctx do
    UnknownMessages.assert_survives_unknown(Process.whereis(ctx.table), :backlog_quota, fn ->
      assert BacklogQuota.run_now(ctx.table) == %{}
    end)
  end

  @tag interval: 20
  test "runs on its interval, with nobody asking, again and again", ctx do
    put(ctx, :views, [view([group("g", %{})])])
    PollingHelper.wait_until!(fn -> BacklogQuota.check("t", ctx.table) == {:error, :backlog_full} end)
    put(ctx, :views, [view([group("g", %{@root => {0, 20}})])])
    PollingHelper.wait_until!(fn -> BacklogQuota.check("t", ctx.table) == :ok end)
  end

  describe "Metadata.lag_views/1" do
    @describetag worker: false

    test "takes the topics some group committed on, with the groups that did and the active segments" do
      apply! = fn command, state ->
        {state, reply} = Metadata.apply(state, command, 42)
        refute match?({:error, _}, reply)
        state
      end

      root = {"a", 0}

      state =
        Enum.reduce(
          [
            {:create_topic, "a", 4},
            {:create_topic, "idle", 4},
            {:open_group, "joined", "a"},
            {:open_group, "joined", "idle"},
            {:register_segment, root, {root, 0}, [:b1, :b2], 0},
            {:seal_segment, {root, 0}, 10, 100, 1},
            {:register_segment, root, {root, 1}, [:b2, :b1], 10},
            {:commit_offset, "g", "a", %{root => {0, 4}}}
          ],
          Metadata.new(),
          apply!
        )

      assert Metadata.committed_topics(state) == ["a"]

      assert [%{topic: "a", ranges: [%{id: ^root}]} = view] = Metadata.lag_views(state)
      assert view.sealed == %{root => [{0, 10, 100, []}]}
      assert view.active == %{root => {10, :b2}}
      assert view.groups == [{"g", %{root => {0, 4}}}]
      assert Metadata.lag_view(state, "a") == %{view | groups: []}
      assert Metadata.lag_view(state, "ghost") == %{topic: "ghost", ranges: [], sealed: %{}, active: %{}, groups: []}
    end
  end

  describe "Metadata.backlog_views/2" do
    @describetag worker: false

    test "takes only the topics bound to the policies asked for, and the listed groups each one knows" do
      state =
        Enum.reduce(
          [
            {:create_topic, "a", 4},
            {:create_topic, "b", 4},
            {:bind_topic_policy, "a", "p"},
            {:open_group, "g", "a"},
            {:open_group, "unlisted", "a"}
          ],
          Metadata.new(),
          fn command, state ->
            {state, reply} = Metadata.apply(state, command, 42)
            refute match?({:error, _}, reply)
            state
          end
        )

      assert [%{topic: "a", policy: "p", ranges: [%{id: {"a", 0}}], groups: groups} = view] =
               Metadata.backlog_views(state, %{"p" => ["g", "never-seen"], "q" => ["g"]})

      assert view.sealed == %{{"a", 0} => []}
      assert groups == [%{name: "g", stopped_at: %{}, active_at: 42}]
      assert Metadata.backlog_views(state, %{}) == []
    end

    test "a stretch a seal declared lost weighs nothing, and a mark in it at the end has read the segment" do
      root = {"a", 0}
      generation = Bitwise.bsl(1, 32)
      # 10 offsets, of which 6 to 9 rotted: 6 records hold the 600 bytes.
      lost = [{6, 4, :upper_bound}]

      base =
        Enum.reduce(
          [
            {:create_topic, "a", 4},
            {:bind_topic_policy, "a", "p"},
            {:open_group, "g", "a"},
            {:register_segment, root, {root, 0}, [:b1], 0},
            {:seal_segment, {root, 0}, 10, 600, 600, 1, lost}
          ],
          Metadata.new(),
          fn command, state ->
            {state, reply} = Metadata.apply(state, command, @now)
            refute match?({:error, _}, reply)
            state
          end
        )

      backlog_at = fn offset ->
        {state, :ok} = Metadata.apply(base, {:commit_offset, "g", "a", %{root => {0, offset}}, generation}, @now)
        [view] = Metadata.backlog_views(state, %{"p" => ["g"]})
        assert view.sealed == %{root => [{0, 10, 600, lost}]}
        BacklogQuota.backlog(view, %{max_age_ms: @max_age, limit: 100}, @now).bytes
      end

      assert backlog_at.(0) == 600
      assert backlog_at.(3) == 300
      assert backlog_at.(6) == 0
      assert backlog_at.(8) == 0
    end

    test "a group that had read a range before it split leaves the topic open, whatever it commits next" do
      root = {"a", 0}
      generation = Bitwise.bsl(1, 32)

      state =
        Enum.reduce(
          [
            {:create_topic, "a", 4},
            {:bind_topic_policy, "a", "p"},
            {:open_group, "g", "a"},
            {:register_segment, root, {root, 0}, [:b1], 0},
            {:seal_segment, {root, 0}, 10, 1_000, 1},
            {:commit_offset, "g", "a", %{root => {0, 10}}, generation},
            {:split_range, root},
            # the member had not heard of the split yet
            {:commit_offset, "g", "a", %{root => {0, 10}}, generation}
          ],
          Metadata.new(),
          fn command, state ->
            {state, reply} = Metadata.apply(state, command, @now)
            refute match?({:error, _}, reply)
            state
          end
        )

      assert Metadata.committed_offsets(state, "g", "a") == %{}
      [view] = Metadata.backlog_views(state, %{"p" => ["g"]})
      assert BacklogQuota.backlog(view, %{max_age_ms: @max_age, limit: 100}, @now).bytes == 0
    end
  end
end
