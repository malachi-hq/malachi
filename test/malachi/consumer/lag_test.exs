defmodule Malachi.Consumer.LagTest do
  # async: false. The times are taken through the node's sampler.
  use ExUnit.Case, async: false

  alias Malachi.Console.Sampler
  alias Malachi.Consumer.Lag
  alias Malachi.Metadata

  @root {"t", 0}
  @left {"t", 1}
  @right {"t", 2}

  setup do
    Sampler.clear()
    on_exit(fn -> Sampler.clear() end)
  end

  defp apply!(state, command, at_ms \\ 1) do
    {state, reply} = Metadata.apply(state, command, at_ms)
    refute match?({:error, _}, reply), "#{inspect(command)}: #{inspect(reply)}"
    state
  end

  # A root of ten records, sealed and split; the left child is led by a@h and the right one by b@h.
  defp split do
    Metadata.new()
    |> apply!({:create_topic, "t", 4})
    |> apply!({:register_segment, @root, {@root, 0}, [{:repl, :a@h}], 0}, 100)
    |> apply!({:seal_segment, {@root, 0}, 10, 100, 1})
    |> apply!({:split_range, @root})
    |> apply!({:register_segment, @left, {@left, 0}, [{:repl, :a@h}], 0}, 200)
    |> apply!({:register_segment, @right, {@right, 0}, [{:repl, :b@h}], 0}, 300)
  end

  # A stand-in for `:erpc.call/5`: what each node answers `range_ends/1` with, and every call told to the test.
  defp rpc(ends, times \\ %{}) do
    test = self()

    fn node, Malachi.Console.Reads, function, args, _timeout ->
      send(test, {:asked, node, function, args})

      case {function, Map.get(ends, node, :down)} do
        {_function, :down} -> exit({:erpc, :noconnection})
        {:range_ends, :older} -> :erlang.error({:exception, :undef, [{Malachi.Console.Reads, :range_ends, args, []}]})
        {:range_ends, ends} -> ends
        {:first_unread_times, _ends} -> Map.take(times, Enum.at(args, 1))
      end
    end
  end

  defp of_group(metadata, positions, opts), do: Lag.of_group(metadata, "g", "t", positions, opts)

  test "of_groups/4 measures each group as of_group/5 does, asking each node once, and names to each only its own" do
    groups = [
      {"near", %{@left => {1, 4}}},
      {"far", %{@right => {1, 2}}},
      {"both", %{@left => {0, 7}, @right => {0, 7}}}
    ]

    ends = %{a@h: %{@left => 9}}
    together = Lag.of_groups(split(), "t", groups, rpc: rpc(ends))
    assert_received {:asked, :a@h, :range_ends, _topics}
    assert_received {:asked, :b@h, :range_ends, _topics}
    refute_received {:asked, _node, _function, _args}

    for {group, positions} <- groups, do: assert(together[group] == of_group(split(), positions, rpc: rpc(ends)))
    assert together["near"].missing.unanswered == []
    assert together["far"].missing.unanswered == [:b@h]
  end

  describe "of_group/5" do
    test "asks only the nodes that lead a range the group committed in, for the group's topic" do
      lag = of_group(split(), %{@left => {1, 4}}, rpc: rpc(%{a@h: %{@left => 9}}))
      assert lag.records == %{@left => %{count: 5, estimate: false}}
      assert lag.missing == %{unanswered: [], unsupported: []}
      assert_received {:asked, :a@h, :range_ends, [["t"]]}
      refute_received {:asked, _node, _function, _args}
    end

    test "each range is measured as its own reader sees it, the range that split an estimate" do
      ends = %{a@h: %{@left => 9}, b@h: %{@right => 2}}
      lag = of_group(split(), %{@left => {0, 7}, @right => {0, 7}}, rpc: rpc(ends))
      assert lag.records == %{@left => %{count: 12, estimate: true}, @right => %{count: 5, estimate: true}}
    end

    test "only the ranges a silent or an older node leads are unknown, and the node is named" do
      positions = %{@left => {1, 4}, @right => {1, 0}}

      lag = of_group(split(), positions, rpc: rpc(%{a@h: %{@left => 9}}))
      assert lag.records == %{@left => %{count: 5, estimate: false}, @right => :unknown}
      assert lag.missing == %{unanswered: [:b@h], unsupported: []}

      lag = of_group(split(), positions, rpc: rpc(%{a@h: %{@left => 9}, b@h: :older}))
      assert lag.records[@right] == :unknown
      assert lag.missing == %{unanswered: [], unsupported: [:b@h]}
    end

    test "an end is taken from the node that leads the range, and a range it does not lead any more is unknown" do
      ends = %{a@h: %{@left => 9, @right => 1}, b@h: %{}}
      lag = of_group(split(), %{@left => {1, 4}, @right => {1, 0}}, rpc: rpc(ends))
      assert lag.records == %{@left => %{count: 5, estimate: false}, @right => :unknown}
      assert lag.missing == %{unanswered: [], unsupported: []}
    end

    test "a range with no active segment asks nobody" do
      metadata =
        Metadata.new()
        |> apply!({:create_topic, "t", 4})
        |> apply!({:register_segment, @root, {@root, 0}, [{:repl, :a@h}], 0})
        |> apply!({:seal_segment, {@root, 0}, 10, 100, 1})

      lag = of_group(metadata, %{@root => {0, 4}, {"t", 9} => {0, 0}}, rpc: rpc(%{}))
      assert lag.records == %{@root => %{count: 6, estimate: false}}
      refute_received {:asked, _node, _function, _args}
    end

    test "the times are read only when asked for, where each record is served, the oldest segment first" do
      ends = %{a@h: %{@left => 9}, b@h: %{@right => 2}}
      times = %{{@root, 7} => 70, {@left, 4} => 14, {@right, 0} => 20}
      positions = %{@left => {0, 7}, @right => {1, 0}}

      assert of_group(split(), positions, rpc: rpc(ends, times)).times == %{}
      refute_received {:asked, _node, :first_unread_times, _args}

      lag = of_group(split(), positions, times: true, rpc: rpc(ends, times))
      assert lag.times == %{@left => 70, @right => 20}
      # the range that split is read where the first of its children is
      assert_received {:asked, :a@h, :first_unread_times, ["t", [{@root, 7}], _timeout]}
      assert_received {:asked, :b@h, :first_unread_times, ["t", [{@right, 0}], _timeout]}
    end

    test "two ranges at the same record of the one that split read it once, and the older one goes first" do
      ends = %{a@h: %{@left => 9}, b@h: %{@right => 2}}
      rpc = rpc(ends, %{{@root, 7} => 70})

      assert of_group(split(), %{@left => {0, 7}, @right => {0, 7}}, times: true, rpc: rpc).times == %{
               @left => 70,
               @right => 70
             }

      assert_received {:asked, :a@h, :first_unread_times, ["t", [{@root, 7}], _timeout]}

      Sampler.clear()
      # both led by a@h now, and the left child's segment is the younger one
      moved = apply!(split(), {:set_segment_replicas, {@right, 0}, [{:repl, :a@h}]})
      older = put_in(moved.segments[{@left, 0}].opened_at, 400)
      ends = %{a@h: %{@left => 9, @right => 2}}
      of_group(older, %{@left => {1, 0}, @right => {1, 0}}, times: true, rpc: rpc(ends))
      assert_received {:asked, :a@h, :first_unread_times, ["t", [{@right, 0}, {@left, 0}], _timeout]}

      # a segment from before the time was recorded is the oldest of them
      Sampler.clear()
      untimed = put_in(older.segments[{@left, 0}].opened_at, nil)
      of_group(untimed, %{@left => {1, 0}, @right => {1, 0}}, times: true, rpc: rpc(ends))
      assert_received {:asked, :a@h, :first_unread_times, ["t", [{@left, 0}, {@right, 0}], _timeout]}
    end

    test "a group that is caught up reads nothing, and a node that does not answer leaves its times out" do
      ends = %{a@h: %{@left => 9}, b@h: %{@right => 2}}
      assert of_group(split(), %{@left => {1, 9}}, times: true, rpc: rpc(ends)).times == %{}
      refute_received {:asked, _node, :first_unread_times, _args}

      failing = fn
        :b@h, _module, :first_unread_times, _args, _timeout -> exit({:erpc, :timeout})
        node, module, function, args, timeout -> rpc(ends, %{{@left, 4} => 14}).(node, module, function, args, timeout)
      end

      lag = of_group(split(), %{@left => {1, 4}, @right => {1, 0}}, times: true, rpc: failing)
      assert lag.times == %{@left => 14}
      assert lag.records[@right] == %{count: 2, estimate: false}
      assert lag.missing == %{unanswered: [:b@h], unsupported: []}
    end

    test "times that could not be taken again are left out, rather than answered from before" do
      rpc = rpc(%{a@h: %{@left => 9}}, %{{@left, 4} => 14})
      key = {:group_times, "g", "t"}
      of_group = fn -> of_group(split(), %{@left => {1, 4}}, times: true, rpc: rpc) end

      {:error, :unavailable} = Sampler.fetch(key, fn -> {:error, :down} end)

      nothing = %{
        records: %{@left => %{count: 5, estimate: false}},
        times: %{},
        missing: %{unanswered: [], unsupported: []}
      }

      assert of_group.() == nothing

      # read once, a minute ago, and the read that would replace it just failed
      Sampler.clear()
      assert of_group.().times == %{@left => 14}

      :sys.replace_state(Sampler, fn state ->
        [{^key, value, sampled_at, nil, expires_at, version}] = :ets.lookup(:malachi_console_samples, key)
        failed_at = System.system_time(:millisecond)
        :ets.insert(:malachi_console_samples, {key, value, sampled_at - 60_000, failed_at, expires_at, version})
        state
      end)

      assert {:ok, %{stale: true, value: {%{@left => 14}, _missing}}} =
               Sampler.fetch(key, fn -> flunk("read again") end, interval_ms: 10_000)

      assert of_group.() == nothing
    end

    test "a group's times are read once for everybody who asks" do
      rpc = rpc(%{a@h: %{@left => 9}}, %{{@left, 4} => 14})
      for _n <- 1..3, do: assert(of_group(split(), %{@left => {1, 4}}, times: true, rpc: rpc).times == %{@left => 14})
      assert_received {:asked, :a@h, :first_unread_times, _args}
      refute_received {:asked, :a@h, :first_unread_times, _args}
    end
  end

  describe "of_views/2" do
    defp commit(state, group, positions), do: apply!(state, {:commit_offset, group, "t", positions})

    test "counts every record of a topic once for each group" do
      views =
        split()
        |> commit("both", %{@left => {0, 4}, @right => {0, 4}})
        |> commit("one", %{@left => {1, 9}})
        |> Metadata.lag_views()

      ends = %{a@h: %{@left => 9}, b@h: %{@right => 2}}

      # six of the range that split, once, nine and two; a group that finished it and one child has the other left
      assert Lag.of_views(views, rpc: rpc(ends)) == %{{"both", "t"} => 17, {"one", "t"} => 2}
      assert_received {:asked, :a@h, :range_ends, [["t"]]}
      assert_received {:asked, :b@h, :range_ends, [["t"]]}
    end

    test "a group that has not committed since the split has what it left in the range that split, and the children" do
      metadata =
        Metadata.new()
        |> apply!({:create_topic, "t", 4})
        |> apply!({:register_segment, @root, {@root, 0}, [{:repl, :a@h}], 0})
        |> apply!({:seal_segment, {@root, 0}, 10, 100, 1})
        |> commit("g", %{@root => {0, 4}})
        |> apply!({:split_range, @root})
        |> apply!({:register_segment, @left, {@left, 0}, [{:repl, :a@h}], 0})
        |> apply!({:register_segment, @right, {@right, 0}, [{:repl, :b@h}], 0})

      ends = rpc(%{a@h: %{@left => 9}, b@h: %{@right => 2}})
      assert metadata |> Metadata.lag_views() |> Lag.of_views(rpc: ends) == %{{"g", "t"} => 17}

      # its first commit in a child replaces the position in the range that split, so what the sibling had left of
      # that one is in no count until the sibling commits
      moved = commit(metadata, "g", %{@left => {1, 0}})
      assert moved |> Metadata.lag_views() |> Lag.of_views(rpc: ends) == %{{"g", "t"} => 11}
    end

    test "a group whose only commit came after the split, and names the range that split, is measured from it" do
      {state, {:ok, 1}} = Metadata.apply(split(), {:open_group, "g", "t"}, 1)
      state = apply!(state, {:commit_offset, "g", "t", %{@root => {0, 4}}, Bitwise.bsl(1, 32)})
      assert Metadata.committed_offsets(state, "g", "t") == %{}

      assert Metadata.committed_topics(state) == ["t"]
      ends = rpc(%{a@h: %{@left => 9}, b@h: %{@right => 2}})
      assert state |> Metadata.lag_views() |> Lag.of_views(rpc: ends) == %{{"g", "t"} => 17}
    end

    test "a group with a range whose leader is silent is unknown, whichever others answered" do
      views = split() |> commit("g", %{@left => {1, 4}}) |> Metadata.lag_views()
      assert Lag.of_views(views, rpc: rpc(%{a@h: %{@left => 9}})) == %{{"g", "t"} => :unknown}
      assert Lag.of_views([], rpc: rpc(%{})) == %{}
    end
  end
end
