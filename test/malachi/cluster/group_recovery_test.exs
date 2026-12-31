defmodule Malachi.Cluster.GroupRecoveryTest do
  # async: false: some tests start real `ra` members, and ra is global and stateful.
  use ExUnit.Case, async: false
  use ExUnitProperties

  alias Malachi.Cluster.GroupRecovery
  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.RingMachine
  alias Malachi.Test.PollingHelper
  alias Malachi.Test.TmpDir

  doctest GroupRecovery

  @nodes [:a@h, :b@h, :c@h]
  @noop {:noop, %{ts: 1}, 0}
  @commands [
    {:"$usr", :put, :noreply},
    {:"$ra_cluster_change", %{}, %{}, :await_consensus},
    {:"$ra_join", %{}, :id, :await_consensus},
    {:"$ra_leave", %{}, :id, :await_consensus},
    {:"$ra_cluster", %{}, :delete, :await_consensus},
    # one no release of ra writes yet
    {:noop, %{}},
    :unheard_of
  ]

  defp log(last, overrides \\ %{}),
    do: Map.merge(%{last_index: last, snapshot_index: :undefined, latest_checkpoint_index: :undefined}, overrides)

  defp entries(commands),
    do: {:ok, for({command, index} <- Enum.with_index(commands, 1), into: %{}, do: {index, {index, 1, command}})}

  defp unread, do: fn _last -> flunk("read the log") end

  describe "content/2" do
    test "a log with nothing in it, or with nothing but what leaders write for themselves, is empty" do
      assert GroupRecovery.content(log(0), unread()) == :empty
      assert GroupRecovery.content(log(3), fn 3 -> entries([@noop, @noop, @noop]) end) == :empty
      assert GroupRecovery.content(log(100), fn 100 -> entries(List.duplicate(@noop, 100)) end) == :empty
    end

    test "any other entry, wherever it is, is something held" do
      for command <- @commands, commands <- [[command], [@noop, command], [command, @noop], [@noop, command, @noop]] do
        assert GroupRecovery.content(log(length(commands)), fn _last -> entries(commands) end) == :held
      end
    end

    test "a snapshot or a checkpoint is something held, without reading the log" do
      assert GroupRecovery.content(log(5, %{snapshot_index: 5}), unread()) == :held
      assert GroupRecovery.content(log(5, %{latest_checkpoint_index: 4}), unread()) == :held
      assert GroupRecovery.content(log(0, %{snapshot_index: 0}), unread()) == :held
    end

    test "what cannot be read whole is unknown, never empty" do
      assert GroupRecovery.content(log(101), unread()) == {:unknown, {:log_too_long, 101}}

      {:ok, entries} = entries([@noop, @noop, @noop])

      for index <- 1..3 do
        gap = fn 3 -> {:ok, Map.delete(entries, index)} end
        assert GroupRecovery.content(log(3), gap) == {:unknown, :entries_missing}
      end

      assert GroupRecovery.content(log(1), fn 1 -> {:error, :timeout} end) == {:unknown, {:error, :timeout}}
      assert GroupRecovery.content(log(:undefined), unread()) == {:unknown, :unexpected_overview}

      for key <- [:last_index, :snapshot_index, :latest_checkpoint_index] do
        assert GroupRecovery.content(Map.delete(log(0), key), unread()) == {:unknown, :unexpected_overview}
      end
    end

    test "a command is found even when another entry is missing" do
      {:ok, entries} = entries([@noop, hd(@commands), @noop])
      assert GroupRecovery.content(log(3), fn 3 -> {:ok, Map.delete(entries, 1)} end) == :held
    end
  end

  defp member(overrides \\ %{}),
    do: Map.merge(%{content: :empty, group: @nodes, membership: :voter, position: {0, 0}}, overrides)

  defp facts(member, segments? \\ false), do: %{member: member, segments?: segments?}
  defp none(segments? \\ false), do: facts(nil, segments?)

  describe "decide/3" do
    test "completes a group nothing was written to, below its quorum or whole and never elected" do
      for alone <- @nodes, position <- [{0, 0}, {4, 3}] do
        answers = @nodes |> Map.new(&{&1, none()}) |> Map.put(alone, facts(member(%{position: position})))
        assert GroupRecovery.decide(@nodes, answers, false) == :complete
      end

      for holders <- [[:a@h, :b@h], @nodes] do
        answers = Map.new(@nodes, &{&1, if(&1 in holders, do: facts(member()), else: none())})
        assert GroupRecovery.decide(@nodes, answers, false) == :complete
      end
    end

    test "leaves a led group alone, whatever else is true of it" do
      answers = %{a@h: facts(member(%{content: :held})), b@h: :silent, c@h: none(true)}
      assert GroupRecovery.decide(@nodes, answers, true) == {:wait, :leader}
    end

    test "never forms a store no node registers" do
      assert GroupRecovery.decide(@nodes, Map.new(@nodes, &{&1, none()}), false) == {:wait, :unregistered}
      assert GroupRecovery.decide(@nodes, %{}, false) == {:wait, :unregistered}
    end

    test "waits for a node that did not answer, or was not asked" do
      answers = %{a@h: facts(member()), b@h: :silent, c@h: none()}
      assert GroupRecovery.decide(@nodes, answers, false) == {:wait, {:silent, [:b@h]}}
      assert GroupRecovery.decide(@nodes, Map.delete(answers, :b@h), false) == {:wait, {:silent, [:b@h]}}
    end

    test "waits, saying why, when a member or a data directory could not be read" do
      unknown = facts(member(%{content: {:unknown, :timeout}, group: [], membership: :unknown}))

      assert GroupRecovery.decide(@nodes, %{a@h: unknown, b@h: none(), c@h: none(:unknown)}, false) ==
               {:wait, {:unread, %{a@h: {:member, :timeout}, c@h: :data_directory}}}
    end

    test "waits for the election a quorum of members holds by itself" do
      led_before = facts(member(%{content: :held, position: {2, 9}}))
      noops = facts(member(%{position: {2, 1}}))

      for one <- [led_before, noops] do
        assert GroupRecovery.decide(@nodes, %{a@h: one, b@h: one, c@h: none(true)}, false) == {:wait, :electing}
      end

      # A single node that grew: its group is itself, a quorum of one.
      alone = facts(member(%{group: [:b@h], position: {1, 5}, content: :held}))
      assert GroupRecovery.decide(@nodes, %{a@h: none(), b@h: alone, c@h: none()}, false) == {:wait, :electing}
    end

    test "refuses a group with something written to it that has lost its quorum, naming who holds it" do
      held = facts(member(%{content: :held, position: {2, 9}}))

      assert GroupRecovery.decide(@nodes, %{a@h: none(), b@h: held, c@h: none()}, false) ==
               {:refuse, :held, [:b@h], [:a@h, :c@h]}
    end

    test "leaves a non-voter and a group over other nodes alone" do
      promotable = facts(member(%{membership: :promotable}))

      assert GroupRecovery.decide(@nodes, %{a@h: none(), b@h: promotable, c@h: none()}, false) ==
               {:wait, {:not_voter, [:b@h]}}

      other = facts(member(%{group: [:a@h, :b@h]}))

      assert GroupRecovery.decide(@nodes, %{a@h: none(), b@h: other, c@h: none()}, false) ==
               {:wait, {:group_differs, %{b@h: [:a@h, :b@h]}}}
    end

    test "refuses to complete a group while any node holds segments, registered or not" do
      for holder <- @nodes do
        answers = Map.new(@nodes, &{&1, facts(if(&1 == :b@h, do: member()), &1 == holder)})
        assert GroupRecovery.decide(@nodes, answers, false) == {:refuse, {:segments, [holder]}, [:b@h], [:a@h, :c@h]}
      end
    end

    test "one member that is not as the others is enough to leave two alone" do
      for {bad, answer} <- [
            {%{membership: :promotable}, {:wait, {:not_voter, [:b@h]}}},
            {%{group: [:a@h, :b@h]}, {:wait, {:group_differs, %{b@h: [:a@h, :b@h]}}}},
            {%{content: {:unknown, :timeout}}, {:wait, {:unread, %{b@h: {:member, :timeout}}}}}
          ] do
        answers = %{a@h: facts(member()), b@h: facts(member(bad)), c@h: none()}
        assert GroupRecovery.decide(@nodes, answers, false) == answer
      end
    end

    test "a store that owns no segment is completed over segments once every node has its member, and only then" do
      whole = Map.new(@nodes, &{&1, facts(member(), &1 == :c@h)})
      assert GroupRecovery.decide(@nodes, whole, false, false) == :complete
      assert GroupRecovery.decide(@nodes, whole, false, true) == {:refuse, {:segments, [:c@h]}, @nodes, []}
      assert GroupRecovery.decide(@nodes, whole, false) == {:refuse, {:segments, [:c@h]}, @nodes, []}

      for holders <- [[:a@h], [:a@h, :b@h]] do
        answers = Map.new(@nodes, &{&1, facts(if(&1 in holders, do: member()), &1 == :c@h)})

        assert GroupRecovery.decide(@nodes, answers, false, false) ==
                 {:refuse, {:segments, [:c@h]}, holders, @nodes -- holders}
      end
    end

    test "names the members a group with data needs back, not the nodes a changed list brought" do
      held = facts(member(%{content: :held, position: {2, 9}}))
      answers = %{a@h: held, d@h: none(), e@h: none()}

      assert GroupRecovery.decide([:a@h, :d@h, :e@h], answers, false) == {:refuse, :held, [:a@h], [:b@h, :c@h]}
    end

    # The nodes of @nodes whose bit `n` sets.
    defp subset(n), do: for({node, bit} <- Enum.with_index(@nodes), Bitwise.band(n, Bitwise.bsl(1, bit)) != 0, do: node)

    # A group that is completed: some members, all of them proven empty, and none able to call an election when
    # they are a quorum.
    defp completable do
      gen all(
            holders <- StreamData.member_of(for(n <- 1..7, do: subset(n))),
            position <- StreamData.member_of([{0, 0}, {1, 1}, {3, 7}])
          ) do
        position = if length(holders) > 1, do: {0, 0}, else: position
        Map.new(@nodes, &{&1, if(&1 in holders, do: facts(member(%{position: position})), else: none())})
      end
    end

    # The same answers with one thing wrong on one node.
    defp spoil(answers, node, :silent), do: Map.put(answers, node, :silent)
    defp spoil(answers, node, {:segments, seen}), do: put_in(answers, [node, :segments?], seen)

    defp spoil(answers, node, wrong),
      do: put_in(answers, [node, :member], Map.merge(answers[node].member || member(), wrong))

    property "completes a group proven empty, and never one with a single thing wrong on a single node" do
      wrong =
        StreamData.member_of([
          :silent,
          {:segments, true},
          {:segments, :unknown},
          %{content: :held},
          %{content: {:unknown, :timeout}},
          %{group: [:a@h]},
          %{group: [:a@h, :b@h]},
          %{membership: :promotable},
          %{membership: :unknown}
        ])

      check all(answers <- completable(), node <- StreamData.member_of(@nodes), wrong <- wrong) do
        assert GroupRecovery.decide(@nodes, answers, false) == :complete
        assert GroupRecovery.decide(@nodes, answers, true) == {:wait, :leader}
        assert GroupRecovery.decide(@nodes, spoil(answers, node, wrong), false) != :complete
      end
    end
  end

  describe "member_facts/2 and settled?/1, on this node" do
    setup do
      dir = TmpDir.path("group_recovery_facts")
      File.mkdir_p!(dir)
      on_exit(fn -> File.rm_rf!(dir) end)
      %{dir: dir, name: :"group_facts_#{System.unique_integer([:positive])}"}
    end

    test "a store never started here has no member, and segments are read from the data directory", ctx do
      assert GroupRecovery.member_facts(ctx.name, dir: ctx.dir) == %{member: nil, segments?: false}
      File.mkdir_p!(Path.join(ctx.dir, "events-r0-s0"))
      assert GroupRecovery.member_facts(ctx.name, dir: ctx.dir) == %{member: nil, segments?: true}

      file = Path.join(ctx.dir, "a_file")
      File.write!(file, "")
      assert GroupRecovery.member_facts(ctx.name, dir: file) == %{member: nil, segments?: :unknown}
      refute GroupRecovery.settled?(ctx.name)
    end

    test "a member that led and was written nothing is empty, and is resumed when it is stopped", ctx do
      {:ok, id} = RaCluster.start(RingMachine, ctx.name, [node()])
      on_exit(fn -> RaCluster.delete(ctx.name) end)
      PollingHelper.wait_until!(fn -> GroupRecovery.settled?(ctx.name) end)
      :ok = :ra.stop_server(:default, id)

      assert %{member: %{content: :empty, group: [here], membership: :voter, position: {_term, index}}} =
               GroupRecovery.member_facts(ctx.name, dir: ctx.dir)

      assert here == node()
      assert index > 0
    end

    test "settled needs both a known leader and something committed", ctx do
      {:ok, id} = RaCluster.start(RingMachine, ctx.name, [node()])
      on_exit(fn -> RaCluster.delete(ctx.name) end)
      PollingHelper.wait_until!(fn -> GroupRecovery.settled?(ctx.name) end)

      # Something committed, by a leader no longer known.
      :ra_leaderboard.clear(ctx.name)
      assert :ra.key_metrics(id).commit_index > 0
      refute GroupRecovery.settled?(ctx.name)

      # A leader said to be known, of a group that committed nothing.
      new = :"#{ctx.name}_new"
      new_id = {new, node()}
      :ok = :ra.start_server(:default, new, new_id, {:module, RingMachine, %{}}, [new_id])
      on_exit(fn -> :ra.force_delete_server(:default, new_id) end)

      # `ra` records the leader it knows, none, while the member recovers: only after that does this record stay.
      PollingHelper.wait_until!(fn -> :ra.key_metrics(new_id).state == :follower end)
      :ra_leaderboard.record(new, new_id, [new_id])
      assert :ra_leaderboard.lookup_leader(new) == new_id
      refute GroupRecovery.settled?(new)
    end

    test "a member whose directory is gone is registered and unreadable", ctx do
      {:ok, id} = RaCluster.start(RingMachine, ctx.name, [node()])
      uid = :ra_directory.uid_of(:default, ctx.name)
      :ok = :ra.stop_server(:default, id)
      File.rm_rf!(:ra_env.server_data_dir(:default, uid))
      on_exit(fn -> :ra.force_delete_server(:default, id) end)

      assert %{member: %{content: {:unknown, {:error, :enoent}}}} = GroupRecovery.member_facts(ctx.name, dir: ctx.dir)
    end
  end

  describe "run/3 and run_alone/3, on this node" do
    setup do
      name = :"group_run_#{System.unique_integer([:positive])}"
      previous = Application.fetch_env(:malachi, :log_data_dir)
      dir = TmpDir.path("group_recovery_run")
      File.mkdir_p!(dir)
      Application.put_env(:malachi, :log_data_dir, dir)

      on_exit(fn ->
        File.rm_rf!(dir)
        _ = :ra.force_delete_server(:default, {name, node()})

        case previous do
          {:ok, value} -> Application.put_env(:malachi, :log_data_dir, value)
          :error -> Application.delete_env(:malachi, :log_data_dir)
        end
      end)

      %{name: name, dir: dir}
    end

    # A member as `:ra.start_cluster` creates it, before any election.
    defp create(name, nodes) do
      ids = for node <- nodes, do: {name, node}
      :ok = :ra.start_server(:default, name, {name, node()}, {:module, RingMachine, %{}}, ids)
    end

    test "a store never started is not formed", ctx do
      assert GroupRecovery.run_alone(RingMachine, ctx.name, [node()]) == {:wait, :unregistered}
      assert :ra_directory.uid_of(:default, ctx.name) == :undefined
    end

    test "a member that never called an election gets one, once, and is settled after it", ctx do
      create(ctx.name, [node()])
      assert GroupRecovery.run_alone(RingMachine, ctx.name, [node()]) == {:completed, []}
      PollingHelper.wait_until!(fn -> GroupRecovery.settled?(ctx.name) end)
      assert GroupRecovery.run_alone(RingMachine, ctx.name, [node()]) == :settled
      assert GroupRecovery.run(RingMachine, ctx.name, [node()]) == {:wait, :leader}
    end

    test "a node that cannot be reached holds the completion, and nothing is created", ctx do
      nodes = [node(), :zz_unreachable@nowhere]
      create(ctx.name, nodes)
      assert GroupRecovery.run(RingMachine, ctx.name, nodes) == {:wait, {:silent, [:zz_unreachable@nowhere]}}
      refute GroupRecovery.settled?(ctx.name)
    end

    test "segments in this node's data directory refuse it", ctx do
      create(ctx.name, [node()])
      File.mkdir_p!(Path.join(ctx.dir, "events-r0-s0"))
      assert GroupRecovery.run(RingMachine, ctx.name, [node()]) == {:refuse, {:segments, [node()]}, [node()], []}
      refute GroupRecovery.settled?(ctx.name)
    end
  end
end
