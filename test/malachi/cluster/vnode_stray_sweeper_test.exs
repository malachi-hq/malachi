defmodule Malachi.Cluster.VnodeStraySweeperTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias Malachi.Cluster.VnodeStraySweeper
  alias Malachi.Test.TmpDir
  alias Malachi.Test.UnknownMessages

  @electing %{state: :pre_vote, membership: :voter}
  @member %{state: :follower, membership: :voter}

  # A sweeper over this node's registry `registered` ([{name, uid}]) with `metrics` per name, and an
  # empty data directory unless `:data_dir` is given. Removals are reported to the test.
  defp start(registered, metrics, opts \\ []) do
    test_pid = self()

    defaults = [
      vnodes: fn -> [:vn_0, :vn_1] end,
      peers: fn -> [node(), :a@h, :b@h] end,
      interval: 3_600_000,
      registered: fn -> registered end,
      key_metrics: fn {name, _node} -> Map.get(metrics, name, %{state: :noproc}) end,
      remove: fn name, uid, peers ->
        send(test_pid, {:remove, name, uid, peers})
        :ok
      end,
      data_dir: fn -> "/nonexistent/ra-data" end,
      remove_dir: fn name, uid, dir, peers ->
        send(test_pid, {:remove_dir, name, uid, dir})
        send(test_pid, {:remove_dir_peers, peers})
        :ok
      end
    ]

    start_supervised!({VnodeStraySweeper, Keyword.merge(defaults, opts)})
  end

  defp sweep(sweeper), do: VnodeStraySweeper.sweep_now(sweeper)

  describe "servers outside their group" do
    test "a suspect is acted on only on its second sweep in a row, asked through the other nodes" do
      sweeper = start([{:vn_0, "OLD"}], %{vn_0: @electing})

      assert sweep(sweeper).servers == []
      refute_received {:remove, _, _, _}

      capture_log(fn -> assert sweep(sweeper).servers == [{:vn_0, "OLD", :ok}] end)
      assert_received {:remove, :vn_0, "OLD", [:a@h, :b@h]}
    end

    test "electing, candidate and promotable servers are suspects; running members and stopped ones are not" do
      metrics = %{
        vn_0: %{state: :candidate, membership: :voter},
        vn_1: %{state: :follower, membership: :promotable},
        vn_2: @member,
        vn_3: %{state: :noproc, membership: :promotable}
      }

      registered = [{:vn_0, "U0"}, {:vn_1, "U1"}, {:vn_2, "U2"}, {:vn_3, "U3"}]
      sweeper = start(registered, metrics, vnodes: fn -> [:vn_0, :vn_1, :vn_2, :vn_3] end)

      sweep(sweeper)
      capture_log(fn -> sweep(sweeper) end)
      assert_received {:remove, :vn_0, "U0", _}
      assert_received {:remove, :vn_1, "U1", _}
      refute_received {:remove, _, _, _}
    end

    test "a server that stops being a suspect between sweeps is left alone" do
      {:ok, metrics} = Agent.start_link(fn -> %{vn_0: @electing} end)

      sweeper =
        start([{:vn_0, "OLD"}], %{},
          key_metrics: fn {name, _node} -> Agent.get(metrics, &Map.get(&1, name, %{state: :noproc})) end
        )

      sweep(sweeper)
      Agent.update(metrics, fn _ -> %{vn_0: @member} end)
      sweep(sweeper)
      Agent.update(metrics, fn _ -> %{vn_0: @electing} end)
      sweep(sweeper)
      refute_received {:remove, _, _, _}
    end

    test "only servers of the ring's vnodes are considered, and unreadable counters are no suspect" do
      sweeper =
        start([{:malachi_log, "L"}, {:vn_1, "U1"}], %{malachi_log: @electing},
          key_metrics: fn
            {:malachi_log, _node} -> @electing
            {:vn_1, _node} -> raise "no counters"
          end
        )

      sweep(sweeper)
      sweep(sweeper)
      refute_received {:remove, _, _, _}
    end

    test "a server the group still counts is kept, reported once per reason" do
      {:ok, answers} =
        Agent.start_link(fn -> [{:error, :stale_server}, {:error, :stale_server}, {:error, :timeout}] end)

      remove = fn _name, _uid, _peers ->
        Agent.get_and_update(answers, fn
          [last] -> {last, [last]}
          [next | rest] -> {next, rest}
        end)
      end

      sweeper = start([{:vn_0, "OLD"}], %{vn_0: @electing}, remove: remove)
      sweep(sweeper)

      assert capture_log([level: :info], fn -> sweep(sweeper) end) =~ "kept this node's server of vnode :vn_0"
      refute capture_log([level: :info], fn -> sweep(sweeper) end) =~ "kept"
      assert capture_log([level: :info], fn -> sweep(sweeper) end) =~ ":timeout"
    end

    test "what a server was reported for is forgotten once it is no longer registered" do
      {:ok, registered} = Agent.start_link(fn -> [{:vn_0, "OLD"}] end)
      remove = fn _name, _uid, _peers -> {:error, :stale_server} end

      sweeper =
        start([], %{vn_0: @electing}, remove: remove, registered: fn -> Agent.get(registered, & &1) end)

      kept = fn -> capture_log([level: :info], fn -> sweep(sweeper) end) =~ "kept this node's server" end
      sweep(sweeper)
      assert kept.()
      refute kept.()

      # deleted by another route (a rebalance), then registered again under the same uid
      Agent.update(registered, fn _ -> [] end)
      sweep(sweeper)
      Agent.update(registered, fn _ -> [{:vn_0, "OLD"}] end)
      sweep(sweeper)
      assert kept.()
    end

    test "switched off, nothing is swept, and suspicion starts over once it is back on" do
      {:ok, on?} = Agent.start_link(fn -> true end)
      sweeper = start([{:vn_0, "OLD"}], %{vn_0: @electing}, enabled?: fn -> Agent.get(on?, & &1) end)

      sweep(sweeper)
      Agent.update(on?, fn _ -> false end)
      assert sweep(sweeper) == %{servers: [], dirs: []}
      Agent.update(on?, fn _ -> true end)
      sweep(sweeper)
      refute_received {:remove, _, _, _}
    end
  end

  describe "directories of replaced uids" do
    setup do
      dir = TmpDir.path("stray-sweep")
      for uid <- ["OLD", "LIVE", "LOST", "OTHER", "ELSE"], do: File.mkdir_p!(Path.join(dir, uid))
      File.write!(Path.join(dir, "names.dets"), "")
      on_exit(fn -> File.rm_rf!(dir) end)
      %{dir: dir}
    end

    # `LIVE` is registered for vn_0; `OLD` is the uid vn_0 had before; `LOST` names vn_1, registered under
    # nothing; `OTHER` belongs to another cluster; `ELSE` to a server of another node.
    defp configs(dir) do
      configs = %{
        "OLD" => {:ok, %{id: {:vn_0, node()}, uid: "OLD"}},
        "LIVE" => {:ok, %{id: {:vn_0, node()}, uid: "LIVE"}},
        "LOST" => {:ok, %{id: {:vn_1, node()}, uid: "LOST"}},
        "OTHER" => {:ok, %{id: {:malachi_log, node()}, uid: "OTHER"}},
        "ELSE" => {:ok, %{id: {:vn_0, :elsewhere@h}, uid: "ELSE"}}
      }

      fn path ->
        assert Path.dirname(path) == dir
        Map.get(configs, Path.basename(path), {:error, :enoent})
      end
    end

    defp dir_opts(dir, extra) do
      Keyword.merge(
        [
          data_dir: fn -> dir end,
          read_config: configs(dir),
          uid_of: fn
            :vn_0 -> "LIVE"
            :vn_1 -> :undefined
          end,
          dir_mtime: fn _dir -> {:ok, 1_000} end,
          now: fn -> 1_000 + 600 end
        ],
        extra
      )
    end

    test "removes the directory of a replaced uid once it is old enough, and reports one whose name is unregistered",
         %{dir: dir} do
      sweeper = start([{:vn_0, "LIVE"}], %{}, dir_opts(dir, []))

      log = capture_log(fn -> assert sweep(sweeper).dirs == [{:vn_0, "OLD", Path.join(dir, "OLD"), :ok}] end)
      assert_received {:remove_dir, :vn_0, "OLD", path}
      assert path == Path.join(dir, "OLD")
      # the group is read through every node, this one included: its server under the new uid is a member
      assert_received {:remove_dir_peers, peers}
      assert peers == [node(), :a@h, :b@h]
      refute_received {:remove_dir, _, _, _}
      assert log =~ "removed directory"
      assert log =~ "belongs to no server registered on this node"

      # the unregistered one is reported once
      refute capture_log(fn -> sweep(sweeper) end) =~ "belongs to no server"
    end

    test "a directory changed recently, or whose age cannot be read, is left for a later sweep", %{dir: dir} do
      for mtime <- [{:ok, 1_500}, :error] do
        sweeper = start([{:vn_0, "LIVE"}], %{}, dir_opts(dir, dir_mtime: fn _dir -> mtime end))
        capture_log(fn -> assert sweep(sweeper).dirs == [] end)
        stop_supervised!(VnodeStraySweeper)
      end

      refute_received {:remove_dir, _, _, _}
    end

    test "a refused removal is kept as its error, and reported once per reason", %{dir: dir} do
      {:ok, answers} = Agent.start_link(fn -> [{:error, {:still_counted, node()}}, {:error, :not_replaced}] end)

      remove_dir = fn _name, _uid, _dir, _peers ->
        Agent.get_and_update(answers, fn [a | rest] -> {a, rest ++ [a]} end)
      end

      sweeper = start([{:vn_0, "LIVE"}], %{}, dir_opts(dir, remove_dir: remove_dir))
      old = Path.join(dir, "OLD")

      log =
        capture_log(fn -> assert sweep(sweeper).dirs == [{:vn_0, "OLD", old, {:error, {:still_counted, node()}}}] end)

      assert log =~ "kept directory #{old} of uid OLD, replaced in vnode :vn_0: {:still_counted"

      log = capture_log(fn -> assert sweep(sweeper).dirs == [{:vn_0, "OLD", old, {:error, :not_replaced}}] end)
      assert log =~ ":not_replaced"
    end

    test "what a directory was reported for is forgotten once it is gone, so it is news again", %{dir: dir} do
      remove_dir = fn _name, _uid, _dir, _peers -> {:error, {:still_counted, node()}} end
      sweeper = start([{:vn_0, "LIVE"}], %{}, dir_opts(dir, remove_dir: remove_dir))
      old = Path.join(dir, "OLD")

      assert capture_log(fn -> sweep(sweeper) end) =~ "kept directory #{old}"
      refute capture_log(fn -> sweep(sweeper) end) =~ "kept directory #{old}"

      # removed by an operator, then left again by ra under the same uid
      File.rm_rf!(old)
      capture_log(fn -> sweep(sweeper) end)
      File.mkdir_p!(old)
      assert capture_log(fn -> sweep(sweeper) end) =~ "kept directory #{old}"
    end

    test "an unreadable data directory, or config, sweeps nothing" do
      sweeper = start([], %{}, data_dir: fn -> "/nonexistent/ra-data" end)
      assert sweep(sweeper).dirs == []
      stop_supervised!(VnodeStraySweeper)

      dir = TmpDir.path("stray-sweep-raise")
      File.mkdir_p!(Path.join(dir, "X"))
      on_exit(fn -> File.rm_rf!(dir) end)
      raising = start([], %{}, data_dir: fn -> dir end, read_config: fn _ -> raise "bad" end)
      assert sweep(raising).dirs == []
    end
  end

  test "the live defaults read this node's ra" do
    sweeper =
      start_supervised!(
        {VnodeStraySweeper, vnodes: fn -> [:vn_not_registered] end, peers: fn -> [node()] end, interval: 3_600_000}
      )

    assert %{servers: [], dirs: dirs} = sweep(sweeper)
    assert is_list(dirs)
  end

  test "unexpected messages are survived" do
    sweeper = start([], %{})

    UnknownMessages.assert_survives_unknown(sweeper, :vnode_stray_sweeper, fn ->
      assert sweep(sweeper) == %{servers: [], dirs: []}
    end)
  end

  describe "with the live ra seams" do
    test "reads this node's ra registry and data directory, and touches nothing outside its vnodes" do
      {:ok, _} = Application.ensure_all_started(:ra)

      sweeper =
        start_supervised!({VnodeStraySweeper, vnodes: fn -> [] end, peers: fn -> [node()] end, interval: 3_600_000})

      assert %{servers: [], dirs: []} = VnodeStraySweeper.sweep_now(sweeper)

      # the periodic tick runs the same sweep
      send(sweeper, :tick)
      assert %{servers: [], dirs: []} = VnodeStraySweeper.sweep_now(sweeper)
    end

    test "a directory whose name this node's ra never registered is only reported, under the live registry" do
      {:ok, _} = Application.ensure_all_started(:ra)
      dir = TmpDir.path("stray-live")
      File.mkdir_p!(Path.join(dir, "OLD"))
      on_exit(fn -> File.rm_rf!(dir) end)
      name = :"vn_live_#{System.unique_integer([:positive])}"

      opts = [
        vnodes: fn -> [name] end,
        peers: fn -> [node()] end,
        interval: 3_600_000,
        registered: fn -> [] end,
        data_dir: fn -> dir end,
        read_config: fn _dir -> {:ok, %{id: {name, node()}, uid: "OLD"}} end
      ]

      capture_log(fn ->
        sweeper = start_supervised!({VnodeStraySweeper, opts})
        assert VnodeStraySweeper.sweep_now(sweeper).dirs == []
      end)

      assert File.dir?(Path.join(dir, "OLD"))
    end

    test "with the live age, clock and removal, a replaced directory is kept while ra still names it otherwise" do
      {:ok, _} = Application.ensure_all_started(:ra)
      dir = TmpDir.path("stray-live")
      File.mkdir_p!(Path.join(dir, "OLD"))
      File.mkdir_p!(Path.join(dir, "GONE"))
      on_exit(fn -> File.rm_rf!(dir) end)
      name = :"vn_live_#{System.unique_integer([:positive])}"

      read_config = fn path ->
        uid = Path.basename(path)
        # a directory removed between the listing and its age being read
        if uid == "GONE", do: File.rm_rf!(path)
        {:ok, %{id: {name, node()}, uid: uid}}
      end

      opts = [
        vnodes: fn -> [name] end,
        peers: fn -> [node()] end,
        interval: 3_600_000,
        min_dir_age_ms: 0,
        registered: fn -> [] end,
        data_dir: fn -> dir end,
        read_config: read_config,
        uid_of: fn ^name -> "NEW" end
      ]

      sweeper = start_supervised!({VnodeStraySweeper, opts})
      # the live removal reads ra's own registry under the lock, where the name is not registered at all
      assert [{^name, "OLD", _path, {:error, :not_replaced}}] = VnodeStraySweeper.sweep_now(sweeper).dirs
      assert File.dir?(Path.join(dir, "OLD"))
    end
  end
end
