defmodule ChaosCheckerRetentionTest do
  # What the retention drill asks (ChaosChecker.Retention): the arithmetic of what a policy still owes, the holes read
  # from a history of what was listed, the directories no segment explains, and the modes that read over the wire,
  # against this suite's own broker.
  use ExUnit.Case, async: false

  import Malachi.Test.PollingHelper

  alias ChaosChecker.Retention
  alias Malachi.BrokerServer
  alias Malachi.DataPlaneRouter
  alias Malachi.Log.Record
  alias Malachi.LogApi
  alias Malachi.Storage.Layout
  alias Malachi.TCPAcceptorPool
  alias Malachi.Test.RouterTopology
  alias Malachi.Test.TmpDir

  setup_all do
    Code.require_file("scripts/chaos_checker.exs")
    Code.require_file("scripts/retention_seam.exs")
    :ok
  end

  setup do
    # Another module can leave a topology behind in which this node owns no topic.
    :ok = RouterTopology.clear()
    dir = TmpDir.path("checker_retention")
    File.mkdir_p!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)
    {:ok, dir: dir, topic: "ret_#{System.unique_integer([:positive])}", hosts: "127.0.0.1:#{TCPAcceptorPool.port()}"}
  end

  # --- what the policy owes ---

  describe "owed/4" do
    test "a record is owed until its age, counted from when it was sent, reaches the policy's less the margin" do
      # sent at 1_000 under 10_000 with a margin of 500: owed up to a hold at 10_499
      assert Retention.owed([{"c-1", 1_000}], 10_499, 10_000, 500) == MapSet.new(["c-1"])
      assert Retention.owed([{"c-1", 1_000}], 10_500, 10_000, 500) == MapSet.new()
    end

    test "a record sent after the hold is owed" do
      assert Retention.owed([{"c-9", 50_000}], 20_000, 10_000, 500) == MapSet.new(["c-9"])
    end

    test "a stamped line is read back, and a last line cut short is not" do
      line = Retention.stamp_line({"c-1", 1_000})
      assert Retention.stamps(line <> "\nc-2 20\nc-3 3") == [{"c-1", 1_000}, {"c-2", 20}]
    end
  end

  # --- listed against read and against disk ---

  defp segment(seq, start, length, opts \\ []) do
    %{
      range: Keyword.get(opts, :range, 0),
      seq: seq,
      state: Keyword.get(opts, :state, :sealed),
      start: start,
      length: length,
      sealed_at: Keyword.get(opts, :sealed_at, 1_000 + seq)
    }
  end

  defp listing(segments, opts \\ []),
    do: %{
      topic: "t",
      vnode: Keyword.get(opts, :vnode, :v0),
      starts: Keyword.get(opts, :starts, %{0 => 0}),
      segments: segments
    }

  describe "unread/2" do
    test "names the range a scan read less of than its sealed segments hold" do
      listing = listing([segment(0, 0, 10), segment(1, 10, 5), segment(2, 15, nil, state: :active)])
      assert Retention.unread([%{range: 0, count: 9}, %{range: 0, count: 6}], listing) == []
      assert Retention.unread([%{range: 0, count: 14}], listing) == [{0, 15, 14}]
      assert Retention.unread([], listing) == [{0, 15, 0}]
    end

    test "what lies below the logical start is not owed to a reader" do
      listing = listing([segment(0, 0, 10), segment(1, 10, 5)], starts: %{0 => 12})
      assert Retention.unread([%{range: 0, count: 3}], listing) == []
    end
  end

  test "missing_copies/2 names the nodes that lack the directory of a sealed segment that holds records" do
    listing = listing([segment(0, 0, 10), segment(1, 10, 0), segment(2, 10, nil, state: :active)])
    assert Retention.missing_copies(listing, %{a: ["t-r0-s0"], b: ["t-r0-s0"]}) == []
    assert Retention.missing_copies(listing, %{a: ["t-r0-s0"], b: []}) == [{"t-r0-s0", [:b]}]
  end

  describe "orphans/3" do
    test "names the directories of the topics whose segment is not listed, and no other" do
      names = ["t-r0-s0", "t-r0-s1", "t-r1-s0", "other-r0-s0", "malachi.format", "t"]
      assert Retention.orphans(names, ["t"], [listing([segment(1, 10, 5)])]) == ["t-r0-s0", "t-r1-s0"]
    end

    test "a segment listed by either of two vnodes is not an orphan" do
      listings = [listing([segment(0, 0, 1)]), listing([segment(1, 1, 1)])]
      assert Retention.orphans(["t-r0-s0", "t-r0-s1"], ["t"], listings) == []
    end
  end

  # --- the history ---

  # Readings `{at, [segment]}` as the history file would hold them.
  defp events(readings, opts) do
    {_seen, events} =
      Enum.reduce(readings, {%{}, []}, fn {at, segments}, {seen, events} ->
        {seen, new} = Retention.observe(seen, [listing(segments, opts)], at)
        {seen, events ++ new}
      end)

    Enum.map(events, &(&1 |> Jason.encode!() |> Jason.decode!()))
  end

  defp history(readings, opts \\ []), do: readings |> events(opts) |> Retention.history("t", 1_000, 500)

  describe "history/4" do
    test "segments that leave oldest first leave no hole, and the lag is counted past their age" do
      a = segment(0, 0, 5, sealed_at: 100)
      b = segment(1, 5, 5, sealed_at: 200)
      history = history([{300, [a, b]}, {1_250, [b]}, {1_900, []}])
      assert %{expired: 2, purged: 0, holes: [], max_lag_ms: 700, kept_overdue: 1, moves: 0} = history
      assert Retention.failing_holes(history, 0) == []
    end

    test "a newer segment that goes first is a hole, inverted when its seal is stamped the earlier" do
      old = segment(0, 0, 5, sealed_at: 30_000)
      new = segment(1, 5, 5, sealed_at: 200)
      history = history([{30_100, [old, new]}, {30_200, [old]}, {31_400, []}])
      assert [%{range: 0, gone: 1, older: 0, inverted: true, lasted_ms: 1_200}] = history.holes
      assert length(Retention.failing_holes(history, 60_000)) == 1

      assert ["HISTORY topic=t expired=2" <> _, "HOLE topic=t range=0 gone=1 older=0" <> _, verdict] =
               Retention.history_lines("t", history, 60_000)

      assert verdict == "HOLES FAILED topic=t inverted=1 other=0"
    end

    test "a hole with no inversion fails only past the time a failed delete takes to be tried again" do
      old = segment(0, 0, 5, sealed_at: 100)
      new = segment(1, 5, 5, sealed_at: 200)
      history = history([{300, [old, new]}, {1_300, [old]}, {3_300, [old, segment(2, 10, nil, state: :active)]}])
      # still open at the last reading
      assert [%{inverted: false, lasted_ms: 2_000}] = history.holes
      assert Retention.failing_holes(history, 2_000) == []
      assert List.last(Retention.history_lines("t", history, 2_000)) == "HOLES OK topic=t"
      assert List.last(Retention.history_lines("t", history, 1_999)) == "HOLES FAILED topic=t inverted=0 other=1"
    end

    test "two that go in one reading, another range's, an empty one and an active one leave no hole" do
      old = segment(0, 0, 5)
      new = segment(1, 5, 5)
      assert history([{300, [old, new]}, {1_300, []}]).holes == []
      assert history([{300, [old, segment(0, 5, 5, range: 1)]}, {1_300, [old]}]).holes == []
      empty = segment(0, 0, 0)
      assert %{holes: [], empty_sealed: 1} = history([{300, [empty, new]}, {1_300, [empty]}])
      active = segment(0, 0, nil, state: :active, sealed_at: nil)
      assert history([{300, [active, new]}, {1_300, [active]}]).holes == []
    end

    test "a seal stamped far from when it was seen is one of a wrong clock" do
      behind = segment(0, 0, 5, sealed_at: 70_000)
      right = segment(1, 5, 5, sealed_at: 99_500)
      assert %{off_clock: 1} = history([{100_000, [behind, right]}, {130_000, [behind, right]}])
    end

    test "what a purge removed is neither expired nor a hole" do
      old = segment(0, 0, 5)
      new = segment(1, 5, 5)
      assert %{purged: 1, expired: 0, holes: []} = history([{300, [old, new]}, {400, [old]}], starts: %{0 => 10})
    end

    test "a segment kept past its age by more than the allowance counts, listed or gone" do
      kept = segment(0, 0, 5, sealed_at: 100)
      assert history([{300, [kept]}, {1_700, [kept, segment(1, 5, nil, state: :active)]}]).kept_overdue == 1
      assert history([{300, [kept]}, {1_500, [kept, segment(1, 5, nil, state: :active)]}]).kept_overdue == 0
    end

    test "an empty history says nothing, and one never seen sealed is not expired" do
      assert %{expired: 0, max_lag_ms: 0, moves: 0, holes: []} = Retention.history([], "t", 1_000, 500)
      assert history([{300, [segment(0, 0, nil, state: :active, sealed_at: nil)]}, {400, []}]).expired == 0
    end
  end

  describe "observe/3" do
    test "writes only what changed, and a topic nobody answered for is no reading" do
      one = listing([segment(0, 0, nil, state: :active, sealed_at: nil)])
      {seen, events} = Retention.observe(%{}, [one], 1)
      assert ["vnode", "listed"] = Enum.map(events, & &1["event"])
      assert {^seen, []} = Retention.observe(seen, [one], 2)
      assert {^seen, []} = Retention.observe(seen, [], 3)
      {_seen, [sealed]} = Retention.observe(seen, [listing([segment(0, 0, 4)])], 4)
      assert %{"event" => "listed", "state" => "sealed", "length" => 4, "at" => 4} = sealed
    end

    test "a topic two vnodes list while it moves is one topic, with the seal either of them has" do
      active = listing([segment(0, 0, nil, state: :active, sealed_at: nil)], vnode: :v0)
      sealed = listing([segment(0, 0, 4)], vnode: :v1)
      {seen, events} = Retention.observe(%{}, [sealed, active], 1)
      assert %{"vnode" => "v0+v1"} = hd(events)
      assert %{segments: %{{0, 0} => %{state: :sealed}}} = seen["t"]
      {_seen, events} = Retention.observe(seen, [sealed], 2)
      assert [%{"event" => "vnode", "vnode" => "v1"}] = events
    end
  end

  # --- asking the nodes ---

  # This node answering for every node of the drill, with its broker's metadata for the listings: the suite's control
  # plane is not a cluster, so no vnode is led here.
  defp rpc(overrides \\ %{}) do
    fn
      node, ChaosRetentionSeam, function, args, _timeout when is_map_key(overrides, function) ->
        overrides[function].(node, args)

      _node, ChaosRetentionSeam, :snapshot, [topics], _timeout ->
        for topic <- topics,
            listing <- ChaosRetentionSeam.project(metadata(topic), [topic]),
            do: Map.put(listing, :vnode, :v0)

      _node, module, function, args, _timeout ->
        apply(module, function, args)
    end
  end

  defp metadata(topic), do: topic |> DataPlaneRouter.shard_for() |> BrokerServer.metadata()

  test "ask/4 loads the seam into a node that does not have it, and says why a node did not answer" do
    test = self()

    rpc = fn
      :n, ChaosRetentionSeam, :directories, [], _timeout ->
        if Process.get(:loaded),
          do: ["x"],
          else: {:badrpc, {:EXIT, {:undef, [{ChaosRetentionSeam, :directories, [], []}]}}}

      :n, :code, :load_binary, [ChaosRetentionSeam, _file, bytecode], _timeout ->
        send(test, {:bytecode, bytecode})
        Process.put(:loaded, true)
        {:module, ChaosRetentionSeam}
    end

    assert Retention.ask(:n, :directories, [], rpc) == {:ok, ["x"]}
    assert_received {:bytecode, bytecode} when is_binary(bytecode)

    undef = {:badrpc, {:EXIT, {:undef, [{ChaosRetentionSeam, :directories, [], []}]}}}
    refused = fn _n, module, _f, _a, _t -> if module == :code, do: {:error, :badfile}, else: undef end
    assert Retention.ask(:n, :directories, [], refused) == {:error, {:error, :badfile}}
    assert Retention.ask(:n, :directories, [], fn _, _, _, _, _ -> {:badrpc, :nodedown} end) == {:error, :nodedown}
  end

  test "nodes asked at once that all miss the seam are all given it" do
    :persistent_term.erase({Retention, :seam})
    loaded = :ets.new(:loaded, [:public])

    rpc = fn
      node, ChaosRetentionSeam, :counters, [], _timeout ->
        if :ets.member(loaded, node),
          do: %{expired: 0},
          else: {:badrpc, {:EXIT, {:undef, [{ChaosRetentionSeam, :counters, [], []}]}}}

      node, :code, :load_binary, [ChaosRetentionSeam, _file, _bytecode], _timeout ->
        :ets.insert(loaded, {node})
        {:module, ChaosRetentionSeam}
    end

    assert {0, lines} = Retention.run("counters", ["a@h,b@h,c@h"], rpc)
    assert length(lines) == 3
  end

  test "listings/3 is a reading only when every topic was answered for", ctx do
    :ok = LogApi.create_topic(DataPlaneRouter.shard_for(ctx.topic), ctx.topic)
    assert {:ok, [%{topic: topic}]} = Retention.listings([:n], [ctx.topic], rpc())
    assert topic == ctx.topic
    assert Retention.listings([:n], [ctx.topic, "nowhere"], rpc()) == :unread
  end

  describe "orphans mode" do
    test "waits for none, counting those it saw go", ctx do
      :ok = LogApi.create_topic(DataPlaneRouter.shard_for(ctx.topic), ctx.topic)
      {:ok, left} = Agent.start_link(fn -> 1 end)
      orphan = "#{ctx.topic}-r0-s7"

      directories = fn :a, [] ->
        if Agent.get_and_update(left, &{&1, max(0, &1 - 1)}) > 0, do: [orphan], else: []
      end

      assert {0, ["ORPHANS OK want=none found=1 left=0" <> _]} =
               Retention.run("orphans", ["a", ctx.topic, "none", "10000"], rpc(%{directories: directories}))
    end

    test "fails naming the ones left at the deadline", ctx do
      :ok = LogApi.create_topic(DataPlaneRouter.shard_for(ctx.topic), ctx.topic)
      rpc = rpc(%{directories: fn _node, [] -> ["#{ctx.topic}-r0-s7"] end})
      assert {1, [line | _]} = Retention.run("orphans", ["a,b", ctx.topic, "none", "0"], rpc)
      assert line == "ORPHAN node=a #{ctx.topic}-r0-s7"
      assert {0, ["ORPHANS OK want=some found=2" <> _]} = Retention.run("orphans", ["a,b", ctx.topic, "some", "0"], rpc)
    end

    test "a node that does not answer is not a node with none", ctx do
      :ok = LogApi.create_topic(DataPlaneRouter.shard_for(ctx.topic), ctx.topic)
      rpc = rpc(%{directories: fn node, [] -> if node == :b, do: {:badrpc, :nodedown}, else: [] end})
      assert {1, ["ORPHANS UNREAD" <> _]} = Retention.run("orphans", ["a,b", ctx.topic, "none", "0"], rpc)
    end
  end

  describe "the seam modes" do
    test "arm until an expiry stopped, and say who stopped, who holds it and whether it is listed", ctx do
      :ok = LogApi.create_topic(DataPlaneRouter.shard_for(ctx.topic), ctx.topic)
      id = {{ctx.topic, 0}, 3}
      name = Path.basename(Layout.segment_directory("/", id))
      {:ok, asked} = Agent.start_link(fn -> 0 end)

      overrides = %{
        arm: fn _node, _args -> {:ok, 1} end,
        status: fn node, [] ->
          # the first look finds it armed only
          if node == :b and Agent.get_and_update(asked, &{&1, &1 + 1}) > 0,
            do: %{state: :paused, segment: id, replicas: [:a, :b]},
            else: %{state: :armed, segment: nil, replicas: []}
        end,
        directories: fn node, [] -> if node == :c, do: [], else: [name] end,
        release: fn _node, _args -> %{state: :armed, segment: nil, replicas: [], reply: nil} end
      }

      assert {0, [line]} = Retention.run("seam-arm", ["a,b,c", ctx.topic, "before_replicas", "5000"], rpc(overrides))
      assert line == "PAUSED node=b segment=#{name} replicas=a,b held_by=a,b listed=false"
    end

    test "give up at the deadline, disarming the nodes", ctx do
      test = self()

      overrides = %{
        arm: fn _node, _args -> {:ok, 0} end,
        status: fn _node, [] -> %{state: :armed, segment: nil, replicas: []} end,
        release: fn node, [0] -> send(test, {:released, node}) end
      }

      args = ["a,b", ctx.topic, "before_control_plane", "0"]
      assert {1, ["SEAM TIMEOUT" <> _]} = Retention.run("seam-arm", args, rpc(overrides))
      assert_received {:released, :a}
      assert_received {:released, :b}
    end

    test "release says what the control plane answered, of the node that had stopped" do
      done = %{state: :done, segment: {{"t", 0}, 3}, replicas: [], reply: {:error, :legal_hold}}
      idle = %{state: :idle, segment: nil, replicas: [], reply: nil}
      rpc = rpc(%{release: fn node, [] -> if node == :a, do: done, else: idle end})

      assert Retention.run("seam-release", ["a,b"], rpc) ==
               {0, ["RELEASED node=a segment=t-r0-s3 reply={:error, :legal_hold}"]}

      assert {1, ["RELEASED none"]} = Retention.run("seam-release", ["b"], rpc)
    end
  end

  test "the small modes say what the nodes answered, and fail when one did not" do
    down = fn _, _, _, _, _ -> {:badrpc, :nodedown} end
    assert {0, ["HEAD OK topic=t"]} = Retention.run("open-head", ["a", "t"], rpc(%{open_head: fn _, _ -> :ok end}))
    refused = rpc(%{open_head: fn _, _ -> {:error, :no} end})
    assert {1, ["HEAD FAILED topic=t" <> _]} = Retention.run("open-head", ["a", "t"], refused)

    moved = rpc(%{moved_by: fn _, [["x", "y"], 6] -> ["y"] end})
    assert {0, ["MOVES y"]} = Retention.run("moved-by", ["a", "6", "x,y"], moved)
    assert {1, ["MOVES none"]} = Retention.run("moved-by", ["a", "6", "x,y"], down)

    assert {0, ["COUNTERS node=a " <> counters]} = Retention.run("counters", ["a"], rpc())
    assert counters =~ "expired="
    assert {1, []} = Retention.run("counters", ["a"], down)

    assert {0, ["CLOCK node=a offset_ms=" <> _]} = Retention.run("clocks", ["a"], rpc())
    assert {1, ["CLOCK node=a unread"]} = Retention.run("clocks", ["a"], down)

    assert {2, ["orphans: wrong arguments" <> _]} = Retention.run("orphans", ["a"], rpc())
  end

  test "a clock line is the node's clocks against this machine's, and the drift between the readings" do
    first = %{system: 70_000, os: 70_000, monotonic: 5, file: 70_000, here: 100_000}
    second = %{system: 72_000, os: 72_001, monotonic: 2_015, file: 71_000, here: 102_000}

    assert Retention.clock_line(:a, {:ok, first}, {:ok, second}) ==
             "CLOCK node=a offset_ms=-30000 os_offset_ms=-29999 file_offset_ms=-31000 monotonic_drift_ms=10"
  end

  test "watch-retention writes a history that history mode reads", ctx do
    shard = DataPlaneRouter.shard_for(ctx.topic)
    :ok = LogApi.create_topic(shard, ctx.topic)
    {:ok, _} = BrokerServer.produce(shard, ctx.topic, [Record.new("c-1", key: "k1")])
    file = Path.join(ctx.dir, "history")
    stop = Path.join(ctx.dir, "stop")
    watch = Task.async(fn -> Retention.run("watch-retention", ["a", ctx.topic, file, stop], rpc()) end)
    wait_until!(fn -> File.exists?(file) and File.read!(file) =~ "listed" end)
    File.write!(stop, "")
    assert {0, ["WATCH readings=" <> _]} = Task.await(watch, 10_000)

    assert {0, [summary, "HOLES OK topic=" <> _]} =
             Retention.run("history", [file, ctx.topic, "1000", "500", "1000"], rpc())

    assert summary =~ "expired=0 purged=0"
    File.rm!(file)
    assert {1, ["WATCH readings=0"]} = Retention.run("watch-retention", ["a", ctx.topic, file, stop], rpc())
  end

  # --- the modes over the wire ---

  defp produce(ctx, count, from \\ 1) do
    shard = DataPlaneRouter.shard_for(ctx.topic)
    _already_or_ok = LogApi.create_topic(shard, ctx.topic)
    now = System.os_time(:millisecond)

    for n <- from..(from + count - 1) do
      {:ok, _} = BrokerServer.produce(shard, ctx.topic, [Record.new("c-#{n}", key: "k#{n}")])
      Retention.stamp_line({"c-#{n}", now}) <> "\n"
    end
  end

  defp acked(ctx, lines) do
    path = Path.join(ctx.dir, "acked.log")
    File.write!(path, lines)
    path
  end

  describe "verify-retention" do
    # No segment seals here, so the directories of this node are not asked for any.
    defp verify(ctx, file, opts \\ []) do
      held_at = Keyword.get(opts, :held_at, System.os_time(:millisecond))
      min = Keyword.get(opts, :min, "1")
      args = ["a", ctx.hosts, ctx.topic, file, "60000", "1000", to_string(held_at), min]
      Retention.verify_retention(args, rpc(Keyword.get(opts, :overrides, %{})), settle_ms: 300)
    end

    test "passes when everything owed is read", ctx do
      file = acked(ctx, produce(ctx, 20))
      assert {0, [line]} = verify(ctx, file)
      assert line =~ "RETENTION OK topic=#{ctx.topic} owed=20 read=20"
    end

    test "fails on an owed value no scan reads, and not on one the policy no longer owes", ctx do
      old = System.os_time(:millisecond) - 120_000
      file = acked(ctx, [produce(ctx, 3), "c-98 #{old}\n"])
      assert {0, _} = verify(ctx, file)
      file = acked(ctx, [File.read!(file), "c-99 #{System.os_time(:millisecond)}\n"])
      assert {1, [owed, failed]} = verify(ctx, file)
      assert owed =~ "OWED unreadable: 1 values, c-99 to c-99"
      assert failed =~ "RETENTION FAILED"
    end

    test "fails on a listed segment with no directory or fewer records than it is listed with", ctx do
      file = acked(ctx, produce(ctx, 3))
      segments = [segment(0, 0, 9)]
      snapshot = fn _node, [[topic]] -> [%{listing(segments) | topic: topic}] end
      assert {1, lines} = verify(ctx, file, overrides: %{snapshot: snapshot, directories: fn _node, [] -> [] end})
      assert "LISTED #{ctx.topic}-r0-s0 has no directory on a" in lines
      assert "LISTED range=0 sealed=9 read=3" in lines
    end

    test "a topic that is not there fails as a refused scan, or as one no node answers for", ctx do
      file = acked(ctx, ["c-1 #{System.os_time(:millisecond)}\n"])
      snapshot = fn _node, [[topic]] -> [%{listing([]) | topic: topic}] end
      assert {1, lines} = verify(ctx, file, overrides: %{snapshot: snapshot})
      assert Enum.any?(lines, &(&1 =~ "SCAN not finished: {:refused"))
    end

    test "fails as vacuous with fewer owed values than it was asked for", ctx do
      file = acked(ctx, produce(ctx, 3))
      assert {1, ["RETENTION VACUOUS topic=" <> rest]} = verify(ctx, file, min: "4")
      assert rest =~ "owed=3 needed=4"
    end
  end

  describe "follow-retention" do
    defp follow(ctx, file, stall) do
      args = [ctx.hosts, ctx.topic, file, Path.join(ctx.dir, "stop"), stall]
      Task.async(fn -> Retention.run("follow-retention", args, rpc()) end)
    end

    test "reads on until told to stop, and ends having read the last value acknowledged", ctx do
      file = acked(ctx, produce(ctx, 5))
      follow = follow(ctx, file, "20000")
      File.write!(file, produce(ctx, 5, 6), [:append])
      File.write!(Path.join(ctx.dir, "stop"), "")
      assert {0, ["FOLLOW OK topic=" <> rest]} = Task.await(follow, 30_000)
      assert rest =~ "read=10"
    end

    test "fails when an acknowledged value stays unread past the stall allowed", ctx do
      file = acked(ctx, [produce(ctx, 2), "c-9 1\n"])
      assert {1, ["FOLLOW FAILED topic=" <> rest]} = Task.await(follow(ctx, file, "0"), 30_000)
      assert rest =~ "before c-9"
    end

    test "with nothing acknowledged it certified nothing", ctx do
      produce(ctx, 1)
      File.write!(Path.join(ctx.dir, "stop"), "")
      assert {1, ["FOLLOW VACUOUS" <> _]} = Task.await(follow(ctx, acked(ctx, ""), "20000"), 30_000)
    end
  end

  describe "slow-group" do
    defp slow_group(ctx, file) do
      args = [ctx.hosts, ctx.topic, "slow-#{ctx.topic}", file, Path.join(ctx.dir, "stop"), "300"]
      Retention.run("slow-group", args, rpc())
    end

    test "a group reads on from its commits and misses nothing", ctx do
      file = acked(ctx, produce(ctx, 10))
      group = Task.async(fn -> slow_group(ctx, file) end)
      File.write!(file, produce(ctx, 10, 11), [:append])
      File.write!(Path.join(ctx.dir, "stop"), "")
      assert {0, ["GROUP OK topic=" <> rest]} = Task.await(group, 30_000)
      assert rest =~ "acked=20 read=20"
    end

    test "an acknowledged value it never got is one it was skipped over", ctx do
      file = acked(ctx, [produce(ctx, 3), "c-9 1\n"])
      File.write!(Path.join(ctx.dir, "stop"), "")
      assert {1, ["GROUP FAILED topic=" <> rest]} = slow_group(ctx, file)
      assert rest =~ "skipped 1 values, c-9 to c-9"
    end

    test "with nothing acknowledged it certified nothing", ctx do
      produce(ctx, 1)
      File.write!(Path.join(ctx.dir, "stop"), "")
      assert {1, ["GROUP VACUOUS" <> _]} = slow_group(ctx, acked(ctx, ""))
    end
  end

  test "create-topics creates them, and says which were refused", ctx do
    assert {0, ["TOPICS created=2"]} = Retention.run("create-topics", [ctx.hosts, "#{ctx.topic},#{ctx.topic}b"], rpc())
    assert {1, [refused, "TOPICS created=0"]} = Retention.run("create-topics", [ctx.hosts, ctx.topic], rpc())
    assert refused =~ "already_exists"
  end
end
