defmodule ChaosLibTest do
  # The helpers scripts/chaos_lib.sh gives every drill that rolls, restarts or reshards a node: availability
  # through a step, the log of a container about to be recreated, the operator tasks run inside a node, and
  # a digest of a stopped node's data. None of that needs a cluster, so each helper is exercised for real in
  # a throwaway tree, with a `docker` stub first on the PATH that logs every call and answers from STUB_*
  # variables.
  use ExUnit.Case, async: true

  @moduletag :tmp_dir
  @moduletag timeout: 60_000

  @scripts Path.expand("../../scripts", __DIR__)

  setup_all do
    # Missing tools fail loudly instead of skipping: a skipped harness test reads as a passing one.
    for tool <- ~w(bash awk sed jq openssl) do
      System.find_executable(tool) || flunk("#{tool} is required to test scripts/chaos_lib.sh")
    end

    :ok
  end

  setup %{tmp_dir: dir} do
    root = Path.join(dir, "tree")
    File.mkdir_p!(Path.join(root, "scripts"))

    for script <- ~w(chaos_lib.sh cluster_lib.sh cluster_dist_lib.sh generate-dist-certs.sh),
        do: File.cp!(Path.join(@scripts, script), Path.join([root, "scripts", script]))

    File.cp!(Path.join(@scripts, "../mix.exs"), Path.join(root, "mix.exs"))

    stubs = Path.join(dir, "stubs")
    File.mkdir_p!(stubs)
    write_stub!(stubs, "docker", docker_stub())

    %{root: root, stubs: stubs, log: Path.join(dir, "docker.log"), work_root: Path.join(dir, "chaos")}
  end

  describe "require_progress" do
    test "passes at once when the acked count already grew", ctx do
      assert {output, 0} = drive(ctx, "printf 'a\\nb\\n' > \"$WORK/acked.log\"; require_progress 1 'the step'")
      assert output =~ "acks kept flowing through the step (1 -> 2)"
      refute output =~ "FAIL"
    end

    test "keeps polling while a node that reports healthy is not serving yet", ctx do
      script = """
      n=0
      sleep() { n=$((n + 1)); [ "$n" -ge 3 ] && echo late >> "$WORK/acked.log"; return 0; }
      echo first > "$WORK/acked.log"
      require_progress 1 'the roll'
      echo "slept=$n"
      """

      assert {output, 0} = drive(ctx, script)
      assert output =~ "acks kept flowing through the roll (1 -> 2)"
      assert output =~ "slept=3"
    end

    test "fails after PROGRESS_TIMEOUT_S, naming the step and where the count stuck", ctx do
      script = """
      n=0
      sleep() { n=$((n + 1)); return 0; }
      printf 'a\\nb\\n' > "$WORK/acked.log"
      require_progress 2 'the roll' && echo returned-ok
      echo "slept=$n failed=$FAILED"
      """

      assert {output, 0} = drive(ctx, script, [{"PROGRESS_TIMEOUT_S", "10"}])
      assert output =~ "FAIL: no produce was acknowledged through the roll (stuck at 2)"
      refute output =~ "returned-ok"
      assert output =~ "slept=5 failed=1"
    end

    test "ends PROGRESS_TIMEOUT_S after the call by the clock, however long each poll took", ctx do
      # Every poll costs five seconds of clock beside its two-second sleep, as a slow acked_count would (counted in
      # the sleep, since acked_count runs in a subshell): the wait ends on time rather than after ten sleeps.
      script = """
      n=0
      echo 1 > "$WORK/acked.log"
      sleep() { SECONDS=$((SECONDS + 7)); n=$((n + 1)); return 0; }
      require_progress 1 'the roll' || echo "failed after $n sleeps"
      """

      assert {output, 0} = drive(ctx, script, [{"PROGRESS_TIMEOUT_S", "20"}])
      assert output =~ "failed after 3 sleeps"
      {after_s, _wait_start, _wait_end} = waited(output, "the roll (stuck at 1)")
      assert after_s in on_clock(21)
    end

    test "takes a drill's outage snapshot once, in the background, after OUTAGE_SNAPSHOT_AFTER_S", ctx do
      script = """
      outage_snapshot() { echo "snapshot of $1"; echo "pid $$ args $#"; }
      sleep() { SECONDS=$((SECONDS + 2)); return 0; }
      echo first > "$WORK/acked.log"
      require_progress 1 'the roll' || echo failed
      wait
      cat "$WORK/snapshots.log"
      """

      assert {output, 0} = drive(ctx, script, [{"PROGRESS_TIMEOUT_S", "20"}, {"OUTAGE_SNAPSHOT_AFTER_S", "6"}])

      assert [[_, at_s]] =
               Regex.scan(~r/no ack (\d+)s into the roll: snapshot of the survivors taken in the background/, output)

      assert String.to_integer(at_s) in on_clock(6)
      assert [_one] = Regex.scan(~r/^== the roll, #{at_s}s without an ack, at_epoch=\d+ ==$/m, output)
      assert output =~ "snapshot of the roll"
      # the snapshot changes nothing about the wait's own verdict
      {after_s, _wait_start, _wait_end} =
        waited(output, "FAIL: no produce was acknowledged through the roll (stuck at 1)")

      assert after_s in on_clock(20)
    end

    test "never takes it on a wait that served before the threshold, nor in a drill without one", ctx do
      script = """
      outage_snapshot() { echo taken; }
      n=0
      sleep() { SECONDS=$((SECONDS + 2)); n=$((n + 1)); [ "$n" -ge 2 ] && echo late >> "$WORK/acked.log"; return 0; }
      echo first > "$WORK/acked.log"
      require_progress 1 'the roll'
      wait
      test -e "$WORK/snapshots.log" && echo has-snapshots || echo no-snapshots
      """

      assert {output, 0} = drive(ctx, script, [{"OUTAGE_SNAPSHOT_AFTER_S", "25"}])
      assert output =~ "no-snapshots"
      refute output =~ "snapshot of the survivors"

      script = """
      set -u
      sleep() { SECONDS=$((SECONDS + 2)); return 0; }
      echo first > "$WORK/acked.log"
      require_progress 1 'the roll' || echo failed
      test -e "$WORK/snapshots.log" && echo has-snapshots || echo no-snapshots
      """

      assert {output, 0} = drive(ctx, script, [{"PROGRESS_TIMEOUT_S", "40"}])
      assert output =~ "no-snapshots"
      assert output =~ "failed"
    end

    test "a snapshot slower than the wait does not hold it up, and its evidence is kept whole", ctx do
      script = """
      outage_snapshot() { command sleep 2; echo "late snapshot line"; }
      sleep() { SECONDS=$((SECONDS + 2)); return 0; }
      echo first > "$WORK/acked.log"
      start=$(date +%s)
      require_progress 1 'the roll' || echo failed
      echo "wait took $(( $(date +%s) - start ))s"
      FAILED=1
      EVIDENCE_DIR="$WORK/evidence"
      keep_evidence
      cat "$WORK"/evidence/*-outage-snapshots/snapshots.log
      """

      assert {output, 0} = drive(ctx, script, [{"PROGRESS_TIMEOUT_S", "30"}, {"OUTAGE_SNAPSHOT_AFTER_S", "4"}])
      assert [_, took] = Regex.run(~r/wait took (\d+)s/, output)
      assert String.to_integer(took) < 2
      assert output =~ "outage snapshots kept in"
      assert output =~ "late snapshot line"
    end

    test "counts a missing acked file as zero acks", ctx do
      assert {output, 0} =
               drive(ctx, "sleep() { :; }; require_progress 0 'the start'; echo \"failed=$FAILED\"", [
                 {"PROGRESS_TIMEOUT_S", "2"}
               ])

      assert output =~ "FAIL: no produce was acknowledged through the start (stuck at 0)"
      assert output =~ "failed=1"
    end

    test "says how long the step waited and when, at once and after several polls", ctx do
      assert {output, 0} = drive(ctx, "printf 'a\\nb\\n' > \"$WORK/acked.log\"; require_progress 1 'the step'")
      {after_s, wait_start, wait_end} = waited(output, "the step (1 -> 2)")
      assert after_s in on_clock(0)
      assert wait_start <= wait_end

      # each poll's sleep stands for two seconds of the step's clock
      script = """
      n=0
      sleep() { SECONDS=$((SECONDS + 2)); n=$((n + 1)); [ "$n" -ge 3 ] && echo late >> "$WORK/acked.log"; return 0; }
      echo first > "$WORK/acked.log"
      require_progress 1 'the roll'
      """

      assert {output, 0} = drive(ctx, script)
      {after_s, wait_start, wait_end} = waited(output, "the roll (1 -> 2)")
      assert after_s in on_clock(6)
      assert wait_start <= wait_end
    end

    test "says how long a step that never served waited, on its FAIL line", ctx do
      script = """
      sleep() { SECONDS=$((SECONDS + 2)); return 0; }
      echo first > "$WORK/acked.log"
      require_progress 1 'the roll' || echo failed
      """

      assert {output, 0} = drive(ctx, script, [{"PROGRESS_TIMEOUT_S", "10"}])

      {after_s, _wait_start, _wait_end} =
        waited(output, "FAIL: no produce was acknowledged through the roll (stuck at 1)")

      assert after_s in on_clock(10)
    end

    test "counts the wait from the mark it is given, the stop of a node, rather than from the call", ctx do
      script = """
      mark=$SECONDS
      SECONDS=$((SECONDS + 7))
      printf 'a\\nb\\n' > "$WORK/acked.log"
      require_progress 1 'the roll' "$mark"
      """

      assert {output, 0} = drive(ctx, script)
      {after_s, wait_start, wait_end} = waited(output, "the roll (1 -> 2)")
      assert after_s in on_clock(7)
      # the wait began 7 seconds of the step's clock before the call, so before the wall clock read at it
      assert wait_start <= wait_end - 7
    end
  end

  describe "print_survivors" do
    test "names each node still up by the tag of its image, leaving out the one down", ctx do
      script = "NODE_IMAGES=(drill:new drill:old drill:data); print_survivors malachi1; print_survivors malachi3"
      assert {output, 0} = drive(ctx, script)
      assert output =~ ~r/^survivors: malachi2=OLD malachi3=DATA$/m
      assert output =~ ~r/^survivors: malachi1=NEW malachi2=OLD$/m
    end

    test "prints nothing, under set -u too, for a drill that runs one build", ctx do
      assert {output, 0} = drive(ctx, "set -u; print_survivors malachi2; echo \"status=$?\"")
      refute output =~ "survivors:"
      assert output =~ "status=0"
    end
  end

  describe "start_checker and close_window" do
    test "keep each labelled window's log apart, and read the last one opened", ctx do
      script = """
      checker_run() { echo "checker output for $*"; }
      echo a > "$WORK/acked.log"
      start_checker 30 p1; close_window
      start_checker 40 p2; close_window
      start_checker 50; close_window
      ls "$WORK" | grep checker-
      """

      assert {output, 0} = drive(ctx, script)
      assert output =~ ~r/^checker-p1\.log$/m
      assert output =~ ~r/^checker-p2\.log$/m
      assert output =~ ~r/^checker-window\.log$/m
      # each close reads the log of the window it closes, which ran for its own number of seconds
      tails = Regex.scan(~r/^checker output for produce \S+ chaos_acked (\d+) /m, output, capture: :all_but_first)
      assert tails == [["30"], ["40"], ["50"]]
    end
  end

  describe "CHAOS_KEEP_EVIDENCE" do
    test "anything but empty or always is refused before the run starts", ctx do
      assert {output, 2} = drive(ctx, "echo started", [{"CHAOS_KEEP_EVIDENCE", "yes"}])
      assert output =~ "CHAOS_KEEP_EVIDENCE must be empty or always, not: yes"
      refute output =~ "started"
    end
  end

  describe "capture_logs" do
    test "saves a container's log, numbered in order, with an index naming the step", ctx do
      script = """
      capture_logs malachi-cluster-2 'phase 1 roll of malachi2'
      capture_logs malachi-cluster-3 'phase 1 roll of malachi3'
      ls "$WORK/logs"
      cat "$WORK/logs/index.txt"
      cat "$WORK/logs/01-malachi-cluster-2.log"
      """

      assert {output, 0} = drive(ctx, script)
      assert output =~ "01-malachi-cluster-2.log"
      assert output =~ "02-malachi-cluster-3.log"
      assert output =~ "01 malachi-cluster-2 phase 1 roll of malachi2"
      assert output =~ "02 malachi-cluster-3 phase 1 roll of malachi3"
      assert output =~ "log line of malachi-cluster-2"
    end

    test "says so, and does not fail the run, when the log cannot be read", ctx do
      assert {output, 0} =
               drive(ctx, "capture_logs malachi-cluster-1 'x'; echo \"failed=$FAILED\"", [{"STUB_LOGS", "fail"}])

      assert output =~ "could not read the log of malachi-cluster-1"
      assert output =~ "failed=0"
    end
  end

  describe "roll_node" do
    test "stops the node, keeps its log, requires progress while it is down, then recreates it", ctx do
      script = """
      sleep() { echo more >> "$WORK/acked.log"; }
      echo first > "$WORK/acked.log"
      roll_node malachi2 'phase 1 roll of malachi2'
      echo "status=$? failed=$FAILED"
      cat "$WORK/logs/index.txt"
      """

      assert {output, 0} = drive(ctx, script)
      assert output =~ "status=0 failed=0"
      assert output =~ ~r/^malachi2 stopped in \d+s \(phase 1 roll of malachi2\)$/m
      # one build for every node: nothing to tell the survivors apart by
      refute output =~ "survivors:"
      assert output =~ "01 malachi-cluster-2 phase 1 roll of malachi2"
      assert output =~ "acks kept flowing through phase 1 roll of malachi2, while malachi2 was down ("
      assert output =~ "acks kept flowing through phase 1 roll of malachi2, after the node rejoined"
      assert output =~ "malachi2 served a clean produce of its own after phase 1 roll of malachi2"

      # Stopped, then its log read (it belongs to a container the recreate deletes), then recreated.
      calls = docker_calls(ctx)
      stop_at = Enum.find_index(calls, &(&1 == "stop malachi2"))
      logs_at = Enum.find_index(calls, &(&1 == "logs malachi-cluster-2"))
      up_at = Enum.find_index(calls, &(&1 == "up -d malachi2"))
      assert (stop_at && logs_at && up_at && stop_at < logs_at) and logs_at < up_at
    end

    test "names the survivors' builds, and counts the outage from the stop rather than from the log read", ctx do
      # reading the log takes 5 seconds of the step's clock, and acks come only then
      script = """
      docker() {
        command docker "$@"
        if [ "$1" = logs ]; then SECONDS=$((SECONDS + 5)); echo more >> "$WORK/acked.log"; fi
      }
      sleep() { echo more >> "$WORK/acked.log"; }
      NODE_IMAGES=(drill:new drill:old drill:new)
      echo first > "$WORK/acked.log"
      roll_node malachi2 'p1: node 2 to NEW'
      """

      assert {output, 0} = drive(ctx, script)
      assert output =~ ~r/^survivors: malachi1=NEW malachi3=NEW$/m
      {after_s, _wait_start, _wait_end} = waited(output, "p1: node 2 to NEW, while malachi2 was down (1 -> 2)")
      assert after_s >= 5
    end

    test "fails a step whose acks stopped while the node was down, whatever comes after", ctx do
      # A build that stops serving whenever one node is down with it. Acks come back once the node does, so
      # growth measured across the recreate would pass; only growth while the node stays stopped says the
      # other two served without it.
      script = """
      sleep() { [ -e "$STUB_LOG.down" ] || echo more >> "$WORK/acked.log"; }
      echo first > "$WORK/acked.log"
      roll_node malachi2 'the roll'
      echo "status=$? failed=$FAILED"
      """

      assert {output, 0} = drive(ctx, script, [{"PROGRESS_TIMEOUT_S", "4"}])
      assert output =~ "FAIL: no produce was acknowledged through the roll, while malachi2 was down (stuck at 1)"
      assert output =~ "status=1 failed=1"
      # Brought back all the same, so the next step's node does not go down with this one still stopped; and
      # the step ends there, without checks that would only repeat the failure.
      assert "up -d malachi2" in docker_calls(ctx)
      refute output =~ "after the node rejoined"
    end

    test "fails a step whose acks stopped once the node rejoined", ctx do
      # The other two nodes acknowledge while this one is down, and nothing after: only growth measured once
      # the node is back says the cluster serves again.
      script = """
      sleep() { [ -e "$STUB_LOG.down" ] && echo more >> "$WORK/acked.log"; :; }
      echo first > "$WORK/acked.log"
      roll_node malachi2 'the roll'
      echo "status=$? failed=$FAILED"
      """

      assert {output, 0} = drive(ctx, script, [{"PROGRESS_TIMEOUT_S", "4"}])
      assert output =~ "acks kept flowing through the roll, while malachi2 was down (1 -> 2)"
      assert output =~ "FAIL: no produce was acknowledged through the roll, after the node rejoined (stuck at 2)"
      assert output =~ "status=1 failed=1"
    end

    test "fails the step when compose cannot stop the service, and recreates nothing", ctx do
      assert {output, 0} =
               drive(ctx, "roll_node malachi3 'the roll'; echo \"status=$? failed=$FAILED\"", [{"STUB_STOP", "fail"}])

      assert output =~ "FAIL: compose could not stop malachi3 (the roll)"
      assert output =~ "status=1 failed=1"
      refute Enum.any?(docker_calls(ctx), &(&1 == "up -d malachi3"))
    end

    test "fails a step whose replaced node does not serve, however many acks the others give", ctx do
      # Acks need only a quorum, so the two other nodes keep the count growing with the replaced node dead.
      script = """
      sleep() { echo more >> "$WORK/acked.log"; }
      echo first > "$WORK/acked.log"
      roll_node malachi2 'the roll'
      echo "status=$? failed=$FAILED"
      """

      assert {output, 0} = drive(ctx, script, [{"STUB_PRODUCE_FAILS_ON", "malachi2"}, {"PROGRESS_TIMEOUT_S", "4"}])
      assert output =~ "acks kept flowing through the roll, after the node rejoined"
      assert output =~ "FAIL: malachi2 did not serve a clean produce of its own after the roll"
      assert output =~ "status=1 failed=1"
      assert Enum.any?(docker_calls(ctx), &(&1 =~ "run --rm --no-deps loadtest --host malachi2 --scenario produce"))
    end

    test "gives a replaced node that is not serving yet a few tries before failing the step", ctx do
      # Healthy comes before serving: the node answers its HTTP check a few seconds before its broker does.
      script = """
      sleep() { echo more >> "$WORK/acked.log"; }
      echo first > "$WORK/acked.log"
      roll_node malachi2 'the roll'
      echo "status=$? failed=$FAILED"
      """

      env = [{"STUB_PRODUCE_FAILS_ON", "malachi2"}, {"STUB_PRODUCE_FAILS_TIMES", "2"}]
      assert {output, 0} = drive(ctx, script, env)
      assert output =~ "malachi2 served a clean produce of its own after the roll"
      assert output =~ "status=0 failed=0"
      assert Enum.count(docker_calls(ctx), &(&1 =~ "--host malachi2 --scenario produce")) == 3
    end

    test "gives up on a node that never serves after PROGRESS_TIMEOUT_S of wall clock, tries included", ctx do
      # Each try is a whole load test run of several seconds. Counting only the pauses between them let a node
      # that never serves hold the step for several times the timeout.
      script = """
      sleep() { echo more >> "$WORK/acked.log"; }
      echo first > "$WORK/acked.log"
      roll_node malachi2 'the roll'
      echo "status=$? failed=$FAILED"
      """

      # Counting only the (stubbed, instant) pauses would give four tries of three seconds; the wall clock
      # gives two, or one when this machine is loaded enough to push the first try past the deadline. Both
      # are the rule holding, so the assertion is the range and not the exact count.
      env = [{"STUB_PRODUCE_FAILS_ON", "malachi2"}, {"STUB_PRODUCE_SECONDS", "3"}, {"PROGRESS_TIMEOUT_S", "5"}]
      assert {output, 0} = drive(ctx, script, env)
      assert output =~ "FAIL: malachi2 did not serve a clean produce of its own after the roll"
      assert Enum.count(docker_calls(ctx), &(&1 =~ "--host malachi2 --scenario produce")) in 1..2
    end

    test "fails the step when compose cannot recreate the service", ctx do
      # Acks flow while the node is down, so the step gets as far as the recreate.
      script = """
      sleep() { echo more >> "$WORK/acked.log"; }
      echo first > "$WORK/acked.log"
      roll_node malachi3 'the roll'; echo "status=$? failed=$FAILED"
      """

      assert {output, 0} = drive(ctx, script, [{"STUB_UP", "fail"}])

      assert output =~ "FAIL: compose could not recreate malachi3 (the roll)"
      assert output =~ "status=1 failed=1"
    end

    test "fails the step when the cluster never gets back to 3/3 healthy", ctx do
      script = """
      sleep() { echo more >> "$WORK/acked.log"; }
      echo first > "$WORK/acked.log"
      roll_node malachi1 'the roll'; echo "status=$? failed=$FAILED"
      """

      assert {output, 0} = drive(ctx, script, [{"STUB_HEALTHY", "2"}])
      assert output =~ "FAIL: the cluster did not reconverge after the roll"
      assert output =~ "status=1 failed=1"
    end
  end

  describe "start_cluster" do
    # This build always serves the stream keys, so only the upgrade drill, whose cluster starts on an older
    # release, switches the flag on (`enable_stream_keys`).
    test "starts the cluster and leaves the producer_streams flag alone", ctx do
      assert {output, 0} = drive(ctx, "start_cluster; echo \"failed=$FAILED\"")
      assert output =~ "failed=0"
      calls = docker_calls(ctx)
      assert Enum.any?(calls, &String.starts_with?(&1, "up -d"))
      refute Enum.any?(calls, &(&1 =~ "malachi.flag enable producer_streams"))
      refute output =~ "the stream keys are on"
    end

    # The config and reshard drills run only on a workstation and source this library the same way, so this is
    # what stands in for running them: the generic helpers now live in scripts/cluster_lib.sh, and the drills'
    # cluster must still be found by its own prefix, three nodes, recreated from nothing.
    test "goes through cluster_lib with the drills' own prefix, node count and compose file", ctx do
      assert {output, 0} = drive(ctx, "start_cluster; wait_healthy && echo healthy")
      assert output =~ "cluster healthy"
      assert output =~ "healthy"
      assert output =~ ~r/host load: load average/
      calls = docker_calls(ctx)
      assert "ps --filter name=malachi-cluster- --format {{.Names}}" in calls
      assert "ps --filter name=malachi-cluster --filter health=healthy --format {{.Names}}" in calls

      assert ["down -v", "up -d --force-recreate malachi1 malachi2 malachi3" | _] =
               Enum.drop_while(calls, &(&1 != "down -v"))
    end
  end

  describe "enable_stream_keys" do
    test "switches the producer_streams flag on through node 1", ctx do
      assert {output, 0} = drive(ctx, "enable_stream_keys; echo \"failed=$FAILED\"")
      assert output =~ "the stream keys are on"
      assert output =~ "failed=0"

      assert ("exec malachi-cluster-1 sh -c cd /app && elixir --sname chaoscli --cookie \"$MALACHI_COOKIE\" -S mix " <>
                "malachi.flag enable producer_streams --node malachi@malachi1") in docker_calls(ctx)
    end

    test "a refused flag ends the run, naming the refusal", ctx do
      assert {output, 1} = drive(ctx, "enable_stream_keys; echo not-reached", [{"STUB_FLAG", "refused"}])
      assert output =~ "FAIL: the producer_streams flag could not be enabled: flag refused"
      refute output =~ "not-reached"
    end
  end

  describe "enable_storage_flags" do
    test "switches the flag on through node 1, then waits until each node sees it", ctx do
      assert {output, 0} =
               drive(ctx, "sleep() { :; }; enable_storage_flags; echo \"status=$? details=$CHAOS_DETAILS\"")

      assert output =~ "verbatim_replication is on, and every node sees it"
      assert output =~ ~s(status=0 details={"verbatim_replication":true,"batch_format":false})

      calls = docker_calls(ctx)
      enable = Enum.find_index(calls, &(&1 =~ ~r/^exec malachi-cluster-1 .*malachi\.flag enable verbatim_replication/))
      assert enable

      for n <- 1..3 do
        # The stub's first answer is false, as a node that has not refreshed yet gives: asked again, not accepted.
        asked =
          for {call, i} <- Enum.with_index(calls),
              call =~ "exec malachi-cluster-#{n} " and call =~ "ClusterFlagsCache, :enabled?, [:verbatim_replication]",
              do: {call, i}

        assert [{call, first}, {call, _second}] = asked
        assert call =~ "malachi@malachi#{n}"
        assert first > enable
      end
    end

    test "a refused flag is reported to the caller, naming the refusal", ctx do
      script = "enable_storage_flags; echo \"status=$? problem=$FLAG_PROBLEM\""
      assert {output, 0} = drive(ctx, script, [{"STUB_VERBATIM", "refused"}])
      assert output =~ "status=1 problem=the verbatim_replication flag could not be enabled: these nodes are not alive"
      refute Enum.any?(docker_calls(ctx), &(&1 =~ "ClusterFlagsCache"))
    end

    test "a node that never sees the flag fails the wait and is named", ctx do
      script = "sleep() { :; }; enable_storage_flags; echo \"status=$? problem=$FLAG_PROBLEM\""
      assert {output, 0} = drive(ctx, script, [{"STUB_FLAG_UNSEEN_BY", "malachi-cluster-2"}])
      assert output =~ "status=1 problem=node 2 never saw the verbatim_replication flag (last answer: 'false')"
      refute output =~ "every node sees it"
    end

    test "VERBATIM_REPLICATION=0 leaves the flag alone and records that", ctx do
      script = "enable_storage_flags; echo \"status=$? details=$CHAOS_DETAILS\""
      assert {output, 0} = drive(ctx, script, [{"VERBATIM_REPLICATION", "0"}])
      assert output =~ "storage flags: verbatim_replication=false batch_format=false"
      assert output =~ ~s(status=0 details={"verbatim_replication":false,"batch_format":false})
      refute Enum.any?(docker_calls(ctx), &(&1 =~ "malachi.flag"))
    end

    test "any other VERBATIM_REPLICATION is refused rather than guessed", ctx do
      script = "enable_storage_flags; echo \"status=$? problem=$FLAG_PROBLEM\""
      assert {output, 0} = drive(ctx, script, [{"VERBATIM_REPLICATION", "yes"}])
      assert output =~ "status=1 problem=VERBATIM_REPLICATION must be 0 or 1, got 'yes'"
      refute Enum.any?(docker_calls(ctx), &(&1 =~ "malachi.flag"))
    end

    test "BATCH_FORMAT=1 switches both on first, accepting the floor, and only then waits for each", ctx do
      script = "sleep() { :; }; enable_storage_flags; echo \"status=$? details=$CHAOS_DETAILS\""
      assert {output, 0} = drive(ctx, script, [{"BATCH_FORMAT", "1"}])
      assert output =~ "batch_format is on, and every node sees it"
      assert output =~ ~s(status=0 details={"verbatim_replication":true,"batch_format":true})

      flags = Enum.filter(docker_calls(ctx), &(&1 =~ "malachi.flag enable" or &1 =~ "ClusterFlagsCache"))
      assert [verbatim, batch, first_wait | _] = flags
      assert verbatim =~ "malachi.flag enable verbatim_replication --node"
      assert batch =~ "malachi.flag enable batch_format --accept-floor 0.30.0 --node"
      assert first_wait =~ "ClusterFlagsCache"
    end

    test "any other BATCH_FORMAT is refused before a flag is switched on", ctx do
      script = "enable_storage_flags; echo \"status=$? problem=$FLAG_PROBLEM\""
      assert {output, 0} = drive(ctx, script, [{"BATCH_FORMAT", "yes"}])
      assert output =~ "status=1 problem=BATCH_FORMAT must be 0 or 1, got 'yes'"
      refute Enum.any?(docker_calls(ctx), &(&1 =~ "malachi.flag"))
    end

    # A drill that goes on after a refusal writes its details from these.
    test "the modes a drill records stay null until every node has the flags", ctx do
      script = "sleep() { :; }; enable_storage_flags; echo \"modes=$VERBATIM_MODE/$BATCH_MODE\""

      for env <- [
            [{"STUB_VERBATIM", "refused"}],
            [{"STUB_FLAG_UNSEEN_BY", "malachi-cluster-2"}],
            [{"VERBATIM_REPLICATION", "yes"}],
            [{"BATCH_FORMAT", "yes"}]
          ] do
        assert {output, 0} = drive(ctx, script, env)
        assert output =~ "modes=null/null", inspect(env)
      end

      assert {output, 0} = drive(ctx, script, [{"BATCH_FORMAT", "1"}])
      assert output =~ "modes=true/true"
    end

    test "the config drill asks for both once its cluster is up and before its checker", ctx do
      drill = "docker-config-chaos.sh"
      File.cp!(Path.join(@scripts, drill), Path.join([ctx.root, "scripts", drill]))
      write_stub!(ctx.stubs, "sleep", "#!/usr/bin/env bash\nexit 0\n")

      # The nodes of the stub never take the new setting, so the drill fails in the end: what counts is the order.
      assert {_output, 0} = drive(ctx, "bash scripts/#{drill}; true", [{"PROGRESS_TIMEOUT_S", "1"}])
      calls = docker_calls(ctx)
      at = fn pattern -> Enum.find_index(calls, &(&1 =~ pattern)) end

      up = at.(~r/^up /)
      checker = at.("chaos_checker.exs produce")
      assert up && checker

      for flag <- ["verbatim_replication", "batch_format --accept-floor 0.30.0"] do
        switched = at.("malachi.flag enable #{flag}")
        assert switched && up < switched && switched < checker, flag
      end
    end

    # The drill itself, up to the line that asks for the flag: a refusal stops it there, so whatever it started by
    # then came before the flag.
    test "the node-fault drill asks for it once its cluster is up and before any traffic", ctx do
      drill = "docker-chaos-test.sh"
      File.cp!(Path.join(@scripts, drill), Path.join([ctx.root, "scripts", drill]))
      write_stub!(ctx.stubs, "sleep", "#!/usr/bin/env bash\nexit 0\n")

      assert {output, 0} =
               drive(ctx, "bash scripts/#{drill}; echo \"status=$?\"", [{"STUB_VERBATIM", "refused"}])

      assert output =~ "FAIL: the verbatim_replication flag could not be enabled"
      assert output =~ "status=1"
      calls = docker_calls(ctx)
      up = Enum.find_index(calls, &(&1 =~ ~r/^up /))
      flag = Enum.find_index(calls, &(&1 =~ "malachi.flag enable verbatim_replication"))
      assert up && flag && up < flag
      refute Enum.any?(calls, &(&1 =~ "chaos_checker.exs produce" or &1 =~ "--scenario produce"))
    end
  end

  describe "node_task and reshard_on_lease_holder" do
    test "node_task runs the mix task inside the node, short-named, against that node", ctx do
      assert {_output, 0} = drive(ctx, "node_task 2 'malachi.ring --show'")

      assert ("exec malachi-cluster-2 sh -c cd /app && elixir --sname chaoscli --cookie \"$MALACHI_COOKIE\" -S mix " <>
                "malachi.ring --show --node malachi@malachi2") in docker_calls(ctx)
    end

    test "walks the nodes until the lease holder accepts the reshard", ctx do
      assert {output, 0} =
               drive(ctx, "reshard_on_lease_holder 5; echo \"status=$?\"", [{"STUB_LEASE_HOLDER", "2"}])

      assert output =~ "reshard ran on node 2 (the lease holder)"
      assert output =~ "status=0"
      reshards = Enum.filter(docker_calls(ctx), &(&1 =~ "malachi.reshard --to 5"))
      assert length(reshards) == 2
    end

    test "stops at a refusal that is not about the lease, and prints it", ctx do
      assert {output, 0} =
               drive(ctx, "reshard_on_lease_holder 5; echo \"status=$?\"", [{"STUB_LEASE_HOLDER", "broken"}])

      assert output =~ "    reshard refused: the ring is busy"
      assert output =~ "status=1"
      assert Enum.count(docker_calls(ctx), &(&1 =~ "malachi.reshard")) == 1
    end

    test "fails when no node reports holding the lease", ctx do
      assert {output, 0} =
               drive(ctx, "reshard_on_lease_holder 5; echo \"status=$?\"", [{"STUB_LEASE_HOLDER", "none"}])

      assert output =~ "no node accepted the reshard; none reported holding the lease"
      assert output =~ "status=1"
    end
  end

  describe "volume_md5" do
    test "hashes every file of the log and control-plane directories read-only, in a stable order", ctx do
      assert {output, 0} = drive(ctx, "volume_md5 vol-3 some-image")
      assert output =~ "abc  ./malachi.format"

      assert ("run --rm -v vol-3:/data:ro --entrypoint sh some-image -c " <>
                "cd /data && test -d malachi_log && find malachi_log $(test -d malachi_ra && echo malachi_ra) " <>
                "-type f -exec md5sum {} + | sort -k 2") in docker_calls(ctx)
    end

    # The command the stub only records, run for real against a directory laid out like a node's volume.
    test "the command covers both directories, leaves out a missing control-plane one, and fails with no log", ctx do
      drive(ctx, "volume_md5 vol-3 img")
      call = Enum.find(docker_calls(ctx), &String.starts_with?(&1, "run --rm -v vol-3"))
      command = call |> String.split(" -c ", parts: 2) |> List.last()

      data = Path.join(ctx.tmp_dir, "data")
      File.mkdir_p!(Path.join(data, "malachi_log"))
      File.write!(Path.join([data, "malachi_log", "malachi.format"]), "1")
      local = String.replace(command, "cd /data", "cd #{data}")

      {log_only, 0} = System.cmd("sh", ["-c", local])
      assert log_only =~ "malachi_log/malachi.format"

      File.mkdir_p!(Path.join(data, "malachi_ra"))
      File.write!(Path.join([data, "malachi_ra", "names.dets"]), "x")
      {both, 0} = System.cmd("sh", ["-c", local])
      assert [_log, _ra] = String.split(both, "\n", trim: true)
      assert both =~ "malachi_ra/names.dets"

      File.rm_rf!(Path.join(data, "malachi_log"))
      assert {_output, status} = System.cmd("sh", ["-c", local], stderr_to_stdout: true)
      assert status != 0
    end

    test "returns non-zero when the volume cannot be read", ctx do
      assert {output, 0} = drive(ctx, "volume_md5 vol-3 img; echo \"status=$?\"", [{"STUB_RUN", "fail"}])
      assert output =~ ~r/^status=1$/m
    end
  end

  describe "finish" do
    test "keeps the saved container logs as evidence on a failed run", ctx do
      script = """
      capture_logs malachi-cluster-1 'before'
      fail 'something broke'
      finish 'LIB TEST'
      """

      assert {output, 1} = drive(ctx, script)
      assert output =~ "LIB TEST FAILED"
      assert [evidence] = Path.wildcard(Path.join([ctx.work_root, "evidence", "*", "*-node-logs"]))
      assert File.read!(Path.join(evidence, "01-malachi-cluster-1.log")) =~ "log line of malachi-cluster-1"
      assert File.read!(Path.join(evidence, "index.txt")) =~ "01 malachi-cluster-1 before"
    end

    test "prints the nodes' logs as the postmortem of a failed run only when the run started the cluster", ctx do
      own = "OWN_CLUSTER=1; fail 'something broke'; finish 'LIB TEST'"
      assert {output, 1} = drive(ctx, own)
      assert output =~ "postmortem: node state and logs"
      assert "logs --tail 200 malachi-cluster-1" in docker_calls(ctx)

      File.rm!(ctx.log)

      # A run that stopped before starting its cluster: those nodes, if any, are another run's.
      assert {output, 1} = drive(ctx, "fail 'something broke'; finish 'LIB TEST'")
      refute output =~ "postmortem"
      refute Enum.any?(docker_calls(ctx), &String.starts_with?(&1, "logs "))
      assert output =~ "LIB TEST FAILED"
    end

    test "keeps the whole log of the three nodes of a failed run, whether it finishes or aborts", ctx do
      named = "CHAOS_CERTIFICATION='LIB TEST'; abort_run 'never converged'"

      for ending <- ["fail 'something broke'; finish 'LIB TEST'", "abort_run 'never converged'", named] do
        File.rm_rf!(Path.join(ctx.work_root, "evidence"))
        assert {output, 1} = drive(ctx, "OWN_CLUSTER=1; #{ending}")
        assert output =~ "saved container logs kept in"

        # once each: an abort that goes through `finish` leaves the keeping to it
        assert [kept] = Path.wildcard(Path.join([ctx.work_root, "evidence", "*", "*-node-logs"]))
        assert length(Path.wildcard(Path.join(kept, "*.log"))) == 3

        for n <- 1..3 do
          assert File.read!(Path.join(kept, "0#{n}-malachi-cluster-#{n}.log")) =~ "log line of malachi-cluster-#{n}"
          assert File.read!(Path.join(kept, "index.txt")) =~ "0#{n} malachi-cluster-#{n} the run failed"
        end
      end

      # the whole log, unlike the postmortem's tail
      assert "logs malachi-cluster-1" in docker_calls(ctx)
    end

    test "keeps no node's log when the run aborts before starting its cluster: they would be another run's", ctx do
      assert {_output, 1} = drive(ctx, "abort_run 'the image did not build'")
      refute File.exists?(Path.join(ctx.work_root, "evidence"))
      refute Enum.any?(docker_calls(ctx), &String.starts_with?(&1, "logs "))
    end

    test "keeps nothing on a passing run", ctx do
      script = "capture_logs malachi-cluster-1 'before'; echo x > \"$WORK/checker-p1.log\"; finish 'LIB TEST'"
      assert {output, 0} = drive(ctx, script)
      assert output =~ "LIB TEST PASSED"
      refute File.exists?(Path.join(ctx.work_root, "evidence"))
    end

    test "keeps the checker logs beside the container logs on a failed run, and names them in the result", ctx do
      script = """
      capture_logs malachi-cluster-1 'before'
      echo 'PRODUCE t=1s' > "$WORK/checker-p1.log"
      echo 'PRODUCE t=2s' > "$WORK/checker-p2.log"
      fail 'something broke'
      finish 'LIB TEST'
      """

      result = Path.join(ctx.work_root, "result.json")
      assert {_output, 1} = drive(ctx, script, [{"CHAOS_RESULT_FILE", result}])
      assert [dir] = Path.wildcard(Path.join([ctx.work_root, "evidence", "*"]))
      assert File.ls!(dir) |> Enum.sort() == ["01-node-logs", "02-checker-logs"]
      assert File.ls!(Path.join(dir, "02-checker-logs")) |> Enum.sort() == ["checker-p1.log", "checker-p2.log"]
      assert File.read!(Path.join([dir, "02-checker-logs", "checker-p2.log"])) =~ "PRODUCE t=2s"
      assert %{"evidence_dir" => ^dir} = result |> File.read!() |> Jason.decode!()
    end

    test "with CHAOS_KEEP_EVIDENCE=always keeps them on a passing run too, and names none in the result", ctx do
      script = """
      capture_logs malachi-cluster-1 'before'
      echo 'PRODUCE t=1s' > "$WORK/checker-p1.log"
      finish 'LIB TEST'
      """

      result = Path.join(ctx.work_root, "result.json")
      env = [{"CHAOS_KEEP_EVIDENCE", "always"}, {"CHAOS_RESULT_FILE", result}]
      assert {output, 0} = drive(ctx, script, env)
      assert output =~ "LIB TEST PASSED"
      assert [dir] = Path.wildcard(Path.join([ctx.work_root, "evidence", "*"]))
      assert File.ls!(dir) |> Enum.sort() == ["01-node-logs", "02-checker-logs"]
      assert File.read!(Path.join([dir, "01-node-logs", "01-malachi-cluster-1.log"])) =~ "log line"
      assert %{"evidence_dir" => nil} = result |> File.read!() |> Jason.decode!()
      # the scratch dir holds the run's cookie and distribution certificates, and none of that is kept
      kept = Path.wildcard(Path.join([dir, "**", "*"]))
      assert kept != []
      refute Enum.any?(kept, &(&1 =~ ~r/dist|cookie|\.pem$|\.key$/))
    end

    test "keeps only what a run has: no container logs, no checker logs, and never the cookie", ctx do
      assert {_output, 0} =
               drive(ctx, "echo x > \"$WORK/checker-p1.log\"; finish 'LIB TEST'", [{"CHAOS_KEEP_EVIDENCE", "always"}])

      assert [dir] = Path.wildcard(Path.join([ctx.work_root, "evidence", "*"]))
      assert File.ls!(dir) == ["01-checker-logs"]
      File.rm_rf!(Path.join(ctx.work_root, "evidence"))

      assert {_output, 0} =
               drive(ctx, "capture_logs malachi-cluster-1 'x'; finish 'LIB TEST'", [{"CHAOS_KEEP_EVIDENCE", "always"}])

      assert [dir] = Path.wildcard(Path.join([ctx.work_root, "evidence", "*"]))
      assert File.ls!(dir) == ["01-node-logs"]
      File.rm_rf!(Path.join(ctx.work_root, "evidence"))

      assert {_output, 0} = drive(ctx, "finish 'LIB TEST'", [{"CHAOS_KEEP_EVIDENCE", "always"}])
      refute File.exists?(Path.join(ctx.work_root, "evidence"))
    end
  end

  describe "check_convergence and check_control_plane" do
    test "requires 3/3 healthy and the same control-plane state on every member", ctx do
      assert {output, 0} = drive(ctx, "check_convergence; echo \"failed=$FAILED\"")
      assert output =~ "3/3 healthy"
      assert output =~ "CONTROL-PLANE OK groups=9 projection=all"
      assert output =~ "every control-plane group holds the same state on every member"
      assert output =~ "failed=0"

      assert Enum.any?(
               docker_calls(ctx),
               &(&1 =~ "run --rm --no-deps -v " and
                   &1 =~
                     "--entrypoint sh loadtest -c cd /app && elixir --sname chaoschk --cookie \"$MALACHI_COOKIE\" -S mix " <>
                       "run --no-start /chaos_scripts/chaos_checker.exs control-plane " <>
                       "malachi@malachi1,malachi@malachi2,malachi@malachi3 --project all")
             )
    end

    test "fails naming a divergence", ctx do
      assert {output, 0} =
               drive(ctx, "check_convergence; echo \"failed=$FAILED\"", [{"STUB_CONTROL_PLANE", "diverged"}])

      assert output =~ "CONTROL-PLANE MISMATCH group=malachi_log_vn_0 index=40 state differs"
      assert output =~ "FAIL: the control plane diverged: members hold different states at the same index"
      assert output =~ "failed=1"
    end

    test "fails when the members never reach one index", ctx do
      assert {output, 0} =
               drive(ctx, "check_control_plane all; echo \"status=$?\"", [{"STUB_CONTROL_PLANE", "unsettled"}])

      assert output =~ "FAIL: the control plane never settled on every member (see the PENDING lines above)"
      assert output =~ "status=1"
    end

    test "fails, with the tail of its output, when the check itself did not run", ctx do
      assert {output, 0} = drive(ctx, "check_control_plane all; echo \"status=$?\"", [{"STUB_CONTROL_PLANE", "crash"}])
      assert output =~ "FAIL: the control-plane check did not run: ** (RuntimeError) boom"
      assert output =~ "status=1"
    end

    test "compares whole states on a stock cluster, whose services carry one tag each", ctx do
      # Compose tags every service's build on its own (<project>-malachi1, -malachi2, ...), so the tags
      # differ even though the three nodes run one build. The drill says what it runs; the tags are not asked.
      assert {output, 0} = drive(ctx, "check_control_plane all; echo \"status=$?\"")
      assert output =~ ~r/^status=0$/m
      assert Enum.any?(docker_calls(ctx), &(&1 =~ "control-plane"))
    end

    test "compares whole states when the drill declares one image on every node", ctx do
      assert {output, 0} =
               drive(ctx, "NODE_IMAGES=(img:new img:new img:new); check_control_plane all; echo \"status=$?\"")

      assert output =~ ~r/^status=0$/m
    end

    test "refuses to compare whole states while the drill declares different images", ctx do
      script = "NODE_IMAGES=(img:old img:new img:new); check_control_plane all; echo \"status=$?\""
      assert {output, 0} = drive(ctx, script)

      assert output =~
               "FAIL: harness error: whole control-plane states are comparable on one image only, " <>
                 "and the nodes run 2 (img:old img:new img:new)"

      assert output =~ "status=1"
      refute Enum.any?(docker_calls(ctx), &(&1 =~ "control-plane"))
    end

    test "compares the topics projection across different images", ctx do
      assert {output, 0} =
               drive(ctx, "NODE_IMAGES=(img:old img:new img:new); check_control_plane topics; echo \"status=$?\"")

      assert output =~ "status=0"
      assert Enum.any?(docker_calls(ctx), &(&1 =~ "--project topics"))
    end

    test "does not read the control plane of a cluster that is not healthy", ctx do
      assert {output, 0} =
               drive(ctx, "sleep() { :; }; check_convergence; echo \"failed=$FAILED\"", [{"STUB_HEALTHY", "2"}])

      assert output =~ "FAIL: cluster is not fully healthy at the end"
      refute Enum.any?(docker_calls(ctx), &(&1 =~ "control-plane"))
    end
  end

  describe "check_clean_produce" do
    test "produces through every host by default, without starting any node", ctx do
      assert {output, 0} = drive(ctx, "check_clean_produce; echo \"failed=$FAILED\"")
      assert output =~ "post-chaos produce clean: 100 rec/s"
      assert output =~ "failed=0"
      assert Enum.any?(docker_calls(ctx), &(&1 =~ "run --rm --no-deps loadtest --host malachi1,malachi2,malachi3"))
    end

    test "gives a cluster that is not serving yet a few tries, and records the clean one", ctx do
      env = [{"STUB_PRODUCE_FAILS_ON", "malachi1,malachi2,malachi3"}, {"STUB_PRODUCE_FAILS_TIMES", "1"}]
      assert {output, 0} = drive(ctx, "sleep() { :; }; check_clean_produce; echo \"failed=$FAILED\"", env)
      assert output =~ "post-chaos produce clean: 100 rec/s"
      assert output =~ "failed=0"
    end

    test "fails a cluster that never serves again, with what the last try said", ctx do
      env = [{"STUB_PRODUCE_FAILS_ON", "malachi1,malachi2,malachi3"}, {"PROGRESS_TIMEOUT_S", "2"}]
      assert {output, 0} = drive(ctx, "sleep() { :; }; check_clean_produce; echo \"failed=$FAILED\"", env)
      assert output =~ ~s(FAIL: post-chaos produce not clean: {"errors":5)
      assert output =~ "failed=1"
    end

    test "produces through the hosts it is given, while another node is down on purpose", ctx do
      assert {_output, 0} = drive(ctx, "check_clean_produce malachi1,malachi2")
      assert Enum.any?(docker_calls(ctx), &(&1 =~ "run --rm --no-deps loadtest --host malachi1,malachi2 "))
    end
  end

  describe "ring_show and ring_vnode_count" do
    test "read the recorded ring's vnode count through node 1", ctx do
      assert {output, 0} = drive(ctx, "echo \"count=$(ring_vnode_count)\"")
      assert output =~ "count=5"
      assert Enum.any?(docker_calls(ctx), &(&1 =~ "mix malachi.ring --show --node malachi@malachi1"))
    end

    test "retry a ring store that cannot answer yet, and give up with what it said", ctx do
      assert {output, 0} =
               drive(ctx, "sleep() { :; }; ring_show; echo \"status=$?\"", [{"STUB_RING", "unreadable"}])

      assert output =~ "ring store not ready"
      assert output =~ ~r/^status=1$/m
      assert Enum.count(docker_calls(ctx), &(&1 =~ "malachi.ring --show")) == 20
    end
  end

  describe "the result and the teardown" do
    test "finish removes the images this run built, after the containers are gone", ctx do
      assert {_output, 0} = drive(ctx, "OWN_CLUSTER=1; OWN_IMAGES=(img:old img:new); finish 'LIB TEST'")
      calls = docker_calls(ctx)
      down_at = Enum.find_index(calls, &(&1 == "down"))
      rm_at = Enum.find_index(calls, &(&1 == "image rm img:old img:new"))
      assert down_at && rm_at && down_at < rm_at
    end

    test "a run that has to abort still writes its result and removes its images, when it named itself", ctx do
      result = Path.join(ctx.work_root, "abort.json")
      File.mkdir_p!(ctx.work_root)

      script =
        "CHAOS_CERTIFICATION='LIB TEST'; OWN_IMAGES=(img:old); abort_run 'the image did not build'; echo not-reached"

      assert {output, 1} = drive(ctx, script, [{"CHAOS_RESULT_FILE", result}])
      assert output =~ "FAIL: the image did not build"
      assert output =~ "LIB TEST FAILED"
      refute output =~ "not-reached"
      assert "image rm img:old" in docker_calls(ctx)

      assert %{"verdict" => "failed", "failures" => ["the image did not build"]} =
               result |> File.read!() |> Jason.decode!()
    end

    test "a run with nothing to certify is recorded as skipped, with its reason, and exits 0", ctx do
      result = Path.join(ctx.work_root, "skip.json")
      File.mkdir_p!(ctx.work_root)
      script = "CHAOS_CERTIFICATION='LIB TEST'; skip_run 'nothing to roll from'; echo not-reached"

      assert {output, 0} = drive(ctx, script, [{"CHAOS_RESULT_FILE", result}])
      assert output =~ "LIB TEST SKIPPED: nothing to roll from"
      refute output =~ "not-reached"

      assert %{"verdict" => "skipped", "skip_reason" => "nothing to roll from"} =
               result |> File.read!() |> Jason.decode!()
    end

    test "finish tears down only a cluster this run started", ctx do
      # A run that ends before start_cluster (an image that did not build) must not take down a cluster of
      # the same compose project that another run is using.
      assert {_output, 1} = drive(ctx, "fail 'no cluster yet'; finish 'LIB TEST'")
      refute "down" in docker_calls(ctx)

      assert {_output, 0} = drive(ctx, "OWN_CLUSTER=1; finish 'LIB TEST'")
      assert "down" in docker_calls(ctx)
    end

    test "a run that has to abort without a name prints its nodes' postmortem and stops", ctx do
      # A cluster and an image this run owns, so a `finish` reached by mistake would leave a trace: it would
      # take the cluster down, remove the image and print the FAILED line. The postmortem is printed: a cluster
      # that never converged says why only in its nodes' state and logs.
      script = "OWN_CLUSTER=1; OWN_IMAGES=(img:x); abort_run 'cluster never converged'; echo not-reached"
      assert {output, 1} = drive(ctx, script)
      assert output =~ "FAIL: cluster never converged"
      refute output =~ "not-reached"
      assert output =~ "postmortem: node state and logs"
      assert Enum.any?(docker_calls(ctx), &String.starts_with?(&1, "inspect malachi-cluster-1"))
      assert "logs --tail 200 malachi-cluster-1" in docker_calls(ctx)
      refute output =~ "FAILED (see FAIL lines above)"
      refute Enum.any?(docker_calls(ctx), &(&1 == "down" or String.starts_with?(&1, "image rm")))

      File.rm!(ctx.log)

      # Before it started a cluster, the nodes, if any, are another run's.
      assert {output, 1} = drive(ctx, "abort_run 'the image did not build'")
      refute output =~ "postmortem"
      refute Enum.any?(docker_calls(ctx), &String.starts_with?(&1, "logs "))
    end

    test "finish removes no image when the run built none", ctx do
      assert {_output, 0} = drive(ctx, "finish 'LIB TEST'")
      refute Enum.any?(docker_calls(ctx), &String.starts_with?(&1, "image rm"))
    end

    test "the result carries a drill's own details, and null without them", ctx do
      result = Path.join(ctx.work_root, "r.json")
      File.mkdir_p!(ctx.work_root)

      script = "CHAOS_DETAILS='{\"old_ref\":\"v1\"}'; finish 'LIB TEST'"
      assert {_output, 0} = drive(ctx, script, [{"CHAOS_RESULT_FILE", result}])
      assert %{"details" => %{"old_ref" => "v1"}} = result |> File.read!() |> Jason.decode!()

      assert {_output, 0} = drive(ctx, "finish 'LIB TEST'", [{"CHAOS_RESULT_FILE", result}])
      assert %{"details" => nil, "verdict" => "passed"} = result |> File.read!() |> Jason.decode!()
    end
  end

  # Sources the library in the tree, the way a drill does, then runs `body` in the same shell.
  # The seconds a require_progress line says its step waited, and that wait in epoch seconds.
  defp waited(output, what) do
    [_, after_s, wait_start, wait_end] =
      Regex.run(~r/#{Regex.escape(what)} after (\d+)s wait_start=(\d+) wait_end=(\d+)/, output)

    {String.to_integer(after_s), String.to_integer(wait_start), String.to_integer(wait_end)}
  end

  # What a step that put `seconds` on its clock may report: that, or one more. Bash's SECONDS goes on counting the
  # real time under what a stubbed sleep adds to it, so it can cross a second while the script runs.
  defp on_clock(seconds), do: seconds..(seconds + 1)

  defp drive(ctx, body, env \\ []) do
    base = [
      {"PATH", "#{ctx.stubs}:#{System.get_env("PATH")}"},
      {"STUB_LOG", ctx.log},
      {"CHAOS_WORK_ROOT", ctx.work_root},
      {"CHAOS_RESULT_FILE", nil},
      {"PROGRESS_TIMEOUT_S", nil},
      {"CHAOS_KEEP_EVIDENCE", nil},
      {"RF", "3"},
      {"CHAOS_TOPIC", "chaos_acked"},
      {"TREE", ctx.root}
    ]

    env = Enum.reduce(env, base, fn {key, value}, acc -> List.keystore(acc, key, 0, {key, value}) end)
    # The tree is passed by name: a tmp dir is named after its test, and a test name may hold a quote.
    script = "cd \"$TREE\" && . scripts/chaos_lib.sh && {\n#{body}\n}"
    System.cmd(System.find_executable("bash"), ["-c", script], env: env, stderr_to_stdout: true)
  end

  defp docker_calls(ctx) do
    if File.exists?(ctx.log), do: String.split(File.read!(ctx.log), "\n", trim: true), else: []
  end

  defp write_stub!(dir, name, body) do
    path = Path.join(dir, name)
    File.write!(path, body)
    File.chmod!(path, 0o755)
  end

  # Answers from these variables:
  #   STUB_LOGS          fail: `docker logs` fails
  #   STUB_UP            fail: `compose up` fails
  #   STUB_HEALTHY       how many containers `docker ps --filter health=healthy` lists (default 3)
  #   STUB_LEASE_HOLDER  the node that accepts a reshard, `none`, or `broken` (node 1 refuses for another reason)
  #   STUB_VERBATIM      refused: the verbatim_replication flag is refused
  #   STUB_FLAG_UNSEEN_BY  a container whose node never sees that flag
  #   STUB_RUN           fail: `docker run` fails
  #   STUB_CONTROL_PLANE ok (default), diverged, unsettled or crash: the checker's control-plane mode
  #   STUB_RING          unreadable: the ring store never answers
  #   STUB_PRODUCE_FAILS_ON  a host: a loadtest through that host alone reports errors
  #   STUB_PRODUCE_FAILS_TIMES  how many times it does before one comes back clean (default: always)
  #   STUB_PRODUCE_SECONDS      how long each of those runs takes, in real seconds (default: none)
  defp docker_stub do
    ~S"""
    #!/usr/bin/env bash
    args="$*"
    if [ "$1" = compose ]; then
      shift
      while [ "$1" = -f ]; do shift 2; done
      args="$*"
    fi
    echo "${args//$'\n'/ }" >> "$STUB_LOG"

    case "$1" in
      ps)
        case "$*" in
          *health=healthy*)
            for i in $(seq 1 "${STUB_HEALTHY:-3}"); do echo "malachi-cluster-$i"; done ;;
        esac ;;
      logs)
        [ "${STUB_LOGS:-}" = fail ] && { echo "Error: no such container" >&2; exit 1; }
        echo "log line of $2" ;;
      # A marker file says a node is stopped, so a test's `sleep` can give acks only while it is, or only after.
      stop)
        [ "${STUB_STOP:-}" = fail ] && exit 1
        touch "$STUB_LOG.down"
        exit 0 ;;
      up)
        [ "${STUB_UP:-}" = fail ] && exit 1
        rm -f "$STUB_LOG.down"
        exit 0 ;;
      exec)
        case "$*" in
          *"malachi.flag enable verbatim_replication"*)
            if [ "${STUB_VERBATIM:-}" = refused ]; then echo "these nodes are not alive or do not support that flag: x"; exit 1; fi
            echo "cluster flag enabled: verbatim_replication"; exit 0 ;;
          *"malachi.flag enable batch_format"*)
            # Without the acceptance the task prints what it ends and changes nothing.
            [[ "$*" == *"--accept-floor 0.30.0 "* ]] || { echo "batch_format is off; nothing was done."; exit 0; }
            echo "cluster flag enabled: batch_format"; exit 0 ;;
          *"ClusterFlagsCache, :enabled?, ["*)
            [ "$2" = "${STUB_FLAG_UNSEEN_BY:-}" ] && { echo false; exit 0; }
            # Each node learns of a flag on its own refresh: the first answer is still no.
            seen="$*"; seen="${seen##*:enabled?, [:}"; seen="$STUB_LOG.seen.$2.${seen%%]*}"
            if [ -f "$seen" ]; then echo true; else touch "$seen"; echo false; fi ;;
          *"malachi.flag enable producer_streams"*)
            if [ "${STUB_FLAG:-}" = refused ]; then echo "flag refused: nodes do not support that flag: x"; exit 1; fi
            echo "cluster flag enabled: producer_streams"; exit 0 ;;
          *"malachi.ring --show"*)
            if [ "${STUB_RING:-}" = unreadable ]; then echo "ring store not ready"; exit 1; fi
            echo "durable ring: version 3, 5 vnodes (ring size 1024)"; exit 0 ;;
          *malachi.reshard*)
            node="${2##*-}"
            case "${STUB_LEASE_HOLDER:-1}" in
              broken) echo "reshard refused: the ring is busy"; exit 1 ;;
              "$node") echo "resharded to 5"; exit 0 ;;
              *) echo "this node does not hold the cluster lease; try another node"; exit 1 ;;
            esac ;;
        esac ;;
      inspect)
        # As compose tags a build: one tag per service, even for one build.
        case "$*" in *Config.Image*) echo "project-malachi${2##*-}" ;; esac ;;
      run)
        case "$*" in
          *"chaos_checker.exs control-plane"*)
            case "${STUB_CONTROL_PLANE:-ok}" in
              ok) echo "CONTROL-PLANE OK groups=9 projection=all" ;;
              diverged)
                echo "CONTROL-PLANE MISMATCH group=malachi_log_vn_0 index=40 state differs: a=1 b=2 c=1"
                echo "CONTROL-PLANE DIVERGED projection=all"
                exit 1 ;;
              unsettled)
                echo "CONTROL-PLANE PENDING group=malachi_log_vn_0 indexes differ: a=1 b=2 c=2"
                echo "CONTROL-PLANE UNSETTLED projection=all"
                exit 1 ;;
              crash) echo "** (RuntimeError) boom"; exit 1 ;;
            esac
            exit 0 ;;
          *"--host ${STUB_PRODUCE_FAILS_ON:-none} "*)
            n=$(( $(cat "$STUB_LOG.produce" 2>/dev/null || echo 0) + 1 ))
            echo "$n" > "$STUB_LOG.produce"
            [ -n "${STUB_PRODUCE_SECONDS:-}" ] && /bin/sleep "$STUB_PRODUCE_SECONDS"
            if [ -z "${STUB_PRODUCE_FAILS_TIMES:-}" ] || [ "$n" -le "$STUB_PRODUCE_FAILS_TIMES" ]; then
              echo '{"errors":5,"dropped":0,"records_per_s":0}'
            else
              echo '{"errors":0,"dropped":0,"records_per_s":100}'
            fi
            exit 0 ;;
          *--scenario*) echo '{"errors":0,"dropped":0,"records_per_s":100}'; exit 0 ;;
        esac
        [ "${STUB_RUN:-}" = fail ] && exit 1
        echo "abc  ./malachi.format" ;;
      *) : ;;
    esac
    """
  end
end
