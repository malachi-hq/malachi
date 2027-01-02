defmodule RetentionChaosTest do
  # scripts/docker-retention-chaos.sh certifies the deletes of a cluster. What it decides from the checker's lines, and
  # when it refuses to call a run a pass, needs no cluster: the drill runs for real in a throwaway tree with stubs first
  # on the PATH. `docker` logs every call, with node 2's clock, and answers from STUB_* variables; `sleep` returns at
  # once.
  #
  # Async: every test has its own tree, stubs, log and result under its tmp_dir.
  use ExUnit.Case, async: true

  @moduletag :tmp_dir
  @moduletag timeout: 180_000

  @root Path.expand("../..", __DIR__)
  @scripts ~w(docker-retention-chaos.sh chaos_lib.sh cluster_lib.sh cluster_dist_lib.sh upgrade_lib.sh
              generate-dist-certs.sh)
  @mutations "test/support/retention_mutations"

  setup_all do
    for tool <- ~w(bash jq awk sed uptime openssl timeout git tar) do
      System.find_executable(tool) || flunk("#{tool} is required to test scripts/docker-retention-chaos.sh")
    end

    :ok
  end

  setup %{tmp_dir: dir} do
    root = Path.join(dir, "tree")

    files =
      ["mix.exs", "benchmark/Dockerfile.loadtest"] ++
        Enum.map(@scripts, &Path.join("scripts", &1)) ++
        Enum.map(Path.wildcard(Path.join([@root, @mutations, "*.patch"])), &Path.relative_to(&1, @root)) ++
        ~w(lib/malachi/retention/expirer.ex lib/malachi/retention/orphan_sweeper.ex
           lib/malachi/cluster/retention.ex lib/malachi/broker/segment_read.ex)

    for file <- files do
      File.mkdir_p!(Path.dirname(Path.join(root, file)))
      File.cp!(Path.join(@root, file), Path.join(root, file))
    end

    # A repository of its own: the drill lists its files through git, and this tree sits in an ignored directory.
    {_, 0} = System.cmd("git", ["init", "-q"], cd: root, stderr_to_stdout: true)

    stubs = Path.join(dir, "stubs")
    File.mkdir_p!(stubs)
    write_stub!(stubs, "docker", docker_stub())
    write_stub!(stubs, "sleep", "#!/usr/bin/env bash\nexit 0\n")

    %{root: root, stubs: stubs, log: Path.join(dir, "docker.log"), result: Path.join(dir, "result.json")}
  end

  describe "a run that passes" do
    test "runs the five phases, prints its window terms and records what retention did", ctx do
      assert {output, 0} = run_drill(ctx)
      assert output =~ "RETENTION CERTIFICATION PASSED"
      assert output =~ "orphan minimum age          56000 = 10000 (policy) + 1000 (sweep) + 45000 (kill)"
      assert output =~ "orphans gone within         111000 = 56000 (minimum age) + 2 x 5000 (sightings) + 15000"
      assert output =~ "hole with right clocks      17000 = 2 x 1000 (sweeps) + 2 x 5000 (calls) + 5000"

      assert %{"verdict" => "passed", "details" => details} = result(ctx)
      assert details["phases"] == ~w(kill young slow-group race skew)
      assert details["negative_control"] == nil
      assert details["violations"] == []
      assert details["orphan_directories"] == %{"found" => 5, "removed" => 5}
      assert details["largest_gap_past_policy_ms"] == 21_500
      assert details["segments_expired"] == 12 * 6

      assert Enum.map(details["topics"], & &1["topic"]) ==
               ~w(ret_kill ret_young ret_slow ret_busy_3 ret_behind ret_ahead)

      assert Enum.any?(details["counters"], &(&1 =~ ~r/^kill COUNTERS node=malachi@malachi1 .*skips=0/))
      assert details["window"]["orphan_budget_ms"] == 111_000
      assert details["window"]["skew_s"] == 30
    end

    test "kills the node that was expiring, looks at the survivors, and starts it again", ctx do
      assert {_output, 0} = run_drill(ctx, [{"PHASES", "kill"}])
      calls = docker_calls(ctx)

      assert in_order?(calls, [
               "seam-arm malachi@malachi1,malachi@malachi2,malachi@malachi3 ret_kill before_replicas",
               "kill -s KILL malachi-cluster-2",
               "orphans malachi@malachi1,malachi@malachi3 ret_kill some",
               "start malachi-cluster-2",
               "orphans malachi@malachi1,malachi@malachi2,malachi@malachi3 ret_kill none 111000"
             ])
    end

    test "holds the topic between the pause and the release", ctx do
      assert {output, 0} = run_drill(ctx, [{"PHASES", "young"}])
      assert output =~ "the control plane refused to delete ret_young-r0-s4"

      assert in_order?(docker_calls(ctx), [
               "ret_young before_control_plane",
               "malachi.hold set ret_young --reason drill",
               "seam-release",
               "verify-retention",
               "segment=ret_young-r0-s4 malachi1=/copies/malachi1/malachi_log"
             ])
    end

    test "the group's policy waits for it, and it reads past the policy's age", ctx do
      assert {_output, 0} = run_drill(ctx, [{"PHASES", "slow-group"}])
      calls = docker_calls(ctx)
      assert Enum.any?(calls, &(&1 =~ "--set consumer_groups=slow --set retention.max_pin_age_ms=600000"))
      assert Enum.any?(calls, &(&1 =~ "slow-group malachi1"))
      assert Enum.any?(calls, &(&1 =~ "/chaos/slow.stop 47000"))
    end

    test "the race moves the topic the ring says will move", ctx do
      assert {output, 0} = run_drill(ctx, [{"PHASES", "race"}])
      assert output =~ "the reshard will move ret_busy_3"

      assert in_order?(docker_calls(ctx), [
               "create-topics",
               "open-head malachi@malachi1,malachi@malachi2,malachi@malachi3 ret_idle",
               "malachi.hold set ret_busy_3",
               "ret_idle 10 /chaos/acked-ret_idle.log"
             ])

      # Both run beside node 1 at once, and two VMs of one name there refuse each other.
      assert Enum.any?(docker_calls(ctx), &(&1 =~ "--sname chaospurge" and &1 =~ "malachi.purge"))
      assert Enum.any?(docker_calls(ctx), &(&1 =~ "--sname chaoscli" and &1 =~ "malachi.reshard"))

      assert Enum.any?(docker_calls(ctx), &(&1 =~ "malachi.reshard --to 6"))
      assert Enum.any?(docker_calls(ctx), &(&1 =~ "malachi.purge ret_busy_3 --before"))
    end

    test "only node 2 is started again with another clock, behind, ahead, then right", ctx do
      assert {_output, 0} = run_drill(ctx, [{"PHASES", "skew"}])

      assert ctx |> docker_calls() |> Enum.filter(&(&1 =~ "up -d --no-deps malachi2")) == [
               "up -d --no-deps malachi2 | clock=-30 preload=/usr/lib/faketime/libfaketimeMT.so.1",
               "up -d --no-deps malachi2 | clock=+30 preload=/usr/lib/faketime/libfaketimeMT.so.1",
               "up -d --no-deps malachi2 | clock= preload="
             ]
    end
  end

  describe "a broken invariant" do
    for {phase, env, message} <- [
          {"kill", {"STUB_ORPHANS", "left"}, "kill: directories of deleted segments are still on disk"},
          {"young", {"STUB_VERIFY", "FAILED"}, "young: records the policy owes, or segments the control plane lists"},
          {"young", {"STUB_COPIES", "bad"}, "young: the copies of ret_young-r0-s4, whose delete was refused"},
          {"slow-group", {"STUB_GROUP", "FAILED"}, "slow-group: retention skipped a listed group"},
          {"race", {"STUB_FOLLOW", "FAILED"}, "race: a reader of the busy topic stopped short"},
          {"race", {"STUB_VERIFY", "FAILED"}, "race: records the policy owes, or segments the control plane lists"},
          {"race", {"STUB_WEDGED", "FAILED"}, "race: a reader of the idle topic is wedged"},
          {"race", {"STUB_IDLE", "FAILED"}, "race: records written after an empty segment was rolled"},
          {"skew", {"STUB_OTHER_HOLES", "1"},
           "skew: segments of ret_behind left while older ones of their range stayed"},
          {"kill", {"STUB_HOLES", "1"}, "kill: segments of ret_kill left while older ones of their range stayed"}
        ] do
      @phase phase
      @env_var env
      @message message
      test "#{elem(env, 0)}=#{elem(env, 1)} fails #{phase} as a violation", ctx do
        assert {output, 1} = run_drill(ctx, [{"PHASES", @phase}, @env_var])
        assert output =~ "FAIL: " <> @message
        assert %{"verdict" => "failed", "details" => %{"violations" => violations}} = result(ctx)
        assert Enum.any?(violations, &String.starts_with?(&1, @message))
      end
    end
  end

  test "the orphans left behind are not counted as removed", ctx do
    assert {_output, 1} = run_drill(ctx, [{"PHASES", "kill"}, {"STUB_ORPHANS", "left"}])
    assert result(ctx)["details"]["orphan_directories"] == %{"found" => 5, "removed" => 4}
  end

  describe "the known failure of the skew phase" do
    test "is printed and recorded, and does not fail the run", ctx do
      assert {output, 0} = run_drill(ctx, [{"PHASES", "skew"}, {"STUB_HOLES", "1"}])
      assert output =~ "KNOWN FAILURE: skew: segments of ret_behind left"
      assert output =~ "PASSED: every invariant held but the known failure of the skew phase, found 2 time(s)"
      refute output =~ "was not found"

      assert %{"verdict" => "passed", "details" => details} = result(ctx)
      assert details["violations"] == []
      assert ["skew: segments of ret_behind" <> _, "skew: segments of ret_ahead" <> _] = details["known_failures"]
    end

    test "counts as any other once the mark is gone", ctx do
      env = [{"PHASES", "skew"}, {"STUB_HOLES", "1"}, {"KNOWN_FAILURES", "none"}]
      assert {output, 1} = run_drill(ctx, env)
      assert output =~ "FAIL: skew: segments of ret_behind left"
      assert %{"details" => %{"known_failures" => [], "violations" => [_, _]}} = result(ctx)
    end

    test "a run that does not find it says the mark can go", ctx do
      assert {output, 0} = run_drill(ctx, [{"PHASES", "skew"}])
      assert output =~ "the known failure of this phase was not found"
      assert output =~ "PASSED: every invariant held through all events"
    end
  end

  describe "a phase that proved nothing fails, and accuses no invariant" do
    for {phase, env, message} <- [
          {"kill", {"STUB_SEAM", "timeout"}, "kill: no expiry was stopped between the two deletes"},
          {"kill", {"STUB_LISTED", "true"}, "kill: the control plane still listed"},
          {"kill", {"STUB_HELD_BY", "malachi@malachi1"}, "kill: ret_kill-r0-s4 was on malachi@malachi1"},
          {"kill", {"STUB_ORPHANS", "never"}, "kill: the survivors hold no orphan"},
          {"kill", {"STUB_ORPHANS", "unread"}, "kill: the nodes could not be searched"},
          {"young", {"STUB_SEAM", "timeout"}, "young: no expiry was stopped before its delete"},
          {"young", {"STUB_REPLY", ":ok"}, "young: the delete of ret_young-r0-s4 was not refused"},
          {"young", {"STUB_EXPIRED", "0"}, "young: nothing expired"},
          {"young", {"STUB_VERIFY", "VACUOUS"}, "young: the topic could not be verified"},
          {"young", {"STUB_COPIES", "crash"}, "young: the copies of ret_young-r0-s4 could not be read"},
          {"young", {"STUB_ACKED", "0"}, "nothing was acknowledged on ret_young"},
          {"slow-group", {"STUB_OVERDUE", "0"}, "slow-group: no segment outlived the policy's age"},
          {"slow-group", {"STUB_GROUP", "VACUOUS"}, "slow-group: the group could not be read to the end"},
          {"race", {"STUB_MOVES", "0"}, "race: the reshard did not move the busy topic"},
          {"race", {"STUB_PURGED", "0"}, "race: no segment went for a purge"},
          {"race", {"STUB_PURGE_STATUS", "1"}, "race: no purge succeeded"},
          {"race", {"STUB_EMPTY", "0"}, "race: the idle topic's empty segment was not rolled"},
          {"race", {"STUB_RESHARD_STATUS", "1"}, "race: the reshard failed under load"},
          {"race", {"STUB_FOLLOW", "VACUOUS"}, "race: the busy topic could not be followed"},
          {"race", {"STUB_WEDGED", "VACUOUS"}, "race: the idle topic could not be followed"},
          {"race", {"STUB_IDLE", "VACUOUS"}, "race: the idle topic could not be verified"},
          {"race", {"STUB_RING", "none"}, "no topic the reshard would move was found"},
          {"skew", {"STUB_OFF_CLOCK", "0"}, "skew: node 2 sealed no segment of ret_behind"},
          {"skew", {"STUB_CLOCK_STUCK", "1"}, "skew: offset_ms of malachi@malachi2 is 30000ms from the -30000ms"},
          {"skew", {"STUB_NO_LIB", "1"}, "skew: the image has no /usr/lib/faketime/libfaketimeMT.so.1"},
          {"skew", {"STUB_HISTORY", "crash"}, "the history of ret_behind could not be read"}
        ] do
      @phase phase
      @env_var env
      @message message
      test "#{elem(env, 0)}=#{elem(env, 1)} fails #{phase}", ctx do
        assert {output, 1} = run_drill(ctx, [{"PHASES", @phase}, @env_var])
        assert output =~ "FAIL: " <> @message
        assert %{"verdict" => "failed"} = result = result(ctx)
        assert get_in(result, ["details", "violations"]) in [[], nil]
      end
    end
  end

  describe "a negative control" do
    for {mutation, phase, env} <- [
          {"no_orphan_sweep", "kill", {"STUB_ORPHANS", "left"}},
          {"unconditional_delete", "young", {"STUB_VERIFY", "FAILED"}},
          {"no_pin", "slow-group", {"STUB_GROUP", "FAILED"}},
          {"no_zero_length_guard", "race", {"STUB_WEDGED", "FAILED"}}
        ] do
      @mutation mutation
      @phase phase
      @env_var env
      test "#{mutation} passes when #{phase} notices it, and runs nothing else", ctx do
        assert {output, 0} = run_drill(ctx, [{"RETENTION_MUTATION", @mutation}, @env_var])
        assert output =~ "control: #{@phase} caught #{@mutation}"
        assert output =~ "RETENTION NEGATIVE CONTROL (#{@mutation}) PASSED: the #{@phase} phase found the violation"

        assert %{"verdict" => "passed", "details" => details} = result(ctx)
        assert details["negative_control"] == @mutation
        assert details["phases"] == [@phase]
        assert [_ | _] = details["violations"]
        assert Enum.any?(docker_calls(ctx), &(&1 =~ "build -q -t malachi-retention:#{@mutation}"))
      end
    end

    test "fails when the phase does not notice", ctx do
      assert {output, 1} = run_drill(ctx, [{"RETENTION_MUTATION", "no_orphan_sweep"}])
      assert output =~ "FAIL: control: kill did not notice that no_orphan_sweep took its guard out"
    end

    test "fails when the run failed for another reason as well", ctx do
      env = [{"RETENTION_MUTATION", "no_orphan_sweep"}, {"STUB_ORPHANS", "left"}, {"STUB_LISTED", "true"}]
      assert {output, 1} = run_drill(ctx, env)
      assert output =~ "FAIL: control: the run failed for reasons of its own besides the violation"
    end

    test "fails when a node does not run the mutation", ctx do
      assert {output, 1} = run_drill(ctx, [{"RETENTION_MUTATION", "no_pin"}, {"STUB_UNMUTATED", "1"}])
      assert output =~ "FAIL: node 1 does not run the no_pin mutation"
    end
  end

  describe "the knobs" do
    test "an unknown phase or mutation is refused before anything starts", ctx do
      assert {output, 2} = run_drill(ctx, [{"PHASES", "kill nap"}])
      assert output =~ "PHASES names no phase of this drill: nap"
      assert {output, 2} = run_drill(ctx, [{"RETENTION_MUTATION", "nope"}])
      assert output =~ "RETENTION_MUTATION names no mutation"
      assert {output, 2} = run_drill(ctx, [{"KNOWN_FAILURES", "kill"}])
      assert output =~ "KNOWN_FAILURES is skew or none, got: kill"
      refute File.exists?(ctx.log)
    end
  end

  defp in_order?(calls, wanted) do
    Enum.reduce_while(wanted, calls, fn text, rest ->
      case Enum.drop_while(rest, &(not String.contains?(&1, text))) do
        [] -> {:halt, {:missing, text}}
        [_found | after_it] -> {:cont, after_it}
      end
    end)
    |> case do
      {:missing, text} -> flunk("no call after the others has #{inspect(text)}:\n" <> Enum.join(calls, "\n"))
      _rest -> true
    end
  end

  defp run_drill(ctx, env \\ []) do
    System.cmd("bash", [Path.join(ctx.root, "scripts/docker-retention-chaos.sh")],
      cd: ctx.root,
      stderr_to_stdout: true,
      env:
        [
          {"PATH", ctx.stubs <> ":" <> System.get_env("PATH")},
          {"STUB_LOG", ctx.log},
          {"CHAOS_RESULT_FILE", ctx.result},
          {"CHAOS_WORK_ROOT", Path.join(ctx.tmp_dir, "work")},
          {"PROGRESS_TIMEOUT_S", "2"}
        ] ++ env
    )
  end

  defp result(ctx), do: ctx.result |> File.read!() |> JSON.decode!()
  defp docker_calls(ctx), do: ctx.log |> File.read!() |> String.split("\n", trim: true)

  defp write_stub!(dir, name, body) do
    path = Path.join(dir, name)
    File.write!(path, body)
    File.chmod!(path, 0o755)
  end

  defp docker_stub do
    ~S"""
    #!/usr/bin/env bash
    args="$*"
    if [ "$1" = compose ]; then
      shift
      while [ "$1" = -f ]; do shift 2; done
      args="$*"
      case "$1" in up) args="$args | clock=${RETENTION_CLOCK_2:-} preload=${RETENTION_PRELOAD_2:-}" ;; esac
    fi
    echo "${args//$'\n'/ }" >> "$STUB_LOG"
    all=malachi@malachi1,malachi@malachi2,malachi@malachi3

    # The host directory mounted at /chaos, and the checker's own arguments.
    work="" prev=""
    for a in "$@"; do
      [ "$prev" = -v ] && [ "${a%:/chaos}" != "$a" ] && work="${a%:/chaos}"
      prev="$a"
    done
    asked="${args##*chaos_checker.exs }"
    set -- "$1" "$@"
    read -ra words <<<"$asked"

    case "$1" in
      ps)
        case "$args" in
          *health=healthy*) printf 'malachi-cluster-1\nmalachi-cluster-2\nmalachi-cluster-3\n' ;;
        esac ;;
      inspect)
        case "$args" in
          *Mounts*) echo "vol-${args##*-}" ;;
          *NetworkSettings*) echo stub-net ;;
          *) echo stub ;;
        esac ;;
      info) echo "docker kernel 6.8.0-stub, 4 cpus, Stub OS" ;;
      exec)
        case "$args" in
          *"malachi.flag enable verbatim_replication"*) echo "cluster flag enabled: verbatim_replication" ;;
          *"malachi.flag enable batch_format"*) echo "cluster flag enabled: batch_format" ;;
          *"ClusterFlagsCache, :enabled?, ["*) echo true ;;
          *malachi.purge*) exit "${STUB_PURGE_STATUS:-0}" ;;
          *malachi.reshard*) exit "${STUB_RESHARD_STATUS:-0}" ;;
          *"test -f"*) exit "${STUB_NO_LIB:-0}" ;;
          *"chaos mutation"*) exit "${STUB_UNMUTATED:-0}" ;;
        esac ;;
      run)
        case "$asked" in
          produce*)
            yes "c-1 1" | head -n "${STUB_ACKED:-5}" > "$work/${words[4]##*/}" ;;
          history*)
            [ "${STUB_HISTORY:-}" = crash ] && { echo "** (RuntimeError) boom"; exit 1; }
            echo "HISTORY topic=${words[2]} expired=${STUB_EXPIRED:-12} purged=${STUB_PURGED:-2} max_lag_ms=21500" \
              "kept_overdue=${STUB_OVERDUE:-3} moves=${STUB_MOVES:-1} empty_sealed=${STUB_EMPTY:-1}" \
              "off_clock=${STUB_OFF_CLOCK:-4} holes=${STUB_HOLES:-${STUB_OTHER_HOLES:-0}}"
            [ "${STUB_HOLES:-${STUB_OTHER_HOLES:-0}}" = 0 ] || { echo "HOLES FAILED topic=${words[2]} inverted=1 other=${STUB_OTHER_HOLES:-0}"; exit 1; }
            echo "HOLES OK topic=${words[2]}" ;;
          watch-retention*) echo "WATCH readings=10" ;;
          create-topics*) echo "TOPICS created=1" ;;
          moved-by*) [ "${STUB_RING:-}" = none ] && echo "MOVES none" || echo "MOVES ret_busy_3" ;;
          seam-arm*)
            [ "${STUB_SEAM:-}" = timeout ] && { echo "SEAM TIMEOUT"; exit 1; }
            echo "PAUSED node=malachi@malachi2 segment=${words[2]}-r0-s4 replicas=$all held_by=${STUB_HELD_BY:-$all}" \
              "listed=${STUB_LISTED:-false}" ;;
          seam-release*) echo "RELEASED node=malachi@malachi2 segment=x reply=${STUB_REPLY:-{:error, :legal_hold\}}" ;;
          orphans*)
            case "${words[3]}:${STUB_ORPHANS:-}" in
              none:left) echo "ORPHAN node=malachi@malachi1 d"; echo "ORPHANS FAILED want=none found=5 left=1 after_ms=1"; exit 1 ;;
              none:unread) echo "ORPHANS UNREAD want=none found=0 left=0 after_ms=1"; exit 1 ;;
              some:never) echo "ORPHANS FAILED want=some found=0 left=0 after_ms=1"; exit 1 ;;
              *) echo "ORPHANS OK want=${words[3]} found=5 left=0 after_ms=1" ;;
            esac ;;
          verify-retention*)
            [ "${words[3]}" = ret_idle ] && said="${STUB_IDLE:-OK}" || said="${STUB_VERIFY:-OK}"
            echo "RETENTION $said topic=${words[3]} owed=5 read=5 listed_sealed=3"
            [ "$said" = OK ] || exit 1 ;;
          slow-group*) echo "GROUP ${STUB_GROUP:-OK} acked=5 read=5 commits=1"; [ "${STUB_GROUP:-OK}" = OK ] || exit 1 ;;
          follow-retention*)
            [ "${words[2]}" = ret_idle ] && said="${STUB_WEDGED:-OK}" || said="${STUB_FOLLOW:-OK}"
            echo "FOLLOW $said topic=${words[2]} read=5"
            [ "$said" = OK ] || exit 1 ;;
          open-head*) echo "HEAD OK topic=ret_idle" ;;
          counters*) for n in 1 2 3; do echo "COUNTERS node=malachi@malachi$n expired=4 skips=0"; done ;;
          clocks*)
            off=$((${RETENTION_CLOCK_2:-0} * 1000))
            [ -n "${STUB_CLOCK_STUCK:-}" ] && off=0
            for n in 1 2 3; do
              [ $n = 2 ] && mine=$off || mine=0
              echo "CLOCK node=malachi@malachi$n offset_ms=$mine os_offset_ms=$mine file_offset_ms=$mine monotonic_drift_ms=3"
            done ;;
          copies*)
            case "${STUB_COPIES:-}" in
              bad) echo "COPIES verdict=content segment=x"; exit 1 ;;
              crash) echo "** (RuntimeError) boom"; exit 1 ;;
              *) echo "COPIES segments=1 whole_file=ok content=ok" ;;
            esac ;;
          control-plane*) echo "CONTROL-PLANE OK groups=9 projection=all" ;;
          *--scenario*) echo '{"errors":0,"dropped":0,"records_per_s":100}' ;;
        esac ;;
    esac
    exit 0
    """
  end
end
