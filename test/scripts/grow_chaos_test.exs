defmodule GrowChaosTest do
  # scripts/docker-grow-chaos.sh grows a single node into three under load and checks what the growth must hold. None
  # of that needs a cluster to be decided: the drill runs for real in a throwaway tree with stubs first on the PATH.
  # `docker` logs every call, with the node list node 1 is started with, and answers from STUB_* variables; `sleep`
  # returns at once.
  #
  # Async: every test has its own tree, stubs, log and result under its tmp_dir.
  use ExUnit.Case, async: true

  @moduletag :tmp_dir
  @moduletag timeout: 120_000

  @scripts Path.expand("../../scripts", __DIR__)
  @all "malachi@malachi1,malachi@malachi2,malachi@malachi3"

  setup_all do
    # Missing tools fail loudly instead of skipping: a skipped harness test reads as a passing one.
    for tool <- ~w(bash jq awk sed uptime openssl timeout) do
      System.find_executable(tool) || flunk("#{tool} is required to test scripts/docker-grow-chaos.sh")
    end

    :ok
  end

  setup %{tmp_dir: dir} do
    root = Path.join(dir, "tree")
    File.mkdir_p!(Path.join(root, "scripts"))

    for name <- ~w(docker-grow-chaos.sh chaos_lib.sh cluster_lib.sh cluster_dist_lib.sh generate-dist-certs.sh) do
      File.cp!(Path.join(@scripts, name), Path.join([root, "scripts", name]))
    end

    File.cp!(Path.join(@scripts, "../mix.exs"), Path.join(root, "mix.exs"))

    stubs = Path.join(dir, "stubs")
    File.mkdir_p!(stubs)
    write_stub!(stubs, "docker", docker_stub())
    write_stub!(stubs, "sleep", "#!/usr/bin/env bash\nexit 0\n")

    %{root: root, stubs: stubs, log: Path.join(dir, "docker.log"), result: Path.join(dir, "result.json")}
  end

  describe "a run that passes" do
    test "starts the single node, the new nodes, then reconfigures the single node, in that order", ctx do
      assert {output, 0} = run_drill(ctx)
      assert output =~ "GROW IN PLACE CERTIFICATION PASSED"

      ups = Enum.filter(docker_calls(ctx), &String.starts_with?(&1, "up "))

      assert ups == [
               "up -d --force-recreate --no-deps malachi1 | nodes=malachi@malachi1 restart=on-failure",
               "up -d --no-deps malachi2 malachi3 | nodes=malachi@malachi1 restart=on-failure",
               "up -d --force-recreate --no-deps malachi1 | nodes=#{@all} restart=on-failure",
               "up -d --no-deps malachi3 | nodes=#{@all} restart=on-failure",
               # the shrink, refused, then home
               "up -d --force-recreate --no-deps malachi1 | nodes=malachi@malachi1 restart=no",
               "up -d --force-recreate --no-deps malachi1 | nodes=#{@all} restart=on-failure"
             ]

      calls = docker_calls(ctx)

      assert Enum.find_index(calls, &(&1 == "kill -s KILL malachi-cluster-2")) <
               Enum.find_index(calls, &(&1 == "start malachi-cluster-2"))
    end

    test "verifies every phase's acks through each node, under the phase's topic", ctx do
      assert {_output, 0} = run_drill(ctx)

      verifies = for call <- docker_calls(ctx), call =~ "chaos_checker.exs verify", do: verify_target(call)

      assert verifies ==
               for(phase <- [1, 2, 4], host <- ~w(malachi1 malachi2 malachi3), do: {host, "grow_p#{phase}"})
    end

    test "records how long the growth and the copies took", ctx do
      assert {_output, 0} = run_drill(ctx)

      details = ctx.result |> File.read!() |> Jason.decode!() |> Map.fetch!("details")
      assert details["sealed_segments_at_growth"] == 12
      assert details["short_segments_at_growth"] == 12
      assert details["heal_max_segments_per_pass"] == 8
      assert is_integer(details["seconds_to_every_store_grown"])
      assert is_integer(details["seconds_to_three_copies_after_growth"])
      assert is_integer(details["seconds_to_three_copies_after_a_broker_returned"])
    end

    test "never lets a checker or traffic run start or wait for a node: the drill starts them itself", ctx do
      assert {_output, 0} = run_drill(ctx)

      runs = for call <- docker_calls(ctx), call =~ "chaos_checker.exs", do: call
      assert runs != []
      assert Enum.all?(runs, &String.starts_with?(&1, "run --rm --no-deps "))

      # The first produce scenario is phase 1's traffic; the clean produce at the end comes once all three serve.
      traffic = Enum.find(docker_calls(ctx), &(&1 =~ "--scenario produce"))
      assert String.starts_with?(traffic, "run --rm --no-deps loadtest --host malachi1 ")
    end

    test "reads what the growth has to copy before node 1 is configured with the three", ctx do
      assert {output, 0} = run_drill(ctx)
      calls = docker_calls(ctx)

      first_read = Enum.find_index(calls, &(&1 =~ "MetadataServer, :query"))

      grown =
        Enum.find_index(calls, &(&1 == "up -d --force-recreate --no-deps malachi1 | nodes=#{@all} restart=on-failure"))

      assert first_read < grown
      assert output =~ "every sealed segment (12 of 12 short at the growth) has three copies"
    end

    test "counts the voters only of the stores node 1 runs, so the lease store of a sharded node is not expected",
         ctx do
      assert {_output, 0} = run_drill(ctx)

      evals = for call <- docker_calls(ctx), call =~ "ControlPlaneGrowth, :names", do: call
      assert evals != []
      assert Enum.all?(evals, &(&1 =~ ":ra_directory, :uid_of, [:default, name]"))
    end

    test "waits for the flags on the single node only", ctx do
      assert {_output, 0} = run_drill(ctx)

      asked = for call <- docker_calls(ctx), call =~ "ClusterFlagsCache, :enabled?", do: call
      assert asked != []
      assert Enum.all?(asked, &String.starts_with?(&1, "exec malachi-cluster-1 "))
    end
  end

  describe "a run that fails" do
    test "when a new node serves before the single node is configured with it", ctx do
      assert {output, 1} = run_drill(ctx, [{"STUB_EARLY_SERVE", "1"}])
      assert output =~ "a new node served before the single node was configured with it"
    end

    test "when a store does not grow to three voters", ctx do
      assert {output, 1} = run_drill(ctx, [{"STUB_VOTERS", "2"}])
      assert output =~ "not every static control-plane store grew to three voters"
      assert output =~ "Malachi.LogUsers=2"
    end

    test "when a node refuses to start during the growth", ctx do
      assert {output, 1} = run_drill(ctx, [{"STUB_REFUSED", "2"}])
      assert output =~ "malachi2 refused to start during the growth"
    end

    test "when sealed segments never reach three copies", ctx do
      assert {output, 1} = run_drill(ctx, [{"STUB_SHORT", "3"}, {"COPIES_TIMEOUT_S", "20"}])

      assert output =~
               "sealed segments short of three copies after 20s (12 short at the growth): never (sealed=12 short=3)"
    end

    test "waits for the copies twice the heal passes the segments short at the growth take, no less than the floor",
         ctx do
      # 400 short at 8 a pass: 50 passes of 5 s, 250 s, doubled.
      assert {_output, 0} = run_drill(ctx, [{"COPIES_TIMEOUT_S", ""}, {"STUB_SEALED", "400"}, {"COPIES_FLOOR_S", "60"}])
      assert copies_timeout(ctx) == 500
      File.rm!(ctx.log)

      # 401 take one pass more.
      assert {_output, 0} = run_drill(ctx, [{"COPIES_TIMEOUT_S", ""}, {"STUB_SEALED", "401"}, {"COPIES_FLOOR_S", "60"}])
      assert copies_timeout(ctx) == 510
      File.rm!(ctx.log)

      # 12 short take 2 passes, 20 s: the floor holds.
      assert {_output, 0} = run_drill(ctx, [{"COPIES_TIMEOUT_S", ""}, {"COPIES_FLOOR_S", "60"}])
      assert copies_timeout(ctx) == 60
    end

    test "a fixed wait for the copies is kept as given", ctx do
      assert {_output, 0} = run_drill(ctx, [{"STUB_SEALED", "400"}])
      assert copies_timeout(ctx) == 60
    end

    test "when the single node sealed nothing, so the growth would have nothing to copy", ctx do
      assert {output, 1} = run_drill(ctx, [{"STUB_SEALED", "0"}])
      assert output =~ "no sealed segment to copy at the growth (sealed=0 short=0)"
    end

    test "when the single node configured alone is not refused as a shrink", ctx do
      assert {output, 1} = run_drill(ctx, [{"STUB_SHRINK_STATUS", "0"}])
      assert output =~ "malachi1 configured alone was not refused as a shrink (status 0)"
    end
  end

  defp verify_target(call) do
    [_, host, topic] = Regex.run(~r/chaos_checker\.exs verify (\S+) (\S+) /, call)
    {host, topic}
  end

  defp run_drill(ctx, env \\ []) do
    path = "#{ctx.stubs}:#{System.get_env("PATH")}"

    base = [
      {"PATH", path},
      {"STUB_LOG", ctx.log},
      {"CHAOS_WORK_ROOT", Path.join(ctx.root, "tmp/chaos")},
      {"CHAOS_RESULT_FILE", ctx.result},
      {"P1_WINDOW_S", "1"},
      {"P2_WINDOW_S", "1"},
      {"P4_WINDOW_S", "2"},
      {"COPIES_TIMEOUT_S", "60"}
    ]

    System.cmd("bash", [Path.join([ctx.root, "scripts", "docker-grow-chaos.sh"])],
      cd: ctx.root,
      env: Enum.uniq_by(env ++ base, &elem(&1, 0)),
      stderr_to_stdout: true
    )
  end

  defp copies_timeout(ctx),
    do: ctx.result |> File.read!() |> Jason.decode!() |> get_in(["details", "copies_timeout_s"])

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
      case "$1" in up) args="$args | nodes=${GROW_NODES_1:-} restart=${GROW_RESTART_1:-}" ;; esac
    fi
    echo "${args//$'\n'/ }" >> "$STUB_LOG"

    # Node 1 configured with the three is what lets the new nodes be admitted, and so be healthy.
    grown() { grep -qF "up -d --force-recreate --no-deps malachi1 | nodes=malachi@malachi1,malachi@malachi2" "$STUB_LOG"; }
    shrunk() { grep -qF "restart=no" "$STUB_LOG"; }

    case "$1" in
      ps)
        case "$*" in
          *health=healthy*)
            echo malachi-cluster-1
            started=$(grep -cF "up -d --no-deps malachi2 malachi3" "$STUB_LOG")
            if grown || { [ "$started" -gt 0 ] && [ -n "${STUB_EARLY_SERVE:-}" ]; }; then
              printf 'malachi-cluster-2\nmalachi-cluster-3\n'
            fi ;;
          *) : ;;
        esac ;;
      inspect)
        case "$*" in
          *Mounts*) echo "vol-${2##*-}" ;;
          *NetworkSettings*) echo stub-net ;;
          *) echo stub ;;
        esac ;;
      info) echo "docker kernel 6.8.0-stub, 4 cpus, Stub OS" ;;
      wait) echo "${STUB_SHRINK_STATUS:-78}" ;;
      logs)
        [ "$2" = "malachi-cluster-${STUB_REFUSED:-}" ] && echo "REFUSING TO START (exit 78): stub"
        [ "$2" = malachi-cluster-1 ] && shrunk && echo "Shrinking a cluster to one node in place is not supported"
        # What a node logs after it. A reader that leaves early fails the command here, as it does the real one.
        for n in $(seq 1 2000); do
          echo "$n: a line long enough that all of them together do not fit in the buffer of a pipe" 2>/dev/null || exit 1
        done
        exit 0 ;;
      exec)
        case "$*" in
          *"malachi.flag enable verbatim_replication"*) echo "cluster flag enabled: verbatim_replication" ;;
          *"ClusterFlagsCache, :enabled?, ["*) echo true ;;
          *"ControlPlaneGrowth, :names"*)
            for store in LogLockouts LogAcls LogPolicies LogUsers LogClusterFlags LogRing; do
              echo "Malachi.$store=${STUB_VOTERS:-3}"
            done
            echo ":malachi_log=3" ;;
          *"MetadataServer, :query"*)
            # Before node 1 is configured with the three, every segment it sealed has its one copy.
            if grown; then echo "sealed=12 short=${STUB_SHORT:-0}"; else echo "sealed=${STUB_SEALED:-12} short=${STUB_SEALED:-12}"; fi ;;
        esac ;;
      run)
        case "$*" in
          *"chaos_checker.exs produce"*)
            prev=""
            for a in "$@"; do
              [ "$prev" = -v ] && [ "${a%:/chaos}" != "$a" ] && echo c-1 > "${a%:/chaos}/acked.log"
              prev="$a"
            done ;;
          *"chaos_checker.exs verify"*) echo "acked=1 read=1 missing=0"; echo "VERIFY OK: every acknowledged write survived" ;;
          *"chaos_checker.exs control-plane"*) echo "CONTROL-PLANE OK groups=9 projection=all" ;;
          *--scenario*) echo '{"errors":0,"dropped":0,"records_per_s":100}' ;;
        esac ;;
    esac
    exit 0
    """
  end
end
