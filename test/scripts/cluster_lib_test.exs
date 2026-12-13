defmodule ClusterLibTest do
  # scripts/cluster_lib.sh, the cluster plumbing the chaos drills and the network pentest share. Each helper runs
  # for real in bash, sourced from a throwaway tree, with a `docker` stub first on the PATH that logs every call
  # and answers from STUB_* variables. No cluster is involved.
  use ExUnit.Case, async: true

  @moduletag :tmp_dir

  @script Path.expand("../../scripts/cluster_lib.sh", __DIR__)

  setup_all do
    # A missing tool fails loudly instead of skipping: a skipped harness test reads as a passing one.
    for tool <- ~w(bash sed sort tr wc seq uptime) do
      System.find_executable(tool) || flunk("#{tool} is required to test scripts/cluster_lib.sh")
    end

    :ok
  end

  setup %{tmp_dir: dir} do
    root = Path.join(dir, "tree")
    File.mkdir_p!(Path.join(root, "scripts"))
    File.cp!(@script, Path.join([root, "scripts", "cluster_lib.sh"]))

    stubs = Path.join(dir, "stubs")
    File.mkdir_p!(stubs)
    path = Path.join(stubs, "docker")
    File.write!(path, docker_stub())
    File.chmod!(path, 0o755)

    %{root: root, stubs: stubs, log: Path.join(dir, "docker.log")}
  end

  describe "sourcing" do
    test "defines the helpers and nothing else: no variable, no trap, no output", ctx do
      script = """
      before=$(compgen -v | sort)
      traps_before=$(trap -p)
      . scripts/cluster_lib.sh
      after=$(compgen -v | sort)
      echo "new-vars=[$(comm -13 <(echo "$before") <(echo "$after") | grep -v '^before$' | grep -v '^traps_before$' | tr '\\n' ' ')]"
      # The shell inherits ignored signals from the VM that runs the test; only a trap the library adds counts.
      [ "$(trap -p)" = "$traps_before" ] && echo "traps=unchanged"
      for f in cluster_running cluster_wait_healthy cluster_preflight cluster_host_load cluster_fresh_up; do
        declare -F "$f" >/dev/null || echo "missing $f"
      done
      """

      assert {output, 0} = run(ctx, script, [], source: false)
      assert output =~ "new-vars=[]"
      assert output =~ "traps=unchanged"
      refute output =~ "missing"
      assert docker_calls(ctx) == []
    end
  end

  describe "cluster_running" do
    test "lists the running containers that match the prefix, sorted, on one line", ctx do
      assert {output, 0} =
               run(ctx, "echo \"[$(cluster_running malachi-pentest-)]\"", [
                 {"STUB_RUNNING", "malachi-pentest-3 malachi-pentest-1"}
               ])

      assert output =~ "[malachi-pentest-1 malachi-pentest-3]"
      assert ["ps --filter name=malachi-pentest- --format {{.Names}}"] = docker_calls(ctx)
    end

    test "is empty when nothing runs", ctx do
      assert {output, 0} = run(ctx, "echo \"[$(cluster_running malachi-)]\"")
      assert output =~ "[]"
    end
  end

  describe "cluster_preflight" do
    test "refuses a running cluster, naming its containers", ctx do
      script = "cluster_preflight malachi- && echo started || echo \"refused status=$?\""

      assert {output, 0} = run(ctx, script, [{"STUB_RUNNING", "malachi-cluster-2"}])
      assert output =~ "refusing to start: another cluster is already running (malachi-cluster-2)."
      assert output =~ "refused status=1"
      refute output =~ "started"
    end

    test "lets a run start when no container matches", ctx do
      assert {output, 0} = run(ctx, "cluster_preflight malachi- && echo started")
      assert output =~ "started"
      refute output =~ "refusing"
    end
  end

  describe "cluster_wait_healthy" do
    test "returns at once when the expected count reports healthy, filtering by the given prefix", ctx do
      script = "sleep() { echo slept; }; cluster_wait_healthy malachi-pentest 3 && echo healthy"

      assert {output, 0} = run(ctx, script, [{"STUB_HEALTHY", "3"}])
      assert output =~ "healthy"
      refute output =~ "slept"

      assert ["ps --filter name=malachi-pentest --filter health=healthy --format {{.Names}}"] =
               docker_calls(ctx)
    end

    test "polls the given number of times, then fails", ctx do
      script = """
      n=0
      sleep() { n=$((n + 1)); }
      cluster_wait_healthy malachi-cluster 3 4 && echo healthy || echo "gave up status=$? polls=$n"
      """

      assert {output, 0} = run(ctx, script, [{"STUB_HEALTHY", "2"}])
      assert output =~ "gave up status=1 polls=4"
      assert length(docker_calls(ctx)) == 4
    end

    test "a count above the expected one is not healthy: another cluster shares the prefix", ctx do
      script = "sleep() { :; }; cluster_wait_healthy malachi 3 2 && echo healthy || echo unhealthy"
      assert {output, 0} = run(ctx, script, [{"STUB_HEALTHY", "6"}])
      assert output =~ "unhealthy"
    end

    test "waits 48 polls by default", ctx do
      script = "n=0; sleep() { n=$((n + 1)); }; cluster_wait_healthy malachi-cluster 3; echo \"polls=$n\""
      assert {output, 0} = run(ctx, script, [{"STUB_HEALTHY", "0"}])
      assert output =~ "polls=48"
    end
  end

  describe "cluster_fresh_up" do
    test "removes the old cluster and its volumes, then recreates the three nodes into the log", ctx do
      log = Path.join(ctx.tmp_dir, "up.log")
      script = "cluster_fresh_up '#{log}' docker compose -f a.yml -f b.yml && echo up-ok"

      assert {output, 0} = run(ctx, script)
      assert output =~ "up-ok"

      assert [
               "compose -f a.yml -f b.yml down -v",
               "compose -f a.yml -f b.yml up -d --force-recreate malachi1 malachi2 malachi3"
             ] = docker_calls(ctx)

      assert File.read!(log) =~ "started malachi1 malachi2 malachi3"
    end

    test "returns the failure of `up`, with its output in the log", ctx do
      log = Path.join(ctx.tmp_dir, "up.log")
      script = "cluster_fresh_up '#{log}' docker compose -f a.yml || echo \"up-failed status=$?\""

      assert {output, 0} = run(ctx, script, [{"STUB_UP", "fail"}])
      assert output =~ "up-failed status=1"
      assert File.read!(log) =~ "Error: no such image"
    end
  end

  test "cluster_host_load prints the load averages on one line", ctx do
    assert {output, 0} = run(ctx, "cluster_host_load")
    assert output =~ ~r/^host load: load average/m
  end

  # Runs `body` in bash from the tree, after sourcing the library the way a harness does (unless source: false).
  defp run(ctx, body, env \\ [], opts \\ []) do
    base = [
      {"PATH", "#{ctx.stubs}:#{System.get_env("PATH")}"},
      {"STUB_LOG", ctx.log},
      {"TREE", ctx.root}
    ]

    env = Enum.reduce(env, base, fn {key, value}, acc -> List.keystore(acc, key, 0, {key, value}) end)
    source = if Keyword.get(opts, :source, true), do: ". scripts/cluster_lib.sh && ", else: ""
    script = "cd \"$TREE\" && #{source}{\n#{body}\n}"
    System.cmd(System.find_executable("bash"), ["-c", script], env: env, stderr_to_stdout: true)
  end

  defp docker_calls(ctx) do
    if File.exists?(ctx.log), do: String.split(File.read!(ctx.log), "\n", trim: true), else: []
  end

  # Answers from these variables:
  #   STUB_RUNNING  the names `docker ps` lists without a health filter, separated by spaces
  #   STUB_HEALTHY  how many containers `docker ps --filter health=healthy` lists (default 0)
  #   STUB_UP       fail: `compose up` fails
  defp docker_stub do
    ~S"""
    #!/usr/bin/env bash
    echo "$*" >> "$STUB_LOG"
    case "$1" in
      ps)
        case "$*" in
          *health=healthy*)
            for i in $(seq 1 "${STUB_HEALTHY:-0}"); do echo "node-$i"; done ;;
          *)
            for name in ${STUB_RUNNING:-}; do echo "$name"; done ;;
        esac ;;
      compose)
        case "$*" in
          *" up "*)
            [ "${STUB_UP:-}" = fail ] && { echo "Error: no such image" >&2; exit 1; }
            echo "started malachi1 malachi2 malachi3" ;;
        esac ;;
    esac
    exit 0
    """
  end
end
