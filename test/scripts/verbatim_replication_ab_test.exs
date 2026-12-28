defmodule VerbatimReplicationAbTest do
  # benchmark/verbatim-replication-ab.sh decides which build, flag and format each case runs and in what order, and
  # its summary decides whether a difference is claimed: a mistake in either publishes a wrong verdict after hours of
  # runner time. The scripts run for real in a throwaway tree; the two harnesses they start and `docker` are stubs.
  use ExUnit.Case, async: true

  @moduletag :tmp_dir
  @benchmark Path.expand("../../benchmark", __DIR__)
  @scripts Path.expand("../../scripts", __DIR__)

  setup_all do
    for tool <- ~w(bash jq openssl), do: System.find_executable(tool) || flunk("#{tool} is required")
    :ok
  end

  describe "the driver" do
    setup %{tmp_dir: dir} do
      root = Path.join(dir, "tree")
      baseline = Path.join(dir, "baseline")
      File.mkdir_p!(Path.join(root, "benchmark"))
      File.mkdir_p!(Path.join(baseline, "benchmark"))
      File.write!(Path.join(baseline, "benchmark/Dockerfile.loadtest"), "")

      for name <- ~w(verbatim-replication-ab.sh verbatim-replication-summary.jq ranges.jq),
          do: File.cp!(Path.join(@benchmark, name), Path.join([root, "benchmark", name]))

      calls = Path.join(dir, "calls")

      write!(Path.join(root, "benchmark/docker-cluster.sh"), """
      echo "case $ARM $NODE_IMAGE $VERBATIM_REPLICATION $SEGMENT_FORMAT by=$SEGMENT_FORMAT_BY rf=$RFS disk=$REAL_DISK $PAYLOAD" >> #{calls}
      [ "$ARM" = "${STUB_FAILING_ARM:-}" ] && exit 1
      exit 0
      """)

      write!(Path.join(root, "benchmark/verbatim-backfill.sh"), ~s(echo "backfill $NODE_IMAGE reps=$REPS" >> #{calls}))
      write!(Path.join(dir, "stubs/docker"), ~s(echo "$*" >> #{calls}))
      %{root: root, baseline: baseline, calls: calls, out: Path.join(dir, "out")}
    end

    test "builds both images, rotates the arms, and runs each with its own build, flag and format", ctx do
      assert {_output, 0} = drive(ctx, [{"REPS", "2"}])
      assert [base, branch | runs] = calls(ctx)

      assert base ==
               "build -q -t malachi-verbatim-ab:base -f #{ctx.baseline}/benchmark/Dockerfile.loadtest #{ctx.baseline}"

      assert branch == "build -q -t malachi-verbatim-ab:branch -f benchmark/Dockerfile.loadtest ."

      assert {cases, ["backfill malachi-verbatim-ab:branch reps=2"]} = Enum.split(runs, 16)
      assert Enum.all?(cases, &String.ends_with?(&1, "rf=3 disk=0 json"))

      settings = %{
        "base" => {"malachi-verbatim-ab:base 0", "env"},
        "base-again" => {"malachi-verbatim-ab:base 0", "env"},
        "off" => {"malachi-verbatim-ab:branch 0", "flag"},
        "on" => {"malachi-verbatim-ab:branch 1", "flag"}
      }

      order = ~w(base off on base-again) ++ ~w(off on base-again base)

      assert cases ==
               for(
                 arm <- order,
                 {build, by} = settings[arm],
                 format <- ~w(record batch),
                 do: "case #{arm} #{build} #{format} by=#{by} rf=3 disk=0 json"
               )
    end

    test "a baseline that has the batch_format flag is asked for batches through it, like the branch", ctx do
      write!(Path.join(ctx.baseline, "lib/malachi/cluster/capabilities.ex"), "@capabilities [:batch_format]\n")
      assert {_output, 0} = drive(ctx, [{"REPS", "1"}])
      cases = Enum.filter(calls(ctx), &String.starts_with?(&1, "case "))
      assert length(cases) == 8 and Enum.all?(cases, &(&1 =~ " by=flag "))
    end

    test "a failed case fails the run, and the others still happen", ctx do
      assert {output, 1} = drive(ctx, [{"REPS", "1"}, {"STUB_FAILING_ARM", "off"}])
      assert output =~ "repetition 1, arm off, batch segments FAILED"
      assert Enum.count(calls(ctx), &String.starts_with?(&1, "case ")) == 8
      assert Enum.any?(calls(ctx), &String.starts_with?(&1, "backfill"))
      assert File.read!(Path.join(ctx.out, "summary.md")) =~ "- no case produced a result"
    end

    test "refuses a bad repetition count and a baseline that is not a checkout, before any build", ctx do
      assert {output, 2} = drive(ctx, [{"REPS", "0"}])
      assert output =~ "REPS must be a positive integer, got '0'"
      assert {output, 2} = drive(%{ctx | baseline: ctx.out}, [])
      assert output =~ "is not a checkout of this repository"
      refute File.exists?(ctx.calls)
    end
  end

  describe "the summary" do
    test "claims a difference only for disjoint ranges wider apart than the two base arms", ctx do
      lines =
        summarize!(
          ctx,
          arm("base", [100, 102, 104]) ++
            arm("base-again", [108, 110, 112]) ++ arm("off", [105, 106, 107]) ++ arm("on", [150, 152, 154])
        )

      # Disjoint from base, and yet nearer to it than base-again is: the same code does that by itself.
      assert ("- record, flag off: rec/s: no difference is claimed (base 102 (100 to 104), off 106 (105 to 107), " <>
                "median change 3.9%, noise 7.8%)") in lines

      assert ("- record, flag on: rec/s: DIFFERENT (base 102 (100 to 104), on 152 (150 to 154), " <>
                "median change 49%, noise 7.8%)") in lines

      assert ("| record | on | 3 | 152 (150 to 154) | 1 (1 to 1) | 5 (5 to 5) | 240 (240 to 240) " <>
                "| 100 (100 to 100) | 80 (80 to 80) | 60 (60 to 60) |") in lines
    end

    test "ranges that overlap, a single run and a missing arm claim nothing", ctx do
      lines = summarize!(ctx, arm("base", [100, 120]) ++ arm("base-again", [101, 119]) ++ arm("on", [118, 300]))
      assert Enum.any?(lines, &(&1 =~ "flag on: rec/s: no difference is claimed"))
      assert Enum.any?(lines, &(&1 =~ "flag off: rec/s: not comparable, an arm has no result"))

      lines = summarize!(ctx, arm("base", [100]) ++ arm("base-again", [100]) ++ arm("on", [900]))
      assert Enum.any?(lines, &(&1 =~ "flag on: rec/s: a single run has no noise floor"))
    end

    test "keeps the formats apart and lists failed cases without measuring them", ctx do
      failed = %{hd(arm("on", [1], "batch")) | "outcome" => "flag not on", "loadtest" => nil, "mid_window_cpu" => nil}
      lines = summarize!(ctx, [failed | arm("base", [100, 101]) ++ arm("base", [7, 8], "batch")])
      assert Enum.any?(lines, &String.starts_with?(&1, "| batch | base | 2 | 7.5 (7 to 8)"))
      assert Enum.any?(lines, &String.starts_with?(&1, "| record | base | 2 | 100.5 (100 to 101)"))
      refute Enum.any?(lines, &String.starts_with?(&1, "| batch | on"))
      assert "- batch, on: flag not on" in lines
    end

    test "reports the push sizes and judges the backfill by its own repeated arm", ctx do
      push = %{"kind" => "message", "format" => "batch", "record_size" => 256, "records" => 100}

      copies =
        for {arm, times} <- [{"records", [100, 110]}, {"records-again", [101, 111]}, {"frames", [400, 420]}],
            ms <- times do
          %{
            "kind" => "backfill",
            "format" => "record",
            "record_size" => 1024,
            "records" => 65_500,
            "arm" => arm,
            "ms" => ms
          }
        end

      lines = summarize!(ctx, [Map.merge(push, %{"records_bytes" => 40_000, "frames_bytes" => 30_000}) | copies])
      assert "| batch | 100 | 256 | 40000 | 30000 | -25% |" in lines

      assert ("- record, 1024 byte values, 65500 records: ms: DIFFERENT (records 105 (100 to 110), " <>
                "frames 410 (400 to 420), median change 290.5%, noise 1%)") in lines
    end
  end

  describe "the backfill harness" do
    setup %{tmp_dir: dir} do
      root = Path.join(dir, "tree")
      File.mkdir_p!(Path.join(root, "benchmark"))
      File.mkdir_p!(Path.join(root, "scripts"))

      for name <- ~w(verbatim-backfill.sh verbatim_backfill.exs),
          do: File.cp!(Path.join(@benchmark, name), Path.join([root, "benchmark", name]))

      for name <- ~w(cluster_lib.sh cluster_dist_lib.sh generate-dist-certs.sh),
          do: File.cp!(Path.join(@scripts, name), Path.join([root, "scripts", name]))

      calls = Path.join(dir, "calls")

      write!(Path.join(dir, "stubs/docker"), """
      echo "$* | ROOT=${MALACHI_DATA_ROOT:-} IMAGES=${UPGRADE_IMAGE_1:-} SCRUB=${MALACHI_SCRUB_ENABLED:-} PREALLOC=${MALACHI_SEGMENT_PREALLOC_BYTES:-}" | tr '\\n' ' ' >> #{calls}; echo >> #{calls}
      case "$*" in
        *health=healthy*) printf 'a\\nb\\nc\\n' ;;
        "ps "*) printf '%s' "${STUB_RUNNING:-}" ;;
        *"/proc/self/mounts"*) echo "${STUB_FSTYPE:-ext4}" ;;
        "exec -i"*)
          grep -q "defmodule VerbatimBackfill" || { echo "no script on stdin"; exit 9; }
          echo "Compiling"
          [ "${STUB_BACKFILL:-}" = silent ] || echo '{"kind":"backfill"}'
          [ "${STUB_BACKFILL:-}" = fail ] && { echo "boom" >&2; exit 1; }
      esac
      exit 0
      """)

      write!(Path.join(dir, "stubs/uname"), ~s(echo "${STUB_UNAME:-Linux}"))
      %{root: root, calls: calls, out: Path.join(dir, "out/backfill.jsonl")}
    end

    test "runs the measurement in node 1 on real volumes, keeps only its JSON lines, and cleans up", ctx do
      assert {_output, 0} = backfill(ctx, [{"NODE_IMAGE", "some:build"}, {"OUT", ctx.out}])
      assert File.read!(ctx.out) == ~s({"kind":"backfill"}\n)
      calls = calls(ctx)
      refute Enum.any?(calls, &(&1 =~ " build "))
      assert up = Enum.find(calls, &(&1 =~ "up -d"))
      # The compose file's own defaults run the scrub and preallocate nothing.
      assert up =~ "ROOT=/data IMAGES=some:build SCRUB=false PREALLOC=67108864"

      assert Enum.any?(
               calls,
               &(&1 =~
                   "exec -i -e VERBATIM_BACKFILL=1 -e REPS -e RECORD_SIZES -e SEGMENT_BYTES malachi-cluster-1 sh")
             )

      assert List.last(calls) =~ "down -v"
    end

    test "refuses a tmpfs volume, another cluster, another system and a bad knob", ctx do
      assert {output, 1} = backfill(ctx, [{"STUB_FSTYPE", "tmpfs"}])
      assert output =~ "/data on node 1 is 'tmpfs', so this is not a real-disk run"
      refute Enum.any?(calls(ctx), &(&1 =~ "exec -i"))

      File.rm!(ctx.calls)
      assert {output, 1} = backfill(ctx, [{"STUB_RUNNING", "malachi-cluster-1"}])
      assert output =~ "another cluster is already running"
      refute Enum.any?(calls(ctx), &(&1 =~ "down -v"))

      assert {output, 2} = backfill(ctx, [{"STUB_UNAME", "Darwin"}])
      assert output =~ "runs on Linux only"
      assert {output, 2} = backfill(ctx, [{"RECORD_SIZES", "256 big"}])
      assert output =~ "take positive integers, got 'big'"
    end

    test "a measurement that fails fails the run, with what it said", ctx do
      assert {output, 1} = backfill(ctx, [{"STUB_BACKFILL", "fail"}])
      assert output =~ "the backfill measurement failed"
      assert output =~ "boom"
    end

    test "a measurement that exits well and measured nothing fails the run", ctx do
      assert {output, 1} = backfill(ctx, [{"STUB_BACKFILL", "silent"}])
      assert output =~ "the backfill measurement failed"
      assert output =~ "Compiling"
    end
  end

  test "the workflow runs it on request only, with the baseline as an argument" do
    text = File.read!(Path.expand("../../.github/workflows/benchmark.yml", __DIR__))
    assert text =~ "github.event_name == 'workflow_dispatch' && inputs.verbatim_replication_ab }}"
    assert text =~ ~s(benchmark/verbatim-replication-ab.sh "$RUNNER_TEMP/baseline" "$RUNNER_TEMP/verbatim-ab")
  end

  defp drive(ctx, env), do: bash(ctx, ["benchmark/verbatim-replication-ab.sh", ctx.baseline, ctx.out], env)
  defp backfill(ctx, env), do: bash(ctx, ["benchmark/verbatim-backfill.sh"], env)

  defp bash(ctx, args, env) do
    clean = for name <- ~w(REPS FORMATS RECORD_SIZES SEGMENT_BYTES NODE_IMAGE OUT ALLOW_NON_LINUX), do: {name, nil}
    path = [{"PATH", "#{ctx.tmp_dir}/stubs:#{System.get_env("PATH")}"}]
    env = Map.to_list(Map.merge(Map.new(clean ++ path), Map.new(env)))
    System.cmd(System.find_executable("bash"), args, cd: ctx.root, env: env, stderr_to_stdout: true)
  end

  defp calls(ctx), do: ctx.calls |> File.read!() |> String.split("\n", trim: true) |> Enum.map(&String.trim/1)

  defp write!(path, body) do
    File.mkdir_p!(Path.dirname(path))
    File.write!(path, "#!/usr/bin/env bash\n" <> body)
    File.chmod!(path, 0o755)
  end

  defp arm(name, rates, format \\ "record") do
    for rate <- rates do
      %{
        "arm" => name,
        "segment_format" => format,
        "outcome" => "ok",
        "host" => "h",
        "docker" => "d",
        "mid_window_cpu" => "malachi-cluster-1 100.00% lt 99.00% malachi-cluster-2 80.00% malachi-cluster-3 60.00%",
        "loadtest" => %{"records_per_s" => rate, "latency_ms" => %{"p50" => 1, "p99" => 5}}
      }
    end
  end

  defp summarize!(ctx, cases) do
    input = Path.join(ctx.tmp_dir, "cases.jsonl")
    File.write!(input, Enum.map_join(cases, "\n", &Jason.encode!/1))
    program = Path.join(@benchmark, "verbatim-replication-summary.jq")
    {output, 0} = System.cmd("jq", ["-rs", "-L", @benchmark, "-f", program, input], stderr_to_stdout: true)
    String.split(output, "\n", trim: true)
  end
end
