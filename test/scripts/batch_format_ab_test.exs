defmodule BatchFormatAbTest do
  # benchmark/batch_format_ab.sh decides which build serves each arm, how it is asked for batches and in what order the
  # arms run, and its summary decides whether a difference is claimed: a mistake in either publishes a wrong verdict
  # after an hour of runner time. The driver runs for real in a throwaway tree over a stub of the load test harness.
  use ExUnit.Case, async: true

  alias Malachi.Test.WorkflowText

  @moduletag :tmp_dir
  @benchmark Path.expand("../../benchmark", __DIR__)

  setup_all do
    for tool <- ~w(bash jq), do: System.find_executable(tool) || flunk("#{tool} is required")
    :ok
  end

  setup %{tmp_dir: dir} do
    root = Path.join(dir, "tree")
    baseline = Path.join(dir, "baseline")

    for name <- ~w(batch_format_ab.sh batch-format-summary.jq ranges.jq support/ab_lib.sh),
        do: write!(Path.join([root, "benchmark", name]), File.read!(Path.join(@benchmark, name)))

    for tree <- [root, baseline], do: write!(Path.join(tree, "mix.exs"), "")
    calls = Path.join(dir, "calls")

    write!(Path.join(root, "scripts/loadtest-ceiling.sh"), """
    #!/usr/bin/env bash
    arm="$(basename "$RUN_DIR")"; arm="${arm#*-}"
    echo "$arm $(basename "$SERVER_ROOT") flag=$BATCH_FORMAT env=$SERVER_SEGMENT_FORMAT batch=$BATCH_LADDER conns=$CONNS_LADDER aa=$AA_CONTROL reps=$REPS $GENERATOR audit=$MALACHI_AUDIT_LOG_OUTPUT" >> #{calls}
    [ "$arm" = "${STUB_FAILING_ARM:-}" ] && exit 1
    mkdir -p "$RUN_DIR"
    echo '{"batch":'"$BATCH_LADDER"',"records_per_s":100,"latency_ms":{"p50":1,"p99":2},"errors":0,"server_cpu_cores":2.5}' \
      > "$RUN_DIR/run-b$BATCH_LADDER-c$CONNS_LADDER-r1.json"
    """)

    write!(Path.join(dir, "stubs/mix"), "#!/usr/bin/env bash\nexit ${STUB_MIX:-0}\n")
    write!(Path.join(dir, "stubs/sleep"), "#!/usr/bin/env bash\nexit 0\n")
    %{root: root, baseline: baseline, calls: calls, out: Path.join(dir, "out")}
  end

  describe "the driver" do
    test "gives each arm its build and its way of asking for batches, and rotates the order", ctx do
      assert {output, 0} = drive(ctx, [{"REPS", "2"}])

      settings = %{
        "base" => "baseline flag=0 env= batch=10",
        "base-again" => "baseline flag=0 env= batch=10",
        "record" => "tree flag=0 env= batch=10",
        "base-batch" => "baseline flag=0 env=batch batch=10",
        "batch" => "tree flag=1 env= batch=10",
        "record-1" => "tree flag=0 env= batch=1",
        "record-1-again" => "tree flag=0 env= batch=1",
        "batch-1" => "tree flag=1 env= batch=1"
      }

      [first | rest] = order = ~w(base record base-batch batch base-again record-1 batch-1 record-1-again)

      assert calls(ctx) ==
               for(
                 arm <- order ++ rest ++ [first],
                 do: "#{arm} #{settings[arm]} conns=128 aa=0 reps=1 elixir audit=file"
               )

      assert output =~ "| batch-1 | 1 | 2 | 100 (100 to 100) |"
      assert File.read!(Path.join(ctx.out, "summary.md")) =~ "- 10 records per request: 0%"
    end

    test "a failed arm fails the run, and the others still happen", ctx do
      assert {output, 1} = drive(ctx, [{"REPS", "1"}, {"STUB_FAILING_ARM", "batch"}])
      assert output =~ "repetition 1, arm batch FAILED"
      assert length(calls(ctx)) == 8
      assert output =~ "not comparable, an arm has no result"
    end

    test "refuses bad knobs, and a baseline that cannot serve the base-batch arm, before building", ctx do
      assert {output, 2} = drive(ctx, [{"REPS", "0"}])
      assert output =~ "REPS must be a positive integer, got '0'"
      assert {output, 2} = drive(%{ctx | baseline: ctx.out}, [])
      assert output =~ "is not a checkout of this repository"

      write!(Path.join(ctx.baseline, "lib/malachi/cluster/capabilities.ex"), "[:batch_format]")
      assert {output, 2} = drive(ctx, [])
      assert output =~ "the baseline already has the batch_format flag"
      refute File.exists?(ctx.calls)
    end

    test "a build that fails measures nothing", ctx do
      assert {output, 1} = drive(ctx, [{"STUB_MIX", "1"}])
      assert output =~ "the baseline did not build"
      refute File.exists?(ctx.calls)
    end
  end

  describe "the summary" do
    test "claims a difference only for disjoint ranges further apart than the base arms are", ctx do
      runs =
        arm("base", [100, 101, 102]) ++
          arm("base-again", [103, 104, 105]) ++
          arm("record", [103, 103.5, 104]) ++ arm("base-batch", [200, 201, 202]) ++ arm("batch", [204, 205, 206])

      lines = summarize!(ctx, runs)
      assert "- 10 records per request: 3%, so only a difference larger than that is ruled out or claimed" in lines
      assert line(lines, "flag off, against the baseline: rec/s") =~ "no difference is claimed"
      # 2% apart and disjoint, but the same code moves by 3%: an arm that is not run twice is held to that.
      assert line(lines, "flag on, against the baseline in batches: rec/s") =~ "no difference is claimed"
      assert line(lines, "10 records per request: rec/s") =~ "DIFFERENT"
    end

    test "base arms more than 5% apart leave the round inconclusive, and so does a missing one", ctx do
      lines = summarize!(ctx, arm("base", [100, 100]) ++ arm("base-again", [110, 110]))

      assert "- 10 records per request: INCONCLUSIVE, two sets of runs of the same code are 10% apart" in lines
      assert "- 1 record per request: INCONCLUSIVE, an arm has no result" in lines
    end

    test "claims nothing from arms whose own code moved by more than that", ctx do
      runs = arm("base", [100, 101, 102]) ++ arm("base-again", [110, 111, 112]) ++ arm("record", [150, 151, 152])
      lines = summarize!(ctx, runs ++ arm("batch", [190, 191, 192]))

      for compared <- ["flag off, against the baseline: rec/s", "10 records per request: rec/s"],
          do: assert(line(lines, compared) =~ "INCONCLUSIVE, rec/s of the same code moved by 9.9%")

      refute Enum.any?(lines, &(&1 =~ "DIFFERENT"))
    end

    test "a run with errors is named and not measured", ctx do
      bad = Map.put(hd(arm("base", [9_999])), "errors", 3)
      lines = summarize!(ctx, [bad | arm("base", [100, 101])])
      assert Enum.any?(lines, &String.starts_with?(&1, "| base | 10 | 2 | 100.5 (100 to 101)"))
      assert "- base, repetition 1: 3 errors, no usable result" in lines
    end
  end

  test "the workflow runs it by dispatch, on the baseline asked for" do
    text = File.read!(WorkflowText.path("benchmark.yml"))
    job = WorkflowText.jobs(text)["batch-format-ab"]
    assert job =~ "github.event_name == 'workflow_dispatch' && startsWith(inputs.record_scan_ab, 'batch_format')"
    assert job =~ "ref: ${{ inputs.baseline_ref }}"
    assert job =~ "REPS: ${{ inputs.record_scan_ab == 'batch_format_15_reps' && '15' || '7' }}"
    assert text =~ ~r/          - batch_format\n          - batch_format_15_reps\n/
    # the other jobs of the same choice stay out of it
    refute WorkflowText.jobs(text)["record-scan-ab"] =~ "batch_format"
  end

  defp drive(ctx, env) do
    clean = for name <- ~w(REPS CONNS STUB_MIX STUB_FAILING_ARM MIX_ENV), do: {name, nil}
    path = [{"PATH", "#{ctx.tmp_dir}/stubs:#{System.get_env("PATH")}"}]
    env = Map.to_list(Map.merge(Map.new(clean ++ path), Map.new(env)))
    args = ["benchmark/batch_format_ab.sh", ctx.baseline, ctx.out]
    System.cmd(System.find_executable("bash"), args, cd: ctx.root, env: env, stderr_to_stdout: true)
  end

  defp calls(ctx), do: ctx.calls |> File.read!() |> String.split("\n", trim: true)

  defp write!(path, body) do
    File.mkdir_p!(Path.dirname(path))
    File.write!(path, body)
    File.chmod!(path, 0o755)
  end

  defp arm(name, rates) do
    for {rate, rep} <- Enum.with_index(rates, 1) do
      %{
        "arm" => name,
        "rep" => rep,
        "batch" => 10,
        "records_per_s" => rate,
        "errors" => 0,
        "server_cpu_cores" => 2.5,
        "latency_ms" => %{"p50" => 1, "p99" => 5}
      }
    end
  end

  defp line(lines, start), do: Enum.find(lines, "", &String.starts_with?(&1, "- " <> start))

  defp summarize!(ctx, runs) do
    input = Path.join(ctx.tmp_dir, "cases.jsonl")
    File.write!(input, Enum.map_join(runs, "\n", &Jason.encode!/1))
    program = Path.join(@benchmark, "batch-format-summary.jq")
    {output, 0} = System.cmd("jq", ["-rs", "-L", @benchmark, "-f", program, input], stderr_to_stdout: true)
    String.split(output, "\n", trim: true)
  end
end
