defmodule Malachi.Scripts.ServeBatchesAbTest do
  # The consume path A/B: that a dispatch reaches every case the harness knows, and that its analysis calls a cost a
  # cost and refuses a verdict from too few samples.
  use ExUnit.Case, async: true

  alias Malachi.Test.WorkflowText

  @moduletag :tmp_dir
  @root Path.expand("../..", __DIR__)
  @script Path.join(@root, "benchmark/serve_batches_ab.sh")

  test "the workflow runs each case of the harness by dispatch, on the baseline asked for" do
    text = File.read!(WorkflowText.path("benchmark.yml"))
    job = WorkflowText.jobs(text)["serve-batches-ab"]
    assert job =~ "github.event_name == 'workflow_dispatch' && inputs.record_scan_ab == 'serve_batches'"
    assert job =~ "ref: ${{ inputs.baseline_ref }}"
    assert text =~ ~r/          - audit_read\n          - serve_batches\n/

    harness = File.read!(Path.join(@root, "benchmark/serve_batches_ab.exs"))
    cases = names(harness, ~r/^    "((?:hist|live)_\w+)" =>/m)
    assert length(cases) == 10
    assert names(job, ~r/^          - ((?:hist|live)_\w+)$/m) == cases
    [defaults] = Regex.run(~r/AB_CASES:-(.*?)\}; do run_case/s, File.read!(@script), capture: :all_but_first)
    assert names(defaults, ~r/((?:hist|live)_\w+)/) == cases

    assert {"", 0} = System.cmd("sh", ["-n", @script], stderr_to_stdout: true)
    assert Bitwise.band(File.stat!(@script).mode, 0o100) != 0
  end

  defp names(text, pattern), do: pattern |> Regex.scan(text, capture: :all_but_first) |> List.flatten() |> Enum.sort()

  # Samples of one case, `repetitions` an arm, where the branch's CPU is `factor` times the baseline's.
  defp write_samples(directory, repetitions, factor) do
    File.mkdir_p!(Path.join(directory, "live_batch_c1"))

    for rep <- ["warm" | Enum.to_list(1..repetitions)], arm <- ~w(main_a1 main_a2 branch) do
      noise = if is_integer(rep), do: rem(rep * 7, 5), else: 1_000_000
      cpu = if(arm == "branch", do: factor, else: 1) * 1_000 + noise

      sample = %{
        wall: nil,
        cpu: cpu,
        produce: 5_000 + noise,
        delivery: 6_000,
        wire: 300,
        memory: 200,
        records_per_s: 9.5
      }

      File.write!(
        Path.join([directory, "live_batch_c1", "#{rep}-#{arm}.out"]),
        "compiling\nAB_SAMPLE #{Jason.encode!(sample)}\n"
      )
    end
  end

  defp analyze(directory) do
    paths = Enum.flat_map(Path.wildcard(Path.join(Mix.Project.build_path(), "lib/*/ebin")), &["-pa", &1])
    report = Path.join(directory, "report.json")
    env = [{"AB_MODE", "analyze"}, {"AB_RESULTS", directory}, {"AB_OUT", report}]

    {output, status} =
      System.cmd("elixir", paths ++ [Path.join(@root, "benchmark/serve_batches_ab.exs")],
        env: env,
        stderr_to_stdout: true
      )

    {output, status, report |> File.read!() |> Jason.decode!()}
  end

  test "the analysis fails a branch that costs more, and only by the measure that does", %{tmp_dir: directory} do
    write_samples(directory, 6, 1.5)
    assert {output, 1, %{"cases" => [%{"reps" => 6, "measures" => measures}]}} = analyze(directory)
    assert output =~ "WORSE than the baseline: live_batch_c1 cpu\n"
    # No history was read, so there is no such measure.
    assert Enum.map(measures, & &1["measure"]) == ~w(cpu produce delivery wire memory)
    assert [%{"signal" => true, "delta_pct" => delta} | rest] = measures
    assert_in_delta delta, 50, 1
    refute Enum.any?(rest, & &1["signal"])
  end

  test "the analysis passes a branch that costs less, and gives no verdict on too few runs", %{tmp_dir: directory} do
    write_samples(directory, 6, 0.5)
    assert {output, 0, _report} = analyze(directory)
    assert output =~ "better"

    File.rm_rf!(Path.join(directory, "live_batch_c1"))
    write_samples(directory, 4, 1.5)
    assert {output, 2, _report} = analyze(directory)
    assert output =~ "NO VERDICT for live_batch_c1"
  end
end
