defmodule Malachi.Scripts.TtlAbTest do
  # The wiring of the message TTL A/B: that a dispatch reaches it, that the scripts it names exist and run, and that the
  # harness only uses the reserved header names the broker reads.
  use ExUnit.Case, async: true

  alias Malachi.Log.Expiry
  alias Malachi.Test.WorkflowText

  @root Path.expand("../..", __DIR__)

  test "the workflow runs the three comparisons by dispatch, on the baseline asked for" do
    text = File.read!(WorkflowText.path("benchmark.yml"))
    job = WorkflowText.jobs(text)["ttl-ab"]

    assert job =~ "github.event_name == 'workflow_dispatch' && inputs.record_scan_ab == 'ttl'"
    assert job =~ "ref: ${{ inputs.baseline_ref }}"
    assert text =~ ~r/          - batch_format_15_reps\n          - ttl\n/

    scripts = for [script] <- Regex.scan(~r{script=(benchmark/\S+)}, job, capture: :all_but_first), do: script
    assert length(scripts) == 3
    for script <- scripts, do: assert({"", 0} = System.cmd("sh", ["-n", script], cd: @root, stderr_to_stdout: true))

    for script <- scripts,
        do: assert(Bitwise.band(File.stat!(Path.join(@root, script)).mode, 0o100) != 0, "#{script} is not executable")
  end

  test "the harness asks for a lifetime the way a producer does" do
    harness = File.read!(Path.join(@root, "benchmark/ttl_ab.exs"))
    assert harness =~ ~s({"#{Expiry.ttl_header()}", "1"})
    assert harness =~ ~s({"#{Expiry.ttl_header()}", "3600000"})
  end
end
