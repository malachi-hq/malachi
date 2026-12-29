defmodule Malachi.Scripts.AuditReadBenchTest do
  # The wiring of the console audit read bench: a dispatch reaches it, and the script it runs exists and parses.
  use ExUnit.Case, async: true

  alias Malachi.Test.WorkflowText

  @root Path.expand("../..", __DIR__)

  test "the workflow runs the audit read bench by dispatch only, and uploads what it wrote" do
    text = File.read!(WorkflowText.path("benchmark.yml"))
    job = WorkflowText.jobs(text)["audit-read"]

    assert job =~ "github.event_name == 'workflow_dispatch' && inputs.record_scan_ab == 'audit_read'"
    assert text =~ ~r/          - ttl\n          - audit_read\n/
    assert job =~ "run: mix run --no-start benchmark/audit_read.exs"
    assert job =~ "AUDIT_BENCH_OUT: ${{ runner.temp }}/audit-read.json"
    assert job =~ "path: ${{ runner.temp }}/audit-read.json"
  end

  test "the script it runs parses" do
    source = File.read!(Path.join(@root, "benchmark/audit_read.exs"))
    assert {:ok, _ast} = Code.string_to_quoted(source)
  end
end
