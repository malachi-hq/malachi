defmodule Malachi.Test.BenchScriptTest do
  use ExUnit.Case, async: true

  alias Malachi.Test.BenchScript

  @moduletag :tmp_dir

  setup_all do
    %{tools: BenchScript.executables!()}
  end

  defp script(dir, body) do
    path = Path.join(dir, "probe.exs")
    File.write!(path, body)
    path
  end

  test "answers what the script printed and its exit status", %{tools: tools, tmp_dir: dir} do
    path = script(dir, ~S[IO.puts("probe ran"); System.halt(3)])

    assert {output, 3} = BenchScript.run(tools, path, [])
    assert output =~ "probe ran"
  end

  test "sets exactly the knobs given and removes the others", %{tools: tools, tmp_dir: dir} do
    path = script(dir, ~S[IO.inspect({System.get_env("BENCH_DIR"), System.get_env("SCALE_NS")})])

    assert {output, 0} = BenchScript.run(tools, path, [{"BENCH_DIR", ""}])
    assert output =~ ~S[{"", nil}]
  end

  test "a script that asks for input reads an end of file instead of waiting", %{tools: tools, tmp_dir: dir} do
    path = script(dir, ~S[IO.inspect(IO.gets("answer? "), label: "read")])

    assert {output, 0} = BenchScript.run(tools, path, [])
    assert output =~ "read: :eof"
  end

  test "a script that runs past its time is killed, and the test fails with what it printed",
       %{tools: tools, tmp_dir: dir} do
    path = script(dir, ~S[IO.puts("probe is waiting"); IO.puts(System.pid()); Process.sleep(:infinity)])

    error = assert_raise ExUnit.AssertionError, fn -> BenchScript.run(tools, path, [], 20_000) end
    assert error.message =~ "did not finish within 20000ms and was killed"
    assert error.message =~ "probe is waiting"

    [os_pid] = Regex.run(~r/^\d+$/m, error.message)
    {_out, status} = System.cmd("kill", ["-0", os_pid], stderr_to_stdout: true)
    assert status != 0
  end

  test "an unknown knob is refused before anything runs", %{tools: tools} do
    assert_raise ArgumentError, ~r/not a benchmark knob: NOPE/, fn ->
      BenchScript.run(tools, "benchmark/throughput_1m.exs", [{"NOPE", "1"}])
    end
  end
end
