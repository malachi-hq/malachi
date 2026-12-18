defmodule Malachi.Test.BenchScript do
  @moduledoc """
  Runs a script under `benchmark/` for real, for the tests that pin what those scripts print and refuse.

  The environment is set through `env(1)` rather than `System.cmd/3`'s `:env`, because the port driver
  treats an empty value as unsetting the variable, and an empty knob is one of the inputs a script has to
  refuse. Every knob a test does not set is removed, so a value exported in the developer's shell cannot
  change what is being checked.

  Scripts run with `mix run --no-start`: the suite already runs the application, and a second one would
  fight it for its ports. They also run with `--no-compile` and `--no-deps-check`: the suite compiled this
  very build before its first test, so a child that compiled or checked the dependencies again could only
  wait, for the build lock or for an answer to a prompt, never find anything to do. Its standard input is
  `/dev/null`, so a prompt that does come gets an end of file instead of an answer it would wait for
  forever. And it is given a bounded time, below the tests' own timeout: a child that runs past it is
  killed and the test fails with what the child printed, instead of a timeout that has lost it.
  """

  @project Path.expand("../..", __DIR__)
  @knobs ~w(BENCH_DIR BENCH_ALLOW_TMPFS SCALE_NS SCALE_BATCHES)

  # Below the 300s the bench test modules allow each test.
  @wait_ms 240_000

  @doc "The `sh`, `env`, `kill` and `mix` executables, failing the calling test when one is missing."
  def executables! do
    for tool <- ~w(sh env kill mix), into: %{} do
      {String.to_atom(tool), System.find_executable(tool) || ExUnit.Assertions.flunk("#{tool} is required")}
    end
  end

  @doc """
  Runs `script` (relative to the project root) with exactly the `knobs` given, as `{name, value}`
  pairs, and returns `{output, exit_status}` with stderr folded into the output. Fails the calling test,
  with the output so far, when the script runs past `wait_ms`.
  """
  def run(tools, script, knobs, wait_ms \\ @wait_ms) do
    unknown = for {name, _} <- knobs, name not in @knobs, do: name
    if unknown != [], do: raise(ArgumentError, "not a benchmark knob: #{Enum.join(unknown, ", ")}")

    unset = for name <- @knobs, not List.keymember?(knobs, name, 0), do: ["-u", name]
    set = for {name, value} <- knobs, do: "#{name}=#{value}"
    mix = [tools.mix, "run", "--no-compile", "--no-deps-check", "--no-start", script]
    command = [tools.env | List.flatten(unset)] ++ ["MIX_ENV=test"] ++ set ++ mix

    # `sh` only points standard input at /dev/null, then becomes `env`, which becomes `mix`: the port's process
    # is the script's own, so killing it stops the script.
    port =
      Port.open({:spawn_executable, tools.sh}, [
        :binary,
        :exit_status,
        :stderr_to_stdout,
        cd: @project,
        args: ["-c", ~s(exec "$0" "$@" < /dev/null) | command]
      ])

    {:os_pid, os_pid} = Port.info(port, :os_pid)

    collect(
      port,
      %{os_pid: os_pid, kill: tools.kill, script: script, wait_ms: wait_ms},
      System.monotonic_time(:millisecond) + wait_ms,
      []
    )
  end

  defp collect(port, child, deadline, output) do
    receive do
      {^port, {:data, data}} ->
        collect(port, child, deadline, [output, data])

      {^port, {:exit_status, status}} ->
        {IO.iodata_to_binary(output), status}
    after
      max(deadline - System.monotonic_time(:millisecond), 0) ->
        {_out, _status} = System.cmd(child.kill, ["-KILL", Integer.to_string(child.os_pid)], stderr_to_stdout: true)
        output = reaped(port, [output])

        ExUnit.Assertions.flunk(
          "#{child.script} did not finish within #{child.wait_ms}ms and was killed; it printed:\n" <>
            IO.iodata_to_binary(output)
        )
    end
  end

  # The port answers its exit status only once the killed child was reaped, so a test that follows finds it gone,
  # not a zombie that still answers `kill -0`. What the child printed before it died is kept.
  @reap_ms 10_000

  defp reaped(port, output) do
    receive do
      {^port, {:data, data}} -> reaped(port, [output, data])
      {^port, {:exit_status, _killed}} -> output
    after
      @reap_ms -> ExUnit.Assertions.flunk("the killed child was not reaped within #{@reap_ms}ms")
    end
  end
end
