defmodule DistBufferVmTest do
  # What the VM does with the distribution buffer busy limit (+zdbbl): rel/env.sh.eex is rendered and sourced as
  # bin/malachi sources it, then a real VM starts with what it exported and says which limit it applies. The text of
  # the option is release_env_test.exs's; which of several options wins is the VM's to answer, and can change with it.
  # Linux only, like everything that says how a Malachi node behaves.
  use ExUnit.Case, async: true

  alias Malachi.Cluster.DistBuffer

  @moduletag :tmp_dir
  @moduletag :linux

  @template Path.expand("../../rel/env.sh.eex", __DIR__)
  @vars ~w(MALACHI_DIST_BUF_BUSY_LIMIT_KB ELIXIR_ERL_OPTIONS ERL_FLAGS ERL_AFLAGS ERL_ZFLAGS MALACHI_DIST_TLS
           MALACHI_DIST_INTERFACE MALACHI_CLUSTER_STRATEGY MALACHI_LOG_NODES)

  # The limit in bytes of a VM started with the rendered hook's environment.
  defp limit(dir, env) do
    envsh = Path.join(dir, "env.sh")
    File.write!(envsh, EEx.eval_file(@template, []))

    script = ~S|. "$0"; exec elixir -e 'IO.puts("LIMIT=#{:erlang.system_info(:dist_buf_busy_limit)}")'|
    unset = for var <- @vars, do: {var, nil}
    env = unset ++ [{"RELEASE_COOKIE", String.duplicate("c", 32)}, {"RELEASE_COMMAND", "start"}] ++ env

    {out, 0} = System.cmd("sh", ["-c", script, envsh], env: env, stderr_to_stdout: true)
    [_, bytes] = Regex.run(~r/^LIMIT=(\d+)$/m, out)
    String.to_integer(bytes)
  end

  test "the default, and the variable over it", %{tmp_dir: dir} do
    assert limit(dir, []) == DistBuffer.default_kb() * 1024
    assert limit(dir, [{"MALACHI_DIST_BUF_BUSY_LIMIT_KB", "32768"}]) == 32_768 * 1024
    assert limit(dir, [{"MALACHI_DIST_BUF_BUSY_LIMIT_KB", "#{DistBuffer.max_kb()}"}]) == DistBuffer.max_kb() * 1024
  end

  test "a +zdbbl of the operator's own wins over the variable, in either place it can be passed", %{tmp_dir: dir} do
    variable = {"MALACHI_DIST_BUF_BUSY_LIMIT_KB", "32768"}
    assert limit(dir, [variable, {"ELIXIR_ERL_OPTIONS", "+zdbbl 4096"}]) == 4096 * 1024
    assert limit(dir, [variable, {"ERL_FLAGS", "+zdbbl 8192"}]) == 8192 * 1024
  end

  test "the VM reads a unit as nothing, which is why the hook refuses one", %{tmp_dir: dir} do
    assert limit(dir, [{"ELIXIR_ERL_OPTIONS", "+zdbbl 8M"}]) == 8 * 1024
  end
end
