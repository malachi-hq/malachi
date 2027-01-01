defmodule Malachi.RuntimeConfigIsolatedNodeTest do
  # The variable that turns the cutoff of an isolated node on reaches its setting, and is off unless it is set.
  # config/runtime.exs is evaluated for real: the environment is process-global, so this module is not async.
  use ExUnit.Case, async: false

  @variable "MALACHI_ISOLATED_NODE_CUTOFF_MS"
  @runtime Path.expand("../../config/runtime.exs", __DIR__)

  setup do
    previous = System.get_env(@variable)
    on_exit(fn -> if previous, do: System.put_env(@variable, previous), else: System.delete_env(@variable) end)
  end

  defp cutoff, do: Config.Reader.read!(@runtime, env: :test, target: :host)[:malachi][:isolated_node_cutoff_ms]

  test "off by default, and the milliseconds it is set to" do
    System.delete_env(@variable)
    assert cutoff() == 0
    System.put_env(@variable, "30000")
    assert cutoff() == 30_000
  end
end
