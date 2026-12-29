defmodule Malachi.RuntimeConfigHealPacingTest do
  # config/runtime.exs reads the heal pacing (Malachi.Cluster.SelfHealing.heal_sealed/4, "Pacing"): a cap on the
  # segments one pass copies and a time budget per pass. A value below 1 would stop the heal, so it takes the
  # default with a warning instead. Evaluated for real: the environment variables are process-global, so this module
  # is not async.
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  @vars ~w(MALACHI_HEAL_MAX_SEGMENTS_PER_PASS MALACHI_HEAL_PASS_BUDGET_MS)
  @runtime Path.expand("../../config/runtime.exs", __DIR__)

  setup do
    previous = Map.new(@vars, &{&1, System.get_env(&1)})

    on_exit(fn ->
      Enum.each(previous, fn
        {var, nil} -> System.delete_env(var)
        {var, value} -> System.put_env(var, value)
      end)
    end)
  end

  defp read_with(env) do
    Enum.each(@vars, &System.delete_env/1)
    Enum.each(env, fn {var, value} -> System.put_env(var, value) end)
    config = Config.Reader.read!(@runtime, env: :test, target: :host)[:malachi]
    {config[:heal_max_segments_per_pass], config[:heal_pass_budget_ms]}
  end

  test "defaults to 128 segments and 4 seconds a pass" do
    assert read_with([]) == {128, 4_000}
  end

  test "takes the configured cap and budget" do
    env = [{"MALACHI_HEAL_MAX_SEGMENTS_PER_PASS", "32"}, {"MALACHI_HEAL_PASS_BUDGET_MS", "1500"}]
    assert read_with(env) == {32, 1_500}
  end

  test "a value below 1 takes the default, with a warning" do
    env = [{"MALACHI_HEAL_MAX_SEGMENTS_PER_PASS", "0"}, {"MALACHI_HEAL_PASS_BUDGET_MS", "-5"}]

    log = capture_log(fn -> assert read_with(env) == {128, 4_000} end)
    assert log =~ "heal_max_segments_per_pass"
    assert log =~ "heal_pass_budget_ms"
  end

  test "a value that is not a whole number stops the boot" do
    assert_raise RuntimeError, ~r/MALACHI_HEAL_MAX_SEGMENTS_PER_PASS/, fn ->
      read_with([{"MALACHI_HEAL_MAX_SEGMENTS_PER_PASS", "many"}])
    end
  end
end
