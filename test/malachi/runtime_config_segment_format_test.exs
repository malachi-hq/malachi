defmodule Malachi.RuntimeConfigSegmentFormatTest do
  # MALACHI_SEGMENT_FORMAT chose the format of new segments on each node before the batch_format cluster flag did.
  # config/runtime.exs is evaluated for real: the environment variable is process-global, so this is not async.
  use ExUnit.Case, async: false

  @var "MALACHI_SEGMENT_FORMAT"
  @runtime Path.expand("../../config/runtime.exs", __DIR__)

  setup do
    previous = System.get_env(@var)
    on_exit(fn -> if previous, do: System.put_env(@var, previous), else: System.delete_env(@var) end)
  end

  defp read, do: Config.Reader.read!(@runtime, env: :test, target: :host)[:malachi]

  test "a node still told to write batch segments does not start, and says what to do instead" do
    System.put_env(@var, "batch")
    assert_raise RuntimeError, ~r/no longer read.*mix malachi\.flag enable batch_format/s, &read/0
  end

  test "the default it had, or nothing, starts and sets nothing" do
    System.put_env(@var, "record")
    refute Keyword.has_key?(read(), :segment_format)
    System.delete_env(@var)
    refute Keyword.has_key?(read(), :segment_format)
  end
end
