defmodule Malachi.Console.LowPriorityTest do
  use ExUnit.Case, async: true

  alias Malachi.Console.LowPriority

  test "runs the function at low priority and answers what it answers" do
    assert LowPriority.run(fn -> Process.info(self(), :priority) end) == {:priority, :low}
    assert Process.info(self(), :priority) == {:priority, :normal}
  end

  test "puts the caller's own priority back, after a raise too" do
    Process.flag(:priority, :high)
    assert_raise RuntimeError, fn -> LowPriority.run(fn -> raise "planning failed" end) end
    assert Process.info(self(), :priority) == {:priority, :high}
  after
    Process.flag(:priority, :normal)
  end
end
