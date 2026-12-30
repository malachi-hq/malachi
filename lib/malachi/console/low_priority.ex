defmodule Malachi.Console.LowPriority do
  @moduledoc """
  Runs a piece of a console request at low process priority, and puts the caller's priority back after it,
  returned or raised. A plan, and a read of a node's audit indexes, read and judge a lot and can be asked many at
  once, so whatever serves produce and consume runs first.
  """

  @doc "Calls `fun` at low priority and answers what it answers; the caller's priority is restored after it."
  @spec run((-> result)) :: result when result: term()
  def run(fun) when is_function(fun, 0) do
    previous = Process.flag(:priority, :low)

    try do
      fun.()
    after
      Process.flag(:priority, previous)
    end
  end
end
