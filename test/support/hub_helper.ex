defmodule Malachi.Test.HubHelper do
  @moduledoc "What stands for the checks of a `Malachi.Console.StreamHub` in a test that is not about them."

  @doc "Checks that take for as long as the hub lives, so it tells nothing of whether the node serves."
  @spec never_answers() :: no_return()
  def never_answers do
    [hub | _callers] = Process.get(:"$callers")
    monitor = Process.monitor(hub)
    receive do: ({:DOWN, ^monitor, :process, _hub, _reason} -> exit(:normal))
  end
end
