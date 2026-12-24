defmodule Malachi.Test.BackgroundWrites do
  @moduledoc """
  Waits for what a login writes after it was answered (`Malachi.TaskSupervisor`), the count of failed attempts among
  it, so a test that reads the count does not read the one before.
  """

  import ExUnit.Assertions, only: [assert_receive: 2]

  @doc "Returns once every background write under way has ended."
  @spec await() :: :ok
  def await do
    refs = for pid <- Task.Supervisor.children(Malachi.TaskSupervisor), do: Process.monitor(pid)
    for ref <- refs, do: assert_receive({:DOWN, ^ref, :process, _pid, _reason}, 10_000)
    :ok
  end
end
