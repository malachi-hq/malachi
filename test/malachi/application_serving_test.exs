defmodule Malachi.ApplicationServingTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  defmodule Refuses do
    @moduledoc false
    use GenServer
    def start_link(reason), do: GenServer.start_link(__MODULE__, reason)
    @impl true
    def init(reason), do: {:stop, reason}
  end

  # Not linked to the test: a failed start stops it, which is what one test looks at.
  defp serving_supervisor do
    {:ok, supervisor} = Supervisor.start_link([], strategy: :one_for_one)
    Process.unlink(supervisor)
    on_exit(fn -> if Process.alive?(supervisor), do: Supervisor.stop(supervisor) end)
    supervisor
  end

  describe "start_serving/2" do
    test "starts every child in order under the supervisor" do
      supervisor = serving_supervisor()
      children = [{Agent, fn -> :first end}, Supervisor.child_spec({Agent, fn -> :second end}, id: :second)]

      assert Malachi.Application.start_serving(supervisor, children) == {:ok, supervisor}
      assert [{:second, _, :worker, _}, {Agent, _, :worker, _}] = Supervisor.which_children(supervisor)
    end

    test "a child that fails stops the whole serving tree, and the children after it never start" do
      supervisor = serving_supervisor()
      ref = Process.monitor(supervisor)
      test_pid = self()

      children = [
        {Agent, fn -> :first end},
        {Refuses, :no_port},
        Supervisor.child_spec({Agent, fn -> send(test_pid, :after_started) end}, id: :after)
      ]

      capture_log(fn ->
        assert {:error, {:shutdown, {:failed_to_start_child, Refuses, {:no_port, _child}}}} =
                 Malachi.Application.start_serving(supervisor, children)
      end)

      assert_receive {:DOWN, ^ref, :process, ^supervisor, :shutdown}
      refute_received :after_started
    end
  end

  describe "warn_single_replica_cluster/2" do
    test "warns for a factor of 1 on more than one node, and only then" do
      log = capture_log(fn -> assert Malachi.Application.warn_single_replica_cluster(1, 3) == :warned end)
      assert log =~ "MALACHI_LOG_REPLICATION_FACTOR"

      assert capture_log(fn ->
               assert Malachi.Application.warn_single_replica_cluster(1, 1) == :ok
               assert Malachi.Application.warn_single_replica_cluster(3, 3) == :ok
             end) == ""
    end
  end
end
