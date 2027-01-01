defmodule Malachi.Cluster.GroupRecoveryWorkerTest do
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Malachi.Cluster.ControlPlaneGrowth
  alias Malachi.Cluster.GroupRecoveryWorker
  alias Malachi.Test.UnknownMessages

  # Runs `passes` passes of a worker whose stores answer `answer.(name, pass)`, and answers the last callback result.
  defp passes(cluster, count, answer) do
    counter = :counters.new(1, [])

    recover = fn _machine, name, [_ | _] -> answer.(name, :counters.get(counter, 1)) end

    {:ok, state} =
      GroupRecoveryWorker.init(cluster: cluster, nodes: [node(), :zz@h], recover: recover, interval: 60_000)

    Enum.reduce_while(1..count, {:noreply, state}, fn _pass, {:noreply, state} ->
      :counters.add(counter, 1, 1)

      case GroupRecoveryWorker.handle_info(:tick, state) do
        {:noreply, _state} = running -> {:cont, running}
        stopped -> {:halt, stopped}
      end
    end)
  end

  describe "children/2" do
    test "only the former of a cluster with peers runs it" do
      assert GroupRecoveryWorker.children(:meta, [node()]) == []
      assert GroupRecoveryWorker.children(:meta, [node(), node()]) == []
      assert GroupRecoveryWorker.children(:meta, [node(), :a@h]) == []

      nodes = [:zz@h, node()]
      assert GroupRecoveryWorker.children(:meta, nodes) == [{GroupRecoveryWorker, cluster: :meta, nodes: nodes}]
    end

    test "it is not started again once it is done" do
      assert %{restart: :transient} = GroupRecoveryWorker.child_spec(cluster: nil, nodes: [node()])
    end
  end

  test "stops once every store is settled, with or without a control plane" do
    for cluster <- [nil, :meta], do: assert({:stop, :normal, _} = passes(cluster, 1, fn _name, _pass -> :settled end))
  end

  test "of the unsharded metadata and the lease, the one that never exists is not waited for" do
    for absent <- [:meta, Malachi.LogLease] do
      answer = fn name, _pass -> if name == absent, do: {:wait, :unregistered}, else: :settled end
      assert {:stop, :normal, _state} = passes(:meta, 1, answer)
    end

    neither = fn name, _pass -> if name in [:meta, Malachi.LogLease], do: {:wait, :unregistered}, else: :settled end
    assert {:noreply, _state} = passes(:meta, 3, neither)
  end

  test "goes on while any other store is not settled, and asks for each of them on every pass" do
    test_pid = self()

    answer = fn name, pass ->
      send(test_pid, {pass, name})
      if name == Malachi.LogRing and pass < 3, do: {:wait, :leader}, else: :settled
    end

    assert {:stop, :normal, _state} = passes(:meta, 5, answer)
    for pass <- 1..3, name <- ControlPlaneGrowth.names(:meta), do: assert_received({^pass, ^name})
    refute_received {4, _name}
  end

  test "as a process, it ends normally once everything is settled" do
    {:ok, pid} =
      GroupRecoveryWorker.start_link(
        name: :group_recovery_worker_test,
        cluster: nil,
        nodes: [node(), :zz@h],
        interval: 5,
        recover: fn _machine, _name, _nodes -> :settled end
      )

    ref = Process.monitor(pid)
    assert_receive {:DOWN, ^ref, :process, ^pid, :normal}, 1_000
  end

  test "an unknown message is survived" do
    opts = [name: :group_recovery_unknown_test, cluster: nil, nodes: [node(), :zz@h], interval: 60_000]
    worker = start_supervised!({GroupRecoveryWorker, opts})
    UnknownMessages.assert_survives_unknown(worker, :group_recovery, fn -> :sys.get_state(worker) end)
  end

  describe "what it says" do
    defp said(count, answer) do
      only_users = fn name, pass -> if name == Malachi.LogUsers, do: answer.(pass), else: :settled end
      capture_log(fn -> assert {:noreply, _state} = passes(nil, count, only_users) end)
    end

    defp times(log, text), do: length(String.split(log, text)) - 1

    test "a completed formation, each time" do
      log = said(1, fn _pass -> {:completed, [:b@h, :c@h]} end)
      assert log =~ "it was completed (members created on [:b@h, :c@h])"
    end

    test "a state that lasts, once, from the second pass that sees it" do
      for {answer, text} <- [
            {{:refuse, :held, [:b@h], [:c@h]}, "holds data on [:b@h]; it needs the members of [:c@h] back"},
            {{:refuse, {:segments, [:d@h]}, [:b@h], [:c@h]},
             "(members on [:b@h], none on [:c@h]), but [:d@h] hold segment directories"},
            {{:wait, {:silent, [:c@h]}}, "do not answer: [:c@h]"},
            {{:wait, {:not_voter, [:b@h]}}, "the members on [:b@h] do not vote yet"},
            {{:wait, {:unread, %{b@h: {:member, :enoent}}}}, ":enoent"},
            {{:wait, {:group_differs, %{b@h: [:b@h]}}}, "count other nodes"},
            {{:error, {:not_created, :c@h, :nodedown}}, "could not be completed"}
          ] do
        assert times(said(1, fn _pass -> answer end), text) == 0
        assert times(said(4, fn _pass -> answer end), text) == 1
      end
    end

    test "nothing about a state that passes by itself, nor one seen only now and then" do
      for answer <- [:busy, {:wait, :leader}, {:wait, :electing}, {:wait, :unregistered}] do
        refute said(3, fn _pass -> answer end) =~ "Malachi.LogUsers"
      end

      flapping = fn pass -> if rem(pass, 2) == 0, do: {:refuse, :held, [:b@h], [:c@h]}, else: {:wait, :electing} end
      refute said(6, flapping) =~ "holds data"
    end
  end
end
