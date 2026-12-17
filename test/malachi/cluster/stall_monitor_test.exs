defmodule Malachi.Cluster.StallMonitorTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias Malachi.Cluster.StallMonitor

  # The VM's system monitor is never taken here (`install: false`): the tests send the events it would.
  defp start_monitor(opts \\ []) do
    suffix = System.unique_integer([:positive])
    watched = :"stall_watched_#{suffix}"
    pid = spawn_link(fn -> Process.sleep(:infinity) end)
    Process.register(pid, watched)

    monitor =
      start_supervised!({StallMonitor, opts ++ [name: :"stall_monitor_#{suffix}", watch: watched, install: false]})

    {monitor, watched, pid}
  end

  # A synchronous round trip, so every event sent before it has been handled.
  defp settle(monitor), do: :sys.get_state(monitor)

  test "a busy distribution port holding the watched process is said, with the port and its stack" do
    {monitor, watched, pid} = start_monitor()
    port = Port.open({:spawn, "cat"}, [])

    log =
      capture_log(fn ->
        send(monitor, {:monitor, pid, :busy_dist_port, port})
        settle(monitor)
      end)

    # a port that carries no node is said as itself, and the raw port always follows
    assert log =~ "#{inspect(watched)} was held up (busy_dist_port, node #{inspect(port)}, port #{inspect(port)})"
    assert log =~ "0 line(s) suppressed since the last"
    assert log =~ "stack: [{"
    Port.close(port)
  end

  describe "every suspended process is counted" do
    # The events of one monitor, told from any other test's by the pid they are about.
    defp busy_events(pid) do
      test = self()
      id = {__MODULE__, make_ref()}

      handler = fn _event, measurements, metadata, _config ->
        if metadata.pid == pid, do: send(test, {:busy, measurements, metadata.peer, metadata.sender})
      end

      :telemetry.attach(id, [:malachi, :cluster, :dist_busy], handler, nil)
      on_exit(fn -> :telemetry.detach(id) end)
    end

    test "under the label of its registered name, with the peer behind the connection" do
      # over TLS distribution the connection is a process, in plaintext a port
      port = Port.open({:spawn, "cat"}, [])
      tls = spawn_link(fn -> Process.sleep(:infinity) end)
      name = :"stall_sender_#{System.unique_integer([:positive])}"
      dist_ctrl = fn -> [{:plain@b, port}, {:tls@c, tls}] end

      {monitor, _watched, _pid} = start_monitor(senders: [broker: name], dist_ctrl: dist_ctrl)
      sender = spawn_link(fn -> Process.sleep(:infinity) end)
      Process.register(sender, name)
      busy_events(sender)

      log =
        capture_log(fn ->
          send(monitor, {:monitor, sender, :busy_dist_port, port})
          send(monitor, {:monitor, sender, :busy_dist_port, tls})
          settle(monitor)
        end)

      assert_received {:busy, %{count: 1}, :plain@b, :broker}
      assert_received {:busy, %{count: 1}, :tls@c, :broker}
      refute log =~ "held up"
      Port.close(port)
    end

    test "as other when it holds no known name, with no peer once the connection is gone" do
      {monitor, _watched, _pid} = start_monitor(dist_ctrl: fn -> [] end)
      anonymous = spawn_link(fn -> Process.sleep(:infinity) end)
      busy_events(anonymous)

      send(monitor, {:monitor, anonymous, :busy_dist_port, :gone})
      settle(monitor)
      assert_received {:busy, %{count: 1}, nil, :other}
    end

    test "the watched one too, every time, though its lines are limited" do
      {monitor, watched, pid} = start_monitor(dist_ctrl: fn -> [{:plain@b, :ctrl}] end)
      busy_events(pid)

      log =
        capture_log(fn ->
          for _ <- 1..3, do: send(monitor, {:monitor, pid, :busy_dist_port, :ctrl})
          settle(monitor)
        end)

      for _ <- 1..3, do: assert_received({:busy, %{count: 1}, :plain@b, :other})
      assert length(Regex.scan(~r/#{inspect(watched)} was held up/, log)) == 1
      assert log =~ "node :plain@b, port :ctrl"
    end

    test "a long schedule is not a full buffer" do
      {monitor, _watched, pid} = start_monitor()
      busy_events(pid)
      capture_log(fn -> send(monitor, {:monitor, pid, :long_schedule, []}) && settle(monitor) end)
      refute_received {:busy, _, _, _}
    end
  end

  test "the labels of the cluster path's servers" do
    assert StallMonitor.sender_labels() == [:replication, :membership, :broker]
  end

  test "the application runs it, and its default names are the ones the cluster path's servers run under" do
    children = Supervisor.which_children(Malachi.Supervisor) |> Enum.map(&elem(&1, 0))
    assert StallMonitor in children
    assert is_pid(Process.whereis(StallMonitor))

    # a monitor of its own with the default names, told about the application's servers themselves
    {monitor, _watched, _pid} = start_monitor(dist_ctrl: fn -> [] end)

    servers = [replication: Malachi.LogReplication, membership: Malachi.LogMembership, broker: Malachi.LogBroker]

    for {label, name} <- servers do
      pid = Process.whereis(name)
      assert is_pid(pid), "#{inspect(name)} is not running"
      busy_events(pid)
      send(monitor, {:monitor, pid, :busy_dist_port, :gone})
      settle(monitor)
      assert_received {:busy, %{count: 1}, nil, ^label}
    end
  end

  test "a long schedule of the watched process is said with its timing" do
    {monitor, watched, pid} = start_monitor()
    info = [timeout: 812, in: {:gen_server, :loop, 7}, out: {:gen_server, :loop, 7}]

    log =
      capture_log(fn ->
        send(monitor, {:monitor, pid, :long_schedule, info})
        settle(monitor)
      end)

    assert log =~ "#{inspect(watched)} was held up (long_schedule, #{inspect(info)})"
  end

  test "one line per event kind per interval, the suppressed ones counted in the next" do
    {monitor, _watched, pid} = start_monitor(interval_ms: 200)
    info = [timeout: 600]

    first =
      capture_log(fn ->
        for _ <- 1..4, do: send(monitor, {:monitor, pid, :long_schedule, info})
        # another kind is not held back by the first
        send(monitor, {:monitor, pid, :busy_dist_port, :not_a_port})
        settle(monitor)
      end)

    assert length(Regex.scan(~r/long_schedule/, first)) == 1
    assert first =~ "busy_dist_port"

    Process.sleep(250)

    next =
      capture_log(fn ->
        send(monitor, {:monitor, pid, :long_schedule, info})
        settle(monitor)
      end)

    assert next =~ "3 line(s) suppressed since the last"
  end

  test "events about another process, a port, or a kind not asked for say nothing" do
    {monitor, _watched, pid} = start_monitor()
    other = spawn(fn -> Process.sleep(:infinity) end)

    log =
      capture_log(fn ->
        send(monitor, {:monitor, other, :busy_dist_port, :not_a_port})
        send(monitor, {:monitor, :erlang.list_to_port(~c"#Port<0.0>"), :long_schedule, []})
        send(monitor, {:monitor, pid, :long_gc, []})
        send(monitor, :anything_else)
        settle(monitor)
      end)

    refute log =~ "held up"
    assert Process.alive?(monitor)
  end

  test "a watched name nobody holds says nothing" do
    monitor =
      start_supervised!({StallMonitor, [name: :stall_nobody, watch: :stall_nobody_watched, install: false]})

    log = capture_log(fn -> send(monitor, {:monitor, self(), :long_schedule, []}) && settle(monitor) end)
    refute log =~ "held up"
  end

  test "installed, it takes the VM's system monitor; once the watched process is gone its events say nothing" do
    previous = :erlang.system_monitor()
    on_exit(fn -> restore(previous) end)

    {monitor, _watched, pid} = start_monitor(install: true, long_schedule_ms: 700)
    assert {^monitor, settings} = :erlang.system_monitor()
    assert :busy_dist_port in settings
    assert {:long_schedule, 700} in settings
    restore(previous)

    unlink_and_kill(pid)

    log =
      capture_log(fn ->
        send(monitor, {:monitor, pid, :long_schedule, []})
        settle(monitor)
      end)

    # the name went with the process, so the event is not about the watched process anymore
    refute log =~ "held up"
  end

  defp restore(:undefined), do: :erlang.system_monitor(:undefined)
  defp restore({pid, settings}), do: :erlang.system_monitor(pid, settings)

  defp unlink_and_kill(pid) do
    Process.unlink(pid)
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, _}
  end
end
