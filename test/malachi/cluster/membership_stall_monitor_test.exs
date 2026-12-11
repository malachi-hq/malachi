defmodule Malachi.Cluster.MembershipStallMonitorTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias Malachi.Cluster.MembershipStallMonitor

  # The VM's system monitor is never taken here (`install: false`): the tests send the events it would.
  defp start_monitor(opts \\ []) do
    suffix = System.unique_integer([:positive])
    watched = :"stall_watched_#{suffix}"
    pid = spawn_link(fn -> Process.sleep(:infinity) end)
    Process.register(pid, watched)

    monitor =
      start_supervised!(
        {MembershipStallMonitor, opts ++ [name: :"stall_monitor_#{suffix}", watch: watched, install: false]}
      )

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
      start_supervised!({MembershipStallMonitor, [name: :stall_nobody, watch: :stall_nobody_watched, install: false]})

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
