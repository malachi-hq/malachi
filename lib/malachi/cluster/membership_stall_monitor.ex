defmodule Malachi.Cluster.MembershipStallMonitor do
  @moduledoc """
  Says what held the membership server up, when the VM itself saw it held up.

  A membership server that stops answering for a few seconds is a node its peers suspect, and the
  failure detector's own timers fire late. Its period lateness says THAT it was held up
  (`Malachi.Cluster.MembershipServer`); this says by WHAT, from the VM's system monitor:

    * `busy_dist_port` - the server was suspended sending to a node whose distribution buffer was full,
      which is what a peer that stopped reading (stopping, or gone without a FIN) does to every sender;
    * `long_schedule` - the server ran that long without yielding, in its own code.

  Each line names the event, what it was about (the node behind the port, or the schedule's timing) and
  the server's stack at the moment the event was read. Only events about the watched process are said,
  and at most one line a second per event kind, so a peer that stays unreachable does not flood the log:
  the lines suppressed in between are counted in the next one.

  The VM has one system monitor per node, and starting this server takes it. Nothing else in Malachi
  sets one. `install: false` leaves it alone, so a test can send the events itself.
  """

  use GenServer

  require Logger

  alias Malachi.I18n

  @default_long_schedule_ms 500
  @default_interval_ms 1_000

  @doc """
  Starts the monitor.

  ## Options
    * `:name` - the registered name (default: this module).
    * `:watch` - the registered name of the process to report on (default `Malachi.LogMembership`).
    * `:long_schedule_ms` - the shortest uninterrupted run reported (default #{@default_long_schedule_ms}).
    * `:interval_ms` - the least time between two lines of one event kind (default #{@default_interval_ms}).
    * `:install` - whether to take the VM's system monitor (default `true`).
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []), do: GenServer.start_link(__MODULE__, opts, name: Keyword.get(opts, :name, __MODULE__))

  @impl true
  def init(opts) do
    long_schedule_ms = Keyword.get(opts, :long_schedule_ms, @default_long_schedule_ms)

    if Keyword.get(opts, :install, true) do
      :erlang.system_monitor(self(), [:busy_dist_port, {:long_schedule, long_schedule_ms}])
    end

    {:ok,
     %{
       watch: Keyword.get(opts, :watch, Malachi.LogMembership),
       interval_ms: Keyword.get(opts, :interval_ms, @default_interval_ms),
       last: %{},
       suppressed: %{}
     }}
  end

  @impl true
  def handle_info({:monitor, pid, kind, about}, state) when is_pid(pid) and kind in [:busy_dist_port, :long_schedule] do
    if pid == Process.whereis(state.watch), do: {:noreply, report(state, pid, kind, about)}, else: {:noreply, state}
  end

  # Events about ports, and kinds this server did not ask for, are not its business.
  def handle_info(_other, state), do: {:noreply, state}

  defp report(state, pid, kind, about) do
    now = System.monotonic_time(:millisecond)

    case Map.get(state.last, kind) do
      last when is_integer(last) and now - last < state.interval_ms ->
        %{state | suppressed: Map.update(state.suppressed, kind, 1, &(&1 + 1))}

      _due ->
        {suppressed, rest} = Map.pop(state.suppressed, kind, 0)

        Logger.warning(
          I18n.t(:membership_stalled,
            watched: inspect(state.watch),
            kind: kind,
            about: describe(kind, about),
            stack: inspect(stack(pid)),
            suppressed: suppressed
          )
        )

        %{state | last: Map.put(state.last, kind, now), suppressed: rest}
    end
  end

  defp describe(:busy_dist_port, port), do: "node #{inspect(dist_node(port))}, port #{inspect(port)}"
  defp describe(:long_schedule, info), do: inspect(info)

  # The node a distribution port carries, or the port itself when it is no longer one.
  defp dist_node(port) do
    case Enum.find(:erlang.system_info(:dist_ctrl), fn {_node, ctrl} -> ctrl == port end) do
      {node, _ctrl} -> node
      nil -> port
    end
  end

  defp stack(pid) do
    case Process.info(pid, :current_stacktrace) do
      {:current_stacktrace, stack} -> Enum.take(stack, 8)
      nil -> :gone
    end
  end
end
