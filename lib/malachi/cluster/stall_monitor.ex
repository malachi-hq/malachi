defmodule Malachi.Cluster.StallMonitor do
  @moduledoc """
  Takes the VM's system monitor and says which processes it saw held up, and by what.

  Two events are asked for:

    * `busy_dist_port` - a process was suspended sending to a node whose distribution buffer was full
      (`Malachi.Cluster.DistBuffer`), which is what a peer that stopped reading (stopping, or gone without a FIN)
      does to every sender;
    * `long_schedule` - a process ran that long without yielding, in its own code.

  ## What is counted

  Every `busy_dist_port` event, whichever process it is about, goes to `Malachi.Telemetry.dist_busy/3` with the node
  behind the buffer and the sender's label: `:replication`, `:membership`, `:broker`, or `:other` for any process not
  registered under one of those names. The label comes from looking the names up, never from asking the suspended
  process, which could not answer.

  ## What is logged

  Only events about the watched process, the membership server. One that stops answering for a few seconds is a node
  its peers suspect, and the failure detector's own timers fire late. Its period lateness says THAT it was held up
  (`Malachi.Cluster.MembershipServer`); the line says by WHAT: the event, what it was about (the node behind the port,
  or the schedule's timing) and the server's stack at the moment the event was read. At most one line a second per
  event kind, so a peer that stays unreachable does not flood the log: the lines suppressed in between are counted in
  the next one. The other processes are counted but not logged: under load a sender is suspended often, and a line for
  each would bury the ones about the membership server. A suspended replication server is not harmless for that: it
  serves every segment of the node, and stops for all of them (see the operations guide).

  The VM has one system monitor per node, and starting this server takes it. Nothing else in Malachi
  sets one. `install: false` leaves it alone, so a test can send the events itself.
  """

  use GenServer

  require Logger

  alias Malachi.I18n
  alias Malachi.Telemetry

  @default_long_schedule_ms 500
  @default_interval_ms 1_000

  # The registered names `Malachi.Application` starts the cluster path's servers under, by label.
  @senders [replication: Malachi.LogReplication, membership: Malachi.LogMembership, broker: Malachi.LogBroker]

  @doc """
  Starts the monitor.

  ## Options
    * `:name` - the registered name (default: this module).
    * `:watch` - the registered name of the process to report on (default `Malachi.LogMembership`).
    * `:long_schedule_ms` - the shortest uninterrupted run reported (default #{@default_long_schedule_ms}).
    * `:interval_ms` - the least time between two lines of one event kind (default #{@default_interval_ms}).
    * `:senders` - the registered names counted under a label of their own, as `[label: name]`.
    * `:dist_ctrl` - a function answering `[{node, port_or_pid}]`, the connections of this node (default: the VM's).
    * `:install` - whether to take the VM's system monitor (default `true`).
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []), do: GenServer.start_link(__MODULE__, opts, name: Keyword.get(opts, :name, __MODULE__))

  @doc "The labels a suspended process is counted under by its registered name."
  @spec sender_labels() :: [atom()]
  def sender_labels, do: Keyword.keys(@senders)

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
       senders: Keyword.get(opts, :senders, @senders),
       dist_ctrl: Keyword.get(opts, :dist_ctrl, fn -> :erlang.system_info(:dist_ctrl) end),
       last: %{},
       suppressed: %{}
     }}
  end

  @impl true
  def handle_info({:monitor, pid, :busy_dist_port, ctrl}, state) when is_pid(pid) do
    peer = peer(state, ctrl)
    Telemetry.dist_busy(peer, sender(state, pid), pid)
    {:noreply, report_watched(state, pid, :busy_dist_port, "node #{inspect(peer || ctrl)}, port #{inspect(ctrl)}")}
  end

  def handle_info({:monitor, pid, :long_schedule, info}, state) when is_pid(pid),
    do: {:noreply, report_watched(state, pid, :long_schedule, inspect(info))}

  # Events about ports, and kinds this server did not ask for, are not its business.
  def handle_info(_other, state), do: {:noreply, state}

  defp report_watched(state, pid, kind, about) do
    if pid == Process.whereis(state.watch), do: report(state, pid, kind, about), else: state
  end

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
            about: about,
            stack: inspect(stack(pid)),
            suppressed: suppressed
          )
        )

        %{state | last: Map.put(state.last, kind, now), suppressed: rest}
    end
  end

  # The node a distribution connection carries, or nil when it is no longer one. The connection is a port, or a process
  # when distribution runs over TLS.
  defp peer(state, ctrl) do
    Enum.find_value(state.dist_ctrl.(), fn {node, node_ctrl} -> if node_ctrl == ctrl, do: node end)
  end

  defp sender(state, pid) do
    Enum.find_value(state.senders, :other, fn {label, name} -> if Process.whereis(name) == pid, do: label end)
  end

  defp stack(pid) do
    case Process.info(pid, :current_stacktrace) do
      {:current_stacktrace, stack} -> Enum.take(stack, 8)
      nil -> :gone
    end
  end
end
