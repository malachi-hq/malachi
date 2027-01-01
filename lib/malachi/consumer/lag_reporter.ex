defmodule Malachi.Consumer.LagReporter do
  @moduledoc """
  Measures on a fixed period how many records every consumer group that committed is behind
  (`Malachi.Consumer.Lag.of_views/2`), and reports it as `[:malachi, :consumer, :group_lag]`
  (see `Malachi.Telemetry`), which `Malachi.Metrics` exports.

  One runs per vnode, on the node that leads its Raft group. A control plane that is not sharded is one such group.
  So one node reports each group. The metadata is read through a quorum of that group, so a leader cut off from
  the others has nothing to measure by: what it last counted stays until its next pass, and then its groups are
  unmeasured there.

  `opts`: `:views`, `(-> [Malachi.Metadata.lag_view()])`; `:leader?`, `(-> boolean())`, whether this node should
  report (default always); `:interval`, in ms (default 15_000); `:fanout`, what
  `Malachi.Console.Fanout.call/3` takes, for a test.

  Each pass replaces the one before. A group with a range whose leader did not say where it ends is reported as
  unmeasured and has no count in that pass, rather than one that leaves the range out. A pass whose metadata could
  not be read has no count for any group, and reports those of the last one that was read as unmeasured. A tick
  where this node does not lead reports nothing, so a count it made while it led does not stay. Nobody reports the groups of a vnode with no leader, not even as unmeasured.
  """

  use GenServer

  alias Malachi.Cluster.PeriodicWorker
  alias Malachi.Consumer.Lag
  alias Malachi.Telemetry

  @default_interval 15_000

  @doc "Starts the reporter. See the module doc for the options."
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    {gen_server_opts, opts} = Keyword.split(opts, [:name])
    GenServer.start_link(__MODULE__, opts, gen_server_opts)
  end

  @doc "Runs one pass now, whether or not this node leads, and returns once it is reported."
  @spec run_now(GenServer.server()) :: :ok
  def run_now(server), do: GenServer.call(server, :run_now)

  @impl true
  def init(opts) do
    state =
      Map.merge(PeriodicWorker.new(opts, :group_lag, @default_interval, :group_lag_interval_ms), %{
        views: Keyword.fetch!(opts, :views),
        leader?: Keyword.get(opts, :leader?, fn -> true end),
        fanout: Keyword.get(opts, :fanout, []),
        # the groups of the last metadata read, which are unmeasured while it cannot be read again
        known: []
      })

    PeriodicWorker.schedule(state)
    {:ok, state}
  end

  @impl true
  def handle_call(:run_now, _from, state), do: {:reply, :ok, measure(state)}
  def handle_call(message, _from, state), do: PeriodicWorker.unknown_call(state, message)

  # Nothing casts to this server; without this clause, `use GenServer` would stop it on the first cast.
  @impl true
  def handle_cast(message, state), do: PeriodicWorker.unknown_cast(state, message)

  @impl true
  def handle_info(:tick, state), do: PeriodicWorker.tick(state, &measure_if_leader/1)
  def handle_info(message, state), do: PeriodicWorker.unknown_info(state, message)

  defp measure_if_leader(state) do
    if state.leader?.() do
      measure(state)
    else
      Telemetry.consumer_group_lag(%{}, [])
      %{state | known: []}
    end
  end

  defp measure(state) do
    case PeriodicWorker.ask(state.views) do
      {:ok, views} ->
        {unmeasured, lags} = views |> Lag.of_views(state.fanout) |> Map.split_with(&match?({_key, :unknown}, &1))
        Telemetry.consumer_group_lag(lags, Map.keys(unmeasured))
        PeriodicWorker.resume(%{state | known: Map.keys(lags) ++ Map.keys(unmeasured)})

      {:error, reason} ->
        Telemetry.consumer_group_lag(%{}, state.known)
        PeriodicWorker.skip(state, :group_lag_metadata_unavailable, reason)
    end
  end
end
