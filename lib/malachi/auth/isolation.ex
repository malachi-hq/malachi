defmodule Malachi.Auth.Isolation do
  @moduledoc """
  Stops a node that lost the cluster from going on admitting users on what it knew before. Off by default
  (`MALACHI_ISOLATED_NODE_CUTOFF_MS`).

  Users are read from the node's own replica (`Malachi.Auth.UserStore`). A node cut off from the majority hears of no
  removal and no new password, so it goes on admitting whoever it knew, for as long as it is cut off. That keeps
  its clients served through an outage of the control plane, and is the default.

  With a cutoff of N ms, a node that has not reached the majority of the user store for N ms refuses every login,
  over the wire and over HTTP, answers sessions and API tokens as it does when its replica cannot be read, and closes
  its authenticated wire connections, everyone's, since it cannot tell whose are still good. It admits again as soon
  as it reaches the majority, which is a moment before its own replica has caught up: until then a login is still
  checked against what the replica knew. The price is that a cluster without a majority serves nobody.

  The question asked is a read only the majority can answer: a leader cut off with a minority still takes itself for
  one, and would answer anything less.
  """

  use GenServer
  require Logger

  alias Malachi.Auth.UserStore
  alias Malachi.ConnectionRegistry
  alias Malachi.I18n

  @flag {__MODULE__, :isolated}
  @ask_timeout_ms 2_000
  @max_interval_ms 5_000

  @doc """
  Starts the watch of this node. Options: `:cutoff_ms`, by default the `:isolated_node_cutoff_ms` env (0 or less
  watches nothing), and `:reached?`, a function in place of asking the user store.
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []), do: GenServer.start_link(__MODULE__, opts, name: __MODULE__)

  @doc "Whether this node has been without the majority for longer than its cutoff."
  @spec isolated?() :: boolean()
  def isolated?, do: :persistent_term.get(@flag, false)

  @impl true
  def init(opts) do
    case Keyword.get(opts, :cutoff_ms, Application.get_env(:malachi, :isolated_node_cutoff_ms, 0)) do
      cutoff when cutoff > 0 ->
        # An isolation found before a restart of this process stands until the majority is reached.
        state = %{
          cutoff: cutoff,
          interval: cutoff |> div(3) |> max(1) |> min(@max_interval_ms),
          reached?: Keyword.get(opts, :reached?, &majority_reached?/0),
          last: now()
        }

        {:ok, schedule(state)}

      _off ->
        clear()
        :ignore
    end
  end

  @impl true
  def handle_info(:look, state) do
    state = if state.reached?.(), do: reached(state), else: missed(state)
    {:noreply, schedule(state)}
  end

  def handle_info(_other, state), do: {:noreply, state}

  defp reached(state) do
    if isolated?(), do: Logger.info(I18n.t(:node_isolation_ended))
    clear()
    %{state | last: now()}
  end

  defp missed(state) do
    if isolated?() or now() - state.last >= state.cutoff, do: cut_off(state)
    state
  end

  # Again at every look, for a login that was under way when the flag went up.
  defp cut_off(state) do
    already = isolated?()
    :persistent_term.put(@flag, true)
    closed = ConnectionRegistry.close(:all)
    if not already, do: Logger.warning(I18n.t(:node_isolated, cutoff_ms: state.cutoff, connections: closed))
  end

  defp clear, do: :persistent_term.erase(@flag)

  defp majority_reached?, do: UserStore.majority_reached?(@ask_timeout_ms)

  defp schedule(state) do
    Process.send_after(self(), :look, state.interval)
    state
  end

  defp now, do: System.monotonic_time(:millisecond)
end
