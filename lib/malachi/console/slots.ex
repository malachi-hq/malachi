defmodule Malachi.Console.Slots do
  @moduledoc """
  Counts who holds what on the console endpoint, so nobody takes more than a share of it: the open streams of a
  user (`Malachi.Console.Stream`) and the connections of an address (`Malachi.Console.ConnectionCap`).

  A **pool** (`:streams`, `:connections`) has a bound per key and may have one for the node. The process that
  asks for a slot holds it until it gives it back or ends, however it ends, since every holder is monitored. A
  process holds at most one slot of a pool.

  Counting has a process of its own rather than living in `Malachi.Console.StreamHub`, whose restart leaves the
  open streams running. A restart of this one forgets who held what: until those connections end, the bounds
  count only what came after, and the listener's own bound on connections still holds.
  """

  use GenServer

  @typedoc "What is being counted, by a name of its own."
  @type pool :: atom()

  @typedoc "The most slots of a pool one key, and the node, may have in use."
  @type limits :: %{required(:key) => pos_integer(), optional(:node) => pos_integer()}

  @doc "Starts the counter."
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts), do: GenServer.start_link(__MODULE__, nil, name: Keyword.get(opts, :name, __MODULE__))

  @doc """
  Takes a slot of `pool` for the calling process, under `key`: `{:error, :key | :node}` says which bound is
  reached, and `{:error, :unavailable}` that nobody could count.
  """
  @spec take(pool(), term(), limits(), GenServer.server()) :: :ok | {:error, :key | :node | :unavailable}
  def take(pool, key, limits, server \\ __MODULE__) do
    GenServer.call(server, {:take, pool, key, limits})
  catch
    :exit, _reason -> {:error, :unavailable}
  end

  @doc "Gives back the slot of `pool` the calling process holds, if it holds one."
  @spec give_back(pool(), GenServer.server()) :: :ok
  def give_back(pool, server \\ __MODULE__) do
    GenServer.call(server, {:give_back, pool})
  catch
    :exit, _reason -> :ok
  end

  @doc "How many slots of `pool` are in use, by key."
  @spec in_use(pool(), GenServer.server()) :: %{optional(term()) => pos_integer()}
  def in_use(pool, server \\ __MODULE__), do: GenServer.call(server, {:in_use, pool})

  # `pools` is the slots in use by pool and key, `holders` what each process holds.
  @impl true
  def init(nil), do: {:ok, %{pools: %{}, holders: %{}}}

  @impl true
  def handle_call({:take, pool, key, limits}, {pid, _tag}, state) do
    used = Map.get(state.pools, pool, %{})

    cond do
      held(state, pid, pool) != :none -> {:reply, :ok, state}
      Map.get(used, key, 0) >= limits.key -> {:reply, {:error, :key}, state}
      full?(used, limits) -> {:reply, {:error, :node}, state}
      true -> {:reply, :ok, hold(state, pid, pool, key)}
    end
  end

  def handle_call({:give_back, pool}, {pid, _tag}, state) do
    case held(state, pid, pool) do
      :none -> {:reply, :ok, state}
      {:ok, key} -> {:reply, :ok, state |> forget(pid, pool) |> release(pool, key)}
    end
  end

  def handle_call({:in_use, pool}, _from, state), do: {:reply, Map.get(state.pools, pool, %{}), state}

  @impl true
  def handle_info({:DOWN, _monitor, :process, pid, _reason}, state) do
    {%{slots: slots}, holders} = Map.pop(state.holders, pid, %{slots: %{}})
    {:noreply, Enum.reduce(slots, %{state | holders: holders}, fn {pool, key}, acc -> release(acc, pool, key) end)}
  end

  defp full?(_used, limits) when not is_map_key(limits, :node), do: false
  defp full?(used, limits), do: used |> Map.values() |> Enum.sum() >= limits.node

  defp held(state, pid, pool) do
    case state.holders do
      %{^pid => %{slots: %{^pool => key}}} -> {:ok, key}
      _holds_none -> :none
    end
  end

  defp hold(state, pid, pool, key) do
    holder = Map.get_lazy(state.holders, pid, fn -> %{monitor: Process.monitor(pid), slots: %{}} end)
    used = state.pools |> Map.get(pool, %{}) |> Map.update(key, 1, &(&1 + 1))

    %{
      pools: Map.put(state.pools, pool, used),
      holders: Map.put(state.holders, pid, put_in(holder.slots[pool], key))
    }
  end

  # A process left with nothing is no longer watched.
  defp forget(state, pid, pool) do
    %{monitor: monitor, slots: slots} = state.holders[pid]
    left = Map.delete(slots, pool)

    if left == %{} do
      Process.demonitor(monitor, [:flush])
      %{state | holders: Map.delete(state.holders, pid)}
    else
      put_in(state.holders[pid].slots, left)
    end
  end

  # A key with nothing left goes, or every address that ever connected would stay.
  defp release(state, pool, key) do
    used = state.pools[pool]
    used = if used[key] == 1, do: Map.delete(used, key), else: Map.update!(used, key, &(&1 - 1))
    put_in(state.pools[pool], used)
  end
end
