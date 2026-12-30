defmodule Malachi.ConsumeLimits do
  @moduledoc """
  What the consumers of a node may hold at once: the sealed segment files they keep open, and the memory of the
  large frames they are reading and opening. One process per node hands both out.

  A connection takes what it needs with `open_file/1` or `reserve/2` and gives it back with `give_back/2`. The
  process monitors the holder, so a connection that dies gives everything back without anyone asking. Nothing
  waits here: a request is granted or refused at once, and what to do about a refusal is the caller's choice (a
  sealed read goes through `Malachi.Cluster.ReplicationServer`, a large frame is asked for again later). A process
  that is gone or too busy to answer refuses.

  ## Files

  A slot is one sealed segment file held open for a consumer, and counts two descriptors, the file's and the one
  its index takes while it is looked up. A node hands out `sealed_files` slots, never more than a quarter of the
  descriptors the VM may open, so that consumers cannot take the ones its own logs and connections need.

  ## Memory

  Only a frame above `large_frame_bytes/0` is counted, with what it takes stored or inflated, whichever is held:
  smaller ones are bounded by the read size and the number of connections. The room is held while a frame is read and
  opened, and given back once its page is ready: a page on its way to the socket is not counted. `large_frame_bytes`
  is the most the counted ones take together, by default the higher of 256 MiB and four times the largest batch the
  node accepts, so that a large batch does not wait behind small ones for good. A frame above the whole quota,
  written under a higher setting, is let in alone.

  | Setting (`:consume_limits`) | Variable | Default |
  |---|---|---|
  | `sealed_files` | `MALACHI_CONSUME_SEALED_FILES` | 1024 |
  | `large_frame_bytes` | `MALACHI_CONSUME_LARGE_FRAME_BYTES` | 256 MiB, or 4 times the largest batch |
  """

  use GenServer

  alias Malachi.BatchCodec
  alias Malachi.Config

  @mib 1024 * 1024
  @large_frame_bytes @mib
  @sealed_files 1024
  @quota_bytes 256 * @mib

  # How many of the largest batches the quota has to hold.
  @batches 4

  # A slot counts two descriptors, and slots take at most a quarter of what the VM may open.
  @descriptors_per_slot 8

  # What the VM may open when it does not say.
  @unknown_max_fds 1024

  @fields [:sealed_files, :large_frame_bytes]

  @type server :: GenServer.server()

  @typedoc "What `open_file/1` and `reserve/2` hand out, to be given back with `give_back/2`."
  @opaque hold :: reference()

  @type settings :: %{sealed_files: pos_integer(), large_frame_bytes: pos_integer()}

  @doc "The size above which a frame is read only with memory reserved for it (`reserve/2`)."
  @spec large_frame_bytes() :: pos_integer()
  def large_frame_bytes, do: @large_frame_bytes

  @doc """
  The settings in force for `overrides`, on a node that accepts batches of `max_batch` inflated bytes and may open
  `max_fds` descriptors. Raises `ArgumentError` for a setting that does not exist or is not a positive whole
  number, and for a quota too small for four of the largest batches: the default follows the largest batch, so only
  a quota somebody set can be too small.
  """
  @spec settings(keyword(), pos_integer(), pos_integer()) :: settings()
  def settings(overrides, max_batch, max_fds) do
    Enum.each(overrides, &check!(&1, max_batch))

    %{
      sealed_files:
        overrides |> Keyword.get(:sealed_files, @sealed_files) |> min(max(1, div(max_fds, @descriptors_per_slot))),
      large_frame_bytes: Keyword.get(overrides, :large_frame_bytes, max(@quota_bytes, @batches * max_batch))
    }
  end

  defp check!({field, _value}, _max_batch) when field not in @fields,
    do: raise(ArgumentError, "unknown consume limit #{inspect(field)}")

  defp check!({field, value}, _max_batch) when not (is_integer(value) and value > 0),
    do: raise(ArgumentError, "#{env_var(field)} must be a positive whole number, got: #{inspect(value)}")

  defp check!({:large_frame_bytes, value}, max_batch) when value < @batches * max_batch do
    raise ArgumentError,
          "#{env_var(:large_frame_bytes)} #{value} is below #{@batches * max_batch}, " <>
            "#{@batches} times the largest batch this node accepts (MALACHI_MAX_INFLATED_BATCH_BYTES)"
  end

  defp check!(_valid, _max_batch), do: :ok

  @doc """
  The overrides set in the environment, read through `getenv` (`System.get_env/1` at boot) and checked as
  `settings/3` checks them, so a bad value stops the node at boot. An absent or blank variable keeps the default.
  """
  @spec from_env((String.t() -> String.t() | nil), pos_integer()) :: keyword()
  def from_env(getenv, max_batch) do
    overrides =
      for field <- @fields, value = Config.integer(env_var(field), getenv.(env_var(field)), nil), value != nil do
        {field, value}
      end

    _checked = settings(overrides, max_batch, @unknown_max_fds)
    overrides
  end

  defp env_var(field), do: "MALACHI_CONSUME_" <> String.upcase(Atom.to_string(field))

  @doc "The most file descriptors this VM may open, as its I/O poller reports it."
  @spec max_fds() :: pos_integer()
  def max_fds do
    [:erlang.system_info(:check_io)]
    |> List.flatten()
    |> Enum.find_value(@unknown_max_fds, fn
      {:max_fds, max_fds} when is_integer(max_fds) and max_fds > 0 -> max_fds
      _other -> nil
    end)
  end

  @doc """
  Starts the process. Options: `:name` (this module by default) and `:settings`, a `t:settings/0` (from the
  application environment by default).
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    {name, opts} = Keyword.pop(opts, :name, __MODULE__)
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  @doc "Takes a slot for one sealed segment file, held by the caller until it gives it back or exits."
  @spec open_file(server()) :: {:ok, hold()} | :refused
  def open_file(server \\ __MODULE__), do: take(server, :sealed_files, 1)

  @doc "Reserves `bytes` for a large frame, held by the caller until it gives them back or exits."
  @spec reserve(server(), pos_integer()) :: {:ok, hold()} | :refused
  def reserve(server \\ __MODULE__, bytes) when is_integer(bytes) and bytes > 0,
    do: take(server, :large_frame_bytes, bytes)

  # The caller names the hold, so that one granted after the caller stopped waiting for it can be given back.
  defp take(server, kind, amount) do
    hold = make_ref()

    try do
      GenServer.call(server, {:take, hold, kind, amount}, 1_000)
    catch
      :exit, _gone_or_busy ->
        give_back(server, hold)
        :refused
    end
  end

  @doc "Gives back what `open_file/1` or `reserve/2` handed out. Never waits; giving back twice changes nothing."
  @spec give_back(server(), hold()) :: :ok
  def give_back(server \\ __MODULE__, hold), do: GenServer.cast(server, {:give_back, hold})

  @doc "What is held on the node now: sealed files, and bytes of large frames."
  @spec in_use(server()) :: %{sealed_files: non_neg_integer(), large_frame_bytes: non_neg_integer()}
  def in_use(server \\ __MODULE__), do: GenServer.call(server, :in_use)

  @impl true
  def init(opts) do
    settings =
      Keyword.get_lazy(opts, :settings, fn ->
        settings(Application.get_env(:malachi, :consume_limits, []), BatchCodec.max_inflated_bytes(), max_fds())
      end)

    {:ok, %{settings: settings, used: %{sealed_files: 0, large_frame_bytes: 0}, holds: %{}, monitors: %{}}}
  end

  @impl true
  def handle_call({:take, hold, kind, amount}, {pid, _tag}, state) do
    used = Map.fetch!(state.used, kind)

    if used == 0 or used + amount <= Map.fetch!(state.settings, kind) do
      monitor = Process.monitor(pid)

      {:reply, {:ok, hold},
       %{
         state
         | used: Map.put(state.used, kind, used + amount),
           holds: Map.put(state.holds, hold, {monitor, kind, amount}),
           monitors: Map.put(state.monitors, monitor, hold)
       }}
    else
      {:reply, :refused, state}
    end
  end

  def handle_call(:in_use, _from, state), do: {:reply, state.used, state}

  @impl true
  def handle_cast({:give_back, hold}, state), do: {:noreply, forget(state, hold)}

  @impl true
  def handle_info({:DOWN, monitor, :process, _pid, _reason}, state),
    do: {:noreply, forget(state, Map.get(state.monitors, monitor))}

  defp forget(state, hold) do
    case Map.pop(state.holds, hold) do
      {nil, _holds} ->
        state

      {{monitor, kind, amount}, holds} ->
        Process.demonitor(monitor, [:flush])

        %{
          state
          | used: Map.update!(state.used, kind, &(&1 - amount)),
            holds: holds,
            monitors: Map.delete(state.monitors, monitor)
        }
    end
  end
end
