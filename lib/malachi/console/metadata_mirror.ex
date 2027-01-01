defmodule Malachi.Console.MetadataMirror do
  @moduledoc """
  This node's copy of the broker's metadata for the console, kept current by asking the broker only for what changed
  since the last time (`Malachi.BrokerServer.metadata_changes/3`).

  The console samples the metadata once a second while somebody looks. Taken whole, every sample would make the
  process that appends copy every topic, range and segment, and appends would wait behind that copy, longer the more
  segments the cluster has. Here what is copied is what changed: a group's commit, a segment that was sealed. The broker
  still finds out what that is by comparing (`Malachi.Cluster.DSRSM.changes/2`), a pass over the segments whenever one
  changed or the control plane was read again, so what a sample costs the process that appends still grows with them.

  A broker that restarted, or this process, has nothing to compare with, and the first answer is then whole.
  """

  use GenServer

  alias Malachi.BrokerServer
  alias Malachi.Cluster.DSRSM
  alias Malachi.Metadata

  @typedoc "Names one state of the metadata: two reads with the same version found the same thing."
  @type version :: reference()

  @doc "Starts the mirror. Options: `:name`, and `:broker`, the broker it copies."
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    {name, opts} = Keyword.pop(opts, :name, __MODULE__)
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  @doc """
  The merged metadata as the broker has it now, with its version, or `:unchanged` when it is still the one `known`
  names. `{:error, :unavailable}` when the broker did not answer within `timeout_ms`.
  """
  @spec read(term(), timeout(), GenServer.server()) ::
          {:ok, Metadata.t(), version()} | :unchanged | {:error, :unavailable}
  def read(known, timeout_ms, mirror \\ __MODULE__) do
    GenServer.call(mirror, {:read, known, timeout_ms}, timeout_ms + 500)
  catch
    :exit, _unavailable -> {:error, :unavailable}
  end

  @impl true
  def init(opts), do: {:ok, %{broker: Keyword.get(opts, :broker, Malachi.LogBroker), version: nil, vnodes: %{}}}

  @impl true
  def handle_call({:read, known, timeout_ms}, _from, state) do
    {version, answer} = BrokerServer.metadata_changes(state.broker, state.version, timeout_ms)

    vnodes =
      case answer do
        {:from_last, changes} -> DSRSM.apply_changes(state.vnodes, changes)
        {:from_nothing, changes} -> DSRSM.apply_changes(%{}, changes)
      end

    state = %{state | version: version, vnodes: vnodes}

    if version == known,
      do: {:reply, :unchanged, state},
      else: {:reply, {:ok, DSRSM.merge_vnodes(state.vnodes), version}, state}
  catch
    :exit, _unavailable -> {:reply, {:error, :unavailable}, state}
  end
end
