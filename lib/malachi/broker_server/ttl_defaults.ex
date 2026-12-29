defmodule Malachi.BrokerServer.TtlDefaults do
  @moduledoc """
  The `default_ttl_ms` of the storage policies the topics a `Malachi.BrokerServer` writes to are bound to, so a
  produce finds its topic's value without asking the policy store.

  Reading the store costs a call to a local `ra` member, and one to the policy group's leader when that member holds
  no such policy (`Malachi.Cluster.PolicyStore.fetch_confirmed/2`). The broker serves every produce of the node from
  one loop, so the read runs beside it. What a produce gets depends on how long ago the store was last asked:

    * under `refresh_ms/0`, the value held;
    * under `stale_ms/0`, the value held, and a new read is started;
    * past that, or when the policy was never read, it waits for the read. A topic that was idle for an hour is
      not written with an hour old value.

  A read that fails leaves the value held in place and counts as an answer. When there is no value to keep, the
  waiting produces are refused rather than stored without a lifetime their topic's policy may demand.

  Pure: the broker starts the reads, and runs again or refuses what waited.
  """

  alias Malachi.Metadata

  @refresh_ms 5_000
  @stale_ms 30_000

  defstruct known: %{}, reading: %{}, waiting: %{}

  @type ttl :: pos_integer() | nil

  @type t :: %__MODULE__{
          known: %{Metadata.policy_name() => {ttl(), asked_at :: integer()}},
          reading: %{reference() => Metadata.policy_name()},
          waiting: %{Metadata.policy_name() => [term()]}
        }

  @doc "How long a value is used without asking the store again, in milliseconds."
  @spec refresh_ms() :: pos_integer()
  def refresh_ms, do: @refresh_ms

  @doc "How long a value is used while the store is asked again, in milliseconds."
  @spec stale_ms() :: pos_integer()
  def stale_ms, do: @stale_ms

  @doc "Nothing read yet."
  @spec new() :: t()
  def new, do: %__MODULE__{}

  @doc """
  The default of policy `name` at `now` (monotonic milliseconds), or `:wait` when the store has to answer first,
  with whether a read of it is due (`:read`) or not (`:keep`).
  """
  @spec lookup(t(), Metadata.policy_name(), integer()) :: {{:ok, ttl()} | :wait, :read | :keep}
  def lookup(%__MODULE__{} = defaults, name, now) do
    due = if name in Map.values(defaults.reading), do: :keep, else: :read

    case Map.fetch(defaults.known, name) do
      {:ok, {ttl, asked_at}} when now - asked_at < @refresh_ms -> {{:ok, ttl}, :keep}
      {:ok, {ttl, asked_at}} when now - asked_at < @stale_ms -> {{:ok, ttl}, due}
      _stale_or_unknown -> {:wait, due}
    end
  end

  @doc "Notes that the read `ref` of policy `name` was started."
  @spec reading(t(), reference(), Metadata.policy_name()) :: t()
  def reading(%__MODULE__{} = defaults, ref, name),
    do: %{defaults | reading: Map.put(defaults.reading, ref, name)}

  @doc "Whether `ref` is a read in flight."
  @spec reading?(t(), reference()) :: boolean()
  def reading?(%__MODULE__{reading: reading}, ref), do: is_map_key(reading, ref)

  @doc "Holds `item` until the read of policy `name` ends."
  @spec wait(t(), Metadata.policy_name(), term()) :: t()
  def wait(%__MODULE__{} = defaults, name, item),
    do: %{defaults | waiting: Map.update(defaults.waiting, name, [item], &[item | &1])}

  @doc """
  Ends the read `ref` with its `answer`: `{:run, items, defaults}` when the policy's value is known, now or from
  before, and `{:refuse, items, defaults}` when it still is not. The items come in the order they waited.
  """
  @spec finish(t(), reference(), {:ok, ttl()} | :error, integer()) :: {:run | :refuse, [term()], t()}
  def finish(%__MODULE__{} = defaults, ref, answer, now) do
    {name, reading} = Map.pop!(defaults.reading, ref)
    {items, waiting} = Map.pop(defaults.waiting, name, [])
    defaults = %{defaults | reading: reading, waiting: waiting}

    case {answer, Map.fetch(defaults.known, name)} do
      {{:ok, ttl}, _held} -> {:run, Enum.reverse(items), put_known(defaults, name, ttl, now)}
      {:error, {:ok, {ttl, _asked_at}}} -> {:run, Enum.reverse(items), put_known(defaults, name, ttl, now)}
      {:error, :error} -> {:refuse, Enum.reverse(items), defaults}
    end
  end

  defp put_known(defaults, name, ttl, now), do: %{defaults | known: Map.put(defaults.known, name, {ttl, now})}
end
