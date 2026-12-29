defmodule Malachi.Metrics.ConsumeCounters do
  @moduledoc """
  How this node served its consumers: by which path the frames of a sealed segment came, counted once per read, and
  whether a page went out in the batches it is stored in or why not (`Malachi.Broker.ServePath`), once per page with
  records.

  Every page of every consumer adds here, from its own connection process, so the counts live in `:counters` with
  `:write_concurrency` and not under one key of a table all of them would write. The set of counters is fixed.
  """

  alias Malachi.Broker.ServePath

  @key __MODULE__
  @counters [{:sealed_read, :local}, {:sealed_read, :server}, {:page, :stored}] ++
              for(reason <- ServePath.reasons(), do: {:inflated, reason})
  @slots @counters |> Enum.with_index(1) |> Map.new()

  @type counter :: {atom(), atom()}

  @doc "Creates the counters, once per node: what they hold survives a restart of whoever calls this."
  @spec create() :: :ok
  def create do
    if :persistent_term.get(@key, nil) == nil,
      do: :persistent_term.put(@key, :counters.new(length(@counters), [:write_concurrency]))

    :ok
  end

  @doc "Adds one to `counter`. Nothing is counted before `create/0`."
  @spec add(counter()) :: :ok
  def add(counter) do
    case :persistent_term.get(@key, nil) do
      nil -> :ok
      counters -> :counters.add(counters, Map.fetch!(@slots, counter), 1)
    end
  end

  @doc "Every counter with its value, zero included."
  @spec snapshot() :: %{counter() => non_neg_integer()}
  def snapshot do
    counters = :persistent_term.get(@key, nil)
    Map.new(@slots, fn {counter, slot} -> {counter, if(counters, do: :counters.get(counters, slot), else: 0)} end)
  end
end
