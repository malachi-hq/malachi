defmodule Malachi.RecordScan.Item do
  @moduledoc """
  One record as a search holds it: copied out of the block the store read, and without its value when the
  value is larger than the search shows inline (`value` is nil, and `value_size` says how large it is).
  """

  @enforce_keys [:offset, :timestamp, :key, :headers, :value, :value_size]
  defstruct @enforce_keys

  @type t :: %__MODULE__{
          offset: non_neg_integer(),
          timestamp: integer(),
          key: binary() | nil,
          headers: [{binary(), binary()}],
          value: binary() | nil,
          value_size: non_neg_integer()
        }

  @doc "What the item holds in memory: its key, headers and the value it kept."
  @spec size(t()) :: non_neg_integer()
  def size(%__MODULE__{} = item) do
    key = if item.key, do: byte_size(item.key), else: 0
    value = if item.value, do: byte_size(item.value), else: 0
    headers = Enum.reduce(item.headers, 0, fn {name, data}, acc -> acc + byte_size(name) + byte_size(data) end)
    key + value + headers
  end
end
