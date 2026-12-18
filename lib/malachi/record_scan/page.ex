defmodule Malachi.RecordScan.Page do
  @moduledoc """
  What a reader does to a page between the store and the search: keeps the records the key filter asks for,
  copies what it keeps out of the block the store read, and cuts the page to a size the search can hold.
  Pure.

  A record is kept as an `Malachi.RecordScan.Item`, with its key, value and headers copied
  (`:binary.copy/1`): a binary taken from a larger one keeps the larger one alive, so a page of small
  records would otherwise hold every block they came from until the search ends. A value larger than the
  search's inline limit is not kept at all, only its size: the record's own URL serves it.
  """

  alias Malachi.Log.Record
  alias Malachi.RecordScan.Item

  # The size a page aims at, the store's read window, and the most records a read asks for.
  @target_bytes 256 * 1024
  @max_records 1_000
  @first_records 16

  @doc "The bytes a page aims at, before and after the filter."
  @spec target_bytes() :: pos_integer()
  def target_bytes, do: @target_bytes

  @doc """
  How many records to ask the store for, given the average size of the records the range returned so far
  (nil before the first read): enough to fill the target, at least one, at most #{@max_records}. The store
  counts records, not bytes, so a range starts small and grows from what it sees.
  """
  @spec max_records(pos_integer() | nil) :: pos_integer()
  def max_records(nil), do: @first_records
  def max_records(average) when is_integer(average) and average > 0, do: clamp(div(@target_bytes, average))

  defp clamp(count), do: count |> max(1) |> min(@max_records)

  @doc "Whether `record` passes the key filter: every record, one exact key, or the keys with a prefix."
  @spec keep?(Record.t(), nil | {:exact, binary()} | {:prefix, binary()}) :: boolean()
  def keep?(_record, nil), do: true
  def keep?(%{key: key}, {:exact, wanted}), do: key === wanted
  def keep?(%{key: key}, {:prefix, prefix}) when is_binary(key), do: String.starts_with?(key, prefix)
  def keep?(_record, {:prefix, _prefix}), do: false

  @doc """
  Whether `record` belongs to `slice`, the range whose history a search reads (nil when it reads every
  range whole): a parent's records are that range's only when their key falls in its slice, as a consumer
  of the range reads them.
  """
  @spec in_slice?(Record.t(), Malachi.Metadata.range_meta() | nil) :: boolean()
  def in_slice?(_record, nil), do: true
  def in_slice?(%{key: key}, slice), do: Malachi.Keyspace.owns?(slice, key)

  @doc "The item a search holds for `record`, copied, with its value only when it fits `max_inline_bytes`."
  @spec item(Record.t(), pos_integer()) :: Item.t()
  def item(%Record{} = record, max_inline_bytes) do
    value_size = byte_size(record.value)

    %Item{
      offset: record.offset,
      timestamp: record.timestamp,
      key: copy(record.key),
      headers: Enum.map(record.headers, fn {name, value} -> {:binary.copy(name), :binary.copy(value)} end),
      value: if(value_size <= max_inline_bytes, do: :binary.copy(record.value)),
      value_size: value_size
    }
  end

  defp copy(nil), do: nil
  defp copy(binary), do: :binary.copy(binary)

  @doc """
  Cuts `items` (in reading order) at the target size, keeping at least one. Answers the items kept and,
  when some were cut, where the range stands after the last one kept: past it forwards, at it backwards
  (a backward position is the offset the next page reads below).
  """
  @spec cut([Item.t()], :forward | :backward) :: {[Item.t()], non_neg_integer() | nil}
  def cut(items, direction), do: cut(items, direction, 0, [])

  defp cut([], _direction, _bytes, kept), do: {Enum.reverse(kept), nil}

  defp cut([item | rest], direction, bytes, kept) do
    bytes = bytes + Item.size(item)

    cond do
      rest == [] -> {Enum.reverse([item | kept]), nil}
      bytes >= @target_bytes -> {Enum.reverse([item | kept]), resume_at(item, direction)}
      true -> cut(rest, direction, bytes, [item | kept])
    end
  end

  defp resume_at(item, :forward), do: item.offset + 1
  defp resume_at(item, :backward), do: item.offset
end
