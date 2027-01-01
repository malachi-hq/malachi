defmodule Malachi.RecordScan.Events do
  @moduledoc """
  The Server-Sent Events of a record search, as bytes on the wire. Pure.

  Keys, values and header fields are the producers' bytes and are never interpreted: each goes out as
  `{"encoding": "utf8", "data": ...}` when it is valid UTF-8 and as `{"encoding": "base64", ...}` when it is
  not, so a JSON value is shown as text and a 64-bit integer inside it is never rounded. A record's
  timestamp is the producer's: `timestamp_ms` carries it as it is, and `timestamp` as RFC 3339, or null when
  it is outside what a date can hold.

  A value larger than the search shows inline, or than what is left of the 32 MiB of values one response
  carries, goes out as `too_large` with its size and the URL that serves it whole.
  """

  alias Malachi.Broker.Skip
  alias Malachi.Metadata
  alias Malachi.RecordScan.Cursor
  alias Malachi.RecordScan.Item

  @response_values 32 * 1024 * 1024

  @doc "The most value bytes one response carries inline."
  @spec response_values() :: pos_integer()
  def response_values, do: @response_values

  @doc "One event: its type, its id (nil for none) and its JSON payload."
  @spec event(String.t(), String.t() | nil, term()) :: iodata()
  def event(type, id, payload) do
    id_line = if id, do: ["id: ", id, "\n"], else: []
    ["event: ", type, "\n", id_line, "data: ", Jason.encode_to_iodata!(payload), "\n\n"]
  end

  @doc "The line that opens the stream: how long a client waits before it reconnects."
  @spec retry(pos_integer()) :: iodata()
  def retry(ms), do: ["retry: ", Integer.to_string(ms), "\n\n"]

  @doc "A record's cursor as it travels in a URL or a payload."
  @spec cursor(Metadata.range_meta(), non_neg_integer()) :: String.t()
  def cursor(range, offset), do: range |> Cursor.record_token(offset) |> Base.url_encode64(padding: false)

  @doc "The URL of a record's whole value."
  @spec value_url(String.t(), String.t()) :: String.t()
  def value_url(topic, cursor),
    do: "/api/v1/topics/" <> URI.encode(topic, &URI.char_unreserved?/1) <> "/records/" <> cursor <> "/value"

  @doc """
  A record of range `range` as a `data` event shows it, given how many value bytes the response may still
  carry inline. Answers the record and the value bytes it used.
  """
  @spec record(Item.t(), Metadata.range_meta(), non_neg_integer()) :: {map(), non_neg_integer()}
  def record(%Item{} = item, %{id: {topic, seq}} = range, values_left) do
    cursor = cursor(range, item.offset)
    inline? = item.value != nil and item.value_size <= values_left

    record = %{
      "range" => seq,
      "cursor" => cursor,
      "timestamp" => rfc3339(item.timestamp),
      "timestamp_ms" => item.timestamp,
      "key" => item.key && bytes(item.key),
      "headers" => Enum.map(item.headers, fn {name, value} -> %{"name" => bytes(name), "value" => bytes(value)} end),
      "size" => item.value_size,
      "value" => if(inline?, do: bytes(item.value)),
      "too_large" => not inline?
    }

    if inline?,
      do: {record, item.value_size},
      else: {Map.put(record, "value_url", value_url(topic, cursor)), 0}
  end

  @doc "Bytes as a payload carries them."
  @spec bytes(binary()) :: %{String.t() => String.t()}
  def bytes(data) when is_binary(data) do
    if String.valid?(data),
      do: %{"encoding" => "utf8", "data" => data},
      else: %{"encoding" => "base64", "data" => Base.encode64(data)}
  end

  @doc "A producer's millisecond timestamp as RFC 3339, or nil when no date holds it."
  @spec rfc3339(integer()) :: String.t() | nil
  def rfc3339(ms) when is_integer(ms) do
    case DateTime.from_unix(ms, :millisecond) do
      {:ok, at} -> DateTime.to_iso8601(at)
      {:error, _out_of_range} -> nil
    end
  end

  @doc """
  A stretch the read stepped over, as a `gap` event says it: the range, where it starts and ends as record
  cursors (`to` is null when the read could not tell how much was lost), how many offsets it covers, whether
  that count is exact or a ceiling (a stretch declared lost past the last frame its segment's scan could
  read), and why.
  """
  @spec gap(Skip.t(), Metadata.range_meta()) :: map()
  def gap(%Skip{} = skip, %{id: {_topic, seq}} = range) do
    dropped = if is_integer(skip.offsets), do: skip.offsets

    %{
      "range" => seq,
      "from" => cursor(range, skip.from),
      "to" => dropped && cursor(range, skip.from + dropped),
      "dropped" => dropped,
      "exact" => Skip.span(skip) == :exact,
      "reason" => Atom.to_string(skip.cause)
    }
  end
end
