defmodule Malachi.RecordScan.Query do
  @moduledoc """
  What a record search asks for, read from the parameters of `GET /api/v1/records`: the topic, where the
  search starts (`seek`), what it keeps (an exact key or a key prefix, one range), how much it answers
  (`limit`, or a live tail) and how much of each value it inlines.

  Pure. The parameters arrive as the pairs of the query string, in order, so that a parameter given twice is
  refused rather than one of the two silently winning. Every error names the parameter it is about, and
  nothing here reads the topic: whether it exists, and whether the caller may read it, is decided later.

  ## Rules

    * `topic` is required.
    * `seek` is `earliest`, `latest` (the default), `timestamp` (with `at`, RFC 3339), `at_cursor` or
      `after_cursor` (with `cursor`, a record's token). No parameter takes a numeric offset.
    * `key` and `key_prefix` exclude each other. `key_encoding` (`utf8`, the default, or `base64`) says how
      either is written, so a binary key can be searched for.
    * `limit` is 1 to 500 (100 by default). `tail=true` follows the topic live instead, and excludes `limit`.
    * `next` resumes a search: it excludes `seek`, `at` and `cursor`, which it already carries. The
      `Last-Event-ID` header of a reconnecting event stream wins over all four, without an error, because the
      automatic reconnection repeats the original URL. It carries the records still owed to the limit, so a
      reconnection does not start the count again.
    * `max_inline_bytes` is 1 to 1048576 (65536 by default).

  `latest` without `tail` reads backwards from the end, the newest records first. Every other search reads
  forwards.
  """

  alias Malachi.RecordScan.Cursor

  @parameters ~w(topic seek at cursor key key_prefix key_encoding range limit tail next max_inline_bytes)
  @seeks %{
    "earliest" => :earliest,
    "latest" => :latest,
    "timestamp" => :timestamp,
    "at_cursor" => :at_cursor,
    "after_cursor" => :after_cursor
  }
  @default_limit 100
  @max_limit 500
  @default_inline 65_536
  @max_inline 1_048_576
  @max_range_seq 0xFFFF_FFFF

  @enforce_keys [:topic, :seek, :key, :range, :limit, :tail, :resume, :max_inline_bytes]
  defstruct @enforce_keys

  @typedoc "Where a search starts, when it is not resumed."
  @type seek ::
          :earliest
          | :latest
          | {:timestamp, non_neg_integer()}
          | {:at_cursor, binary()}
          | {:after_cursor, binary()}

  @typedoc "Which records a search keeps by key: every one, one exact key, or the keys with a prefix."
  @type key :: nil | {:exact, binary()} | {:prefix, binary()}

  @typedoc """
  The search a `next` token resumes, decoded (`Malachi.RecordScan.Cursor.decode/1`) but not yet checked
  against the topic, and how many records are still owed when a reconnection said so.
  """
  @type resume :: nil | %{next: Cursor.decoded(), remaining: pos_integer() | nil}

  @type t :: %__MODULE__{
          topic: String.t(),
          seek: seek(),
          key: key(),
          range: non_neg_integer() | nil,
          limit: pos_integer() | nil,
          tail: boolean(),
          resume: resume(),
          max_inline_bytes: pos_integer()
        }

  @typedoc "Why the parameters were refused, naming the parameter."
  @type error ::
          {:unknown_parameter, String.t()}
          | {:repeated_parameter, String.t()}
          | {:missing_parameter, String.t()}
          | {:invalid_parameter, String.t()}
          | {:conflicting_parameters, String.t(), String.t()}

  @doc """
  The search the query string's `pairs` ask for, given the request's `Last-Event-ID` header (`nil` when
  absent). A reconnection whose last event was the end of the search answers `:finished`: there is nothing
  left to send it.
  """
  @spec parse([{String.t(), String.t()}], String.t() | nil) :: {:ok, t()} | :finished | {:error, error()}
  def parse(pairs, last_event_id \\ nil) do
    with {:ok, params} <- collect(pairs),
         {:ok, reconnect} <- reconnect(last_event_id) do
      build(params, reconnect)
    end
  end

  @doc "Whether the search reads backwards: `latest` without a tail."
  @spec backward?(t()) :: boolean()
  def backward?(%__MODULE__{resume: %{next: %{direction: direction}}}), do: direction == :backward
  def backward?(%__MODULE__{seek: :latest, tail: false}), do: true
  def backward?(%__MODULE__{}), do: false

  defp collect(pairs) do
    Enum.reduce_while(pairs, {:ok, %{}}, fn {name, value}, {:ok, params} ->
      cond do
        name not in @parameters -> {:halt, {:error, {:unknown_parameter, name}}}
        Map.has_key?(params, name) -> {:halt, {:error, {:repeated_parameter, name}}}
        true -> {:cont, {:ok, Map.put(params, name, value)}}
      end
    end)
  end

  defp reconnect(nil), do: {:ok, nil}
  defp reconnect(""), do: {:ok, nil}

  defp reconnect(event_id) do
    case Cursor.parse_event_id(event_id) do
      {:ok, _reconnect} = ok -> ok
      :finished -> {:ok, :finished}
      {:error, :invalid_next} -> {:error, {:invalid_parameter, "Last-Event-ID"}}
    end
  end

  defp build(_params, :finished), do: :finished

  defp build(params, reconnect) do
    params = if reconnect, do: Map.drop(params, ~w(seek at cursor next)), else: params

    with {:ok, topic} <- topic(params),
         {:ok, tail} <- tail(params),
         {:ok, limit} <- limit(params, tail),
         {:ok, key} <- key(params),
         {:ok, range} <- range(params),
         {:ok, inline} <- inline(params),
         {:ok, seek, resume} <- start(params, reconnect),
         :ok <- tail_direction(tail, seek, resume) do
      {:ok,
       %__MODULE__{
         topic: topic,
         seek: seek,
         key: key,
         range: range,
         limit: owed(limit, resume),
         tail: tail,
         resume: resume,
         max_inline_bytes: inline
       }}
    end
  end

  defp topic(%{"topic" => topic}) when topic != "", do: {:ok, topic}
  defp topic(%{"topic" => _empty}), do: {:error, {:invalid_parameter, "topic"}}
  defp topic(_params), do: {:error, {:missing_parameter, "topic"}}

  defp tail(%{"tail" => "true"}), do: {:ok, true}
  defp tail(%{"tail" => "false"}), do: {:ok, false}
  defp tail(%{"tail" => _other}), do: {:error, {:invalid_parameter, "tail"}}
  defp tail(_params), do: {:ok, false}

  defp limit(%{"limit" => _limit}, true), do: {:error, {:conflicting_parameters, "limit", "tail"}}
  defp limit(_params, true), do: {:ok, nil}

  defp limit(%{"limit" => limit}, false) do
    case integer(limit) do
      {:ok, value} when value in 1..@max_limit -> {:ok, value}
      _invalid -> {:error, {:invalid_parameter, "limit"}}
    end
  end

  defp limit(_params, false), do: {:ok, @default_limit}

  defp key(%{"key" => _key, "key_prefix" => _prefix}), do: {:error, {:conflicting_parameters, "key", "key_prefix"}}
  defp key(%{"key" => key} = params), do: key_value(:exact, key, params)
  defp key(%{"key_prefix" => prefix} = params), do: key_value(:prefix, prefix, params)
  defp key(%{"key_encoding" => _encoding}), do: {:error, {:invalid_parameter, "key_encoding"}}
  defp key(_params), do: {:ok, nil}

  defp key_value(kind, value, params) do
    case {Map.get(params, "key_encoding", "utf8"), kind} do
      {"utf8", :prefix} when value == "" -> {:error, {:invalid_parameter, "key_prefix"}}
      {"utf8", _kind} -> {:ok, {kind, value}}
      {"base64", kind} -> base64_key(kind, value)
      {_other, _kind} -> {:error, {:invalid_parameter, "key_encoding"}}
    end
  end

  # An empty prefix keeps every key, which is the search without one: refused, so that the parameter always
  # narrows. An empty exact key is a real key, distinct from a record that has none.
  defp base64_key(kind, value) do
    name = if kind == :exact, do: "key", else: "key_prefix"

    case decode64(value) do
      {:ok, <<>>} when kind == :prefix -> {:error, {:invalid_parameter, name}}
      {:ok, bytes} -> {:ok, {kind, bytes}}
      :error -> {:error, {:invalid_parameter, name}}
    end
  end

  defp decode64(value) do
    case Base.decode64(value) do
      {:ok, _bytes} = ok -> ok
      :error -> Base.decode64(value, padding: false)
    end
  end

  defp range(%{"range" => range}) do
    case integer(range) do
      {:ok, value} when value in 0..@max_range_seq -> {:ok, value}
      _invalid -> {:error, {:invalid_parameter, "range"}}
    end
  end

  defp range(_params), do: {:ok, nil}

  defp inline(%{"max_inline_bytes" => bytes}) do
    case integer(bytes) do
      {:ok, value} when value in 1..@max_inline -> {:ok, value}
      _invalid -> {:error, {:invalid_parameter, "max_inline_bytes"}}
    end
  end

  defp inline(_params), do: {:ok, @default_inline}

  defp start(params, %{next: _next} = reconnect), do: start_resumed(params, reconnect)

  defp start(%{"next" => next} = params, nil) do
    case Enum.find(~w(seek at cursor), &Map.has_key?(params, &1)) do
      nil -> start_resumed(params, %{next: next, remaining: nil})
      other -> {:error, {:conflicting_parameters, "next", other}}
    end
  end

  defp start(params, nil), do: seek(params)

  defp start_resumed(_params, %{next: token, remaining: remaining}) do
    case Cursor.decode(token) do
      {:ok, next} -> {:ok, :latest, %{next: next, remaining: remaining}}
      {:error, :invalid_next} -> {:error, {:invalid_parameter, "next"}}
    end
  end

  defp seek(params) do
    with {:ok, seek} <- seek_name(params), do: seek_argument(seek, params)
  end

  defp seek_name(%{"seek" => seek}) do
    case Map.fetch(@seeks, seek) do
      {:ok, _seek} = ok -> ok
      :error -> {:error, {:invalid_parameter, "seek"}}
    end
  end

  defp seek_name(_params), do: {:ok, :latest}

  defp seek_argument(:timestamp, params) do
    with :ok <- refuse(params, "cursor", "seek"),
         {:ok, at} <- required(params, "at"),
         {:ok, time, _offset} <- datetime(at) do
      {:ok, {:timestamp, max(DateTime.to_unix(time, :millisecond), 0)}, nil}
    end
  end

  defp seek_argument(cursor_seek, params) when cursor_seek in [:at_cursor, :after_cursor] do
    with :ok <- refuse(params, "at", "seek"),
         {:ok, cursor} <- required(params, "cursor") do
      {:ok, {cursor_seek, cursor}, nil}
    end
  end

  defp seek_argument(seek, params) do
    with :ok <- refuse(params, "at", "seek"), :ok <- refuse(params, "cursor", "seek"), do: {:ok, seek, nil}
  end

  defp datetime(at) do
    case DateTime.from_iso8601(at) do
      {:ok, _time, _offset} = ok -> ok
      {:error, _reason} -> {:error, {:invalid_parameter, "at"}}
    end
  end

  defp refuse(params, name, by) do
    if Map.has_key?(params, name), do: {:error, {:conflicting_parameters, name, by}}, else: :ok
  end

  defp required(params, name) do
    case Map.fetch(params, name) do
      {:ok, value} when value != "" -> {:ok, value}
      {:ok, _empty} -> {:error, {:invalid_parameter, name}}
      :error -> {:error, {:missing_parameter, name}}
    end
  end

  # A live tail reads forwards: resuming one from a backward search's token would mean another search.
  defp tail_direction(true, _seek, %{next: %{direction: :backward}}),
    do: {:error, {:conflicting_parameters, "tail", "next"}}

  defp tail_direction(_tail, _seek, _resume), do: :ok

  defp owed(limit, %{remaining: remaining}) when is_integer(remaining) and is_integer(limit), do: min(limit, remaining)
  defp owed(limit, _resume), do: limit

  defp integer(value) do
    case Integer.parse(value) do
      {integer, ""} -> {:ok, integer}
      _other -> :error
    end
  end
end
