defmodule Malachi.RecordScan.Lookup do
  @moduledoc """
  Reads the one record a cursor names, for the console's record routes.

  The cursor is a record token (`Malachi.RecordScan.Cursor.record_token/2`) in base64url: it names the
  physical range that holds the record and its offset there, which the token resolves against the topic's
  ranges, so it still reads after the range split or merged. The record is read by a
  `Malachi.RecordScan.Reader` on the node that serves the range, one record per page, in a `:record` slot of
  that node's governor: record reads have their own slots, so open searches do not keep anyone from
  opening a record.

  Only the record at that very offset is answered. A read steps over what retention or a purge removed,
  over a stretch declared lost when its segment sealed, and over offsets no record holds, and would
  otherwise hand back the next record under the cursor of the one asked for:

    * `{:error, {:gone, cause}}`, the record can no longer be read (`cause` as the skip that covered it
      says: `:expired`, `:purged`, `:lost` or `:ttl`), and `:ttl` too for one that is still stored past its TTL;
    * `{:error, :not_found}`, no record was ever written at the offset: it is at or past the end, or an
      offset a failed produce burned.
  """

  alias Malachi.RecordScan.Cursor
  alias Malachi.RecordScan.Item
  alias Malachi.RecordScan.Nodes
  alias Malachi.RecordScan.Reader
  alias Malachi.RecordScan.Search

  @read_timeout_ms 30_000

  @typedoc "What a lookup is given: the topic's ranges and their segments (by range id) and the user's name."
  @type args :: %{
          topic: String.t(),
          cursor: String.t(),
          ranges: [Malachi.Metadata.range_meta()],
          segments: %{Malachi.Metadata.range_id() => [map()]},
          username: String.t()
        }

  @doc """
  Resolves `cursor` against the topic's ranges: `{:ok, range, offset}`, or `{:error, :invalid_cursor}` for
  one that does not decode, belongs to another topic or names a range the topic does not hold.
  """
  @spec resolve(String.t(), String.t(), [Malachi.Metadata.range_meta()]) ::
          {:ok, Malachi.Metadata.range_meta(), non_neg_integer()} | {:error, :invalid_cursor}
  def resolve(topic, cursor, ranges) do
    by_id = Map.new(ranges, &{&1.id, &1})

    with {:ok, token} <- Base.url_decode64(cursor, padding: false),
         {:ok, range_id, offset} <- Cursor.resolve_record(token, topic, by_id) do
      {:ok, Map.fetch!(by_id, range_id), offset}
    else
      _invalid -> {:error, :invalid_cursor}
    end
  end

  @doc """
  Starts the reader that will read the record at `offset` of `range`, with values up to `max_inline_bytes`
  inline, and answers it with what `read/3` needs. Options: `:start_reader`, as `Malachi.RecordScan.Search`
  takes it. `{:error, reason}` when no node takes the read (`:busy`, `:user_busy`, `:unsupported_node`,
  `:node_unavailable`, or the reader's own refusal).
  """
  @spec start(args(), Malachi.Metadata.range_meta(), pos_integer(), keyword()) :: {:ok, map()} | {:error, term()}
  def start(args, %{id: {_topic, seq}} = range, max_inline_bytes, opts \\ []) do
    start_reader = Keyword.get(opts, :start_reader, &Search.start_remote/2)
    [{node, _seqs}] = args.ranges |> Nodes.assign(args.segments, [seq], node()) |> Map.to_list()

    reader_opts = [
      owner: self(),
      topic: args.topic,
      user: args.username,
      search_id: make_ref(),
      kind: :record,
      max_inline_bytes: max_inline_bytes,
      page_records: 1
    ]

    with {:ok, pid} <- start_reader.(node, reader_opts) do
      {:ok, %{reader: pid, monitor: Process.monitor(pid), range: range}}
    end
  end

  @doc """
  Reads the record at `offset` with the reader `start/4` gave, then ends it. Options: `:timeout_ms`, how
  long the read may take (#{@read_timeout_ms} ms by default).
  """
  @spec read(map(), non_neg_integer(), keyword()) ::
          {:ok, Item.t()} | {:error, {:gone, atom()} | :not_found | :node_unavailable | :read_failed}
  def read(%{reader: reader, monitor: monitor, range: %{id: {_topic, seq}}}, offset, opts \\ []) do
    :ok = Reader.read(reader, seq, %{at: offset, seeking: false})

    result =
      receive do
        {:record_scan_page, ^reader, ^seq, reply} -> found(reply, offset)
        {:DOWN, ^monitor, :process, ^reader, _reason} -> {:error, :node_unavailable}
      after
        Keyword.get(opts, :timeout_ms, @read_timeout_ms) -> {:error, :node_unavailable}
      end

    close(%{reader: reader, monitor: monitor})
    result
  end

  @doc """
  Ends the reader. A reader is asked for one page at most, so after `read/3` nothing more comes from it but
  the page of a read that outlived its timeout, which nobody waits for: every receive here and in
  `Malachi.RecordScan.Search` names the reader it expects.
  """
  @spec close(map()) :: :ok
  def close(%{reader: reader, monitor: monitor}) do
    Process.demonitor(monitor, [:flush])
    Reader.close(reader)
  end

  defp found({:ok, %{items: [%Item{offset: offset} = item | _rest]}}, offset), do: {:ok, item}

  # the record is there, and its TTL has passed
  defp found({:ok, %{expired: offset}}, offset), do: {:error, {:gone, :ttl}}

  defp found({:ok, %{skips: skips}}, offset) do
    case Enum.find(skips, &covers?(&1, offset)) do
      nil -> {:error, :not_found}
      skip -> {:error, {:gone, skip.cause}}
    end
  end

  defp found({:error, reason}, _offset) when reason in [:timeout, :unreachable, :copy_busy],
    do: {:error, :node_unavailable}

  defp found({:error, _reason}, _offset), do: {:error, :read_failed}

  defp covers?(%{from: from, offsets: :unknown}, offset), do: offset >= from
  defp covers?(%{from: from, offsets: count}, offset), do: offset >= from and offset < from + count
end
