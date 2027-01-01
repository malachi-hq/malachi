defmodule Malachi.RecordScan.Cursor do
  @moduledoc """
  The tokens a record search hands out, and reads back.

  ## `next`: where a search resumes

  A search over a topic reads several physical ranges, each once, parents before children (forwards) or
  children before parents (backwards). Its `next` names, for each range the search has open, the offset up
  to which everything was delivered or dropped by the filter, and whether the range is still looking for its
  starting point (a `timestamp` seek that has not yet met a record at or after the time). A record that was
  read but is still waiting to be interleaved is after that offset, so resuming reads it again rather than
  losing it.

  The ranges absent from the token are told apart by the topic's lineage when the search resumes
  (`Malachi.RecordScan.Merge.resume/4`): a descendant (forwards) or an ancestor (backwards) of an open
  range is still to come, and any other one is done or outside the search. So a split or a merge that
  happened between stopping and resuming needs nothing in the token.

  The token also carries the direction, the time of a `timestamp` seek (the ranges it opens later look for
  their starting point by it too), the range whose history a search from a record's cursor follows (its
  issuer: the search reads only that range's slice of its ancestors, and the URL no longer holds the cursor
  once the search resumes) and a digest of the topic, the `range` and the key filter: resuming with
  another topic or filter is refused, rather than reading positions that belong to a different search.

  Version 1, base64url without padding, of:

      <<1::8, direction::8, digest::binary-16, has_time::8, time::64, has_focus::8, focus::32, count::16,
        count * <<range_seq::32, offset::64, seeking::8>>>>

  At most 128 ranges, so a token stays near 2 KB and fits a request line.

  The token is opaque but not secret, and not signed: a client that edits it can only move its own search
  inside a topic it may already read, and every read is still clamped to what the range serves.

  ## A record's cursor

  A record is named by a `Malachi.Position` token, the same kind the wire protocol hands out: its range as
  the issuer, and the record's own offset in the range's history. `resolve_record/3` reads one back to the
  physical range it is in, from any token of the topic, including one a protocol read minted on a child of
  that range.

  ## `Last-Event-ID`

  The id of each event of the stream is its `next` followed by a dot and the records still owed to the
  limit (nothing after the dot when there is no limit). The end of a search has the id `end`, and a client
  that reconnects with it is told there is nothing more, instead of starting the search again.
  """

  alias Malachi.Metadata
  alias Malachi.Position
  alias Malachi.RangeHistory

  @version 1
  @max_ranges 128
  @finished "end"
  @max_seq 0xFFFF_FFFF
  @max_offset 0xFFFF_FFFF_FFFF_FFFF

  @typedoc "Where one open range of a search stands."
  @type position :: %{at: non_neg_integer(), seeking: boolean()}

  @typedoc "A decoded `next`."
  @type decoded :: %{
          direction: :forward | :backward,
          digest: binary(),
          time: non_neg_integer() | nil,
          focus: non_neg_integer() | nil,
          positions: %{non_neg_integer() => position()}
        }

  @doc "The most open ranges a `next` names."
  @spec max_ranges() :: pos_integer()
  def max_ranges, do: @max_ranges

  @doc """
  The digest a `next` carries of what it resumes: the topic, the `range` the search is restricted to
  (`nil` for every range) and its key filter.
  """
  @spec digest(String.t(), non_neg_integer() | nil, nil | {:exact | :prefix, binary()}) :: binary()
  def digest(topic, range, key) do
    :crypto.hash(:sha256, :erlang.term_to_binary({topic, range, key}, [:deterministic]))
    |> binary_part(0, 16)
  end

  @doc "The `next` token for `decoded`, or `{:error, :too_many_ranges}` past `max_ranges/0` open ranges."
  @spec encode(decoded()) :: {:ok, String.t()} | {:error, :too_many_ranges}
  def encode(%{positions: positions}) when map_size(positions) > @max_ranges, do: {:error, :too_many_ranges}

  def encode(%{direction: direction, digest: <<_::binary-16>> = digest, time: time, positions: positions} = decoded) do
    entries =
      for {seq, %{at: at, seeking: seeking}} <- Enum.sort(positions), into: <<>> do
        <<seq::32, at::64, flag(seeking)::8>>
      end

    {has_time, time} = if time, do: {1, time}, else: {0, 0}

    {has_focus, focus} =
      case decoded.focus do
        nil -> {0, 0}
        focus -> {1, focus}
      end

    binary =
      <<@version::8, direction_byte(direction)::8, digest::binary, has_time::8, time::64, has_focus::8, focus::32,
        map_size(positions)::16, entries::binary>>

    {:ok, Base.url_encode64(binary, padding: false)}
  end

  @doc "What a `next` token holds, or `{:error, :invalid_next}` for anything that is not a version 1 token."
  @spec decode(term()) :: {:ok, decoded()} | {:error, :invalid_next}
  def decode(token) when is_binary(token) do
    with {:ok, binary} <- Base.url_decode64(token, padding: false),
         <<@version::8, direction::8, digest::binary-16, has_time::8, time::64, has_focus::8, focus::32, count::16,
           entries::binary>>
         when has_time in [0, 1] and has_focus in [0, 1] and count <= @max_ranges and
                byte_size(entries) == count * 13 <- binary,
         {:ok, direction} <- direction(direction),
         {:ok, positions} <- entries(entries, %{}),
         true <- map_size(positions) == count do
      {:ok,
       %{
         direction: direction,
         digest: digest,
         time: if(has_time == 1, do: time),
         focus: if(has_focus == 1, do: focus),
         positions: positions
       }}
    else
      _invalid -> {:error, :invalid_next}
    end
  end

  def decode(_token), do: {:error, :invalid_next}

  @doc "The id of an event that carries `next`, with the records still owed (`nil` without a limit)."
  @spec event_id(String.t(), non_neg_integer() | nil) :: String.t()
  def event_id(next, nil), do: next <> "."
  def event_id(next, remaining), do: next <> "." <> Integer.to_string(remaining)

  @doc "The id of the event that ends a search."
  @spec finished_event_id() :: String.t()
  def finished_event_id, do: @finished

  @doc """
  What a `Last-Event-ID` says: `:finished` for the end of a search, else the `next` to resume from and the
  records still owed (`nil` without a limit, which a reconnection with a limit of 0 left never needs).
  """
  @spec parse_event_id(String.t()) ::
          {:ok, %{next: String.t(), remaining: pos_integer() | nil}} | :finished | {:error, :invalid_next}
  def parse_event_id(@finished), do: :finished

  def parse_event_id(event_id) do
    case String.split(event_id, ".") do
      [next, ""] when next != "" ->
        {:ok, %{next: next, remaining: nil}}

      [next, remaining] when next != "" ->
        case Integer.parse(remaining) do
          {count, ""} when count > 0 -> {:ok, %{next: next, remaining: count}}
          {0, ""} -> :finished
          _invalid -> {:error, :invalid_next}
        end

      _invalid ->
        {:error, :invalid_next}
    end
  end

  @doc "The cursor of the record at `offset` of `range`: its own records, with the range as issuer."
  @spec record_token(Metadata.range_meta(), non_neg_integer()) :: Position.t()
  def record_token(%{id: id} = range, offset), do: Position.encode(id, {RangeHistory.own_index(range), offset})

  @doc """
  The physical range and offset a record's cursor names, given every range of `topic` by id: the source of
  the issuer's history the token's index points at. `{:error, :invalid_position}` for a token that does not
  decode, another topic's, or one whose issuer or index the topic does not know.
  """
  @spec resolve_record(term(), String.t(), %{Metadata.range_id() => Metadata.range_meta()}) ::
          {:ok, Metadata.range_id(), non_neg_integer()} | {:error, :invalid_position}
  def resolve_record(token, topic, ranges) do
    with {:ok, _issuer, source, offset} <- resolve_issued(token, topic, ranges), do: {:ok, source, offset}
  end

  @doc """
  As `resolve_record/3`, with the issuer too: the range whose history the token is a position in. A
  group's committed position on a child names an offset in a parent, and only the issuer says which slice
  of that parent the group reads.
  """
  @spec resolve_issued(term(), String.t(), %{Metadata.range_id() => Metadata.range_meta()}) ::
          {:ok, Metadata.range_id(), Metadata.range_id(), non_neg_integer()} | {:error, :invalid_position}
  def resolve_issued(token, topic, ranges) do
    with {:ok, issuer_id, {index, offset}} <- Position.resolve(token, topic),
         %{} = issuer <- Map.get(ranges, issuer_id),
         {:ok, source} <- Enum.fetch(RangeHistory.sources(issuer), index),
         true <- Map.has_key?(ranges, source) do
      {:ok, issuer_id, source, offset}
    else
      _invalid -> {:error, :invalid_position}
    end
  end

  defp entries(<<>>, positions), do: {:ok, positions}

  defp entries(<<seq::32, at::64, seeking::8, rest::binary>>, positions)
       when seq <= @max_seq and at <= @max_offset and seeking in [0, 1],
       do: entries(rest, Map.put(positions, seq, %{at: at, seeking: seeking == 1}))

  defp entries(_invalid, _positions), do: :error

  defp direction(0), do: {:ok, :forward}
  defp direction(1), do: {:ok, :backward}
  defp direction(_other), do: :error

  defp direction_byte(:forward), do: 0
  defp direction_byte(:backward), do: 1

  defp flag(true), do: 1
  defp flag(false), do: 0
end
