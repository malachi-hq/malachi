defmodule Malachi.RecordScan.Plan do
  @moduledoc """
  Turns a parsed search (`Malachi.RecordScan.Query`) and the topic's ranges and segments into the merge it
  starts from: which ranges it covers (`Malachi.RecordScan.Scope`), where each is read from when it opens
  (`Malachi.RecordScan.Seek`), and, for a search that resumes, where each open range stood
  (`Malachi.RecordScan.Cursor`). Pure.

  Where each range is read from:

    * `earliest`, the oldest record each range still serves;
    * `latest`, backwards from each range's end;
    * `timestamp`, the seek by time, in every range of the search, so a range that opens later looks for
      its starting point by the same time;
    * `at_cursor` and `after_cursor`, the record's own range from that record (or the one after it), and
      every range after it in the history the cursor's issuer follows, from its oldest record
      (`Malachi.RecordScan.Scope`).

  A `next` must come from a search with the same topic, `range` and key filter: one that does not is
  refused, rather than reading positions that belong to another search.
  """

  alias Malachi.Metadata
  alias Malachi.RecordScan.Cursor
  alias Malachi.RecordScan.Merge
  alias Malachi.RecordScan.Query
  alias Malachi.RecordScan.Scope
  alias Malachi.RecordScan.Seek

  # Where a backward read starts: past any end, which the read clamps to the range's own.
  @the_end 0xFFFF_FFFF_FFFF_FFFF

  @type t :: %{
          direction: :forward | :backward,
          merge: Merge.t(),
          digest: binary(),
          time: non_neg_integer() | nil,
          approximate: boolean(),
          focus: non_neg_integer() | nil,
          slice: Metadata.range_meta() | nil
        }

  @type error ::
          :invalid_cursor | :invalid_next | :unknown_range | :too_many_active_ranges | :too_many_ranges

  @doc """
  The plan of `query` over `ranges` (every range of its topic) and `segments` (each range's, by id).
  """
  @spec build(Query.t(), [Metadata.range_meta()], %{Metadata.range_id() => [Metadata.segment_meta()]}) ::
          {:ok, t()} | {:error, error()}
  def build(%Query{} = query, ranges, segments) do
    digest = Cursor.digest(query.topic, query.range, query.key)
    by_id = Map.new(ranges, &{&1.id, &1})

    with {:ok, from, focus} <- from_cursor(query, by_id),
         narrowing = %{range: query.range, key: query.key, from: from && elem(from, 0), focus: focus},
         {:ok, graph} <- Scope.graph(ranges, narrowing),
         {:ok, direction, time} <- direction_and_time(query, digest) do
      starts = starts(query, graph, by_id, segments, direction, time, from)

      merge =
        case query.resume do
          nil -> Merge.new(direction, graph, starts)
          %{next: next} -> Merge.resume(direction, graph, starts, next.positions)
        end

      {:ok,
       %{
         direction: direction,
         merge: merge,
         digest: digest,
         time: time,
         approximate: time != nil,
         focus: focus,
         slice: Scope.slice(ranges, query.range, focus)
       }}
    end
  end

  # Where a cursor seek starts, and the range whose history it follows (its issuer). A search that resumes
  # has no cursor any more: its `next` carries the issuer.
  defp from_cursor(%Query{seek: {kind, raw}, topic: topic}, by_id) when kind in [:at_cursor, :after_cursor] do
    with {:ok, token} <- Base.url_decode64(raw, padding: false),
         {:ok, {_topic, issuer}, source, offset} <- Cursor.resolve_issued(token, topic, by_id) do
      {:ok, {source, if(kind == :at_cursor, do: offset, else: offset + 1)}, issuer}
    else
      _invalid -> {:error, :invalid_cursor}
    end
  end

  defp from_cursor(%Query{resume: %{next: next}}, _by_id), do: {:ok, nil, next.focus}
  defp from_cursor(_query, _by_id), do: {:ok, nil, nil}

  defp direction_and_time(%Query{resume: %{next: next}}, digest) do
    if next.digest == digest, do: {:ok, next.direction, next.time}, else: {:error, :invalid_next}
  end

  defp direction_and_time(%Query{seek: {:timestamp, time}} = query, _digest),
    do: {:ok, direction(query), time}

  defp direction_and_time(query, _digest), do: {:ok, direction(query), nil}

  defp direction(query), do: if(Query.backward?(query), do: :backward, else: :forward)

  defp starts(query, graph, by_id, segments, direction, time, from) do
    Map.new(graph, fn {seq, _ancestors} ->
      id = {query.topic, seq}
      range = Map.fetch!(by_id, id)
      range_segments = Map.get(segments, id, [])

      start =
        cond do
          direction == :backward -> %{at: @the_end, seeking: false}
          time != nil -> Seek.timestamp(range, range_segments, time)
          match?({^id, _offset}, from) -> %{at: elem(from, 1), seeking: false}
          true -> Seek.earliest(range, range_segments)
        end

      {seq, start}
    end)
  end
end
