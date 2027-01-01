defmodule Malachi.RecordScan.Seek do
  @moduledoc """
  Where a search starts reading each physical range, from the range's segments as the control plane holds
  them. Pure.

  ## By time

  A `timestamp` seek uses two clocks. The server's picks the segment: the search starts at the first segment
  of the range that was not sealed before the time (`sealed_at`), since a segment sealed before it can only
  hold records written before it. The record's own timestamp, which the producer set, then refines: the
  range looks for its starting point (`seeking`) until it meets a record at or after the time, or until it
  reaches the first segment opened after the time (`opened_at`), whichever comes first. Past that segment's
  start every record was written after the time, whatever its own clock said.

  A producer's clock can be wrong, so the answer is approximate, which the response says. A segment
  registered before segments carried `opened_at` gives no bound, and only the record timestamps decide.
  A time-based seek with an accuracy that may differ is what the Xinfra part of the NorthGuard talk
  describes (meetup transcript, 1028 to 1036); the two clocks are Malachi's.
  """

  alias Malachi.Metadata

  @typedoc "Where a range is read from, and whether it is still looking for a `timestamp` seek's start."
  @type start :: %{at: non_neg_integer(), seeking: boolean()}

  @doc """
  The first offset `range` still serves: its logical start, or the start of its oldest retained segment
  when retention removed the ones before.
  """
  @spec first_retained(Metadata.range_meta(), [Metadata.segment_meta()]) :: non_neg_integer()
  def first_retained(range, segments) do
    case segments do
      [] -> Metadata.logical_start(range)
      _ -> max(Metadata.logical_start(range), segments |> Enum.map(& &1.start_offset) |> Enum.min())
    end
  end

  @doc "Where the sealed records of `segments` end: 0 when none is sealed."
  @spec sealed_end([Metadata.segment_meta()]) :: non_neg_integer()
  def sealed_end(segments) do
    segments
    |> Enum.filter(&(&1.state == :sealed and is_integer(&1.length)))
    |> Enum.map(&(&1.start_offset + &1.length))
    |> Enum.max(fn -> 0 end)
  end

  @doc "The start of `range` for a search that begins at its oldest record."
  @spec earliest(Metadata.range_meta(), [Metadata.segment_meta()]) :: start()
  def earliest(range, segments), do: %{at: first_retained(range, segments), seeking: false}

  @doc """
  The start of `range` for a search from the time `time` (epoch ms): the start of its first segment not
  sealed before `time`, looking for the first record at or after it. A range whose every segment was sealed
  before `time` starts at its sealed end, with nothing to look for.
  """
  @spec timestamp(Metadata.range_meta(), [Metadata.segment_meta()], non_neg_integer()) :: start()
  def timestamp(range, segments, time) do
    floor = first_retained(range, segments)

    segments
    |> Enum.sort_by(& &1.start_offset)
    |> Enum.find(&(&1.sealed_at == nil or &1.sealed_at >= time))
    |> case do
      nil -> %{at: max(floor, sealed_end(segments)), seeking: false}
      segment -> %{at: max(floor, segment.start_offset), seeking: true}
    end
  end

  @doc """
  The offset from which a `timestamp` seek no longer looks: the start of the first segment opened after
  `time`. `:infinity` when no segment says so.
  """
  @spec bound([Metadata.segment_meta()], non_neg_integer()) :: non_neg_integer() | :infinity
  def bound(segments, time) do
    segments
    |> Enum.filter(&(is_integer(&1.opened_at) and &1.opened_at > time))
    |> Enum.map(& &1.start_offset)
    |> Enum.min(fn -> :infinity end)
  end

  @doc """
  The records of a page a range still looking for its start keeps, and whether it is still looking after
  them. It stops at the first record at or after `time`, or at the first at or past `bound`, and keeps that
  one and every one after it. `next` is where the page ended: past `bound`, there is nothing more to look
  for even when the page kept nothing.
  """
  @spec admit([record], non_neg_integer(), non_neg_integer() | :infinity, non_neg_integer()) :: {[record], boolean()}
        when record: Malachi.Log.Record.t()
  def admit(records, time, bound, next) do
    case Enum.drop_while(records, &(&1.timestamp < time and below?(&1.offset, bound))) do
      [] -> {[], below?(next, bound)}
      kept -> {kept, false}
    end
  end

  defp below?(_offset, :infinity), do: true
  defp below?(offset, bound), do: offset < bound
end
