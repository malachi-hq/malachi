defmodule Malachi.Consumer.FirstUnread do
  @moduledoc """
  When the first records a consumer group has not read were produced, read on the node that serves them: what the
  time lag of the group is measured from (`Malachi.Consumer.Lag`).

  It is one `Malachi.RecordScan.Reader` with a slot of its own kind (`:lag`), so it takes its read turns from the
  same budget as record searches and waits while a search does. A read asks for one record and keeps its
  timestamp: no key, header or value leaves this module.

  The time is the producer's, as the record carries it.
  """

  alias Malachi.Metadata
  alias Malachi.RecordScan.Reader

  # A read is charged at least half a second of the node's budget, so more would not fit in the time there is.
  @max_reads 4

  @typedoc "A range, and an offset in it."
  @type position :: {Metadata.range_id(), non_neg_integer()}

  @doc "The most reads one call makes, and so the most positions it answers."
  @spec max_reads() :: pos_integer()
  def max_reads, do: @max_reads

  @doc """
  The timestamp of the first record at or after each of `positions`, all in `topic`, taken in the order given
  until `timeout_ms` has passed or `max_reads/0` reads are made. A position that was not reached, or holds no
  record yet, is left out, and so is every one when the node has no slot for this. `opts` are options of
  `Malachi.RecordScan.Reader.start/1`, for a test.
  """
  @spec times(Metadata.topic_name(), [position()], pos_integer(), keyword()) :: %{position() => integer()}
  def times(topic, positions, timeout_ms, opts \\ []) do
    deadline = now() + timeout_ms

    options = [
      owner: self(),
      topic: topic,
      user: "",
      search_id: make_ref(),
      kind: :lag,
      page_records: 1,
      max_inline_bytes: 0,
      deadline: deadline
    ]

    case Reader.start(Keyword.merge(options, opts)) do
      {:ok, reader} ->
        times = read(reader, Process.monitor(reader), positions, deadline, @max_reads, %{})
        Reader.close(reader)
        times

      {:error, _no_slot_or_view} ->
        %{}
    end
  end

  defp read(_reader, monitor, positions, _deadline, reads, times) when positions == [] or reads == 0 do
    Process.demonitor(monitor, [:flush])
    times
  end

  defp read(reader, monitor, [position | rest], deadline, reads, times) do
    case first_from(reader, monitor, position, deadline, reads) do
      {:ok, timestamp, left} -> read(reader, monitor, rest, deadline, left, Map.put(times, position, timestamp))
      {:none, left} -> read(reader, monitor, rest, deadline, left, times)
      :stopped -> read(reader, monitor, [], deadline, 0, times)
    end
  end

  # A page can hold no record and still say where the range goes on: a stretch was stepped over.
  defp first_from(_reader, _monitor, _position, _deadline, 0), do: {:none, 0}

  defp first_from(reader, monitor, {{_topic, seq} = range_id, at}, deadline, reads) do
    :ok = Reader.read(reader, seq, %{at: at, seeking: false})

    receive do
      {:record_scan_page, ^reader, ^seq, {:ok, %{items: [item | _]}}} ->
        {:ok, item.timestamp, reads - 1}

      {:record_scan_page, ^reader, ^seq, {:ok, %{status: :more, at: next}}} when next > at ->
        first_from(reader, monitor, {range_id, next}, deadline, reads - 1)

      {:record_scan_page, ^reader, ^seq, _nothing_there_or_unreadable} ->
        {:none, reads - 1}

      {:DOWN, ^monitor, :process, ^reader, _reason} ->
        :stopped
    after
      max(0, deadline - now()) -> :stopped
    end
  end

  defp now, do: System.monotonic_time(:millisecond)
end
