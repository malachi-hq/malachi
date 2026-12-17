defmodule Malachi.RecordScan.Merge do
  @moduledoc """
  The order in which a search reads a topic's physical ranges and hands their records out. Pure: it holds
  the pages read so far and says which range to read next, and the reader feeds it.

  ## Which ranges, and when

  The search covers a set of physical ranges (the whole topic, one range's history, or the history of the
  range that owns a key). Each is read once, and a range is read only once the ranges it continues are done:

    * forwards, a range is ready when every one of its ancestors in the search is done, so a parent is read
      before its children (meetup transcript, 486 to 497) and the shared history of a split is read once,
      not once per child;
    * backwards, a range is ready when every one of its descendants in the search is done.

  The open ranges are the ones ready and not done. A forward search never finishes an active range: it stays
  open at its end, which is where a later resume or a live tail picks it up. A retired range is done once it
  was read to its sealed end; a backward search is done with a range once it reached its first record.
  When a range is done and others become ready, the merge says so (a seam), naming them.

  ## Interleaving

  The records of the open ranges come out in the order of their timestamps (oldest first forwards, newest
  first backwards), and each range's own order is kept. A record is handed out only when every open range
  either has a page waiting or has caught up with its end, so a range that was not read yet cannot be
  overtaken. The timestamps are the producers', so this order is as good as their clocks; the order within
  a range is the guarantee.

  At most `max_open` ranges (32 by default) are read at a time. When a merge long ago leaves more ready at
  once, the others wait, still in the `next`, and are read as the first ones catch up or finish.

  ## Stopping

  A search that stops (its budget spent, its time up) stops at a `{:need, _}`, before a read, never between a
  read and the records it brought: those would be read again by the next request. And it stops only once it
  made progress: it handed out a record or a seam, or a read moved a range's position (past records the
  filter dropped). A request that only learnt that some ranges caught up with their ends has moved nothing a
  `next` keeps, and the next request would learn the same again; it goes on to the next read instead.

  ## Resuming

  `positions/1` is where each open range stands: up to where everything was handed out or dropped, so a
  record still waiting in a page is read again after a resume, never lost. `resume/4` rebuilds the merge
  from those positions and the topic's current lineage, which may have split or merged since.
  """

  @default_max_open 32

  @typedoc """
  A record as the merge sees it: anything with an offset and a timestamp, a `Malachi.Log.Record` or the
  `Malachi.RecordScan.Item` a reader made of one.
  """
  @type entry :: %{:offset => non_neg_integer(), :timestamp => integer(), optional(atom()) => term()}

  @typedoc "A physical range of the topic, by its sequence number."
  @type seq :: non_neg_integer()

  @typedoc "Where an open range stands, and whether it is still looking for a timestamp seek's start."
  @type position :: %{at: non_neg_integer(), seeking: boolean()}

  @typedoc """
  What the last read of a range said: more to read, caught up with an active range's end, or at the end of
  the range (its sealed end forwards, its first record backwards).
  """
  @type status :: :more | :caught_up | :end

  @typedoc "The ranges of the search and the ancestors each one has among them."
  @type graph :: %{seq() => [seq()]}

  @enforce_keys [:direction, :parents, :children, :starts, :open]
  defstruct [:direction, :parents, :children, :starts, :open, buffers: %{}, status: %{}, max_open: @default_max_open]

  @type t :: %__MODULE__{
          direction: :forward | :backward,
          parents: graph(),
          children: graph(),
          starts: %{seq() => position()},
          open: %{seq() => position()},
          buffers: %{seq() => [entry()]},
          status: %{seq() => status()},
          max_open: pos_integer()
        }

  @typedoc "What to do next."
  @type step ::
          {:record, seq(), entry(), t()}
          | {:seam, seq(), [seq()], t()}
          | {:need, [seq()]}
          | :exhausted

  @doc """
  A search over `graph` that starts from nothing read: forwards at the ranges with no ancestor in the
  search, backwards at the ones with no descendant in it. `starts` is where each range of the graph is read
  from when it opens.
  """
  @spec new(:forward | :backward, graph(), %{seq() => position()}, keyword()) :: t()
  def new(direction, graph, starts, opts \\ []) do
    merge = build(direction, graph, starts, opts)
    first = for {seq, _} <- graph, edges(merge, seq) == [], into: %{}, do: {seq, Map.fetch!(starts, seq)}
    %{merge | open: first}
  end

  @doc """
  The search resumed from `positions` (the open ranges a `next` named), over `graph` as the topic's lineage
  stands now. A range of the graph that the token does not name is still to come when it continues an open
  one (a descendant forwards, an ancestor backwards), and done otherwise. A range the token names that the
  graph no longer has is dropped: nothing of it is left to read.
  """
  @spec resume(:forward | :backward, graph(), %{seq() => position()}, %{seq() => position()}, keyword()) :: t()
  def resume(direction, graph, starts, positions, opts \\ []) do
    merge = build(direction, graph, starts, opts)
    %{merge | open: Map.take(positions, Map.keys(graph))}
  end

  @doc "The ranges the merge has open."
  @spec open(t()) :: [seq()]
  def open(%__MODULE__{open: open}), do: open |> Map.keys() |> Enum.sort()

  @doc "Where each open range stands, for a `next` (`Malachi.RecordScan.Cursor`)."
  @spec positions(t()) :: %{seq() => position()}
  def positions(%__MODULE__{open: open, buffers: buffers, direction: direction}) do
    Map.new(open, fn {seq, position} ->
      case Map.get(buffers, seq, []) do
        [] -> {seq, position}
        [first | _] -> {seq, %{at: waiting_at(direction, first), seeking: false}}
      end
    end)
  end

  @doc """
  The page read from `seq`: its records in reading order (ascending offset forwards, descending backwards),
  already through the key filter and a timestamp seek's start, where the range now stands (`at`, past
  everything the page read, dropped records included), whether it is still looking for its start, and what
  the read said of the range's end. Only an open range whose last page was handed out takes one.
  """
  @spec put_page(t(), seq(), [entry()], position(), status()) :: t()
  def put_page(%__MODULE__{} = merge, seq, records, %{at: _, seeking: _} = position, status)
      when status in [:more, :caught_up, :end] do
    unless Map.has_key?(merge.open, seq) and Map.get(merge.buffers, seq, []) == [],
      do: raise(ArgumentError, "range #{seq} is not open, or still has a page to hand out")

    %{
      merge
      | open: Map.put(merge.open, seq, position),
        buffers: Map.put(merge.buffers, seq, records),
        status: Map.put(merge.status, seq, status)
    }
  end

  @doc """
  Marks `seq`, an open range that caught up with its end, as having more to read: a live tail does this when
  new records are produced on it.
  """
  @spec wake(t(), seq()) :: t()
  def wake(%__MODULE__{} = merge, seq) do
    if Map.get(merge.status, seq) == :caught_up, do: %{merge | status: Map.put(merge.status, seq, :more)}, else: merge
  end

  @doc """
  The next thing the search does:

    * `{:record, seq, record, merge}`, the next record in order, from range `seq`;
    * `{:seam, seq, opened, merge}`, range `seq` is done and the ranges `opened` became ready;
    * `{:need, seqs}`, the ranges to read a page from before anything else can come out;
    * `:exhausted`, nothing is left: every open range caught up with its end, or none is open.
  """
  @spec next(t()) :: step()
  def next(%__MODULE__{} = merge) do
    case Enum.find(open(merge), &done?(merge, &1)) do
      nil -> next_record(merge)
      seq -> finish(merge, seq)
    end
  end

  defp next_record(merge) do
    reading = reading(merge)

    case Enum.filter(reading, &(Map.get(merge.buffers, &1, []) == [])) do
      [] when reading == [] ->
        :exhausted

      [] ->
        {seq, [record | rest]} =
          reading
          |> Enum.map(&{&1, Map.fetch!(merge.buffers, &1)})
          |> pick(merge.direction)

        {:record, seq, record, %{merge | buffers: Map.put(merge.buffers, seq, rest)}}

      empty ->
        {:need, empty}
    end
  end

  # The open ranges read at this moment: the first `max_open` of those with something left to read. A range
  # that caught up holds no page, and does not take a place another could use.
  defp reading(merge) do
    merge
    |> open()
    |> Enum.reject(&(Map.get(merge.status, &1) == :caught_up and Map.get(merge.buffers, &1, []) == []))
    |> Enum.take(merge.max_open)
  end

  defp pick(heads, :forward), do: Enum.min_by(heads, &order/1)
  defp pick(heads, :backward), do: Enum.max_by(heads, &order/1)

  defp order({seq, [record | _]}), do: {record.timestamp, seq, record.offset}

  defp done?(merge, seq), do: Map.get(merge.status, seq) == :end and Map.get(merge.buffers, seq, []) == []

  # A range that is done opens those that continue it and wait for nothing else. They are taken shallowest
  # first, so a range two levels down sees the level between it and `seq` open and keeps waiting. Nothing
  # opens a range by rescanning the graph: a range that is not open and continues no open one is done, and
  # reopening it would read it twice.
  defp finish(merge, seq) do
    candidates = merge |> continuations(seq) |> Enum.sort_by(&{length(edges(merge, &1)), &1})

    merge = %{
      merge
      | open: Map.delete(merge.open, seq),
        buffers: Map.delete(merge.buffers, seq),
        status: Map.delete(merge.status, seq)
    }

    {merge, opened} =
      Enum.reduce(candidates, {merge, []}, fn candidate, {merge, opened} ->
        if Enum.all?(edges(merge, candidate), &finished?(merge, &1)),
          do:
            {%{merge | open: Map.put(merge.open, candidate, Map.fetch!(merge.starts, candidate))}, [candidate | opened]},
          else: {merge, opened}
      end)

    {:seam, seq, Enum.sort(opened), merge}
  end

  # A range is done when it is not open and continues no open one: forwards when no open range is among its
  # ancestors, backwards when none is among its descendants. A range's ancestors are all of them, not only its
  # parents (`Malachi.Metadata`), so an open range anywhere up its lineage is among them.
  defp finished?(merge, seq),
    do: not Map.has_key?(merge.open, seq) and not Enum.any?(edges(merge, seq), &Map.has_key?(merge.open, &1))

  # The ranges that continue `seq`: its descendants forwards, its ancestors backwards.
  defp continuations(%__MODULE__{direction: :forward, children: children}, seq), do: Map.get(children, seq, [])
  defp continuations(%__MODULE__{direction: :backward, parents: parents}, seq), do: Map.get(parents, seq, [])

  # The ranges `seq` waits for: its ancestors forwards, its descendants backwards.
  defp edges(%__MODULE__{direction: :forward, parents: parents}, seq), do: Map.get(parents, seq, [])
  defp edges(%__MODULE__{direction: :backward, children: children}, seq), do: Map.get(children, seq, [])

  defp build(direction, graph, starts, opts) do
    parents = Map.new(graph, fn {seq, ancestors} -> {seq, Enum.filter(ancestors, &Map.has_key?(graph, &1))} end)

    children =
      Enum.reduce(parents, Map.new(graph, fn {seq, _} -> {seq, []} end), fn {seq, ancestors}, acc ->
        Enum.reduce(ancestors, acc, fn ancestor, acc -> Map.update!(acc, ancestor, &[seq | &1]) end)
      end)

    %__MODULE__{
      direction: direction,
      parents: parents,
      children: children,
      starts: starts,
      open: %{},
      max_open: Keyword.get(opts, :max_open, @default_max_open)
    }
  end

  defp waiting_at(:forward, record), do: record.offset
  defp waiting_at(:backward, record), do: record.offset + 1
end
