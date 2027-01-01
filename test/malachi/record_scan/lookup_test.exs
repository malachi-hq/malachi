defmodule Malachi.RecordScan.LookupTest do
  # The read of one record with a reader of the test's own: every answer is one the test chose. The routes
  # are tested through the console endpoint in `Malachi.Console.ApiRecordsTest`.
  use ExUnit.Case, async: true

  alias Malachi.Broker.Skip
  alias Malachi.RecordScan.Events
  alias Malachi.RecordScan.Item
  alias Malachi.RecordScan.Lookup

  # Answers each read with the replies the test's script gives, as pages of its own; `:die` ends it instead.
  defmodule FakeReader do
    use GenServer

    def start(opts, script, test), do: GenServer.start(__MODULE__, {opts, script, test})

    @impl true
    def init({opts, script, test}) do
      send(test, {:started, self(), opts})
      {:ok, %{owner: opts[:owner], script: script}}
    end

    @impl true
    def handle_cast({:read, seq, position}, state) do
      case state.script.(position) do
        :die ->
          {:stop, :killed, state}

        replies ->
          for reply <- replies, do: send(state.owner, {:record_scan_page, self(), seq, reply})
          {:noreply, state}
      end
    end

    def handle_cast(:close, state), do: {:stop, :normal, state}
  end

  @range %{id: {"t", 2}, parents: [], state: :active}

  defp args, do: %{topic: "t", cursor: "", ranges: [@range], segments: %{}, username: "u"}

  defp lookup(script) do
    test = self()
    start = fn _node, opts -> FakeReader.start(opts, script, test) end
    {:ok, lookup} = Lookup.start(args(), @range, 1_000, start_reader: start)
    lookup
  end

  defp read(script, offset), do: script |> lookup() |> Lookup.read(offset, timeout_ms: 200)

  defp page(items, skips \\ []), do: {:ok, %{items: items, skips: skips, at: 0, seeking: false, status: :more}}

  defp item(offset), do: %Item{offset: offset, timestamp: 0, key: nil, headers: [], value: "v", value_size: 1}

  defp skip(from, offsets, cause),
    do: %Skip{
      range_id: {"t", 2},
      source_range_id: {"t", 2},
      from: from,
      offsets: offsets,
      origin: from,
      source: from,
      cause: cause
    }

  test "a cursor resolves to its range and offset, and anything else is invalid" do
    cursor = Events.cursor(@range, 9)
    assert Lookup.resolve("t", cursor, [@range]) == {:ok, @range, 9}
    assert Lookup.resolve("other", cursor, [@range]) == {:error, :invalid_cursor}
    assert Lookup.resolve("t", cursor, []) == {:error, :invalid_cursor}
    assert Lookup.resolve("t", "***", [@range]) == {:error, :invalid_cursor}
  end

  test "the reader reads one record a page, in a record slot, on this node for a range without segments" do
    lookup(fn _ -> [] end)
    assert_received {:started, _reader, opts}
    assert opts[:kind] == :record
    assert opts[:page_records] == 1
    assert opts[:max_inline_bytes] == 1_000
    assert opts[:owner] == self()
  end

  test "a reader that cannot start is the answer" do
    assert Lookup.start(args(), @range, 1_000, start_reader: fn _, _ -> {:error, :busy} end) == {:error, :busy}
  end

  test "only the record at the very offset is the answer" do
    assert {:ok, %Item{offset: 5}} = read(fn %{at: 5, seeking: false} -> [page([item(5)])] end, 5)
    # the next record, past an offset no record holds, is not the one asked for
    assert read(fn _ -> [page([item(6)])] end, 5) == {:error, :not_found}
    assert read(fn _ -> [page([])] end, 5) == {:error, :not_found}
  end

  test "a record a skip covers is gone, with the skip's cause" do
    assert read(fn _ -> [page([item(8)], [skip(0, 8, :purged)])] end, 5) == {:error, {:gone, :purged}}
    assert read(fn _ -> [page([], [skip(3, :unknown, :expired)])] end, 5) == {:error, {:gone, :expired}}
    # a skip that ends before the offset says nothing of it
    assert read(fn _ -> [page([item(6)], [skip(0, 5, :purged)])] end, 5) == {:error, :not_found}
  end

  test "a record still stored past its TTL is gone, and one expired further on says nothing of the offset" do
    expired = fn at -> fn _ -> [{:ok, Map.put(elem(page([]), 1), :expired, at)}] end end
    assert read(expired.(5), 5) == {:error, {:gone, :ttl}}
    assert read(expired.(6), 5) == {:error, :not_found}
    assert read(expired.(nil), 5) == {:error, :not_found}
  end

  test "a reader that dies, does not answer, or names a copy that did not answer is node_unavailable" do
    assert read(fn _ -> :die end, 5) == {:error, :node_unavailable}
    assert read(fn _ -> [] end, 5) == {:error, :node_unavailable}

    for reason <- [:timeout, :unreachable, :copy_busy] do
      assert read(fn _ -> [{:error, reason}] end, 5) == {:error, :node_unavailable}
    end

    assert read(fn _ -> [{:error, :sealed_segment_unreadable}] end, 5) == {:error, :read_failed}
  end

  test "the reader ends with the read, and nothing it sent is left behind" do
    assert {:ok, _item} = read(fn _ -> [page([item(5)])] end, 5)
    assert_received {:started, reader, _opts}
    # the reader is told to end without waiting: it is gone once its monitor says so
    monitor = Process.monitor(reader)
    assert_receive {:DOWN, ^monitor, :process, ^reader, _reason}
    refute_received {:record_scan_page, _, _, _}
    refute_received {:DOWN, _, _, _, _}
  end

  test "a reader closed without reading is ended" do
    lookup = lookup(fn _ -> [] end)
    assert Lookup.close(lookup) == :ok
    assert_received {:started, reader, _opts}
    ref = Process.monitor(reader)
    assert_receive {:DOWN, ^ref, :process, ^reader, _reason}
  end
end
