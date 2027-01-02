defmodule Malachi.BrokerTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.Broker
  alias Malachi.Broker.ReadView
  alias Malachi.Broker.Skip
  alias Malachi.Cluster.DSRSM
  alias Malachi.Cluster.HashRing
  alias Malachi.Cluster.Placement
  alias Malachi.Cluster.ReplicaIdentity
  alias Malachi.Cluster.SegmentRoll
  alias Malachi.Cluster.ServingRole
  alias Malachi.Keyspace
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Position
  alias Malachi.Test.FakeSegmentStore

  setup do
    {:ok, store} = FakeSegmentStore.start_link()
    %{store: store}
  end

  defp record(value, key), do: Record.new(value, key: key)

  defp replicate_fun(store),
    do: fn ref, seg, rs, base, recs, _format -> FakeSegmentStore.replicate(store, ref, seg, rs, base, recs) end

  defp read_fun(store), do: fn ref, seg, offset, max -> FakeSegmentStore.read(store, ref, seg, offset, max) end

  defp open_broker(opts \\ []), do: elem(Broker.open(Keyword.put_new(opts, :brokers, [:primary])), 1)

  defp broker_with_topic(name \\ "events", bits \\ 4, opts \\ []) do
    {broker, {:ok, root_id}} = Broker.create_topic(open_broker(opts), name, bits)
    {broker, root_id}
  end

  # Produce the way `Malachi.BrokerServer` does: route and replicate, then settle whatever rolls the
  # batch requested. The broker only ASKS for a roll; fencing the store and recording what it answered
  # is the caller's half, so a test that stops at `produce_only/4` sees a segment that is still active.
  defp produce(broker, store, topic, records) do
    case produce_only(broker, store, topic, records) do
      {broker, {:ok, _placements} = reply} -> {settle(broker, store), reply}
      {broker, error} -> {broker, error}
    end
  end

  defp produce_only(broker, store, topic, records),
    do: Broker.produce(broker, topic, records, replicate_fun(store))

  # Fences every owed roll through the fake store and records what it answered, which is exactly what
  # `Malachi.BrokerServer.send_roll_fences/1` and its fence's answer do with the real replication server.
  defp settle(broker, store) do
    Enum.reduce(Broker.due_rolls(broker), broker, fn roll, acc -> fence_and_record(acc, store, roll) end)
  end

  # Fences a range's active segment on demand (the split/merge path), or does nothing when the range
  # has no open segment.
  defp seal_active(broker, store, range_id) do
    case Broker.active_roll(broker, range_id) do
      :none -> broker
      roll -> fence_and_record(broker, store, roll)
    end
  end

  defp fence_and_record(broker, store, roll) do
    {:ok, end_offset, bytes} = FakeSegmentStore.seal(store, roll.primary, roll.segment_id, roll.start_offset)
    {broker, :ok} = Broker.record_seal(broker, roll, end_offset, bytes, 1_000)
    broker
  end

  defp read_all(broker, store, range_id), do: read_all(broker, store, range_id, 0, [])

  defp read_all(broker, store, range_id, offset, accumulated) do
    case Broker.read(broker, range_id, offset, 100, read_fun(store)) do
      :eof -> accumulated |> Enum.reverse() |> List.flatten()
      {:ok, records} -> read_all(broker, store, range_id, offset + length(records), [records | accumulated])
    end
  end

  # Pages `read_consume` from `cursor` until it pauses (an empty page = caught up), returning the
  # accumulated records and the paused cursor (which can be passed back later to tail new records).
  defp consume(broker, store, range_id, cursor), do: consume(broker, store, range_id, cursor, [])

  defp consume(broker, store, range_id, cursor, accumulated) do
    case Broker.read_consume(broker, range_id, cursor, 100, read_fun(store)) do
      {:ok, [], next, _skips} -> {accumulated |> Enum.reverse() |> List.flatten(), next}
      {:ok, records, next, _skips} -> consume(broker, store, range_id, next, [records | accumulated])
    end
  end

  defp segments(broker, range_id) do
    broker |> Broker.metadata() |> Metadata.segments_of_range(range_id) |> Enum.sort_by(& &1.start_offset)
  end

  # A range whose seq 0 is sealed at length 3 (v0..v2) with an active seq 1 at offset 3 (v3, v4), and
  # whose seq 0 STORE holds three more records (s3..s5) at offsets 3..5, above the sealed length. That
  # is the log an UNFENCED replica leaves behind: the fence never reached it, so its copy grew past the
  # offset where seq 1 was opened, and offsets 3..5 now exist in two segments. The surplus is appended
  # straight to the store, bypassing both the broker and the fence, because that is precisely the copy
  # it stands for; the metadata still says length 3.
  defp sealed_with_surplus(store) do
    one_record = Record.encoded_size(record("v0", "k0"))
    {broker, root_id} = broker_with_topic("events", 4, segment_max_bytes: 3 * one_record)

    {broker, {:ok, _placements}} = produce(broker, store, "events", for(i <- 0..2, do: record("v#{i}", "k#{i}")))
    {broker, {:ok, _placements}} = produce(broker, store, "events", for(i <- 3..4, do: record("v#{i}", "k#{i}")))

    [sealed, active] = segments(broker, root_id)
    assert %{id: {^root_id, 0}, state: :sealed, start_offset: 0, length: 3} = sealed
    assert %{id: {^root_id, 1}, state: :active, start_offset: 3, length: nil} = active

    # `force_replicate`, not `replicate`: the fence refuses seq 0 now, so the only way a store can carry
    # a surplus is a replica the fence never reached. That is the copy this fixture stands for.
    surplus = for i <- 3..5, do: record("s#{i}", "k#{i}")
    assert {:ok, 5} = FakeSegmentStore.force_replicate(store, :primary, sealed.id, 0, surplus)

    # The store really does hold the surplus at the offsets seq 1 owns; without this the tests below
    # could pass against a fixture that never reproduced the overlap.
    assert {:ok, held} = FakeSegmentStore.read(store, :primary, sealed.id, 3, 100)
    assert Enum.map(held, &{&1.offset, &1.value}) == [{3, "s3"}, {4, "s4"}, {5, "s5"}]

    {broker, root_id, sealed, active}
  end

  # A range whose single segment was ADOPTED partway through its life and then sealed: three records
  # go in, the frontend's segment cache is dropped (%{broker | segments: %{}}, the shape a restart or
  # a second frontend leaves: the segment lives in the shared metadata, this frontend has never seen
  # it), and five more records take it over the byte threshold. The seal therefore happens on a
  # segment this frontend adopted, holding eight records of which it produced only five.
  defp sealed_after_adoption(store) do
    one_record = Record.encoded_size(record("v0", "k0"))
    {broker, root_id} = broker_with_topic("events", 4, segment_max_bytes: 5 * one_record)

    {broker, {:ok, _placements}} = produce(broker, store, "events", for(i <- 0..2, do: record("v#{i}", "k#{i}")))
    assert [%{id: {^root_id, 0}, state: :active, start_offset: 0}] = segments(broker, root_id)

    broker = %{broker | segments: %{}}
    {broker, {:ok, _placements}} = produce(broker, store, "events", for(i <- 3..7, do: record("v#{i}", "k#{i}")))

    [sealed] = segments(broker, root_id)
    {broker, root_id, sealed}
  end

  # A range of four one-record segments at offsets 0..3 whose MIDDLE one has been deleted, leaving
  # starts [0, 2, 3] with a hole at 1. That is a state registration cannot produce (segments must tile
  # the offsets) but that appears afterwards: retention expires by `sealed_at`, so clocks that disagree
  # across nodes can drop a middle segment while its neighbours survive, and `delete_segment/2` is
  # exposed to operators. Shared by the read, consume and history tests rather than rebuilt in each,
  # so a change to how segments roll is edited once.
  # A topic whose root holds one single-copy segment of `produced` records, sealed at `length` offsets with
  # `lost` declared lost, as the heal pass seals a copy whose tail rotted.
  defp sealed_with_lost(store, length, lost, produced \\ nil) do
    {broker, root_id} = broker_with_topic()
    produced = produced || length

    broker =
      produce_durable(broker, store, "events", for(i <- 0..(produced - 1), do: record("v#{i}", "k#{i}")))

    {broker, :ok} = Broker.apply_heal_reply(broker, [{:seal_segment, {root_id, 0}, length, 1, 1, 9, lost}])
    {broker, root_id}
  end

  # What a copy whose seal declared `lost` serves: a read stops where a lost stretch starts, and one that starts
  # inside it starts past it.
  defp holed_read_fun(store, lost) do
    lost? = fn offset -> Enum.any?(lost, fn {from, count, _bound} -> offset >= from and offset < from + count end) end

    fn ref, segment, offset, max ->
      case FakeSegmentStore.read(store, ref, segment, offset, max) do
        {:ok, records} ->
          {:ok, records |> Enum.drop_while(&lost?.(&1.offset)) |> Enum.take_while(&(not lost?.(&1.offset)))}

        other ->
          other
      end
    end
  end

  defp range_with_hole(store) do
    # Measured from the record shape produced here, so each record fills a segment and rolls the next:
    # a threshold taken from a larger record would quietly never be crossed.
    one_record = Record.encoded_size(record("v0", "k0"))
    {broker, root_id} = broker_with_topic("events", 4, segment_max_bytes: one_record)

    broker =
      Enum.reduce(0..3, broker, fn index, broker ->
        {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v#{index}", "k#{index}")])
        broker
      end)

    [_s0, s1 | _] = segments(broker, root_id)
    {broker, :ok} = Broker.delete_segment(broker, s1.id)
    assert Enum.map(segments(broker, root_id), & &1.start_offset) == [0, 2, 3]

    {broker, root_id}
  end

  describe "read_source/5 and read_source_before/5 (one physical range, for a record search)" do
    defp source(broker, range_id, offset, max, read_fun),
      do: Broker.read_source(ReadView.new(broker, [range_id]), range_id, offset, max, read_fun)

    defp source_before(broker, range_id, before, max, read_fun),
      do: Broker.read_source_before(ReadView.new(broker, [range_id]), range_id, before, max, read_fun)

    defp offsets(%{records: records}), do: Enum.map(records, & &1.offset)

    # A range of segments two records long: [0, 2), [2, 4) and so on, the last one active.
    defp small_segments(store, count) do
      one_record = Record.encoded_size(record("v0", "k0"))
      {broker, root_id} = broker_with_topic("events", 4, segment_max_bytes: 2 * one_record)
      # One record at a time: a batch lands in one segment whatever its size, and a roll comes after it.
      broker =
        Enum.reduce(0..(count - 1), broker, fn index, broker ->
          {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v#{index}", "k#{index}")])
          broker
        end)

      {broker, root_id}
    end

    test "reads an active range forwards page by page, within one segment, and is caught up at its end", %{store: store} do
      {broker, root_id} = small_segments(store, 5)

      assert {:ok, %{next: 2, status: :more, skips: []} = first} = source(broker, root_id, 0, 10, read_fun(store))
      assert offsets(first) == [0, 1]
      assert {:ok, %{next: 3, status: :more} = page} = source(broker, root_id, 2, 1, read_fun(store))
      assert offsets(page) == [2]
      assert {:ok, %{next: 5, status: :caught_up} = last} = source(broker, root_id, 4, 10, read_fun(store))
      assert offsets(last) == [4]
      assert {:ok, %{records: [], next: 5, status: :caught_up}} = source(broker, root_id, 5, 10, read_fun(store))
    end

    test "a retired range ends at its sealed end, with or without records", %{store: store} do
      {broker, root_id} = small_segments(store, 3)
      broker = seal_active(broker, store, root_id)
      {broker, {:ok, _left, _right}} = Broker.split_range(broker, root_id)

      assert {:ok, %{next: 3, status: :end} = page} = source(broker, root_id, 2, 10, read_fun(store))
      assert offsets(page) == [2]
      assert {:ok, %{records: [], next: 3, status: :end}} = source(broker, root_id, 3, 10, read_fun(store))
    end

    test "a scan view ends a retired range where it was sealed, though this frontend's end for it lags",
         %{store: store} do
      {broker, root_id} = small_segments(store, 3)
      broker = seal_active(broker, store, root_id)
      {broker, {:ok, _left, _right}} = Broker.split_range(broker, root_id)
      # a node that learned of the split from a reconcile, before its probe pass moved its end
      broker = %{broker | offsets: Map.put(broker.offsets, root_id, 1)}

      {:ok, view} = Broker.scan_view(broker, "events")
      assert ReadView.fetch_end(view, root_id) == {:ok, 3}

      assert {:ok, %{next: 2, status: :more, skips: []} = page} =
               Broker.read_source(view, root_id, 1, 10, read_fun(store))

      assert offsets(page) == [1]

      assert {:ok, %{next: 3, status: :end, skips: []} = page} =
               Broker.read_source(view, root_id, 2, 10, read_fun(store))

      assert offsets(page) == [2]
    end

    test "a scan view ends a retired range where it was sealed, though this frontend has no end for it",
         %{store: store} do
      {broker, root_id} = small_segments(store, 3)
      broker = seal_active(broker, store, root_id)
      {broker, {:ok, _left, _right}} = Broker.split_range(broker, root_id)
      # a node that has not probed the parent at all yet
      broker = %{broker | offsets: Map.delete(broker.offsets, root_id)}

      {:ok, view} = Broker.scan_view(broker, "events")
      assert ReadView.fetch_end(view, root_id) == {:ok, 3}
    end

    test "steps over a missing segment and a purge, and reports each as a skip", %{store: store} do
      {broker, root_id} = range_with_hole(store)

      assert {:ok, %{next: 3, skips: [skip]} = page} = source(broker, root_id, 1, 10, read_fun(store))
      assert offsets(page) == [2]

      assert %Skip{range_id: ^root_id, source_range_id: ^root_id, from: 1, offsets: 1, cause: :expired, source: :self} =
               skip

      {broker, {:ok, _moved}} = Broker.set_range_starts(broker, "events", %{root_id => 3})
      assert {:ok, %{next: 4, skips: [purged]} = page} = source(broker, root_id, 0, 10, read_fun(store))
      assert offsets(page) == [3]
      assert %Skip{from: 0, offsets: 3, cause: :purged} = purged
    end

    test "a zero-length seal met after a hole moves the range past the hole without reading", %{store: store} do
      {broker, root_id} = range_with_hole(store)
      view = ReadView.new(broker, [root_id])

      # A seal that closed a segment nothing was written to, registered at the start of the next one: what
      # a split or a failover can leave. Listed first, so stepping over the hole lands on it.
      [s0, s2 | rest] = ReadView.segments(view, root_id)
      empty_seal = %{s2 | id: {root_id, 99}, length: 0}
      view = %{view | segments: Map.put(view.segments, root_id, [s0, empty_seal, s2 | rest])}

      assert {:ok, %{records: [], next: 2, status: :more, skips: [%Skip{from: 1, offsets: 1, cause: :expired}]}} =
               Broker.read_source(view, root_id, 1, 10, read_fun(store))

      assert {:ok, %{next: 3} = page} = Broker.read_source(view, root_id, 2, 10, read_fun(store))
      assert offsets(page) == [2]
    end

    test "a retired range whose segments are all gone ends at once, owing the rest as a skip", %{store: store} do
      {broker, root_id} = small_segments(store, 3)
      broker = seal_active(broker, store, root_id)
      {broker, {:ok, _left, _right}} = Broker.split_range(broker, root_id)
      broker = Enum.reduce(segments(broker, root_id), broker, &elem(Broker.delete_segment(&2, &1.id), 0))

      assert {:ok, %{records: [], next: 3, status: :end, skips: [%Skip{from: 1, offsets: 2, cause: :expired}]}} =
               source(broker, root_id, 1, 10, read_fun(store))
    end

    test "an empty page from a sealed copy fails the read; the active head answering nothing is caught up", %{
      store: store
    } do
      {broker, root_id} = small_segments(store, 3)
      empty = fn _ref, _segment, _offset, _max -> {:ok, []} end
      nothing = fn _ref, _segment, _offset, _max -> :eof end
      failing = fn _ref, _segment, _offset, _max -> {:error, :disk} end

      assert {:error, :sealed_segment_unreadable} = source(broker, root_id, 0, 10, empty)
      assert {:error, :disk} = source(broker, root_id, 0, 10, failing)
      assert {:ok, %{records: [], next: 2, status: :caught_up}} = source(broker, root_id, 2, 10, nothing)
    end

    test "refuses a range the view does not hold, and one whose end is not known yet", %{store: store} do
      {broker, root_id} = small_segments(store, 1)
      view = ReadView.new(broker, [root_id])

      assert {:error, :no_such_range} = Broker.read_source(view, {"events", 99}, 0, 1, read_fun(store))
      assert {:error, :no_such_range} = Broker.read_source_before(view, {"events", 99}, 1, 1, read_fun(store))

      pending = %{view | unrecovered: MapSet.new([root_id])}
      assert {:error, :metadata_unavailable} = Broker.read_source(pending, root_id, 0, 1, read_fun(store))
      assert {:error, :metadata_unavailable} = Broker.read_source_before(pending, root_id, 1, 1, read_fun(store))
    end

    test "reads backwards newest first, one segment at a time, to the first offset served", %{store: store} do
      {broker, root_id} = small_segments(store, 5)

      assert {:ok, %{next: 4, status: :more} = page} = source_before(broker, root_id, 5, 10, read_fun(store))
      assert offsets(page) == [4]
      assert {:ok, %{next: 2, status: :more} = page} = source_before(broker, root_id, 4, 10, read_fun(store))
      assert offsets(page) == [3, 2]
      assert {:ok, %{next: 1, status: :more} = page} = source_before(broker, root_id, 2, 1, read_fun(store))
      assert offsets(page) == [1]
      assert {:ok, %{next: 0, status: :end} = page} = source_before(broker, root_id, 1, 10, read_fun(store))
      assert offsets(page) == [0]
      assert {:ok, %{records: [], next: 0, status: :end}} = source_before(broker, root_id, 0, 10, read_fun(store))
      assert {:ok, %{next: 4} = page} = source_before(broker, root_id, 99, 10, read_fun(store))
      assert offsets(page) == [4]
    end

    test "backwards, a copy that answers only up to its log file's end is read again until the page is whole",
         %{store: store} do
      {broker, root_id} = broker_with_topic("events")
      records = for i <- 0..9, do: record("v#{i}", "k#{i}")
      {broker, {:ok, _placements}} = produce(broker, store, "events", records)

      # A copy's log rolls its file at offset 6: one read stops there, as a file of the store does.
      boundary = fn ref, seg, offset, max ->
        max = if offset < 6, do: min(max, 6 - offset), else: max
        FakeSegmentStore.read(store, ref, seg, offset, max)
      end

      assert {:ok, %{next: 2, status: :more} = page} = source_before(broker, root_id, 10, 8, boundary)
      assert offsets(page) == [9, 8, 7, 6, 5, 4, 3, 2]
    end

    test "backwards, a missing segment is stepped over as a skip and a purge is where the range ends", %{store: store} do
      {broker, root_id} = range_with_hole(store)

      assert {:ok, %{records: [], next: 1, status: :more, skips: [%Skip{from: 1, offsets: 1, cause: :expired}]}} =
               source_before(broker, root_id, 2, 10, read_fun(store))

      assert {:ok, %{next: 0, status: :end} = page} = source_before(broker, root_id, 1, 10, read_fun(store))
      assert offsets(page) == [0]

      {broker, {:ok, _moved}} = Broker.set_range_starts(broker, "events", %{root_id => 3})

      assert {:ok, %{records: [], next: 3, status: :end, skips: []}} =
               source_before(broker, root_id, 3, 10, read_fun(store))
    end

    test "forwards, a stretch declared lost is a page of its own with a lost skip, and the next page reads past it",
         %{store: store} do
      lost = [{2, 2, :exact}]
      {broker, root_id} = sealed_with_lost(store, 6, lost)
      reader = holed_read_fun(store, lost)

      assert {:ok, %{next: 2, status: :more, skips: []} = page} = source(broker, root_id, 0, 10, reader)
      assert offsets(page) == [0, 1]

      assert {:ok, %{records: [], next: 4, status: :more, skips: [skip]}} = source(broker, root_id, 2, 10, reader)

      assert %Skip{range_id: ^root_id, source_range_id: ^root_id, from: 2, offsets: 2, cause: :lost, source: :self} =
               skip

      assert Skip.span(skip) == :exact

      assert {:ok, %{records: [], next: 4, skips: [%Skip{from: 3, offsets: 1, cause: :lost}]}} =
               source(broker, root_id, 3, 10, reader)

      assert {:ok, %{next: 6, skips: []} = page} = source(broker, root_id, 4, 10, reader)
      assert offsets(page) == [4, 5]
    end

    test "forwards, a lost stretch counted as a ceiling is reported as one", %{store: store} do
      lost = [{4, 10, :upper_bound}]
      {broker, root_id} = sealed_with_lost(store, 14, lost, 4)

      assert {:ok, %{records: [], next: 14, skips: [skip]}} =
               source(broker, root_id, 4, 10, holed_read_fun(store, lost))

      assert %Skip{from: 4, offsets: 10, cause: :lost, bound: :upper_bound} = skip
      assert Skip.span(skip) == :upper_bound
    end

    test "backwards, a page stops above a stretch declared lost, and the next one steps over it as lost",
         %{store: store} do
      lost = [{2, 2, :exact}]
      {broker, root_id} = sealed_with_lost(store, 6, lost)
      reader = holed_read_fun(store, lost)

      assert {:ok, %{next: 4, status: :more, skips: []} = page} = source_before(broker, root_id, 6, 10, reader)
      assert offsets(page) == [5, 4]

      assert {:ok, %{records: [], next: 2, status: :more, skips: [skip]}} =
               source_before(broker, root_id, 4, 10, reader)

      assert %Skip{range_id: ^root_id, from: 2, offsets: 2, cause: :lost, bound: :exact, source: :self} = skip

      assert {:ok, %{next: 0, status: :end, skips: []} = page} = source_before(broker, root_id, 2, 10, reader)
      assert offsets(page) == [1, 0]
    end

    test "backwards, a lost stretch at the end of a seal is a ceiling, and one a purge reached into ends the range",
         %{store: store} do
      lost = [{4, 10, :upper_bound}]
      {broker, root_id} = sealed_with_lost(store, 14, lost, 4)
      reader = holed_read_fun(store, lost)

      assert {:ok, %{records: [], next: 4, status: :more, skips: [skip]}} =
               source_before(broker, root_id, 14, 10, reader)

      assert %Skip{from: 4, offsets: 10, cause: :lost, bound: :upper_bound} = skip

      assert {:ok, %{next: 0, status: :end} = page} = source_before(broker, root_id, 4, 10, reader)
      assert offsets(page) == [3, 2, 1, 0]

      purged = purge(broker, "events", %{root_id => 6})

      assert {:ok, %{records: [], next: 6, status: :end, skips: [%Skip{from: 6, offsets: 8, cause: :lost}]}} =
               source_before(purged, root_id, 14, 10, reader)
    end

    test "backwards, an empty page from a sealed copy fails, and an error is passed on", %{store: store} do
      {broker, root_id} = small_segments(store, 3)
      empty = fn _ref, _segment, _offset, _max -> {:ok, []} end
      failing = fn _ref, _segment, _offset, _max -> {:error, :disk} end
      nothing = fn _ref, _segment, _offset, _max -> :eof end

      assert {:error, :sealed_segment_unreadable} = source_before(broker, root_id, 2, 10, empty)
      assert {:error, :disk} = source_before(broker, root_id, 2, 10, failing)
      assert {:ok, %{records: [], next: 2, status: :more}} = source_before(broker, root_id, 3, 10, nothing)
      assert {:ok, %{records: [], next: 2, status: :more}} = source_before(broker, root_id, 3, 10, empty)
    end
  end

  describe "create_topic / produce / read" do
    test "produces records and reads them back from the owning range", %{store: store} do
      {broker, root_id} = broker_with_topic()

      records = for index <- 0..9, do: record("v#{index}", "k#{index}")
      {broker, {:ok, placements}} = produce(broker, store, "events", records)

      # single range, so all records land in the root range with contiguous offsets
      assert placements == %{root_id => {0, 9}}
      assert broker |> read_all(store, root_id) |> Enum.map(& &1.value) == Enum.map(records, & &1.value)
    end

    test "an empty produce is a no-op", %{store: store} do
      {broker, _root_id} = broker_with_topic()
      assert {_broker, {:ok, placements}} = produce(broker, store, "events", [])
      assert placements == %{}
    end

    test "producing to an unknown topic fails", %{store: store} do
      assert {_broker, {:error, :no_such_topic}} = produce(open_broker(), store, "nope", [record("a", "k")])
    end

    test "reading a range with nothing produced is eof", %{store: store} do
      {broker, root_id} = broker_with_topic()
      assert Broker.read(broker, root_id, 0, 10, read_fun(store)) == :eof
    end
  end

  describe "produce_primaries/3 (where a producer stream's append would be planned)" do
    test "a range with no segment has it opened, and its primary named, with nothing reserved" do
      {broker, root} = broker_with_topic()
      records = [record("a", "k"), record("b", "k")]

      assert {broker, {:ok, %{^root => :primary}}} = Broker.produce_primaries(broker, "events", records)
      assert {:ok, {^root, 0}, :primary} = broker |> Broker.stream_segment(root) |> elem(1)

      # the plan goes into that segment, from the range's first offset: no offset was taken
      assert {_broker, {:ok, %{^root => {0, 1}}, [%{segment_id: {^root, 0}, primary: :primary}]}} =
               Broker.produce_plan(broker, "events", records)
    end

    test "a range with an active segment names that segment's primary and opens nothing", %{store: store} do
      {broker, root} = broker_with_topic("events", 4, brokers: [:a, :b])
      {broker, {:ok, _}} = produce_only(broker, store, "events", [record("a", "k")])
      [%{replica_set: [primary | _]}] = segments(broker, root)

      assert {after_check, {:ok, %{^root => ^primary}}} =
               Broker.produce_primaries(broker, "events", [record("b", "k")])

      assert segments(after_check, root) == segments(broker, root)
      assert {_broker, {:ok, %{^root => {1, 1}}}} = produce_only(after_check, store, "events", [record("b", "k")])
    end

    test "records of a retired range are named by the children their keys route to" do
      {broker, root} = broker_with_topic()
      {broker, {:ok, left, right}} = Broker.split_range(broker, root)
      records = for index <- 0..29, do: record("v#{index}", "k#{index}")

      assert {_broker, {:ok, primaries}} = Broker.produce_primaries(broker, "events", records)
      assert primaries == %{left => :primary, right => :primary}
    end

    test "no records name no range, and open nothing" do
      {broker, root} = broker_with_topic()

      assert {broker, {:ok, primaries}} = Broker.produce_primaries(broker, "events", [])
      assert primaries == %{}
      assert segments(broker, root) == []
    end

    test "fails as the plan does: a topic that does not exist, a segment that cannot be placed" do
      assert {_broker, {:error, :no_such_topic}} = Broker.produce_primaries(open_broker(), "nope", [record("a", "k")])

      {broker, root} =
        broker_with_topic("events", 4,
          brokers: [:a1, :b1],
          replication_factor: 2,
          spread_by: "rack",
          broker_attributes: %{a1: %{"rack" => "a"}, b1: %{"rack" => "a"}},
          min_domains: 2,
          placement_policy: :hard
        )

      assert {broker, {:error, {:insufficient_domains, 1, 2}}} =
               Broker.produce_primaries(broker, "events", [record("a", "k")])

      assert segments(broker, root) == []
    end
  end

  describe "the replica floor of a new active segment" do
    # A cluster of `configured` brokers whose membership view is now `view`, as `Malachi.BrokerServer`
    # leaves it after a refresh.
    defp viewing(configured, view, replication_factor) do
      {broker, root} = broker_with_topic("events", 4, brokers: configured, replication_factor: replication_factor)
      {Broker.set_brokers(broker, view), root}
    end

    defp open_on(broker), do: Broker.produce_primaries(broker, "events", [record("a", "k")])

    defp refused_so_far, do: Malachi.Metrics.get_system_metrics().segments.refused_insufficient_replicas

    test "a view of one broker out of three is refused, opening nothing and spending no seq" do
      {broker, root} = viewing([:b1, :b2, :b3], [:b1], 3)
      before = refused_so_far()

      assert {broker, {:error, :insufficient_replicas}} = open_on(broker)
      assert segments(broker, root) == []
      assert refused_so_far() >= before + 1

      # once the view is back, the same range opens its first segment, seq 0
      assert {broker, {:ok, _primaries}} = broker |> Broker.set_brokers([:b1, :b2, :b3]) |> open_on()
      assert [%{id: {^root, 0}, replica_set: replicas}] = segments(broker, root)
      assert Enum.sort(replicas) == [:b1, :b2, :b3]
    end

    test "with one broker of three out, a segment still opens on the two left" do
      {broker, root} = viewing([:b1, :b2, :b3], [:b1, :b3], 3)

      assert {broker, {:ok, _primaries}} = open_on(broker)
      assert [%{replica_set: replicas}] = segments(broker, root)
      assert Enum.sort(replicas) == [:b1, :b3]
    end

    test "a stale view that still names a stopped broker passes the floor: the floor counts the view" do
      {broker, root} = viewing([:b1, :b2, :b3], [:b1, :gone], 3)

      assert {broker, {:ok, _primaries}} = open_on(broker)
      assert [%{replica_set: replicas}] = segments(broker, root)
      assert Enum.sort(replicas) == [:b1, :gone]
    end

    test "the floor is measured against the configured brokers: a single node with a factor of 3 opens" do
      {broker, root} = viewing([:b1], [:b1], 3)

      assert Broker.replica_floor(broker) == nil
      assert {broker, {:ok, _primaries}} = open_on(broker)
      assert [%{replica_set: [:b1]}] = segments(broker, root)
    end

    test "below an effective factor of 3 a smaller set stays allowed, as it was" do
      for {configured, factor} <- [{[:b1, :b2], 3}, {[:b1, :b2, :b3], 2}] do
        {broker, root} = viewing(configured, [:b1], factor)

        assert Broker.replica_floor(broker) == nil
        refute Broker.below_replica_floor?(broker, [:b1])
        assert {broker, {:ok, _primaries}} = open_on(broker)
        assert [%{replica_set: [:b1]}] = segments(broker, root)
      end
    end

    test "the floor is the acknowledgement quorum of the effective factor" do
      assert {broker, _root} = viewing([:b1, :b2, :b3, :b4, :b5], [:b1], 5)
      assert Broker.replica_floor(broker) == 3
      assert Broker.below_replica_floor?(broker, [:b1, :b2])
      refute Broker.below_replica_floor?(broker, [:b1, :b2, :b3])
      # a broker named twice counts once
      assert Broker.below_replica_floor?(broker, [:b1, :b1, :b2])

      assert {broker, _root} = viewing([:b1, :b2, :b3, :b4, :b5], [:b1], 3)
      assert Broker.replica_floor(broker) == 2
    end

    test "a produce and a stream's open are refused the same way, and leave no segment behind", %{store: store} do
      {broker, root} = viewing([:b1, :b2, :b3], [:b1], 3)

      assert {broker, {:error, :insufficient_replicas}} = produce(broker, store, "events", [record("v", "k")])
      assert segments(broker, root) == []

      assert {broker, {:error, :insufficient_replicas}} = Broker.stream_segment(broker, root)
      assert segments(broker, root) == []
      assert Broker.stream_target(broker, root) == :none
    end
  end

  describe "keys_in_range?/3 (whether a producer stream's append belongs to its range)" do
    test "a range holding the whole keyspace holds every key; a child only the keys of its slice" do
      {broker, root} = broker_with_topic()
      records = for index <- 0..29, do: record("v#{index}", "k#{index}")
      assert Broker.keys_in_range?(broker, root, records)

      {broker, {:ok, left, right}} = Broker.split_range(broker, root)
      refute Broker.keys_in_range?(broker, left, records)
      {in_left, in_right} = Enum.split_with(records, &(Keyspace.position_of(&1.key, 16) < 8))
      assert Broker.keys_in_range?(broker, left, in_left)
      assert Broker.keys_in_range?(broker, right, in_right)
      refute Broker.keys_in_range?(broker, {"events", 99}, in_left)
    end
  end

  describe "min_domains hard policy (failure-domain hardening)" do
    # three brokers over only two racks (a, b)
    @racks %{a1: %{"rack" => "a"}, a2: %{"rack" => "a"}, b1: %{"rack" => "b"}}

    defp hardening_opts(min_domains, policy) do
      [
        brokers: [:a1, :a2, :b1],
        replication_factor: 3,
        spread_by: "rack",
        broker_attributes: @racks,
        min_domains: min_domains,
        placement_policy: policy
      ]
    end

    test "hard policy fails the produce when the replica set cannot span min_domains", %{store: store} do
      {broker, _root} = broker_with_topic("events", 4, hardening_opts(3, :hard))

      assert {_broker, {:error, {:insufficient_domains, 2, 3}}} =
               produce(broker, store, "events", [record("v", "k")])
    end

    test "soft policy places best-effort despite too few domains", %{store: store} do
      {broker, root_id} = broker_with_topic("events", 4, hardening_opts(3, :soft))

      assert {_broker, {:ok, %{^root_id => {0, 0}}}} = produce(broker, store, "events", [record("v", "k")])
    end

    test "hard policy succeeds when enough domains are reachable", %{store: store} do
      {broker, root_id} = broker_with_topic("events", 4, hardening_opts(2, :hard))

      assert {_broker, {:ok, %{^root_id => {0, 0}}}} = produce(broker, store, "events", [record("v", "k")])
    end

    test "domain_violations reports a soft-policy segment below the target", %{store: store} do
      {broker, _root} = broker_with_topic("events", 4, hardening_opts(3, :soft))
      {broker, {:ok, _}} = produce(broker, store, "events", [record("v", "k")])

      # the segment spans only two racks (a, b) but min_domains is 3 → one violation for the topic
      assert Broker.domain_violations(broker) == {:ok, %{"events" => 1}}
    end

    test "domain_violations is empty when the segment meets the target", %{store: store} do
      {broker, _root} = broker_with_topic("events", 4, hardening_opts(2, :soft))
      {broker, {:ok, _}} = produce(broker, store, "events", [record("v", "k")])

      assert Broker.domain_violations(broker) == {:ok, %{}}
    end

    test "domain_violations counts over the attribute the topic's own policy spreads by", %{store: store} do
      # both on rack a, in two zones; one zone and two racks for the cluster-wide attribute to disagree with
      policies = %{"by-zone" => %{spread_by: "zone"}, "anywhere" => %{spread_by: nil}}
      zones = %{a1: %{"rack" => "a", "zone" => "x"}, a2: %{"rack" => "a", "zone" => "y"}}

      opts = [
        brokers: [:a1, :a2],
        replication_factor: 2,
        spread_by: "rack",
        broker_attributes: zones,
        min_domains: 2,
        placement_policy: :soft,
        policy_fun: &{:ok, policies[&1]}
      ]

      {broker, _root} = broker_with_topic("events", 4, opts)
      {broker, {:ok, _}} = produce(broker, store, "events", [record("v", "k")])
      assert Broker.domain_violations(broker) == {:ok, %{"events" => 1}}

      # two zones, and with no attribute two brokers, are what those policies ask for
      for name <- ["by-zone", "anywhere"] do
        {bound, _reply} = Broker.bind_topic_policy(broker, "events", name)
        assert Broker.domain_violations(bound) == {:ok, %{}}, name
      end

      # and a policy's attribute can fail where the cluster's is met
      flipped = %{
        broker
        | broker_attributes: %{a1: %{"rack" => "a", "zone" => "x"}, a2: %{"rack" => "b", "zone" => "x"}}
      }

      assert Broker.domain_violations(flipped) == {:ok, %{}}
      {bound, _reply} = Broker.bind_topic_policy(flipped, "events", "by-zone")
      assert Broker.domain_violations(bound) == {:ok, %{"events" => 1}}
      # with no attribute anywhere the domains are the brokers, as a placement counts them
      assert Broker.domain_violations(%{broker | spread_by: nil, min_domains: 3}) == {:ok, %{"events" => 1}}
    end

    test "domain_violations is an error, never 0, when a policy a topic is bound to cannot be read", %{store: store} do
      asked = :counters.new(1, [])

      policy_fun = fn
        nil ->
          {:ok, nil}

        _unreadable ->
          :counters.add(asked, 1, 1)
          {:error, :noproc}
      end

      opts = [
        brokers: [:a1, :a2],
        replication_factor: 2,
        broker_attributes: %{a1: %{"zone" => "x"}, a2: %{"zone" => "x"}},
        min_domains: 2,
        placement_policy: :soft,
        policy_fun: policy_fun
      ]

      {broker, _root} = broker_with_topic("events", 4, opts)
      {broker, _reply} = Broker.bind_topic_policy(broker, "events", "by-zone")

      # the produce goes on without the policy; only the count refuses to guess
      assert {broker, {:ok, _}} = produce(broker, store, "events", [record("v", "k")])
      assert Broker.domain_violations(broker) == {:error, :noproc}

      # and the store is not asked again for the next policy once it did not answer
      {broker, {:ok, _root}} = Broker.create_topic(broker, "others", 4)
      {broker, _reply} = Broker.bind_topic_policy(broker, "others", "by-rack")
      {broker, {:ok, _}} = produce(broker, store, "others", [record("v", "k")])
      before = :counters.get(asked, 1)
      assert Broker.domain_violations(broker) == {:error, :noproc}
      assert :counters.get(asked, 1) == before + 1
    end

    test "domain_violations is empty when spread/min_domains are unconfigured" do
      {broker, _root} = broker_with_topic()
      assert Broker.domain_violations(broker) == {:ok, %{}}
    end
  end

  describe "active_roll/2 (the write head a split must fence)" do
    test "finds a write head this frontend never opened", %{store: store} do
      # The lookup on its own, without a split around it. A frontend that has produced nothing holds an
      # empty `segments` cache, and reading the head from there answered :none, so a split through it
      # fenced nothing and said it had succeeded (issue #41).
      {producer, root_id} = broker_with_topic()
      {producer, {:ok, _placements}} = produce(producer, store, "events", [record("v", "k")])
      [segment] = segments(producer, root_id)

      # Same control-plane view, empty cache: the shape of a node the operator reached to run a split.
      bystander = %{producer | segments: %{}, rolling: %{}}

      assert %{range_id: ^root_id, start_offset: 0} = roll = Broker.active_roll(bystander, root_id)
      assert roll.segment_id == segment.id
      assert roll.primary == hd(segment.replica_set)
    end

    test "answers :none for a range with no write head at all", %{store: _store} do
      # Nothing produced anywhere, so there is genuinely nothing to fence, and a split may proceed.
      {broker, root_id} = broker_with_topic()
      assert Broker.active_roll(broker, root_id) == :none
    end
  end

  describe "split routes records to children (control plane drives data plane)" do
    test "after a split, records route to the correct child range", %{store: store} do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, left_id, right_id}} = Broker.split_range(broker, root_id)

      records = for index <- 0..29, do: record("v#{index}", "k#{index}")
      {broker, {:ok, _placements}} = produce(broker, store, "events", records)

      left_values = read_all(broker, store, left_id) |> Enum.map(& &1.value)
      right_values = read_all(broker, store, right_id) |> Enum.map(& &1.value)

      # every record landed in exactly one child; together they reconstruct the input
      assert Enum.sort(left_values ++ right_values) == Enum.sort(Enum.map(records, & &1.value))
      refute left_values == []
      refute right_values == []
    end

    test "split is logical: the sealed parent keeps its records", %{store: store} do
      {broker, root_id} = broker_with_topic()

      records = for index <- 0..4, do: record("v#{index}", "k#{index}")
      {broker, {:ok, _placements}} = produce(broker, store, "events", records)
      # Fence the parent's write head before retiring the range, which is what the real split path does
      # and what the control plane now requires.
      broker = seal_active(broker, store, root_id)
      {broker, {:ok, left_id, right_id}} = Broker.split_range(broker, root_id)

      assert broker |> read_all(store, root_id) |> Enum.map(& &1.value) == Enum.map(records, & &1.value)
      assert Broker.read(broker, left_id, 0, 10, read_fun(store)) == :eof
      assert Broker.read(broker, right_id, 0, 10, read_fun(store)) == :eof
    end

    test "split errors propagate from the control plane" do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _left, _right}} = Broker.split_range(broker, root_id)
      # root is now sealed in the metadata
      assert {_broker, {:error, :sealed}} = Broker.split_range(broker, root_id)
    end
  end

  describe "cross-epoch history" do
    test "a hole is stepped over once, not re-delivered on every page", %{store: store} do
      # A read steps over a hole, so it can start ABOVE the offset asked for, and a cursor advanced by
      # "where I asked plus how many came back" lands back inside the hole, so the same page is served
      # again and again.
      {broker, root_id} = range_with_hole(store)

      {values, _cursor} = consume(broker, store, root_id, :start)
      assert Enum.map(values, & &1.value) == ["v0", "v2", "v3"]
    end

    test "a read error is surfaced, never taken for the end of a source", %{store: store} do
      # The clause order this depends on: the error tuple must be matched before the catch-all that
      # treats anything else as a drained source, or a failing replica reads as an empty history.
      {broker, root_id} = range_with_hole(store)
      failing = fn _ref, _segment, _offset, _max -> {:error, :unreachable} end

      assert Broker.read_consume(broker, root_id, :start, 100, failing) == {:error, :unreachable}
    end

    test "a child's history is the parent's slice then the child's own records", %{store: store} do
      {broker, root_id} = broker_with_topic()

      parent_records = for index <- 0..19, do: record("v#{index}", "k#{index}")
      {broker, {:ok, _placements}} = produce(broker, store, "events", parent_records)
      broker = seal_active(broker, store, root_id)
      {broker, {:ok, left_id, right_id}} = Broker.split_range(broker, root_id)

      child_records = for index <- 20..39, do: record("v#{index}", "k#{index}")
      {broker, {:ok, _placements}} = produce(broker, store, "events", child_records)

      {left_history, _cursor} = consume(broker, store, left_id, :start)
      {right_history, _cursor} = consume(broker, store, right_id, :start)

      # together the children histories reconstruct every record exactly once
      all_values = Enum.map(left_history ++ right_history, & &1.value)
      assert Enum.sort(all_values) == Enum.sort(Enum.map(parent_records ++ child_records, & &1.value))

      # happens-before: in each history, parent-epoch records precede child-epoch ones
      parent_values = MapSet.new(Enum.map(parent_records, & &1.value))

      for history <- [left_history, right_history] do
        origins = Enum.map(history, &if(MapSet.member?(parent_values, &1.value), do: :parent, else: :child))
        {_parents, rest} = Enum.split_while(origins, &(&1 == :parent))
        assert Enum.all?(rest, &(&1 == :child)), "a child-epoch record appeared before a parent one"
      end
    end
  end

  describe "cross-epoch live consume (read_consume)" do
    test "delivers pre-split records via the active children, exactly once (no loss)", %{store: store} do
      {broker, root_id} = broker_with_topic()

      # produced before the split: these live in the parent's segments, which leave active_range_ids
      parent_records = for index <- 0..19, do: record("v#{index}", "k#{index}")
      {broker, {:ok, _placements}} = produce(broker, store, "events", parent_records)
      broker = seal_active(broker, store, root_id)
      {broker, {:ok, left_id, right_id}} = Broker.split_range(broker, root_id)

      child_records = for index <- 20..39, do: record("v#{index}", "k#{index}")
      {broker, {:ok, _placements}} = produce(broker, store, "events", child_records)

      # consuming the two active children from :start reconstructs every record (pre- and post-split)
      {left, _left_cursor} = consume(broker, store, left_id, :start)
      {right, _right_cursor} = consume(broker, store, right_id, :start)
      delivered = Enum.map(left ++ right, & &1.value)
      assert Enum.sort(delivered) == Enum.sort(Enum.map(parent_records ++ child_records, & &1.value))
    end

    test "tails the active range: records produced after catching up are delivered later", %{store: store} do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("a", "k1"), record("b", "k2")])

      {first, cursor} = consume(broker, store, root_id, :start)
      assert first |> Enum.map(& &1.value) |> Enum.sort() == ["a", "b"]

      # caught up: resuming from the paused cursor yields nothing and keeps the same cursor
      assert {:ok, [], ^cursor, []} = Broker.read_consume(broker, root_id, cursor, 100, read_fun(store))

      # a record produced after the pause is delivered when resuming from that same cursor
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("c", "k3")])
      {more, _cursor} = consume(broker, store, root_id, cursor)
      assert Enum.map(more, & &1.value) == ["c"]
    end

    test "read_consume of an unknown range fails", %{store: store} do
      {broker, _root_id} = broker_with_topic()
      assert Broker.read_consume(broker, {"events", 999}, :start, 100, read_fun(store)) == {:error, :no_such_range}
    end

    test "read_consume with a source_index past the end pauses instead of crashing", %{store: store} do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("a", "k1")])

      # a forged/stale cursor pointing past the range's sources has nothing to read, pause, no crash
      assert {:ok, [], {9999, 0}, []} = Broker.read_consume(broker, root_id, {9999, 0}, 100, read_fun(store))
    end
  end

  describe "ranges whose horizon a recovery has not learned yet" do
    # A restarted frontend: its bookkeeping and its horizons gone, the end of `root_id` learned again at 2.
    defp restarted_with_records(store) do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("a", "k1"), record("b", "k2")])
      restarted = %{broker | offsets: %{}, segment_seq: %{}, durable: %{}} |> Broker.seed_range_state(root_id, 2, 1)
      {restarted, root_id}
    end

    test "records past the horizon refuse a consume until a probe vouches for them", %{store: store} do
      {restarted, root_id} = restarted_with_records(store)
      waiting = Broker.await_horizon(restarted, root_id, 2)

      assert Broker.horizon_pending?(waiting, root_id)
      # not an empty page, which a reader cannot tell from having caught up
      assert Broker.read_consume(waiting, root_id, :start, 100, read_fun(store)) == {:error, :metadata_unavailable}
      assert Broker.consume_start(waiting, root_id, :latest) == {:error, :metadata_unavailable}

      vouched = Broker.seed_durable(waiting, root_id, 2)
      refute Broker.horizon_pending?(vouched, root_id)
      {delivered, _cursor} = consume(vouched, store, root_id, :start)
      assert delivered |> Enum.map(& &1.value) |> Enum.sort() == ["a", "b"]
      assert Broker.consume_start(vouched, root_id, :latest) == {:ok, {0, 2}}
    end

    test "a produce answered or a seal ends the wait as a probe does", %{store: store} do
      {restarted, root_id} = restarted_with_records(store)
      waiting = Broker.await_horizon(restarted, root_id, 2)

      refute waiting |> Broker.mark_durable(%{root_id => {2, 2}}) |> Broker.horizon_pending?(root_id)

      %{id: segment_id} = waiting.segments[root_id]
      refute waiting |> Broker.forget_sealed(root_id, segment_id, 2) |> Broker.horizon_pending?(root_id)
    end

    test "a range with nothing past its horizon, a new one among them, is left readable", %{store: store} do
      {broker, root_id} = broker_with_topic()
      empty = broker |> Broker.seed_range_state(root_id, 0, 1) |> Broker.await_horizon(root_id, 0)
      refute Broker.horizon_pending?(empty, root_id)
      assert {:ok, [], _cursor, []} = Broker.read_consume(empty, root_id, :start, 100, read_fun(store))

      # nor one whose horizon is known, even below its end: a quorum held 1 of the 2, and only that one is read
      {restarted, root_id} = restarted_with_records(store)
      known = restarted |> Broker.seed_durable(root_id, 1) |> Broker.await_horizon(root_id, 2)
      refute Broker.horizon_pending?(known, root_id)
      assert Broker.durable_end(known, root_id) == 1
    end

    test "offsets a produce in flight reserved are not records a recovery found" do
      # A range opened since boot: its first produce is planned (offsets 0 and 1 reserved) and not answered
      # when a recovery pass learns the end the primary holds, nothing yet. Compared with the reserved end,
      # the range refused its reads, and a produce that then failed left it refusing until a later probe.
      {broker, root_id} = broker_with_topic()

      {in_flight, {:ok, _placements, _dispatches}} =
        Broker.produce_plan(broker, "events", [record("a", "k1"), record("b", "k2")])

      assert Broker.range_end(in_flight, root_id) == 2

      recovered = in_flight |> Broker.seed_range_state(root_id, 0, 1) |> Broker.await_horizon(root_id, 0)
      refute Broker.horizon_pending?(recovered, root_id)
    end
  end

  describe "range_ends/2" do
    defp committed(broker, range_id) do
      {broker, :ok} = Broker.commit_offset(broker, "g", "events", %{range_id => {0, 0}}, 0)
      broker
    end

    test "is the durable end of each range led here, once a group committed on the topic", %{store: store} do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("a", "k1"), record("b", "k2")])
      assert Broker.range_ends(broker, fn :primary -> true end) == %{}

      broker = committed(broker, root_id)
      assert Broker.range_ends(broker, fn :primary -> true end) == %{root_id => Broker.durable_end(broker, root_id)}
      assert Broker.range_ends(broker, fn :primary -> false end) == %{}

      # with the segment sealed and none opened after it, the control plane already says where the range ends
      rolled = seal_active(broker, store, root_id)
      assert Broker.range_ends(rolled, fn :primary -> true end) == %{}
      {reopened, {:ok, _placements}} = produce(rolled, store, "events", [record("c", "k1")])
      # what is not durable yet is nobody's to read
      assert Broker.range_ends(reopened, fn :primary -> true end) == %{root_id => 2}
      durable = Broker.mark_durable(reopened, %{root_id => {3, 2}})
      assert Broker.range_ends(durable, fn :primary -> true end) == %{root_id => 3}
    end

    test "is unknown while a recovery has yet to learn it", %{store: store} do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("a", "k1"), record("b", "k2")])
      restarted = %{committed(broker, root_id) | offsets: %{}, segment_seq: %{}, durable: %{}}

      unrecovered = Broker.seed_unrecovered_range(restarted, root_id, 1)
      assert Broker.range_ends(unrecovered, fn :primary -> true end) == %{root_id => :unknown}

      waiting = restarted |> Broker.seed_range_state(root_id, 2, 1) |> Broker.await_horizon(root_id, 2)
      assert Broker.range_ends(waiting, fn :primary -> true end) == %{root_id => :unknown}
      assert waiting |> Broker.seed_durable(root_id, 2) |> Broker.range_ends(fn _ -> true end) == %{root_id => 2}
    end
  end

  describe "ranges whose end a recovery could not learn (#273)" do
    test "an unrecovered range refuses read_consume until a seed learns its end", %{store: store} do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("a", "k1"), record("b", "k2")])

      # A restarted frontend: its bookkeeping is empty, and the recovery's primary did not answer.
      restarted = %{broker | offsets: %{}, segment_seq: %{}} |> Broker.seed_unrecovered_range(root_id, 1)
      assert Broker.unrecovered?(restarted, root_id)
      assert Broker.read_consume(restarted, root_id, :start, 100, read_fun(store)) == {:error, :metadata_unavailable}

      recovered = Broker.seed_range_state(restarted, root_id, 2, 1)
      refute Broker.unrecovered?(recovered, root_id)
      {delivered, _cursor} = consume(recovered, store, root_id, :start)
      assert delivered |> Enum.map(& &1.value) |> Enum.sort() == ["a", "b"]
    end

    test "seeds the segment sequence floor and an inert zero, never rewinding" do
      {broker, root_id} = broker_with_topic()

      fresh = Broker.seed_unrecovered_range(broker, root_id, 3)
      assert fresh.segment_seq[root_id] == 3
      assert fresh.offsets[root_id] == 0

      advanced = %{fresh | segment_seq: %{root_id => 9}, offsets: %{root_id => 7}}
      again = Broker.seed_unrecovered_range(advanced, root_id, 3)
      assert again.segment_seq[root_id] == 9
      assert again.offsets[root_id] == 7
    end

    test "a range already serving reads keeps its end when a later probe times out" do
      {broker, root_id} = broker_with_topic()
      live = Broker.seed_range_state(broker, root_id, 42, 1)

      probed = Broker.seed_unrecovered_range(live, root_id, 1)
      refute Broker.unrecovered?(probed, root_id)
      assert probed.offsets[root_id] == 42
    end

    test "an unrecovered range stays so through repeated failed probes" do
      {broker, root_id} = broker_with_topic()

      twice = broker |> Broker.seed_unrecovered_range(root_id, 1) |> Broker.seed_unrecovered_range(root_id, 1)
      assert Broker.unrecovered?(twice, root_id)
    end

    test "the primary's answer to a produce on the head ends the wait; a stale one does not", %{store: store} do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v0", "k0")])
      waiting = %{broker | unrecovered: %{root_id => true}}

      refute waiting |> Broker.adopt_offsets(root_id, {root_id, 0}, 41) |> Broker.unrecovered?(root_id)
      assert waiting |> Broker.adopt_offsets(root_id, {root_id, 7}, 41) |> Broker.unrecovered?(root_id)
    end

    test "only the unrecovered range is refused" do
      {broker, root_id} = broker_with_topic()
      other = {"events", 999}

      marked = Broker.seed_unrecovered_range(broker, other, 1)
      refute Broker.unrecovered?(marked, root_id)
      assert Broker.unrecovered?(marked, other)
    end

    # The model: a range is unrecovered exactly when it has been probed and failed and has never been
    # seeded with a learned end, and neither counter ever moves backwards. Two ranges, so a probe of one
    # is also checked not to touch the other.
    property "unrecovered iff never seeded and probed at least once; counters never rewind" do
      ranges = [{"events", 0}, {"events", 1}]

      op =
        StreamData.one_of([
          StreamData.tuple(
            {StreamData.constant(:seed), StreamData.member_of(ranges), StreamData.integer(0..50),
             StreamData.integer(0..5)}
          ),
          StreamData.tuple({StreamData.constant(:unreachable), StreamData.member_of(ranges), StreamData.integer(0..5)})
        ])

      check all(ops <- StreamData.list_of(op, max_length: 30), max_runs: 300) do
        broker =
          Enum.reduce(ops, open_broker(), fn
            {:seed, range, next, seq}, broker -> Broker.seed_range_state(broker, range, next, seq)
            {:unreachable, range, seq}, broker -> Broker.seed_unrecovered_range(broker, range, seq)
          end)

        for range <- ranges do
          mine = Enum.filter(ops, &(elem(&1, 1) == range))
          seeded? = Enum.any?(mine, &(elem(&1, 0) == :seed))
          assert Broker.unrecovered?(broker, range) == (mine != [] and not seeded?)

          nexts = for {:seed, _range, next, _seq} <- mine, do: next
          seqs = Enum.map(mine, &elem(&1, tuple_size(&1) - 1))

          if mine != [] do
            assert broker.offsets[range] == Enum.max([0 | nexts])
            assert broker.segment_seq[range] == Enum.max(seqs)
          end
        end
      end
    end
  end

  describe "skipped offsets (data a consumer is moved past)" do
    # A range of `count` one-record segments at offsets 0..count-1, every one of them sealed.
    defp one_record_segments(store, count) do
      one_record = Record.encoded_size(record("v0", "k0"))
      {broker, root_id} = broker_with_topic("events", 4, segment_max_bytes: one_record)

      broker =
        Enum.reduce(0..(count - 1), broker, fn index, broker ->
          {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v#{index}", "k#{index}")])
          broker
        end)

      {broker, root_id}
    end

    defp delete_segments(broker, segments) do
      Enum.reduce(segments, broker, fn segment, broker ->
        {broker, :ok} = Broker.delete_segment(broker, segment.id)
        broker
      end)
    end

    # A root of four one-record segments split into two children, with `expire` picking which of the
    # root's segments retention then removed.
    defp split_with_expired_parent(store, expire) do
      {broker, root_id} = one_record_segments(store, 4)
      broker = seal_active(broker, store, root_id)
      {broker, {:ok, left_id, _right_id}} = Broker.split_range(broker, root_id)
      broker = delete_segments(broker, expire.(segments(broker, root_id)))
      {broker, root_id, left_id}
    end

    test "a sealed ancestor segment that answers nothing fails the read instead of being taken as drained",
         %{store: store} do
      # The read was routed through metadata that still lists the segment, but its copy is gone (retention
      # or a heal deleted it since), so the store answers :eof. Taking that as the end of the ancestor
      # moved the reader into the next source, past what the ancestor's later segments still held, and
      # reported nothing. Failing leaves the position where it was; the next read sees the deletion.
      {broker, root_id, left_id} = split_with_expired_parent(store, fn _segments -> [] end)
      assert {:ok, _records, _cursor, []} = Broker.read_consume(broker, left_id, :start, 100, read_fun(store))
      [gone | _] = segments(broker, root_id)

      reader = fn ref, segment, offset, max ->
        if segment == gone.id, do: :eof, else: FakeSegmentStore.read(store, ref, segment, offset, max)
      end

      assert {:error, :sealed_segment_unreadable} = Broker.read_consume(broker, left_id, :start, 100, reader)
    end

    test "a sealed segment whose head does not answer is read from another copy of it", %{store: store} do
      # Two copies of every segment; the head's broker died, and this segment is not the one a failover
      # moved a live copy to the head of. The fake store keeps one copy, under the head, and the other copy
      # serves exactly what it holds.
      one_record = Record.encoded_size(record("v0", "k0"))

      {broker, root_id} =
        broker_with_topic("events", 4, brokers: [:a, :b], replication_factor: 2, segment_max_bytes: one_record)

      broker =
        Enum.reduce(0..2, broker, fn index, broker ->
          {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v#{index}", "k#{index}")])
          broker
        end)

      [sealed | _] = segments(broker, root_id)
      assert is_integer(sealed.length)
      [head, other] = sealed.replica_set

      copies = fn
        ^head, _segment, _offset, _max -> {:error, :unreachable}
        ^other, segment, offset, max -> FakeSegmentStore.read(store, head, segment, offset, max)
      end

      assert {:ok, [%{value: "v0"}]} = Broker.read(broker, root_id, 0, 10, copies)

      # a head whose copy is gone (its directory lost) answers :eof, and the other copy still serves the read
      gone_head = fn
        ^head, _segment, _offset, _max -> :eof
        ^other, segment, offset, max -> FakeSegmentStore.read(store, head, segment, offset, max)
      end

      assert {:ok, [%{value: "v0"}]} = Broker.read(broker, root_id, 0, 10, gone_head)

      # every copy refusing still fails the read, with the refusal
      refusing = fn _replica, _segment, _offset, _max -> {:error, :unreachable} end
      assert {:error, :unreachable} = Broker.read(broker, root_id, 0, 10, refusing)
    end

    test "a copy that answers an empty page does not hide one that holds the records, nor one that refused",
         %{store: store} do
      one_record = Record.encoded_size(record("v0", "k0"))

      {broker, root_id} =
        broker_with_topic("events", 4, brokers: [:a, :b, :c], replication_factor: 3, segment_max_bytes: one_record)

      broker =
        Enum.reduce(0..2, broker, fn index, broker ->
          {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v#{index}", "k#{index}")])
          broker
        end)

      [sealed | _] = segments(broker, root_id)
      [head, damaged, intact] = sealed.replica_set

      # the head is gone, the next copy is damaged (it answers nothing below the sealed end), the last holds it
      copies = fn
        ^head, _segment, _offset, _max -> {:error, :unreachable}
        ^damaged, _segment, _offset, _max -> {:ok, []}
        ^intact, segment, offset, max -> FakeSegmentStore.read(store, head, segment, offset, max)
      end

      assert {:ok, [%{value: "v0"}]} = Broker.read(broker, root_id, 0, 10, copies)

      # no copy with the records: the refusal fails the read rather than the empty page passing for drained
      without = fn
        ^head, _segment, _offset, _max -> {:error, :unreachable}
        _other, _segment, _offset, _max -> {:ok, []}
      end

      assert {:error, :unreachable} = Broker.read(broker, root_id, 0, 10, without)

      # every copy empty: the empty page stands, as a single copy's always has
      empty = fn _copy, _segment, _offset, _max -> {:ok, []} end
      assert {:ok, []} = Broker.read(broker, root_id, 0, 10, empty)
    end

    test "a copy on a node this one is not connected to is not asked, unless it is the head", %{store: store} do
      local = {:repl, node()}
      ghost = {:repl, :"ghost@nowhere.invalid"}
      one_record = Record.encoded_size(record("v0", "k0"))

      {broker, root_id} =
        broker_with_topic("events", 4, brokers: [local, ghost], replication_factor: 2, segment_max_bytes: one_record)

      broker =
        Enum.reduce(0..2, broker, fn index, broker ->
          {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v#{index}", "k#{index}")])
          broker
        end)

      [sealed | _] = segments(broker, root_id)
      [first | _] = sealed.replica_set
      parent = self()

      copies = fn copy, segment, offset, max ->
        send(parent, {:asked, copy})
        if copy == local, do: {:error, :unreachable}, else: FakeSegmentStore.read(store, first, segment, offset, max)
      end

      # the local copy first, refusing: the ghost after it is not asked
      broker = Broker.apply_heal(broker, [{:set_segment_replicas, sealed.id, [local, ghost]}])
      assert {:error, :unreachable} = Broker.read(broker, root_id, 0, 10, copies)
      assert_received {:asked, ^local}
      refute_received {:asked, ^ghost}

      # the ghost at the head is asked, as the head always is
      broker = Broker.apply_heal(broker, [{:set_segment_replicas, sealed.id, [ghost, local]}])
      Broker.read(broker, root_id, 0, 10, copies)
      assert_received {:asked, ^ghost}
    end

    test "a page over a filtered ancestor reads whole pages, however few of their records it keeps",
         %{store: store} do
      # 99 records of the left child's slice, then a long run of the right child's. Asking each read for
      # only what was left of the page (1 once 99 were kept) cost one store call per sibling record.
      {broker, root_id} = broker_with_topic()

      keys = fn half ->
        Stream.map(0..10_000, &"k#{&1}") |> Stream.filter(&(Keyspace.position_of(&1, 16) < 8 == (half == :left)))
      end

      left = Enum.take(keys.(:left), 99)
      right = Enum.take(keys.(:right), 300)
      {broker, {:ok, _}} = produce(broker, store, "events", Enum.map(left ++ right, &record(&1, &1)))
      broker = seal_active(broker, store, root_id)
      {broker, {:ok, left_id, _right_id}} = Broker.split_range(broker, root_id)

      calls = :counters.new(1, [])

      reader = fn ref, segment, offset, max ->
        :counters.add(calls, 1, 1)
        FakeSegmentStore.read(store, ref, segment, offset, max)
      end

      assert {:ok, records, _cursor, []} = Broker.read_consume(broker, left_id, :start, 100, reader)
      assert Enum.map(records, & &1.value) == left
      assert :counters.get(calls, 1) <= 10
    end

    test "a page cut short by its budget resumes right after the last record it took", %{store: store} do
      # Two records from the ancestor leave room for two of the child's own five: its read returns four
      # (a whole page), the page takes two, and the next page must start at the third.
      {broker, root_id} = broker_with_topic()
      left = Stream.map(0..10_000, &"k#{&1}") |> Stream.filter(&(Keyspace.position_of(&1, 16) < 8)) |> Enum.take(7)
      {inherited, own} = Enum.split(left, 2)
      {broker, {:ok, _}} = produce(broker, store, "events", Enum.map(inherited, &record(&1, &1)))
      broker = seal_active(broker, store, root_id)
      {broker, {:ok, left_id, _right_id}} = Broker.split_range(broker, root_id)
      {broker, {:ok, _}} = produce_only(broker, store, "events", Enum.map(own, &record(&1, &1)))

      assert {:ok, first, cursor, []} = Broker.read_consume(broker, left_id, :start, 4, read_fun(store))
      assert Enum.map(first, & &1.value) == inherited ++ Enum.take(own, 2)
      assert {:ok, rest, _cursor, []} = Broker.read_consume(broker, left_id, cursor, 10, read_fun(store))
      assert Enum.map(rest, & &1.value) == Enum.drop(own, 2)
    end

    test "with a store that assigns no offsets, a read past a hole moves on from where it began",
         %{store: store} do
      # The read asked for offset 1, inside the hole, and began at 2. Counting the cursor from the request
      # put it back at 2, and the next page delivered v2 a second time.
      {broker, root_id} = range_with_hole(store)

      unassigned = fn ref, segment, offset, max ->
        with {:ok, records} <- FakeSegmentStore.read(store, ref, segment, offset, max),
             do: {:ok, Enum.map(records, &%{&1 | offset: nil})}
      end

      assert {:ok, [%{value: "v2"}], cursor, _skips} = Broker.read_consume(broker, root_id, {0, 1}, 1, unassigned)
      assert {:ok, [%{value: "v3"}], _cursor, _skips} = Broker.read_consume(broker, root_id, cursor, 1, unassigned)
    end

    test "an active segment is read no further than where the range ends for the reader", %{store: store} do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _}} = produce_only(broker, store, "events", for(i <- 0..4, do: record("v#{i}", "k#{i}")))
      test = self()

      reader = fn ref, segment, offset, max ->
        send(test, {:asked, offset, max})
        FakeSegmentStore.read(store, ref, segment, offset, max)
      end

      assert {:ok, records} = Broker.read(broker, root_id, 2, 100, reader)
      assert Enum.map(records, & &1.value) == ["v2", "v3", "v4"]
      assert_received {:asked, 2, 3}
    end

    test "a cursor below the earliest stored offset reports the exact span it skips", %{store: store} do
      {broker, root_id} = one_record_segments(store, 5)
      [s0, s1 | _] = segments(broker, root_id)
      broker = delete_segments(broker, [s0, s1])

      assert {:ok, records, {0, 5}, [skip]} = Broker.read_consume(broker, root_id, {0, 0}, 100, read_fun(store))
      assert Enum.map(records, & &1.value) == ["v2", "v3", "v4"]

      assert skip == %Skip{
               range_id: root_id,
               source_range_id: root_id,
               from: 0,
               offsets: 2,
               origin: :cursor,
               source: :self,
               cause: :expired
             }

      assert Skip.span(skip) == :exact
    end

    test "a cursor inside a hole between two segments reports the hole", %{store: store} do
      {broker, root_id} = range_with_hole(store)

      assert {:ok, [%{value: "v2"}, %{value: "v3"}], {0, 4}, [skip]} =
               Broker.read_consume(broker, root_id, {0, 1}, 100, read_fun(store))

      assert %Skip{from: 1, offsets: 1, origin: :cursor, source: :self} = skip
    end

    test "a hole crossed in the middle of a page is reported with the offset it began at", %{store: store} do
      {broker, root_id} = range_with_hole(store)

      assert {:ok, records, {0, 4}, [skip]} = Broker.read_consume(broker, root_id, :start, 100, read_fun(store))
      assert Enum.map(records, & &1.value) == ["v0", "v2", "v3"]
      assert %Skip{from: 1, offsets: 1, origin: :start, source: :self} = skip
    end

    test "a cursor at or above the earliest stored offset reports nothing", %{store: store} do
      {broker, root_id} = one_record_segments(store, 5)
      [s0, s1 | _] = segments(broker, root_id)
      broker = delete_segments(broker, [s0, s1])

      assert {:ok, [_, _, _], {0, 5}, []} = Broker.read_consume(broker, root_id, {0, 2}, 100, read_fun(store))
      assert {:ok, [_], {0, 5}, []} = Broker.read_consume(broker, root_id, {0, 4}, 100, read_fun(store))
      assert {:ok, [], {0, 5}, []} = Broker.read_consume(broker, root_id, {0, 5}, 100, read_fun(store))
    end

    test "a :start cursor is labeled as a fresh start, not as a lagging reader", %{store: store} do
      # `normalize_cursor/1` turns :start into {0, 0}, so without carrying the origin a new group on a
      # topic whose head already expired would read exactly like a group that fell behind.
      {broker, root_id} = one_record_segments(store, 3)
      [s0 | _] = segments(broker, root_id)
      broker = delete_segments(broker, [s0])

      assert {:ok, [_, _], {0, 3}, [skip]} = Broker.read_consume(broker, root_id, :start, 100, read_fun(store))
      assert %Skip{from: 0, offsets: 1, origin: :start} = skip
    end

    test "a skip that is not delivered is not reported", %{store: store} do
      # The hole is stepped over by the read, but an empty page moves no cursor past it: nothing was
      # skipped from the consumer's point of view, and the next page that does deliver reports it.
      {broker, root_id} = range_with_hole(store)
      empty = fn _ref, _segment, _offset, _max -> {:ok, []} end

      assert {:ok, [], {0, 1}, []} = Broker.read_consume(broker, root_id, {0, 1}, 100, empty)
    end

    test "a child reading a pruned ancestor reports the ancestor span as an upper bound", %{store: store} do
      # The ancestor span covers the WHOLE parent range, while the child only ever receives its key
      # slice of it (`filter_records/2`), so the count is an upper bound on what this child lost.
      {broker, root_id, left_id} = split_with_expired_parent(store, fn [s0 | _] -> [s0] end)

      assert {:ok, _records, _cursor, [skip]} = Broker.read_consume(broker, left_id, :start, 100, read_fun(store))

      assert skip == %Skip{
               range_id: left_id,
               source_range_id: root_id,
               from: 0,
               offsets: 1,
               origin: :start,
               source: :ancestor,
               cause: :expired
             }

      assert Skip.span(skip) == :upper_bound
    end

    test "an ancestor with every segment expired reports what was left of it", %{store: store} do
      # The third way data is skipped: nothing of the ancestor is stored, so `earliest_offset/2` has
      # no floor to clamp to and the read answers :eof, which moves the consumer to the next source.
      {broker, root_id, left_id} = split_with_expired_parent(store, & &1)

      assert {:ok, [], {1, 0}, [skip]} = Broker.read_consume(broker, left_id, {0, 1}, 100, read_fun(store))

      assert %Skip{source_range_id: ^root_id, from: 1, offsets: 3, origin: :cursor, source: :ancestor} = skip

      assert {:ok, [], {1, 0}, [%Skip{from: 0, offsets: 4, origin: :start}]} =
               Broker.read_consume(broker, left_id, :start, 100, read_fun(store))
    end

    test "an expired ancestor whose end was never recovered is reported with an unknown span", %{store: store} do
      # After a restart `broker.offsets` is seeded from the stored segments, and an ancestor with none
      # left seeds nothing, so its end is gone. A reader that held a position inside it may have lost
      # records past that position, and saying so with an unknown size beats saying nothing.
      {broker, root_id, left_id} = split_with_expired_parent(store, & &1)
      broker = %{broker | offsets: Map.delete(broker.offsets, root_id)}

      assert {:ok, [], {1, 0}, [skip]} = Broker.read_consume(broker, left_id, {0, 1}, 100, read_fun(store))
      assert %Skip{from: 1, offsets: :unknown, source: :ancestor} = skip
      assert Skip.span(skip) == :unknown

      # From the very beginning there is no position to have lost anything past: an ancestor that
      # never held a record looks exactly like this, so it is not reported.
      assert {:ok, [], {1, 0}, []} = Broker.read_consume(broker, left_id, :start, 100, read_fun(store))
    end

    test "an ancestor read to its end reports nothing when the consumer moves on", %{store: store} do
      {broker, _root_id, left_id} = split_with_expired_parent(store, fn _segments -> [] end)

      assert {:ok, _records, {1, 0}, []} = Broker.read_consume(broker, left_id, :start, 100, read_fun(store))
    end

    property "every offset of a range is either delivered or reported as skipped, exactly once" do
      check all(
              count <- integer(2..10),
              deleted <- list_of(boolean(), length: 10),
              page <- integer(1..4),
              max_runs: 80
            ) do
        {:ok, store} = FakeSegmentStore.start_link()
        {broker, root_id} = one_record_segments(store, count)
        # One more record past the deletions, so the tail always has a segment to read from.
        {broker, {:ok, _placements}} = produce(broker, store, "events", [record("tail", "tail")])

        expired =
          segments(broker, root_id) |> Enum.filter(&(&1.start_offset < count and Enum.at(deleted, &1.start_offset)))

        broker = delete_segments(broker, expired)

        {delivered, skipped} = drain(broker, store, root_id, page)
        skipped_offsets = Enum.flat_map(skipped, fn skip -> Enum.to_list(skip.from..(skip.from + skip.offsets - 1)) end)

        assert Enum.sort(delivered ++ skipped_offsets) == Enum.to_list(0..count)
        assert Enum.sort(skipped_offsets) == Enum.sort(Enum.map(expired, & &1.start_offset))
        Agent.stop(store)
      end
    end

    # Pages a range from :start until it pauses, collecting the offsets delivered and the skips reported.
    defp drain(broker, store, range_id, page), do: drain(broker, store, range_id, page, :start, [], [])

    defp drain(broker, store, range_id, page, cursor, delivered, skipped) do
      case Broker.read_consume(broker, range_id, cursor, page, read_fun(store)) do
        {:ok, [], ^cursor, more} ->
          {delivered, skipped ++ more}

        {:ok, records, next, more} ->
          drain(broker, store, range_id, page, next, delivered ++ Enum.map(records, & &1.offset), skipped ++ more)
      end
    end
  end

  describe "logical start (the manual purge, #198)" do
    # Produces and records the batch as stored, as `Malachi.BrokerServer` does once a quorum answers.
    defp produce_durable(broker, store, topic, records) do
      {broker, {:ok, placements}} = produce(broker, store, topic, records)
      Broker.mark_durable(broker, placements)
    end

    defp purge(broker, topic, starts) do
      {broker, {:ok, _moves}} = Broker.set_range_starts(broker, topic, starts)
      broker
    end

    test "a consumer below the start is clamped to it inside a segment, and told it was purged",
         %{store: store} do
      {broker, root_id} = broker_with_topic()
      broker = produce_durable(broker, store, "events", for(i <- 0..4, do: record("v#{i}", "k#{i}")))
      broker = purge(broker, "events", %{root_id => 2})

      assert {:ok, records, {0, 5}, [skip]} = Broker.read_consume(broker, root_id, {0, 0}, 100, read_fun(store))
      assert Enum.map(records, & &1.value) == ["v2", "v3", "v4"]

      assert skip == %Skip{
               range_id: root_id,
               source_range_id: root_id,
               from: 0,
               offsets: 2,
               origin: :cursor,
               source: :self,
               cause: :purged
             }
    end

    test "the clamp holds across segments, and a reader at or past the start is not moved", %{store: store} do
      {broker, root_id} = one_record_segments(store, 5)
      broker = purge(broker, "events", %{root_id => 3})

      assert {:ok, [%{value: "v3"}, %{value: "v4"}], {0, 5}, [%Skip{from: 1, offsets: 2, cause: :purged}]} =
               Broker.read_consume(broker, root_id, {0, 1}, 100, read_fun(store))

      assert {:ok, [%{value: "v4"}], {0, 5}, []} = Broker.read_consume(broker, root_id, {0, 4}, 100, read_fun(store))
    end

    test "a start above an expired head wins the floor: one skip, purged", %{store: store} do
      {broker, root_id} = one_record_segments(store, 5)
      [s0 | _] = segments(broker, root_id)
      broker = broker |> delete_segments([s0]) |> purge("events", %{root_id => 3})

      assert {:ok, [_, _], {0, 5}, [%Skip{from: 0, offsets: 3, cause: :purged}]} =
               Broker.read_consume(broker, root_id, :start, 100, read_fun(store))
    end

    test "a start below an expired head splits the step at the start", %{store: store} do
      {broker, root_id} = one_record_segments(store, 5)
      [s0, s1 | _] = segments(broker, root_id)
      broker = broker |> delete_segments([s0, s1]) |> purge("events", %{root_id => 1})

      assert {:ok, [_, _, _], {0, 5},
              [%Skip{from: 0, offsets: 1, cause: :purged}, %Skip{from: 1, offsets: 1, cause: :expired}]} =
               Broker.read_consume(broker, root_id, :start, 100, read_fun(store))
    end

    test "a purged stretch stays purged once retention reclaims its segments", %{store: store} do
      # The stored floor rises to meet the start; the reader was still moved by the purge, not by a loss.
      {broker, root_id} = one_record_segments(store, 5)
      [s0, s1 | _] = segments(broker, root_id)
      broker = broker |> purge("events", %{root_id => 2}) |> delete_segments([s0, s1])

      assert {:ok, [_, _, _], {0, 5}, [%Skip{from: 0, offsets: 2, cause: :purged}]} =
               Broker.read_consume(broker, root_id, {0, 0}, 100, read_fun(store))
    end

    test "a purged reader paused at the tail is still moved, and reported", %{store: store} do
      {broker, root_id} = broker_with_topic()
      broker = produce_durable(broker, store, "events", for(i <- 0..2, do: record("v#{i}", "k#{i}")))
      broker = purge(broker, "events", %{root_id => 3})

      assert {:ok, [], {0, 3}, [%Skip{from: 1, offsets: 2, cause: :purged}]} =
               Broker.read_consume(broker, root_id, {0, 1}, 100, read_fun(store))
    end

    test "a child's read of a purged ancestor is clamped there, and the skip is an upper bound",
         %{store: store} do
      {broker, root_id} = one_record_segments(store, 4)
      broker = seal_active(broker, store, root_id)
      {broker, {:ok, left_id, right_id}} = Broker.split_range(broker, root_id)
      broker = purge(broker, "events", %{root_id => 2})

      for child <- [left_id, right_id] do
        {:ok, records, _cursor, skips} = Broker.read_consume(broker, child, :start, 100, read_fun(store))
        assert Enum.all?(records, &(&1.offset >= 2))
        assert [%Skip{source_range_id: ^root_id, from: 0, offsets: 2, cause: :purged, source: :ancestor}] = skips
        assert Skip.span(hd(skips)) == :upper_bound
      end
    end

    test "an ancestor purged to its very end is skipped whole, with nothing re-read", %{store: store} do
      {broker, root_id} = one_record_segments(store, 3)
      broker = seal_active(broker, store, root_id)
      {broker, {:ok, left_id, _right_id}} = Broker.split_range(broker, root_id)
      broker = purge(broker, "events", %{root_id => 3})

      assert {:ok, [], {1, 0}, [%Skip{source_range_id: ^root_id, from: 0, offsets: 3, cause: :purged}]} =
               Broker.read_consume(broker, left_id, :start, 100, read_fun(store))
    end

    test "a stretch a seal declared lost is stepped over and reported as lost", %{store: store} do
      {broker, root_id} = sealed_with_lost(store, 6, [{2, 1, :exact}])
      reader = holed_read_fun(store, [{2, 1, :exact}])

      assert {:ok, records, {0, 6}, [skip]} = Broker.read_consume(broker, root_id, {0, 0}, 100, reader)
      assert Enum.map(records, & &1.value) == ~w(v0 v1 v3 v4 v5)

      assert skip == %Skip{
               range_id: root_id,
               source_range_id: root_id,
               from: 2,
               offsets: 1,
               origin: :cursor,
               source: :self,
               cause: :lost,
               bound: :exact
             }

      assert Skip.span(skip) == :exact
    end

    test "a cursor inside a lost stretch moves past it with a skip from where it stood", %{store: store} do
      lost = [{1, 3, :exact}]
      {broker, root_id} = sealed_with_lost(store, 6, lost)

      assert {:ok, [%{value: "v4"}, %{value: "v5"}], {0, 6}, [skip]} =
               Broker.read_consume(broker, root_id, {0, 2}, 100, holed_read_fun(store, lost))

      assert %Skip{from: 2, offsets: 2, cause: :lost} = skip
    end

    test "a page full before a lost stretch stops there, and the next one reports it", %{store: store} do
      lost = [{2, 1, :exact}]
      {broker, root_id} = sealed_with_lost(store, 6, lost)
      reader = holed_read_fun(store, lost)

      assert {:ok, [_, _], {0, 2}, []} = Broker.read_consume(broker, root_id, {0, 0}, 2, reader)

      assert {:ok, [%{value: "v3"}], {0, 4}, [%Skip{from: 2, cause: :lost}]} =
               Broker.read_consume(broker, root_id, {0, 2}, 1, reader)
    end

    test "a lost stretch counted as a ceiling is reported as one", %{store: store} do
      lost = [{4, 10, :upper_bound}]
      {broker, root_id} = sealed_with_lost(store, 14, lost, 4)

      assert {:ok, records, {0, 14}, [skip]} =
               Broker.read_consume(broker, root_id, {0, 0}, 100, holed_read_fun(store, lost))

      assert Enum.map(records, & &1.value) == ~w(v0 v1 v2 v3)
      assert %Skip{from: 4, offsets: 10, cause: :lost, bound: :upper_bound} = skip
      assert Skip.span(skip) == :upper_bound
    end

    test "the backlog does not count a stretch declared lost", %{store: store} do
      lost = [{1, 2, :exact}, {4, 10, :upper_bound}]
      {broker, root_id} = sealed_with_lost(store, 14, lost, 4)
      view = ReadView.new(broker, [root_id])

      assert Broker.consume_backlog(view, root_id, {0, 0}) == 2
      assert Broker.consume_backlog(view, root_id, {0, 2}) == 1
      assert Broker.consume_backlog(view, root_id, {0, 3}) == 1
      assert Broker.consume_backlog(view, root_id, {0, 5}) == 0
    end

    test "an ancestor that ends in a lost stretch reports it before the reader moves on", %{store: store} do
      lost = [{3, 10, :upper_bound}]
      {broker, root_id} = sealed_with_lost(store, 13, lost, 3)
      {broker, {:ok, left_id, _right_id}} = Broker.split_range(broker, root_id)

      assert {:ok, _records, _cursor, skips} =
               Broker.read_consume(broker, left_id, :start, 100, holed_read_fun(store, lost))

      assert [%Skip{source_range_id: ^root_id, source: :ancestor, from: 3, offsets: 10, cause: :lost}] = skips
    end

    test "the backlog does not count what a reader is never served", %{store: store} do
      {broker, root_id} = broker_with_topic()
      broker = produce_durable(broker, store, "events", for(i <- 0..4, do: record("v#{i}", "k#{i}")))
      assert Broker.consume_backlog(ReadView.new(broker, [root_id]), root_id, {0, 0}) == 5

      broker = purge(broker, "events", %{root_id => 3})
      view = ReadView.new(broker, [root_id])
      assert ReadView.logical_start(view, root_id) == 3
      assert Broker.consume_backlog(view, root_id, {0, 0}) == 2
      assert Broker.consume_backlog(view, root_id, {0, 4}) == 1
    end

    test "the physical read is not clamped (it is no consumer's path)", %{store: store} do
      {broker, root_id} = one_record_segments(store, 3)
      broker = purge(broker, "events", %{root_id => 2})
      assert {:ok, [%{value: "v0"} | _]} = Broker.read(broker, root_id, 0, 100, read_fun(store))
    end

    test "never moves backward, and an equal start is a no-op", %{store: store} do
      {broker, root_id} = one_record_segments(store, 3)
      broker = purge(broker, "events", %{root_id => 2})

      assert {_broker, {:ok, %{^root_id => {2, 2}}}} = Broker.set_range_starts(broker, "events", %{root_id => 1})
      assert {_broker, {:ok, %{^root_id => {2, 2}}}} = Broker.set_range_starts(broker, "events", %{root_id => 2})
    end

    test "a start past the durable end is refused, inside the active segment up to it is accepted",
         %{store: store} do
      {broker, root_id} = broker_with_topic()
      # planned and replicated, but not yet answered as stored: the offsets are reserved, not durable
      {broker, {:ok, placements}} = produce(broker, store, "events", for(i <- 0..4, do: record("v#{i}", "k#{i}")))
      assert [%{state: :active}] = segments(broker, root_id)
      assert Broker.range_end(broker, root_id) == 5

      # a produce in flight can fail and be sealed below its reservation, whose offsets the next produce
      # takes again: a start inside the reservation would hide those acknowledged records
      assert {^broker, {:error, :start_past_end}} = Broker.set_range_starts(broker, "events", %{root_id => 3})

      broker = Broker.mark_durable(broker, placements)
      assert {^broker, {:error, :start_past_end}} = Broker.set_range_starts(broker, "events", %{root_id => 6})
      assert {_broker, {:ok, %{^root_id => {0, 5}}}} = Broker.set_range_starts(broker, "events", %{root_id => 5})
    end

    test "a range the broker does not know is left to the control plane to refuse" do
      {broker, _root_id} = broker_with_topic()

      assert {_broker, {:error, :no_such_range}} =
               Broker.set_range_starts(broker, "events", %{{"events", 99} => 1})

      assert {_broker, {:error, :no_such_range}} = Broker.set_range_starts(broker, "events", %{:bogus => 1})
    end

    test "a view taken before a purge is clamped by it on its next read, not only by a new view",
         %{store: store} do
      # A consume stream reads page after page from the view it holds until it catches up; the start a
      # purge publishes reaches those reads at once.
      {broker, root_id} = one_record_segments(store, 5)
      view = ReadView.new(broker, [root_id])
      assert ReadView.logical_start(view, root_id) == 0

      broker = purge(broker, "events", %{root_id => 3})
      assert ReadView.logical_start(view, root_id) == 3

      assert {:ok, [%{value: "v3"}, %{value: "v4"}], {0, 5}, [%Skip{from: 1, offsets: 2, cause: :purged}]} =
               Broker.read_consume_view(view, root_id, {0, 1}, 100, read_fun(store))

      assert broker.starts_table != nil
    end

    test "a re-seed publishes the starts the control plane holds, and drops the ones it no longer has",
         %{store: store} do
      {purged, root_id} = one_record_segments(store, 3)
      purged = purge(purged, "events", %{root_id => 2})

      # another frontend: its cache learns the purge only from the re-seed
      {other, ^root_id} = broker_with_topic()
      stale = ReadView.new(other, [root_id])
      other = other |> Broker.put_cache(purged.dsrsm) |> Broker.replay_journal([])
      assert ReadView.logical_start(stale, root_id) == 2

      # the topic gone from the control plane (deleted, or moved away by a split): its start goes too,
      # since a topic created again under the name reuses the range ids
      {fresh, _other_root} = broker_with_topic("other_topic_only")
      _other = other |> Broker.put_cache(fresh.dsrsm) |> Broker.replay_journal([])
      assert ReadView.logical_start(stale, root_id) == 0
    end

    test "a re-seed read before a local purge does not take the purge's start back out of the table",
         %{store: store} do
      # The reconcile installs a read taken before the commands this broker applied since, then replays
      # them (`Malachi.BrokerServer`): the start must be published again after the replay.
      {broker, root_id} = one_record_segments(store, 3)
      broker = Broker.journal(broker)
      view = ReadView.new(broker, [root_id])
      before_purge = broker.dsrsm

      broker = purge(broker, "events", %{root_id => 2})
      {journaled, broker} = Broker.take_journal(broker)

      # Not for a moment either: a reader in another process can look between the two steps.
      reseeded = Broker.put_cache(broker, before_purge)
      assert ReadView.logical_start(view, root_id) == 2

      _broker = Broker.replay_journal(reseeded, journaled)
      assert ReadView.logical_start(view, root_id) == 2
    end

    test "a view with no published table clamps by the starts it was built with" do
      assert ReadView.logical_start(%ReadView{starts: %{{"t", 0} => 4}}, {"t", 0}) == 4
      assert ReadView.logical_start(%ReadView{}, {"t", 0}) == 0
    end

    test "a view outliving the broker that published its starts falls back to its own" do
      parent = self()

      {owner, monitor} =
        spawn_monitor(fn ->
          {broker, root_id} = broker_with_topic()
          send(parent, {:view, ReadView.new(broker, [root_id]), root_id})
        end)

      assert_receive {:view, view, root_id}
      # the owner exited, and its table with it
      assert_receive {:DOWN, ^monitor, :process, ^owner, :normal}
      assert ReadView.logical_start(view, root_id) == 0
    end

    test "a range whose horizon or end a recovery has not learned refuses the purge, to be retried",
         %{store: store} do
      {restarted, root_id} = restarted_with_records(store)
      waiting = Broker.await_horizon(restarted, root_id, 2)

      assert {^waiting, {:error, :metadata_unavailable}} = Broker.set_range_starts(waiting, "events", %{root_id => 1})

      assert {^waiting, {:error, :metadata_unavailable}} =
               Broker.purge(waiting, "events", {:position, Position.encode(root_id, {0, 1})})

      unrecovered = Broker.seed_unrecovered_range(%{restarted | offsets: %{}}, root_id, 1)
      assert Broker.unrecovered?(unrecovered, root_id)
      assert {_, {:error, :metadata_unavailable}} = Broker.set_range_starts(unrecovered, "events", %{root_id => 1})

      vouched = Broker.seed_durable(waiting, root_id, 2)
      assert {_, {:ok, %{^root_id => {0, 1}}}} = Broker.set_range_starts(vouched, "events", %{root_id => 1})
    end

    test "the backlog of a reader still in an ancestor leaves out a later source's purged records",
         %{store: store} do
      {broker, root_id} = one_record_segments(store, 4)
      broker = seal_active(broker, store, root_id)
      {broker, {:ok, left_id, _right_id}} = Broker.split_range(broker, root_id)
      broker = produce_durable(broker, store, "events", for(i <- 0..31, do: record("c#{i}", "c#{i}")))
      own = Broker.range_end(broker, left_id)
      assert own > 0, "no record of the batch routed to the left child"

      before = Broker.consume_backlog(ReadView.new(broker, [left_id]), left_id, {0, 1})
      broker = purge(broker, "events", %{left_id => own})
      # the reader is in the root (source 0); the left child (source 1) is a later source, purged whole
      assert Broker.consume_backlog(ReadView.new(broker, [left_id]), left_id, {0, 1}) == before - own
    end

    property "no read returns an offset below the start, and every offset is delivered or skipped once" do
      check all(
              count <- integer(2..10),
              deleted <- list_of(boolean(), length: 10),
              point <- integer(0..11),
              page <- integer(1..4),
              max_runs: 80
            ) do
        {:ok, store} = FakeSegmentStore.start_link()
        {broker, root_id} = one_record_segments(store, count)
        {broker, {:ok, _placements}} = produce(broker, store, "events", [record("tail", "tail")])

        expired =
          segments(broker, root_id) |> Enum.filter(&(&1.start_offset < count and Enum.at(deleted, &1.start_offset)))

        broker = delete_segments(broker, expired)
        point = min(point, count + 1)
        broker = purge(broker, "events", %{root_id => point})

        {delivered, skipped} = drain(broker, store, root_id, page)
        offsets_of = fn skips -> Enum.flat_map(skips, &Enum.to_list(&1.from..(&1.from + &1.offsets - 1)//1)) end
        {purged, removed} = Enum.split_with(skipped, &(&1.cause == :purged))

        assert Enum.all?(delivered, &(&1 >= point)), "a record below the logical start was served"
        assert Enum.sort(delivered ++ offsets_of.(skipped)) == Enum.to_list(0..count)

        # by position: everything below the start is purged, every expired offset at or above it is expired
        assert Enum.sort(offsets_of.(purged)) == Enum.to_list(0..(point - 1)//1)

        assert Enum.sort(offsets_of.(removed)) ==
                 expired |> Enum.map(& &1.start_offset) |> Enum.filter(&(&1 >= point))

        Agent.stop(store)
      end
    end

    test "purge/3 by time moves each range to the end of its segments sealed by then", %{store: store} do
      {broker, root_id} = one_record_segments(store, 3)
      sealed_end = segments(broker, root_id) |> Enum.filter(&(&1.state == :sealed)) |> Broker.last_sealed_end()
      assert sealed_end > 0

      # every seal in these tests is recorded at 1_000
      assert {^broker, {:ok, %{}}} = Broker.purge(broker, "events", {:before, 999})
      assert {broker, {:ok, %{^root_id => {0, ^sealed_end}}}} = Broker.purge(broker, "events", {:before, 1_000})
      # a second purge to the same point moves nothing and submits nothing
      assert {^broker, {:ok, %{}}} = Broker.purge(broker, "events", {:before, 1_000})
    end

    test "purge/4 hands the plan to its callback before submitting, and only when something moves", %{store: store} do
      {broker, root_id} = one_record_segments(store, 4)
      parent = self()
      announce = fn plan -> send(parent, {:plan, plan}) end

      # nothing to move: no plan
      assert {^broker, {:ok, %{}}} = Broker.purge(broker, "events", {:before, 999}, announce)
      refute_received {:plan, _}

      token = Position.encode(root_id, {0, 2})
      assert {broker, {:ok, %{^root_id => {0, 2}}}} = Broker.purge(broker, "events", {:position, token}, announce)
      assert_received {:plan, plan}
      assert plan == %{root_id => {0, 2}}

      # the plan's "from" is the start the frontend sees, so a second purge plans from 2
      token = Position.encode(root_id, {0, 3})
      assert {_broker, {:ok, %{^root_id => {2, 3}}}} = Broker.purge(broker, "events", {:position, token}, announce)
      assert_received {:plan, %{^root_id => {2, 3}}}
    end

    test "purge/4 announces the plan even when the submission is refused after it", %{store: store} do
      {broker, root_id} = one_record_segments(store, 4)
      parent = self()
      token = Position.encode(root_id, {0, 99})

      assert {_broker, {:error, :start_past_end}} =
               Broker.purge(broker, "events", {:position, token}, fn plan -> send(parent, {:plan, plan}) end)

      assert_received {:plan, %{^root_id => {0, 99}}}
    end

    test "purge/3 by position moves the issuing range up to it", %{store: store} do
      {broker, root_id} = one_record_segments(store, 4)
      token = Position.encode(root_id, {0, 2})

      assert {broker, {:ok, %{^root_id => {0, 2}}}} = Broker.purge(broker, "events", {:position, token})

      assert {:ok, [%{value: "v2"} | _], _cursor, _skips} =
               Broker.read_consume(broker, root_id, :start, 100, read_fun(store))
    end

    test "purge/3 refuses a position inside an ancestor, of another topic, or of an unknown range",
         %{store: store} do
      {broker, root_id} = one_record_segments(store, 3)
      broker = seal_active(broker, store, root_id)
      {broker, {:ok, left_id, _right_id}} = Broker.split_range(broker, root_id)

      assert {_, {:error, :cursor_in_ancestor}} =
               Broker.purge(broker, "events", {:position, Position.encode(left_id, {0, 1})})

      assert {_, {:error, :invalid_position}} =
               Broker.purge(broker, "events", {:position, Position.encode({"other", 1}, {1, 1})})

      assert {_, {:error, :invalid_position}} =
               Broker.purge(broker, "events", {:position, Position.encode({"events", 99}, {0, 1})})

      assert {_, {:error, :invalid_position}} =
               Broker.purge(broker, "events", {:position, Position.encode(left_id, {2, 1})})

      assert {_, {:error, :invalid_position}} = Broker.purge(broker, "events", {:position, "garbage"})

      # a forged offset past the range's end is refused by the live check
      assert {_, {:error, :start_past_end}} =
               Broker.purge(broker, "events", {:position, Position.encode(left_id, {1, 50})})
    end

    test "purge/3 by group purges what the group read, through the lineage", %{store: store} do
      {broker, root_id} = one_record_segments(store, 4)
      broker = seal_active(broker, store, root_id)
      {broker, {:ok, left_id, right_id}} = Broker.split_range(broker, root_id)

      # nothing committed: nothing read, nothing purged
      assert {^broker, {:ok, %{}}} = Broker.purge(broker, "events", {:group, "g"})

      {broker, :ok} = Broker.commit_offset(broker, "g", "events", %{left_id => {0, 3}, right_id => {0, 1}}, 0)
      assert {broker, {:ok, %{^root_id => {0, 1}}}} = Broker.purge(broker, "events", {:group, "g"})

      {broker, :ok} = Broker.commit_offset(broker, "g", "events", %{right_id => {0, 2}}, 0)
      assert {_broker, {:ok, %{^root_id => {1, 2}}}} = Broker.purge(broker, "events", {:group, "g"})
    end

    test "purge/3 refuses an unknown topic and a malformed point" do
      {broker, _root_id} = broker_with_topic()

      assert {^broker, {:error, :no_such_topic}} = Broker.purge(broker, "ghost", {:before, 1})
      assert {^broker, {:error, :invalid_purge_point}} = Broker.purge(broker, "events", {:before, -1})
      assert {^broker, {:error, :invalid_purge_point}} = Broker.purge(broker, "events", {:group, ""})
      assert {^broker, {:error, :invalid_purge_point}} = Broker.purge(broker, "events", :everything)
    end
  end

  describe "view_epoch/1 (when a reader's view of a range must be sent again)" do
    # The oracle: whenever an operation leaves the epoch where it was, every view of every range of the
    # topic, all but the range's own end (which each wake sets), is what it was before. A change the
    # epoch missed fails here instead of leaving a consume stream on a stale view.
    property "an unmoved epoch means an unchanged view of every range" do
      index = StreamData.integer(0..5)
      offset = StreamData.integer(0..40)
      keys = StreamData.list_of(StreamData.integer(0..63), min_length: 1, max_length: 6)

      op =
        StreamData.one_of([
          StreamData.tuple({StreamData.constant(:produce), keys}),
          StreamData.tuple({StreamData.constant(:produce_only), keys}),
          StreamData.tuple({StreamData.constant(:seal), index}),
          StreamData.tuple({StreamData.constant(:split), index}),
          StreamData.tuple({StreamData.constant(:merge), index}),
          StreamData.tuple({StreamData.constant(:delete), index}),
          StreamData.tuple({StreamData.constant(:seed), index, offset, StreamData.integer(0..5)}),
          StreamData.tuple({StreamData.constant(:unreachable), index, StreamData.integer(0..5)}),
          StreamData.tuple({StreamData.constant(:await_horizon), index, offset}),
          StreamData.tuple({StreamData.constant(:seed_durable), index, offset}),
          StreamData.tuple({StreamData.constant(:adopt), index, offset}),
          StreamData.tuple({StreamData.constant(:remote), StreamData.member_of([:seal, :split, :delete]), index}),
          StreamData.tuple({StreamData.constant(:fence), index}),
          StreamData.constant(:open_group)
        ])

      one_record = Record.encoded_size(record("v0", "k0"))

      check all(ops <- StreamData.list_of(op, min_length: 1, max_length: 25), max_runs: 200) do
        # a store per run: segment ids repeat from run to run, and a seal one run left would change the next
        {:ok, store} = FakeSegmentStore.start_link()
        {broker, _root_id} = broker_with_topic("events", 2, segment_max_bytes: 3 * one_record)

        Enum.reduce(ops, broker, fn op, before ->
          after_op = apply_view_op(before, store, op)

          if Broker.view_epoch(after_op) == Broker.view_epoch(before) do
            for range_id <- topic_range_ids(before) ++ topic_range_ids(after_op) do
              assert base_view(after_op, range_id) == base_view(before, range_id),
                     "#{inspect(op)} changed the view of #{inspect(range_id)} and left the epoch"
            end
          end

          after_op
        end)

        Agent.stop(store)
      end
    end

    test "a produce that lifts a range's recovery mark moves the epoch", %{store: store} do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v0", "k0")])
      %{id: segment_id} = broker.segments[root_id]

      # after a restart a range waits for a recovery, and the first produce's answer is what lifts it
      marked = %{broker | unrecovered: Map.put(broker.unrecovered, root_id, true)}
      assert ReadView.unrecovered?(ReadView.new(marked, [root_id]), root_id)

      adopted = Broker.adopt_offsets(marked, root_id, segment_id, 0)
      refute ReadView.unrecovered?(ReadView.new(adopted, [root_id]), root_id)
      assert Broker.view_epoch(adopted) > Broker.view_epoch(marked)
    end

    test "a produce on a range nobody recovers leaves the epoch where it was", %{store: store} do
      {broker, _root_id} = broker_with_topic()
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v0", "k0")])
      epoch = Broker.view_epoch(broker)

      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v1", "k1")])
      assert Broker.view_epoch(broker) == epoch
    end
  end

  defp topic_range_ids(broker),
    do: broker.dsrsm |> DSRSM.ranges_of_topic("events") |> Enum.map(& &1.id) |> Enum.sort()

  defp base_view(broker, range_id) do
    view = ReadView.new(broker, [range_id])
    %{view | ends: Map.delete(view.ends, range_id)}
  end

  defp pick(broker, index) do
    case topic_range_ids(broker) do
      [] -> nil
      ids -> Enum.at(ids, rem(index, length(ids)))
    end
  end

  defp records_for(keys), do: Enum.map(keys, &record("v#{&1}", "k#{&1}"))

  defp apply_view_op(broker, store, {:produce, keys}) do
    broker = broker |> produce_only(store, "events", records_for(keys)) |> elem(0)
    Enum.reduce(Broker.due_rolls(broker), broker, &view_seal(&2, store, &1))
  end

  defp apply_view_op(broker, store, {:produce_only, keys}),
    do: broker |> produce_only(store, "events", records_for(keys)) |> elem(0)

  defp apply_view_op(broker, store, {:seal, index}),
    do: view_seal_active(broker, store, pick(broker, index))

  defp apply_view_op(broker, store, {:split, index}) do
    range_id = pick(broker, index)
    broker = view_seal_active(broker, store, range_id)

    case Broker.split_range(broker, range_id) do
      {broker, {:ok, _left, _right}} -> broker
      {broker, {:error, _reason}} -> broker
    end
  end

  defp apply_view_op(broker, store, {:merge, index}) do
    case broker.dsrsm |> DSRSM.active_ranges_of_topic("events") |> Enum.map(& &1.id) |> Enum.sort() do
      [_, _ | _] = ids ->
        first = rem(index, length(ids) - 1)
        [a, b] = Enum.slice(ids, first, 2)
        broker = Enum.reduce([a, b], broker, &view_seal_active(&2, store, &1))

        case Broker.merge_ranges(broker, a, b) do
          {broker, {:ok, _child}} -> broker
          {broker, {:error, _reason}} -> broker
        end

      _fewer ->
        broker
    end
  end

  defp apply_view_op(broker, _store, {:delete, index}) do
    case Enum.filter(segments(broker, pick(broker, index)), &(&1.state == :sealed)) do
      [oldest | _] -> broker |> Broker.delete_segment(oldest.id) |> elem(0)
      [] -> broker
    end
  end

  defp apply_view_op(broker, _store, {:seed, index, next, seq}),
    do: Broker.seed_range_state(broker, pick(broker, index), next, seq)

  defp apply_view_op(broker, _store, {:unreachable, index, seq}),
    do: Broker.seed_unrecovered_range(broker, pick(broker, index), seq)

  defp apply_view_op(broker, _store, {:await_horizon, index, recovered_end}),
    do: Broker.await_horizon(broker, pick(broker, index), recovered_end)

  defp apply_view_op(broker, _store, {:seed_durable, index, offset}),
    do: Broker.seed_durable(broker, pick(broker, index), offset)

  defp apply_view_op(broker, _store, {:adopt, index, last}) do
    range_id = pick(broker, index)

    case Map.get(broker.segments, range_id) do
      %{id: segment_id} -> Broker.adopt_offsets(broker, range_id, segment_id, last)
      nil -> broker
    end
  end

  # Another node fences the range's active segment in the store and this broker has not learned its seal
  # yet: its next produce there is refused with where the segment ends (`Malachi.Broker.forget_sealed/4`).
  defp apply_view_op(broker, store, {:fence, index}) do
    case Enum.find(segments(broker, pick(broker, index)), &(&1.state == :active)) do
      nil ->
        broker

      active ->
        [primary | _] = active.replica_set
        _ = FakeSegmentStore.seal(store, primary, active.id, active.start_offset)
        broker
    end
  end

  # Another node changes the metadata, from what this broker holds, and this broker learns it the way a
  # reconcile does: the read installed, the journal replayed, the segments it no longer leads dropped.
  defp apply_view_op(broker, store, {:remote, change, index}) do
    case remote_change(broker, store, change, pick(broker, index)) do
      nil -> broker
      dsrsm -> refresh(broker, dsrsm)
    end
  end

  defp apply_view_op(broker, _store, :open_group), do: broker |> Broker.open_group("g", "events") |> elem(0)

  # A failover's seal of the range's active segment: the store is fenced where it holds the records.
  defp remote_change(broker, store, :seal, range_id) do
    case Enum.find(segments(broker, range_id), &(&1.state == :active)) do
      nil ->
        nil

      active ->
        [primary | _] = active.replica_set

        case FakeSegmentStore.seal(store, primary, active.id, active.start_offset) do
          {:ok, end_offset, bytes} ->
            command = Metadata.seal_command(active, end_offset, bytes, 1_000)
            broker.dsrsm |> DSRSM.command("events", command) |> elem(0)

          {:error, _reason} ->
            nil
        end
    end
  end

  defp remote_change(broker, _store, :split, range_id) do
    case Broker.split_range(broker, range_id) do
      {split, {:ok, _left, _right}} -> split.dsrsm
      {_broker, {:error, _reason}} -> nil
    end
  end

  defp remote_change(broker, _store, :delete, range_id) do
    case Enum.filter(segments(broker, range_id), &(&1.state == :sealed)) do
      [oldest | _] -> broker |> Broker.delete_segment(oldest.id) |> elem(0) |> Map.fetch!(:dsrsm)
      [] -> nil
    end
  end

  # What `Malachi.BrokerServer` does with a metadata read on a reconcile.
  defp refresh(broker, dsrsm) do
    {journaled, broker} = Broker.take_journal(broker)

    broker
    |> Broker.put_cache(dsrsm)
    |> Broker.replay_journal(journaled)
    |> Broker.drop_stale_active_segments()
  end

  # `seal_active/3` and its fence, taking a refusal as the broker left: another node may have fenced the
  # segment first, and its seal is then the one the metadata records.
  defp view_seal_active(broker, store, range_id) do
    case Broker.active_roll(broker, range_id) do
      :none -> broker
      roll -> view_seal(broker, store, roll)
    end
  end

  defp view_seal(broker, store, roll) do
    with {:ok, end_offset, bytes} <- FakeSegmentStore.seal(store, roll.primary, roll.segment_id, roll.start_offset),
         {broker, :ok} <- Broker.record_seal(broker, roll, end_offset, bytes, 1_000) do
      broker
    else
      {broker, {:error, _reason}} -> broker
      {:error, _reason} -> broker
    end
  end

  describe "merge" do
    test "merges buddy ranges back into one active child", %{store: store} do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, left_id, right_id}} = Broker.split_range(broker, root_id)
      {broker, {:ok, child_id}} = Broker.merge_ranges(broker, left_id, right_id)

      records = for index <- 0..9, do: record("v#{index}", "k#{index}")
      {_broker, {:ok, placements}} = produce(broker, store, "events", records)

      # the merged child covers the whole keyspace again, so all records route to it
      assert Map.keys(placements) == [child_id]
    end

    test "merge is metadata-only: the caller fences both parents first", %{store: store} do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, left_id, right_id}} = Broker.split_range(broker, root_id)

      records = for index <- 0..29, do: record("v#{index}", "k#{index}")
      {broker, {:ok, _placements}} = produce(broker, store, "events", records)

      # The merge is REFUSED while either parent still has a write head, for the same reason a split is:
      # it would seal the ranges and leave their segments open, and a merged child reads BOTH parents
      # ahead of itself, so a later append to either one reads ahead of records the child already holds.
      assert {^broker, {:error, :active_segment_exists}} = Broker.merge_ranges(broker, left_id, right_id)

      for parent_id <- [left_id, right_id] do
        assert Enum.any?(segments(broker, parent_id), &(&1.state == :active))
      end

      broker = Enum.reduce([left_id, right_id], broker, &seal_active(&2, store, &1))
      {broker, {:ok, _child_id}} = Broker.merge_ranges(broker, left_id, right_id)

      for parent_id <- [left_id, right_id] do
        assert Enum.all?(segments(broker, parent_id), &(&1.state == :sealed))
      end
    end
  end

  describe "rolls and fenced seals" do
    # A command_fun that records every command it sees (and applies it), so a test can assert that a
    # threshold crossing emits NOTHING to the control plane.
    defp recording_command_fun(owner) do
      fn dsrsm, topic, command ->
        send(owner, {:command, command})
        DSRSM.command(dsrsm, topic, command)
      end
    end

    defp commands_seen do
      receive do
        {:command, command} -> [command | commands_seen()]
      after
        0 -> []
      end
    end

    defp one_record_topic(store, opts \\ []) do
      one_record = Record.encoded_size(record("v0", "k0"))

      broker_with_topic("events", 4, Keyword.put(opts, :segment_max_bytes, one_record))
      |> then(fn {broker, root_id} -> {broker, root_id, store} end)
    end

    test "crossing the byte threshold requests a roll and emits no metadata command", %{store: store} do
      one_record = Record.encoded_size(record("v0", "k0"))

      {broker, root_id} =
        broker_with_topic("events", 4,
          segment_max_bytes: one_record,
          command_fun: recording_command_fun(self())
        )

      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v0", "k0")])

      assert [%{range_id: ^root_id, segment_id: {^root_id, 0}, primary: :primary, start_offset: 0}] =
               Broker.due_rolls(broker)

      # The segment is still the write head as far as the control plane is concerned, and no seal
      # command was routed: the length is not knowable yet, so nothing is claimed.
      assert [%{state: :active, length: nil}] = segments(broker, root_id)
      refute Enum.any?(commands_seen(), &match?({:seal_segment, _, _, _, _}, &1))
    end

    test "a produce into a range that owes a roll still succeeds in the same segment", %{store: store} do
      # The roll is a REQUEST, not a barrier. A design that closed the segment at decision time would
      # stall every write until the fence answered; here whatever lands meanwhile is inside the end the
      # fence eventually reports.
      {broker, root_id, store} = one_record_topic(store)
      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v0", "k0")])
      assert [_roll] = Broker.due_rolls(broker)

      assert {broker, {:ok, %{^root_id => {1, 1}}}} = produce_only(broker, store, "events", [record("v1", "k1")])
      assert [%{id: {^root_id, 0}, state: :active}] = segments(broker, root_id)

      # And the fence then covers both records, not just the one that tripped the threshold.
      broker = settle(broker, store)
      assert [%{id: {^root_id, 0}, state: :sealed, length: 2}] = segments(broker, root_id)
    end

    test "a roll stays owed until record_seal/5 succeeds, and survives a dropped cache entry", %{store: store} do
      {broker, root_id, store} = one_record_topic(store)
      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v0", "k0")])
      [roll] = Broker.due_rolls(broker)

      # The cache entry is what a metadata refresh or a rival's seal can take away; the roll must not go
      # with it, or the fence would be owed with no segment id, primary or start offset to name it.
      broker = %{broker | segments: %{}}
      assert Broker.due_rolls(broker) == [roll]

      {broker, :ok} = Broker.record_seal(broker, roll, 1, 7, 1_000)
      assert Broker.due_rolls(broker) == []
      assert [%{id: {^root_id, 0}, state: :sealed, length: 1, byte_size: 7}] = segments(broker, root_id)
    end

    test "record_seal/5 sets the range counter to the fence's end, above the local one", %{store: store} do
      # A peer interleaved on this range and this frontend never adopted its offsets, so the fence
      # answers ABOVE the local counter. Jumping forward is what `adopt_offsets/4` would have done.
      {broker, root_id, store} = one_record_topic(store)
      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v0", "k0")])
      [roll] = Broker.due_rolls(broker)

      {broker, :ok} = Broker.record_seal(broker, roll, 9, 0, 1_000)
      assert broker.offsets[root_id] == 9
      assert [%{state: :sealed, length: 9}] = segments(broker, root_id)
    end

    test "record_seal/5 rewinds the range counter when the fence answers below it", %{store: store} do
      # The assertion that would have caught the wedge. Offsets reserved for a batch the fence refused,
      # or one that never reached the primary, are BURNED, so the local counter sits above the fence's
      # end. Opening the next segment there would be rejected by the tiling rule and the range would
      # stop taking writes for good; `max` would have preserved exactly that bug.
      {broker, root_id, store} = one_record_topic(store)
      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v0", "k0")])
      [roll] = Broker.due_rolls(broker)

      broker = %{broker | offsets: %{root_id => 5}}
      {broker, :ok} = Broker.record_seal(broker, roll, 1, 0, 1_000)

      assert broker.offsets[root_id] == 1
      assert [%{state: :sealed, length: 1}] = segments(broker, root_id)

      # And the successor registers at the fenced end with no :segment_overlap.
      assert {broker, {:ok, %{^root_id => {1, 1}}}} = produce_only(broker, store, "events", [record("v1", "k1")])
      assert Enum.map(segments(broker, root_id), & &1.start_offset) == [0, 1]
    end

    test "record_seal/5 converges on the winner's length when the segment is already sealed", %{store: store} do
      # A roll fence racing a failover seal. Overwriting would move an edge a successor may already have
      # registered at, so the loser adopts the winner's number instead of wedging.
      {broker, root_id, store} = one_record_topic(store)
      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v0", "k0")])
      [roll] = Broker.due_rolls(broker)

      broker = Broker.apply_heal(broker, [{:seal_segment, {root_id, 0}, 1, 3, 500}])

      # The heal already cleared this frontend's roll, so re-recording is the late fence arriving on a
      # broker that still owes it: put it back and let the conflict decide.
      broker = %{broker | rolling: %{root_id => roll}}

      assert {broker, :ok} = Broker.record_seal(broker, roll, 4, 99, 1_000)
      assert Broker.due_rolls(broker) == []
      assert [%{state: :sealed, length: 1, byte_size: 3, sealed_at: 500}] = segments(broker, root_id)
      assert broker.offsets[root_id] == 1
    end

    test "a heal seal that declares lost offsets evicts the active segment and seats the counter at its end",
         %{store: store} do
      {broker, root_id, store} = one_record_topic(store)
      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v0", "k0")])
      assert Map.has_key?(broker.segments, root_id)

      lost = [{1, 4, :upper_bound}]
      {broker, :ok} = Broker.apply_heal_reply(broker, [{:seal_segment, {root_id, 0}, 5, 3, 3, 500, lost}])

      refute Map.has_key?(broker.segments, root_id)
      assert broker.offsets[root_id] == 5
      assert [%{state: :sealed, length: 5, lost: ^lost}] = segments(broker, root_id)

      # Any other command of a heal goes to the control plane as it is.
      assert {broker, :ok} = Broker.apply_heal_reply(broker, [{:delete_segment, {root_id, 0}}])
      assert segments(broker, root_id) == []
    end

    test "a heal's seal that a control plane cannot take yet lands without the expiry", %{store: store} do
      older = fn dsrsm, topic, command ->
        shape = {elem(command, 0), tuple_size(command)}

        if shape in [seal_segment: 8, seal_blocked_segment: 9],
          do: {dsrsm, {:error, {:unsupported_command, shape, 21, 20}}},
          else: DSRSM.command(dsrsm, topic, command)
      end

      {broker, root_id} = broker_with_topic("events", 4, command_fun: older)
      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v0", "k0")])
      [open] = segments(broker, root_id)
      sizes = %{logical: 3, stored: 3, expiry: {:all, 9}}
      by_operator = Metadata.seal_blocked_command(open, hd(open.replica_set), 1, 1, sizes, 500)
      assert tuple_size(by_operator) == 9

      for seal <- [{:seal_segment, {root_id, 0}, 1, 3, 3, 500, [], {:all, 9}}, by_operator] do
        assert {broker, :ok} = Broker.apply_heal_reply(broker, [seal])
        assert [%{state: :sealed, length: 1, sealed_at: 500} = segment] = segments(broker, root_id)
        assert Metadata.expiry(segment) == :some
      end
    end

    test "record_seal/5 leaves the broker untouched when the command fails, and a retry succeeds", %{store: store} do
      failing =
        fn dsrsm, topic, command ->
          case {command, Process.get(:fail_seal, true)} do
            {{:seal_segment, _, _, _, _}, true} ->
              Process.put(:fail_seal, false)
              {dsrsm, {:error, :ra_timeout}}

            _other ->
              DSRSM.command(dsrsm, topic, command)
          end
        end

      one_record = Record.encoded_size(record("v0", "k0"))
      {broker, root_id} = broker_with_topic("events", 4, segment_max_bytes: one_record, command_fun: failing)
      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v0", "k0")])
      [roll] = Broker.due_rolls(broker)

      assert {unchanged, {:error, :ra_timeout}} = Broker.record_seal(broker, roll, 1, 0, 1_000)
      assert unchanged == broker
      assert Broker.due_rolls(unchanged) == [roll]

      assert {broker, :ok} = Broker.record_seal(unchanged, roll, 1, 0, 1_000)
      assert Broker.due_rolls(broker) == []
      assert [%{state: :sealed, length: 1}] = segments(broker, root_id)
    end

    test "fences_to_send/3 hands each owed roll out once, and again only after the retry window", %{store: store} do
      {broker, _root_id, store} = one_record_topic(store)
      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v0", "k0")])

      assert {broker, [%{fence_sent_at: 1_000} = roll]} = Broker.fences_to_send(broker, 1_000, 500)
      assert Broker.due_rolls(broker) == [roll]

      # In flight: the next produce that asks must not fan out a second fence for the same roll.
      assert Broker.fences_to_send(broker, 1_499, 500) == {broker, []}

      # A fence that went unanswered (a slow, mute or gone primary) is sent again once the window passes.
      assert {_broker, [%{fence_sent_at: 1_500}]} = Broker.fences_to_send(broker, 1_500, 500)
    end

    test "fences_to_send/3 has nothing to send when no roll is owed", %{store: store} do
      {broker, _root_id, _store} = one_record_topic(store)
      assert Broker.fences_to_send(broker, 0, 500) == {broker, []}
    end

    test "record_fence/5 seals at the fence's answer even after a refusal cleared the roll", %{store: store} do
      # The fence closed the store, a produce this frontend sent afterwards was refused, and the refusal
      # cleared the roll before the fence's answer arrived. Dropping that answer would leave the store fenced
      # under a segment the metadata still calls active, refusing every write to the range.
      {broker, root_id, store} = one_record_topic(store)
      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v0", "k0")])
      {broker, [roll]} = Broker.fences_to_send(broker, 0, 1_000)

      broker = Broker.forget_sealed(broker, root_id, roll.segment_id, 1)
      assert Broker.due_rolls(broker) == []

      assert {broker, :ok} = Broker.record_fence(broker, roll, 1, 42, 1_000)
      assert [%{state: :sealed, length: 1, byte_size: 42}] = segments(broker, root_id)
      assert broker.offsets[root_id] == 1
    end

    test "record_fence/5 leaves a segment someone else sealed alone and only clears the roll", %{store: store} do
      {broker, root_id, store} = one_record_topic(store)
      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v0", "k0")])
      {broker, [roll]} = Broker.fences_to_send(broker, 0, 1_000)

      broker = Broker.apply_heal(broker, [{:seal_segment, {root_id, 0}, 1, 3, 500}])
      broker = %{broker | rolling: %{root_id => roll}}

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {broker, :ok} = Broker.record_fence(broker, roll, 4, 99, 1_000)
          send(self(), {:recorded, broker})
        end)

      assert_received {:recorded, broker}
      # cleared without a seal of its own, and said, since a view behind the control plane's would leave an
      # orphaned fence here
      assert log =~ "the roll fence of segment #{inspect({root_id, 0})} landed and no seal was recorded for it"
      assert log =~ "already_sealed_here"
      assert Broker.due_rolls(broker) == []
      assert [%{state: :sealed, length: 1, byte_size: 3, sealed_at: 500}] = segments(broker, root_id)
    end

    test "record_fence/5 on a view that does not hold the segment clears the roll and says so", %{store: store} do
      {before, root_id, store} = one_record_topic(store)
      {broker, {:ok, _placements}} = produce_only(before, store, "events", [record("v0", "k0")])
      {_broker, [roll]} = Broker.fences_to_send(broker, 0, 1_000)

      # the view from before the segment was registered: the control plane it applies to answers no_such_segment
      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {cleared, :ok} = Broker.record_fence(before, roll, 1, 3, 1_000)
          assert Broker.due_rolls(cleared) == []
        end)

      assert log =~ "the roll fence of segment #{inspect({root_id, 0})} landed and no seal was recorded for it"
      assert log =~ "no_such_segment"
    end

    test "awaiting_fence?/5 holds from the send until the answer is recorded or the window passes", %{store: store} do
      {broker, root_id, store} = one_record_topic(store)
      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v0", "k0")])
      segment_id = {root_id, 0}

      refute Broker.awaiting_fence?(broker, root_id, segment_id, 0, 1_000)

      {broker, [roll]} = Broker.fences_to_send(broker, 0, 1_000)
      assert Broker.awaiting_fence?(broker, root_id, segment_id, 999, 1_000)
      refute Broker.awaiting_fence?(broker, root_id, segment_id, 1_000, 1_000)
      refute Broker.awaiting_fence?(broker, root_id, {root_id, 7}, 0, 1_000)

      # A refusal clears the roll but not the wait: that is the whole reason the two are kept apart.
      broker = Broker.forget_sealed(broker, root_id, segment_id, 1)
      assert Broker.awaiting_fence?(broker, root_id, segment_id, 10, 1_000)

      {recorded, :ok} = Broker.record_fence(broker, roll, 1, 0, 1_000)
      refute Broker.awaiting_fence?(recorded, root_id, segment_id, 10, 1_000)

      # A failed fence ends the wait too, and leaves the roll owed so the fence is sent again.
      forgotten = Broker.forget_fence(broker, roll)
      refute Broker.awaiting_fence?(forgotten, root_id, segment_id, 10, 1_000)

      # Forgetting names the segment: a failure for an older fence leaves a newer one awaited.
      assert Broker.forget_fence(broker, %{roll | segment_id: {root_id, 7}}) == broker
    end

    test "range_awaiting_fence/4 names a waiting range of the topic, or nil", %{store: store} do
      {broker, root_id, store} = one_record_topic(store)
      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v0", "k0")])

      assert Broker.range_awaiting_fence(broker, "events", 0, 1_000) == nil

      {broker, [roll]} = Broker.fences_to_send(broker, 0, 1_000)
      assert Broker.range_awaiting_fence(broker, "events", 500, 1_000) == root_id
      assert Broker.range_awaiting_fence(broker, "other", 500, 1_000) == nil
      assert Broker.range_awaiting_fence(broker, "events", 1_000, 1_000) == nil

      # An answer for a segment someone else already sealed clears the wait as well.
      broker = Broker.apply_heal(broker, [{:seal_segment, roll.segment_id, 1, 3, 500}])
      {broker, :ok} = Broker.record_fence(broker, roll, 1, 3, 1_000)
      assert Broker.range_awaiting_fence(broker, "events", 500, 1_000) == nil
    end

    test "forget_sealed/4 seats the frontend, and ignores a refusal naming an older segment", %{store: store} do
      {broker, root_id, store} = one_record_topic(store)
      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v0", "k0")])
      [roll] = Broker.due_rolls(broker)

      seated = Broker.forget_sealed(broker, root_id, {root_id, 0}, 1)
      refute Map.has_key?(seated.segments, root_id)
      assert Broker.due_rolls(seated) == []
      assert seated.offsets[root_id] == 1

      # A refusal from a segment this frontend has already moved past must not evict the open one.
      stale = Broker.forget_sealed(broker, root_id, {root_id, 99}, 42)
      assert stale.segments[root_id].id == {root_id, 0}
      assert Broker.due_rolls(stale) == [roll]
      assert stale.offsets[root_id] == 1
    end

    test "adopt_offsets/4 follows the primary only while the dispatch names the range's head", %{store: store} do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v0", "k0")])

      adopted = Broker.adopt_offsets(broker, root_id, {root_id, 0}, 41)
      assert adopted.offsets[root_id] == 42

      # An answer that arrives after the head was closed describes a segment that no longer owns the
      # range's end; moving the counter past the fenced edge is what wedges the next registration.
      closed = Broker.adopt_offsets(broker, root_id, {root_id, 7}, 41)
      assert closed.offsets[root_id] == 1
    end

    test "active_roll/2 names an open segment and answers :none otherwise", %{store: store} do
      {broker, root_id} = broker_with_topic()
      assert Broker.active_roll(broker, root_id) == :none

      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v0", "k0")])

      assert %{range_id: ^root_id, segment_id: {^root_id, 0}, primary: :primary, start_offset: 0} =
               Broker.active_roll(broker, root_id)
    end

    test "a seal command for the range's head clears the roll and seats the counter", %{store: store} do
      # How a failover seal performed on ANOTHER node unblocks a frontend caught mid-roll: without this
      # the frontend keeps re-fencing a segment somebody else already closed.
      {broker, root_id, store} = one_record_topic(store)
      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v0", "k0")])
      assert [_roll] = Broker.due_rolls(broker)

      broker = Broker.apply_heal(broker, [{:seal_segment, {root_id, 0}, 1, 5, 900}])

      assert Broker.due_rolls(broker) == []
      refute Map.has_key?(broker.segments, root_id)
      assert broker.offsets[root_id] == 1
    end

    test "a seal command for some other segment of the range leaves the counter alone", %{store: store} do
      {broker, root_id, store} = one_record_topic(store)
      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v0", "k0")])
      [roll] = Broker.due_rolls(broker)

      # A late or retried command naming a segment that is not this frontend's write head.
      broker = Broker.apply_heal(broker, [{:seal_segment, {root_id, 42}, 3, 0, 900}])

      assert Broker.due_rolls(broker) == [roll]
      assert broker.segments[root_id].id == {root_id, 0}
      assert broker.offsets[root_id] == 1
    end

    test "drop_stale_active_segments/1 evicts a segment the refreshed metadata reports sealed", %{store: store} do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v0", "k0")])

      # A genuinely active segment is left alone.
      assert Broker.drop_stale_active_segments(broker).segments[root_id].id == {root_id, 0}

      # The refresh a peer's seal produces: the metadata says sealed while this frontend still routes
      # produces at the segment. Level-triggered, so every node converges within one reconcile instead
      # of waiting for its store to refuse a batch.
      {dsrsm, :ok} = DSRSM.command(broker.dsrsm, "events", {:seal_segment, {root_id, 0}, 1, 4, 900})
      refreshed = Broker.drop_stale_active_segments(%{broker | dsrsm: dsrsm})

      refute Map.has_key?(refreshed.segments, root_id)
      assert refreshed.offsets[root_id] == 1
    end

    test "drop_stale_active_segments/1 takes the replica set the refreshed metadata holds for an active segment",
         %{store: store} do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v0", "k0")])
      %{replica_set: [cached_primary | _] = cached, bytes: bytes} = broker.segments[root_id]
      assert {:active, {^root_id, 0}, ^cached_primary} = Broker.stream_target(broker, root_id)

      # A healing pass on another node replaced the primary: the metadata names a new set while this
      # frontend still caches the one it registered, and would send its streams to a primary nobody names.
      replaced = [:replaced_primary | cached]
      {dsrsm, :ok} = DSRSM.command(broker.dsrsm, "events", {:set_segment_replicas, {root_id, 0}, replaced})
      refreshed = Broker.drop_stale_active_segments(%{broker | dsrsm: dsrsm})

      assert %{id: {^root_id, 0}, replica_set: ^replaced, bytes: ^bytes} = refreshed.segments[root_id]
      assert Broker.stream_target(refreshed, root_id) == {:active, {root_id, 0}, :replaced_primary}
    end

    test "a zero-length seal is stepped over rather than answered with :eof", %{store: store} do
      # Reachable on both seal paths now (a split or a failover on a segment registered and never
      # written). The zero-length segment shares its successor's start offset, so a read at that offset
      # can resolve to the one that serves nothing; before the tie-break it answered :eof and every
      # consumer of the range wedged there permanently.
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v0", "k0")])
      [roll] = [Broker.active_roll(broker, root_id)]

      # Fence answers 0: the segment was registered and nothing durable landed in it.
      {broker, :ok} = Broker.record_seal(broker, roll, 0, 0, 1_000)
      assert [%{state: :sealed, start_offset: 0, length: 0}] = segments(broker, root_id)

      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v1", "k1")])
      assert [%{length: 0, start_offset: 0}, %{state: :active, start_offset: 0}] = segments(broker, root_id)

      assert {:ok, [%{offset: 0, value: "v1"}]} = Broker.read(broker, root_id, 0, 100, read_fun(store))
    end
  end

  describe "the tiling invariant under interleaved produces and rolls" do
    # The invariant the 519-record bug violated, as a property rather than a fixture: whatever order
    # produces, primary-assigned adoptions and fenced seals arrive in, a range's segments must tile
    # `[0, next_offset)` exactly, and the counter must end on the last fence's answer.
    property "a range's segments tile its offsets with no gap and no overlap" do
      check all(steps <- list_of(step(), min_length: 1, max_length: 24), max_runs: 60) do
        {:ok, store} = FakeSegmentStore.start_link()
        one_record = Record.encoded_size(record("v0", "k0"))
        {broker, root_id} = broker_with_topic("events", 4, segment_max_bytes: 2 * one_record)

        broker = Enum.reduce(steps, broker, &apply_step(&1, &2, store, root_id))

        segs = segments(broker, root_id)
        starts = Enum.map(segs, & &1.start_offset)
        ends = Enum.map(segs, &(&1.start_offset + (&1.length || broker.offsets[root_id] - &1.start_offset)))

        assert starts == Enum.sort(starts), "segments must be registered in ascending offset order"

        # Each segment begins exactly where the previous one ended: no gap (records unreachable) and no
        # overlap (two segments handing out the same offset).
        assert Enum.drop(starts, 1) == Enum.drop(ends, -1)
        assert starts == [] or hd(starts) == 0
        assert ends == [] or List.last(ends) == Map.get(broker.offsets, root_id, 0)
      end
    end

    defp step do
      one_of([
        tuple({constant(:produce), integer(1..3)}),
        constant(:settle),
        tuple({constant(:adopt), integer(0..4)})
      ])
    end

    defp apply_step({:produce, count}, broker, store, _root_id) do
      records = for index <- 1..count, do: record("v#{index}", "k#{index}")

      case produce_only(broker, store, "events", records) do
        {broker, {:ok, _placements}} -> broker
        {broker, {:error, _reason}} -> broker
      end
    end

    defp apply_step(:settle, broker, store, _root_id), do: settle(broker, store)

    # A primary-assigned end arriving late for whatever segment the range currently heads, which is
    # what makes a frontend's counter and the store's true end diverge in the first place.
    defp apply_step({:adopt, ahead}, broker, _store, root_id) do
      case Map.get(broker.segments, root_id) do
        nil -> broker
        active -> Broker.adopt_offsets(broker, root_id, active.id, broker.offsets[root_id] + ahead)
      end
    end
  end

  describe "segments (data-plane lifecycle)" do
    test "the first produce registers an active segment with a placed replica set", %{store: store} do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v", "k")])

      assert [segment] = segments(broker, root_id)
      assert segment.id == {root_id, 0}
      assert segment.state == :active
      assert segment.start_offset == 0
      assert segment.replica_set == [:primary]
    end

    test "the replica set comes from Placement over the configured brokers", %{store: store} do
      brokers = [:a, :b, :c, :d]
      {broker, root_id} = broker_with_topic("events", 4, brokers: brokers, replication_factor: 3)
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v", "k")])

      assert [segment] = segments(broker, root_id)
      assert {:ok, segment.replica_set} == Placement.place(segment.id, brokers, 3)
      assert length(segment.replica_set) == 3
    end

    test "the active segment seals and rolls once it crosses :segment_max_bytes", %{store: store} do
      one_record = Record.encoded_size(record("value", "key"))
      {broker, root_id} = broker_with_topic("events", 4, segment_max_bytes: one_record)

      broker =
        Enum.reduce(0..2, broker, fn index, broker ->
          {broker, {:ok, _placements}} = produce(broker, store, "events", [record("value", "key#{index}")])
          broker
        end)

      segs = segments(broker, root_id)
      # three rolled segments, contiguous, each holding exactly one record
      assert Enum.map(segs, & &1.id) == [{root_id, 0}, {root_id, 1}, {root_id, 2}]
      assert Enum.map(segs, & &1.start_offset) == [0, 1, 2]
      assert Enum.all?(segs, &(&1.state == :sealed and &1.length == 1))

      # and the records read back contiguously across the rolled segments
      assert read_all(broker, store, root_id) |> Enum.map(& &1.value) == ["value", "value", "value"]
    end

    test "a hole in the middle of a range is stepped over, not stopped on", %{store: store} do
      # A range's segments are meant to tile its offsets and registration enforces it, but a hole can
      # still open afterwards: retention expires by sealed_at, so clocks that disagree across nodes can
      # drop a middle segment while its neighbours survive, and an operator can delete one outright.
      # Before this, a read landing in the hole resolved to the segment BEFORE it and got :eof, and
      # consume stops on :eof rather than advancing, so one hole wedged every consumer of the range
      # forever. The records in the hole are gone either way; the ones above it must not be.
      {broker, root_id} = range_with_hole(store)

      # The consumer crosses the hole and reaches everything above it, rather than stalling at 1.
      {records, _cursor} = consume(broker, store, root_id, :start)
      assert Enum.map(records, & &1.value) == ["v0", "v2", "v3"]

      # And a direct read of the missing offset serves the next segment instead of answering :eof.
      assert {:ok, [%{value: "v2"}]} = Broker.read(broker, root_id, 1, 1, read_fun(store))
    end

    test "a frontend whose offset lags a seal opens where the range ends, never over a sealed segment", %{store: store} do
      # The state a failover seal leaves on a frontend that has not caught up: the range's segments are
      # all sealed, and this frontend still thinks the range ends earlier than it does. Opening a
      # segment at that stale offset would hand out offsets the sealed one already owns, which is how
      # one acknowledged record quietly replaces another, so the control plane refuses it, and the refusal says
      # where the range ends.
      one_record = Record.encoded_size(record("value", "key"))
      {broker, root_id} = broker_with_topic("events", 4, segment_max_bytes: one_record)

      broker =
        Enum.reduce(0..2, broker, fn index, broker ->
          {broker, {:ok, _placements}} = produce(broker, store, "events", [record("value", "key#{index}")])
          broker
        end)

      before = segments(broker, root_id)
      # Rewound by hand because the situation it stands for (this node's view is behind another node's
      # seal) needs shared metadata to arise on its own, and the point under test is what the control
      # plane does with the stale offset, not how the frontend came to hold one.
      stale = %{broker | offsets: %{root_id => 1}, segments: %{}}

      assert {caught_up, {:ok, %{^root_id => {3, 3}}}} = produce(stale, store, "events", [record("value", "k")])

      # The segments it lagged behind are untouched, and the one after them starts where they end.
      assert [%{start_offset: 3}] = segments(caught_up, root_id) -- before
      assert before -- segments(caught_up, root_id) == []
    end

    test "a consumer below the earliest available offset skips retention-expired data", %{store: store} do
      one_record = Record.encoded_size(record("value", "key"))
      {broker, root_id} = broker_with_topic("events", 4, segment_max_bytes: one_record)

      # five records, each rolling into its own sealed segment (offsets 0..4)
      broker =
        Enum.reduce(0..4, broker, fn index, broker ->
          {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v#{index}", "k#{index}")])
          broker
        end)

      # retention expires the two oldest segments (control plane drops them)
      [s0, s1 | _] = segments(broker, root_id) |> Enum.sort_by(& &1.start_offset)

      {broker, :ok} = Broker.delete_segment(broker, s0.id)
      {broker, :ok} = Broker.delete_segment(broker, s1.id)

      # a consumer starting at the beginning advances to the earliest data still stored
      earliest = segments(broker, root_id) |> Enum.map(& &1.start_offset) |> Enum.min()
      {records, _cursor} = consume(broker, store, root_id, :start)
      assert Enum.map(records, & &1.value) == Enum.map(earliest..4, &"v#{&1}")
    end

    test "the byte threshold is soft: a batch may overshoot before the roll", %{store: store} do
      one_record = Record.encoded_size(record("value", "key"))
      {broker, root_id} = broker_with_topic("events", 4, segment_max_bytes: one_record)

      records = for index <- 0..2, do: record("value", "key#{index}")
      {broker, {:ok, _placements}} = produce(broker, store, "events", records)

      assert [segment] = segments(broker, root_id)
      assert segment.state == :sealed
      assert segment.length == 3
    end

    test "splitting is metadata-only: the parent's segment is sealed by the caller's fence", %{store: store} do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v", "k")])

      assert [%{state: :active}] = segments(broker, root_id)

      # The split is REFUSED while the range still has a write head, because a split that proceeded
      # would seal the RANGE and leave the segment open, and nothing in the system ever closes an
      # active segment on a sealed range: every frontend caching it would keep appending to a range
      # that is already history (issue #41). The caller must fence and record the seal first, which is
      # also where the sealed length has to come from.
      assert {^broker, {:error, :active_segment_exists}} = Broker.split_range(broker, root_id)
      assert [%{state: :active, length: nil}] = segments(broker, root_id)

      broker = seal_active(broker, store, root_id)
      {broker, {:ok, _left, _right}} = Broker.split_range(broker, root_id)
      assert [%{state: :sealed, length: 1}] = segments(broker, root_id)
    end

    test "apply_heal updates both the metadata and the active segment's cached replica set", %{store: store} do
      {broker, root_id} = broker_with_topic("events", 4, brokers: [:a, :b, :c], replication_factor: 3)
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v", "k")])

      [segment] = segments(broker, root_id)
      new_set = [:b, :a, :c]
      broker = Broker.apply_heal(broker, [{:set_segment_replicas, segment.id, new_set}])

      assert Metadata.get_segment(Broker.metadata(broker), segment.id).replica_set == new_set
      assert broker.segments[root_id].replica_set == new_set
    end

    test "apply_heal_reply answers the control plane's refusal, and leaves the cache on the set it had", %{
      store: store
    } do
      {broker, root_id} = broker_with_topic("events", 4, brokers: [:a, :b, :c], replication_factor: 3)
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v", "k")])

      [segment] = segments(broker, root_id)
      cached_before = broker.segments[root_id].replica_set
      refusing = fn dsrsm, _topic, _command -> {dsrsm, {:error, :no_quorum}} end
      broker = %{broker | command_fun: refusing}

      assert {broker, {:error, :no_quorum}} =
               Broker.apply_heal_reply(broker, [{:set_segment_replicas, segment.id, [:b, :a, :c]}])

      # A produce routes by this cached head, so it must still be the head the control plane recorded.
      assert broker.segments[root_id].replica_set == cached_before
    end

    test "apply_heal_reply answers :ok when the control plane applied every command", %{store: store} do
      {broker, root_id} = broker_with_topic("events", 4, brokers: [:a, :b, :c], replication_factor: 3)
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v", "k")])

      [segment] = segments(broker, root_id)
      assert {_broker, :ok} = Broker.apply_heal_reply(broker, [{:set_segment_replicas, segment.id, [:b, :a, :c]}])
    end

    test "a read of a sealed segment asks the other replicas when its head answers end of log", %{store: store} do
      {broker, root_id} = broker_with_topic("events", 4, brokers: [:a, :b, :c], replication_factor: 3)
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v", "k")])

      [segment] = segments(broker, root_id)
      broker = Broker.apply_heal(broker, [{:seal_segment, segment.id, 1, 3, 500}])

      # The head no longer holds the copy (a repair deleted it); another replica still does.
      [head | _others] = segment.replica_set
      read_fun = fn replica, _id, _start, _budget -> if replica == head, do: :eof, else: {:ok, [record("v", "k")]} end

      assert {:ok, [_record]} = Broker.read(broker, root_id, 0, 10, read_fun)
    end

    test "apply_heal_reply answers the first refusal of a batch, not the last command's answer", %{store: store} do
      {broker, root_id} = broker_with_topic("events", 4, brokers: [:a, :b, :c], replication_factor: 3)
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v", "k")])

      [segment] = segments(broker, root_id)

      refuse_first = fn dsrsm, _topic, {:set_segment_replicas, id, _set} ->
        if id == segment.id, do: {dsrsm, {:error, :no_quorum}}, else: {dsrsm, :ok}
      end

      broker = %{broker | command_fun: refuse_first}
      other = {{"other", 0}, 0}

      # The first command is refused and the second accepted: the batch's answer is the refusal.
      assert {_broker, {:error, :no_quorum}} =
               Broker.apply_heal_reply(broker, [
                 {:set_segment_replicas, segment.id, [:b, :a, :c]},
                 {:set_segment_replicas, other, [:a, :b, :c]}
               ])
    end

    test "a sealed read keeps asking the other replicas past one that is unreachable", %{store: store} do
      {broker, root_id} = broker_with_topic("events", 4, brokers: [:a, :b, :c], replication_factor: 3)
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v", "k")])

      [segment] = segments(broker, root_id)
      broker = Broker.apply_heal(broker, [{:seal_segment, segment.id, 1, 3, 500}])

      [head, unreachable, holder] = segment.replica_set

      read_fun = fn replica, _id, _start, _budget ->
        cond do
          replica == head -> :eof
          replica == unreachable -> {:error, :unreachable}
          replica == holder -> {:ok, [record("v", "k")]}
        end
      end

      # The unreachable replica does not prove the records are absent: the holder behind it still answers.
      assert {:ok, [_record]} = Broker.read(broker, root_id, 0, 10, read_fun)
    end

    test "a sealed read whose head is unreachable is answered by the other replicas, not with the head's error", %{
      store: store
    } do
      {broker, root_id} = broker_with_topic("events", 4, brokers: [:a, :b, :c], replication_factor: 3)
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v", "k")])

      [segment] = segments(broker, root_id)
      broker = Broker.apply_heal(broker, [{:seal_segment, segment.id, 1, 3, 500}])

      [head, holder, _other] = segment.replica_set

      read_fun = fn replica, _id, _start, _budget ->
        cond do
          replica == head -> {:error, :unreachable}
          replica == holder -> {:ok, [record("v", "k")]}
          true -> :eof
        end
      end

      assert {:ok, [_record]} = Broker.read(broker, root_id, 0, 10, read_fun)
    end

    test "a sealed read whose head errors and whose other replicas hold nothing reports the head's error, not end of log",
         %{store: store} do
      {broker, root_id} = broker_with_topic("events", 4, brokers: [:a, :b, :c], replication_factor: 3)
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v", "k")])

      [segment] = segments(broker, root_id)
      broker = Broker.apply_heal(broker, [{:seal_segment, segment.id, 1, 3, 500}])

      [head | _rest] = segment.replica_set

      read_fun = fn replica, _id, _start, _budget ->
        if replica == head, do: {:error, :unreachable}, else: :eof
      end

      assert {:error, :unreachable} = Broker.read(broker, root_id, 0, 10, read_fun)
    end

    test "a compare-and-swap replica set change applies only while the set is still the expected one", %{store: store} do
      {broker, root_id} = broker_with_topic("events", 4, brokers: [:a, :b, :c], replication_factor: 3)
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v", "k")])

      [segment] = segments(broker, root_id)
      cached_before = broker.segments[root_id].replica_set

      # A heal moves the set on the control plane. A swap built on the view from before that move is refused: the
      # control plane keeps the moved set, and so does the cache, since only an :ok reply updates it.
      moved = [:c, :b, :a]

      assert {moved_broker, :ok} =
               Broker.apply_heal_reply(broker, [{:set_segment_replicas, segment.id, moved, cached_before}])

      assert {after_stale, {:error, :replica_set_changed}} =
               Broker.apply_heal_reply(moved_broker, [{:set_segment_replicas, segment.id, [:b, :a, :c], cached_before}])

      assert Metadata.get_segment(Broker.metadata(after_stale), segment.id).replica_set == moved
      assert after_stale.segments[root_id].replica_set == moved
    end

    test "a failed register command aborts the produce instead of crashing", %{store: store} do
      # a command_fun that fails register_segment (as a Raft timeout would), passing others through
      failing = fn
        dsrsm, _topic, command when elem(command, 0) == :register_segment -> {dsrsm, {:error, :ra_down}}
        dsrsm, topic, command -> DSRSM.command(dsrsm, topic, command)
      end

      {:ok, broker} = Broker.open(brokers: [:a], command_fun: failing)
      {broker, {:ok, root_id}} = Broker.create_topic(broker, "events", 4)

      assert {broker, {:error, :ra_down}} = produce(broker, store, "events", [record("v", "k")])

      # nothing was opened: no segment registered, no offset advanced
      assert segments(broker, root_id) == []
      assert broker.offsets == %{}
    end

    test "a read of a sealed segment stops at its sealed length even when the store holds more", %{store: store} do
      # The control plane's length is the segment's truth; a store that grew past it after the seal is
      # not part of the log. Before the clamp, a read at 0 with room to spare returned seq 0's whole
      # store, offsets 0..5, so the caller got s3..s5 in place of v3..v4, which seq 1 owns.
      {broker, root_id, _sealed, _active} = sealed_with_surplus(store)

      assert {:ok, records} = Broker.read(broker, root_id, 0, 100, read_fun(store))
      assert Enum.map(records, &{&1.offset, &1.value}) == [{0, "v0"}, {1, "v1"}, {2, "v2"}]

      # Starting inside the sealed segment the cap shrinks with it: two records left, not the whole
      # remaining store.
      assert {:ok, records} = Broker.read(broker, root_id, 1, 100, read_fun(store))
      assert Enum.map(records, &{&1.offset, &1.value}) == [{1, "v1"}, {2, "v2"}]

      # And the offset at the sealed edge is answered by the next segment's store, not the sealed
      # one's tail: v3 and v4 belong to seq 1, s3 and s4 never entered the log.
      assert {:ok, records} = Broker.read(broker, root_id, 3, 100, read_fun(store))
      assert Enum.map(records, &{&1.offset, &1.value}) == [{3, "v3"}, {4, "v4"}]

      # The last offset the seal covers, asked for on its own with room for a hundred: exactly one
      # record comes back. This is the clamp at its narrowest, a remainder of one against a budget
      # that would otherwise have swept s3..s5 in behind v2.
      assert {:ok, records} = Broker.read(broker, root_id, 2, 100, read_fun(store))
      assert Enum.map(records, &{&1.offset, &1.value}) == [{2, "v2"}]
    end

    test "a scan across a sealed segment with a surplus delivers the next segment's head", %{store: store} do
      # The reproduced bug shape: the page took seq 0's surplus, the cursor moved to the last offset
      # served plus one, which is already inside seq 1, so seq 1's head was never delivered and the
      # scan looked like one unbroken run. With the read capped at the sealed edge, the page holds
      # exactly v0..v2 from seq 0 (fewer than the page size), and consume_page carries on from offset
      # 3 into seq 1 with what is left of the page budget.
      {broker, root_id, _sealed, _active} = sealed_with_surplus(store)

      {records, cursor} = consume(broker, store, root_id, :start)
      assert Enum.map(records, &{&1.offset, &1.value}) == [{0, "v0"}, {1, "v1"}, {2, "v2"}, {3, "v3"}, {4, "v4"}]
      assert cursor == {0, 5}

      # A page boundary right at the sealed edge: page one takes v0, v1; page two starts at 2 with
      # only ONE record left in seq 0, so the cap is 1 and the rest of the page is filled from seq 1.
      # Without the cap that second page would have been v2 and s3, and the cursor would have jumped
      # to 4, skipping v3 for good.
      assert {:ok, page, {0, 2}, []} = Broker.read_consume(broker, root_id, :start, 2, read_fun(store))
      assert Enum.map(page, &{&1.offset, &1.value}) == [{0, "v0"}, {1, "v1"}]

      # The page budget holds across the boundary: one record from seq 0, the one left from seq 1's head.
      assert {:ok, page, {0, 4}, []} = Broker.read_consume(broker, root_id, {0, 2}, 2, read_fun(store))
      assert Enum.map(page, &{&1.offset, &1.value}) == [{2, "v2"}, {3, "v3"}]

      assert {:ok, page, {0, 5}, []} = Broker.read_consume(broker, root_id, {0, 4}, 2, read_fun(store))
      assert Enum.map(page, &{&1.offset, &1.value}) == [{4, "v4"}]

      assert {:ok, [], {0, 5}, []} = Broker.read_consume(broker, root_id, {0, 5}, 2, read_fun(store))
    end

    test "records a store holds beyond the sealed length are not part of the log", %{store: store} do
      # The documented consequence of honoring the sealed length: s3..s5 sit in seq 0's store, but the
      # control plane sealed seq 0 at 3 and opened seq 1 at 3, so those offsets are seq 1's and the
      # surplus is unreachable by any read or scan. That is the contract, not a loss: the fence on the
      # write side is what keeps a stale writer's post-seal appends from ever being acknowledged, so
      # nothing a producer was told was durable lives only in the surplus.
      {broker, root_id, sealed, _active} = sealed_with_surplus(store)

      {records, _cursor} = consume(broker, store, root_id, :start)
      delivered = Enum.map(records, & &1.value)
      refute Enum.any?(delivered, &String.starts_with?(&1, "s"))
      assert delivered == ["v0", "v1", "v2", "v3", "v4"]

      assert read_all(broker, store, root_id) |> Enum.map(& &1.value) == ["v0", "v1", "v2", "v3", "v4"]

      # Even a direct read aimed at the surplus's offsets resolves to seq 1, never to seq 0's tail.
      for offset <- 3..4 do
        assert {:ok, [%{offset: ^offset, value: "v" <> _} = record | _]} =
                 Broker.read(broker, root_id, offset, 100, read_fun(store))

        refute String.starts_with?(record.value, "s")
      end

      # Offset 5 exists only in the surplus, so to the log it is past the end. This one is decided by
      # `locate_segment/3`'s range-position gate rather than by the clamp: it is here as a contract
      # check that the surplus never extends the range, and it would hold with or without the clamp.
      assert Broker.read(broker, root_id, 5, 100, read_fun(store)) == :eof
      assert Enum.count(elem(FakeSegmentStore.read(store, :primary, sealed.id, 0, 100), 1)) == 6
    end

    test "an active segment is not clamped", %{store: store} do
      # The active segment is the write head: it has no sealed length and nothing above its start is
      # owned by another segment, so a read keeps the caller's whole budget. Ten records under the
      # default threshold stay in one active segment, and a read with room for far more returns all.
      {broker, root_id} = broker_with_topic()
      records = for i <- 0..9, do: record("v#{i}", "k#{i}")
      {broker, {:ok, _placements}} = produce(broker, store, "events", records)

      assert [%{state: :active, length: nil, start_offset: 0}] = segments(broker, root_id)

      assert {:ok, read} = Broker.read(broker, root_id, 0, 1000, read_fun(store))
      assert Enum.map(read, & &1.value) == Enum.map(0..9, &"v#{&1}")

      # And from the middle: everything from the requested offset up, not a sealed-edge remainder.
      assert {:ok, read} = Broker.read(broker, root_id, 4, 1000, read_fun(store))
      assert Enum.map(read, & &1.value) == Enum.map(4..9, &"v#{&1}")

      # The budget itself still applies: it is the sealed edge that is absent, not the page size.
      assert {:ok, read} = Broker.read(broker, root_id, 0, 3, read_fun(store))
      assert Enum.map(read, & &1.value) == ["v0", "v1", "v2"]
    end

    test "a seal after an adoption records the segment's real length, not this frontend's tally", %{store: store} do
      # The bug: the sealed length came from a per-frontend record tally that adoption reset to zero,
      # so this segment sealed at 5 (the records produced after the adoption) while holding 8. With
      # the read capped at the sealed edge and the next segment obliged to start exactly where this
      # one ends, offsets 5..7 were acknowledged and then reachable from nowhere. The length now comes
      # from the FENCE, which answers the primary's own end, so it is the segment's real end whoever
      # wrote the records.
      {_broker, root_id, sealed} = sealed_after_adoption(store)

      assert %{id: {^root_id, 0}, state: :sealed, start_offset: 0, length: 8} = sealed
    end

    test "a read at the last offset of a segment sealed after an adoption returns its record", %{store: store} do
      # 12A keeping 10A honest: the clamp trusts the sealed length, so a short length would silently
      # turn acknowledged records into :eof. Every offset the segment covers is still served, and the
      # record at the sealed edge (offset 7, the last one produced) comes back on its own.
      {broker, root_id, _sealed} = sealed_after_adoption(store)

      assert {:ok, records} = Broker.read(broker, root_id, 7, 100, read_fun(store))
      assert Enum.map(records, &{&1.offset, &1.value}) == [{7, "v7"}]

      assert broker |> read_all(store, root_id) |> Enum.map(& &1.value) == Enum.map(0..7, &"v#{&1}")

      {consumed, cursor} = consume(broker, store, root_id, :start)
      assert Enum.map(consumed, & &1.value) == Enum.map(0..7, &"v#{&1}")
      assert cursor == {0, 8}
    end

    test "a produce refused by a fence seats the frontend and its retry lands in the successor", %{store: store} do
      # The behavior change the fence buys: a batch aimed at a segment somebody else closed is REFUSED
      # rather than silently accepted into offsets the next segment owns, which is the 519-record bug.
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v0", "k0")])

      [segment] = segments(broker, root_id)
      {:ok, 1, _bytes} = FakeSegmentStore.seal(store, :primary, segment.id, 0)

      assert {broker, {:error, {:sealed, 1}}} = produce(broker, store, "events", [record("v1", "k1")])

      # Seated at the fenced end: the cache is gone and the counter names the edge, so the retry opens
      # the successor at 1 instead of racing :segment_overlap.
      refute Map.has_key?(broker.segments, root_id)
      assert broker.offsets[root_id] == 1

      # Until the control plane records the seal the range stays blocked, which is the honest state: the
      # metadata still names seq 0 the write head and refuses a second one. Once the seal lands (here
      # through a failover command, the same shape `record_seal/5` emits), the retry opens the successor
      # exactly at the fenced end.
      broker = Broker.apply_heal(broker, [{:seal_segment, {root_id, 0}, 1, 0, 1_000}])

      assert {broker, {:ok, %{^root_id => {1, 1}}}} = produce(broker, store, "events", [record("v1", "k1")])
      assert Enum.map(segments(broker, root_id), &{&1.id, &1.start_offset}) == [{{root_id, 0}, 0}, {{root_id, 1}, 1}]
    end

    test "open/1 rejects an invalid placement policy" do
      assert_raise ArgumentError, fn -> Broker.open(brokers: []) end
      assert_raise ArgumentError, fn -> Broker.open(brokers: :not_a_list) end
      assert_raise ArgumentError, fn -> Broker.open(brokers: [:a], replication_factor: 0) end
      assert_raise ArgumentError, fn -> Broker.open(brokers: [:a], segment_max_bytes: 0) end
    end
  end

  describe "rack-aware placement (spread_by + broker_attributes)" do
    @attrs %{a1: %{"rack" => "a"}, a2: %{"rack" => "a"}, b1: %{"rack" => "b"}, c1: %{"rack" => "c"}}

    test "new segments spread replicas across racks", %{store: store} do
      {broker, root_id} =
        broker_with_topic("events", 4,
          brokers: [:a1, :a2, :b1, :c1],
          replication_factor: 3,
          spread_by: "rack",
          broker_attributes: @attrs
        )

      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v", "k")])

      [segment] = segments(broker, root_id)
      racks = Enum.map(segment.replica_set, fn broker -> @attrs[broker]["rack"] end)
      assert Enum.sort(racks) == ["a", "b", "c"]
    end

    test "a new segment is led by a broker that serves, never by a joiner that does not yet", %{store: store} do
      waiting = ServingRole.attributes(:target)

      # Each broker in turn is the only one that serves: whatever placement ranks first, that one leads.
      for serving <- [:a1, :a2, :b1] do
        attributes = Map.new([:a1, :a2, :b1] -- [serving], &{&1, waiting})

        {broker, root_id} =
          broker_with_topic("events", 4, brokers: [:a1, :a2, :b1], replication_factor: 3, broker_attributes: attributes)

        {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v", "k")])
        assert [%{replica_set: [^serving | followers]}] = segments(broker, root_id)
        assert Enum.sort([serving | followers]) == [:a1, :a2, :b1]
      end
    end

    # Rendezvous ranks :x2 then :x1 then :s1 for this segment, so the set is placed on the two joiners alone.
    test "a set placed only on joiners that do not serve takes a broker that does, in place of its last", %{
      store: store
    } do
      waiting = ServingRole.attributes(:target)

      {broker, root_id} =
        broker_with_topic("events", 4,
          brokers: [:x1, :x2, :s1],
          replication_factor: 2,
          broker_attributes: %{x1: waiting, x2: waiting}
        )

      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v", "k")])
      assert [%{replica_set: [:s1, :x2]}] = segments(broker, root_id)
    end

    test "the broker that comes in to lead keeps the failure domains a :hard policy requires", %{store: store} do
      waiting = ServingRole.attributes(:target)

      # The set is placed on the two joiners, :x2 first; :s1 shares a rack with :x2, the one that gives way.
      attributes = %{
        x1: Map.put(waiting, "rack", "b"),
        x2: Map.put(waiting, "rack", "a"),
        s1: %{"rack" => "a"}
      }

      {broker, root_id} =
        broker_with_topic("events", 4,
          brokers: [:x1, :x2, :s1],
          replication_factor: 2,
          spread_by: "rack",
          min_domains: 2,
          placement_policy: :hard,
          broker_attributes: attributes
        )

      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v", "k")])
      assert [%{replica_set: [:s1, :x1]}] = segments(broker, root_id)
    end

    test "set_broker_attributes updates the attributes used for the next placement", %{store: store} do
      # start with no attributes: placement can't spread (everything is one nil group)
      {broker, _root} =
        broker_with_topic("events", 4, brokers: [:a1, :a2, :b1, :c1], replication_factor: 3, spread_by: "rack")

      broker = Broker.set_broker_attributes(broker, @attrs)
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v", "k")])

      [segment] = segments(broker, "events" |> then(&{&1, 0}))
      racks = Enum.map(segment.replica_set, fn broker -> @attrs[broker]["rack"] end)
      assert Enum.sort(racks) == ["a", "b", "c"]
    end
  end

  describe "per-topic placement policy (spread_by override)" do
    @brokers [:a1, :a2, :b1, :c1]

    # Seeds a broker holding topic "events" bound to policy "p", with `policy` as what the cluster's
    # policy store answers for that name. The binding lives in the topic's metadata; the definition is
    # a cluster object, injected here through the same seam production reads it with.
    defp broker_with_policy(policy, opts) do
      metadata =
        [{:create_topic, "events", 4}, {:bind_topic_policy, "events", "p"}]
        |> Enum.reduce(Metadata.new(), fn command, metadata -> elem(Metadata.apply(metadata, command), 0) end)

      opts =
        opts
        |> Keyword.put(:dsrsm, DSRSM.single(metadata))
        |> Keyword.put(:policy_fun, fn
          "p" -> {:ok, policy}
          _other -> {:ok, nil}
        end)

      {open_broker(opts), {"events", 0}}
    end

    test "a topic's policy spread_by turns spreading on over a global-off", %{store: store} do
      # global spread_by is nil (off); the topic's policy spreads over "rack"
      {broker, root_id} =
        broker_with_policy(%{spread_by: "rack"},
          brokers: @brokers,
          replication_factor: 3,
          broker_attributes: @attrs
        )

      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v", "k")])

      [segment] = segments(broker, root_id)
      racks = Enum.map(segment.replica_set, fn broker -> @attrs[broker]["rack"] end)
      assert Enum.sort(racks) == ["a", "b", "c"]
    end

    test "a policy spread_by: nil opts the topic out, overriding the global spread", %{store: store} do
      {broker, root_id} =
        broker_with_policy(%{spread_by: nil},
          brokers: @brokers,
          replication_factor: 3,
          spread_by: "rack",
          broker_attributes: @attrs
        )

      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v", "k")])

      # opted out => plain rendezvous ranking (no spread), ignoring the broker attributes
      [segment] = segments(broker, root_id)
      assert {:ok, segment.replica_set} == Placement.place(segment.id, @brokers, 3)
    end
  end

  describe "put_cache/3" do
    test "a refresh that could not read a vnode does not erase that vnode's topics" do
      {broker, root_id} = broker_with_topic("events")
      assert Broker.active_range_ids(broker, "events") == [root_id]

      # The refresh represents an unreadable vnode with an empty Metadata. Installing it wholesale is
      # what made a read of a topic with durable records answer a successful empty page.
      {:ok, vnode} = DSRSM.vnode_for(broker.dsrsm, "events")
      blanked = %{broker.dsrsm | vnodes: Map.put(broker.dsrsm.vnodes, vnode, Metadata.new())}

      assert Broker.active_range_ids(Broker.put_cache(broker, blanked), "events") == []
      assert Broker.active_range_ids(Broker.put_cache(broker, blanked, [vnode]), "events") == [root_id]
    end

    test "a refresh that read every vnode installs as-is, so deletions still land" do
      {broker, _root_id} = broker_with_topic("events")
      emptied = %{broker.dsrsm | vnodes: Map.new(broker.dsrsm.vnodes, fn {id, _m} -> {id, Metadata.new()} end)}

      # Retention is for vnodes that did not answer. One that answered and reported nothing is
      # authoritative, or a dropped topic would live in the cache forever.
      assert Broker.active_range_ids(Broker.put_cache(broker, emptied, []), "events") == []
    end

    test "a refresh that reads a vnode without the topic a split took keeps taking the producer's keys" do
      {broker, root_id} = broker_with_topic("events")
      {:ok, vnode} = DSRSM.vnode_for(broker.dsrsm, "events")
      records = [Record.new("v", key: "k")]
      assert Broker.keys_in_range?(broker, root_id, records)

      gone = %{broker.dsrsm | vnodes: Map.put(broker.dsrsm.vnodes, vnode, Metadata.new())}
      size = 4_294_967_296
      at = :erlang.phash2("events", size)
      ceded = %{gone | ceded: %{vnode => [{at - 1, at, size}]}}

      # without the arc it is a topic that was deleted, whose producer is refused
      refute broker |> Broker.put_cache(gone) |> Broker.keys_in_range?(root_id, records)
      assert broker |> Broker.put_cache(ceded) |> Broker.keys_in_range?(root_id, records)
    end
  end

  describe "the command journal (what a re-seed must not undo)" do
    test "journaling is off by default, and take_journal answers nothing rather than raising" do
      {broker, _root_id} = broker_with_topic("events")

      assert broker.journal == nil
      assert Broker.take_journal(broker) == {[], broker}
    end

    test "a journaling broker reports the commands it applied, oldest first, once" do
      {broker, _root_id} = broker_with_topic("events")
      broker = Broker.journal(broker)

      {broker, :ok} = Broker.commit_offset(broker, "billing", "events", %{{"events", 0} => {0, 7}}, 0)
      {broker, _reply} = Broker.create_topic(broker, "orders", 4)

      {commands, drained} = Broker.take_journal(broker)

      assert [{:commit_offset, "billing", "events", _, 0}, {:created, {:create_topic, "orders", 4}, {"orders", 0}}] =
               commands

      assert Broker.take_journal(drained) == {[], drained}
    end

    test "replaying restores a write the re-seed installed over" do
      # The shape #178 introduced: the read was taken before the command, so installing it alone
      # undoes it. Replaying puts it back without a second trip through the log.
      {broker, _root_id} = broker_with_topic("events")
      broker = Broker.journal(broker)
      stale = broker.dsrsm

      {broker, _reply} = Broker.create_topic(broker, "orders", 4)
      {commands, broker} = Broker.take_journal(broker)

      reseeded = Broker.put_cache(broker, stale, [])
      assert Broker.active_range_ids(reseeded, "orders") == []

      assert Broker.active_range_ids(Broker.replay_journal(reseeded, commands), "orders") != []
    end

    test "a replayed commit leaves the positions of a read that carries it, the split after it included" do
      {broker, root} = broker_with_topic("events")
      {before, broker} = {broker.dsrsm, Broker.journal(broker)}
      {broker, :ok} = Broker.commit_offset(broker, "billing", "events", %{root => {0, 7}}, 0)
      {broker, {:ok, _left, _right}} = Broker.split_range(broker, root)

      # The log keeps the position in the range that split until the group commits again.
      assert Broker.committed_offsets(broker, "billing", "events") == %{root => {0, 7}}
      fence = &(&1.dsrsm |> DSRSM.merged_metadata() |> Metadata.group_fence("billing", "events"))
      replayed = reseed(broker, broker.dsrsm)
      assert Broker.committed_offsets(replayed, "billing", "events") == %{root => {0, 7}}
      assert Map.delete(fence.(replayed), :last_commit_at) == Map.delete(fence.(broker), :last_commit_at)

      # and a read from before both takes both
      assert Broker.committed_offsets(reseed(broker, before), "billing", "events") == %{root => {0, 7}}
    end

    test "a position committed again keeps the time of the later commit over a read from between the two" do
      # A retention sweep judges the group's pin by this time: an earlier one could let go of unread segments.
      active_at = &(&1.dsrsm |> DSRSM.merged_metadata() |> Metadata.group_active_at("billing", "events"))

      for split? <- [false, true] do
        {broker, root} = broker_with_topic("events")
        {broker, :ok} = Broker.commit_offset(broker, "billing", "events", %{root => {0, 7}}, 0)
        broker = if split?, do: broker |> Broker.split_range(root) |> elem(0), else: broker
        {between, broker} = {broker.dsrsm, Broker.journal(broker)}
        Process.sleep(5)
        {broker, :ok} = Broker.commit_offset(broker, "billing", "events", %{root => {0, 7}}, 0)
        assert active_at.(broker) > active_at.(%{broker | dsrsm: between})
        assert active_at.(reseed(broker, between)) >= active_at.(broker)
      end
    end

    # The topic of that name as this broker knows it, which is what an operator would have been shown.
    defp delete_topic(broker, topic),
      do: Broker.delete_topic(broker, topic, broker.dsrsm |> DSRSM.ranges_of_topic(topic) |> Metadata.root_seq())

    # A broker that deleted "orders" and created it again, and the caches a read may find: before both, between
    # them, and after both.
    defp recreated do
      {broker, old_root} = broker_with_topic("orders")
      before = broker.dsrsm
      broker = Broker.journal(broker)
      {broker, :ok} = delete_topic(broker, "orders")
      between = broker.dsrsm
      {broker, {:ok, new_root}} = Broker.create_topic(broker, "orders", 4)
      %{broker: broker, old_root: old_root, new_root: new_root, reads: [before, between, broker.dsrsm]}
    end

    defp reseed(broker, read) do
      {entries, broker} = Broker.take_journal(broker)
      broker |> Broker.put_cache(read, []) |> Broker.replay_journal(entries)
    end

    test "a delete and a create replay to the topic the log has, whenever the read was taken" do
      %{broker: broker, old_root: old_root, new_root: new_root, reads: reads} = recreated()
      assert new_root != old_root

      for read <- reads do
        replayed = reseed(broker, read)
        assert Broker.active_range_ids(replayed, "orders") == [new_root]
        {_broker, reply} = Broker.create_topic(replayed, "next", 4)
        assert reply == {:ok, {"next", 1}}
      end
    end

    test "a replayed create keeps what the read knows of that topic, a segment or a split included", %{store: store} do
      %{broker: broker, new_root: new_root} = recreated()
      {ahead, {:ok, _placements}} = produce_only(broker, store, "orders", [record("v0", "k0")])
      assert [_segment] = segments(reseed(broker, ahead.dsrsm), new_root)

      {ahead, {:ok, left, right}} = Broker.split_range(broker, new_root)
      assert Enum.sort(Broker.active_range_ids(reseed(broker, ahead.dsrsm), "orders")) == [left, right]
    end

    test "a replayed delete leaves a topic another node created since, and a replayed create one it deleted" do
      {broker, _old_root} = broker_with_topic("orders")
      journaling = Broker.journal(broker)
      {deleted, :ok} = delete_topic(journaling, "orders")
      {elsewhere, {:ok, new_root}} = Broker.create_topic(deleted, "orders", 4)
      assert Broker.active_range_ids(reseed(deleted, elsewhere.dsrsm), "orders") == [new_root]

      {created, {:ok, _root}} = Broker.create_topic(journaling, "bills", 4)
      {elsewhere, :ok} = delete_topic(created, "bills")
      assert Broker.active_range_ids(reseed(created, elsewhere.dsrsm), "bills") == []
    end

    test "what was done to a topic before its delete is not replayed onto the one created after" do
      {broker, _old_root} = broker_with_topic("orders")
      broker = Broker.journal(broker)
      {broker, :ok} = Broker.bind_topic_policy(broker, "orders", "short")
      {broker, :ok} = delete_topic(broker, "orders")
      {broker, {:ok, _root}} = Broker.create_topic(broker, "orders", 4)

      assert DSRSM.get_topic(reseed(broker, broker.dsrsm).dsrsm, "orders").policy == nil
    end

    test "nor when the log refused the delete as one it no longer needed" do
      # the log had already taken a delete of this topic, so it refuses this one, which the cache still follows
      for refusal <- [:no_such_topic, :topic_changed] do
        {broker, root} = broker_with_topic("orders")
        broker = Broker.journal(broker)
        {broker, :ok} = Broker.bind_topic_policy(broker, "orders", "short")
        command_fun = broker.command_fun

        refusing = fn dsrsm, topic, command ->
          {dsrsm, :ok} = command_fun.(dsrsm, topic, command)
          {dsrsm, {:error, refusal}}
        end

        {broker, {:error, ^refusal}} =
          Broker.delete_topic(%{broker | command_fun: refusing}, "orders", elem(root, 1))

        broker = %{broker | command_fun: command_fun}
        {broker, {:ok, _root}} = Broker.create_topic(broker, "orders", 4)

        assert DSRSM.get_topic(reseed(broker, broker.dsrsm).dsrsm, "orders").policy == nil
      end
    end

    test "two deletes of one name replay over a read from before either" do
      %{broker: broker, reads: [before | _later]} = recreated()
      {broker, :ok} = delete_topic(broker, "orders")
      assert Broker.active_range_ids(reseed(broker, before), "orders") == []
    end

    test "a delete is replayed over a read that holds the topic even when this cache never heard of it" do
      {elsewhere, {"orders", root}} = broker_with_topic("orders")
      # the log took the delete, and this cache had nothing to lose
      unaware = Broker.journal(%{open_broker() | command_fun: fn dsrsm, _topic, _command -> {dsrsm, :ok} end})
      {unaware, :ok} = Broker.delete_topic(unaware, "orders", root)
      assert Broker.active_range_ids(reseed(unaware, elsewhere.dsrsm), "orders") == []
    end

    test "a replayed delete goes through a legal hold the read still shows" do
      {broker, _root} = broker_with_topic("orders")
      {broker, _placed} = Broker.set_topic_hold(broker, "orders", %{reason: "r", actor: "a"})
      held = broker.dsrsm
      assert DSRSM.get_topic(held, "orders").legal_hold
      broker = Broker.journal(broker)
      {broker, _released} = Broker.set_topic_hold(broker, "orders", nil)
      {broker, :ok} = delete_topic(broker, "orders")
      assert Broker.active_range_ids(reseed(broker, held), "orders") == []
    end

    test "a replayed registration opens at a real clock, so the age roll does not take it for unknown", %{store: store} do
      # A registration with no opening time is due for an age roll at once (`Malachi.Cluster.SegmentRoll`),
      # so a replay that dropped the clock would have the next sweep seal a head that just opened.
      {broker, root_id} = broker_with_topic("events")
      broker = Broker.journal(broker)
      stale = broker.dsrsm

      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v0", "k0")])
      {commands, broker} = Broker.take_journal(broker)
      assert Enum.any?(commands, &(elem(&1, 0) == :register_segment))

      replayed = broker |> Broker.put_cache(stale, []) |> Broker.replay_journal(commands)

      assert [%{state: :active, opened_at: opened_at}] = segments(replayed, root_id)
      assert is_integer(opened_at)
    end

    test "a replayed fenced commit never moves a group backwards, nor past a later generation" do
      {broker, root_id} = broker_with_topic("events")
      broker = Broker.journal(broker)

      {broker, {:ok, 1}} = Broker.open_group(broker, "billing", "events")
      {g5, g8} = {Bitwise.bsl(1, 32) + 5, Bitwise.bsl(1, 32) + 8}
      {broker, :ok} = Broker.commit_offset(broker, "billing", "events", %{root_id => {0, 10}}, g5)
      {commands, broker} = Broker.take_journal(broker)
      fence = fn broker -> broker.dsrsm |> DSRSM.merged_metadata() |> Metadata.group_fence("billing", "events") end

      # a read already ahead at the same generation keeps its position
      {ahead, :ok} = Broker.commit_offset(broker, "billing", "events", %{root_id => {0, 900}}, g5)
      replayed = Broker.replay_journal(ahead, commands)
      assert Broker.committed_offsets(replayed, "billing", "events") == %{root_id => {0, 900}}
      # and the replayed opening gives the cache no epoch the log did not
      assert fence.(replayed).epoch == fence.(ahead).epoch

      # a read that a later generation committed refuses the replayed commit, whatever its position
      {later, :ok} = Broker.commit_offset(broker, "billing", "events", %{root_id => {0, 3}}, g8)
      replayed = Broker.replay_journal(later, commands)
      assert Broker.committed_offsets(replayed, "billing", "events") == %{root_id => {0, 3}}
      assert fence.(replayed).generations == %{root_id => g8}

      # a read that has the position from an earlier generation takes the later one
      {again, :ok} = Broker.commit_offset(broker, "billing", "events", %{root_id => {0, 10}}, g8)
      {commands, _drained} = Broker.take_journal(again)
      assert fence.(broker).generations == %{root_id => g5}
      assert fence.(Broker.replay_journal(broker, commands)).generations == %{root_id => g8}

      # and so does each range of the commit, when the read has only some of them at the later generation
      {broker, {:ok, left, right}} = Broker.split_range(broker, root_id)
      both = %{left => {0, 10}, right => {0, 10}}
      {broker, :ok} = Broker.commit_offset(broker, "billing", "events", both, g5)
      {broker, :ok} = Broker.commit_offset(broker, "billing", "events", %{left => {0, 10}}, g8)
      {_earlier, read} = Broker.take_journal(broker)
      assert fence.(read).generations == %{left => g8, right => g5}
      {again, :ok} = Broker.commit_offset(read, "billing", "events", both, g8)
      {commands, _drained} = Broker.take_journal(again)
      assert fence.(Broker.replay_journal(read, commands)).generations == %{left => g8, right => g8}
    end

    test "a group opened while a read was under way is still known after it, or a sweep would take what it holds" do
      {broker, _root} = broker_with_topic("events")
      broker = Broker.journal(broker)
      before = broker.dsrsm
      now = System.system_time(:millisecond)
      metadata = fn broker -> DSRSM.merged_metadata(broker.dsrsm) end

      {broker, {:ok, 1}} = Broker.open_group(broker, "billing", "events")
      # opened again by a coordinator that restarted: no epoch above the log's either
      {broker, {:ok, 2}} = Broker.open_group(broker, "billing", "events")
      replayed = reseed(broker, before)

      assert Metadata.group_known?(metadata.(replayed), "billing", "events")
      assert Metadata.group_active_at(metadata.(replayed), "billing", "events") >= now
      assert Metadata.group_fence(metadata.(replayed), "billing", "events").epoch <= 2
    end

    test "a group opened of a topic the read no longer holds is not brought back" do
      {broker, _root} = broker_with_topic("events")
      broker = Broker.journal(broker)
      {broker, {:ok, 1}} = Broker.open_group(broker, "billing", "events")
      # deleted through another node: this broker's journal does not say so
      {gone, :ok} = delete_topic(broker, "events")

      refute reseed(broker, gone.dsrsm).dsrsm |> DSRSM.merged_metadata() |> Metadata.group_known?("billing", "events")

      # and created again there: the group was of the one before
      {another, {:ok, _root}} = Broker.create_topic(gone, "events", 4)

      refute reseed(broker, another.dsrsm).dsrsm
             |> DSRSM.merged_metadata()
             |> Metadata.group_known?("billing", "events")
    end

    test "a group opened after another topic was deleted is still known to a read from before both" do
      {broker, _root} = broker_with_topic("events")
      {broker, {:ok, _root}} = Broker.create_topic(broker, "scratch", 4)
      {broker, {:ok, 1}} = Broker.open_group(broker, "any", "scratch")
      read = broker.dsrsm

      # opened first through another node, which this broker's journal does not say
      {broker, {:ok, 1}} = Broker.open_group(broker, "billing", "events")
      broker = Broker.journal(broker)
      {broker, :ok} = delete_topic(broker, "scratch")
      {broker, {:ok, 2}} = Broker.open_group(broker, "billing", "events")

      metadata = DSRSM.merged_metadata(reseed(broker, read).dsrsm)
      assert Metadata.group_known?(metadata, "billing", "events")
      assert Metadata.group_fence(metadata, "billing", "events").epoch == 2
    end

    test "a command the control plane refused or never answered is not journaled" do
      # `ReplicatedMetadata.apply_command/3` returns the cache it was given when the command errored, so
      # a refusal and a transport failure look the same from here: nothing changed. Journaling either
      # would have the replay put into the cache something the log may never have taken, which is the
      # opposite direction of the staleness the replay exists to repair, and worse.
      {:ok, ring} = HashRing.add_vnode(HashRing.new(), :v0, 0)
      never_committed = fn dsrsm, _topic, _command -> {dsrsm, {:error, :timeout}} end

      {:ok, broker} = Broker.open(dsrsm: DSRSM.seed(ring, %{v0: Metadata.new()}), command_fun: never_committed)
      broker = Broker.journal(broker)

      assert {broker, {:error, :timeout}} = Broker.create_topic(broker, "orders", 4)
      assert DSRSM.get_topic(broker.dsrsm, "orders") == nil

      {journaled, drained} = Broker.take_journal(broker)

      assert journaled == []
      assert Broker.replay_journal(drained, journaled) == drained
      assert DSRSM.get_topic(Broker.replay_journal(drained, journaled).dsrsm, "orders") == nil
    end

    test "a commit of issued positions journals and replays the bare positions the control plane stores" do
      # The ra command keeps the shape it had before tokens: `replay_apply/2` takes the higher of two
      # positions by term order, which holds only for `{source_index, offset}` pairs.
      {broker, root_id} = broker_with_topic("events")
      {broker, {:ok, left, _right}} = Broker.split_range(broker, root_id)
      broker = Broker.journal(broker)
      stale = broker.dsrsm

      positions = %{left => {root_id, {0, 3}}}
      {broker, :ok} = Broker.commit_positions(broker, "billing", "events", positions, 0)
      {commands, broker} = Broker.take_journal(broker)

      assert commands == [{:commit_offset, "billing", "events", %{left => {0, 3}}, 0}]
      assert Broker.committed_offsets(broker, "billing", "events") == %{left => {0, 3}}

      replayed = broker |> Broker.put_cache(stale, []) |> Broker.replay_journal(commands)
      assert Broker.committed_offsets(replayed, "billing", "events") == %{left => {0, 3}}
    end

    test "a commit with one position its range does not descend from is refused whole and not journaled" do
      {broker, root_id} = broker_with_topic("events")
      {broker, {:ok, left, right}} = Broker.split_range(broker, root_id)
      broker = Broker.journal(broker)

      # the right child's position is one the left child's read handed out: a sibling, not an issuer
      positions = %{left => {root_id, {0, 1}}, right => {left, {0, 1}}}
      assert {broker, {:error, :invalid_position}} = Broker.commit_positions(broker, "billing", "events", positions, 0)
      assert Broker.take_journal(broker) == {[], broker}
      assert Broker.committed_offsets(broker, "billing", "events") == %{}
    end

    test "a checkpoint committed as the start before tokens still opens a read from the start" do
      {broker, root_id} = broker_with_topic("events")
      {broker, :ok} = Broker.commit_offset(broker, "billing", "events", %{root_id => :start}, 0)

      assert Broker.consume_start(broker, root_id, {:committed, "billing"}) == {:ok, {0, 0}}
    end

    test "replaying a command whose topic no longer routes anywhere leaves the cache alone" do
      {broker, _root_id} = broker_with_topic("events")
      broker = Broker.journal(broker)
      {broker, _reply} = Broker.create_topic(broker, "orders", 4)
      {broker, {:ok, 1}} = Broker.open_group(broker, "billing", "orders")
      {commands, broker} = Broker.take_journal(broker)

      # An empty ring routes nowhere, which is what a broker adopting a topology it has no vnode for
      # holds for a moment.
      empty_ring = %{broker.dsrsm | ring: HashRing.new(), vnodes: %{}}
      emptied = %{broker | dsrsm: empty_ring}

      assert Broker.replay_journal(emptied, commands) == emptied
    end
  end

  describe "age rolls (request_rolls/2, from the retention sweep)" do
    # The leader that sweeps is usually not the frontend that produced: same control plane, nothing cached.
    defp leader_view(broker), do: %{broker | segments: %{}, rolling: %{}, fencing: %{}, segment_seq: %{}}

    defp head(broker, range_id), do: Enum.find(segments(broker, range_id), &(&1.state == :active))

    test "an idle range's head is rolled from the control plane, with no produce and no successor", %{store: store} do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v0", "k0")])
      assert Broker.due_rolls(broker) == []

      leader = broker |> leader_view() |> Broker.request_rolls([head(broker, root_id)])

      assert [%{segment_id: {^root_id, 0}, primary: :primary, start_offset: 0, fence_sent_at: nil}] =
               Broker.due_rolls(leader)

      leader = settle(leader, store)

      # Sealed where the fence said, and the range is left with no write head: the successor is opened by
      # the next produce, so a topic that stays idle does not grow an empty segment per interval.
      assert [%{state: :sealed, length: 1}] = segments(leader, root_id)
      assert Broker.due_rolls(leader) == []
      assert read_all(leader, store, root_id) |> Enum.map(& &1.value) == ["v0"]
    end

    test "the next produce after an age roll opens a successor at the sealed edge, under a fresh id", %{store: store} do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v0", "k0")])

      leader = broker |> leader_view() |> Broker.request_rolls([head(broker, root_id)]) |> settle(store)
      {leader, {:ok, _placements}} = produce(leader, store, "events", [record("v1", "k1")])

      assert [%{id: {^root_id, 0}, state: :sealed}, %{id: {^root_id, 1}, state: :active, start_offset: 1}] =
               segments(leader, root_id)

      assert read_all(leader, store, root_id) |> Enum.map(& &1.value) == ["v0", "v1"]
    end

    test "a roll already owed by size is not owed twice, and its fence is not sent again", %{store: store} do
      {broker, root_id, store} = one_record_topic(store)
      {broker, {:ok, _placements}} = produce_only(broker, store, "events", [record("v0", "k0")])
      {broker, [sent]} = Broker.fences_to_send(broker, 0, 1_000)

      broker = Broker.request_rolls(broker, [head(broker, root_id)])

      assert Broker.due_rolls(broker) == [sent]
      assert Broker.fences_to_send(broker, 1, 1_000) == {broker, []}
    end

    test "a segment that is sealed, or has no replica to fence, is skipped", %{store: store} do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v0", "k0")])
      active = head(broker, root_id)

      assert Broker.request_rolls(broker, [%{active | state: :sealed}]) == broker
      assert Broker.request_rolls(broker, [%{active | replica_set: []}]) == broker
      assert Broker.request_rolls(broker, []) == broker
    end

    test "a stale view of a segment someone already sealed is fenced and then only cleared", %{store: store} do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v0", "k0")])
      stale = head(broker, root_id)
      broker = broker |> Broker.request_rolls([stale]) |> settle(store)
      sealed = segments(broker, root_id)

      # The sweep read the metadata before that seal landed.
      broker = Broker.request_rolls(broker, [stale])
      {broker, [roll]} = Broker.fences_to_send(broker, 0, 1_000)
      {:ok, end_offset, bytes} = FakeSegmentStore.seal(store, roll.primary, roll.segment_id, roll.start_offset)

      assert {broker, :ok} = Broker.record_fence(broker, roll, end_offset, bytes, 2_000)
      assert Broker.due_rolls(broker) == []
      assert segments(broker, root_id) == sealed
    end

    test "an age roll racing a failover seal converges on the failover's length", %{store: store} do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v0", "k0")])
      leader = broker |> leader_view() |> Broker.request_rolls([head(broker, root_id)])
      {leader, [roll]} = Broker.fences_to_send(leader, 0, 1_000)

      # Failover sealed the segment first, at the end its own fence learned.
      leader = Broker.apply_heal(leader, [{:seal_segment, {root_id, 0}, 1, 7, 500}])

      assert {leader, :ok} = Broker.record_fence(leader, roll, 1, 99, 1_000)
      assert Broker.due_rolls(leader) == []
      assert [%{state: :sealed, length: 1, byte_size: 7, sealed_at: 500}] = segments(leader, root_id)
    end

    test "two frontends rolling the same head seal it once, whichever records second", %{store: store} do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v0", "k0")])
      active = head(broker, root_id)

      # Both fences are out before either answer is recorded: the leader's age roll and this frontend's own.
      {leader, [leader_roll]} =
        broker |> leader_view() |> Broker.request_rolls([active]) |> Broker.fences_to_send(0, 1_000)

      {frontend, [frontend_roll]} = broker |> Broker.request_rolls([active]) |> Broker.fences_to_send(0, 1_000)
      {:ok, end_offset, bytes} = FakeSegmentStore.seal(store, :primary, active.id, 0)

      {leader, :ok} = Broker.record_fence(leader, leader_roll, end_offset, bytes, 1_000)
      sealed = segments(leader, root_id)
      assert [%{state: :sealed, length: 1, sealed_at: 1_000}] = sealed

      # The second answer, recorded on a view that already holds the first seal: cleared, no second command.
      seen = %{frontend | dsrsm: leader.dsrsm, command_fun: recording_command_fun(self())}
      assert {seen, :ok} = Broker.record_fence(seen, frontend_roll, end_offset, bytes, 2_000)
      assert commands_seen() == []
      assert Broker.due_rolls(seen) == [] and seen.fencing == %{}
      assert segments(seen, root_id) == sealed

      # The same answer on a view that has not seen the first seal yet goes to the control plane, which
      # already holds it: the retry is idempotent, so the sealed edge and its clock do not move.
      authority = fn _cache, topic, command -> DSRSM.command(leader.dsrsm, topic, command) end
      stale = %{frontend | command_fun: authority}
      assert {stale, :ok} = Broker.record_fence(stale, frontend_roll, end_offset, bytes, 2_000)
      assert Broker.due_rolls(stale) == []
      assert segments(stale, root_id) == sealed
    end

    test "a fence for a head this view never held is sealed by the control plane, not dropped", %{store: store} do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v0", "k0")])
      authoritative = broker.dsrsm
      active = head(broker, root_id)

      # The sweeping leader's cache predates the head; its commands reach the control plane, which has it.
      {stale, {:ok, _root}} = Broker.create_topic(open_broker(), "events", 4)
      authority = fn _cache, topic, command -> DSRSM.command(authoritative, topic, command) end
      leader = %{stale | command_fun: authority} |> Broker.request_rolls([active])
      {leader, [roll]} = Broker.fences_to_send(leader, 0, 1_000)
      {:ok, end_offset, bytes} = FakeSegmentStore.seal(store, roll.primary, roll.segment_id, roll.start_offset)

      assert {leader, :ok} = Broker.record_fence(leader, roll, end_offset, bytes, 2_000)
      assert Broker.due_rolls(leader) == []
      assert [%{state: :sealed, length: 1, sealed_at: 2_000}] = segments(leader, root_id)
    end

    test "a fence for a head the control plane no longer lists only clears the roll", %{store: store} do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v0", "k0")])
      active = head(broker, root_id)

      {gone, {:ok, _root}} = Broker.create_topic(open_broker(), "events", 4)
      gone = Broker.request_rolls(gone, [active])
      {gone, [roll]} = Broker.fences_to_send(gone, 0, 1_000)

      assert {gone, :ok} = Broker.record_fence(gone, roll, 1, 10, 2_000)
      assert Broker.due_rolls(gone) == []
      assert gone.fencing == %{}
      assert segments(gone, root_id) == []
    end

    test "an owed age roll whose fence never answers is dropped once the control plane moves past it", %{store: store} do
      {broker, root_id} = broker_with_topic()
      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v0", "k0")])
      active = head(broker, root_id)

      # The leader owes S0's roll and its fence went to a primary that never answers.
      {leader, [_unanswered]} =
        broker |> leader_view() |> Broker.request_rolls([active]) |> Broker.fences_to_send(0, 1_000)

      # Still active in the control plane: the roll is kept, the fence may yet be answered.
      assert [%{segment_id: {^root_id, 0}}] = leader |> Broker.drop_stale_active_segments() |> Broker.due_rolls()

      # Failover sealed S0 on another node and a produce opened S1; this view learns it on the next refresh.
      {dsrsm, :ok} = DSRSM.command(leader.dsrsm, "events", {:seal_segment, {root_id, 0}, 1, 7, 500})
      {dsrsm, :ok} = DSRSM.command(dsrsm, "events", {:register_segment, root_id, {root_id, 1}, [:primary], 1})
      refreshed = Broker.drop_stale_active_segments(%{leader | dsrsm: dsrsm})

      assert Broker.due_rolls(refreshed) == []
      assert refreshed.fencing == %{}

      # So S1's own roll is owed rather than swallowed by the one left behind.
      s1 = Enum.find(segments(refreshed, root_id), &(&1.state == :active))
      assert [%{segment_id: {^root_id, 1}}] = refreshed |> Broker.request_rolls([s1]) |> Broker.due_rolls()
    end

    test "an owed age roll is dropped when the view holds a later head, and kept when it holds an earlier one" do
      {broker, root_id} = broker_with_topic()

      roll_of = fn seq ->
        %{id: {root_id, seq}, range_id: root_id, state: :active, replica_set: [:primary], start_offset: seq}
      end

      # The roll names S1; the control plane already expired S1 and S2 is the head: the roll is behind.
      {later, :ok} = DSRSM.command(broker.dsrsm, "events", {:register_segment, root_id, {root_id, 2}, [:primary], 2})
      ahead = %{broker | dsrsm: later} |> Broker.request_rolls([roll_of.(1)]) |> Broker.drop_stale_active_segments()
      assert Broker.due_rolls(ahead) == []

      # The roll names S1; this view is the one behind and still lists S0 as the head: the roll is kept.
      {earlier, :ok} = DSRSM.command(broker.dsrsm, "events", {:register_segment, root_id, {root_id, 0}, [:primary], 0})
      behind = %{broker | dsrsm: earlier} |> Broker.request_rolls([roll_of.(1)]) |> Broker.drop_stale_active_segments()
      assert [%{segment_id: {^root_id, 1}}] = Broker.due_rolls(behind)
    end

    test "an owed age roll for a head the refreshed view does not hold yet is kept" do
      {broker, root_id} = broker_with_topic()
      unseen = %{id: {root_id, 0}, range_id: root_id, state: :active, replica_set: [:primary], start_offset: 0}

      assert [%{segment_id: {^root_id, 0}}] =
               broker |> Broker.request_rolls([unseen]) |> Broker.drop_stale_active_segments() |> Broker.due_rolls()
    end

    test "an empty head gets one zero-length seal, the sweep stops asking, and the range reads on", %{store: store} do
      {broker, root_id} = broker_with_topic()

      # A head registered by a produce whose append never landed: the registration is in the control plane,
      # the store holds nothing.
      {dsrsm, :ok} = DSRSM.command(broker.dsrsm, "events", {:register_segment, root_id, {root_id, 0}, [:primary], 0})
      broker = %{broker | dsrsm: dsrsm}

      broker = broker |> Broker.request_rolls([head(broker, root_id)]) |> settle(store)

      assert [%{state: :sealed, length: 0}] = segments(broker, root_id)
      assert SegmentRoll.due(Broker.metadata(broker), 0, %{segment_max_age_ms: 60_000}, %{}) == []

      {broker, {:ok, _placements}} = produce(broker, store, "events", [record("v0", "k0")])

      assert [%{state: :sealed, length: 0, start_offset: 0}, %{state: :active, start_offset: 0, id: {^root_id, 1}}] =
               broker |> segments(root_id) |> Enum.sort_by(&elem(&1.id, 1))

      assert {[%{value: "v0"}], _cursor} = consume(broker, store, root_id, :start)
    end
  end

  describe "the segment format" do
    test "a broker set to batch registers batch segments and hands the format to every write", %{store: store} do
      {broker, root} =
        broker_with_topic("events", 4, brokers: [:a, :b], replication_factor: 2, segment_format: fn -> :batch end)

      records = [record("a", "k1"), record("b", "k2")]

      assert {_broker, {:ok, _ranges, [%{segment_id: segment_id, format: :batch}]}} =
               Broker.produce_plan(broker, "events", records)

      parent = self()

      replicate = fn ref, seg, rs, base, recs, format ->
        send(parent, {:format, format})
        FakeSegmentStore.replicate(store, ref, seg, rs, base, recs)
      end

      {broker, {:ok, _}} = Broker.produce(broker, "events", records, replicate)
      assert_received {:format, :batch}
      assert [%{format: :batch, stored_bytes: nil}] = segments(broker, root)
      assert elem(segment_id, 0) == root
    end

    test "a segment is registered with the process of its primary, when the membership told it", %{store: store} do
      attributes = %{a: %{ReplicaIdentity.key() => <<1::128>>}, b: %{ReplicaIdentity.key() => <<2::128>>}}
      {broker, root} = broker_with_topic("events", 4, brokers: [:a, :b], replication_factor: 2)

      {named, {:ok, _}} =
        broker |> Broker.set_broker_attributes(attributes) |> produce_only(store, "events", [record("a", "k")])

      assert [%{replica_set: [primary | _], opened_by: identity}] = segments(named, root)
      assert identity == attributes[primary][ReplicaIdentity.key()]
    end

    test "a control plane not finalized on the wider registration still opens the segment, unnamed", %{store: store} do
      {broker, root} = broker_with_topic("events", 4, brokers: [:a])
      apply_command = broker.command_fun
      test = self()

      older = fn
        dsrsm, _topic, {:register_segment, _, _, _, _, _, _} ->
          send(test, :refused)
          {dsrsm, {:error, {:unsupported_command, {:register_segment, 7}, 18, 17}}}

        dsrsm, topic, command ->
          apply_command.(dsrsm, topic, command)
      end

      broker =
        Broker.set_broker_attributes(%{broker | command_fun: older}, %{a: %{ReplicaIdentity.key() => <<1::128>>}})

      assert {broker, {:ok, _}} = produce_only(broker, store, "events", [record("a", "k")])
      assert_received :refused
      assert [segment] = segments(broker, root)
      refute Map.has_key?(segment, :opened_by)
    end

    test "a produce roll seals a batch segment with its stored size beside its logical one", %{store: store} do
      {broker, root} = broker_with_topic("events", 4, brokers: [:a], segment_format: fn -> :batch end)
      {broker, {:ok, _}} = produce_only(broker, store, "events", [record("a", "k")])
      roll = Broker.active_roll(broker, root)

      {broker, :ok} = Broker.record_seal(broker, roll, 1, %{logical: 300, stored: 77}, 1_000)

      assert [%{state: :sealed, format: :batch, byte_size: 300, stored_bytes: 77}] = segments(broker, root)
    end

    test "a frontend that adopts another's batch segment writes to it as batch", %{store: store} do
      {broker, root} = broker_with_topic("events", 4, brokers: [:a], segment_format: fn -> :batch end)
      {broker, {:ok, _}} = produce_only(broker, store, "events", [record("a", "k")])

      # Another frontend, set to record, knows the segment only from the control plane.
      adopter = %{broker | segments: %{}, segment_format: fn -> :record end}

      assert {_broker, {:ok, _ranges, [%{segment_id: {^root, 0}, format: :batch}]}} =
               Broker.produce_plan(adopter, "events", [record("b", "k")])
    end

    test "the format is asked for once per segment, when it is registered", %{store: store} do
      test = self()
      # A flag paused between two readings of it: the file would not hold what the control plane recorded.
      answers = :counters.new(1, [])

      format = fn ->
        :counters.add(answers, 1, 1)
        send(test, :asked)
        if :counters.get(answers, 1) == 1, do: :batch, else: :record
      end

      {broker, root} = broker_with_topic("events", 4, brokers: [:a], segment_format: format)
      {broker, {:ok, _}} = produce_only(broker, store, "events", [record("a", "k")])

      assert_received :asked
      refute_received :asked
      assert [%{format: :batch}] = segments(broker, root)

      assert {broker, {:ok, _ranges, [%{format: :batch}]}} =
               Broker.produce_plan(broker, "events", [record("b", "k")])

      # The open segment keeps its format, and the next one takes what the flag says by then.
      refute_received :asked
      {broker, :ok} = Broker.record_seal(broker, Broker.active_roll(broker, root), 1, %{logical: 9, stored: 7}, 1_000)
      {broker, {:ok, _}} = produce_only(broker, store, "events", [record("c", "k")])
      assert_received :asked

      assert [%{format: :batch, state: :sealed}, sealed_next] = broker |> segments(root) |> Enum.sort_by(& &1.id)
      assert Metadata.segment_format(sealed_next) == :record
    end

    for {named?, attributes} <- [{true, %{a: %{ReplicaIdentity.key() => <<1::128>>}}}, {false, %{}}] do
      test "a vnode too old for batch segments opens a record one, and producing goes on (primary named: #{named?})", %{
        store: store
      } do
        {broker, root} = broker_with_topic("events", 4, brokers: [:a], segment_format: fn -> :batch end)
        apply_command = broker.command_fun

        older = fn
          dsrsm, _topic, command when elem(command, 0) == :register_segment and tuple_size(command) > 5 ->
            {dsrsm, {:error, {:unsupported_command, {:register_segment, tuple_size(command)}, 10, 9}}}

          dsrsm, topic, command ->
            apply_command.(dsrsm, topic, command)
        end

        broker =
          Broker.set_broker_attributes(%{broker | command_fun: older}, unquote(Macro.escape(attributes)))

        parent = self()

        replicate = fn ref, seg, rs, base, recs, format ->
          send(parent, {:format, format})
          FakeSegmentStore.replicate(store, ref, seg, rs, base, recs)
        end

        assert {broker, {:ok, _}} = Broker.produce(broker, "events", [record("a", "k")], replicate)
        assert [segment] = segments(broker, root)
        assert Metadata.segment_format(segment) == :record
        # What was registered, not what the flag said.
        assert_received {:format, :record}
      end
    end

    test "the default registers record segments, with the shape every release applies", %{store: store} do
      {broker, root} = broker_with_topic("events", 4, brokers: [:a])
      {broker, {:ok, _}} = produce_only(broker, store, "events", [record("a", "k")])
      [segment] = segments(broker, root)
      refute Map.has_key?(segment, :format)
      assert {_broker, {:ok, _ranges, [%{format: :record}]}} = Broker.produce_plan(broker, "events", [record("b", "k")])
    end
  end
end
