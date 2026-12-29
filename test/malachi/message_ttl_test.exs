defmodule Malachi.MessageTtlTest do
  # The per-message TTL through a whole broker, on a clock the tests move: what the broker stamps, what it takes
  # the topic's default from, and what a reader still gets afterwards.
  use ExUnit.Case, async: true
  use ExUnitProperties

  import Malachi.Test.PollingHelper
  import Malachi.Test.TeardownHelper

  alias Malachi.Broker
  alias Malachi.Broker.ReadView
  alias Malachi.BrokerServer
  alias Malachi.BrokerServer.TtlDefaults
  alias Malachi.Cluster.DSRSM
  alias Malachi.Cluster.PolicyStore
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Cluster.RetentionCoordinator
  alias Malachi.ConsumeStreams
  alias Malachi.Log.Expiry
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Test.UnfenceablePrimary
  alias Malachi.Wire
  alias Malachi.Wire.Batch

  @moduletag :tmp_dir

  @start 1_800_000_000_000
  @stamp Expiry.stamp_header()
  @ttl Expiry.ttl_header()

  setup do
    clock = start_supervised!({Agent, fn -> @start end}, id: :clock)
    policies = start_supervised!({Agent, fn -> %{} end}, id: :policies)
    {:ok, clock: clock, policies: policies}
  end

  defp start(ctx, opts \\ []) do
    clock = ctx.clock
    opts = Keyword.merge([clock: fn -> Agent.get(clock, & &1) end, policy_reader: reader(ctx)], opts)
    {:ok, server} = BrokerServer.start_link(ctx.tmp_dir, opts)
    on_exit(fn -> stop_quietly(server) end)
    {:ok, root} = BrokerServer.create_topic(server, "events", 4)
    {server, root}
  end

  # Reads the policies of the test and counts how often it was asked. A policy held as a function is what it answers.
  defp reader(ctx) do
    policies = ctx.policies
    test = self()

    fn name ->
      send(test, {:policy_read, name})

      case Agent.get(policies, &Map.get(&1, name)) do
        answer when is_function(answer, 0) -> answer.()
        policy -> {:ok, policy}
      end
    end
  end

  defp define(ctx, policy), do: Agent.update(ctx.policies, &Map.put(&1, "p", policy))

  defp bind(server), do: :ok = BrokerServer.bind_topic_policy(server, "events", "p")

  defp record(value, headers \\ []), do: Record.new(value, key: "k", headers: headers, timestamp: 1)

  defp stream_append(server, root, records) do
    reqids =
      BrokerServer.send_stream_produce(server, root, records, :label, :gen_server.reqids_new(), :otel_ctx.get_current())

    {{:reply, {reply, scale}}, :label, _reqids} = :gen_server.receive_response(reqids, 5_000, true)
    assert is_float(scale)
    reply
  end

  defp stored(server, root) do
    {:ok, records} = BrokerServer.read(server, root, 0, 100)
    records
  end

  describe "the stamp" do
    test "is written by the broker's clock on both ways in, and a forged one is dropped", ctx do
      {server, root} = start(ctx)
      {:ok, _} = BrokerServer.produce(server, "events", [record("a", [{@ttl, "1000"}, {@stamp, "1"}])])
      {:ok, _} = stream_append(server, root, [record("b", [{@ttl, "2000"}]), record("c", [{@stamp, "1"}, {"x", "y"}])])

      assert Enum.map(stored(server, root), & &1.headers) == [
               [{@ttl, "1000"}, {@stamp, "#{@start + 1000}"}],
               [{@ttl, "2000"}, {@stamp, "#{@start + 2000}"}],
               [{"x", "y"}]
             ]
    end

    test "a lifetime that is not one refuses the whole append and stores nothing", ctx do
      {server, root} = start(ctx)
      records = [record("a"), record("b", [{@ttl, "soon"}])]
      assert BrokerServer.produce(server, "events", records) == {:error, :invalid_ttl}
      assert stream_append(server, root, records) == {:error, :invalid_ttl}

      {:ok, placements} = BrokerServer.produce(server, "events", [record("c")])
      assert placements == %{root => {0, 0}}
    end

    test "group commit stores the same stamp", ctx do
      {server, root} = start(ctx, group_commit: true)
      {:ok, _} = BrokerServer.produce(server, "events", [record("a", [{@ttl, "1000"}])])
      assert [%Record{headers: [_ttl, {@stamp, stamp}]}] = stored(server, root)
      assert stamp == "#{@start + 1000}"
    end
  end

  describe "the topic's default" do
    test "stamps a message that asks for nothing, and cuts one that asks for more", ctx do
      define(ctx, %{default_ttl_ms: 500})
      {server, root} = start(ctx)
      bind(server)

      records = [record("a"), record("b", [{@ttl, "9000"}]), record("c", [{@ttl, "20"}])]
      {:ok, _} = BrokerServer.produce(server, "events", records)
      assert Enum.map(stored(server, root), &Expiry.expires_at(&1.headers)) == [@start + 500, @start + 500, @start + 20]
    end

    test "is read once for many produces, and never for a topic with no policy", ctx do
      {server, _root} = start(ctx)
      {:ok, _} = BrokerServer.produce(server, "events", [record("a")])
      refute_received {:policy_read, _name}

      define(ctx, %{retention: %{max_bytes: 1}})
      bind(server)
      for _ <- 1..5, do: {:ok, _} = BrokerServer.produce(server, "events", [record("a")])
      assert_received {:policy_read, "p"}
      refute_received {:policy_read, "p"}
    end

    test "is read from the cluster's policy store when no reader is given", ctx do
      name = "ttl_default_#{System.unique_integer([:positive])}"
      on_exit(fn -> PolicyStore.delete(name) end)
      :ok = PolicyStore.define(name, %{default_ttl_ms: 60_000})
      {:ok, server} = BrokerServer.start_link(ctx.tmp_dir, clock: fn -> @start end)
      # A single node never lags, so what follows would pass with a reader that takes a lagging replica's word too.
      assert :sys.get_state(server).policy_reader == (&PolicyStore.fetch_confirmed/1)
      on_exit(fn -> stop_quietly(server) end)
      {:ok, root} = BrokerServer.create_topic(server, "events", 4)
      :ok = BrokerServer.bind_topic_policy(server, "events", name)

      {:ok, _} = BrokerServer.produce(server, "events", [record("a")])
      assert Enum.map(stored(server, root), &Expiry.expires_at(&1.headers)) == [@start + 60_000]
    end

    test "a policy that changed reaches the produces after the next read, which none of them waits for", ctx do
      define(ctx, %{default_ttl_ms: 500})
      {server, root} = start(ctx)
      bind(server)
      {:ok, _} = BrokerServer.produce(server, "events", [record("a")])
      assert_received {:policy_read, "p"}

      # the value held is as old as it may get before the store is asked again
      define(ctx, %{default_ttl_ms: 50})

      :sys.replace_state(server, fn state ->
        update_in(state.ttl_defaults.known["p"], fn {ttl, asked_at} -> {ttl, asked_at - TtlDefaults.refresh_ms()} end)
      end)

      {:ok, _} = BrokerServer.produce(server, "events", [record("b")])
      assert_receive {:policy_read, "p"}, 5_000
      wait_until!(fn -> :sys.get_state(server).ttl_defaults.reading == %{} end)
      {:ok, _} = BrokerServer.produce(server, "events", [record("c")])

      assert Enum.map(stored(server, root), &Expiry.expires_at(&1.headers)) == [@start + 500, @start + 500, @start + 50]
      refute_received {:policy_read, "p"}
    end

    test "a name nothing defines sets no lifetime", ctx do
      {server, root} = start(ctx)
      bind(server)
      {:ok, _} = BrokerServer.produce(server, "events", [record("a")])
      assert [%Record{headers: []}] = stored(server, root)
    end

    test "produces wait for the first read in order, and the loop goes on meanwhile", ctx do
      test = self()

      define(ctx, fn ->
        send(test, {:reading, self()})
        receive do: (:go -> {:ok, %{default_ttl_ms: 5}})
      end)

      {server, root} = start(ctx)
      bind(server)

      waiting =
        for value <- ["a", "b"] do
          task = Task.async(fn -> BrokerServer.produce(server, "events", [record(value)]) end)
          wait_until!(fn -> waiting_count(server) >= if(value == "a", do: 1, else: 2) end)
          task
        end

      streamed = Task.async(fn -> stream_append(server, root, [record("c")]) end)
      wait_until!(fn -> waiting_count(server) == 3 end)
      assert_receive {:reading, reader}

      # the loop answers while the store does not
      assert BrokerServer.active_range_ids(server, "events") == [root]

      send(reader, :go)
      for task <- waiting ++ [streamed], do: assert({:ok, _} = Task.await(task))
      assert Enum.map(stored(server, root), & &1.value) == ["a", "b", "c"]
      assert Enum.all?(stored(server, root), &(Expiry.expires_at(&1.headers) == @start + 5))
      refute_received {:reading, _again}
    end

    test "a policy that was never read refuses the produce, and a later one succeeds", ctx do
      {server, root} = start(ctx)
      bind(server)

      for failure <- [fn -> {:error, :timeout} end, fn -> exit(:boom) end] do
        define(ctx, failure)
        assert BrokerServer.produce(server, "events", [record("a")]) == {:error, :policy_unavailable}
        assert stream_append(server, root, [record("a")]) == {:error, :policy_unavailable}
      end

      define(ctx, %{default_ttl_ms: 5})
      assert {:ok, _} = BrokerServer.produce(server, "events", [record("a")])
    end
  end

  describe "the seal" do
    # Every produce outgrows the segment, so the next one seals it.
    defp sealed(server, root) do
      for %{state: :sealed} = segment <- Metadata.segments_of_range(BrokerServer.metadata(server), root),
          do: {segment.start_offset, Metadata.expiry(segment)}
    end

    for flag <- [false, true] do
      test "says when the messages of its segment expire (group_commit: #{flag})", ctx do
        {server, root} = start(ctx, segment_max_bytes: 1, group_commit: unquote(flag))

        for records <- [
              [record("a", [{@ttl, "1000"}]), record("b", [{@ttl, "3000"}])],
              [record("c", [{@ttl, "1000"}]), record("d")],
              [record("e")],
              [record("last")]
            ],
            do: {:ok, _} = BrokerServer.produce(server, "events", records)

        wait_until!(fn -> length(sealed(server, root)) >= 3 end)
        assert [{0, {:all, at}}, {2, :some}, {4, :none} | _] = Enum.sort(sealed(server, root))
        assert at == @start + 3000
      end
    end

    for flag <- [false, true] do
      test "a produce that waits for it keeps the expiry it got as it came (group_commit: #{flag})", ctx do
        directory = Path.join(ctx.tmp_dir, "primary")
        primary = start_supervised!({UnfenceablePrimary, directory: directory, fence: :hold})
        {server, root} = start(ctx, brokers: [primary], segment_max_bytes: 1, group_commit: unquote(flag))
        {:ok, _} = BrokerServer.produce(server, "events", [record("a")])

        held = Task.async(fn -> BrokerServer.produce(server, "events", [record("b", [{@ttl, "1000"}])]) end)
        wait_until!(fn -> Map.has_key?(:sys.get_state(server).fence_parked, root) end)
        advance(ctx, 500)
        :ok = UnfenceablePrimary.release_fences(primary)

        assert {:ok, %{^root => {1, 1}}} = Task.await(held)
        assert {:ok, [%Record{value: "b"} = stored]} = BrokerServer.read(server, root, 1, 100)
        assert Expiry.expires_at(stored.headers) == @start + 1000
      end
    end

    test "lands without it on a control plane that cannot take it yet", ctx do
      {server, root} = start(ctx, segment_max_bytes: 1)
      test = self()

      older = fn dsrsm, topic, command ->
        if elem(command, 0) == :seal_segment, do: send(test, {:seal, tuple_size(command)})

        if match?({:seal_segment, _, _, _, _, _, _, _}, command),
          do: {dsrsm, {:error, {:unsupported_command, {:seal_segment, 8}, 21, 20}}},
          else: DSRSM.command(dsrsm, topic, command)
      end

      :sys.replace_state(server, fn state -> put_in(state.broker.command_fun, older) end)

      for value <- ["a", "b"],
          do: {:ok, _} = BrokerServer.produce(server, "events", [record(value, [{@ttl, "1000"}])])

      wait_until!(fn -> match?([{0, :some} | _], Enum.sort(sealed(server, root))) end)
      assert_received {:seal, 8}
      assert_received {:seal, 5}
      assert {:ok, [%Record{value: "b"}]} = BrokerServer.read(server, root, 1, 100)
    end
  end

  describe "reading" do
    defp advance(ctx, ms), do: Agent.update(ctx.clock, &(&1 + ms))

    # One page of `range_id` as a consumer's connection reads it, telling the test of every read of a copy.
    defp page(server, range_id, cursor, max) do
      {:ok, view} = BrokerServer.scan_view(server, "events")
      test = self()

      read = fn copy, segment, offset, count ->
        send(test, {:copy_read, offset, count})
        ReplicationServer.read(copy, segment, offset, count)
      end

      {:ok, page} = Broker.read_consume_page(view, range_id, cursor, max, read)
      {page, view}
    end

    defp copy_reads(seen \\ []) do
      receive do
        {:copy_read, offset, count} -> copy_reads([{offset, count} | seen])
      after
        0 -> Enum.reverse(seen)
      end
    end

    defp page_values(page), do: Enum.map(page.records, fn {_position, record} -> record.value end)

    # Every value from the start of `range_id`, page by page until the view holds nothing more.
    defp drain(server, range_id, max, cursor \\ :start, seen \\ []) do
      {page, _view} = page(server, range_id, cursor, max)
      seen = seen ++ page_values(page)
      if page.more?, do: drain(server, range_id, max, page.next, seen), else: {seen, page.next}
    end

    test "a message is delivered until its time, by the broker's clock alone, and the cursor moves past it", ctx do
      {server, root} = start(ctx)
      far = Record.new("b", key: "k", timestamp: 9_000_000_000_000, headers: [{@ttl, "1000"}])
      records = [record("a", [{@ttl, "1000"}]), far, record("c"), record("d", [{@ttl, "5000"}])]
      {:ok, _} = BrokerServer.produce(server, "events", records)

      advance(ctx, 999)
      assert {:ok, all, {0, 4}, []} = BrokerServer.read_consume(server, root, :start, 10)
      assert Enum.map(all, & &1.value) == ["a", "b", "c", "d"]

      advance(ctx, 1)
      assert {:ok, left, {0, 4}, []} = BrokerServer.read_consume(server, root, :start, 10)
      assert Enum.map(left, & &1.value) == ["c", "d"]
      assert {:ok, [%{value: "c"}, %{value: "d"}], {0, 4}} = BrokerServer.stream_history(server, root)

      advance(ctx, 10_000_000)
      assert {:ok, [%{value: "c"}], {0, 4}, []} = BrokerServer.read_consume(server, root, :start, 10)

      # what is stored is not touched, and the page says which ones it left out
      assert length(stored(server, root)) == 4
      {page, _view} = page(server, root, :start, 10)
      assert Enum.sort(page.dropped) == [{{0, 0}, 1}, {{0, 1}, 1}, {{0, 3}, 1}]
    end

    test "a full page stops right after its last message, and leaves the rest to the next one", ctx do
      {server, root} = start(ctx)
      gone = &record(&1, [{@ttl, "1"}])
      records = [gone.("a"), record("b"), record("c"), gone.("d"), record("e"), record("f"), gone.("g")]
      {:ok, _} = BrokerServer.produce(server, "events", records)
      advance(ctx, 1)

      # two reads of three: the second holds one message more than the page has room for
      {first, _view} = page(server, root, :start, 3)
      assert %{next: {0, 5}, more?: true, dropped: [{{0, 3}, 1}, {{0, 0}, 1}]} = first
      assert page_values(first) == ["b", "c", "e"]
      {second, _view} = page(server, root, first.next, 3)
      assert %{next: {0, 7}, more?: false, dropped: [{{0, 6}, 1}]} = second
      assert page_values(second) == ["f"]
    end

    test "a sealed segment that expired whole is passed unread", ctx do
      {server, root} = start(ctx, segment_max_bytes: 1)

      for {value, headers} <- [{"a", [{@ttl, "10"}]}, {"b", [{@ttl, "20"}]}, {"c", []}, {"d", []}],
          do: {:ok, _} = BrokerServer.produce(server, "events", [record(value, headers)])

      wait_until!(fn -> length(sealed(server, root)) >= 3 end)
      advance(ctx, 20)
      {page, _view} = page(server, root, :start, 10)
      assert page_values(page) == ["c", "d"]
      assert Enum.sort(page.dropped) == [{{0, 0}, 1}, {{0, 1}, 1}]
      assert Enum.all?(copy_reads(), fn {offset, _count} -> offset >= 2 end)
    end

    test "a page passes a bounded number of whole expired segments, and the next one goes on from there", ctx do
      {server, root} = start(ctx, segment_max_bytes: 1)
      for _ <- 1..105, do: {:ok, _} = BrokerServer.produce(server, "events", [record("gone", [{@ttl, "1"}])])
      {:ok, _} = BrokerServer.produce(server, "events", [record("alive")])
      wait_until!(fn -> length(sealed(server, root)) >= 105 end)
      advance(ctx, 1)

      {page, _view} = page(server, root, :start, 10)
      assert %{records: [], more?: true, next: {0, 100}} = page
      assert length(page.dropped) == 100
      assert copy_reads() == []
      assert drain(server, root, 10) == {["alive"], {0, 106}}
    end

    test "a long expired stretch takes few reads, even one message at a time, and a page says there is more", ctx do
      {server, root} = start(ctx)
      gone = List.duplicate(record("gone", [{@ttl, "1"}]), 1_000)
      for _ <- 1..12, do: {:ok, _} = BrokerServer.produce(server, "events", gone)
      {:ok, _} = BrokerServer.produce(server, "events", [record("alive")])
      advance(ctx, 1)

      {page, _view} = page(server, root, :start, 1)
      assert %{records: [], more?: true, next: {0, offset}} = page
      assert offset in 10_000..11_000
      assert length(copy_reads()) < 40

      assert drain(server, root, 1) == {["alive"], {0, 12_001}}
    end

    test "large expired messages end a page by their bytes", ctx do
      {server, root} = start(ctx)
      gone = List.duplicate(record(:binary.copy("x", 1024 * 1024), [{@ttl, "1"}]), 4)
      for _ <- 1..5, do: {:ok, _} = BrokerServer.produce(server, "events", gone)
      {:ok, _} = BrokerServer.produce(server, "events", [record("alive")])
      advance(ctx, 1)

      {page, _view} = page(server, root, :start, 1)
      assert %{records: [], more?: true, next: {0, offset}} = page
      assert offset in 15..17
      assert drain(server, root, 1) == {["alive"], {0, 21}}
    end

    test "a topic with no TTL is read with the reads it always took", ctx do
      {server, root} = start(ctx)
      {:ok, _} = BrokerServer.produce(server, "events", for(i <- 1..5, do: record("v#{i}")))
      {page, _view} = page(server, root, :start, 2)
      assert %{next: {0, 2}, more?: true, dropped: []} = page
      assert copy_reads() == [{0, 2}]
    end

    test "a page cut short reports only what it passed", ctx do
      {server, root} = start(ctx)
      gone = &record(&1, [{@ttl, "1"}])
      {:ok, _} = BrokerServer.produce(server, "events", [gone.("a"), record("b"), gone.("c"), record("d")])
      advance(ctx, 1)
      {page, view} = page(server, root, :start, 10)

      assert %{records: [{{0, 1}, _b}], next: {0, 2}, more?: true, skips: [], dropped: [{{0, 0}, 1}]} =
               Broker.cut_consume_page(view, root, page, 1)

      assert {:ok, %{next: {0, 2}, more?: true, moved: true}, 1} =
               ConsumeStreams.read_page(view, root, {0, 0}, 10, 1, nil)
    end

    test "a stream goes past a long expired stretch without a new produce, and hands out the last position", ctx do
      {server, root} = start(ctx)
      gone = List.duplicate(record("gone", [{@ttl, "1"}]), 1_000)
      for _ <- 1..12, do: {:ok, _} = BrokerServer.produce(server, "events", gone)
      {:ok, _} = BrokerServer.produce(server, "events", [record("alive"), record("gone", [{@ttl, "1"}])])
      advance(ctx, 1)

      {:ok, token, position, pid} = BrokerServer.open_consume(server, root, :earliest)

      streams =
        ConsumeStreams.open(ConsumeStreams.new(), %{
          id: 1,
          corr: 20,
          broker: server,
          broker_pid: pid,
          topic: "events",
          range_id: root,
          token: token,
          position: position,
          window: 1,
          max: 1,
          max_bytes: 1_048_576,
          allowed: fn -> :ok end
        })

      pages = pushed(streams, {0, 12_002}, [])
      assert [%{records: 0, ack: {0, first}} | _] = pages
      assert first < 12_000
      assert Enum.map(pages, & &1.records) |> Enum.sum() == 1
      assert List.last(pages).ack == {0, 12_002}
    end

    # The pages pushed until one ends at `last`, each acknowledged as it comes.
    defp pushed(streams, last, seen) do
      receive do
        message ->
          case ConsumeStreams.handle_message(streams, message) do
            :no -> pushed(streams, last, seen)
            {streams, frames} -> acked(streams, frames, last, seen)
          end
      after
        5_000 -> flunk("the stream stopped after #{inspect(seen)}")
      end
    end

    defp acked(streams, [], last, seen), do: pushed(streams, last, seen)

    defp acked(streams, [frame], last, seen) do
      {:ok, body, <<>>} = Wire.decode_frame(frame)
      {20, 0, payload} = Wire.decode_response(body)
      {:records, page} = Wire.decode_push(payload)
      {%{count: count}, _rest} = Batch.split(page.batch)
      seen = seen ++ [%{records: count, ack: page.ack}]

      if page.ack == last do
        seen
      else
        {streams, frames} = ConsumeStreams.ack(streams, 1, page.ack, 0)
        acked(streams, frames, last, seen)
      end
    end

    test "after a split each child reads its share of the parent's messages that are still good", ctx do
      {server, root} = start(ctx)
      keyed = fn i, headers -> Record.new("v#{i}", key: "k#{i}", headers: headers) end

      {:ok, _} =
        BrokerServer.produce(
          server,
          "events",
          for(i <- 1..40, do: keyed.(i, if(rem(i, 2) == 0, do: [{@ttl, "1"}], else: [])))
        )

      {:ok, left, right} = BrokerServer.split_range(server, root)
      advance(ctx, 1)

      for max <- [1, 3, 100] do
        {in_left, _} = drain(server, left, max)
        {in_right, _} = drain(server, right, max)
        assert Enum.sort(in_left ++ in_right) == Enum.sort(for(i <- 1..40//2, do: "v#{i}"))
        assert Enum.all?([in_left, in_right], &(&1 != []))
      end
    end

    property "reading page by page gives exactly the messages still good, in order", ctx do
      {:ok, counter} = Agent.start_link(fn -> 0 end)

      check all(
              batches <- list_of(list_of(member_of([nil, "1", "50"]), min_length: 1, max_length: 6), max_length: 6),
              max <- integer(1..4),
              later <- member_of([0, 1, 50]),
              segment_bytes <- member_of([1, 200, 1_000_000]),
              max_runs: 40
            ) do
        n = Agent.get_and_update(counter, &{&1, &1 + 1})
        clock = fn -> Agent.get(ctx.clock, & &1) end
        Agent.update(ctx.clock, fn _ -> @start end)
        opts = [clock: clock, segment_max_bytes: segment_bytes]
        {:ok, server} = BrokerServer.start_link(Path.join(ctx.tmp_dir, "#{n}"), opts)
        {:ok, root} = BrokerServer.create_topic(server, "events", 4)

        for {batch, b} <- Enum.with_index(batches) do
          records =
            for {ttl, i} <- Enum.with_index(batch), do: record("#{b}.#{i}", if(ttl, do: [{@ttl, ttl}], else: []))

          {:ok, _} = BrokerServer.produce(server, "events", records)
        end

        advance(ctx, later)

        good =
          for {batch, b} <- Enum.with_index(batches),
              {ttl, i} <- Enum.with_index(batch),
              ttl == nil or String.to_integer(ttl) > later,
              do: "#{b}.#{i}"

        assert drain(server, root, max) == {good, {0, batches |> List.flatten() |> length()}}
        stop_quietly(server)
      end
    end
  end

  describe "reclaiming" do
    # Sweeps `server` as the application's coordinator does, on the test's clock, and answers what it removed.
    defp sweep(ctx, server, policy \\ %{}) do
      coordinator =
        start_supervised!(
          {RetentionCoordinator,
           metadata_source: fn -> BrokerServer.metadata(server) end,
           expire_segment: &Malachi.Application.expire_segment(&1, server, &2),
           policy: policy,
           policies: fn -> {:ok, %{}} end,
           clock: fn -> Agent.get(ctx.clock, & &1) end,
           interval: 3_600_000}
        )

      expired = RetentionCoordinator.run_now(coordinator)
      stop_supervised!(RetentionCoordinator)
      expired
    end

    # A segment for each of `messages` (`{value, ttl}`), all sealed but the last.
    defp segments(ctx, messages, opts \\ []) do
      {server, root} = start(ctx, Keyword.merge([segment_max_bytes: 1], opts))

      for {value, ttl} <- messages do
        {:ok, _} = BrokerServer.produce(server, "events", [record(value, if(ttl, do: [{@ttl, ttl}], else: []))])
      end

      wait_until!(fn -> length(sealed(server, root)) >= length(messages) - 1 end)
      {server, root}
    end

    defp starts(server, root) do
      server
      |> BrokerServer.metadata()
      |> Metadata.segments_of_range(root)
      |> Enum.map(& &1.start_offset)
      |> Enum.sort()
    end

    test "removes whole expired segments, and tells no reader it lost them", ctx do
      {server, root} = segments(ctx, [{"a", "10"}, {"b", "20"}, {"c", nil}, {"d", "10"}, {"e", nil}])
      advance(ctx, 60_010)
      assert sweep(ctx, server) == [{root, 0}, {root, 3}]
      assert starts(server, root) == [1, 2, 4]

      # one apart takes the place of the older stretch, which then reads as expired
      assert {:ok, [%{value: "c"}, %{value: "e"}], {0, 5}, skips} = BrokerServer.read_consume(server, root, :start, 10)
      assert Enum.map(skips, &{&1.from, &1.offsets, &1.cause}) == [{0, 1, :expired}, {3, 1, :ttl}]
    end

    test "a stretch gone for age beside one gone for its TTL is still told as a loss", ctx do
      {server, root} = segments(ctx, [{"a", nil}, {"b", "10"}, {"c", "10"}, {"d", nil}, {"e", nil}])
      advance(ctx, 60_010)
      assert Enum.sort(sweep(ctx, server)) == [{root, 1}, {root, 2}]
      assert BrokerServer.delete_segment(server, {root, 0}) == :ok

      assert {:ok, _records, _next, skips} = BrokerServer.read_consume(server, root, :start, 10)
      assert Enum.map(skips, &{&1.from, &1.offsets, &1.cause}) == [{0, 1, :expired}, {1, 2, :ttl}]
      assert {:ok, view} = BrokerServer.scan_view(server, "events")
      assert {:ok, %{expired: 1, moved: true}, 2} = ConsumeStreams.read_page(view, root, {0, 0}, 10, 1_000, nil)

      # a search walks the same offsets, in either direction
      assert {:ok, %{skips: forward}} = Broker.read_source(view, root, 0, 10, &ReplicationServer.read/4)
      assert Enum.map(forward, & &1.cause) == [:expired, :ttl]
      assert BrokerServer.delete_segment(server, {root, 3}) == :ok
      assert {:ok, view} = BrokerServer.scan_view(server, "events")
      assert ReadView.ttl_span(view, root) == nil
    end

    test "a search going back over a removed stretch says why it is gone", ctx do
      {server, root} = segments(ctx, [{"a", nil}, {"b", "10"}, {"c", nil}, {"d", nil}])
      advance(ctx, 60_010)
      assert sweep(ctx, server) == [{root, 1}]
      {:ok, view} = BrokerServer.scan_view(server, "events")
      assert {:ok, page} = Broker.read_source_before(view, root, 2, 10, &ReplicationServer.read/4)
      assert %{next: 1, skips: [%{cause: :ttl, from: 1, offsets: 1}]} = page
    end

    test "is counted: what pages left out, and what the sweep removed", ctx do
      {server, root} = segments(ctx, [{"a", "10"}, {"b", "10"}, {"c", nil}])
      {:ok, _} = BrokerServer.produce(server, "events", [record("d", [{@ttl, "10"}])])
      advance(ctx, 60_010)

      ref =
        :telemetry_test.attach_event_handlers(self(), [[:malachi, :ttl, :filtered], [:malachi, :retention, :expire]])

      on_exit(fn -> :telemetry.detach(ref) end)

      {:ok, view} = BrokerServer.scan_view(server, "events")
      assert {:ok, _page, 1} = ConsumeStreams.read_page(view, root, {0, 0}, 10, 1_000, nil)
      assert_received {[:malachi, :ttl, :filtered], ^ref, %{offsets: 3}, %{topic: "events"}}

      sweep(ctx, server)

      assert_received {[:malachi, :retention, :expire], ^ref, %{count: 1},
                       %{segment: {^root, 0}, cause: :ttl, result: :ok}}
    end

    test "an idle range keeps the segment it ends with, and goes on from there", ctx do
      # the only segment, sealed by nothing but its age
      {server, root} = start(ctx)
      {:ok, _} = BrokerServer.produce(server, "events", [record("a", [{@ttl, "10"}])])
      BrokerServer.request_rolls(server, Metadata.segments_of_range(BrokerServer.metadata(server), root))
      wait_until!(fn -> sealed(server, root) != [] end)
      advance(ctx, 100_000)

      for _ <- 1..2, do: assert(sweep(ctx, server) == [])
      assert starts(server, root) == [0]
      assert {:ok, [], {0, 1}, []} = BrokerServer.read_consume(server, root, :start, 10)

      assert BrokerServer.produce(server, "events", [record("b")]) == {:ok, %{root => {1, 1}}}
      assert sweep(ctx, server) == [{root, 0}]
      assert {:ok, [%{value: "b"}], {0, 2}, [%{cause: :ttl}]} = BrokerServer.read_consume(server, root, :start, 10)
    end

    test "an ancestor emptied by TTL says so after a restart forgot where it ended", ctx do
      {server, root} = segments(ctx, [{"a", "10"}, {"b", "10"}])
      {:ok, left, _right} = BrokerServer.split_range(server, root)
      advance(ctx, 60_010)
      assert Enum.sort(sweep(ctx, server)) == [{root, 0}, {root, 1}]

      :sys.replace_state(server, fn state -> update_in(state.broker.offsets, &Map.delete(&1, root)) end)

      for {cursor, from} <- [{:start, 0}, {{0, 1}, 1}] do
        assert {:ok, [], {1, 0}, [skip]} = BrokerServer.read_consume(server, left, cursor, 10)
        assert %{cause: :ttl, from: ^from, source: :ancestor, source_range_id: ^root} = skip
        assert skip.offsets == 2 - from
      end

      assert {:ok, [], {1, 0}, []} = BrokerServer.read_consume(server, left, {0, 2}, 10)
    end
  end

  defp waiting_count(server),
    do:
      server
      |> :sys.get_state()
      |> Map.fetch!(:ttl_defaults)
      |> Map.fetch!(:waiting)
      |> Map.values()
      |> List.flatten()
      |> length()
end
