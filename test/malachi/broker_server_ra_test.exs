defmodule Malachi.BrokerServerRaTest do
  # async: false: ra is global/stateful (one data dir, on-disk Raft logs).
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog
  import Malachi.Test.RingFixtures, only: [topology: 2]
  import Malachi.Test.PollingHelper
  import Malachi.Test.TeardownHelper

  alias Malachi.Broker
  alias Malachi.Broker.ReadView
  alias Malachi.BrokerServer
  alias Malachi.Cluster.DSRSM
  alias Malachi.Cluster.HealCoordinator
  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.ReplicatedMetadata
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Cluster.Retention
  alias Malachi.Cluster.RingTopology
  alias Malachi.Consumer.CoordinatorRouter
  alias Malachi.ConsumeStreams
  alias Malachi.Log.Record
  alias Malachi.LogApi
  alias Malachi.Metadata
  alias Malachi.Storage.Layout
  alias Malachi.Test.AliveMembersStub
  alias Malachi.Test.FaultySegmentStore
  alias Malachi.Test.ReadBack
  alias Malachi.Test.RouterTopology
  alias Malachi.Test.SilentRaMember
  alias Malachi.Test.TmpDir
  alias Malachi.Test.UnknownMessages

  setup_all do
    :ok
  end

  defp start_replication do
    directory = TmpDir.path("malachi_ra_bs_repl")
    on_exit(fn -> File.rm_rf!(directory) end)
    start_supervised!({ReplicationServer, directory: directory}, id: {:repl, System.unique_integer([:positive])})
  end

  describe "a metadata group without a leader at boot" do
    # A member that never called an election, as a formation interrupted before it leaves one.
    setup do
      cluster = :"bs_leaderless_#{System.unique_integer([:positive])}"
      server_id = {cluster, node()}
      machine = {:module, Malachi.Cluster.MetadataMachine, %{}}
      :ok = :ra.start_server(:default, cluster, server_id, machine, [server_id])
      previous = Application.fetch_env(:malachi, :log_ring_boot_timeout_ms)

      on_exit(fn ->
        MetadataServer.delete(server_id)

        case previous do
          {:ok, value} -> Application.put_env(:malachi, :log_ring_boot_timeout_ms, value)
          :error -> Application.delete_env(:malachi, :log_ring_boot_timeout_ms)
        end
      end)

      %{cluster: cluster, server_id: server_id, opts: [brokers: [start_replication()], metadata_cluster: cluster]}
    end

    test "is waited for: the broker starts once the leader is elected, past the timeout of one read", ctx do
      Application.put_env(:malachi, :log_ring_boot_timeout_ms, 60_000)
      test_pid = self()

      starter =
        Task.async(fn ->
          send(test_pid, {:started, BrokerServer.start_link("unused", ctx.opts)})
          receive do: (:stop -> :ok)
        end)

      refute_receive {:started, _answer}, 6_000
      :ok = :ra.trigger_election(ctx.server_id)
      assert_receive {:started, {:ok, broker}}, 15_000
      assert {:ok, _root} = BrokerServer.create_topic(broker, "waited", 1)

      GenServer.stop(broker)
      send(starter.pid, :stop)
      Task.await(starter)
    end

    test "stops the broker after the ring's boot timeout, saying which store it waited for and why", ctx do
      Application.put_env(:malachi, :log_ring_boot_timeout_ms, 100)
      Process.flag(:trap_exit, true)

      log =
        capture_log(fn ->
          assert {:error, {:metadata_unavailable, reason}} = BrokerServer.start_link("unused", ctx.opts)
          send(self(), {:reason, reason})
        end)

      assert_received {:reason, reason}
      assert reason != nil
      assert log =~ "the metadata store #{inspect(ctx.cluster)} did not answer within 100ms (#{inspect(reason)})"
    end

    # The member goes away halfway through, so the wait for a member starts late: it gets what is left, no more.
    test "one deadline covers the wait for a leader and the wait for a member", ctx do
      Application.put_env(:malachi, :log_ring_boot_timeout_ms, 4_000)
      Process.flag(:trap_exit, true)
      opts = Keyword.put(ctx.opts, :metadata_nodes, [node(), :zz@nowhere])
      started = System.monotonic_time(:millisecond)

      capture_log(fn ->
        broker =
          Task.async(fn ->
            Process.flag(:trap_exit, true)
            BrokerServer.start_link("unused", opts)
          end)

        Process.sleep(2_000)
        :ok = :ra.force_delete_server(:default, ctx.server_id)
        assert {:error, {:metadata_unavailable, {:awaiting, _member}}} = Task.await(broker, 20_000)
      end)

      assert System.monotonic_time(:millisecond) - started < 5_500
    end

    test "says that it awaited a member, when none could be started here", ctx do
      Application.put_env(:malachi, :log_ring_boot_timeout_ms, 100)
      Process.flag(:trap_exit, true)
      opts = [brokers: ctx.opts[:brokers], metadata_cluster: :bs_never_formed, metadata_nodes: [node(), :zz@nowhere]]

      capture_log(fn ->
        assert BrokerServer.start_link("unused", opts) == {:error, {:metadata_unavailable, {:awaiting, :silent}}}
      end)
    end
  end

  test "a commit the log took is not lost to a read from before the group's opening and another topic's delete" do
    {:ok, server} = MetadataServer.start(:"bs_epoch_#{System.unique_integer([:positive])}")
    on_exit(fn -> MetadataServer.delete(server) end)

    read = fn ->
      {:ok, metadata} = MetadataServer.query(server, & &1)
      DSRSM.single(metadata)
    end

    # a node's broker: commands go to the log, and its own cache follows the answers
    command = fn dsrsm, topic, command ->
      DSRSM.update_vnode(dsrsm, topic, &ReplicatedMetadata.apply_command(server, &1, command))
    end

    node_broker = fn -> elem(Broker.open(dsrsm: read.(), command_fun: command, brokers: [:primary]), 1) end

    {broker, {:ok, root}} = Broker.create_topic(node_broker.(), "events", 4)
    {_broker, {:ok, {_name, scratch_seq}}} = Broker.create_topic(broker, "scratch", 4)
    {here, other} = {Broker.journal(node_broker.()), node_broker.()}

    {other, {:ok, 1}} = Broker.open_group(other, "any", "scratch")
    in_flight = read.()
    {_other, {:ok, 1}} = Broker.open_group(other, "billing", "events")

    {here, :ok} = Broker.delete_topic(here, "scratch", scratch_seq)
    {here, {:ok, 2}} = Broker.open_group(here, "billing", "events")
    generation = Bitwise.bsl(2, 32) + 1
    {here, :ok} = Broker.commit_offset(here, "billing", "events", %{root => {0, 10}}, generation)

    # what `BrokerServer` does with a read that lands
    {journaled, here} = Broker.take_journal(here)
    here = here |> Broker.put_cache(in_flight, []) |> Broker.replay_journal(journaled)
    assert Broker.committed_offsets(here, "billing", "events") == %{root => {0, 10}}

    {here, :ok} = Broker.commit_offset(here, "billing", "events", %{root => {0, 20}}, generation)
    assert Broker.committed_offsets(here, "billing", "events") == %{root => {0, 20}}
    assert DSRSM.committed_offsets(read.(), "billing", "events") == %{root => {0, 20}}
  end

  test "metadata mutations are committed to the Raft cluster, and the cache matches it" do
    cluster = :"bs_meta_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)
    router_topology = :persistent_term.get({CoordinatorRouter, :topology}, nil)
    on_exit(fn -> :persistent_term.put({CoordinatorRouter, :topology}, router_topology) end)

    brokers = for _ <- 1..3, do: start_replication()

    {:ok, control} =
      BrokerServer.start_link("unused",
        brokers: brokers,
        replication_factor: 3,
        segment_max_bytes: Record.encoded_size(Record.new("value", key: "key")),
        metadata_cluster: cluster
      )

    {:ok, root} = BrokerServer.create_topic(control, "events", 4)
    {:ok, _placements} = BrokerServer.produce(control, "events", [Record.new("v", key: "k")])

    # the topic and segment live in the replicated Raft state (queried directly), proving the
    # control-plane mutations went through the log rather than only a local map
    {:ok, replicated} = MetadataServer.query({cluster, node()}, & &1)
    assert Metadata.get_topic(replicated, "events").name == "events"
    assert Metadata.segments_of_range(replicated, root) != []

    # and the broker's local cache is the replicated state (read-your-writes), but for one field: a
    # segment's `opened_at` is the timestamp the leader wrote into the log entry, which the reply does not
    # carry, so the cache stamps its own clock until a re-seed installs the replicated value
    cached = BrokerServer.metadata(control)
    assert without_opened_at(cached) == without_opened_at(replicated)

    for {id, segment} <- replicated.segments do
      assert is_integer(segment.opened_at)
      assert abs(cached.segments[id].opened_at - segment.opened_at) < 5_000
    end

    # and consumer-group coordination routes to the leader of the group the broker joined
    assert CoordinatorRouter.topology() == %{leader_of: {cluster, node()}}

    :ok = BrokerServer.stop(control)
  end

  test "a restarted broker serves reads of pre-restart data (range state recovery)" do
    cluster = :"bs_meta_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)
    repl = start_replication()

    {:ok, first} = BrokerServer.start_link("unused", brokers: [repl], metadata_cluster: cluster)
    {:ok, root} = BrokerServer.create_topic(first, "events", 4)
    {:ok, _} = BrokerServer.produce(first, "events", for(i <- 1..5, do: Record.new("v#{i}", key: "k#{i}")))
    :ok = BrokerServer.stop(first)

    # A fresh broker over the SAME metadata cluster and replication server, the restart shape the
    # chaos harness exercises. Before range-state recovery its empty offsets map clamped every read
    # to :eof at offset 0, so durable pre-restart data was unreadable until the next produce.
    {:ok, second} = BrokerServer.start_link("unused", brokers: [repl], metadata_cluster: cluster)

    {:ok, records} = BrokerServer.read(second, root, 0, 100)
    assert Enum.map(records, & &1.value) == for(i <- 1..5, do: "v#{i}")

    # The fetch_range path (what the chaos verify uses) works too.
    assert length(ReadBack.values(second, "events")) == 5

    # And producing continues cleanly after the restart (recovered offsets + segment seq floor).
    {:ok, _} = BrokerServer.produce(second, "events", [Record.new("v6", key: "k6")])
    {:ok, all} = BrokerServer.read(second, root, 0, 100)
    assert length(all) == 6

    :ok = BrokerServer.stop(second)
  end

  test "a range whose messages all expired goes on from its own offset after two sweeps and a restart" do
    cluster = :"bs_meta_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)
    later = System.system_time(:millisecond) + 3_600_000

    opts = [
      brokers: [start_replication()],
      metadata_cluster: cluster,
      segment_max_bytes: 1
    ]

    {:ok, first} = BrokerServer.start_link("unused", opts)
    {:ok, root} = BrokerServer.create_topic(first, "events", 4)
    expiring = &Record.new(&1, key: "k", headers: [{"malachi-ttl-ms", "1"}])
    for value <- ["a", "b", "c"], do: {:ok, _} = BrokerServer.produce(first, "events", [expiring.(value)])

    segments = fn server -> server |> BrokerServer.metadata() |> Metadata.segments_of_range(root) end
    BrokerServer.request_rolls(first, Enum.filter(segments.(first), &(&1.state == :active)))
    wait_until!(fn -> Enum.all?(segments.(first), &(&1.state == :sealed)) end)

    for _ <- 1..2 do
      %{ttl: ttl} = Retention.plan(BrokerServer.metadata(first), later, %{})
      for id <- ttl, do: assert(BrokerServer.delete_segment(first, id, :ttl) == :ok)
    end

    # the last one stays, and a sweep that is sure of itself is refused by the replicated state
    assert [%{id: last, start_offset: 2}] = segments.(first)
    assert BrokerServer.delete_segment(first, last, :ttl) == {:error, :last_segment}
    :ok = BrokerServer.stop(first)

    {:ok, second} = BrokerServer.start_link("unused", opts)
    on_exit(fn -> stop_quietly(second) end)
    assert {:ok, %{^root => {3, 3}}} = BrokerServer.produce(second, "events", [Record.new("d", key: "k")])

    # a consumer that had read all three gets the new one, and one that had read none is told of no loss
    assert {:ok, [%{value: "d"}], {0, 4}, []} = BrokerServer.read_consume(second, root, {0, 3}, 10)

    assert {:ok, [%{value: "d"}], {0, 4}, [%{cause: :ttl, offsets: 2}]} =
             BrokerServer.read_consume(second, root, :start, 10)

    assert {:ok, %{ranges: %{^root => %{ttl_span: {0, 2}}}}} = MetadataServer.query({cluster, node()}, & &1)
  end

  test "creating a topic under a long name is answered by the Raft log, whatever this node's cache holds" do
    cluster = :"bs_meta_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)
    RouterTopology.clear()

    {:ok, control} =
      BrokerServer.start_link("unused",
        brokers: [start_replication()],
        metadata_cluster: cluster,
        brokers_refresh_interval: 3_600_000
      )

    on_exit(fn -> stop_quietly(control) end)
    vnode = {cluster, node()}
    longer = String.duplicate("t", 201)
    assert LogApi.create_topic(control, longer) == {:error, :invalid_topic_name}

    # created, then deleted, through another node: this one's cache hears of neither
    {:ok, {:ok, _root}} = MetadataServer.command(vnode, {:create_topic, longer, 8})
    assert BrokerServer.topic_policy_name(control, longer) == {:error, :no_such_topic}
    assert LogApi.create_topic(control, longer) == {:error, :already_exists}

    {:ok, _deleted} = MetadataServer.command(vnode, {:delete_topic, longer})
    assert LogApi.create_topic(control, longer) == {:error, :invalid_topic_name}

    {:ok, replicated} = MetadataServer.query(vnode, & &1)
    assert replicated.topics == %{}
  end

  test "a topic created under the name of a deleted one is another topic, on every broker and on disk" do
    cluster = :"bs_meta_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)
    opts = [brokers: [start_replication()], metadata_cluster: cluster, brokers_refresh_interval: 3_600_000]
    {:ok, one} = BrokerServer.start_link("unused", opts)
    {:ok, two} = BrokerServer.start_link("unused", opts)
    on_exit(fn -> Enum.each([one, two], &stop_quietly/1) end)

    {:ok, old_root} = BrokerServer.create_topic(one, "orders", 4)
    {:ok, _} = BrokerServer.produce(one, "orders", for(i <- 1..5, do: Record.new("old#{i}", key: "k#{i}")))
    {:ok, 1} = BrokerServer.open_group(one, "billing", "orders")
    :ok = BrokerServer.delete_topic(one, "orders", elem(old_root, 1))

    # `two` heard of neither the first topic nor its delete, and its own counters start from nothing: under
    # the old ids its first segment would be the deleted topic's, whose directory is still on disk
    {:ok, new_root} = BrokerServer.create_topic(two, "orders", 4)
    assert new_root != old_root

    {:ok, _} = BrokerServer.produce(two, "orders", [Record.new("new1", key: "k1"), Record.new("new2", key: "k2")])
    assert ReadBack.values(two, "orders") == ["new1", "new2"]

    # what the old topic handed out names nothing here
    assert BrokerServer.read_consume(two, old_root, :start, 10) == {:error, :no_such_range}

    assert {:ok, 3} = BrokerServer.open_group(two, "billing", "orders")
  end

  test "a delete of another topic of the name is refused, and one still queued when its caller gave up never happens" do
    cluster = :"bs_meta_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)
    opts = [brokers: [start_replication()], metadata_cluster: cluster, brokers_refresh_interval: 3_600_000]
    {:ok, broker} = BrokerServer.start_link("unused", opts)
    on_exit(fn -> stop_quietly(broker) end)
    {:ok, {"orders", seq} = root} = BrokerServer.create_topic(broker, "orders", 4)

    assert BrokerServer.delete_topic(broker, "orders", seq + 1) == {:error, :topic_changed}
    assert BrokerServer.delete_topic(broker, "nope", 0) == {:error, :no_such_topic}

    :ok = :sys.suspend(broker)

    try do
      # the broker cannot take the request within the caller's 4 s
      assert {:timeout, _call} = catch_exit(BrokerServer.delete_topic(broker, "orders", seq))
    after
      :ok = :sys.resume(broker)
    end

    # the broker now reaches the stale request and drops it
    _ = :sys.get_state(broker)
    assert BrokerServer.active_range_ids(broker, "orders") == [root]
    assert {:ok, metadata} = MetadataServer.query({cluster, node()}, & &1)
    assert Map.keys(metadata.topics) == ["orders"]
  end

  test "a refresh after a topic was deleted and created again keeps the new one, and what was written to it" do
    cluster = :"bs_meta_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)
    opts = [brokers: [start_replication()], metadata_cluster: cluster, brokers_refresh_interval: 3_600_000]
    {:ok, broker} = BrokerServer.start_link("unused", opts)
    on_exit(fn -> stop_quietly(broker) end)
    {:ok, old_root} = BrokerServer.create_topic(broker, "orders", 4)
    :ok = BrokerServer.reconcile_now(broker)

    :ok = BrokerServer.delete_topic(broker, "orders", elem(old_root, 1))
    {:ok, new_root} = BrokerServer.create_topic(broker, "orders", 4)
    {:ok, _} = BrokerServer.produce(broker, "orders", [Record.new("new1", key: "k1")])

    # the read already holds all three, and they are replayed over it
    :ok = BrokerServer.reconcile_now(broker)
    assert BrokerServer.active_range_ids(broker, "orders") == [new_root]
    assert ReadBack.values(broker, "orders") == ["new1"]
    assert {:ok, _} = BrokerServer.produce(broker, "orders", [Record.new("new2", key: "k1")])
  end

  describe "a range whose end the recovery could not learn (#273)" do
    # The broker comes back before the replication server holding the range's active segment, so the
    # recovery cannot learn where the durable records end. It used to seed the horizon at zero, and
    # every consume then answered an empty page, successfully, until the next reconcile: a consumer
    # cannot tell that from having caught up, and a single node now runs this path on every restart.
    setup do
      cluster = :"bs_meta_#{System.unique_integer([:positive])}"
      on_exit(fn -> MetadataServer.delete(cluster) end)
      directory = TmpDir.path("malachi_unrecovered")
      on_exit(fn -> File.rm_rf!(directory) end)
      name = :"unrecovered_repl_#{System.unique_integer([:positive])}"
      opts = [brokers: [{name, node()}], metadata_cluster: cluster, brokers_refresh_interval: 3_600_000]

      {:ok, repl} = ReplicationServer.start_link(directory: directory, name: name)
      {:ok, first} = BrokerServer.start_link("unused", opts)
      {:ok, _root} = BrokerServer.create_topic(first, "events", 4)
      {:ok, _} = BrokerServer.produce(first, "events", for(i <- 1..5, do: Record.new("v#{i}", key: "k#{i}")))
      :ok = BrokerServer.stop(first)
      :ok = GenServer.stop(repl)

      # Only the broker comes back: its recovery asks a replication server that is not there.
      {:ok, broker} = BrokerServer.start_link("unused", opts)
      on_exit(fn -> stop_quietly(broker) end)

      start_repl = fn ->
        {:ok, pid} = ReplicationServer.start_link(directory: directory, name: name)
        on_exit(fn -> stop_quietly(pid) end)
        pid
      end

      %{broker: broker, start_repl: start_repl}
    end

    test "refuses the fetch instead of answering an empty page", %{broker: broker} do
      assert ReadBack.values(broker, "events") == {:error, :metadata_unavailable}
      # A long poll is refused too, and at once, rather than held on an end it can never pass.
      started = System.monotonic_time(:millisecond)
      {:ok, position, view, reporter} = BrokerServer.fetch_range(broker, {"events", 0}, :earliest, 5_000)
      assert System.monotonic_time(:millisecond) - started < 1_000, "the long poll was held"

      assert ConsumeStreams.read_page(view, {"events", 0}, position, 100, 1_048_576, reporter) ==
               {:error, :metadata_unavailable}
    end

    test "serves every durable record once a reconcile learns the end", %{broker: broker, start_repl: start_repl} do
      start_repl.()
      :ok = BrokerServer.reconcile_now(broker)

      assert broker |> ReadBack.values("events") |> Enum.sort() == Enum.sort(for(i <- 1..5, do: "v#{i}"))
    end

    # The answer ends the wait even when it is exactly what the frontend planned: a range whose counter
    # already holds its true end (an empty range, or one a probe raced) must not keep refusing consumes
    # until the next reconcile because the produce had nothing to correct.
    test "a produce whose answer matches the plan ends the wait too", %{broker: broker, start_repl: start_repl} do
      range_id = {"events", 0}
      # The boot reconcile has run, with the primary still down, so nothing but the produce below can end
      # the wait (the periodic one is an hour away).
      :ok = BrokerServer.reconcile_now(broker)
      assert Broker.unrecovered?(:sys.get_state(broker).broker, range_id)

      start_repl.()
      # The counter already holds the true end (5), and the range is still waiting: the plan for the next
      # record is offset 5, which is exactly what the primary will answer.
      :sys.replace_state(broker, fn state ->
        broker_state = state.broker
        %{state | broker: %{broker_state | offsets: Map.put(broker_state.offsets, range_id, 5)}}
      end)

      assert {:ok, _} = BrokerServer.produce(broker, "events", [Record.new("v6", key: "k6")])
      refute Broker.unrecovered?(:sys.get_state(broker).broker, range_id)
    end

    test "a produce is not held back, and its primary's answer ends the wait", %{broker: broker, start_repl: start_repl} do
      start_repl.()

      # Before any reconcile: the produce lands, and the end its primary assigns is the range's end.
      assert {:ok, _} = BrokerServer.produce(broker, "events", [Record.new("v6", key: "k6")])

      assert broker |> ReadBack.values("events") |> Enum.sort() == Enum.sort(for(i <- 1..6, do: "v#{i}"))
    end
  end

  test "a restarted broker AND replication server serve reads of pre-restart data" do
    # The test above restarts the broker while keeping the replication server alive, so its segment
    # logs stay open and the recovered read horizon is right by accident. A container restart takes
    # both down, and then the recovery asked a server whose logs map was empty, got told the segment
    # held nothing, and set the horizon to zero. Every read then clamped to :eof before it could reach
    # the cold-segment recovery in the read path, which is the deadlock: no read, so no open segment,
    # so no horizon, so no read. Only a produce broke it.
    cluster = :"bs_meta_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)
    directory = TmpDir.path("malachi_cold")
    on_exit(fn -> File.rm_rf!(directory) end)

    # A REGISTERED server, so its ref is {name, node} and survives the restart. An unregistered one is
    # referenced by pid, which a restart changes, and the recovery would then be asking a dead process
    # rather than a cold one: a different failure that would hide this one.
    name = :"cold_repl_#{System.unique_integer([:positive])}"
    {:ok, repl} = ReplicationServer.start_link(directory: directory, name: name)
    {:ok, first} = BrokerServer.start_link("unused", brokers: [{name, node()}], metadata_cluster: cluster)
    {:ok, root} = BrokerServer.create_topic(first, "events", 4)
    {:ok, _} = BrokerServer.produce(first, "events", for(i <- 1..5, do: Record.new("v#{i}", key: "k#{i}")))
    :ok = BrokerServer.stop(first)
    :ok = GenServer.stop(repl)

    # Both come back over the same directory and the same metadata cluster, holding nothing in memory.
    {:ok, cold_repl} = ReplicationServer.start_link(directory: directory, name: name)
    {:ok, second} = BrokerServer.start_link("unused", brokers: [{name, node()}], metadata_cluster: cluster)

    assert {:ok, records} = BrokerServer.read(second, root, 0, 100)
    assert Enum.map(records, & &1.value) == for(i <- 1..5, do: "v#{i}")

    assert length(ReadBack.values(second, "events")) == 5,
           "a cold replication server must not report durable records as drained"

    :ok = BrokerServer.stop(second)
    :ok = GenServer.stop(cold_repl)
  end

  test "a restarted broker reads its active segment up to what a quorum holds, before any new produce" do
    # The read horizon of the consume streams (`Malachi.Broker.durable_end/2`) lived only in the memory of
    # the frontend that answered the produces, so after a restart an active segment read nothing until the
    # next produce: empty, successful pages over acknowledged records (the chaos drill's verify after a
    # rolling restart). Recovery now seeds it from what a quorum of the segment's replicas holds.
    cluster = :"bs_meta_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)

    names =
      for i <- 1..3 do
        directory = TmpDir.path("malachi_horizon_#{i}")
        on_exit(fn -> File.rm_rf!(directory) end)
        name = :"horizon_repl_#{i}_#{System.unique_integer([:positive])}"
        {:ok, _repl} = ReplicationServer.start_link(directory: directory, name: name)
        {name, directory}
      end

    brokers = for {name, _directory} <- names, do: {name, node()}
    {:ok, first} = BrokerServer.start_link("unused", brokers: brokers, replication_factor: 3, metadata_cluster: cluster)
    {:ok, root} = BrokerServer.create_topic(first, "events", 4)
    {:ok, _} = BrokerServer.produce(first, "events", for(i <- 1..5, do: Record.new("v#{i}", key: "k#{i}")))
    assert Broker.durable_end(:sys.get_state(first).broker, root) == 5
    [segment] = Metadata.segments_of_range(BrokerServer.metadata(first), root)
    :ok = BrokerServer.stop(first)

    # one follower down: the primary and the other follower are a quorum of three
    [_primary, {down, _node} | _] = segment.replica_set
    :ok = GenServer.stop(down)

    {:ok, second} =
      BrokerServer.start_link("unused", brokers: brokers, replication_factor: 3, metadata_cluster: cluster)

    assert Broker.durable_end(:sys.get_state(second).broker, root) == 5
    :ok = BrokerServer.stop(second)

    # the other follower down too: one answer is not a quorum, and nothing is seeded
    [_primary, _down, {also_down, _node}] = segment.replica_set
    :ok = GenServer.stop(also_down)
    {:ok, third} = BrokerServer.start_link("unused", brokers: brokers, replication_factor: 3, metadata_cluster: cluster)
    assert Broker.durable_end(:sys.get_state(third).broker, root) == 0
    :ok = BrokerServer.stop(third)
  end

  test "records a produce through one frontend answered are readable through another once it restarts" do
    # The guarantee recovery exists for, pinned before anything moves the recovery off the loop (#46, #283):
    # frontend B never answered these produces, so it learns where the range ends, and how far a quorum
    # holds it, only from the primaries and the replicas, at boot.
    cluster = :"bs_meta_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)
    brokers = for {name, _directory} <- named_replicas("malachi_cross_frontend"), do: {name, node()}
    opts = [brokers: brokers, replication_factor: 3, metadata_cluster: cluster]

    {:ok, frontend_a} = BrokerServer.start_link("unused", opts)
    on_exit(fn -> stop_quietly(frontend_a) end)

    for topic <- ["events", "audit"] do
      {:ok, _root} = BrokerServer.create_topic(frontend_a, topic, 4)
    end

    {:ok, _} = BrokerServer.produce(frontend_a, "events", for(i <- 1..5, do: Record.new("e#{i}", key: "k#{i}")))
    {:ok, _} = BrokerServer.produce(frontend_a, "audit", for(i <- 1..3, do: Record.new("a#{i}", key: "k#{i}")))

    {:ok, frontend_b} = BrokerServer.start_link("unused", opts)
    assert frontend_b |> ReadBack.values("events") |> Enum.sort() == Enum.sort(for(i <- 1..5, do: "e#{i}"))
    assert frontend_b |> ReadBack.values("audit") |> Enum.sort() == Enum.sort(for(i <- 1..3, do: "a#{i}"))
    :ok = BrokerServer.stop(frontend_b)

    # more records through A while B is down, then B again: it reads every one of them
    {:ok, _} = BrokerServer.produce(frontend_a, "events", for(i <- 6..8, do: Record.new("e#{i}", key: "k#{i}")))
    {:ok, frontend_b} = BrokerServer.start_link("unused", opts)
    assert frontend_b |> ReadBack.values("events") |> Enum.sort() == Enum.sort(for(i <- 1..8, do: "e#{i}"))
    :ok = BrokerServer.stop(frontend_b)
  end

  # Three registered replication servers (refs survive a broker restart), each `{name, directory}`.
  defp named_replicas(prefix, opts \\ []) do
    for i <- 1..3 do
      directory = TmpDir.path("#{prefix}_#{i}")
      on_exit(fn -> File.rm_rf!(directory) end)
      name = :"#{prefix}_#{i}_#{System.unique_integer([:positive])}"
      {:ok, _repl} = ReplicationServer.start_link([directory: directory, name: name] ++ opts)
      {name, directory}
    end
  end

  test "a restarted broker whose horizon probe gets no quorum refuses consumes, rather than serve none" do
    # The end is learned (the primary answers) but the horizon is not (one answer of three is no quorum):
    # the records of the active segment are on disk and acknowledged, and a page that stopped short of them
    # came back empty and successful, as the single-node drill caught after a recreate.
    cluster = :"bs_meta_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)
    replicas = named_replicas("malachi_pending_horizon")
    brokers = for {name, _directory} <- replicas, do: {name, node()}

    {:ok, first} = BrokerServer.start_link("unused", brokers: brokers, replication_factor: 3, metadata_cluster: cluster)
    {:ok, root} = BrokerServer.create_topic(first, "events", 4)
    {:ok, _} = BrokerServer.produce(first, "events", for(i <- 1..5, do: Record.new("v#{i}", key: "k#{i}")))
    [%{replica_set: [_primary | followers]}] = Metadata.segments_of_range(BrokerServer.metadata(first), root)
    :ok = BrokerServer.stop(first)
    for {name, _node} <- followers, do: :ok = GenServer.stop(name)

    {:ok, second} =
      BrokerServer.start_link("unused", brokers: brokers, replication_factor: 3, metadata_cluster: cluster)

    assert ReadBack.values(second, "events") == {:error, :metadata_unavailable}
    # a long poll is answered at once, for its read to refuse, rather than held on a horizon nothing raises
    started = System.monotonic_time(:millisecond)
    {:ok, position, view, reporter} = BrokerServer.fetch_range(second, root, :earliest, 5_000)
    assert System.monotonic_time(:millisecond) - started < 1_000, "the long poll was held"
    assert ConsumeStreams.read_page(view, root, position, 100, 1_048_576, reporter) == {:error, :metadata_unavailable}

    # the followers come back: the next pass learns the horizon, and every record is served
    for {name, _node} <- followers do
      {^name, directory} = List.keyfind(replicas, name, 0)
      {:ok, _repl} = ReplicationServer.start_link(directory: directory, name: name)
    end

    :ok = BrokerServer.reconcile_now(second)
    assert second |> ReadBack.values("events") |> Enum.sort() == Enum.sort(for(i <- 1..5, do: "v#{i}"))
    :ok = BrokerServer.stop(second)
  end

  test "the horizon a restart learns is the end a quorum reached, not the furthest, and is not asked again" do
    cluster = :"bs_meta_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)
    brokers = for {name, _directory} <- named_replicas("malachi_quorum_end"), do: {name, node()}

    {:ok, first} = BrokerServer.start_link("unused", brokers: brokers, replication_factor: 3, metadata_cluster: cluster)
    {:ok, root} = BrokerServer.create_topic(first, "events", 4)
    {:ok, _} = BrokerServer.produce(first, "events", for(i <- 1..3, do: Record.new("v#{i}", key: "k#{i}")))
    [segment] = Metadata.segments_of_range(BrokerServer.metadata(first), root)
    :ok = BrokerServer.stop(first)

    # the primary alone holds two more: its copy ends at 5, the followers' at 3
    [primary | followers] = segment.replica_set
    extra = for i <- 4..5, do: Record.new("v#{i}", key: "k#{i}")
    {:ok, 4} = ReplicationServer.replicate(primary, segment.id, [primary], segment.start_offset, extra)

    {:ok, second} =
      BrokerServer.start_link("unused", brokers: brokers, replication_factor: 3, metadata_cluster: cluster)

    assert Broker.durable_end(:sys.get_state(second).broker, root) == 3, "the end a quorum of two reached"

    # the followers catch up; the horizon is known, so a later pass does not ask again
    for follower <- followers,
        do: {:ok, 4} = ReplicationServer.replicate(follower, segment.id, [follower], segment.start_offset, extra)

    :ok = BrokerServer.reconcile_now(second)
    assert Broker.durable_end(:sys.get_state(second).broker, root) == 3
    :ok = BrokerServer.stop(second)
  end

  test "a horizon a quorum answered while the range's end was not learned yet is asked again once it is" do
    # The primary misses the end probe the recovery makes (a slow open), while the followers answer the
    # horizon's: the range is unrecovered when the quorum's horizon arrives. Recorded then, clamped to the
    # end nobody knew, it read as a known horizon of zero, and the range served nothing until a produce.
    cluster = :"bs_meta_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)
    brokers = for {name, _directory} <- named_replicas("malachi_unrecovered_horizon"), do: {name, node()}

    {:ok, first} = BrokerServer.start_link("unused", brokers: brokers, replication_factor: 3, metadata_cluster: cluster)
    {:ok, root} = BrokerServer.create_topic(first, "events", 4)
    {:ok, _} = BrokerServer.produce(first, "events", for(i <- 1..5, do: Record.new("v#{i}", key: "k#{i}")))
    [%{replica_set: [{primary, _node} | _]}] = Metadata.segments_of_range(BrokerServer.metadata(first), root)
    :ok = BrokerServer.stop(first)

    gate = refuse_end_probes(primary)

    {:ok, second} =
      BrokerServer.start_link("unused", brokers: brokers, replication_factor: 3, metadata_cluster: cluster)

    assert Broker.unrecovered?(:sys.get_state(second).broker, root)

    # the primary answers again: the next pass learns the end, and the horizon with it
    send(gate, :answer)
    :ok = BrokerServer.reconcile_now(second)
    assert Broker.durable_end(:sys.get_state(second).broker, root) == 5
    :ok = BrokerServer.stop(second)
  end

  # Puts a proxy under `name`, in front of the server registered there: it answers the recovery's end probe
  # (`durable_end`) as a failed copy until it is sent `:answer`, and forwards everything else, so the horizon's
  # probe (`durable_stats`) reaches the server.
  defp refuse_end_probes(name) do
    server = Process.whereis(name)
    Process.unregister(name)

    proxy =
      spawn(fn ->
        Process.register(self(), name)
        end_probe_proxy(server, true)
      end)

    on_exit(fn -> Process.exit(proxy, :kill) end)
    wait_until!(fn -> Process.whereis(name) == proxy end)
    proxy
  end

  defp end_probe_proxy(server, refusing?) do
    receive do
      :answer ->
        end_probe_proxy(server, false)

      {:"$gen_call", from, {:durable_end, _segment_id, _base}} when refusing? ->
        GenServer.reply(from, {:error, {:storage, :failed}})
        end_probe_proxy(server, refusing?)

      message ->
        send(server, message)
        end_probe_proxy(server, refusing?)
    end
  end

  # Creates `prefix_1`, `prefix_2`, ... (one record each, the topic's own name) until two of them have
  # different primaries, and returns them. Fails after `limit` topics rather than looping forever.
  defp create_until_two_primaries(broker, prefix, limit) do
    Enum.reduce_while(1..limit, [], fn i, topics ->
      topic = "#{prefix}_#{i}"
      {:ok, _root} = BrokerServer.create_topic(broker, topic, 4)
      {:ok, _} = BrokerServer.produce(broker, topic, [Record.new(topic, key: "k")])
      topics = topics ++ [topic]
      metadata = BrokerServer.metadata(broker)
      primaries = topics |> Enum.map(&primary_of(metadata, &1)) |> Enum.uniq()

      cond do
        length(primaries) > 1 -> {:halt, topics}
        i == limit -> flunk("#{limit} topics all landed on one primary")
        true -> {:cont, topics}
      end
    end)
  end

  defp primary_of(metadata, topic) do
    [%{replica_set: [primary | _]}] =
      Enum.flat_map(Metadata.active_ranges_of_topic(metadata, topic), &Metadata.segments_of_range(metadata, &1.id))

    primary
  end

  # Puts a proxy under `name`, in front of the server registered there, that HOLDS every end probe
  # (`durable_end`) unanswered until it is sent `:answer`, then hands the held ones to the server and forwards
  # everything until it is sent `:hold` again. Everything else is forwarded at once, so the horizon probes
  # reach the server.
  # Unlike `refuse_end_probes/1`, a held probe costs its caller the whole bound, as an unreachable primary
  # does (a peer that drops packets rather than refusing them).
  defp hold_end_probes(name) do
    server = Process.whereis(name)
    Process.unregister(name)

    proxy =
      spawn(fn ->
        Process.register(self(), name)
        holding_proxy(server, [])
      end)

    on_exit(fn -> Process.exit(proxy, :kill) end)
    wait_until!(fn -> Process.whereis(name) == proxy end)
    proxy
  end

  defp holding_proxy(server, held) when is_list(held) do
    receive do
      :answer ->
        for message <- Enum.reverse(held), do: send(server, message)
        forwarding_proxy(server)

      {:"$gen_call", _from, {:durable_end, _segment_id, _base}} = message ->
        holding_proxy(server, [message | held])

      :hold ->
        holding_proxy(server, held)

      message ->
        send(server, message)
        holding_proxy(server, held)
    end
  end

  defp forwarding_proxy(server) do
    receive do
      :hold ->
        holding_proxy(server, [])

      :answer ->
        forwarding_proxy(server)

      message ->
        send(server, message)
        forwarding_proxy(server)
    end
  end

  # `count` topics produced to through a broker that is then stopped, over three registered replicas whose
  # end probes are all held: what a restart sees when no primary answers within the bound.
  defp restart_with_held_primaries(prefix, count, opts \\ []) do
    {gate, opts} = Keyword.pop(opts, :gate, &hold_end_probes/1)
    cluster = :"bs_meta_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)
    brokers = for {name, _directory} <- named_replicas(prefix), do: {name, node()}
    broker_opts = [brokers: brokers, replication_factor: 3, metadata_cluster: cluster] ++ opts

    {:ok, first} = BrokerServer.start_link("unused", broker_opts)

    for i <- 1..count do
      {:ok, _root} = BrokerServer.create_topic(first, "held_#{i}", 4)
      {:ok, _} = BrokerServer.produce(first, "held_#{i}", [Record.new("v#{i}", key: "k")])
    end

    :ok = BrokerServer.stop(first)
    gates = for {name, _node} <- brokers, do: gate.(name)
    {broker_opts, gates}
  end

  test "a restart with no primary answering costs one probe bound, not one per range" do
    # The defect (#283, Part 2 at boot): `init` and the boot reconcile each asked every range's primary in
    # turn, 250ms apiece, so eight silent primaries held the node for four seconds before its first answer.
    {broker_opts, gates} = restart_with_held_primaries("malachi_held_boot", 8)

    {elapsed_us, broker} =
      :timer.tc(fn ->
        {:ok, broker} = BrokerServer.start_link("unused", broker_opts)
        _ = BrokerServer.metadata(broker)
        broker
      end)

    on_exit(fn -> stop_quietly(broker) end)
    assert elapsed_us < 1_500_000, "the restart took #{div(elapsed_us, 1000)}ms with 8 silent primaries"

    # Nothing was learned, so nothing is served as if it had been.
    assert ReadBack.values(broker, "held_1") == {:error, :metadata_unavailable}

    {elapsed_us, :ok} = :timer.tc(fn -> BrokerServer.reconcile_now(broker) end)
    assert elapsed_us < 1_000_000, "one pass took #{div(elapsed_us, 1000)}ms with 8 silent primaries"

    # The primaries answer again: the next pass learns every end, and every record is served.
    for gate <- gates, do: send(gate, :answer)
    :ok = BrokerServer.reconcile_now(broker)

    for i <- 1..8, do: assert(ReadBack.values(broker, "held_#{i}") == ["v#{i}"])
  end

  test "the loop answers its clients while every tick's end probes wait on silent primaries" do
    # The defect (#283, Part 2 on every tick): the probes ran on this loop each time a reconcile applied, so
    # a tick with M silent primaries held every client of the node for M x 250ms, longer than the tick.
    {broker_opts, _gates} = restart_with_held_primaries("malachi_held_tick", 6, brokers_refresh_interval: 50)
    {:ok, broker} = BrokerServer.start_link("unused", broker_opts)
    on_exit(fn -> stop_quietly(broker) end)
    # The boot reconcile runs on this loop by design, bounded by one probe (the test above): what is
    # measured here is every tick after it.
    _ = BrokerServer.metadata(broker)

    latencies =
      for _i <- 1..40 do
        {elapsed_us, _metadata} = :timer.tc(fn -> BrokerServer.metadata(broker) end)
        Process.sleep(25)
        elapsed_us
      end

    assert Enum.max(latencies) < 150_000,
           "a call waited #{div(Enum.max(latencies), 1000)}ms behind the end probes of a tick"
  end

  test "a restarted broker serves the ranges it recovered while another range's primary is still silent" do
    cluster = :"bs_meta_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)
    brokers = for {name, _directory} <- named_replicas("malachi_held_partial"), do: {name, node()}
    broker_opts = [brokers: brokers, replication_factor: 3, metadata_cluster: cluster]
    {:ok, first} = BrokerServer.start_link("unused", broker_opts)

    # Placement picks each topic's primary, so topics are created until two of them landed on different
    # primaries. A fixed count of topics could land every primary on one replica, and the test would then
    # have no side to compare against (it did, on CI, with nine).
    topics = create_until_two_primaries(first, "partial", 30)
    metadata = BrokerServer.metadata(first)
    :ok = BrokerServer.stop(first)

    # Only the first topic's primary has its end probes held: its topics wait, the rest do not.
    [{silent, _node} | _] = Enum.map(topics, &primary_of(metadata, &1))
    gate = hold_end_probes(silent)

    {waiting, served} = Enum.split_with(topics, &(primary_of(metadata, &1) == {silent, node()}))
    assert waiting != [] and served != [], "the topics must have primaries on both sides"

    {:ok, broker} = BrokerServer.start_link("unused", broker_opts)
    on_exit(fn -> stop_quietly(broker) end)

    for topic <- served, do: assert(ReadBack.values(broker, topic) == [topic])
    for topic <- waiting, do: assert(ReadBack.values(broker, topic) == {:error, :metadata_unavailable})

    send(gate, :answer)
    :ok = BrokerServer.reconcile_now(broker)
    for topic <- waiting, do: assert(ReadBack.values(broker, topic) == [topic])
  end

  test "an end probe that times out never takes back an end the loop already learned" do
    # A primary that does not answer within the bound is `:unreachable`, and a range whose end this loop
    # already knows (here from its boot and a produce since) keeps it: it is not marked unrecovered again,
    # and the seeds are monotone, so nothing it served is taken back (`Malachi.Broker.seed_unrecovered_range/3`).
    {broker_opts, gates} = restart_with_held_primaries("malachi_held_known", 1)
    for gate <- gates, do: send(gate, :answer)
    {:ok, broker} = BrokerServer.start_link("unused", broker_opts)
    on_exit(fn -> stop_quietly(broker) end)
    assert ReadBack.values(broker, "held_1") == ["v1"]

    {:ok, _} = BrokerServer.produce(broker, "held_1", [Record.new("v2", key: "k")])

    for gate <- gates, do: send(gate, :hold)
    :ok = BrokerServer.reconcile_now(broker)
    assert broker |> ReadBack.values("held_1") |> Enum.sort() == ["v1", "v2"]
    refute Broker.unrecovered?(:sys.get_state(broker).broker, root_of(broker, "held_1"))
  end

  test "a range created while a pass of end probes waits is still served when the pass lands without it" do
    # The pass took its plan before this loop registered the new range's segment, so it asked nothing about
    # it. Taking that silence for an unreachable primary marked the brand new range unrecovered, and its
    # reads were refused until the next pass, which the suite caught as a producer stream's empty topic
    # answering `metadata_unavailable` (#283). The held primaries make every pass wait one probe bound,
    # which is the window the stream is opened in.
    {broker_opts, _gates} = restart_with_held_primaries("malachi_held_midpass", 1, brokers_refresh_interval: 50)
    {:ok, broker} = BrokerServer.start_link("unused", broker_opts)
    on_exit(fn -> stop_quietly(broker) end)
    _ = BrokerServer.metadata(broker)

    ref = range_probe_ref!(broker)
    {:ok, root} = BrokerServer.create_topic(broker, "opened_mid_pass", 4)
    {:ok, _token, _segment, _primary} = BrokerServer.open_stream(broker, root)
    assert %{range_probe: %{ref: ^ref}} = :sys.get_state(broker), "the stream must open while the pass waits"
    await_range_probe!(broker, ref)

    refute Broker.unrecovered?(:sys.get_state(broker).broker, root)
    assert ReadBack.values(broker, "opened_mid_pass") == []
  end

  test "a range whose metadata vnode went silent is still recovered once its primary answers" do
    # The end probes ask about the cache this loop serves from, which keeps a silent vnode's topics from
    # its last read. Asked about the fresh read alone, where that vnode is empty, they never asked about
    # those ranges again, and a range a restart left unrecovered refused its reads for as long as the
    # vnode stayed silent, its primary answering or not.
    suffix = System.unique_integer([:positive])
    vnode = :"bs_kept_#{suffix}"
    on_exit(fn -> MetadataServer.delete(vnode) end)
    {:ok, _server_id} = MetadataServer.start(vnode, [node()])
    brokers = for {name, _directory} <- named_replicas("malachi_kept_vnode"), do: {name, node()}

    broker_opts = [
      brokers: brokers,
      replication_factor: 3,
      metadata_vnodes: [{vnode, 0, [node()]}],
      bootstrap_orchestrator: fn -> false end,
      brokers_refresh_interval: 50
    ]

    {:ok, first} = BrokerServer.start_link("unused", broker_opts)
    {:ok, _root} = BrokerServer.create_topic(first, "kept", 4)
    {:ok, _} = BrokerServer.produce(first, "kept", [Record.new("v1", key: "k")])
    :ok = BrokerServer.stop(first)

    gates = for {name, _node} <- brokers, do: hold_end_probes(name)
    {:ok, broker} = BrokerServer.start_link("unused", broker_opts)
    on_exit(fn -> stop_quietly(broker) end)
    assert ReadBack.values(broker, "kept") == {:error, :metadata_unavailable}

    # Several reconciles read after the vnode went silent (one every 50ms, each failing at once), so the
    # cache keeps its topics from the boot read, as in the readiness test above.
    MetadataServer.delete(vnode)
    Process.sleep(300)
    for gate <- gates, do: send(gate, :answer)

    wait_until!(fn -> ReadBack.values(broker, "kept") == ["v1"] end, timeout: 5_000)
    assert BrokerServer.active_range_ids(broker, "kept") != [], "served from the cache the silent vnode left"
  end

  test "a pass of end probes keeps at most 32 of them in flight, and the boot does not wait it out" do
    # All of a node's end probes at once queued a call per range in each primary's replication server on
    # every pass, more than it finished in a tick, so every probe missed its bound for good (#283). With the
    # cap, 70 silent primaries take three bounds, longer than the boot waits for them.
    test_pid = self()
    gate = fn name -> count_end_probes(name, test_pid) end
    {broker_opts, _gates} = restart_with_held_primaries("malachi_probe_cap", 70, gate: gate)

    {elapsed_us, broker} =
      :timer.tc(fn ->
        {:ok, broker} = BrokerServer.start_link("unused", broker_opts)
        _ = BrokerServer.metadata(broker)
        broker
      end)

    on_exit(fn -> stop_quietly(broker) end)
    assert elapsed_us < 1_000_000, "the boot waited #{div(elapsed_us, 1000)}ms on a pass of three bounds"
    assert %{range_probe: %{ref: _}} = :sys.get_state(broker), "the pass is still in flight after the boot"

    assert_receive {:end_probe_arrived, first_at}, 5_000
    in_first_bound = collect_end_probes(first_at + 200, 1)
    assert in_first_bound == 32, "#{in_first_bound} end probes were in flight at once"
  end

  test "a pass of end probes that crashes is logged and the next tick starts another" do
    {broker_opts, _gates} = restart_with_held_primaries("malachi_probe_down", 1, brokers_refresh_interval: 50)
    {:ok, broker} = BrokerServer.start_link("unused", broker_opts)
    on_exit(fn -> stop_quietly(broker) end)
    _ = BrokerServer.metadata(broker)

    log =
      ExUnit.CaptureLog.capture_log(fn ->
        _ = range_probe_ref!(broker)
        %{range_probe: %{ref: ref, pid: pid}} = :sys.get_state(broker)
        Process.exit(pid, :kill)
        await_range_probe!(broker, ref)
        _ = BrokerServer.metadata(broker)
      end)

    assert log =~ "killed"
    range_probe_ref!(broker)
  end

  # Counts the end probes that arrive within `until` (monotonic ms), one already counted.
  defp collect_end_probes(until, count) do
    receive do
      {:end_probe_arrived, at} when at <= until -> collect_end_probes(until, count + 1)
    after
      max(until - System.monotonic_time(:millisecond), 0) -> count
    end
  end

  # Puts a proxy under `name` that never answers an end probe and reports each one to `test_pid` as it
  # arrives, so a test sees how many are in flight at once. Everything else is forwarded.
  defp count_end_probes(name, test_pid) do
    server = Process.whereis(name)
    Process.unregister(name)

    proxy =
      spawn(fn ->
        Process.register(self(), name)
        counting_proxy(server, test_pid)
      end)

    on_exit(fn -> Process.exit(proxy, :kill) end)
    wait_until!(fn -> Process.whereis(name) == proxy end)
    proxy
  end

  defp counting_proxy(server, test_pid) do
    receive do
      {:"$gen_call", _from, {:durable_end, _segment_id, _base}} ->
        send(test_pid, {:end_probe_arrived, System.monotonic_time(:millisecond)})

      message ->
        send(server, message)
    end

    counting_proxy(server, test_pid)
  end

  # The ref of the pass of data-plane probes in flight, once there is one.
  defp range_probe_ref!(broker) do
    wait_until!(fn -> :sys.get_state(broker).range_probe != nil end)
    :sys.get_state(broker).range_probe.ref
  end

  # Returns once the pass identified by `ref` is no longer the one in flight: its result was applied.
  defp await_range_probe!(broker, ref) do
    wait_until!(fn -> not match?(%{range_probe: %{ref: ^ref}}, :sys.get_state(broker)) end, timeout: 5_000)
  end

  defp root_of(broker, topic) do
    [%{id: root}] = broker |> BrokerServer.metadata() |> Metadata.active_ranges_of_topic(topic)
    root
  end

  test "replicas that never answer the horizon probes do not hold the broker's loop" do
    # Each probe may wait its whole bound, and a range short of a quorum is asked on every pass. Asked
    # one replica at a time, eight ranges with two silent replicas cost the boot seconds, and on the loop
    # every reconcile too, with every client of the node waiting behind them.
    cluster = :"bs_meta_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)
    brokers = for {name, _directory} <- named_replicas("malachi_silent_probe"), do: {name, node()}

    {:ok, first} = BrokerServer.start_link("unused", brokers: brokers, replication_factor: 3, metadata_cluster: cluster)

    for i <- 1..8 do
      {:ok, _root} = BrokerServer.create_topic(first, "events_#{i}", 4)
      {:ok, _} = BrokerServer.produce(first, "events_#{i}", [Record.new("v", key: "k")])
    end

    :ok = BrokerServer.stop(first)

    # two replicas stay registered and answer only the end probe the recovery already made before the
    # horizon (at once, as a failed copy): the horizon's probes they never answer
    for {name, _node} <- tl(brokers) do
      :ok = GenServer.stop(name)
      start_mute_to_horizon(name)
    end

    {elapsed_us, second} =
      :timer.tc(fn ->
        {:ok, second} =
          BrokerServer.start_link("unused", brokers: brokers, replication_factor: 3, metadata_cluster: cluster)

        _ = BrokerServer.metadata(second)
        second
      end)

    # one bound for every probe at once (about 250 ms), not one per range (about 2 s) nor one per probe in turn
    # (about 4 s)
    assert elapsed_us < 1_500_000, "boot took #{div(elapsed_us, 1000)} ms"

    # every later pass asks again (no quorum answers), off the loop: while a pass waits on its probes, the
    # node answers, and the same pass is still the one in flight once it has
    wait_until!(fn -> match?(%{range_probe: %{ref: _}}, :sys.get_state(second)) end)
    %{range_probe: %{ref: probing}} = :sys.get_state(second)
    _metadata = BrokerServer.metadata(second)
    assert %{range_probe: %{ref: ^probing}} = :sys.get_state(second)

    :ok = BrokerServer.stop(second)
  end

  defp start_mute_to_horizon(name) do
    pid =
      spawn(fn ->
        Process.register(self(), name)
        mute_to_horizon()
      end)

    on_exit(fn -> Process.exit(pid, :kill) end)
    wait_until!(fn -> Process.whereis(name) == pid end)
  end

  defp mute_to_horizon do
    receive do
      {:"$gen_call", from, {:durable_end, _segment_id, _base}} -> GenServer.reply(from, {:error, {:storage, :failed}})
      _ignored -> :ok
    end

    mute_to_horizon()
  end

  test "under replication group commit, the ends a restart counts are flushed first" do
    # A replica's log counts the records it buffered and has not fsynced. A horizon seeded from those would
    # let a consumer read a record that a crash of the buffering replicas takes back.
    cluster = :"bs_meta_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)
    replicas = named_replicas("malachi_gc_horizon", group_commit: true, group_commit_interval_ms: 600_000)
    brokers = for {name, _directory} <- replicas, do: {name, node()}
    flush_all = fn -> for {name, _directory} <- replicas, do: send(name, :gc_flush) end

    {:ok, first} = BrokerServer.start_link("unused", brokers: brokers, replication_factor: 3, metadata_cluster: cluster)
    {:ok, root} = BrokerServer.create_topic(first, "events", 4)

    produce =
      Task.async(fn -> BrokerServer.produce(first, "events", for(i <- 1..3, do: Record.new("v#{i}", key: "k#{i}"))) end)

    wait_until!(fn -> flush_all.() && Task.yield(produce, 50) != nil end)
    [segment] = Metadata.segments_of_range(BrokerServer.metadata(first), root)
    :ok = BrokerServer.stop(first)

    # two more buffered on every copy, fsynced on none
    [primary, {follower, _node} | _] = segment.replica_set
    extra = for i <- 4..5, do: Record.new("v#{i}", key: "k#{i}")

    :ok =
      ReplicationServer.replicate_async(
        primary,
        segment.id,
        segment.replica_set,
        segment.start_offset,
        extra,
        self(),
        :extra
      )

    wait_until!(fn ->
      ReplicationServer.durable_end({follower, node()}, segment.id, segment.start_offset, 1_000) == 5
    end)

    {:ok, second} =
      BrokerServer.start_link("unused", brokers: brokers, replication_factor: 3, metadata_cluster: cluster)

    assert Broker.durable_end(:sys.get_state(second).broker, root) == 5

    # the follower's process dies, and with it whatever it had only buffered: what the horizon counted stays
    {^follower, directory} = List.keyfind(replicas, follower, 0)
    Process.flag(:trap_exit, true)
    Process.exit(Process.whereis(follower), :kill)
    wait_until!(fn -> Process.whereis(follower) == nil end)
    {:ok, _back} = ReplicationServer.start_link(directory: directory, name: follower)
    assert ReplicationServer.durable_end({follower, node()}, segment.id, segment.start_offset, 1_000) == 5
    :ok = BrokerServer.stop(second)
  end

  test "a restarted broker whose active segment's primary copy failed in storage still starts" do
    # Recovery asks the primary for the active segment's durable end. A copy latched as failed answers an
    # error, which must count as no answer (seated at zero, retried next tick), not crash the broker's init.
    cluster = :"bs_failed_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)
    directory = TmpDir.path("malachi_failed")

    on_exit(fn ->
      FaultySegmentStore.clear(directory)
      File.rm_rf!(directory)
    end)

    name = :"failed_repl_#{System.unique_integer([:positive])}"
    {:ok, repl} = ReplicationServer.start_link(directory: directory, name: name, store: FaultySegmentStore)
    on_exit(fn -> stop_quietly(repl) end)

    {:ok, first} = BrokerServer.start_link("unused", brokers: [{name, node()}], metadata_cluster: cluster)
    {:ok, root} = BrokerServer.create_topic(first, "events", 4)
    {:ok, _} = BrokerServer.produce(first, "events", for(i <- 1..5, do: Record.new("v#{i}", key: "k#{i}")))
    :ok = BrokerServer.stop(first)

    segment_id = {root, 0}
    FaultySegmentStore.fail(Layout.segment_directory(directory, segment_id), :sync, {:error, :eio})

    ExUnit.CaptureLog.capture_log(fn ->
      late = [Record.new("late", key: "late")]
      assert {:error, {:storage, :eio}} = ReplicationServer.follow({name, node()}, segment_id, 5, late)
      assert {:error, {:storage, :eio}} = ReplicationServer.durable_end({name, node()}, segment_id, 0)

      {:ok, second} = BrokerServer.start_link("unused", brokers: [{name, node()}], metadata_cluster: cluster)
      assert Process.alive?(second)
      assert BrokerServer.active_range_ids(second, "events") == [root]
      :ok = BrokerServer.stop(second)
    end)
  end

  test "a consume stream is woken by records produced through a different frontend" do
    # A consume stream armed on one frontend must be woken when its range grows through another, or a topic
    # written on one node and streamed from another delivers nothing, with no error anywhere and both nodes
    # healthy.
    cluster = :"bs_consume_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)

    name = :"consume_repl_#{System.unique_integer([:positive])}"
    directory = TmpDir.path("malachi_consume")
    on_exit(fn -> File.rm_rf!(directory) end)
    {:ok, repl} = ReplicationServer.start_link(directory: directory, name: name)
    on_exit(fn -> stop_quietly(repl) end)

    opts = [brokers: [{name, node()}], metadata_cluster: cluster, brokers_refresh_interval: 100]
    {:ok, writer} = BrokerServer.start_link("unused", opts)
    {:ok, streamer} = BrokerServer.start_link("unused", opts)
    on_exit(fn -> stop_quietly(writer) end)
    on_exit(fn -> stop_quietly(streamer) end)

    {:ok, root} = BrokerServer.create_topic(writer, "events", 4)
    # the streamer learns of the topic on its next refresh
    {:ok, token, _position, _server} = open_consume_once_known(streamer, root)

    assert_receive {:consume_wake, ^token, _view, _reporter}, 3_000
    :ok = BrokerServer.arm_consume(streamer, token, 0)

    # produced through the OTHER broker, so nothing on the streamer's own path wakes the stream
    {:ok, _} = BrokerServer.produce(writer, "events", [Record.new("v1", key: "k1")])

    assert_receive {:consume_wake, ^token, view, _reporter}, 3_000
    assert ReadView.fetch_end(view, root) == {:ok, 1}
  end

  test "a purge applies on the frontend that ran it at once, and on another one by its next refresh (#198)" do
    # The reply of a purge is the bound the guide states: the frontend that ran it clamps from then on, and
    # every other one does once its refresh reconciles the cache with the control plane.
    cluster = :"bs_purge_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)

    name = :"purge_repl_#{System.unique_integer([:positive])}"
    directory = TmpDir.path("malachi_purge")
    on_exit(fn -> File.rm_rf!(directory) end)
    {:ok, repl} = ReplicationServer.start_link(directory: directory, name: name)
    on_exit(fn -> stop_quietly(repl) end)

    refresh_ms = 200
    opts = [brokers: [{name, node()}], metadata_cluster: cluster, brokers_refresh_interval: refresh_ms]
    {:ok, writer} = BrokerServer.start_link("unused", opts)
    {:ok, other} = BrokerServer.start_link("unused", opts)
    on_exit(fn -> stop_quietly(writer) end)
    on_exit(fn -> stop_quietly(other) end)

    {:ok, root} = BrokerServer.create_topic(writer, "events", 4)
    {:ok, _} = BrokerServer.produce(writer, "events", for(i <- 0..3, do: Record.new("v#{i}", key: "k#{i}")))
    assert :ok = wait_until(fn -> Metadata.get_range(BrokerServer.metadata(other), root) != nil end, timeout: 3_000)

    assert {:ok, %{^root => {0, 2}}} =
             BrokerServer.purge(writer, "events", {:position, Malachi.Position.encode(root, {0, 2})})

    # the frontend that ran it: no wait
    assert Metadata.logical_start(Metadata.get_range(BrokerServer.metadata(writer), root)) == 2

    assert {:ok, [%{value: "v2"}, %{value: "v3"}], _cursor, [%{cause: :purged}]} =
             BrokerServer.read_consume(writer, root, :start, 10)

    # another frontend: once its refresh reconciles the cache (every `refresh_ms` here)

    assert :ok =
             wait_until(
               fn -> Metadata.logical_start(Metadata.get_range(BrokerServer.metadata(other), root)) == 2 end,
               timeout: 3_000,
               interval: 10
             )
  end

  test "a broker that loses the control plane stays ready, and keeps serving what it already knew" do
    # Readiness answers whether this node can serve, not whether the control plane is answering. A
    # refresh that fails leaves the last view in place and reads keep working from it, so reporting
    # unready would pull a working node out of rotation. Every node sees the same outage at the same
    # moment, so that answer would empty the load balancer exactly when all of its backends still work.
    cluster = :"bs_ready_#{System.unique_integer([:positive])}"
    dir = TmpDir.path("malachi_ready")
    on_exit(fn -> File.rm_rf!(dir) end)
    {:ok, repl} = ReplicationServer.start_link(directory: dir)
    on_exit(fn -> stop_quietly(repl) end)

    {:ok, server} =
      BrokerServer.start_link("unused", brokers: [repl], metadata_cluster: cluster, brokers_refresh_interval: 50)

    {:ok, root} = BrokerServer.create_topic(server, "events", 4)
    {:ok, _} = BrokerServer.produce(server, "events", [Record.new("v1", key: "k1")])
    assert BrokerServer.metadata_ready?(server)
    assert %{metadata: {:read, age}, below_replica_floor: false} = BrokerServer.standing(server)
    assert age < 5_000

    # The control plane goes away. Several refreshes fail before the assertions below.
    MetadataServer.delete(cluster)
    Process.sleep(300)

    # its view stays, and says how old it is
    %{metadata: {:read, older}} = BrokerServer.standing(server)
    Process.sleep(50)
    assert %{metadata: {:read, oldest}} = BrokerServer.standing(server)
    assert oldest >= older + 50

    assert BrokerServer.metadata_ready?(server), "a node serving from its retained view is ready"
    assert {:ok, [record]} = BrokerServer.read(server, root, 0, 100)
    assert record.value == "v1"
    assert [_] = ReadBack.values(server, "events")

    :ok = BrokerServer.stop(server)
  end

  test "a sharded broker stays ready when a vnode it had already read stops answering" do
    # The case that distinguishes this policy from the previous one. A vnode that was never reachable
    # leaves the node unready under both, because there is no view of it to serve from. One that WAS
    # read and then went silent used to report unready, and now does not: the retained view is what it
    # serves, and it is still serving.
    #
    # `bootstrap_orchestrator` is forced off so nothing recreates the vnode's cluster underneath the
    # assertion, which is what this node would otherwise do a tick later as the sole member.
    suffix = System.unique_integer([:positive])
    vnode = :"bs_gone_#{suffix}"
    on_exit(fn -> MetadataServer.delete(vnode) end)
    {:ok, _server_id} = MetadataServer.start(vnode, [node()])

    {:ok, server} =
      BrokerServer.start_link("unused",
        brokers: [start_replication()],
        metadata_vnodes: [{vnode, 0, [node()]}],
        bootstrap_orchestrator: fn -> false end,
        brokers_refresh_interval: 50
      )

    {:ok, _root} = BrokerServer.create_topic(server, "events", 4)
    Process.sleep(200)
    assert BrokerServer.metadata_ready?(server), "the vnode answered, so the node is ready"

    MetadataServer.delete(vnode)
    Process.sleep(300)

    assert BrokerServer.metadata_ready?(server), "a vnode that went silent does not unready the node"
    assert BrokerServer.active_range_ids(server, "events") != [], "and its topics are still there"

    :ok = BrokerServer.stop(server)
  end

  test "a vnode whose first placement node is gone still takes this broker's commands" do
    # The broker booted addressing each vnode through the first node of its placement: with that node
    # down, every command and read of the vnode failed from every frontend, its members serving or not.
    vnode = :"bs_first_gone_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(vnode) end)
    {:ok, _server_id} = MetadataServer.start(vnode, [node()])

    {:ok, server} =
      BrokerServer.start_link("unused",
        brokers: [start_replication()],
        metadata_vnodes: [{vnode, 0, [:"nonexistent@127.0.0.1", node()]}],
        bootstrap_orchestrator: fn -> false end,
        brokers_refresh_interval: 50
      )

    assert {:ok, _root} = BrokerServer.create_topic(server, "events", 4)
    :ok = BrokerServer.stop(server)
  end

  test "a topic whose metadata vnode never answered is refused, not reported as drained" do
    # Two vnodes: one on this node, one routed at a node that does not exist, so its ra cluster can
    # never be read. That is the shape of a broker whose control plane is partly unreachable, which is
    # also the shape of a broker that just restarted and whose vnodes have not come up yet.
    #
    # The absent node lives at a literal address, as the other tests' `nonexistent@127.0.0.1` does. It
    # was `absent@nowhere` once, and every attempt to reach it then resolved `nowhere` through the OS
    # resolver before failing: with the resolver slow, a single attempt took the whole 5s the ra query
    # allows, the broker loop sat in it, and the consume below timed out (once in 192 CI runs; every
    # time with the resolver blackholed). An address needs no resolving, so the attempt fails at once.
    suffix = System.unique_integer([:positive])
    reachable = {:"bs_reach_#{suffix}", 0, [node()]}
    ghost = {:"bs_ghost_#{suffix}", div(Integer.pow(2, 32), 2), [:"absent@127.0.0.1"]}
    on_exit(fn -> MetadataServer.delete(elem(reachable, 0)) end)

    {:ok, control} =
      BrokerServer.start_link("unused", brokers: [start_replication()], metadata_vnodes: [reachable, ghost])

    # Names divide between the two vnodes by hash. A name on the reachable vnode reads normally; a name
    # on the ghost must NOT read as an empty topic, because this broker cannot know whether it is empty.
    names = for i <- 0..19, do: "gate_t#{i}"
    results = Enum.map(names, &ReadBack.values(control, &1))

    refused = Enum.filter(results, &match?({:error, :metadata_unavailable}, &1))
    answered = Enum.filter(results, &match?([], &1))

    assert refused != [], "expected topics routed to the unreachable vnode to be refused"
    assert answered != [], "expected topics routed to the reachable vnode to still be served"

    # A purge resolved from the placeholder would find no range to move and answer that nothing was
    # purged (#198); it is refused instead, so the operator retries rather than believing it.
    [ghost_topic | _] = for {name, {:error, :metadata_unavailable}} <- Enum.zip(names, results), do: name
    assert BrokerServer.purge(control, ghost_topic, {:before, 0}) == {:error, :metadata_unavailable}

    # A record search's view is refused the same way, rather than showing a topic it cannot see as empty.
    assert BrokerServer.scan_view(control, ghost_topic) == {:error, :metadata_unavailable}

    # And the node says it is not ready, so an orchestrator stops routing to it rather than letting it
    # answer half its keyspace with a successful lie.
    refute BrokerServer.metadata_ready?(control)
    assert %{metadata: :unread} = BrokerServer.standing(control)

    :ok = BrokerServer.stop(control)
  end

  # --- #178: the reconcile must not stall the clients of the vnodes that do answer ---

  test "a sealed read whose head is suspended is answered by a replica behind it within the one-second bound" do
    cluster = :"bs_read_bound_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)

    replicas =
      for i <- 1..3 do
        name = :"bound_repl_#{System.unique_integer([:positive])}"
        directory = TmpDir.path("malachi_bound_#{i}_#{System.unique_integer([:positive])}")
        on_exit(fn -> File.rm_rf!(directory) end)
        {:ok, pid} = ReplicationServer.start_link(directory: directory, name: name)
        on_exit(fn -> stop_quietly(pid) end)
        {name, node()}
      end

    {:ok, broker} =
      BrokerServer.start_link("unused",
        brokers: replicas,
        replication_factor: 3,
        metadata_cluster: cluster,
        group_commit: false,
        brokers_refresh_interval: 60_000
      )

    on_exit(fn -> stop_quietly(broker) end)

    {:ok, root} = BrokerServer.create_topic(broker, "events", 4)
    assert {:ok, _} = BrokerServer.produce(broker, "events", [Record.new("v", key: "k")])

    [segment] = Metadata.segments_of_range(BrokerServer.metadata(broker), root)
    assert length(segment.replica_set) == 3
    [{head_name, _node} = head | _rest] = segment.replica_set

    # Seal every copy at its one record, then record the seal in the control plane, as healing does.
    assert {:ok, 1, bytes} = ReplicationServer.seal(head, segment.id, segment.start_offset)

    for replica <- tl(segment.replica_set) do
      assert {:ok, 1, _bytes} = ReplicationServer.seal(replica, segment.id, segment.start_offset)
    end

    assert :ok = BrokerServer.apply_heal(broker, [Metadata.seal_command(segment, 1, bytes, 0)])

    # The head is alive in the metadata but answers no read: only the one-second bound can end its call.
    :ok = :sys.suspend(head_name)
    on_exit(fn -> resume_if_alive(head_name) end)

    {micros, answer} = :timer.tc(fn -> BrokerServer.read(broker, root, 0, 100) end)
    :ok = :sys.resume(head_name)

    assert {:ok, [_record]} = answer
    # The head's call waits out its one-second bound before the fallback asks the next replica, so the read takes
    # about a second: not less than the bound, and under the five-second default a looser bound would show.
    assert micros >= 1_000_000 and micros < 3_000_000
  end

  defp resume_if_alive(name) do
    :sys.resume(name)
  catch
    :exit, _reason -> :ok
  end

  # A live vnode and a silent one at opposite ends of the ring, with the bootstrap step off so nothing
  # tries to form the silent one's cluster underneath the assertions. Names split between the two by
  # hash, exactly as in the "never answered" test above.
  defp live_and_silent_vnodes(read_timeout, opts \\ []) do
    suffix = System.unique_integer([:positive])
    live = :"bs_live_#{suffix}"
    silent = :"bs_mute_#{suffix}"

    {:ok, _server_id} = MetadataServer.start(live, [node()])
    on_exit(fn -> MetadataServer.delete(live) end)

    # A vnode whose name is not registered at all fails its read at once (noproc), so a test that wants
    # a cheap boot and an expensive tick registers the silent member only after the broker is up.
    {silent_at_boot?, opts} = Keyword.pop(opts, :silent_at_boot, true)
    if silent_at_boot?, do: start_silent(silent)

    vnodes = [{live, 0, [node()]}, {silent, div(Integer.pow(2, 32), 2), [node()]}]

    broker_opts =
      Keyword.merge(
        [
          brokers: [start_replication()],
          metadata_vnodes: vnodes,
          bootstrap_orchestrator: fn -> false end,
          reconcile_read_timeout: read_timeout
        ],
        opts
      )

    {live, silent, broker_opts}
  end

  # `start_link/2` returns once `init/1` has, while the boot `handle_continue` still has a reconcile to
  # run on the loop. Any call queues behind it, so this is how a test knows boot is over before it makes
  # the control plane slow: otherwise the boot pass itself pays the new cost and eats the assertion's
  # window, which passed in isolation and failed behind fifteen other tests.
  defp await_boot(server), do: BrokerServer.metadata(server)

  # A ring as gossip would deliver it after a change: version 1, each vnode at `token` and placed on
  # this node alone.
  # A topic name that routes to `vnode` on this broker's ring. Names split between the vnodes by hash,
  # and a name on the SILENT vnode would block the write itself, which is a different problem.
  defp topic_on(control, vnode, prefix) do
    ring = :sys.get_state(control).broker.dsrsm.ring

    Enum.find(
      Stream.map(0..80, &"#{prefix}_#{&1}"),
      fn name -> match?({:ok, ^vnode}, DSRSM.vnode_for(%DSRSM{ring: ring, vnodes: %{}}, name)) end
    )
  end

  # The ref of the reconcile task currently in flight, once there is one. Driving these tests off the
  # task's own identity rather than off a sleep is what makes them deterministic: the window under test
  # is exactly "between this task starting and its result landing".
  defp task_ref!(control) do
    wait_until!(fn -> :sys.get_state(control).reconcile_task != nil end)
    :sys.get_state(control).reconcile_task.ref
  end

  # Returns once the task identified by `ref` is no longer the one in flight, which is when its result
  # has been applied (or it was given up on).
  defp await_task_result!(control, ref) do
    wait_until!(
      fn ->
        case :sys.get_state(control).reconcile_task do
          nil -> true
          %{ref: ^ref} -> false
          _other -> true
        end
      end,
      timeout: 15_000
    )
  end

  defp start_silent(name) do
    {:ok, _pid} = SilentRaMember.start_link(name)
    on_exit(fn -> SilentRaMember.stop(name) end)
    :ok
  end

  # Forwards every `[:malachi, :cluster, :reconcile_degraded]` reason to the test as `{:degraded, r}`.
  defp watch_degraded do
    handler_id = {__MODULE__, make_ref()}
    test_pid = self()

    :ok =
      :telemetry.attach(
        handler_id,
        [:malachi, :cluster, :reconcile_degraded],
        fn _event, _measurements, %{reason: reason}, _config -> send(test_pid, {:degraded, reason}) end,
        nil
      )

    on_exit(fn -> :telemetry.detach(handler_id) end)
    :ok
  end

  test "a vnode that answers nothing does not stall the clients of the vnode that does" do
    # The defect. The reconcile used to make its control plane reads INSIDE this server's loop, so
    # while one vnode swallowed a query every client call on the node queued behind it: up to ra's 5s
    # per silent vnode, every tick. The node held a view it could serve from and did not answer.
    #
    # The tick is 50ms here, so on the old code the loop was blocked essentially continuously: each
    # pass rescheduled before it blocked, so the next `:reconcile` was already in the mailbox when the
    # previous one gave up. A consume issued at any moment waited seconds.
    {_live, _silent, opts} = live_and_silent_vnodes(1_000, brokers_refresh_interval: 50)
    {:ok, control} = BrokerServer.start_link("unused", opts)
    on_exit(fn -> stop_quietly(control) end)

    # Let a few ticks go by, so the assertion lands while a reconcile is in flight rather than before
    # the first one started.
    Process.sleep(200)

    task = Task.async(fn -> for i <- 0..19, do: ReadBack.values(control, "stall_t#{i}") end)
    results = Task.await(task, 1_000)

    # Half the names route to the silent vnode and must still be refused rather than reported drained:
    # moving the reconcile off the loop changes WHEN the node answers, never WHAT it answers.
    assert Enum.any?(results, &match?({:error, :metadata_unavailable}, &1)),
           "topics on the silent vnode must still be refused"

    assert Enum.any?(results, &match?([], &1)),
           "topics on the live vnode must still be served"
  end

  test "a topic's policy binding is not read from a vnode this node has not heard from" do
    # Before the vnode answers, the cache holds an empty placeholder for it, which would report a topic
    # that exists as missing (#194 read-back).
    {_live, _silent, opts} = live_and_silent_vnodes(200)
    {:ok, control} = BrokerServer.start_link("unused", opts)
    on_exit(fn -> stop_quietly(control) end)

    results = for i <- 0..19, do: BrokerServer.topic_policy_name(control, "bind_t#{i}")

    assert Enum.any?(results, &(&1 == {:error, :metadata_unavailable})), "topics on the silent vnode are refused"
    assert Enum.any?(results, &(&1 == {:error, :no_such_topic})), "topics on the live vnode are answered"

    # nor are the groups a policy lists: every one would look like a typo
    unknown = for i <- 0..19, do: BrokerServer.unknown_groups(control, "bind_t#{i}", ["g"])

    assert Enum.zip_with(results, unknown, &{&1, &2}) |> Enum.uniq() |> Enum.sort() ==
             [
               {{:error, :metadata_unavailable}, {:error, :metadata_unavailable}},
               {{:error, :no_such_topic}, {:ok, ["g"]}}
             ]
  end

  defp slowed(read, delay_ms) do
    fn ->
      result = read.()
      Process.sleep(delay_ms)
      result
    end
  end

  test "a backlog view is as old as the last read of its vnode that answered" do
    vnode = :"bs_view_age_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(vnode) end)

    {:ok, broker} =
      BrokerServer.start_link("unused",
        brokers: [start_replication()],
        metadata_vnodes: [{vnode, 0, [node()]}],
        bootstrap_orchestrator: fn -> false end,
        brokers_refresh_interval: 3_600_000,
        reconcile_read_timeout: 5_000
      )

    on_exit(fn -> stop_quietly(broker) end)

    age = fn ->
      [%{topic: "events", age_ms: age}] = BrokerServer.backlog_views(broker, %{"p" => ["g"]})
      age
    end

    # the boot could not read the vnode, so nobody knows how old what this broker holds is
    assert BrokerServer.backlog_views(broker, %{"p" => ["g"]}) == []

    {:ok, _server_id} = MetadataServer.start(vnode, [node()])
    {:ok, _root} = BrokerServer.create_topic(broker, "events", 4)
    :ok = BrokerServer.bind_topic_policy(broker, "events", "p")
    assert BrokerServer.backlog_views(broker, %{"p" => ["g"]}) == []

    :ok = BrokerServer.reconcile_now(broker)
    Process.sleep(300)
    assert age.() >= 300
    started = System.monotonic_time(:millisecond)
    :ok = BrokerServer.reconcile_now(broker)
    assert age.() <= System.monotonic_time(:millisecond) - started

    # a read that takes long leaves a view as old as its start, not as its answer
    slow_refresh = fn state -> update_in(state.metadata_refresh, &slowed(&1, 300)) end
    quick = :sys.get_state(broker).metadata_refresh
    :sys.replace_state(broker, slow_refresh)
    :ok = BrokerServer.reconcile_now(broker)
    assert age.() >= 300
    :sys.replace_state(broker, &%{&1 | metadata_refresh: quick})

    # the view stays after the vnode goes silent, and a refresh that cannot read it does not make it young
    MetadataServer.delete(vnode)
    Process.sleep(300)
    :ok = BrokerServer.reconcile_now(broker)
    assert age.() >= 300
  end

  test "boot does not wait out the control plane either" do
    # `init/1` snapshots the vnodes and `handle_continue` reconciles once more before the first client
    # call is served, both on this loop. Read sequentially at ra's default that was 5s per silent vnode
    # in each of them; bounded and concurrent it is one short read. Readiness still has to be answerable
    # by the time the first call is: that is what the continue is for, and why it stays on the loop.
    {_live, _silent, opts} = live_and_silent_vnodes(500)

    {elapsed_us, control} =
      :timer.tc(fn ->
        {:ok, control} = BrokerServer.start_link("unused", opts)
        # Queued behind the boot `handle_continue`, so this answers only once that reconcile landed.
        _ = BrokerServer.metadata(control)
        control
      end)

    on_exit(fn -> stop_quietly(control) end)

    assert elapsed_us < 4_000_000,
           "boot took #{div(elapsed_us, 1000)}ms; the two boot reads are waiting out the control plane"

    # And the live vnode was read, so its topics are servable at once rather than after the first tick.
    served = for i <- 0..19, do: ReadBack.values(control, "boot_t#{i}")
    assert Enum.any?(served, &match?([], &1))
  end

  test "a reconcile that overruns its deadline is killed, counted and logged" do
    # The reads are bounded, but bootstrapping a vnode reaches `:ra.start_cluster`, whose `rpc:call/4`
    # has no timeout at all. Without this deadline a task wedged there would hold the one-at-a-time slot
    # for good and no reconcile would ever run again, with nothing in the log to say so. A read timeout
    # far longer than the deadline puts the task in exactly that position: still running when it fires.
    {_live, silent, opts} =
      live_and_silent_vnodes(3_000,
        silent_at_boot: false,
        brokers_refresh_interval: 50,
        reconcile_deadline_ms: 50
      )

    watch_degraded()

    log =
      capture_log(fn ->
        {:ok, control} = BrokerServer.start_link("unused", opts)
        on_exit(fn -> stop_quietly(control) end)
        _ = await_boot(control)
        start_silent(silent)

        assert_receive {:degraded, :timeout}, 10_000

        # The kill freed the slot rather than taking the broker with it, so ticking carries on: a
        # second overrun proves a later tick started a task of its own.
        assert_receive {:degraded, :timeout}, 10_000
        assert Process.alive?(control)

        # And the node is still serving from the view it holds, which is the whole point of the design
        # this deadline protects.
        assert BrokerServer.metadata_ready?(control) in [true, false]
      end)

    assert log =~ "control plane reconcile overran"
  end

  test "a reply from the task a deadline gave up on is dropped without being counted as unknown" do
    # The deadline kills the task, but its answer may already be in the mailbox. A reply with no clause
    # is a counted drop (`Malachi.UnexpectedMessage`), which the suite guard turns into a failed run, so
    # the one slot that remembers the abandoned ref is what keeps a normal race from reading as a bug.
    {_live, silent, opts} =
      live_and_silent_vnodes(3_000,
        silent_at_boot: false,
        brokers_refresh_interval: 50,
        reconcile_deadline_ms: 50
      )

    watch_degraded()

    capture_log(fn ->
      {:ok, control} = BrokerServer.start_link("unused", opts)
      on_exit(fn -> stop_quietly(control) end)
      _ = await_boot(control)
      start_silent(silent)

      assert_receive {:degraded, :timeout}, 10_000

      # Let the member answer from here on, so no further deadline fires and the remembered ref stays
      # the one whose task was just killed.
      :ok = SilentRaMember.release(silent)
      abandoned = :sys.get_state(control).abandoned_ref
      assert is_reference(abandoned)

      {drops, _log} =
        UnknownMessages.drops(control, fn -> send(control, {abandoned, {:reconciled, 0, nil}}) end)

      assert drops == []
      assert :sys.get_state(control).abandoned_ref == nil
    end)
  end

  test "a write made while the reconcile task was reading survives its result" do
    # The task reads the control plane, and the read it brings back was taken BEFORE anything the loop
    # handled meanwhile. Installing it REPLACES a reachable vnode's metadata, so without replaying what
    # was applied in between, a topic created during the window is undone: produce is then refused as
    # :no_such_topic and consume answers a successful empty page, which is the one answer a client
    # cannot tell from the truth.
    {live, silent, opts} = live_and_silent_vnodes(2_000, silent_at_boot: false, brokers_refresh_interval: 50)

    {:ok, control} = BrokerServer.start_link("unused", opts)
    on_exit(fn -> stop_quietly(control) end)
    _ = await_boot(control)

    topic = topic_on(control, live, "survive_#{System.unique_integer([:positive])}")
    start_silent(silent)

    # Inside the window by construction: the write happens while THIS task is reading, and the
    # assertions run once THIS task's result has been applied.
    ref = task_ref!(control)
    {:ok, _root} = BrokerServer.create_topic(control, topic, 4)
    assert BrokerServer.active_range_ids(control, topic) != [], "the topic must exist the moment it is created"

    await_task_result!(control, ref)

    assert BrokerServer.active_range_ids(control, topic) != [],
           "the reconcile result discarded a topic created while it was reading"

    assert {:ok, _placements} = BrokerServer.produce(control, topic, [Record.new("v", key: "k")])
  end

  test "a synchronous pass makes a task already in flight stale, so it cannot install its older read" do
    # The journal repairs a result whose read came before a local write, but only while it still holds
    # that write. A synchronous pass DRAINS it, so a task that started earlier would land afterwards
    # with an older read and nothing left to put the difference back, and the write would disappear.
    # The generation is what makes that task stale: this pass read later, so its read is the one to keep.
    {live, silent, opts} = live_and_silent_vnodes(2_000, silent_at_boot: false, brokers_refresh_interval: 50)

    {:ok, control} = BrokerServer.start_link("unused", opts)
    on_exit(fn -> stop_quietly(control) end)
    _ = await_boot(control)

    topic = topic_on(control, live, "afterpass_#{System.unique_integer([:positive])}")
    start_silent(silent)

    # Task T is reading. The write and the synchronous pass both happen while it is, and the pass takes
    # a read timeout of its own, so T's result is certainly queued behind it.
    ref = task_ref!(control)
    {:ok, _root} = BrokerServer.create_topic(control, topic, 4)
    :ok = BrokerServer.reconcile_now(control)
    await_task_result!(control, ref)

    # Asserted only once T is done, and deliberately not in between: T's result can be handled on either
    # side of the call, and the write has to survive both orders. Handled first, the journal still holds
    # the write and the replay restores it; handled after, T is stale and dropped. Without the bump the
    # second order loses it, which is what this fails on.
    assert BrokerServer.active_range_ids(control, topic) != [],
           "a task that read before the synchronous pass installed its older view over it"

    assert {:ok, _placements} = BrokerServer.produce(control, topic, [Record.new("v", key: "k")])
  end

  test "a committed group position is not rolled back by the reconcile result" do
    # The same replacement, on the metadata a consumer group depends on. The checkpoint a member starts
    # from (`fetch_range` from `{:committed, group}`) is read from the cache, and a position that goes
    # backwards is redelivery: at ten million messages a day a window as long as one read is thousands of
    # messages consumed twice, and a position that comes back empty is the whole range consumed again.
    {live, silent, opts} = live_and_silent_vnodes(2_000, silent_at_boot: false, brokers_refresh_interval: 50)

    {:ok, control} = BrokerServer.start_link("unused", opts)
    on_exit(fn -> stop_quietly(control) end)
    _ = await_boot(control)

    topic = topic_on(control, live, "commits_#{System.unique_integer([:positive])}")
    {:ok, root} = BrokerServer.create_topic(control, topic, 4)
    group = "billing"

    :ok = BrokerServer.commit_offset(control, group, topic, %{root => {0, 100}}, 1)
    start_silent(silent)

    # Commit inside the window of one identified task, then read the position back once that task's
    # result has landed. Without the replay this reads 100, the position the task saw before the commit.
    ref = task_ref!(control)
    :ok = BrokerServer.commit_offset(control, group, topic, %{root => {0, 900}}, 1)
    assert committed_start(control, group, root) == {0, 900}

    await_task_result!(control, ref)

    assert committed_start(control, group, root) == {0, 900},
           "the reconcile result rolled a committed group position backwards"
  end

  test "the bootstrap pass checks the vnodes concurrently, so silent ones do not add up" do
    # The orchestrator asks every vnode whether its cluster is formed before the metadata is read at
    # all, and this pass runs ON THIS LOOP at boot and in `reconcile_now/2`. Asked in sequence, three
    # silent vnodes cost three read timeouts before anything else happens; asked together, one.
    suffix = System.unique_integer([:positive])
    silent = for i <- 0..2, do: :"bs_boot_#{i}_#{suffix}"

    vnodes =
      silent
      |> Enum.with_index()
      |> Enum.map(fn {name, i} -> {name, i * div(Integer.pow(2, 32), 3), [node()]} end)

    # The orchestrator is held off until the silent members hold the names: left on, boot would form
    # real clusters under them, which is a different (and fast) pass from the one being measured.
    gate = :counters.new(1, [])

    {:ok, control} =
      BrokerServer.start_link("unused",
        brokers: [start_replication()],
        metadata_vnodes: vnodes,
        bootstrap_orchestrator: fn -> :counters.get(gate, 1) == 1 end,
        reconcile_read_timeout: 1_000,
        brokers_refresh_interval: 60_000
      )

    on_exit(fn -> stop_quietly(control) end)
    _ = await_boot(control)
    Enum.each(silent, &start_silent/1)

    # From here the pass runs as it does on the node that holds the role, which is exactly the node the
    # sequential version made slowest.
    :counters.put(gate, 1, 1)

    # A pass driven by hand, so what is measured is one pass and not a tick landing mid-measurement.
    {elapsed_us, :ok} = :timer.tc(fn -> BrokerServer.reconcile_now(control) end)

    assert elapsed_us < 2_500_000,
           "one pass over three silent vnodes took #{div(elapsed_us, 1000)}ms; the readiness checks are in sequence"
  end

  test "a vnode adopted after boot is bootstrapped by the orchestrator" do
    # ISSUE #242. The bootstrap pass used to walk the vnode list the broker booted with, and a ring change
    # adopted from gossip only replaced the routing view. So a vnode created by a split was routed to and
    # never bootstrapped here, until this node restarted.
    suffix = System.unique_integer([:positive])
    booted = :"bs_adopt_boot_#{suffix}"
    adopted = :"bs_adopt_new_#{suffix}"
    on_exit(fn -> Enum.each([booted, adopted], &MetadataServer.delete/1) end)

    {:ok, control} =
      BrokerServer.start_link("unused",
        brokers: [start_replication()],
        metadata_vnodes: [{booted, 0, [node()]}],
        brokers_refresh_interval: 60_000
      )

    on_exit(fn -> stop_quietly(control) end)
    _ = await_boot(control)
    refute MetadataServer.ready?({adopted, node()}, 200)

    GenServer.cast(
      control,
      {:adopt_topology, topology([{booted, 0}, {adopted, div(Integer.pow(2, 32), 2)}], version: 1)}
    )

    :ok = BrokerServer.reconcile_now(control)

    assert MetadataServer.ready?({adopted, node()}),
           "the adopted vnode was never bootstrapped: the pass still walks the boot list"

    # And the vnode this node now routes to takes a write, which is what routing to it without a cluster
    # behind it could not do.
    name = topic_on(control, adopted, "adopted")
    assert {:ok, _root} = BrokerServer.create_topic(control, name, 4)
    assert {:ok, %{name: ^name}} = MetadataServer.query({adopted, node()}, &Metadata.get_topic(&1, name))
  end

  test "a vnode that left the ring is no longer bootstrapped" do
    # The reverse of #242: the boot list kept a vnode the adopted ring no longer has, and the readiness
    # check asked the adopted routing view for it, which raised a KeyError and took the broker down with
    # it (this pass runs on the loop in `reconcile_now/2`). With the list following the ring, the pass
    # completes and leaves that vnode alone. The orchestrator is held off until the ring without it is
    # adopted, because left on, boot itself would form both.
    suffix = System.unique_integer([:positive])
    kept = :"bs_left_kept_#{suffix}"
    left = :"bs_left_gone_#{suffix}"
    on_exit(fn -> Enum.each([kept, left], &MetadataServer.delete/1) end)
    half = div(Integer.pow(2, 32), 2)
    gate = :counters.new(1, [])

    {:ok, control} =
      BrokerServer.start_link("unused",
        brokers: [start_replication()],
        metadata_vnodes: [{kept, 0, [node()]}, {left, half, [node()]}],
        bootstrap_orchestrator: fn -> :counters.get(gate, 1) == 1 end,
        reconcile_read_timeout: 200,
        brokers_refresh_interval: 60_000
      )

    on_exit(fn -> stop_quietly(control) end)
    _ = await_boot(control)

    GenServer.cast(control, {:adopt_topology, topology([{kept, 0}], version: 1)})
    :counters.put(gate, 1, 1)
    :ok = BrokerServer.reconcile_now(control)

    assert MetadataServer.ready?({kept, node()})

    refute MetadataServer.ready?({left, node()}, 500),
           "a vnode the adopted ring no longer has was still bootstrapped"
  end

  test "a reconcile that crashes is logged and counted, and does not take the broker with it" do
    # `bootstrap_orchestrator` is an injected seam (in production the membership leader, which is a call
    # into another process). It runs inside the reconcile now, so what it raises lands in a task rather
    # than on this loop: the broker survives, the tick keeps its rhythm, and an operator gets a line.
    suffix = System.unique_integer([:positive])
    live = :"bs_boom_#{suffix}"
    {:ok, _server_id} = MetadataServer.start(live, [node()])
    on_exit(fn -> MetadataServer.delete(live) end)

    # It raises from the first TICK on, not at boot: the boot pass runs on this loop, so a raise there
    # fails `init/1` and the supervisor restarts the broker, which is the right answer for a node that
    # cannot complete its very first reconcile and is not what this test is about.
    calls = :counters.new(1, [])

    orchestrator = fn ->
      :counters.add(calls, 1, 1)
      if :counters.get(calls, 1) > 1, do: raise("membership is not answering"), else: true
    end

    watch_degraded()

    log =
      capture_log(fn ->
        {:ok, control} =
          BrokerServer.start_link("unused",
            brokers: [start_replication()],
            metadata_vnodes: [{live, 0, [node()]}],
            bootstrap_orchestrator: orchestrator,
            brokers_refresh_interval: 50
          )

        on_exit(fn -> stop_quietly(control) end)

        assert_receive {:degraded, :down}, 10_000
        assert Process.alive?(control)

        # And it is still serving: this is the node keeping its retained view while the control plane
        # work fails beside it, which is the whole point of taking that work off this loop.
        assert [] = ReadBack.values(control, "crash_t")
      end)

    assert log =~ "control plane reconcile crashed"
  end

  test "a reconcile tick reaching a broker with in-memory metadata does nothing" do
    # The tick timer is only ever armed on the replicated path, so this shape does not arise on its own.
    # It arrives from outside: `:reconcile` used to be the documented way for a test to drive a pass, and
    # a stray one must be a no-op rather than start a task with nothing to read.
    directory = TmpDir.path("malachi_bs_tick")
    on_exit(fn -> File.rm_rf!(directory) end)

    {:ok, control} = BrokerServer.start_link(directory)
    on_exit(fn -> stop_quietly(control) end)

    send(control, :reconcile)

    assert :sys.get_state(control).reconcile_task == nil
    assert BrokerServer.metadata_ready?(control)
  end

  test "a tick that finds the previous reconcile still running counts itself instead of piling on" do
    # One reconcile at a time. Against a control plane slow enough that a pass outlives the tick, the
    # passes would otherwise stack up, each with its own vnode bootstrap. The skipped tick is counted
    # because what it costs is a view that keeps ageing, which nothing else reports.
    {_live, silent, opts} = live_and_silent_vnodes(3_000, silent_at_boot: false, brokers_refresh_interval: 20)

    watch_degraded()

    {:ok, control} = BrokerServer.start_link("unused", opts)
    on_exit(fn -> stop_quietly(control) end)
    _ = await_boot(control)
    start_silent(silent)

    assert_receive {:degraded, :skipped}, 10_000
  end

  test "a deadline for a task that already finished is ignored, not counted as an unknown message" do
    # The deadline timer is cancelled when the task answers, but cancelling loses a race with a timer
    # that already fired. The clause that swallows it must exist, or the message reaches the catch-all
    # and is counted as a drop, which the suite guard turns into a failed run.
    cluster = :"bs_deadline_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)

    {:ok, control} = BrokerServer.start_link("unused", brokers: [start_replication()], metadata_cluster: cluster)
    on_exit(fn -> stop_quietly(control) end)

    {drops, _log} = UnknownMessages.drops(control, fn -> send(control, {:reconcile_deadline, make_ref()}) end)

    assert drops == []
    assert BrokerServer.metadata_ready?(control)
  end

  test "reconcile_now is a no-op on a broker with in-memory metadata" do
    # No control plane to read, so the barrier the tests use has nothing to wait for and must not
    # depend on one existing.
    directory = TmpDir.path("malachi_bs_inmem")
    on_exit(fn -> File.rm_rf!(directory) end)

    {:ok, control} = BrokerServer.start_link(directory)
    on_exit(fn -> stop_quietly(control) end)

    assert BrokerServer.reconcile_now(control) == :ok
    assert BrokerServer.metadata_ready?(control)
  end

  test "a rejected control-plane command surfaces the Raft machine error" do
    cluster = :"bs_meta_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)

    {:ok, control} =
      BrokerServer.start_link("unused", brokers: [start_replication()], metadata_cluster: cluster)

    {:ok, _root} = BrokerServer.create_topic(control, "events", 4)
    assert {:error, :already_exists} = BrokerServer.create_topic(control, "events", 4)

    :ok = BrokerServer.stop(control)
  end

  test "shards the control plane across vnodes: each topic's metadata lives in its own ra cluster" do
    # two vnodes at opposite ends of the ring, each its own ra cluster over the local node (this node
    # is the sole node, so it is the bootstrap orchestrator by default)
    vnodes =
      for i <- 0..1, do: {:"bs_vn_#{i}_#{System.unique_integer([:positive])}", i * div(Integer.pow(2, 32), 2), [node()]}

    on_exit(fn -> Enum.each(vnodes, fn {name, _token, _nodes} -> MetadataServer.delete(name) end) end)

    {:ok, control} =
      BrokerServer.start_link("unused", brokers: [start_replication()], metadata_vnodes: vnodes)

    names = for i <- 0..9, do: "t#{i}"
    for name <- names, do: assert({:ok, _root} = BrokerServer.create_topic(control, name, 4))

    # each topic is retrievable through the broker's cache, and its metadata was committed to exactly
    # the ra cluster its name routes to (queried directly), and to no other vnode
    home = fn name ->
      Enum.filter(vnodes, fn {vnode, _token, _nodes} ->
        match?(%{name: ^name}, elem(MetadataServer.query({vnode, node()}, &Metadata.get_topic(&1, name)), 1))
      end)
    end

    homes =
      Map.new(names, fn name ->
        assert BrokerServer.active_range_ids(control, name) == [{name, 0}]
        assert [{owner, _token, _nodes}] = home.(name), "topic #{name} must live in exactly one vnode's cluster"
        {name, owner}
      end)

    assert homes |> Map.values() |> Enum.uniq() |> length() == 2, "expected topics to shard across both vnodes"

    :ok = BrokerServer.stop(control)
  end

  test "the membership leader bootstraps the vnodes via the reconcile loop" do
    # membership where this node is the sole (thus lowest) live member → it is the bootstrap leader
    {:ok, membership} = AliveMembersStub.start_link([{Malachi.LogMembership, node()}])
    vnode = :"bs_ml_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(vnode) end)

    {:ok, control} =
      BrokerServer.start_link("unused",
        brokers: [start_replication()],
        metadata_vnodes: [{vnode, 0, [node()]}],
        bootstrap_orchestrator: Malachi.Application.membership_leader(membership)
      )

    # nothing is started at boot (build_replicated only routes); the reconcile loop on the leader
    # bootstraps the vnode's cluster, so a create_topic through the broker then commits
    assert {:ok, _root} = BrokerServer.create_topic(control, "events", 4)
    assert %{name: "events"} = Metadata.get_topic(BrokerServer.metadata(control), "events")
    assert MetadataServer.ready?({vnode, node()})

    :ok = BrokerServer.stop(control)
  end

  test "produces across a 3-broker replica set and reads the records back (replicated data plane)" do
    cluster = :"bs_meta_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)

    # The data-plane wiring D2 sets up: several ReplicationServers as the broker set + a replication
    # factor, with ra as the control plane. This is the shape Malachi.Application builds when clustered.
    brokers = for _ <- 1..3, do: start_replication()

    {:ok, control} =
      BrokerServer.start_link("unused", brokers: brokers, replication_factor: 3, metadata_cluster: cluster)

    {:ok, _root} = BrokerServer.create_topic(control, "events", 4)

    records = for index <- 0..4, do: Record.new("v#{index}", key: "k#{index}")
    {:ok, _placements} = BrokerServer.produce(control, "events", records)

    # a segment landed on a 3-broker replica set (placement across the whole broker set)
    [range_id] = BrokerServer.active_range_ids(control, "events")
    [segment] = Metadata.segments_of_range(BrokerServer.metadata(control), range_id)
    assert length(segment.replica_set) == 3

    # committed (quorum-durable) records read back through the broker's primary
    assert control |> ReadBack.values("events") |> Enum.sort() == Enum.map(records, & &1.value) |> Enum.sort()

    :ok = BrokerServer.stop(control)
  end

  test "a split fences the parent even when the splitting frontend never wrote to it" do
    # ISSUE #41. A frontend produces straight into its cached active segment, and the fence a split
    # performs used to be read out of that same cache (`Broker.active_roll/2`). So a split run on a node
    # that had never produced to the parent fenced NOTHING and reported success, while the node holding
    # the segment kept appending to the now-sealed parent.
    #
    # That inverts per-key order, because a child reads its ancestors FIRST (`history_sources/2`): a
    # record written to the parent AFTER the split is served BEFORE a record the child already holds.
    # And it is not the one-refresh-interval window the issue estimated. The split seals the RANGE and
    # not its segments, and nothing else ever closes an active segment on a sealed range: failover only
    # seals segments whose primary is DEAD, retention and healing only touch sealed ones, and
    # `drop_stale_active_segments/1` matches on the SEGMENT's state. So the parent stays writable, and
    # the inversion grows for as long as that frontend keeps producing.
    cluster = :"bs_fence41_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)

    # A REGISTERED replication server, so both frontends address the same primary by `{name, node()}`
    # and place segments on a ref that compares equal on both sides.
    name = :"fence41_repl_#{System.unique_integer([:positive])}"
    directory = TmpDir.path("malachi_fence41")
    on_exit(fn -> File.rm_rf!(directory) end)
    {:ok, repl} = ReplicationServer.start_link(directory: directory, name: name)
    on_exit(fn -> stop_quietly(repl) end)

    # One shared primary and one shared control plane, two frontends. The refresh interval is long
    # enough that nothing reconciles on its own, so every convergence below is driven explicitly and the
    # window the bug lives in is deterministic rather than timed.
    opts = [
      brokers: [{name, node()}],
      metadata_cluster: cluster,
      group_commit: false,
      brokers_refresh_interval: 60_000
    ]

    {:ok, writer} = BrokerServer.start_link("unused", opts)
    on_exit(fn -> stop_quietly(writer) end)
    {:ok, splitter} = BrokerServer.start_link("unused", opts)
    on_exit(fn -> stop_quietly(splitter) end)

    {:ok, root} = BrokerServer.create_topic(writer, "events", 4)

    # ONE key throughout, so per-key order is exactly what the child's history has to preserve.
    key = "k"
    assert {:ok, _} = BrokerServer.produce(writer, "events", [Record.new("early", key: key)])

    # The asymmetry that IS issue #41: the splitter can see the parent's write head in the CONTROL
    # PLANE, and holds nothing for it in its own cache, having never produced.
    reconcile!(splitter)
    [parent_segment] = Metadata.segments_of_range(BrokerServer.metadata(splitter), root)
    assert parent_segment.state == :active

    assert :sys.get_state(splitter).broker.segments == %{},
           "the splitting frontend must not hold the parent's segment: that is the whole scenario"

    assert {:ok, left, right} = BrokerServer.split_range(splitter, root)

    # A write to the CHILD, through the frontend that performed the split.
    assert {:ok, placements} = BrokerServer.produce(splitter, "events", [Record.new("mid", key: key)])
    [child] = Map.keys(placements)
    assert child in [left, right]

    # And the write that used to invert the order. The writer has not reconciled, so it still routes
    # this key at its cached PARENT segment.
    late = BrokerServer.produce(writer, "events", [Record.new("late", key: key)])

    assert {:error, {:sealed, 1}} = late,
           "the parent's primary must refuse the write and seat the frontend at the fenced edge"

    reconcile!(splitter)
    values = splitter |> drain_history(child) |> Enum.map(& &1.value)

    assert values == ["early", "mid"],
           "per-key order inverted: a record produced to the sealed parent after the split reads " <>
             "ahead of the child's own records (issue #41); got #{inspect(values)}"

    # The STORE is fenced, not merely this frontend's bookkeeping: a direct append is refused too, so a
    # node that never learns about the split still cannot get a record into the parent.
    assert {:error, {:sealed, 1}} =
             ReplicationServer.append(
               {name, node()},
               parent_segment.id,
               parent_segment.replica_set,
               parent_segment.start_offset,
               [Record.new("direct", key: key)]
             )

    # And the refusal converges rather than wedging: once the writer sees the split it routes to the
    # child, and the retried record lands AFTER "mid", which is the order the client wrote them in.
    reconcile!(writer)
    assert {:ok, _} = BrokerServer.produce(writer, "events", [Record.new("late", key: key)])
    reconcile!(splitter)

    assert splitter |> drain_history(child) |> Enum.map(& &1.value) == ["early", "mid", "late"]

    :ok = BrokerServer.stop(writer)
    :ok = BrokerServer.stop(splitter)
  end

  test "a fence whose control-plane seal never landed stops wedging the range (issue #121)" do
    # THE REPRODUCTION. `BrokerServer.fence_and_seal/2` closes the segment on the primary and only then
    # records the seal. On a generic error from that second step (an `ra` timeout is the ordinary way to
    # get one) `Broker.record_seal/5` returns the broker UNCHANGED: no new metadata, and no roll owed,
    # so nothing retries. The store is closed, the control plane still calls the segment active, and the
    # produce path loops forever between adopting that segment and being refused by its store.
    #
    # Nothing else rescued it. `Failover` requires the primary to be DEAD and here it is alive and
    # answering; healing and retention only touch sealed segments; `drop_stale_active_segments/1` keys
    # off the segment being sealed in the metadata, which is exactly what did not happen.
    cluster = :"bs_orphan121_#{System.unique_integer([:positive])}"
    on_exit(fn -> MetadataServer.delete(cluster) end)

    name = :"orphan121_repl_#{System.unique_integer([:positive])}"
    directory = TmpDir.path("malachi_orphan121")
    on_exit(fn -> File.rm_rf!(directory) end)
    {:ok, repl} = ReplicationServer.start_link(directory: directory, name: name)
    on_exit(fn -> stop_quietly(repl) end)
    primary = {name, node()}

    {:ok, broker} =
      BrokerServer.start_link("unused",
        brokers: [primary],
        metadata_cluster: cluster,
        group_commit: false,
        brokers_refresh_interval: 60_000
      )

    on_exit(fn -> stop_quietly(broker) end)

    {:ok, root} = BrokerServer.create_topic(broker, "events", 4)
    assert {:ok, _} = BrokerServer.produce(broker, "events", [Record.new("early", key: "k")])

    [segment] = Metadata.segments_of_range(BrokerServer.metadata(broker), root)

    # Put the data plane in exactly that state: fence the store, leave the metadata alone. Then drop
    # this frontend's cache, which is what a restart (or any other node) would face.
    assert {:ok, 1, %{logical: sealed_bytes}} = ReplicationServer.seal(primary, segment.id, segment.start_offset)
    reconcile!(broker)
    assert Metadata.get_segment(BrokerServer.metadata(broker), segment.id).state == :active

    # The loop, verbatim from the issue: every produce readopts the segment the metadata still calls
    # active, and every one of them is refused at the same offset. A successor is never opened.
    for _attempt <- 1..3 do
      assert {:error, {:sealed, 1}} = BrokerServer.produce(broker, "events", [Record.new("blocked", key: "k")])
    end

    assert [{_id, :active}] =
             BrokerServer.metadata(broker)
             |> Metadata.segments_of_range(root)
             |> Enum.map(&{&1.id, &1.state})

    # One reconciling pass, wired exactly as `Malachi.Application` wires it.
    coordinator =
      start_supervised!(
        {HealCoordinator,
         live_brokers: fn -> [primary] end,
         metadata_source: fn -> BrokerServer.metadata(broker) end,
         apply_command: fn command -> BrokerServer.apply_heal(broker, [command]) end,
         replication_factor: 1,
         interval: 60_000},
        id: {:heal121, System.unique_integer([:positive])}
      )

    assert [{:seal_segment, segment_id, 1, ^sealed_bytes, _stored, _at, [], :none}] =
             HealCoordinator.heal_now(coordinator).applied

    assert segment_id == segment.id

    # Convergence, which is what the issue asks for in place of the three refusals: the parent is
    # sealed at the end its own store reported, and the next produce opens a SUCCESSOR there.
    parent = Metadata.get_segment(BrokerServer.metadata(broker), segment.id)
    assert parent.state == :sealed
    assert parent.length == 1

    # And in the RAFT LOG, not only in this frontend's cache. That distinction is the whole reason the
    # reconciliation is a level-triggered pass rather than a retry at the source: a retry converges only
    # while the process that owed the seal is alive, and what makes the pass hold across a restart is
    # that its seal is replicated. A consistent query reads it from the leader rather than from a copy.
    {:ok, replicated} = MetadataServer.query({cluster, node()}, &Function.identity/1)
    assert %{state: :sealed, length: 1} = Metadata.get_segment(replicated, segment.id)

    assert {:ok, placements} = BrokerServer.produce(broker, "events", [Record.new("after", key: "k")])
    assert %{^root => {1, 1}} = placements

    successor = Metadata.segments_of_range(BrokerServer.metadata(broker), root) |> Enum.find(&(&1.state == :active))
    assert successor.id != segment.id
    assert successor.start_offset == 1

    # And the range reads as one contiguous history across the fence, which is the point of sealing at
    # the store's own answer rather than at a number measured beside it.
    assert broker |> drain_history(root) |> Enum.map(& &1.value) == ["early", "after"]
  end

  # Drives one metadata reconcile and waits for it to land. It used to be `send(server, :reconcile)`
  # plus a `:sys.get_state/1` queued behind it in the same mailbox; that stopped proving anything once
  # the periodic reconcile moved off the loop (#178), because the tick only STARTS a task. The public
  # call runs the same pass on the loop and answers when its result has been applied.
  defp reconcile!(server), do: BrokerServer.reconcile_now(server)

  # Every record of the range's history, three at a time, until a page neither brings a record nor moves on.
  defp drain_history(server, range_id, cursor \\ :start, accumulated \\ []) do
    case BrokerServer.read_consume(server, range_id, cursor, 3) do
      {:ok, [], next, _skips} when next == cursor -> accumulated |> Enum.reverse() |> List.flatten()
      {:ok, records, next, _skips} -> drain_history(server, range_id, next, [records | accumulated])
    end
  end

  defp without_opened_at(metadata),
    do: %{
      metadata
      | segments: Map.new(metadata.segments, fn {id, segment} -> {id, Map.delete(segment, :opened_at)} end)
    }

  # The checkpoint of `group` on `range_id` in the broker's cache of the metadata: what a member opening
  # from `{:committed, group}` starts at.
  defp committed_start(broker, group, {topic, _seq} = range_id) do
    broker
    |> BrokerServer.metadata()
    |> Map.fetch!(:committed_offsets)
    |> Map.get({group, topic}, %{})
    |> Map.get(range_id)
  end

  # A consume stream on `range_id` from the start, opened once `broker` knows the range: a frontend learns
  # of a topic another one created on its next refresh.
  defp open_consume_once_known(broker, range_id, attempts \\ 50) do
    case BrokerServer.open_consume(broker, range_id, :earliest) do
      {:ok, _token, _position, _server} = opened ->
        opened

      _not_yet when attempts > 1 ->
        Process.sleep(100)
        open_consume_once_known(broker, range_id, attempts - 1)

      other ->
        flunk("the stream never opened: #{inspect(other)}")
    end
  end

  describe "the bootstrap pass forms only a vnode nobody holds" do
    # A vnode with no cluster anywhere, behind a broker that orchestrates. Whether the boot pass formed it
    # is whether it answers afterwards; what it logged is in `log`.
    defp boot_gate(opts) do
      vnode = :"bs_gate_#{System.unique_integer([:positive])}"
      on_exit(fn -> MetadataServer.delete(vnode) end)
      topology = topology([{vnode, 0}], formed: if(opts[:marked], do: [vnode], else: []))

      base = [
        brokers: [start_replication()],
        metadata_vnodes: [{vnode, 0, [node()]}],
        bootstrap_orchestrator: fn -> true end,
        metadata_topology: topology,
        reconcile_read_timeout: 500
      ]

      gate_opts =
        Keyword.take(opts, [:metadata_topology, :bootstrap_universe, :bootstrap_probe, :brokers_refresh_interval])

      log =
        capture_log(fn ->
          {:ok, server} = BrokerServer.start_link("unused", Keyword.merge(base, gate_opts))
          # the boot pass runs in handle_continue, after start_link returns: wait for it inside the capture
          _ = :sys.get_state(server)
          send(self(), {:server, server})
        end)

      assert_received {:server, server}
      on_exit(fn -> stop_quietly(server) end)
      %{vnode: vnode, server: server, log: log, formed?: MetadataServer.ready?([{vnode, node()}])}
    end

    defp answers(uids), do: fn _node, ids -> {:ok, Map.new(ids, &{&1, Map.get(uids, &1, :undefined)})} end

    test "an unmarked vnode is formed when every node of its universe answers that none registers it" do
      parent = self()

      probe = fn node, ids ->
        send(parent, {:probed, node})
        answers(%{}).(node, ids)
      end

      ctx = boot_gate(bootstrap_probe: probe, bootstrap_universe: fn -> [:"peer@127.0.0.1"] end)
      assert ctx.formed?
      assert_received {:probed, :"peer@127.0.0.1"}
    end

    test "a vnode the ring marks as formed is never formed again, every node answering none or not" do
      ctx = boot_gate(marked: true, bootstrap_probe: fn _n, _ids -> flunk("a marked vnode is never probed") end)
      refute ctx.formed?
      assert ctx.log =~ "vnode #{inspect(ctx.vnode)}"
    end

    test "a registration anywhere in the universe, a minority one included, keeps it from being formed" do
      probe = fn
        :"holder@127.0.0.1", ids -> {:ok, Map.new(ids, &{&1, "uid"})}
        node, ids -> answers(%{}).(node, ids)
      end

      ctx = boot_gate(bootstrap_probe: probe, bootstrap_universe: fn -> [:"holder@127.0.0.1", :"b@127.0.0.1"] end)
      refute ctx.formed?
      assert ctx.log =~ "register a member of it"
      assert ctx.log =~ "holder@127.0.0.1"
    end

    test "a configured node, or a dead node of the view, that does not answer keeps it from being formed" do
      probe = fn
        :"mute@127.0.0.1", _ids -> {:error, :nodedown}
        node, ids -> answers(%{}).(node, ids)
      end

      ctx = boot_gate(bootstrap_probe: probe, bootstrap_universe: fn -> [:"mute@127.0.0.1"] end)
      refute ctx.formed?
      assert ctx.log =~ "did not answer"
    end

    test "with no source for the marks nothing is formed" do
      ctx = boot_gate(metadata_topology: nil, bootstrap_probe: fn _n, _ids -> flunk("no probe without marks") end)
      refute ctx.formed?
      assert ctx.log =~ "could not read which vnodes the ring marks as formed"
    end

    test "a universe that cannot be read forms nothing" do
      ctx =
        boot_gate(
          bootstrap_universe: fn -> exit(:membership_restarting) end,
          bootstrap_probe: fn _n, _ids -> flunk("no probe without a universe") end
        )

      refute ctx.formed?
    end

    test "the boot pass takes the marks of the newer ring, the membership's when it is ahead" do
      vnode = :"bs_gate_live_#{System.unique_integer([:positive])}"
      on_exit(fn -> MetadataServer.delete(vnode) end)
      boot = topology([{vnode, 0}], [])
      live = RingTopology.mark_formed(boot, [vnode])

      {:ok, server} =
        BrokerServer.start_link("unused",
          brokers: [start_replication()],
          metadata_vnodes: [{vnode, 0, [node()]}],
          bootstrap_orchestrator: fn -> true end,
          metadata_topology: boot,
          metadata_topology_fn: fn -> live end,
          bootstrap_probe: answers(%{}),
          reconcile_read_timeout: 500
        )

      on_exit(fn -> stop_quietly(server) end)
      refute MetadataServer.ready?([{vnode, node()}])
    end

    test "a reason not to form is logged once across passes, and again once it changes" do
      parent = self()
      holder = :"holder@127.0.0.1"

      probe = fn node, ids ->
        case :persistent_term.get({__MODULE__, :gate_answer}, :registered) do
          :registered when node == holder -> {:ok, Map.new(ids, &{&1, "uid"})}
          :silent when node == holder -> {:error, :nodedown}
          _other -> answers(%{}).(node, ids)
        end
        |> tap(fn _ -> send(parent, :probed) end)
      end

      on_exit(fn -> :persistent_term.erase({__MODULE__, :gate_answer}) end)
      ctx = boot_gate(bootstrap_probe: probe, bootstrap_universe: fn -> [holder] end)
      assert ctx.log =~ "register a member of it"

      # each pass runs in a fresh task: what was logged survives them, a dropped one included
      again = capture_log(fn -> BrokerServer.reconcile_now(ctx.server) end)
      refute again =~ "register a member of it"

      :persistent_term.put({__MODULE__, :gate_answer}, :silent)
      changed = capture_log(fn -> BrokerServer.reconcile_now(ctx.server) end)
      assert changed =~ "did not answer"
      refute MetadataServer.ready?([{ctx.vnode, node()}])
    end

    test "the periodic passes, each in its own task, log a reason once as well" do
      parent = self()
      holder = :"holder@127.0.0.1"

      probe = fn node, ids ->
        case :persistent_term.get({__MODULE__, :periodic_answer}, :registered) do
          :registered when node == holder -> {:ok, Map.new(ids, &{&1, "uid"})}
          :silent when node == holder -> {:error, :nodedown}
          _other -> answers(%{}).(node, ids)
        end
        |> tap(fn _ -> send(parent, :probed) end)
      end

      on_exit(fn -> :persistent_term.erase({__MODULE__, :periodic_answer}) end)

      ctx = boot_gate(bootstrap_probe: probe, bootstrap_universe: fn -> [holder] end, brokers_refresh_interval: 30)

      assert ctx.log =~ "register a member of it"

      same = capture_log(fn -> await_passes(4) end)
      refute same =~ "register a member of it"

      :persistent_term.put({__MODULE__, :periodic_answer}, :silent)
      changed = capture_log(fn -> await_passes(4) end)
      assert length(String.split(changed, "did not answer")) == 2, changed
    end

    # Waits for `count` more probes (one per pass over a universe of one node), dropping the ones already
    # received, then lets the last pass's reply reach the server.
    defp await_passes(count) do
      flush_probes()
      for _ <- 1..count, do: assert_receive(:probed, 2_000)
      Process.sleep(100)
    end

    defp flush_probes do
      receive do
        :probed -> flush_probes()
      after
        0 -> :ok
      end
    end
  end
end
