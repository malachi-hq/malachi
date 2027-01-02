defmodule Malachi.Cluster.HealCoordinatorTest do
  use ExUnit.Case, async: true

  alias Malachi.Cluster.HealCoordinator
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Storage.Layout
  alias Malachi.Test.FaultySegmentStore
  alias Malachi.Test.TmpDir
  alias Malachi.Test.UnknownMessages

  defp start_broker, do: elem(start_broker_at([]), 0)

  # Same, with extra server options (a `:store`), and handing back the data directory a store rule names.
  defp start_broker_at(opts) do
    directory = TmpDir.path("malachi_healco")

    on_exit(fn ->
      FaultySegmentStore.clear(directory)
      File.rm_rf!(directory)
    end)

    ref =
      start_supervised!({ReplicationServer, [directory: directory] ++ opts},
        id: {:repl, System.unique_integer([:positive])}
      )

    {ref, directory}
  end

  defp records(values), do: for(value <- values, do: Record.new(value, key: value))

  defp read_values(ref, segment_id) do
    case ReplicationServer.read(ref, segment_id, 0, 100) do
      {:ok, records} -> Enum.map(records, & &1.value)
      :eof -> []
    end
  end

  # A metadata held in an Agent, with the source/apply seams the coordinator needs.
  defp metadata_store(metadata) do
    {:ok, agent} = start_supervised({Agent, fn -> metadata end}, id: {:meta, System.unique_integer([:positive])})
    source = fn -> Agent.get(agent, & &1) end
    apply = fn command -> Agent.update(agent, fn meta -> elem(Metadata.apply(meta, command), 0) end) end
    {source, apply}
  end

  defp start_coordinator(opts) do
    defaults = [interval: 60_000, replication_factor: 3]
    start_supervised!({HealCoordinator, Keyword.merge(defaults, opts)}, id: {:co, System.unique_integer([:positive])})
  end

  # metadata with one sealed segment over `replica_set`, with `source` seeded with its data
  defp sealed_segment(replica_set, source, values) do
    {metadata, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "events", 4})
    segment_id = {root, 0}
    {metadata, :ok} = Metadata.apply(metadata, {:register_segment, root, segment_id, replica_set, 0})
    {metadata, :ok} = Metadata.apply(metadata, {:seal_segment, segment_id, length(values), 0, 0})
    {:ok, _last} = ReplicationServer.replicate(source, segment_id, [source], 0, records(values))
    {metadata, segment_id}
  end

  test "heals an under-replicated sealed segment against the live broker set and applies it" do
    a = start_broker()
    d = start_broker()
    {metadata, segment_id} = sealed_segment([a, :b, :c], a, ["x", "y", "z"])
    {source, apply} = metadata_store(metadata)

    # :c has left; the live set is a, :b, d
    coordinator = start_coordinator(live_brokers: fn -> [a, :b, d] end, metadata_source: source, apply_command: apply)

    result = HealCoordinator.heal_now(coordinator)

    assert [{:set_segment_replicas, ^segment_id, new_set}] = result.applied
    assert Enum.sort(new_set) == Enum.sort([a, :b, d])

    # the new replica d was backfilled, and the applied command landed in the metadata
    assert read_values(d, segment_id) == ["x", "y", "z"]
    assert Metadata.get_segment(source.(), segment_id).replica_set == new_set

    # the loop is closed: a second pass has nothing to do
    assert HealCoordinator.heal_now(coordinator) == %{below_min_domains: [], applied: [], failed: [], repaired: []}
  end

  test "a segment whose heal failed is taken after the others on the next pass, and forgotten once it heals" do
    [a, d] = [start_broker(), start_broker()]
    # No live replica holds it: its backfill has no source.
    {metadata, segment_id} = sealed_segment([:b, :c], a, ["x"])
    {source, apply} = metadata_store(metadata)
    coordinator = start_coordinator(live_brokers: fn -> [a, d] end, metadata_source: source, apply_command: apply)

    ExUnit.CaptureLog.capture_log(fn ->
      assert [{^segment_id, _reason}] = HealCoordinator.heal_now(coordinator).failed
    end)

    assert :sys.get_state(coordinator).heal_deferred == MapSet.new([segment_id])

    # Once the live set is its own replicas, it has nothing left to heal, and nothing is deferred any more.
    :sys.replace_state(coordinator, &%{&1 | live_brokers: fn -> [:b, :c] end})
    ExUnit.CaptureLog.capture_log(fn -> HealCoordinator.heal_now(coordinator) end)
    assert :sys.get_state(coordinator).heal_deferred == MapSet.new()
  end

  test "the next pass takes a segment that failed after the others, so it does not hold the cap" do
    [a, d] = [start_broker(), start_broker()]
    {metadata, {:ok, lost_root}} = Metadata.apply(Metadata.new(), {:create_topic, "lost", 1})
    {metadata, {:ok, held_root}} = Metadata.apply(metadata, {:create_topic, "held", 1})
    {lost, held} = {{lost_root, 0}, {held_root, 0}}
    # No live copy of `lost`, so it is first by risk and its backfill fails; `held` has one, on a.
    {metadata, :ok} = Metadata.apply(metadata, {:register_segment, lost_root, lost, [:b, :c], 0})
    {metadata, :ok} = Metadata.apply(metadata, {:seal_segment, lost, 1, 0, 0})
    {metadata, :ok} = Metadata.apply(metadata, {:register_segment, held_root, held, [a, :c], 0})
    {metadata, :ok} = Metadata.apply(metadata, {:seal_segment, held, 1, 0, 0})
    {:ok, _last} = ReplicationServer.replicate(a, held, [a], 0, records(["x"]))
    {source, apply} = metadata_store(metadata)

    coordinator =
      start_coordinator(
        live_brokers: fn -> [a, d] end,
        metadata_source: source,
        apply_command: apply,
        replication_factor: 2,
        heal_opts: [max_segments_per_pass: 1]
      )

    ExUnit.CaptureLog.capture_log(fn ->
      first = HealCoordinator.heal_now(coordinator)
      assert [{^lost, _reason}] = first.failed
      assert first.applied == []

      second = HealCoordinator.heal_now(coordinator)
      assert [{:set_segment_replicas, ^held, _set}] = second.applied
    end)

    assert read_values(d, held) == ["x"]
  end

  test "a segment that failed stays last while a pass does not reach it, not only on the pass right after" do
    [a, d] = [start_broker(), start_broker()]
    {metadata, {:ok, lost_root}} = Metadata.apply(Metadata.new(), {:create_topic, "lost", 1})

    {ids, metadata} =
      Enum.map_reduce(["s", "t"], metadata, fn topic, metadata ->
        {metadata, {:ok, root}} = Metadata.apply(metadata, {:create_topic, topic, 1})
        {{root, 0}, metadata}
      end)

    lost = {lost_root, 0}
    {metadata, :ok} = Metadata.apply(metadata, {:register_segment, lost_root, lost, [:b, :c], 0})
    {metadata, :ok} = Metadata.apply(metadata, {:seal_segment, lost, 1, 0, 0})

    metadata =
      Enum.reduce(ids, metadata, fn {root, 0} = id, metadata ->
        {metadata, :ok} = Metadata.apply(metadata, {:register_segment, root, id, [a, :c], 0})
        {metadata, :ok} = Metadata.apply(metadata, {:seal_segment, id, 1, 0, 0})
        {:ok, _last} = ReplicationServer.replicate(a, id, [a], 0, records(["x"]))
        metadata
      end)

    {source, apply} = metadata_store(metadata)

    coordinator =
      start_coordinator(
        live_brokers: fn -> [a, d] end,
        metadata_source: source,
        apply_command: apply,
        replication_factor: 2,
        heal_opts: [max_segments_per_pass: 1]
      )

    healed =
      ExUnit.CaptureLog.capture_log(fn ->
        assert [{^lost, _reason}] = HealCoordinator.heal_now(coordinator).failed
        send(self(), {:passes, for(_ <- 1..2, do: HealCoordinator.heal_now(coordinator))})
      end)

    assert is_binary(healed)
    assert_received {:passes, [second, third]}
    assert second.failed == [] and third.failed == []
    assert Enum.sort(Enum.map(second.applied ++ third.applied, &elem(&1, 1))) == Enum.sort(ids)
  end

  test "a segment held for a failed copy stays deferred while a pass does not reach it, though its set is whole" do
    [a, b] = [start_broker(), start_broker()]
    # Its set is live and whole, but its copy on b failed, and a holds no copy to repair it from.
    {metadata, segment_id} = sealed_segment([a, b], b, ["x"])
    {source, apply} = metadata_store(metadata)

    coordinator =
      start_coordinator(
        live_brokers: fn -> [a, b] end,
        metadata_source: source,
        apply_command: apply,
        replication_factor: 2,
        failed_state: fn replica, segments -> if replica == b, do: MapSet.new(segments), else: MapSet.new() end
      )

    ExUnit.CaptureLog.capture_log(fn ->
      assert [{^segment_id, _reason}] = HealCoordinator.heal_now(coordinator).failed
    end)

    assert :sys.get_state(coordinator).heal_deferred == MapSet.new([segment_id])

    # A pass whose budget is spent before it reaches the segment: it still needs a heal, so it stays deferred.
    :sys.replace_state(coordinator, &%{&1 | heal_opts: Keyword.put(&1.heal_opts, :pass_budget_ms, 0)})
    ExUnit.CaptureLog.capture_log(fn -> assert HealCoordinator.heal_now(coordinator).failed == [] end)
    assert :sys.get_state(coordinator).heal_deferred == MapSet.new([segment_id])
  end

  test "a heal command the control plane refuses is logged and recorded as :heal_commands_refused" do
    a = start_broker()
    d = start_broker()
    {metadata, _segment_id} = sealed_segment([a, :b, :c], a, ["x", "y", "z"])
    {source, _apply} = metadata_store(metadata)

    refuse = fn _command -> {:error, :migrating} end
    coordinator = start_coordinator(live_brokers: fn -> [a, :b, d] end, metadata_source: source, apply_command: refuse)

    log = ExUnit.CaptureLog.capture_log(fn -> HealCoordinator.heal_now(coordinator) end)

    assert log =~ "the control plane refused a heal command (:migrating)"
    assert :sys.get_state(coordinator).skipping == :heal_commands_refused
  end

  # One pass over two topics, each segment under-replicated onto d, so the pass plans a command for each.
  defp two_topics_to_heal(a) do
    {metadata, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "events", 4})
    {metadata, {:ok, other}} = Metadata.apply(metadata, {:create_topic, "other", 4})
    first = {root, 0}
    second = {other, 0}
    {metadata, :ok} = Metadata.apply(metadata, {:register_segment, root, first, [a, :b, :c], 0})
    {metadata, :ok} = Metadata.apply(metadata, {:seal_segment, first, 1, 0, 0})
    {metadata, :ok} = Metadata.apply(metadata, {:register_segment, other, second, [a, :b, :c], 0})
    {metadata, :ok} = Metadata.apply(metadata, {:seal_segment, second, 1, 0, 0})
    {:ok, _last} = ReplicationServer.replicate(a, first, [a], 0, records(["x"]))
    {:ok, _last} = ReplicationServer.replicate(a, second, [a], 0, records(["y"]))
    metadata
  end

  test "a failover seal answered already-sealed converges on the winner, and the head move after it still goes out" do
    b = start_broker()
    c = start_broker()
    {metadata, segment_id} = active_segment([:dead_primary, b, c], [b, c], ["x", "y", "z"])
    {source, _apply} = metadata_store(metadata)
    test_pid = self()
    calls = start_supervised!({Agent, fn -> 0 end}, id: {:calls, System.unique_integer([:positive])})

    # Suppose a roll fence won the race and sealed the segment at length 2, so the failover seal (length 3) is
    # answered with the winner's length. The pass then sends the head move that follows the seal.
    apply = fn command ->
      n = Agent.get_and_update(calls, &{&1, &1 + 1})
      send(test_pid, {:applied, n, command})
      if n == 0, do: {:error, {:already_sealed, 2}}, else: :ok
    end

    coordinator =
      start_coordinator(
        live_brokers: fn -> [b, c] end,
        metadata_source: source,
        apply_command: apply,
        probe_timeout: 500
      )

    log = ExUnit.CaptureLog.capture_log(fn -> HealCoordinator.heal_now(coordinator) end)

    assert_received {:applied, 0, {:seal_segment, ^segment_id, _length, _byte_size, _stored, _at, [], :none}}
    assert_received {:applied, 1, {:set_segment_replicas, ^segment_id, _set, _seen}}
    refute log =~ "control plane refused"
    refute log =~ "no answer to a heal command"
    assert :sys.get_state(coordinator).skipping == nil
  end

  test "a refused heal command does not stop the commands after it" do
    a = start_broker()
    d = start_broker()
    metadata = two_topics_to_heal(a)
    {source, _apply} = metadata_store(metadata)
    test_pid = self()
    calls = start_supervised!({Agent, fn -> 0 end}, id: {:calls, System.unique_integer([:positive])})

    # The first command the broker sees is refused, every later one is answered, and each call is reported to the test.
    apply = fn command ->
      n = Agent.get_and_update(calls, &{&1, &1 + 1})
      send(test_pid, {:applied, n, command})
      if n == 0, do: {:error, :migrating}, else: :ok
    end

    coordinator = start_coordinator(live_brokers: fn -> [a, :b, d] end, metadata_source: source, apply_command: apply)

    ExUnit.CaptureLog.capture_log(fn -> HealCoordinator.heal_now(coordinator) end)

    assert_received {:applied, 0, {:set_segment_replicas, _refused, _set}}
    assert_received {:applied, 1, {:set_segment_replicas, _answered, _set}}
    assert :sys.get_state(coordinator).skipping == :heal_commands_refused
  end

  test "a transport timeout that comes back as the reply stops the pass as an unanswered call" do
    a = start_broker()
    d = start_broker()
    metadata = two_topics_to_heal(a)
    {source, _apply} = metadata_store(metadata)
    test_pid = self()
    calls = start_supervised!({Agent, fn -> 0 end}, id: {:calls, System.unique_integer([:positive])})

    # The ra server answers the first call with a timeout as a value, not an exit.
    apply = fn command ->
      n = Agent.get_and_update(calls, &{&1, &1 + 1})
      send(test_pid, {:applied, n, command})
      {:error, :timeout}
    end

    coordinator = start_coordinator(live_brokers: fn -> [a, :b, d] end, metadata_source: source, apply_command: apply)

    log = ExUnit.CaptureLog.capture_log(fn -> HealCoordinator.heal_now(coordinator) end)

    assert_received {:applied, 0, {:set_segment_replicas, _first, _set}}
    refute_received {:applied, 1, _command}
    assert log =~ "no answer to a heal command (:timeout)"
    refute log =~ "control plane refused"
    assert :sys.get_state(coordinator).skipping == :heal_commands_unapplied
  end

  test "each transport value ra returns stops the pass as an unanswered call, never a refusal" do
    a = start_broker()
    d = start_broker()
    metadata = two_topics_to_heal(a)
    {source, _apply} = metadata_store(metadata)

    for reply <- [:timeout, :noproc, :nodedown, :shutdown] do
      test_pid = self()
      calls = start_supervised!({Agent, fn -> 0 end}, id: {:calls, System.unique_integer([:positive])})

      apply = fn command ->
        n = Agent.get_and_update(calls, &{&1, &1 + 1})
        send(test_pid, {:applied, reply, n, command})
        {:error, reply}
      end

      coordinator = start_coordinator(live_brokers: fn -> [a, :b, d] end, metadata_source: source, apply_command: apply)

      log = ExUnit.CaptureLog.capture_log(fn -> HealCoordinator.heal_now(coordinator) end)

      assert_received {:applied, ^reply, 0, _first}
      refute_received {:applied, ^reply, 1, _second}
      assert log =~ "no answer to a heal command (#{inspect(reply)})"
      refute log =~ "control plane refused"
      assert :sys.get_state(coordinator).skipping == :heal_commands_unapplied
    end
  end

  test "a refusal followed by a command the broker does not answer logs both" do
    a = start_broker()
    d = start_broker()
    metadata = two_topics_to_heal(a)
    {source, _apply} = metadata_store(metadata)
    calls = start_supervised!({Agent, fn -> 0 end}, id: {:calls, System.unique_integer([:positive])})

    # The first command is refused, the second exits as a broker that does not answer in time would.
    apply = fn _command ->
      n = Agent.get_and_update(calls, &{&1, &1 + 1})
      if n == 0, do: {:error, :migrating}, else: exit(:timeout)
    end

    coordinator = start_coordinator(live_brokers: fn -> [a, :b, d] end, metadata_source: source, apply_command: apply)

    log = ExUnit.CaptureLog.capture_log(fn -> HealCoordinator.heal_now(coordinator) end)

    assert log =~ "the control plane refused a heal command (:migrating)"
    assert log =~ "no answer to a heal command (:timeout)"
    assert :sys.get_state(coordinator).skipping == :heal_commands_unapplied
  end

  test "the first refusal of a pass is the one logged" do
    a = start_broker()
    d = start_broker()
    metadata = two_topics_to_heal(a)
    {source, _apply} = metadata_store(metadata)
    calls = start_supervised!({Agent, fn -> 0 end}, id: {:calls, System.unique_integer([:positive])})

    apply = fn _command ->
      n = Agent.get_and_update(calls, &{&1, &1 + 1})
      if n == 0, do: {:error, :migrating}, else: {:error, :not_leader}
    end

    coordinator = start_coordinator(live_brokers: fn -> [a, :b, d] end, metadata_source: source, apply_command: apply)

    log = ExUnit.CaptureLog.capture_log(fn -> HealCoordinator.heal_now(coordinator) end)

    assert log =~ "the control plane refused a heal command (:migrating)"
    refute log =~ "not_leader"
    assert :sys.get_state(coordinator).skipping == :heal_commands_refused
  end

  test "reports a segment with no live source as failed and applies nothing" do
    a = start_broker()
    d = start_broker()
    {metadata, segment_id} = sealed_segment([a, :b, :c], a, ["x"])
    {source, apply} = metadata_store(metadata)

    # only d is live, and it has no copy
    coordinator = start_coordinator(live_brokers: fn -> [d] end, metadata_source: source, apply_command: apply)

    result = HealCoordinator.heal_now(coordinator)
    assert result.applied == []
    assert result.failed == [{segment_id, :no_live_source}]
    assert read_values(d, segment_id) == []
  end

  test "heals automatically on its interval" do
    a = start_broker()
    d = start_broker()
    {metadata, segment_id} = sealed_segment([a, :b, :c], a, ["x", "y"])
    {source, apply} = metadata_store(metadata)

    start_coordinator(
      live_brokers: fn -> [a, :b, d] end,
      metadata_source: source,
      apply_command: apply,
      interval: 15
    )

    assert eventually(fn -> read_values(d, segment_id) == ["x", "y"] end)
  end

  # An ACTIVE segment over `replica_set`, with `holders` seeded with `values` through the directed
  # follow path (so a replica holds data without being the set's primary).
  defp active_segment(replica_set, holders, values) do
    {metadata, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "events", 4})
    segment_id = {root, 0}
    {metadata, :ok} = Metadata.apply(metadata, {:register_segment, root, segment_id, replica_set, 0})
    for holder <- holders, do: {:ok, _last} = ReplicationServer.follow(holder, segment_id, 0, records(values))
    {metadata, segment_id}
  end

  test "the default probe FENCES every replica that answers, then seals at the highest end" do
    # The probe and the fence are one act. A replica that reports what it holds and stays writable has
    # described a moving target, and sealing at that number is a promise the pass cannot keep.
    b = start_broker()
    c = start_broker()
    {metadata, segment_id} = active_segment([:dead_primary, b, c], [b, c], ["x", "y", "z"])
    {source, apply} = metadata_store(metadata)

    coordinator =
      start_coordinator(
        live_brokers: fn -> [b, c] end,
        metadata_source: source,
        apply_command: apply,
        probe_timeout: 500
      )

    HealCoordinator.heal_now(coordinator)

    sealed = Metadata.get_segment(source.(), segment_id)
    assert sealed.state == :sealed
    assert sealed.length == 3

    # Both answering replicas are fenced, so nothing can grow the segment past the length just recorded.
    for replica <- [b, c] do
      assert {:error, {:sealed, 3}} = ReplicationServer.replicate(replica, segment_id, [replica], 0, records(["late"]))
    end
  end

  test "below the seal quorum nothing is sealed and nothing is fenced, so the pass leaves no debt" do
    # A fence has no inverse. Closing the one replica that answered would keep it refusing writes after
    # the primary returns, shrinking every later write quorum for nothing, since one answer of five cannot
    # cover every acknowledged write. Measuring is free of that, so the pass measures first and only
    # fences what it is about to seal. And it says why the range is blocked, with the numbers.
    b = start_broker()
    {metadata, segment_id} = active_segment([:dead_primary, b, :gone_c, :gone_d, :gone_e], [b], ["x", "y"])
    {source, apply} = metadata_store(metadata)

    coordinator =
      start_coordinator(
        live_brokers: fn -> [b] end,
        metadata_source: source,
        apply_command: apply,
        probe_timeout: 500
      )

    log = ExUnit.CaptureLog.capture_log(fn -> HealCoordinator.heal_now(coordinator) end)

    assert log =~ "cannot be sealed for failover: 1 of 5 replicas answered, and 3 are needed"
    assert Metadata.get_segment(source.(), segment_id).state == :active
    # Still writable: this is the assertion the previous behavior got backwards.
    assert {:ok, 2} = ReplicationServer.replicate(b, segment_id, [b], 0, records(["late"]))
  end

  describe "the blocked ranges a pass reports" do
    # The healer's reports, by the process that made them: other coordinators run in this suite.
    defp watch_blocked(coordinator) do
      test = self()
      handler = {:blocked, make_ref()}

      :telemetry.attach(
        handler,
        [:malachi, :heal, :blocked_ranges],
        fn _event, %{ranges: ranges}, _metadata, _config ->
          if self() == coordinator, do: send(test, {:blocked_ranges, ranges})
        end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler) end)
    end

    defp blocked_after_pass(metadata, live, opts \\ []) do
      {source, apply} = metadata_store(metadata)
      seams = [live_brokers: fn -> live end, metadata_source: source, apply_command: apply, probe_timeout: 200]
      coordinator = start_coordinator(Keyword.merge(seams, opts))
      watch_blocked(coordinator)
      ExUnit.CaptureLog.capture_log(fn -> HealCoordinator.heal_now(coordinator) end)
      assert_received {:blocked_ranges, ranges}
      {ranges, coordinator}
    end

    test "counts a segment probed below the seal quorum, and one with no replica left to probe" do
      b = start_broker()
      {below, _id} = active_segment([:gone_a, b, :gone_c], [b], ["x"])
      assert {1, _coordinator} = blocked_after_pass(below, [b])

      {metadata, _id} = active_segment([:gone_a, :gone_b, :gone_c], [], [])
      assert {1, _coordinator} = blocked_after_pass(metadata, [b])
    end

    test "does not count a segment the pass seals, or one that takes writes" do
      [b, c] = [start_broker(), start_broker()]
      {metadata, _id} = active_segment([:gone_a, b, c], [b, c], ["x"])
      assert {0, _coordinator} = blocked_after_pass(metadata, [b, c])

      [d, e] = [start_broker(), start_broker()]
      {healthy, _id} = active_segment([d, e, :gone_a], [d, e], ["x"])
      assert {0, _coordinator} = blocked_after_pass(healthy, [d, e])
    end

    test "says nothing over no segment, which is what metadata that could not be read looks like" do
      assert {nil, _coordinator} = blocked_after_pass(Metadata.new(), [:a])
    end

    test "names the segments, for the listing to show those the view does not" do
      b = start_broker()
      # every broker counts as alive, yet the primary's copy failed and one follower never answers
      {metadata, id} = active_segment([b, :mute, :mute_too], [b], ["x"])
      :ok = ReplicationServer.fail_copy(b, id, :eio)
      assert {1, coordinator} = blocked_after_pass(metadata, [b, :mute, :mute_too])

      assert [[%{segments: [^id]}]] =
               :ets.match(:malachi_metrics, {{:report, :blocked_ranges, coordinator, :all}, :"$1"})

      assert id in Malachi.Metrics.blocked_segments()
    end

    test "takes its count back on a pass that could not read, however long the reads keep failing" do
      {metadata, _id} = active_segment([:gone_a, :gone_b, :gone_c], [], [])
      {:ok, reads} = Agent.start_link(fn -> true end)
      live = fn -> if Agent.get(reads, & &1), do: [:x], else: exit(:timeout) end
      {1, coordinator} = blocked_after_pass(metadata, [:x], live_brokers: live)

      Agent.update(reads, fn _reads -> false end)
      ExUnit.CaptureLog.capture_log(fn -> HealCoordinator.heal_now(coordinator) end)
      assert_received {:blocked_ranges, nil}
    end

    test "takes its count back when it stops leading" do
      {:ok, leads} = Agent.start_link(fn -> true end)
      {metadata, _id} = active_segment([:gone_a, :gone_b, :gone_c], [], [])
      {1, coordinator} = blocked_after_pass(metadata, [:x], leader?: fn -> Agent.get(leads, & &1) end)

      Agent.update(leads, fn _leads -> false end)
      send(coordinator, :tick)
      _ = :sys.get_state(coordinator)
      assert_received {:blocked_ranges, nil}
    end
  end

  test "a pass below the seal quorum does not call the fence at all" do
    # The seam, watched directly, because the test above can only observe the absence of an effect and
    # would still pass if the fence were called and happened to fail.
    {:ok, fenced} = Agent.start_link(fn -> [] end)
    b = start_broker()
    {metadata, segment_id} = active_segment([:dead_primary, b, :gone_c, :gone_d, :gone_e], [b], ["x", "y"])
    {source, apply} = metadata_store(metadata)

    coordinator =
      start_coordinator(
        live_brokers: fn -> [b] end,
        metadata_source: source,
        apply_command: apply,
        fence: fn replica, _segment, _base ->
          Agent.update(fenced, &[replica | &1])
          {2, 0}
        end,
        probe_timeout: 500
      )

    HealCoordinator.heal_now(coordinator)

    assert Agent.get(fenced, & &1) == []
    assert Metadata.get_segment(source.(), segment_id).state == :active
  end

  test "a primary that comes back after the pass cannot get a batch acknowledged" do
    # The race the fence closes, and the sentence in `Malachi.Cluster.Failover`'s moduledoc that used to
    # be false. The old primary's own log is not fenced (the probe never reached it), so it appends
    # locally as it always would; what it can no longer do is close a quorum, because every follower it
    # reaches refuses the push and acks an error.
    old_primary = start_broker()
    b = start_broker()
    c = start_broker()
    replica_set = [old_primary, b, c]

    {metadata, segment_id} = active_segment(replica_set, [old_primary, b, c], ["x", "y"])
    {source, apply} = metadata_store(metadata)

    # The old primary is cut off for the whole pass: the view has lost it and so does the read-only probe
    # that asks whether it is really gone. It runs in this VM, so only the seam can make it unreachable.
    probe = fn replica, id, base ->
      case replica != old_primary and ReplicationServer.durable_stats(replica, id, base, 500) do
        {:ok, end_offset, byte_size} -> {end_offset, byte_size}
        _unreachable -> :error
      end
    end

    coordinator =
      start_coordinator(
        live_brokers: fn -> [b, c] end,
        metadata_source: source,
        apply_command: apply,
        probe: probe,
        probe_timeout: 500
      )

    HealCoordinator.heal_now(coordinator)
    assert Metadata.get_segment(source.(), segment_id).length == 2

    assert {:error, :no_quorum} =
             ReplicationServer.replicate(old_primary, segment_id, replica_set, 0, records(["ghost"]))

    # And nothing above the sealed edge became readable on the replicas that hold the truth.
    for replica <- [b, c], do: assert(read_values(replica, segment_id) == ["x", "y"])
  end

  # Fails `ref`'s copy of `segment_id` for good, through a directed append whose sync answers ENOSPC.
  defp fail_copy!(ref, directory, segment_id, next_offset) do
    FaultySegmentStore.fail(Layout.segment_directory(directory, segment_id), :sync, {:error, :enospc})

    ExUnit.CaptureLog.capture_log(fn ->
      assert ReplicationServer.follow(ref, segment_id, next_offset, records(["z"])) == {:error, {:storage, :enospc}}
    end)

    :ok
  end

  describe "a segment placed below the replication factor (#270)" do
    # A roll while a broker was down placed it on the two left. Its acknowledgements needed both, so the
    # one that answers holds every acknowledged write, and the range must not stay blocked on the other.
    test "with its primary dead, it is sealed on the survivor, which keeps every record readable" do
      follower = start_broker()
      {metadata, segment_id} = active_segment([:gone, follower], [follower], ["x", "y", "z"])
      {source, apply} = metadata_store(metadata)

      coordinator =
        start_coordinator(
          live_brokers: fn -> [follower] end,
          metadata_source: source,
          apply_command: apply,
          probe_timeout: 500
        )

      log = ExUnit.CaptureLog.capture_log(fn -> HealCoordinator.heal_now(coordinator) end)

      refute log =~ "cannot be sealed for failover"
      sealed = Metadata.get_segment(source.(), segment_id)
      assert sealed.state == :sealed
      assert sealed.length == 3
      assert hd(sealed.replica_set) == follower
      assert read_values(follower, segment_id) == ["x", "y", "z"]
    end

    test "with its follower dead, it is sealed on the primary, which alone cannot close a write quorum" do
      primary = start_broker()
      {metadata, segment_id} = active_segment([primary, :gone], [primary], ["x", "y"])
      {source, apply} = metadata_store(metadata)

      coordinator =
        start_coordinator(
          live_brokers: fn -> [primary] end,
          metadata_source: source,
          apply_command: apply,
          probe_timeout: 500
        )

      log = ExUnit.CaptureLog.capture_log([level: :info], fn -> HealCoordinator.heal_now(coordinator) end)

      assert log =~ "failover fenced segment #{inspect(segment_id)} on #{inspect(primary)} at 2 record(s)"
      sealed = Metadata.get_segment(source.(), segment_id)
      assert sealed.state == :sealed
      assert sealed.length == 2
      assert read_values(primary, segment_id) == ["x", "y"]
      # Fenced, not merely recorded as sealed: a batch still parked on it cannot close a quorum later.
      assert {:error, {:sealed, 2}} = ReplicationServer.replicate(primary, segment_id, [primary], 0, records(["late"]))
    end

    test "with both followers of three gone, its primary is asked, never fenced, and the block is reported" do
      primary = start_broker()
      {metadata, segment_id} = active_segment([primary, :gone_b, :gone_c], [primary], ["x"])
      {source, apply} = metadata_store(metadata)

      coordinator =
        start_coordinator(
          live_brokers: fn -> [primary] end,
          metadata_source: source,
          apply_command: apply,
          probe_timeout: 500
        )

      log = ExUnit.CaptureLog.capture_log(fn -> assert HealCoordinator.heal_now(coordinator).applied == [] end)

      assert log =~ "1 of 3 replicas answered, and 2 are needed"
      assert Metadata.get_segment(source.(), segment_id).state == :active
      assert ReplicationServer.fenced_segments(primary, [{segment_id, 0}]) == {:ok, %{}}
    end
  end

  describe "a failover fence that does not answer" do
    test "is said with the replica and the reason, and its answer does not count toward the seal" do
      b = start_broker()
      c = start_broker()
      {metadata, segment_id} = active_segment([:gone, b, c], [b, c], ["x"])
      {source, apply} = metadata_store(metadata)

      coordinator =
        start_coordinator(
          live_brokers: fn -> [b, c] end,
          metadata_source: source,
          apply_command: apply,
          fence: fn
            ^b, _segment, _base -> {:error, :unreachable}
            _replica, _segment, _base -> {1, 0}
          end,
          probe_timeout: 500
        )

      log = ExUnit.CaptureLog.capture_log([level: :info], fn -> HealCoordinator.heal_now(coordinator) end)

      assert log =~
               "the failover fence of segment #{inspect(segment_id)} on #{inspect(b)} did not answer: :unreachable; " <>
                 "it may still land later"

      assert log =~ "failover fenced segment #{inspect(segment_id)} on #{inspect(c)} at 1 record(s)"
      # one fence answer of three replicas is below the seal quorum of two
      assert Metadata.get_segment(source.(), segment_id).state == :active
    end
  end

  describe "an active segment placed below the replica floor" do
    # What a node of an older release opens under a view that lost a live broker: one replica of three, its
    # primary alive. Every write it acknowledged needed only that replica, and the next stop of it blocks the
    # range, so the pass seals it and the next produce opens the successor at the floor.
    defp lonely_segment(live, floor) do
      primary = start_broker()
      {metadata, segment_id} = active_segment([primary], [primary], ["x", "y"])
      {source, apply} = metadata_store(metadata)

      coordinator =
        start_coordinator(
          live_brokers: fn -> [primary | live] end,
          metadata_source: source,
          apply_command: apply,
          probe_timeout: 500,
          replica_floor: floor
        )

      {coordinator, source, primary, segment_id}
    end

    test "with the cluster live it is fenced and sealed on its replica, and the pass says why" do
      {coordinator, source, primary, segment_id} = lonely_segment([:b, :c], 2)

      log = ExUnit.CaptureLog.capture_log([level: :info], fn -> HealCoordinator.heal_now(coordinator) end)

      assert log =~ "failover candidate #{inspect(segment_id)} (below_replica_floor)"
      sealed = Metadata.get_segment(source.(), segment_id)
      assert sealed.state == :sealed
      assert sealed.length == 2
      assert read_values(primary, segment_id) == ["x", "y"]
      assert {:error, {:sealed, 2}} = ReplicationServer.replicate(primary, segment_id, [primary], 0, records(["late"]))
    end

    test "with fewer live brokers than the floor, or no floor, it is left writable" do
      for {live, floor} <- [{[], 2}, {[:b, :c], nil}] do
        {coordinator, source, primary, segment_id} = lonely_segment(live, floor)

        assert HealCoordinator.heal_now(coordinator).applied == []
        assert Metadata.get_segment(source.(), segment_id).state == :active
        assert ReplicationServer.fenced_segments(primary, [{segment_id, 0}]) == {:ok, %{}}
      end
    end
  end

  describe "a broker the membership view has lost but that answers (a suspicion, not a failure)" do
    # SWIM suspects a broker after one missed ack, well before it confirms a failure, and the live set
    # holds only the members it calls alive. The pass asks the ones the view left out, read-only, and
    # acts only on a segment that is still a candidate once those that answered are counted.
    test "a two-replica segment whose follower is merely suspected is neither fenced nor sealed" do
      primary = start_broker()
      follower = start_broker()
      {metadata, segment_id} = active_segment([primary, follower], [primary, follower], ["x"])
      {source, apply} = metadata_store(metadata)

      coordinator =
        start_coordinator(
          live_brokers: fn -> [primary] end,
          metadata_source: source,
          apply_command: apply,
          probe_timeout: 500
        )

      assert HealCoordinator.heal_now(coordinator).applied == []
      assert Metadata.get_segment(source.(), segment_id).state == :active
      assert {:ok, 1} = ReplicationServer.replicate(primary, segment_id, [primary, follower], 0, records(["y"]))
    end

    test "a three-replica segment whose primary is merely suspected keeps its followers writable" do
      primary = start_broker()
      [b, c] = [start_broker(), start_broker()]
      {metadata, segment_id} = active_segment([primary, b, c], [primary, b, c], ["x"])
      {source, apply} = metadata_store(metadata)

      coordinator =
        start_coordinator(
          live_brokers: fn -> [b, c] end,
          metadata_source: source,
          apply_command: apply,
          probe_timeout: 500
        )

      assert HealCoordinator.heal_now(coordinator).applied == []
      assert ReplicationServer.fenced_segments(b, [{segment_id, 0}]) == {:ok, %{}}
      assert ReplicationServer.fenced_segments(c, [{segment_id, 0}]) == {:ok, %{}}
    end

    test "a broker the view has lost is asked once per pass, however many candidate segments it holds" do
      [b, c] = [start_broker(), start_broker()]
      test_pid = self()

      metadata =
        Enum.reduce(["events", "more", "other"], Metadata.new(), fn topic, meta ->
          {meta, {:ok, root}} = Metadata.apply(meta, {:create_topic, topic, 4})
          {meta, :ok} = Metadata.apply(meta, {:register_segment, root, {root, 0}, [:gone, b, c], 0})
          for replica <- [b, c], do: {:ok, _last} = ReplicationServer.follow(replica, {root, 0}, 0, records(["x"]))
          meta
        end)

      probe = fn replica, id, base ->
        send(test_pid, {:probed, replica})

        case replica != :gone and ReplicationServer.durable_stats(replica, id, base, 500) do
          {:ok, end_offset, byte_size} -> {end_offset, byte_size}
          _unreachable -> :error
        end
      end

      {source, apply} = metadata_store(metadata)

      coordinator =
        start_coordinator(
          live_brokers: fn -> [b, c] end,
          metadata_source: source,
          apply_command: apply,
          probe: probe,
          probe_timeout: 500
        )

      HealCoordinator.heal_now(coordinator)

      assert length(for({:probed, :gone} <- drain(), do: :gone)) == 1
    end
  end

  describe "a seal an earlier pass could not land" do
    test "is retried when its primary answers again, since the followers that pass fenced stay closed" do
      # Pass one: the primary does not answer, both followers are fenced, and the seal does not land. Pass
      # two: the primary answers while the view still has it gone. Dropping the segment then would leave it
      # with fenced followers and an unfenced primary, which nothing plans again.
      [primary, b, c] = [start_broker(), start_broker(), start_broker()]
      {metadata, segment_id} = active_segment([primary, b, c], [primary, b, c], ["x", "y"])
      {source, apply} = metadata_store(metadata)
      pass = :counters.new(1, [])

      probe = fn replica, id, base ->
        case (replica != primary or :counters.get(pass, 1) > 0) and
               ReplicationServer.durable_stats(replica, id, base, 500) do
          {:ok, end_offset, byte_size} -> {end_offset, byte_size}
          _unreachable -> :error
        end
      end

      apply_command = fn command ->
        if :counters.get(pass, 1) == 0,
          do: exit({:timeout, {GenServer, :call, [Malachi.LogBroker, {:apply_heal, [command]}, 5000]}}),
          else: apply.(command)
      end

      coordinator =
        start_coordinator(
          live_brokers: fn -> [b, c] end,
          metadata_source: source,
          apply_command: apply_command,
          probe: probe,
          probe_timeout: 500
        )

      ExUnit.CaptureLog.capture_log(fn -> HealCoordinator.heal_now(coordinator) end)
      assert Metadata.get_segment(source.(), segment_id).state == :active
      assert {:ok, %{^segment_id => _end}} = ReplicationServer.fenced_segments(b, [{segment_id, 0}])

      :counters.put(pass, 1, 1)
      HealCoordinator.heal_now(coordinator)

      sealed = Metadata.get_segment(source.(), segment_id)
      assert sealed.state == :sealed
      assert sealed.length == 2
    end
  end

  describe "which fences keep a rescued segment (#269)" do
    # A segment is rescued when the broker the view lost answers after all. It is kept only if a FOLLOWER
    # is already fenced, which only a failover does; the replicas are asked in one batch each.
    setup do
      [primary, b, c] = [start_broker(), start_broker(), start_broker()]
      %{primary: primary, b: b, c: c}
    end

    test "followers are asked once each, however many rescued segments they hold", ctx do
      test_pid = self()

      metadata =
        Enum.reduce(["events", "more"], Metadata.new(), fn topic, meta ->
          {meta, {:ok, root}} = Metadata.apply(meta, {:create_topic, topic, 4})
          {meta, :ok} = Metadata.apply(meta, {:register_segment, root, {root, 0}, [ctx.primary, ctx.b, ctx.c], 0})

          for r <- [ctx.primary, ctx.b, ctx.c],
              do: {:ok, _last} = ReplicationServer.follow(r, {root, 0}, 0, records(["x"]))

          meta
        end)

      seal_state = fn replica, segments ->
        send(test_pid, {:asked, replica, length(segments)})
        %{}
      end

      {source, apply} = metadata_store(metadata)

      coordinator =
        start_coordinator(
          live_brokers: fn -> [ctx.b, ctx.c] end,
          metadata_source: source,
          apply_command: apply,
          seal_state: seal_state,
          probe_timeout: 500
        )

      assert HealCoordinator.heal_now(coordinator).applied == []

      # One call per follower about both segments; the orphaned-fence pass asks nothing (no live primary).
      asked = for {:asked, replica, count} <- drain(), do: {replica, count}
      assert Enum.sort(asked) == Enum.sort([{ctx.b, 2}, {ctx.c, 2}])
    end

    test "a segment its roll sealed while the pass ran is no orphan: the pass judges by a read after the probe", ctx do
      # The pass reads the control plane at its start, and its fence probe answers only after the other probes,
      # which wait out their timeouts while a node is down. A roll that fences and records its seal in between
      # leaves the store fenced and the control plane sealed: an orphan only to the read taken before it.
      {metadata, segment_id} = active_segment([ctx.primary, ctx.b], [ctx.primary, ctx.b], ["x"])
      {:ok, 1, bytes} = ReplicationServer.seal(ctx.primary, segment_id, 0)
      segment = Metadata.get_segment(metadata, segment_id)
      {sealed, _reply} = Metadata.apply(metadata, Metadata.seal_command(segment, 1, bytes, 0))

      {:ok, reads} = start_supervised({Agent, fn -> 0 end}, id: :reads)
      # the first read is the pass's own, from before the roll; every read after it sees the seal
      source = fn -> if Agent.get_and_update(reads, &{&1, &1 + 1}) == 0, do: metadata, else: sealed end
      test_pid = self()
      apply = fn command -> send(test_pid, {:applied, command}) end

      coordinator =
        start_coordinator(
          live_brokers: fn -> [ctx.primary] end,
          metadata_source: source,
          apply_command: apply,
          probe_timeout: 500
        )

      log = ExUnit.CaptureLog.capture_log(fn -> HealCoordinator.heal_now(coordinator) end)

      refute log =~ "reconciled"
      refute log =~ "could not record the seal"
      refute Enum.any?(drain(), &match?({:applied, command} when elem(command, 0) == :seal_segment, &1))
      # it did read again, which is what told the two apart
      assert Agent.get(reads, & &1) >= 2
    end

    test "a fenced primary alone does not keep it: that is the orphaned-fence pass's, which reports it", ctx do
      # Two replicas, the follower lost by the view but answering, the primary fenced by a roll whose seal
      # never landed. Failover leaves it, and the orphaned-fence pass seals it and counts it.
      {metadata, segment_id} = active_segment([ctx.primary, ctx.b], [ctx.primary, ctx.b], ["x"])
      {:ok, 1, _bytes} = ReplicationServer.seal(ctx.primary, segment_id, 0)
      {source, apply} = metadata_store(metadata)

      coordinator =
        start_coordinator(
          live_brokers: fn -> [ctx.primary] end,
          metadata_source: source,
          apply_command: apply,
          probe_timeout: 500
        )

      log = ExUnit.CaptureLog.capture_log(fn -> HealCoordinator.heal_now(coordinator) end)

      assert Metadata.get_segment(source.(), segment_id).state == :sealed
      # named by the healer that saw it, which says which view it judged by
      assert log =~ "[node-wide] reconciled 1 segment"
      # and when it re-read the control plane it judged by
      assert log =~
               ~r/the pass re-read the control plane \d+ ms after its fence probe answered, the probe took \d+ ms, the pass started \d+ ms ago/

      assert ReplicationServer.fenced_segments(ctx.b, [{segment_id, 0}]) == {:ok, %{}}
    end

    test "a follower fenced earlier keeps it even while the view has that follower gone too", ctx do
      # Primary and one follower lost by the view, both answering; the other follower fenced by a pass
      # whose seal did not land. The kept segment is probed over every replica that answers.
      {metadata, segment_id} = active_segment([ctx.primary, ctx.b, ctx.c], [ctx.primary, ctx.b, ctx.c], ["x", "y"])
      {:ok, 2, _bytes} = ReplicationServer.seal(ctx.c, segment_id, 0)
      {source, apply} = metadata_store(metadata)

      coordinator =
        start_coordinator(
          live_brokers: fn -> [ctx.b] end,
          metadata_source: source,
          apply_command: apply,
          probe_timeout: 500
        )

      ExUnit.CaptureLog.capture_log(fn -> HealCoordinator.heal_now(coordinator) end)

      sealed = Metadata.get_segment(source.(), segment_id)
      assert sealed.state == :sealed
      assert sealed.length == 2
    end
  end

  describe "a seal this pass already planned for failover" do
    test "is not planned a second time as an orphaned fence, nor counted as one" do
      # The pass fences the live primary of a segment whose follower is gone; the orphaned-fence probe that
      # follows finds that primary fenced, and must not report a divergence that never happened.
      primary = start_broker()
      {metadata, segment_id} = active_segment([primary, :gone], [primary], ["x", "y"])
      {source, apply} = metadata_store(metadata)
      handler = "no-orphan-#{System.unique_integer([:positive])}"
      test_pid = self()

      :telemetry.attach(
        handler,
        [:malachi, :cluster, :fence_reconciled],
        fn _e, m, _md, _c -> send(test_pid, {:reconciled, m}) end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler) end)

      coordinator =
        start_coordinator(
          live_brokers: fn -> [primary] end,
          metadata_source: source,
          apply_command: apply,
          probe_timeout: 500
        )

      log =
        ExUnit.CaptureLog.capture_log(fn -> assert HealCoordinator.heal_now(coordinator).applied |> length() == 2 end)

      assert Metadata.get_segment(source.(), segment_id).state == :sealed
      refute log =~ "reconciled"
      refute_received {:reconciled, _measurements}
    end
  end

  defp drain do
    receive do
      message -> [message | drain()]
    after
      0 -> []
    end
  end

  describe "a copy that failed in storage (seal-on-failure)" do
    # A replica whose latch state cannot be read this tick leaves its segments out of the integrity pass, so a
    # short copy waits; the next tick, with the state readable, repairs it.
    # The default latch read against a replica nothing is registered under: the call exits, the error arm
    # answers :unknown, and the segment is left out of the integrity pass, so no settle is asked for. A default
    # that read the error as "no latched copy" would probe the live copy and ask to settle it.
    test "an unreadable latch state through the default read keeps the segment out of the integrity pass" do
      a = start_broker()
      {metadata, _segment_id} = sealed_segment([a, :b], a, ["x"])
      {source, apply} = metadata_store(metadata)
      owner = self()

      coordinator =
        start_coordinator(
          replication_factor: 2,
          live_brokers: fn -> [a, :b] end,
          metadata_source: source,
          apply_command: apply,
          settle_copy: fn replica, _segment, _base, _end ->
            send(owner, {:settled, replica})
            :error
          end
        )

      HealCoordinator.heal_now(coordinator)
      refute_received {:settled, _replica}
    end

    test "a tick whose latch state is unknown leaves a short copy alone, and the next tick repairs it" do
      [a, b, c] = [start_broker(), start_broker(), start_broker()]
      {metadata, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "events", 4})
      segment_id = {root, 0}
      {metadata, :ok} = Metadata.apply(metadata, {:register_segment, root, segment_id, [a, b, c], 0})
      {:ok, _} = ReplicationServer.follow(a, segment_id, 0, records(["x", "y"]))
      {:ok, _} = ReplicationServer.follow(b, segment_id, 0, records(["x"]))
      {:ok, _} = ReplicationServer.follow(c, segment_id, 0, records(["x", "y"]))
      byte_size = ReplicationServer.stored_bytes(a, segment_id)
      {metadata, :ok} = Metadata.apply(metadata, {:seal_segment, segment_id, 2, byte_size, 0})
      {source, apply} = metadata_store(metadata)

      coordinator = fn failed_state ->
        start_coordinator(
          live_brokers: fn -> [a, b, c] end,
          metadata_source: source,
          apply_command: apply,
          failed_state: failed_state
        )
      end

      assert HealCoordinator.heal_now(coordinator.(fn _replica, _segments -> :unknown end)).repaired == []
      assert read_values(b, segment_id) == ["x"]

      readable = coordinator.(fn _replica, _segments -> MapSet.new() end)
      assert {segment_id, b} in HealCoordinator.heal_now(readable).repaired
      assert read_values(b, segment_id) == ["x", "y"]
    end

    test "a LIVE primary whose copy failed is sealed on its followers, which are fenced, and loses the head" do
      {primary, primary_dir} = start_broker_at(store: FaultySegmentStore)
      b = start_broker()
      c = start_broker()
      {metadata, segment_id} = active_segment([primary, b, c], [primary, b, c], ["x", "y"])
      {source, apply} = metadata_store(metadata)
      fail_copy!(primary, primary_dir, segment_id, 2)

      coordinator =
        start_coordinator(
          live_brokers: fn -> [primary, b, c] end,
          metadata_source: source,
          apply_command: apply,
          probe_timeout: 500
        )

      HealCoordinator.heal_now(coordinator)

      sealed = Metadata.get_segment(source.(), segment_id)
      assert sealed.state == :sealed
      assert sealed.length == 2
      # Reads must not keep routing at a copy that refuses every request.
      assert hd(sealed.replica_set) in [b, c]

      for replica <- [b, c] do
        assert {:error, {:sealed, 2}} =
                 ReplicationServer.replicate(replica, segment_id, [replica], 0, records(["late"]))
      end
    end

    test "a FOLLOWER whose copy failed gets the segment sealed on the primary and the healthy follower" do
      a = start_broker()
      b = start_broker()
      {c, c_dir} = start_broker_at(store: FaultySegmentStore)
      replica_set = [a, b, c]
      {metadata, segment_id} = active_segment(replica_set, replica_set, ["x", "y"])
      {source, apply} = metadata_store(metadata)
      FaultySegmentStore.fail(Layout.segment_directory(c_dir, segment_id), :sync, {:error, :eio})

      # The produce still commits, on the quorum of a and b, because c acks its failure instead of staying
      # silent, and c's copy is now latched as failed.
      ExUnit.CaptureLog.capture_log(fn ->
        assert {:ok, 2} = ReplicationServer.replicate(a, segment_id, replica_set, 0, records(["z"]))

        assert eventually(fn ->
                 ReplicationServer.failed_segments(c, [segment_id]) == {:ok, MapSet.new([segment_id])}
               end)
      end)

      coordinator =
        start_coordinator(
          live_brokers: fn -> replica_set end,
          metadata_source: source,
          apply_command: apply,
          probe_timeout: 500
        )

      HealCoordinator.heal_now(coordinator)

      sealed = Metadata.get_segment(source.(), segment_id)
      assert sealed.state == :sealed
      assert sealed.length == 3
      assert hd(sealed.replica_set) in [a, b]
    end

    test "at rf=2 a failed primary copy seals on the healthy replica, which held every acknowledged write" do
      {primary, primary_dir} = start_broker_at(store: FaultySegmentStore)
      b = start_broker()
      {metadata, segment_id} = active_segment([primary, b], [primary, b], ["x", "y"])
      {source, apply} = metadata_store(metadata)
      fail_copy!(primary, primary_dir, segment_id, 2)

      coordinator =
        start_coordinator(
          live_brokers: fn -> [primary, b] end,
          metadata_source: source,
          apply_command: apply,
          probe_timeout: 500
        )

      log = ExUnit.CaptureLog.capture_log(fn -> HealCoordinator.heal_now(coordinator) end)

      refute log =~ "cannot be sealed for failover"
      sealed = Metadata.get_segment(source.(), segment_id)
      assert sealed.state == :sealed
      assert sealed.length == 2
      assert hd(sealed.replica_set) == b
      assert read_values(b, segment_id) == ["x", "y"]
    end

    test "the failed-state seam is what makes a copy a candidate, and an empty answer makes none" do
      a = start_broker()
      b = start_broker()
      c = start_broker()
      {metadata, segment_id} = active_segment([a, b, c], [a, b, c], ["x"])
      {source, apply} = metadata_store(metadata)

      quiet =
        start_coordinator(
          live_brokers: fn -> [a, b, c] end,
          metadata_source: source,
          apply_command: apply,
          failed_state: fn _replica, _segments -> MapSet.new() end,
          probe_timeout: 500
        )

      HealCoordinator.heal_now(quiet)
      assert Metadata.get_segment(source.(), segment_id).state == :active

      reporting =
        start_coordinator(
          live_brokers: fn -> [a, b, c] end,
          metadata_source: source,
          apply_command: apply,
          failed_state: fn replica, segments -> if replica == a, do: MapSet.new(segments), else: MapSet.new() end,
          probe_timeout: 500
        )

      HealCoordinator.heal_now(reporting)
      assert Metadata.get_segment(source.(), segment_id).state == :sealed
    end

    test "a SEALED copy that failed is replaced on a spare broker, then deleted where it failed" do
      # The other half of seal-on-failure. The seal stops writes to the broken copy, but the segment is still
      # one replica short on a node that is alive, so nothing keyed on membership would ever notice.
      {b, b_dir} = start_broker_at(store: FaultySegmentStore)
      [a, c, d] = [start_broker(), start_broker(), start_broker()]
      {metadata, segment_id} = sealed_on([b, a, c], ["x", "y", "z"])
      {source, apply} = metadata_store(metadata)
      fail_copy!(b, b_dir, segment_id, 3)

      coordinator =
        start_coordinator(live_brokers: fn -> [a, b, c, d] end, metadata_source: source, apply_command: apply)

      log = ExUnit.CaptureLog.capture_log(fn -> HealCoordinator.heal_now(coordinator) end)

      healed = Metadata.get_segment(source.(), segment_id)
      assert Enum.sort(healed.replica_set) == Enum.sort([a, c, d])
      assert read_values(d, segment_id) == ["x", "y", "z"]
      assert log =~ "replaced 1"

      # Deleted on b, which is also what clears the latch there.
      assert ReplicationServer.failed_segments(b, [segment_id]) == {:ok, MapSet.new()}
      assert HealCoordinator.heal_now(coordinator) == %{below_min_domains: [], applied: [], failed: [], repaired: []}
    end

    test "a replaced copy is not deleted while the control plane still lists it" do
      {b, b_dir} = start_broker_at(store: FaultySegmentStore)
      [a, c, d] = [start_broker(), start_broker(), start_broker()]
      {metadata, segment_id} = sealed_on([b, a, c], ["x", "y", "z"])
      fail_copy!(b, b_dir, segment_id, 3)
      test_pid = self()

      # The heal command is lost: the replica set the coordinator reads back is the one it started from.
      coordinator =
        start_coordinator(
          live_brokers: fn -> [a, b, c, d] end,
          metadata_source: fn -> metadata end,
          apply_command: fn _command -> :ok end,
          discard_copy: fn replica, id -> send(test_pid, {:discarded, replica, id}) end
        )

      assert [{:set_segment_replicas, ^segment_id, _new_set}] = HealCoordinator.heal_now(coordinator).applied

      refute_received {:discarded, _replica, _segment_id}
      assert ReplicationServer.failed_segments(b, [segment_id]) == {:ok, MapSet.new([segment_id])}
    end

    test "a replaced copy of a segment gone from the control plane is left to retention" do
      {b, b_dir} = start_broker_at(store: FaultySegmentStore)
      [a, c, d] = [start_broker(), start_broker(), start_broker()]
      {metadata, segment_id} = sealed_on([b, a, c], ["x", "y", "z"])
      {source, apply} = metadata_store(metadata)
      fail_copy!(b, b_dir, segment_id, 3)
      test_pid = self()

      # Retention expires the segment right behind the heal command, before the coordinator reads back.
      coordinator =
        start_coordinator(
          live_brokers: fn -> [a, b, c, d] end,
          metadata_source: source,
          apply_command: fn command ->
            apply.(command)
            apply.({:delete_segment, segment_id})
          end,
          discard_copy: fn replica, id -> send(test_pid, {:discarded, replica, id}) end
        )

      assert [{:set_segment_replicas, ^segment_id, _new_set}] = HealCoordinator.heal_now(coordinator).applied
      assert Metadata.get_segment(source.(), segment_id) == nil
      refute_received {:discarded, _replica, _segment_id}
    end
  end

  # Metadata with one sealed segment over `replica_set`, every replica holding the records.
  defp sealed_on(replica_set, values) do
    {metadata, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "events", 4})
    segment_id = {root, 0}
    {metadata, :ok} = Metadata.apply(metadata, {:register_segment, root, segment_id, replica_set, 0})
    {metadata, :ok} = Metadata.apply(metadata, {:seal_segment, segment_id, length(values), 0, 0})

    for replica <- replica_set do
      {:ok, _last} = ReplicationServer.follow(replica, segment_id, 0, records(values))
    end

    {metadata, segment_id}
  end

  describe "the orphaned-fence pass (issue #121)" do
    test "seals a segment whose store is fenced while the metadata still calls it active" do
      # The state a failed `record_seal/5` leaves behind after a successful fence. Nothing else
      # converges it: the primary is ALIVE, so failover does not look at the segment, and healing and
      # retention only touch sealed ones. Until this pass runs, every produce to the range is refused
      # with `{:error, {:sealed, N}}` forever.
      [primary, b] = [start_broker(), start_broker()]
      {metadata, segment_id} = active_segment([primary, b, :c], [primary, b], ["x", "y", "z"])
      {source, apply} = metadata_store(metadata)

      # Fence the store and leave the metadata untouched, which is exactly what a split does when its
      # control-plane write times out.
      assert {:ok, 3, bytes} = ReplicationServer.seal(primary, segment_id, 0)
      assert Metadata.get_segment(source.(), segment_id).state == :active

      coordinator =
        start_coordinator(
          live_brokers: fn -> [primary, b, :c] end,
          metadata_source: source,
          apply_command: apply,
          probe_timeout: 500
        )

      result = HealCoordinator.heal_now(coordinator)

      # The seal is recorded at the length the STORE reported, not at anything measured beside it.
      assert %{logical: logical, stored: logical, expiry: :none} = bytes
      assert [{:seal_segment, ^segment_id, 3, ^logical, ^logical, _at, [], :none}] = result.applied
      sealed = Metadata.get_segment(source.(), segment_id)
      assert sealed.state == :sealed
      assert sealed.length == 3
      assert sealed.byte_size == logical

      # Level-triggered: a second pass has nothing left to do.
      assert HealCoordinator.heal_now(coordinator).applied == []
    end

    test "leaves a merely active segment alone, and above all does not fence it" do
      # The pass visits EVERY active segment, so a probe that fenced would not wedge one range but the
      # whole workload. The store is asserted still writable AFTER the pass, which is the effect that
      # matters, and the next test watches the seam itself.
      primary = start_broker()
      {metadata, segment_id} = active_segment([primary, :b, :c], [primary], ["x"])
      {source, apply} = metadata_store(metadata)

      coordinator =
        start_coordinator(
          live_brokers: fn -> [primary, :b, :c] end,
          metadata_source: source,
          apply_command: apply,
          probe_timeout: 500
        )

      assert HealCoordinator.heal_now(coordinator).applied == []

      assert Metadata.get_segment(source.(), segment_id).state == :active
      assert {:ok, 1} = ReplicationServer.replicate(primary, segment_id, [primary], 0, records(["late"]))
    end

    test "a seal this pass could not land is reported as pending, not counted as reconciled" do
      # The counters are an alerting pair, so `fence_reconciled` climbing above `orphaned_fence` while
      # a range still refuses every write would invert the one signal they exist to give. The seal is
      # applied into a control plane that drops it, which is the same `ra` timeout that created the
      # divergence in the first place, arriving a second time.
      primary = start_broker()
      {metadata, segment_id} = active_segment([primary, :b], [primary], ["x"])
      {source, _apply} = metadata_store(metadata)
      {:ok, 1, _bytes} = ReplicationServer.seal(primary, segment_id, 0)

      handler = "orphan-pending-#{System.unique_integer([:positive])}"
      test_pid = self()

      :telemetry.attach(
        handler,
        [:malachi, :cluster, :fence_reconciled],
        fn _e, m, _md, _c -> send(test_pid, m) end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler) end)

      coordinator =
        start_coordinator(
          live_brokers: fn -> [primary, :b] end,
          metadata_source: source,
          apply_command: fn _command -> :dropped end,
          probe_timeout: 500
        )

      log = ExUnit.CaptureLog.capture_log(fn -> HealCoordinator.heal_now(coordinator) end)

      assert log =~ "could not record the seal"
      assert log =~ inspect(segment_id)
      refute log =~ "reconciled 1 segment"
      refute_received %{count: _any}

      # Level-triggered: the pass finds it again rather than treating it as done.
      assert [{:seal_segment, ^segment_id, 1, _bytes, _stored, _at, [], :none}] =
               HealCoordinator.heal_now(coordinator).applied
    end

    test "the pass never calls the fence seam, whatever it finds" do
      # The seam watched directly, because the assertions above can only observe the absence of an
      # effect and would still pass if the fence were called and happened to fail. Both states are put
      # in front of the same pass: one segment already fenced, one merely active.
      {:ok, fenced} = Agent.start_link(fn -> [] end)
      [primary, b] = [start_broker(), start_broker()]
      {metadata, segment_id} = active_segment([primary, b, :c], [primary, b], ["x", "y"])
      {source, apply} = metadata_store(metadata)
      {:ok, 2, _bytes} = ReplicationServer.seal(primary, segment_id, 0)

      coordinator =
        start_coordinator(
          live_brokers: fn -> [primary, b, :c] end,
          metadata_source: source,
          apply_command: apply,
          fence: fn replica, _segment, _base ->
            Agent.update(fenced, &[replica | &1])
            {2, 0}
          end,
          probe_timeout: 500
        )

      HealCoordinator.heal_now(coordinator)

      assert Agent.get(fenced, & &1) == []
      assert Metadata.get_segment(source.(), segment_id).state == :sealed
    end

    test "a primary that cannot be reached costs the pass nothing and does not stop the others" do
      # The default seam is asked about every active segment on every pass, so it meets refs that are
      # not processes at all as a matter of course. Answering nothing (rather than exiting) is what
      # keeps one absent primary from taking the reconciliation of every other segment down with it.
      primary = start_broker()
      {metadata, reachable} = active_segment([primary, :b], [primary], ["x", "y"])
      {:ok, 2, _bytes} = ReplicationServer.seal(primary, reachable, 0)

      {metadata, {:ok, orders}} = Metadata.apply(metadata, {:create_topic, "orders", 4})
      absent = {orders, 0}
      {metadata, :ok} = Metadata.apply(metadata, {:register_segment, orders, absent, [:ghost], 0})
      {source, apply} = metadata_store(metadata)

      coordinator =
        start_coordinator(
          live_brokers: fn -> [primary, :b, :ghost] end,
          metadata_source: source,
          apply_command: apply,
          probe_timeout: 100
        )

      assert [{:seal_segment, ^reachable, 2, _bytes, _stored, _at, [], :none}] =
               HealCoordinator.heal_now(coordinator).applied

      # No answer, no seal: the segment nothing could be learned about is left exactly as it was.
      assert Metadata.get_segment(source.(), absent).state == :active
    end

    test "does not touch a segment whose primary is dead: that is failover's case, with its own rule" do
      # A dead primary's segment is a failover candidate already, so asking its copies would tell nothing.
      b = start_broker()
      c = start_broker()
      {metadata, segment_id} = active_segment([:dead_primary, b, c], [b, c], ["x", "y"])
      {source, apply} = metadata_store(metadata)

      coordinator =
        start_coordinator(
          live_brokers: fn -> [b, c] end,
          metadata_source: source,
          apply_command: apply,
          seal_state: fn replica, _segments -> flunk("orphaned-fence pass probed #{inspect(replica)}") end,
          probe_timeout: 500
        )

      # Failover still seals it, on its own seal quorum.
      HealCoordinator.heal_now(coordinator)
      assert Metadata.get_segment(source.(), segment_id).state == :sealed
    end
  end

  defmodule FenceAnswers do
    # A replication server that says how many segments each question about fences names, answers that the first of
    # them is fenced, and stops answering after `answers` questions. Any other request gets what a server that does
    # not know it answers.
    use GenServer

    def init({test, answers}), do: {:ok, {test, answers}}

    def handle_call({:fenced_segments, segments}, _from, {test, answers}) do
      send(test, {:fences_asked, length(segments)})
      {first, _start} = hd(segments)
      if answers > 0, do: {:reply, {:ok, %{first => {1, 10}}}, {test, answers - 1}}, else: {:noreply, {test, 0}}
    end

    def handle_call(_request, _from, state), do: {:reply, {:error, :unknown_call}, state}
  end

  describe "asking a replica which segments are fenced" do
    # `count` active segments, each on one replica: how many each question of a pass named, and how many segments the
    # pass sealed, which is every one that replica said is fenced.
    defp fence_questions(count, answers) do
      {:ok, replica} = GenServer.start_link(FenceAnswers, {self(), answers})

      metadata =
        Enum.reduce(1..count, Metadata.new(), fn i, metadata ->
          {metadata, {:ok, root}} = Metadata.apply(metadata, {:create_topic, "t#{i}", 4})
          {metadata, :ok} = Metadata.apply(metadata, {:register_segment, root, {root, 0}, [replica], 0})
          metadata
        end)

      {source, apply} = metadata_store(metadata)
      seams = [live_brokers: fn -> [replica] end, metadata_source: source, apply_command: apply, probe_timeout: 500]
      coordinator = start_coordinator(seams)
      ExUnit.CaptureLog.capture_log(fn -> HealCoordinator.heal_now(coordinator) end)
      sealed = Enum.count(source.().segments, fn {_id, segment} -> segment.state == :sealed end)
      {for({:fences_asked, asked} <- drain(), do: asked), sealed}
    end

    test "is done a hundred at a time, so what waits at the replica gets its turn in between" do
      assert fence_questions(250, 10) == {[100, 100, 50], 3}
    end

    test "stops at the first question that gets no answer, and acts on what was answered before it" do
      assert fence_questions(250, 1) == {[100, 100], 1}
    end
  end

  describe "a fence whose seal never landed, once the replicas are back" do
    # What a failover, or an operator's seal of a blocked range, leaves when it is cut short between its fences and
    # its command. Every replica is in the view, so no failover rule names the segment.
    setup do
      [primary, b, c] = [start_broker(), start_broker(), start_broker()]
      %{primary: primary, b: b, c: c, set: [primary, b, c]}
    end

    defp heal(ctx, metadata, opts \\ []) do
      {source, apply} = metadata_store(metadata)
      seams = [live_brokers: fn -> ctx.set end, metadata_source: source, apply_command: apply, probe_timeout: 500]
      coordinator = start_coordinator(Keyword.merge(seams, opts))
      watch_blocked(coordinator)
      log = ExUnit.CaptureLog.capture_log([level: :info], fn -> HealCoordinator.heal_now(coordinator) end)
      {source.(), log}
    end

    test "a fenced follower gets the segment sealed, though its primary is healthy", ctx do
      {metadata, id} = active_segment(ctx.set, ctx.set, ["x", "y"])
      {:ok, 2, _bytes} = ReplicationServer.seal(ctx.c, id, 0)

      {healed, log} = heal(ctx, metadata)
      assert %{state: :sealed, length: 2} = Metadata.get_segment(healed, id)
      assert log =~ "(fenced_follower)"
    end

    # The primary is the only one left of `set`, fenced, with "x" and "y", in a segment registered with the process
    # `opened_by`: the one that runs, unless said otherwise.
    defp fenced_alone(ctx, set, opened_by \\ nil) do
      {metadata, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "events", 4})
      id = {root, 0}
      identity = opened_by || :sys.get_state(ctx.primary).identity
      {metadata, :ok} = Metadata.apply(metadata, Metadata.register_command(root, id, set, 0, :record, identity))
      {:ok, _last} = ReplicationServer.replicate(ctx.primary, id, [ctx.primary], 0, records(["x", "y"]))
      {:ok, 2, _bytes} = ReplicationServer.seal(ctx.primary, id, 0)
      {metadata, id}
    end

    test "a fenced primary that served the whole segment is sealed without the quorum: nothing is lost", ctx do
      {metadata, id} = fenced_alone(ctx, [ctx.primary, :b, :c])
      {healed, log} = heal(ctx, metadata, live_brokers: fn -> [ctx.primary] end)
      assert %{state: :sealed, length: 2} = segment = Metadata.get_segment(healed, id)
      assert Metadata.lost(segment) == []
      assert log =~ "reconciled"

      # sealed by this very pass, so it neither counts nor is said to be blocked
      unsealed = [segment_id: inspect(id), answered: 1, replicas: 3, needed: 2]
      refute log =~ Malachi.I18n.t(:heal_seal_no_quorum, unsealed)
      assert_received {:blocked_ranges, 0}
    end

    test "a seal the control plane did not take leaves the range counted as blocked", ctx do
      {metadata, id} = fenced_alone(ctx, [ctx.primary, :b, :c])
      opts = [live_brokers: fn -> [ctx.primary] end, apply_command: fn _command -> {:error, :timeout} end]

      {healed, log} = heal(ctx, metadata, opts)
      assert Metadata.get_segment(healed, id).state == :active
      assert log =~ "could not record the seal for 1 fenced segment(s)"
      assert_received {:blocked_ranges, 1}
    end

    test "a primary back with an empty disk never seals away what its followers hold, whatever its clock says", ctx do
      # The followers hold two acknowledged records and are out of reach; the primary's copy is a new, empty one.
      {metadata, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "events", 4})
      id = {root, 0}
      register = Metadata.register_command(root, id, ctx.set, 0, :record, <<0::128>>)
      # registered an hour ahead of this node's clock, which is what a clock running late looks like
      {metadata, :ok} = Metadata.apply(metadata, register, System.system_time(:millisecond) + 3_600_000)
      for follower <- [ctx.b, ctx.c], do: {:ok, 1} = ReplicationServer.follow(follower, id, 0, records(["x", "y"]))
      {:ok, 0, _bytes} = ReplicationServer.seal(ctx.primary, id, 0)

      {healed, _log} = heal(ctx, metadata, live_brokers: fn -> [ctx.primary] end)
      assert Metadata.get_segment(healed, id).state == :active

      # and once they answer, it is sealed where they end
      {healed, _log} = heal(ctx, metadata)
      assert %{state: :sealed, length: 2} = Metadata.get_segment(healed, id)
    end

    test "what contradicts the primary's proof keeps the segment waiting", ctx do
      {metadata, id} = fenced_alone(ctx, [ctx.primary, :b, :c])
      commit = {:commit_offset, "ahead", "events", %{{"events", 0} => {0, 3}}}
      {ahead, :ok} = Metadata.apply(metadata, commit)
      only_primary = [live_brokers: fn -> [ctx.primary] end]

      {healed, _log} = heal(ctx, ahead, only_primary)
      assert Metadata.get_segment(healed, id).state == :active

      mute = [seal_evidence: fn _replica, _segment -> :unknown end]
      {healed, _log} = heal(ctx, metadata, only_primary ++ mute)
      assert Metadata.get_segment(healed, id).state == :active

      # five replicas, so one follower that answers is not a quorum, and it holds more than the primary
      five = [ctx.primary, ctx.b, :c, :d, :e]
      set = {:set_segment_replicas, id, five}
      {metadata, :ok} = Metadata.apply(metadata, set)
      {:ok, 2} = ReplicationServer.follow(ctx.b, id, 0, records(["x", "y", "z"]))
      {healed, _log} = heal(ctx, metadata, live_brokers: fn -> [ctx.primary, ctx.b] end)
      assert Metadata.get_segment(healed, id).state == :active
    end

    test "a primary restarted since the segment opened proves nothing", ctx do
      {metadata, id} = fenced_alone(ctx, [ctx.primary, :b, :c], <<0::128>>)
      {healed, _log} = heal(ctx, metadata, live_brokers: fn -> [ctx.primary] end)
      assert Metadata.get_segment(healed, id).state == :active
    end

    # Three topics, each with one segment that only its primary is left of, fenced.
    defp three_fenced(ctx, followers) do
      Enum.reduce(["one", "two", "three"], Metadata.new(), fn topic, metadata ->
        {metadata, {:ok, root}} = Metadata.apply(metadata, {:create_topic, topic, 4})
        id = {root, 0}
        {metadata, :ok} = Metadata.apply(metadata, {:register_segment, root, id, [ctx.primary | followers], 0})
        {:ok, 0} = ReplicationServer.replicate(ctx.primary, id, [ctx.primary], 0, records(["x"]))
        {:ok, 1, _bytes} = ReplicationServer.seal(ctx.primary, id, 0)
        metadata
      end)
    end

    test "a primary that hangs before its proof is waited for once per pass, however many segments it leads", ctx do
      test = self()

      evidence = fn replica, _segment ->
        send(test, {:asked, replica})
        {:error, :unreachable}
      end

      metadata = three_fenced(ctx, [:b, :c])
      heal(ctx, metadata, live_brokers: fn -> [ctx.primary] end, seal_evidence: evidence)
      assert Enum.filter(drain(), &match?({:asked, _replica}, &1)) == [{:asked, ctx.primary}]
    end

    defmodule HangsOnProof do
      # A primary that says its segments are fenced, and never answers for its own copy.
      use GenServer

      def init(test), do: {:ok, test}

      def handle_call({:fenced_segments, segments}, _from, test),
        do: {:reply, {:ok, Map.new(segments, fn {id, _start} -> {id, {1, 10}} end)}, test}

      def handle_call(request, _from, test) when elem(request, 0) == :seal_evidence do
        send(test, :asked_for_proof)
        {:noreply, test}
      end

      def handle_call({:failed_segments, _segments}, _from, test), do: {:reply, {:ok, MapSet.new()}, test}
      def handle_call(_request, _from, test), do: {:reply, {:error, :unknown_call}, test}
    end

    test "a fenced primary of a release that cannot be asked for its proof waits for its followers", ctx do
      # `FenceAnswers` knows only the question about fences; this one also says its copy is whole
      older = fn _replica, segments -> Map.new(segments, fn {id, _start} -> {id, {1, 10}} end) end
      {:ok, primary} = GenServer.start_link(FenceAnswers, {self(), 0})
      {metadata, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "events", 4})
      {metadata, :ok} = Metadata.apply(metadata, {:register_segment, root, {root, 0}, [primary, :b, :c], 0})

      opts = [live_brokers: fn -> [primary] end, seal_state: older, failed_state: fn _, _ -> MapSet.new() end]
      {healed, _log} = heal(ctx, metadata, opts)
      assert Metadata.get_segment(healed, {root, 0}).state == :active
    end

    test "the default proof tells a primary that does not answer from one with nothing to say", ctx do
      {:ok, primary} = GenServer.start_link(HangsOnProof, self())

      metadata =
        Enum.reduce(["one", "two", "three"], Metadata.new(), fn topic, metadata ->
          {metadata, {:ok, root}} = Metadata.apply(metadata, {:create_topic, topic, 4})
          {metadata, :ok} = Metadata.apply(metadata, {:register_segment, root, {root, 0}, [primary, :b, :c], 0})
          metadata
        end)

      {healed, _log} = heal(ctx, metadata, live_brokers: fn -> [primary] end)
      assert Enum.all?(healed.segments, fn {_id, segment} -> segment.state == :active end)
      assert Enum.count(drain(), &(&1 == :asked_for_proof)) == 1
    end

    test "a follower that hangs is waited for once per pass, however many fenced segments it follows", ctx do
      metadata = three_fenced(ctx, [:hangs, :mute])
      test = self()

      probe = fn replica, _id, _base ->
        send(test, {:probed, replica})
        {:error, :unreachable}
      end

      # `:hangs` answered the failure probe and then stopped; `:mute` never answered it
      failed_state = fn replica, _ids -> if replica == :mute, do: :unknown, else: [] end
      opts = [live_brokers: fn -> [ctx.primary, :hangs, :mute] end, probe: probe, failed_state: failed_state]
      heal(ctx, metadata, opts)

      assert Enum.filter(drain(), &match?({:probed, _replica}, &1)) == [{:probed, :hangs}]
    end

    test "a fenced primary without that proof is sealed only once the seal quorum answered", ctx do
      {metadata, id} = active_segment([ctx.primary, :b, :c], [ctx.primary], ["x"])
      {:ok, 1, _bytes} = ReplicationServer.seal(ctx.primary, id, 0)

      {healed, _log} = heal(ctx, metadata, live_brokers: fn -> [ctx.primary, :b, :c] end)
      assert Metadata.get_segment(healed, id).state == :active
    end

    test "a copy that failed does not vouch for a fenced primary", ctx do
      {metadata, id} = active_segment([ctx.primary, ctx.b, :c], [ctx.primary, ctx.b], ["x"])
      {:ok, 1, _bytes} = ReplicationServer.seal(ctx.primary, id, 0)
      :ok = ReplicationServer.fail_copy(ctx.b, id, :eio)

      {healed, _log} = heal(ctx, metadata, live_brokers: fn -> [ctx.primary, ctx.b, :c] end)
      assert Metadata.get_segment(healed, id).state == :active
    end

    test "a follower that ends past the fenced primary is not cut off: the segment is sealed at its end", ctx do
      {metadata, id} = active_segment(ctx.set, [ctx.primary], ["x"])
      {:ok, 1, _bytes} = ReplicationServer.seal(ctx.primary, id, 0)
      {:ok, 2} = ReplicationServer.follow(ctx.b, id, 0, records(["x", "y", "z"]))

      {healed, log} = heal(ctx, metadata)
      assert %{state: :sealed, length: 3, replica_set: [head | _]} = Metadata.get_segment(healed, id)
      assert head == ctx.b
      assert log =~ "(copy_past_fence)"
    end

    test "followers of a segment that only its roll has fenced so far stay writable", ctx do
      {metadata, id} = active_segment(ctx.set, ctx.set, ["x"])
      {:ok, 1, _bytes} = ReplicationServer.seal(ctx.primary, id, 0)

      {_healed, _log} = heal(ctx, metadata)
      for follower <- [ctx.b, ctx.c], do: assert(ReplicationServer.fenced_segments(follower, [{id, 0}]) == {:ok, %{}})
    end

    test "a follower fenced by a seal that landed while the pass ran fences nobody else", ctx do
      {metadata, id} = active_segment(ctx.set, ctx.set, ["x"])
      {:ok, 1, bytes} = ReplicationServer.seal(ctx.c, id, 0)
      segment = Metadata.get_segment(metadata, id)
      {sealed, :ok} = Metadata.apply(metadata, Metadata.seal_command(segment, 1, bytes, 0))
      reads = start_supervised!({Agent, fn -> 0 end}, id: :landed_reads)
      source = fn -> if Agent.get_and_update(reads, &{&1, &1 + 1}) == 0, do: metadata, else: sealed end

      heal(ctx, metadata, metadata_source: source)
      assert ReplicationServer.fenced_segments(ctx.b, [{id, 0}]) == {:ok, %{}}
    end
  end

  test "a non-leader ticks but skips healing (only the leader acts)" do
    a = start_broker()
    d = start_broker()
    {metadata, segment_id} = sealed_segment([a, :b, :c], a, ["x", "y"])
    {source, apply} = metadata_store(metadata)

    start_coordinator(
      live_brokers: fn -> [a, :b, d] end,
      metadata_source: source,
      apply_command: apply,
      interval: 15,
      leader?: fn -> false end
    )

    # not the membership leader → no healing happens; d never receives the segment
    refute eventually(fn -> read_values(d, segment_id) == ["x", "y"] end, 300)
  end

  defp eventually(check, remaining_ms \\ 2_000) do
    cond do
      check.() -> true
      remaining_ms <= 0 -> false
      true -> Process.sleep(15) && eventually(check, remaining_ms - 15)
    end
  end

  test "an unknown cast, info message or call is counted and survived" do
    a = start_broker()
    {metadata, _segment_id} = sealed_segment([a], a, ["x"])
    {source, apply} = metadata_store(metadata)

    coordinator =
      start_coordinator(
        live_brokers: fn -> [a] end,
        metadata_source: source,
        apply_command: apply,
        replication_factor: 1
      )

    UnknownMessages.assert_survives_unknown(coordinator, :heal, fn ->
      assert HealCoordinator.heal_now(coordinator) == %{below_min_domains: [], applied: [], failed: [], repaired: []}
    end)
  end

  describe "a broker that does not answer in time" do
    import ExUnit.CaptureLog

    # What a rolling upgrade showed: the broker's :metadata call outlasted its timeout while other nodes
    # restarted, and the exit took the coordinator down with it. A pass that cannot read the metadata is
    # skipped, and the coordinator keeps its place.
    defp timing_out, do: fn -> exit({:timeout, {GenServer, :call, [Malachi.LogBroker, :metadata, 5000]}}) end

    test "skips the pass, says why, and stays up" do
      coordinator =
        start_coordinator(live_brokers: fn -> [] end, metadata_source: timing_out(), apply_command: fn _ -> :ok end)

      log =
        capture_log(fn ->
          assert HealCoordinator.heal_now(coordinator) == %{
                   below_min_domains: [],
                   applied: [],
                   failed: [],
                   repaired: []
                 }
        end)

      assert log =~ "heal pass skipped: the metadata could not be read"
      assert Process.alive?(coordinator)
    end

    test "says so once while the broker stays busy, and again after a pass got through" do
      reads = :counters.new(1, [])
      busy = timing_out()

      source = fn ->
        :counters.add(reads, 1, 1)
        if :counters.get(reads, 1) == 3, do: Metadata.new(), else: busy.()
      end

      coordinator =
        start_coordinator(live_brokers: fn -> [] end, metadata_source: source, apply_command: fn _ -> :ok end)

      pass = fn -> capture_log(fn -> HealCoordinator.heal_now(coordinator) end) end

      assert pass.() =~ "heal pass skipped"
      refute pass.() =~ "heal pass skipped"
      refute pass.() =~ "heal pass skipped"
      assert pass.() =~ "heal pass skipped"
    end

    test "a command the broker does not answer stops the rest of them, says so once, and the coordinator stays up" do
      [primary, b] = [start_broker(), start_broker()]

      # Two orphaned fences, so the pass has two commands to hand over.
      metadata =
        Enum.reduce(["events", "more"], Metadata.new(), fn topic, meta ->
          {meta, {:ok, root}} = Metadata.apply(meta, {:create_topic, topic, 4})
          {meta, :ok} = Metadata.apply(meta, {:register_segment, root, {root, 0}, [primary, b, :c], 0})
          for r <- [primary, b], do: {:ok, _last} = ReplicationServer.follow(r, {root, 0}, 0, records(["x"]))
          {:ok, 1, _bytes} = ReplicationServer.seal(primary, {root, 0}, 0)
          meta
        end)

      test_pid = self()

      coordinator =
        start_coordinator(
          live_brokers: fn -> [primary, b, :c] end,
          metadata_source: fn -> metadata end,
          apply_command: fn command ->
            send(test_pid, {:handed, command})
            exit({:timeout, {GenServer, :call, [Malachi.LogBroker, {:apply_heal, [command]}, 5000]}})
          end,
          probe_timeout: 500
        )

      log =
        capture_log(fn ->
          assert %{applied: [_, _]} = HealCoordinator.heal_now(coordinator)
          assert %{applied: [_, _]} = HealCoordinator.heal_now(coordinator)
        end)

      assert_received {:handed, _first}
      assert_received {:handed, _again}
      refute_received {:handed, _third}
      assert length(String.split(log, "heal pass: no answer to a heal command")) == 2
      assert Process.alive?(coordinator)
    end

    test "a seal whose read-back times out is neither counted nor reported, and the coordinator stays up" do
      [primary, b] = [start_broker(), start_broker()]
      {metadata, segment_id} = active_segment([primary, b, :c], [primary, b], ["x"])
      {source, apply} = metadata_store(metadata)
      {:ok, 1, _bytes} = ReplicationServer.seal(primary, segment_id, 0)

      coordinator =
        start_coordinator(
          live_brokers: fn -> [primary, b, :c] end,
          # the pass's read and its re-read after the fence probe answer; the read-back after the seal does not
          metadata_source: answers(source, 2),
          apply_command: apply,
          probe_timeout: 500
        )

      log =
        capture_log(fn ->
          assert [{:seal_segment, ^segment_id, 1, _bytes, _stored, _at, [], :none}] =
                   HealCoordinator.heal_now(coordinator).applied
        end)

      assert Metadata.get_segment(source.(), segment_id).state == :sealed
      refute log =~ "reconciled 1 segment"
      refute log =~ "could not record the seal"
      assert Process.alive?(coordinator)
    end

    test "an orphan whose re-read after the fence probe times out is left for the next pass" do
      [primary, b] = [start_broker(), start_broker()]
      {metadata, segment_id} = active_segment([primary, b, :c], [primary, b], ["x"])
      {source, apply} = metadata_store(metadata)
      {:ok, 1, _bytes} = ReplicationServer.seal(primary, segment_id, 0)

      coordinator =
        start_coordinator(
          live_brokers: fn -> [primary, b, :c] end,
          metadata_source: answers_once(source),
          apply_command: apply,
          probe_timeout: 500
        )

      log = capture_log(fn -> assert HealCoordinator.heal_now(coordinator).applied == [] end)

      # nothing sealed on a read the pass could not repeat, and nothing said: the next pass probes again
      assert Metadata.get_segment(source.(), segment_id).state == :active
      refute log =~ "reconciled"
      refute log =~ "could not record the seal"
      assert Process.alive?(coordinator)
    end

    test "a replaced copy whose read-back times out is kept, and the coordinator stays up" do
      {b, b_dir} = start_broker_at(store: FaultySegmentStore)
      [a, c, d] = [start_broker(), start_broker(), start_broker()]
      {metadata, segment_id} = sealed_on([b, a, c], ["x", "y", "z"])
      {source, apply} = metadata_store(metadata)
      fail_copy!(b, b_dir, segment_id, 3)
      test_pid = self()

      coordinator =
        start_coordinator(
          live_brokers: fn -> [a, b, c, d] end,
          metadata_source: answers_once(source),
          apply_command: apply,
          discard_copy: fn replica, id -> send(test_pid, {:discarded, replica, id}) end
        )

      capture_log(fn ->
        assert [{:set_segment_replicas, ^segment_id, _new_set}] = HealCoordinator.heal_now(coordinator).applied
      end)

      refute_received {:discarded, _replica, _segment_id}
      assert ReplicationServer.failed_segments(b, [segment_id]) == {:ok, MapSet.new([segment_id])}
      assert Process.alive?(coordinator)
    end
  end

  describe "the order commands reach the control plane" do
    test "a failover seal goes before a heal command, so a heal the broker does not answer cannot hold it back" do
      # The pass has already fenced the followers of the segment it fails over, and nothing plans that seal
      # again once its primary is back. A heal command is planned again every pass, so it is the one to wait.
      [a, d, f1, f2] = [start_broker(), start_broker(), start_broker(), start_broker()]
      {sealed, healed_id} = sealed_segment([a, :b, :c], a, ["x"])
      {metadata, {:ok, root}} = Metadata.apply(sealed, {:create_topic, "more", 4})
      failed_over = {root, 0}
      {metadata, :ok} = Metadata.apply(metadata, {:register_segment, root, failed_over, [:gone, f1, f2], 0})
      for follower <- [f1, f2], do: {:ok, _last} = ReplicationServer.follow(follower, failed_over, 0, records(["y"]))
      test_pid = self()

      coordinator =
        start_coordinator(
          live_brokers: fn -> [a, :b, d, f1, f2] end,
          metadata_source: fn -> metadata end,
          apply_command: fn command ->
            send(test_pid, {:handed, command})
            exit({:timeout, {GenServer, :call, [Malachi.LogBroker, {:apply_heal, [command]}, 5000]}})
          end,
          probe_timeout: 500
        )

      ExUnit.CaptureLog.capture_log(fn ->
        applied = HealCoordinator.heal_now(coordinator).applied
        assert Enum.any?(applied, &match?({:set_segment_replicas, ^healed_id, _set}, &1))
        assert Enum.any?(applied, &match?({:seal_segment, ^failed_over, _length, _bytes, _stored, _at, [], :none}, &1))
      end)

      assert_received {:handed, {:seal_segment, ^failed_over, _length, _bytes, _stored, _at, [], :none}}
      refute_received {:handed, _next}
    end

    test "an orphan seal goes before a heal command too" do
      # Planned again every pass while its primary stays fenced, so this only saves a pass; but a range that
      # refuses every write until then is what the orphan pass exists to end.
      [a, d, primary] = [start_broker(), start_broker(), start_broker()]
      {sealed, healed_id} = sealed_segment([a, :b, :c], a, ["x"])
      {metadata, {:ok, root}} = Metadata.apply(sealed, {:create_topic, "more", 4})
      orphan = {root, 0}
      {metadata, :ok} = Metadata.apply(metadata, {:register_segment, root, orphan, [primary, :b], 0})
      {:ok, _last} = ReplicationServer.follow(primary, orphan, 0, records(["y"]))
      {:ok, 1, _bytes} = ReplicationServer.seal(primary, orphan, 0)
      test_pid = self()

      coordinator =
        start_coordinator(
          live_brokers: fn -> [a, :b, d, primary] end,
          metadata_source: fn -> metadata end,
          apply_command: fn command ->
            send(test_pid, {:handed, command})
            exit({:timeout, {GenServer, :call, [Malachi.LogBroker, {:apply_heal, [command]}, 5000]}})
          end,
          probe_timeout: 500
        )

      ExUnit.CaptureLog.capture_log(fn ->
        applied = HealCoordinator.heal_now(coordinator).applied
        assert Enum.any?(applied, &match?({:set_segment_replicas, ^healed_id, _set}, &1))
        assert Enum.any?(applied, &match?({:seal_segment, ^orphan, _length, _bytes, _stored, _at, [], :none}, &1))
      end)

      assert_received {:handed, {:seal_segment, ^orphan, _length, _bytes, _stored, _at, [], :none}}
      refute_received {:handed, _next}
    end
  end

  # Answers the pass's first read from `source`, then times out like a broker busy with a restarting peer.
  defp answers_once(source), do: answers(source, 1)

  # A source that answers its first `times` reads and then times out, as the node-wide coordinator's call to
  # a busy broker does.
  defp answers(source, times) do
    {:ok, reads} = Agent.start_link(fn -> 0 end)

    fn ->
      if Agent.get_and_update(reads, &{&1, &1 + 1}) < times,
        do: source.(),
        else: exit({:timeout, {GenServer, :call, [Malachi.LogBroker, :metadata, 5000]}})
    end
  end

  describe "healed sets below :min_domains" do
    # `count` topics with one sealed segment each over `[source, :gone]`, all seeded on `source`.
    defp segments_to_heal(source, count) do
      Enum.reduce(1..count, {Metadata.new(), []}, fn n, {metadata, ids} ->
        {metadata, {:ok, root}} = Metadata.apply(metadata, {:create_topic, "t#{n}", 4})
        segment_id = {root, 0}
        {metadata, :ok} = Metadata.apply(metadata, {:register_segment, root, segment_id, [source, :gone], 0})
        {metadata, :ok} = Metadata.apply(metadata, {:seal_segment, segment_id, 1, 0, 0})
        {:ok, _last} = ReplicationServer.replicate(source, segment_id, [source], 0, records(["x"]))
        {metadata, [segment_id | ids]}
      end)
      |> then(fn {metadata, ids} -> {metadata, Enum.sort(ids)} end)
    end

    test "one warning per pass names how many and at most ten of them, and heal_now hands them back" do
      source = start_broker()
      spare = start_broker()
      {metadata, segment_ids} = segments_to_heal(source, 11)
      {metadata_source, apply} = metadata_store(metadata)

      # two brokers can never span three domains, so every healed set is below the target, and still applied
      coordinator =
        start_coordinator(
          live_brokers: fn -> [source, spare] end,
          metadata_source: metadata_source,
          apply_command: apply,
          replication_factor: 2,
          heal_opts: [min_domains: 3]
        )

      {result, log} = ExUnit.CaptureLog.with_log(fn -> HealCoordinator.heal_now(coordinator) end)

      assert Enum.sort(result.below_min_domains) == segment_ids
      assert length(result.applied) == 11

      [line] = log |> String.split("\n") |> Enum.filter(&(&1 =~ "fewer than the minimum failure domains"))

      assert line =~
               "the healing pass planned 11 heal command(s) whose replica set spans fewer than the minimum failure domains"

      sample = Enum.take(result.below_min_domains, 10)
      assert line =~ "(first: #{inspect(sample)})"
      refute line =~ inspect(List.last(result.below_min_domains))

      # healed, so the next pass has nothing to report
      {again, log} = ExUnit.CaptureLog.with_log(fn -> HealCoordinator.heal_now(coordinator) end)
      assert again.below_min_domains == []
      refute log =~ "fewer than the minimum failure domains"
    end
  end

  describe "a membership server that does not answer in time" do
    import ExUnit.CaptureLog

    @membership_skip "heal pass skipped: the membership server did not answer with the live brokers"

    # What the rolling upgrade drill showed, on an OLD build and on a build of this tree alike: the membership
    # server's :alive_members call outlasted its timeout while a peer left or rejoined, and the exit took the
    # coordinator down. A real call to a process that never answers, so the exit has the shape production sees.
    defp silent_membership do
      pid = spawn(fn -> receive do: (:stop -> :ok) end)
      on_exit(fn -> send(pid, :stop) end)
      pid
    end

    defp asking(membership, test_pid) do
      fn ->
        send(test_pid, :asked_membership)
        GenServer.call(membership, :alive_members, 50)
      end
    end

    defp count(log, fragment), do: length(String.split(log, fragment)) - 1

    test "the periodic tick skips its pass and the coordinator stays up across ticks" do
      test_pid = self()

      log =
        capture_log(fn ->
          coordinator =
            start_coordinator(
              interval: 20,
              live_brokers: asking(silent_membership(), test_pid),
              metadata_source: fn -> Metadata.new() end,
              apply_command: fn _ -> :ok end
            )

          ref = Process.monitor(coordinator)

          for _tick <- 1..3, do: assert_receive(:asked_membership, 1_000)

          refute_receive {:DOWN, ^ref, :process, _pid, _reason}, 100
          assert Process.alive?(coordinator)
        end)

      assert count(log, @membership_skip) == 1
    end

    test "a skipped pass probes, fences, applies and settles nothing" do
      a = start_broker()
      # Under-replicated: a pass that read the live set would plan a heal command for it.
      {metadata, _segment_id} = sealed_segment([a, :b, :c], a, ["x", "y", "z"])
      test_pid = self()
      # Reports the call to the test, then answers as the seam would.
      told = fn message, answer ->
        send(test_pid, message)
        answer
      end

      coordinator =
        start_coordinator(
          live_brokers: asking(silent_membership(), test_pid),
          metadata_source: fn -> metadata end,
          apply_command: fn _command -> told.(:applied, :ok) end,
          probe: fn _replica, _segment_id, _base -> told.(:probed, :error) end,
          fence: fn _replica, _segment_id, _base -> told.(:fenced, :error) end,
          seal_state: fn _replica, _segments -> told.(:seal_state, %{}) end,
          failed_state: fn _replica, _segment_ids -> told.(:failed_state, MapSet.new()) end,
          settle_copy: fn _replica, _segment_id, _base, _end -> told.(:settled, :error) end
        )

      capture_log(fn ->
        assert HealCoordinator.heal_now(coordinator) == %{below_min_domains: [], applied: [], failed: [], repaired: []}
      end)

      assert_received :asked_membership

      for seam <- [:applied, :probed, :fenced, :seal_state, :failed_state, :settled] do
        refute_received ^seam, "the #{seam} seam was called by a pass that could not read the live brokers"
      end
    end

    test "says so once while the server stays silent, runs again once it answers, and says so again after" do
      a = start_broker()
      d = start_broker()
      {metadata, segment_id} = sealed_segment([a, :b, :c], a, ["x", "y", "z"])
      {source, apply} = metadata_store(metadata)
      silent = silent_membership()
      {:ok, answering} = start_supervised({Agent, fn -> false end}, id: :membership_answers)

      live = fn ->
        if Agent.get(answering, & &1), do: [a, :b, d], else: GenServer.call(silent, :alive_members, 50)
      end

      coordinator = start_coordinator(live_brokers: live, metadata_source: source, apply_command: apply)
      pass = fn -> capture_log(fn -> HealCoordinator.heal_now(coordinator) end) end

      assert pass.() =~ @membership_skip
      refute pass.() =~ @membership_skip

      Agent.update(answering, fn _ -> true end)
      refute pass.() =~ @membership_skip
      assert Metadata.get_segment(source.(), segment_id).replica_set |> Enum.sort() == Enum.sort([a, :b, d])
      assert read_values(d, segment_id) == ["x", "y", "z"]

      # The pass that got through cleared the recorded cause (`apply_commands/2` resumes even when it has
      # nothing to hand over), so the next silence is reported again rather than taken as already said.
      Agent.update(answering, fn _ -> false end)
      assert pass.() =~ @membership_skip
      assert Process.alive?(coordinator)
    end

    test "a metadata read and a membership read that fail one after the other are each reported" do
      busy_broker = fn -> exit({:timeout, {GenServer, :call, [Malachi.LogBroker, :metadata, 5000]}}) end
      {:ok, broker_busy} = start_supervised({Agent, fn -> true end}, id: :broker_busy)

      source = fn ->
        if Agent.get(broker_busy, & &1), do: busy_broker.(), else: Metadata.new()
      end

      coordinator =
        start_coordinator(
          live_brokers: asking(silent_membership(), self()),
          metadata_source: source,
          apply_command: fn _ -> :ok end
        )

      log =
        capture_log(fn ->
          HealCoordinator.heal_now(coordinator)
          Agent.update(broker_busy, fn _ -> false end)
          HealCoordinator.heal_now(coordinator)
        end)

      assert count(log, "heal pass skipped: the metadata could not be read") == 1
      assert count(log, @membership_skip) == 1
      assert Process.alive?(coordinator)
    end

    test "the OTP guarantee the skip rests on: an answer after the timeout never reaches the coordinator" do
      # Not a guard of the skip itself: any change that catches the exit passes this. It records what catching
      # the exit relies on, that GenServer.call drops a reply arriving after its timeout (a call is made through
      # an alias, deactivated on timeout), so a skipped pass leaves no stray reply for the coordinator to log
      # as an unknown message. Answers every call, but only after the caller's 50 ms are up.
      late =
        spawn(fn ->
          receive do
            {:"$gen_call", from, :alive_members} ->
              Process.sleep(100)
              GenServer.reply(from, [])
              receive do: (:stop -> :ok)
          end
        end)

      on_exit(fn -> send(late, :stop) end)

      coordinator =
        start_coordinator(
          live_brokers: fn -> GenServer.call(late, :alive_members, 50) end,
          metadata_source: fn -> Metadata.new() end,
          apply_command: fn _ -> :ok end
        )

      capture_log(fn -> HealCoordinator.heal_now(coordinator) end)

      # Past the late answer, then synchronised with the coordinator's mailbox.
      {drops, _log} = UnknownMessages.drops(coordinator, fn -> Process.sleep(150) end)
      assert drops == []
      assert Process.alive?(coordinator)
    end
  end

  describe "what a pass says while the cluster is short of a broker" do
    # Rendered in the locale the test runs in, so the assertions hold whichever one it is.
    defp t(key, bindings), do: Malachi.I18n.t(key, bindings)

    defp pass_log(coordinator), do: ExUnit.CaptureLog.capture_log(fn -> HealCoordinator.heal_now(coordinator) end)

    # The summary's fixed head, up to the live set, which is the first value in it.
    defp summary_head(label),
      do: t(:heal_pass_during_outage, label: label, live: "LIVE") |> String.split("LIVE") |> hd()

    test "a healthy cluster logs nothing, and a pass with every expected broker live is healthy" do
      a = start_broker()
      {metadata, _segment_id} = active_segment([a], [a], ["x"])
      {source, apply} = metadata_store(metadata)

      coordinator =
        start_coordinator(
          live_brokers: fn -> [a] end,
          expected_brokers: fn -> [a] end,
          metadata_source: source,
          apply_command: apply
        )

      refute pass_log(coordinator) =~ summary_head("node-wide")
    end

    test "with a broker missing and no candidate, the pass still says what it saw" do
      # The case a silent healer hid: the view has not lost the broker the client cannot reach, or the
      # segment the client writes to is not here. Either way the pass names its live set and its counts.
      a = start_broker()
      {metadata, _segment_id} = active_segment([a], [a], ["x"])
      {source, apply} = metadata_store(metadata)

      coordinator =
        start_coordinator(
          live_brokers: fn -> [a] end,
          expected_brokers: fn -> [a, :gone] end,
          metadata_source: source,
          apply_command: apply,
          label: ":malachi_log_vn_1"
        )

      log = pass_log(coordinator)
      assert log =~ summary_head(":malachi_log_vn_1")

      assert log =~
               t(:heal_pass_during_outage,
                 label: ":malachi_log_vn_1",
                 live: inspect([a]),
                 active: 1,
                 primary_down: 0,
                 candidates: 0,
                 sealed: 0,
                 ms: "MS"
               )
               |> String.split("MS")
               |> hd()

      refute log =~
               t(:heal_failover_candidate, segment_id: "SEG", reason: "", replicas: "", outcome: "")
               |> String.split("SEG")
               |> hd()
    end

    test "a candidate below the seal quorum names why each replica gave no answer" do
      b = start_broker()
      {metadata, segment_id} = active_segment([:gone, b, :silent], [b], ["x"])
      {source, apply} = metadata_store(metadata)

      probe = fn
        :silent, _id, _base ->
          {:error, :timeout}

        replica, id, base ->
          with {:ok, e, bytes} <- ReplicationServer.durable_stats(replica, id, base, 500), do: {e, bytes}
      end

      coordinator =
        start_coordinator(
          live_brokers: fn -> [b, :silent] end,
          metadata_source: source,
          apply_command: apply,
          probe: probe
        )

      log = pass_log(coordinator)

      assert log =~
               t(:heal_failover_candidate,
                 segment_id: inspect(segment_id),
                 reason: :primary_dead,
                 replicas: inspect([{:gone, :not_live}, {b, {:end_offset, 1}}, {:silent, {:error, :timeout}}]),
                 outcome: :below_quorum
               )

      assert log =~ summary_head("node-wide")
      assert Metadata.get_segment(source.(), segment_id).state == :active
    end

    test "the default probe keeps the reason a replica could not be asked" do
      b = start_broker()
      nobody = {:no_replication_server_here, node()}
      {metadata, segment_id} = active_segment([:gone, b, nobody], [b], ["x"])
      {source, apply} = metadata_store(metadata)

      coordinator =
        start_coordinator(
          live_brokers: fn -> [b, nobody] end,
          metadata_source: source,
          apply_command: apply,
          probe_timeout: 500
        )

      log = pass_log(coordinator)
      assert log =~ inspect({node(), {:error, :unreachable}})
      assert log =~ inspect(segment_id)
    end

    test "a survivor the view has lost and that does not answer the absent probe is not_live" do
      b = start_broker()
      c = start_broker()
      {metadata, segment_id} = active_segment([:gone, b, c], [b, c], ["x"])
      {source, apply} = metadata_store(metadata)

      # c answers measurements but the one-off probe asking whether it is really gone does not reach it.
      probe = fn
        ^c, _id, _base ->
          {:error, :unreachable}

        replica, id, base ->
          with {:ok, e, bytes} <- ReplicationServer.durable_stats(replica, id, base, 500), do: {e, bytes}
      end

      coordinator =
        start_coordinator(live_brokers: fn -> [b] end, metadata_source: source, apply_command: apply, probe: probe)

      log = pass_log(coordinator)

      assert log =~
               t(:heal_failover_candidate,
                 segment_id: inspect(segment_id),
                 reason: :primary_dead,
                 replicas: inspect([{:gone, :not_live}, {b, {:end_offset, 1}}, {c, :not_live}]),
                 outcome: :below_quorum
               )
    end

    test "a candidate that reaches the quorum is sealed, and the seal handed over is said with its head" do
      b = start_broker()
      c = start_broker()
      {metadata, segment_id} = active_segment([:gone, b, c], [b, c], ["x", "y"])
      {source, apply} = metadata_store(metadata)

      coordinator =
        start_coordinator(live_brokers: fn -> [b, c] end, metadata_source: source, apply_command: apply)

      log = pass_log(coordinator)

      assert log =~
               t(:heal_failover_candidate,
                 segment_id: inspect(segment_id),
                 reason: :primary_dead,
                 replicas: inspect([{:gone, :not_live}, {b, {:end_offset, 2}}, {c, {:end_offset, 2}}]),
                 outcome: :will_seal
               )

      head = hd(Metadata.get_segment(source.(), segment_id).replica_set)

      assert log =~
               t(:heal_failover_sealed,
                 segment_id: inspect(segment_id),
                 length: 2,
                 head: inspect(head),
                 applied: :heal_commands_applied
               )

      assert Metadata.get_segment(source.(), segment_id).state == :sealed
    end

    test "a seal the control plane refuses is said as refused" do
      b = start_broker()
      c = start_broker()
      {metadata, segment_id} = active_segment([:gone, b, c], [b, c], ["x"])
      {source, _apply} = metadata_store(metadata)

      coordinator =
        start_coordinator(
          live_brokers: fn -> [b, c] end,
          metadata_source: source,
          apply_command: fn _command -> {:error, :not_leader} end
        )

      log = pass_log(coordinator)
      assert log =~ "#{inspect(segment_id)}"
      assert log =~ ~r/#{Regex.escape(inspect(segment_id))}[^\n]*heal_commands_refused/
    end

    test "past ten candidates, the rest are counted on one line" do
      b = start_broker()
      c = start_broker()

      metadata =
        Enum.reduce(1..12, Metadata.new(), fn n, meta ->
          {meta, {:ok, range}} = Metadata.apply(meta, {:create_topic, "t#{n}", 4})
          {meta, :ok} = Metadata.apply(meta, {:register_segment, range, {range, 0}, [:gone, b, c], 0})
          meta
        end)

      {source, _apply} = metadata_store(metadata)

      # Nothing answers, so nothing is fenced or sealed: the pass only describes.
      coordinator =
        start_coordinator(
          live_brokers: fn -> [b, c] end,
          metadata_source: source,
          apply_command: fn _command -> :ok end,
          probe: fn _replica, _id, _base -> {:error, :timeout} end
        )

      log = pass_log(coordinator)

      candidate_head =
        t(:heal_failover_candidate, segment_id: "SEG", reason: "", replicas: "", outcome: "")
        |> String.split("SEG")
        |> hd()

      assert length(String.split(log, candidate_head)) - 1 == 10
      assert log =~ t(:heal_failover_candidates_more, count: 2)
    end

    test "while short of a broker, every skipped pass says so, not only the first" do
      a = start_broker()
      {metadata, _segment_id} = active_segment([a], [a], ["x"])
      {source, apply} = metadata_store(metadata)
      {:ok, flag} = Agent.start_link(fn -> :ok end)

      metadata_source = fn ->
        case Agent.get(flag, & &1) do
          :ok -> source.()
          :fail -> exit(:timeout)
        end
      end

      coordinator =
        start_coordinator(
          live_brokers: fn -> [a] end,
          expected_brokers: fn -> [a, :gone] end,
          metadata_source: metadata_source,
          apply_command: apply
        )

      assert pass_log(coordinator) =~ summary_head("node-wide")
      Agent.update(flag, fn _ -> :fail end)

      skipped_head =
        t(:heal_pass_skipped_during_outage, label: "node-wide", skip: :heal_metadata_unavailable, reason: "R", ms: 0)
        |> String.split("R")
        |> hd()

      assert pass_log(coordinator) =~ skipped_head
      assert pass_log(coordinator) =~ skipped_head
    end

    test "a skipped pass outside an outage adds nothing to the usual warning" do
      coordinator =
        start_coordinator(
          live_brokers: fn -> [] end,
          metadata_source: fn -> exit(:timeout) end,
          apply_command: fn _ -> :ok end
        )

      log = pass_log(coordinator)

      refute log =~
               t(:heal_pass_skipped_during_outage, label: "node-wide", skip: "", reason: "", ms: "")
               |> String.split(":")
               |> hd()
    end
  end

  describe "the stalled-follower pass" do
    # A topic whose last records were written while `behind` was down, and that nothing writes to since.
    defp quiet_topic(format) do
      [primary, other, behind] = set = [start_broker(), start_broker(), start_broker()]
      {metadata, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "quiet", 1})
      id = {root, 0}
      {metadata, :ok} = Metadata.apply(metadata, {:register_segment, root, id, set, 0, format})
      {:ok, 1} = ReplicationServer.replicate(primary, id, [primary, other], 0, records(["a", "b"]), format)
      {source, apply} = metadata_store(metadata)
      %{set: set, primary: primary, behind: behind, id: id, source: source, apply: apply}
    end

    defp quiet_coordinator(ctx, opts \\ []) do
      defaults = [live_brokers: fn -> ctx.set end, metadata_source: ctx.source, apply_command: ctx.apply]
      start_coordinator(Keyword.merge(defaults, opts))
    end

    defp await(check, left \\ 200) do
      check.() or (left > 0 and (Process.sleep(10) || await(check, left - 1)))
    end

    for format <- [:record, :batch] do
      test "a copy missing from a follower of an idle #{format} segment comes back within two passes" do
        ctx = quiet_topic(unquote(format))
        coordinator = quiet_coordinator(ctx)

        HealCoordinator.heal_now(coordinator)
        assert ReplicationServer.copy_ends(ctx.behind, [ctx.id]) == {:ok, %{ctx.id => :unopened}}

        log = ExUnit.CaptureLog.capture_log(fn -> HealCoordinator.heal_now(coordinator) end)
        assert log =~ "behind its primary at 2" or log =~ "atrás do primário em 2"
        assert await(fn -> read_values(ctx.behind, ctx.id) == ["a", "b"] end)

        HealCoordinator.heal_now(coordinator)
        assert :sys.get_state(coordinator).followers_behind == %{}
      end
    end

    test "a replica whose latch was not read is not asked, and one that is gone ends nothing" do
      ctx = quiet_topic(:record)
      test = self()

      ends = fn replica, ids ->
        send(test, {:asked, replica})
        Map.new(ids, &{&1, 1})
      end

      failed_state = fn replica, _ids -> if replica == ctx.behind, do: :unknown, else: MapSet.new() end
      HealCoordinator.heal_now(quiet_coordinator(ctx, copy_ends: ends, failed_state: failed_state))
      primary = ctx.primary
      behind = ctx.behind
      assert_received {:asked, ^primary}
      refute_received {:asked, ^behind}

      # alive in the view and not answering: nothing is learned of it, and the pass goes on
      gone =
        quiet_coordinator(ctx,
          live_brokers: fn -> [ctx.primary, :nowhere] end,
          failed_state: fn _, _ -> MapSet.new() end
        )

      assert %{failed: []} = HealCoordinator.heal_now(gone)
    end
  end
end
