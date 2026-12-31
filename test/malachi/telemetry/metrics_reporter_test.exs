defmodule Malachi.Telemetry.MetricsReporterTest do
  # The default reporter is attached at boot (Metrics.init), so emitting a telemetry event folds into the
  # ETS Metrics counters that get_system_metrics/0 (and the Prometheus endpoint) expose. async: false:
  # it reads the shared, process-global metrics counters.
  use ExUnit.Case, async: false

  alias Malachi.Metrics
  alias Malachi.Telemetry
  alias Malachi.Test.UnknownMessages
  alias Malachi.UnexpectedMessage

  test "hot-path telemetry events increment the operation counters" do
    before = Metrics.get_system_metrics().operations

    Telemetry.produce("t", 5, 100)
    Telemetry.consume("t", 3)
    Telemetry.auth(:ok)
    Telemetry.auth(:error)
    Telemetry.replication_commit(5, :ok)
    Telemetry.replication_commit(2, :no_quorum)

    ops = Metrics.get_system_metrics().operations

    # records/bytes counters advance by the measurement; auth/replication by one per event
    assert ops.records_produced == before.records_produced + 5
    assert ops.bytes_produced == before.bytes_produced + 100
    assert ops.records_consumed == before.records_consumed + 3
    assert ops.auth_ok == before.auth_ok + 1
    assert ops.auth_error == before.auth_error + 1
    assert ops.replication_ok == before.replication_ok + 1
    assert ops.replication_no_quorum == before.replication_no_quorum + 1
  end

  test "producer stream events are counted per event, and the open count is the directory's" do
    before = Metrics.get_system_metrics().operations

    Telemetry.producer_stream(:opened, "t")
    Telemetry.producer_stream(:opened, "t")
    Telemetry.producer_stream(:closed, "t")
    Telemetry.producer_stream(:moved, "t")

    ops = Metrics.get_system_metrics().operations
    assert ops.producer_streams_opened == before.producer_streams_opened + 2
    assert ops.producer_streams_closed == before.producer_streams_closed + 1
    assert ops.producer_streams_moved == before.producer_streams_moved + 1
    # the events do not move the gauge: only a connection holding a stream does
    # this process holds a stream until it exits, which clears it
    :ok = Malachi.ProducerDirectory.track()
    assert Metrics.get_system_metrics().operations.producer_streams_open >= 1
  end

  test "an integrity failure increments the counter for its reason" do
    before = Metrics.get_system_metrics().operations
    verdict = %{reason: :bad_crc, position: 128, unreadable_bytes: 64, sealed?: true}

    Telemetry.storage_integrity(verdict, {{"events", 0}, 0}, :recover)

    ops = Metrics.get_system_metrics().operations
    assert ops.integrity_bad_crc == before.integrity_bad_crc + 1
    assert ops.integrity_bad_magic == before.integrity_bad_magic
    assert ops.integrity_incomplete == before.integrity_incomplete
  end

  test "a torn tail on an ACTIVE segment is not counted as damage, but on a sealed one it is" do
    # Recovering past unacknowledged bytes after a crash is routine, and ReplicationServer logs it as
    # the cost of the crash rather than as an alarm. This counter is the series an operator alerts on,
    # so counting a restart there would make an ordinary reboot look like corruption at rest.
    before = Metrics.get_system_metrics().operations
    torn_tail = %{reason: :incomplete, position: 128, unreadable_bytes: 64, sealed?: false}

    Telemetry.storage_integrity(torn_tail, {{"events", 0}, 0}, :recover)

    assert Metrics.get_system_metrics().operations.integrity_incomplete == before.integrity_incomplete

    # the same reason on an immutable copy is corruption at rest, and stays counted
    Telemetry.storage_integrity(%{torn_tail | sealed?: true}, {{"events", 0}, 0}, :scrub)

    assert Metrics.get_system_metrics().operations.integrity_incomplete == before.integrity_incomplete + 1

    # so is rot on an active segment: only the torn TAIL is expected after a crash
    Telemetry.storage_integrity(%{torn_tail | reason: :bad_crc}, {{"events", 0}, 0}, :recover)

    assert Metrics.get_system_metrics().operations.integrity_bad_crc == before.integrity_bad_crc + 1
  end

  test "a scrub pass exports what it could not repair, not only what it fixed" do
    # A non-zero failure counter says something is damaged; only this says whether the cluster healed
    # it. On a single node, with no replica to repair from, it is every finding there is.
    before = Metrics.get_system_metrics().operations

    Telemetry.scrub_pass(10, 2, 1, 1)

    ops = Metrics.get_system_metrics().operations
    assert ops.scrub_segments_verified == before.scrub_segments_verified + 10
    assert ops.scrub_segments_repaired == before.scrub_segments_repaired + 1
    assert ops.scrub_segments_unrepairable == before.scrub_segments_unrepairable + 1
  end

  test "a storage failure is counted by reason, with an unfamiliar reason under other" do
    # Buckets rather than the raw reason, because a Prometheus label has to come from a closed set: a new
    # POSIX reason must land somewhere an alert already watches, not in a series nobody created.
    before = Metrics.get_system_metrics().operations
    segment = {{"events", 0}, 0}

    Telemetry.storage_failure(segment, :enospc)
    Telemetry.storage_failure(segment, :enospc)
    Telemetry.storage_failure(segment, :eio)
    Telemetry.storage_failure(segment, :eacces)
    Telemetry.storage_failure(segment, :einval)

    ops = Metrics.get_system_metrics().operations
    assert ops.storage_failure_enospc == before.storage_failure_enospc + 2
    assert ops.storage_failure_eio == before.storage_failure_eio + 1
    assert ops.storage_failure_eacces == before.storage_failure_eacces + 1
    assert ops.storage_failure_other == before.storage_failure_other + 1
  end

  test "a seal that declared offsets lost counts the segment and its offsets, exact and ceiling apart" do
    before = Metrics.get_system_metrics().operations

    Telemetry.sealed_with_loss({{"events", 0}, 0}, 3, 0)
    Telemetry.sealed_with_loss({{"events", 1}, 0}, 1, 500)

    ops = Metrics.get_system_metrics().operations
    assert ops.segments_sealed_with_loss == before.segments_sealed_with_loss + 2
    assert ops.offsets_lost_exact == before.offsets_lost_exact + 4
    assert ops.offsets_lost_upper == before.offsets_lost_upper + 500
  end

  test "an orphaned fence and its reconciliation are counted as a pair" do
    # A fence whose control-plane seal failed closes a range to writes until something reconciles it.
    # The detection alone says a split hit an `ra` error, which is survivable; it is detections that
    # nothing reconciles that mean a range is stuck, and only both counters together can say so.
    before = Metrics.get_system_metrics().operations

    Telemetry.orphaned_fence({{"events", 0}, 0}, :ra_timeout)

    assert Metrics.get_system_metrics().operations.orphaned_fences == before.orphaned_fences + 1
    assert Metrics.get_system_metrics().operations.fences_reconciled == before.fences_reconciled

    # A pass reconciles more than one segment at a time, so this counter advances by the measurement.
    Telemetry.fence_reconciled(2)

    assert Metrics.get_system_metrics().operations.fences_reconciled == before.fences_reconciled + 2
  end

  test "settling a sealed copy is counted by outcome, and only a trim counts records" do
    # The two outcomes are different events: a copy that only gained a fence marker is routine, and a
    # copy that gave up records was holding data its segment's seal excludes. Sharing a counter would
    # bury the second in the first on the one pass that touches every copy in the cluster.
    before = Metrics.get_system_metrics().operations

    Telemetry.sealed_copies_settled(:fenced, 7, 0)

    assert Metrics.get_system_metrics().operations.sealed_copies_fenced == before.sealed_copies_fenced + 7
    assert Metrics.get_system_metrics().operations.sealed_records_dropped == before.sealed_records_dropped

    Telemetry.sealed_copies_settled(:trimmed, 2, 3)

    assert Metrics.get_system_metrics().operations.sealed_copies_trimmed == before.sealed_copies_trimmed + 2
    assert Metrics.get_system_metrics().operations.sealed_records_dropped == before.sealed_records_dropped + 3

    Telemetry.sealed_copies_settled(:failed, 1, 0)

    assert Metrics.get_system_metrics().operations.sealed_copies_unsettled == before.sealed_copies_unsettled + 1

    Telemetry.sealed_copies_settled(:recorded_size_below, 4, 0)

    assert Metrics.get_system_metrics().operations.sealed_copies_recorded_below ==
             before.sealed_copies_recorded_below + 4
  end

  test "a degraded reconcile lands on the counter for its reason" do
    # The broker emits this from its own loop when a reconcile does not complete. It is the only signal
    # that the node is serving from a view that is no longer being refreshed.
    before = degraded_counts()

    Telemetry.reconcile_degraded(:skipped)
    Telemetry.reconcile_degraded(:timeout)

    now = degraded_counts()

    assert now.skipped == before.skipped + 1
    assert now.timeout == before.timeout + 1
    assert now.down == before.down
  end

  defp degraded_counts do
    Metrics.get_system_metrics().operations.reconcile_degraded
    |> Map.new(fn %{reason: reason, count: count} -> {reason, count} end)
  end

  describe "storage flush" do
    # Flushes in (edge_lo, edge_hi]: the band between two exported edges, read off the cumulative buckets.
    defp flushes_between(edge_lo, edge_hi) do
      buckets = Map.new(Metrics.storage_flush_histogram().buckets)
      buckets[edge_hi] - buckets[edge_lo]
    end

    test "a flush event advances the count, sum and durability totals" do
      before = Metrics.storage_flush_histogram()

      Telemetry.storage_flush(1500, 4096, 10, "segment-0", "/tmp/seg")
      Telemetry.storage_flush(2500, 2048, 5, "segment-0", "/tmp/seg")

      after_flushes = Metrics.storage_flush_histogram()
      assert after_flushes.count == before.count + 2
      assert after_flushes.sum_us == before.sum_us + 4000
      assert after_flushes.bytes == before.bytes + 6144
      assert after_flushes.records == before.records + 15

      summary = Metrics.get_system_metrics().storage_flush
      assert summary.count == after_flushes.count
      assert summary.sum_us == after_flushes.sum_us
      assert summary.bytes == after_flushes.bytes
      assert summary.records == after_flushes.records
    end

    test "each flush lands in the bucket its duration belongs to" do
      # The band between the 2^(65/4) (~77.9ms) and 2^(66/4) (~92.7ms) edges. Comparing that band before
      # and after, rather than a percentile, keeps the assertion exact whatever else the suite flushed:
      # a slow disk would have to stall a test flush into this exact band to disturb it.
      lo = :math.pow(2, 65 / 4)
      hi = :math.pow(2, 66 / 4)
      before = flushes_between(lo, hi)

      for _ <- 1..25, do: Telemetry.storage_flush(80_000, 1024, 1, "segment-0", "/tmp/seg")
      Telemetry.storage_flush(95_000, 1024, 1, "segment-0", "/tmp/seg")

      assert flushes_between(lo, hi) == before + 25
    end

    test "the dashboard summary percentiles are in microseconds and ordered" do
      Telemetry.storage_flush(1500, 1, 1, "segment-0", "/tmp/seg")
      summary = Metrics.get_system_metrics().storage_flush

      assert summary.p50_us > 0.0
      assert summary.p50_us <= summary.p99_us
      assert summary.p99_us <= summary.p999_us
    end
  end

  describe "retention" do
    alias Malachi.Broker.Skip

    defp skip(offsets, overrides \\ []) do
      struct!(
        %Skip{
          range_id: {"t", 0},
          source_range_id: {"t", 0},
          from: 0,
          offsets: offsets,
          origin: :cursor,
          source: :self,
          cause: :expired
        },
        overrides
      )
    end

    defp skips_of(topic), do: Enum.filter(Metrics.retention_snapshot().skips, &(&1.topic == topic))

    defp unique_topic, do: "retention_#{System.unique_integer([:positive])}"

    test "a skip counts one event and its offsets under its topic, reader, group, origin and span" do
      topic = unique_topic()

      Telemetry.retention_skip(topic, "billing", skip(5))
      Telemetry.retention_skip(topic, "billing", skip(2))
      Telemetry.retention_skip(topic, nil, skip(:unknown, source: :ancestor, origin: :start))
      Telemetry.retention_skip(topic, "billing", skip(4, cause: :purged))

      assert Enum.sort_by(skips_of(topic), &{&1.group, &1.cause}) == [
               %{
                 topic: topic,
                 reader: :none,
                 group: "",
                 origin: :start,
                 span: :unknown,
                 cause: :expired,
                 events: 1,
                 offsets: 0
               },
               %{
                 topic: topic,
                 reader: :group,
                 group: "billing",
                 origin: :cursor,
                 span: :exact,
                 cause: :expired,
                 events: 2,
                 offsets: 7
               },
               # a purge is never counted together with a loss to retention
               %{
                 topic: topic,
                 reader: :group,
                 group: "billing",
                 origin: :cursor,
                 span: :exact,
                 cause: :purged,
                 events: 1,
                 offsets: 4
               }
             ]
    end

    test "a group named like a reserved label keeps a series of its own" do
      # Nothing reserves a group name: a client can call its group "__other__" (the old overflow label)
      # or "" (what a fetch outside a group exports), and neither may be folded into those buckets.
      topic = unique_topic()

      Telemetry.retention_skip(topic, "__other__", skip(1))
      Telemetry.retention_skip(topic, "", skip(2))
      Telemetry.retention_skip(topic, nil, skip(4))

      rows = Map.new(skips_of(topic), &{{&1.reader, &1.group}, &1.offsets})
      assert rows == %{{:group, "__other__"} => 1, {:group, ""} => 2, {:none, ""} => 4}
    end

    test "past the cap on topic and group pairs, new groups fold into reader=other with no name" do
      topic = unique_topic()
      previous = Application.get_env(:malachi, :retention_metrics_max_groups)
      on_exit(fn -> restore_env(:retention_metrics_max_groups, previous) end)

      Telemetry.retention_skip(topic, "first", skip(1))
      # Whatever other tests admitted, the cap now leaves no room for one more pair.
      Application.put_env(:malachi, :retention_metrics_max_groups, Metrics.retention_group_count())

      Telemetry.retention_skip(topic, "second", skip(2))
      Telemetry.retention_skip(topic, "third", skip(3))
      # an admitted pair keeps its own series
      Telemetry.retention_skip(topic, "first", skip(4))
      # a group whose NAME is the old overflow label is admitted like any other, past the cap or not
      Telemetry.retention_skip(topic, "__other__", skip(8))

      rows = Map.new(skips_of(topic), &{{&1.reader, &1.group}, {&1.events, &1.offsets}})
      assert rows == %{{:group, "first"} => {2, 5}, {:other, ""} => {3, 13}}
    end

    test "an expired segment counts its bytes, a refusal counts under its reply and frees nothing" do
      topic = unique_topic()
      before = Metrics.retention_snapshot().failures

      Telemetry.retention_expire(topic, "s0", 100, :ok, :retention)
      Telemetry.retention_expire(topic, "s1", 50, :ok, :retention)
      Telemetry.retention_expire(topic, "s2", 999, :migrating, :retention)
      Telemetry.retention_expire(topic, "s3", 999, :no_such_segment, :retention)

      snapshot = Metrics.retention_snapshot()
      assert Enum.filter(snapshot.expired, &(&1.topic == topic)) == [%{topic: topic, segments: 2, bytes: 150}]
      assert snapshot.failures.migrating == before.migrating + 1
      assert snapshot.failures.other == before.other
    end

    test "a segment gone for its messages' TTL counts apart, and so do the offsets a page left out" do
      topic = unique_topic()
      of = fn rows -> Enum.filter(rows, &(&1.topic == topic)) end

      Telemetry.retention_expire(topic, "s0", 100, :ok, :ttl)
      Telemetry.retention_expire(topic, "s1", 50, :ok, :ttl)
      Telemetry.retention_expire(topic, "s2", 50, :no_such_segment, :ttl)
      before = Metrics.retention_snapshot().failures.last_segment
      Telemetry.retention_expire(topic, "s3", 50, :last_segment, :ttl)
      for offsets <- [3, 0, 4], do: Telemetry.ttl_filtered(topic, offsets)

      snapshot = Metrics.retention_snapshot()
      assert of.(snapshot.expired) == []
      assert of.(snapshot.ttl_reclaimed) == [%{topic: topic, segments: 2, bytes: 150}]
      assert of.(snapshot.ttl_filtered) == [%{topic: topic, offsets: 7}]
      assert snapshot.failures.last_segment == before + 1
    end

    test "a refusal for a legal hold counts under its own reply" do
      before = Metrics.retention_snapshot().failures
      Telemetry.retention_expire(unique_topic(), "s0", 10, :legal_hold, :retention)
      assert Metrics.retention_snapshot().failures.legal_hold == before.legal_hold + 1
    end

    test "what a hold kept replaces the previous report, so a released topic leaves the gauge" do
      [held, other] = [unique_topic(), unique_topic()]
      held_rows = fn -> Enum.filter(Metrics.retention_snapshot().held, &(&1.topic in [held, other])) end

      Telemetry.retention_held(%{held => %{segments: 2, bytes: 300}, other => %{segments: 1, bytes: 5}})

      assert held_rows.() ==
               Enum.sort([%{topic: held, segments: 2, bytes: 300}, %{topic: other, segments: 1, bytes: 5}])

      Telemetry.retention_held(%{held => %{segments: 3, bytes: 400}})
      assert held_rows.() == [%{topic: held, segments: 3, bytes: 400}]

      Telemetry.retention_held(%{})
      assert held_rows.() == []
    end

    # A sharded node runs one retention coordinator per vnode it leads, each sweeping only its own topics.
    # One coordinator reporting nothing held must not erase what another coordinator's vnode holds.
    test "each coordinator replaces only its own report" do
      [first, second] = [unique_topic(), unique_topic()]
      held_rows = fn -> Enum.filter(Metrics.retention_snapshot().held, &(&1.topic in [first, second])) end

      {vnode_a, stop_a} = reporter()
      {vnode_b, stop_b} = reporter()
      on_exit(fn -> Enum.each([stop_a, stop_b], & &1.()) end)

      vnode_a.(%{first => %{segments: 2, bytes: 300}})
      vnode_b.(%{second => %{segments: 1, bytes: 7}})
      vnode_b.(%{})

      assert held_rows.() == [%{topic: first, segments: 2, bytes: 300}]
    end

    test "a coordinator that stops takes its report with it" do
      topic = unique_topic()
      {report, stop} = reporter()

      report.(%{topic => %{segments: 1, bytes: 9}})
      assert Enum.any?(Metrics.retention_snapshot().held, &(&1.topic == topic))

      # The first report asks Metrics, by a cast, to monitor the reporter. A call after it is ordered after
      # that cast, so the monitor is in place before the reporter exits; without this, a monitor set on a
      # pid already dead would queue its DOWN behind the call below and the check could run too early.
      _ = :sys.get_state(Malachi.Metrics)

      stop.()
      # The DOWN reaches Metrics after the exit; a call to it afterwards is ordered after that message.
      _ = :sys.get_state(Malachi.Metrics)
      refute Enum.any?(Metrics.retention_snapshot().held, &(&1.topic == topic))
    end

    test "a topic two coordinators report is counted once, at the larger report" do
      [larger_first, larger_last] = [unique_topic(), unique_topic()]
      {vnode_a, stop_a} = reporter()
      {vnode_b, stop_b} = reporter()
      on_exit(fn -> Enum.each([stop_a, stop_b], & &1.()) end)

      # Both orders, one topic each. The two rows of a topic come back in the hash order of the reporters'
      # pids, not in write order, so only a snapshot that picks the larger report shows 3/30 for both: one
      # that kept the first row, the last row, the last write or the smaller report fails on one of them.
      vnode_a.(%{larger_first => %{segments: 3, bytes: 30}, larger_last => %{segments: 1, bytes: 10}})
      vnode_b.(%{larger_first => %{segments: 1, bytes: 10}, larger_last => %{segments: 3, bytes: 30}})

      assert Enum.filter(Metrics.retention_snapshot().held, &(&1.topic in [larger_first, larger_last])) ==
               Enum.sort([
                 %{topic: larger_first, segments: 3, bytes: 30},
                 %{topic: larger_last, segments: 3, bytes: 30}
               ])
    end

    test "a listed group's lag replaces the previous report, and groups past the cap are folded" do
      topic = unique_topic()
      rows = fn -> Enum.filter(Metrics.retention_snapshot().group_lags, &(&1.topic == topic)) end
      lag = fn bytes, headroom -> %{unread_bytes: bytes, headroom_ms: headroom, near_expiry: false} end

      original = Application.get_env(:malachi, :retention_metrics_max_groups)
      on_exit(fn -> restore_env(:retention_metrics_max_groups, original) end)
      Application.put_env(:malachi, :retention_metrics_max_groups, Metrics.retention_group_count() + 1)

      Telemetry.retention_group_lag(%{
        {"a", topic} => lag.(10, 500),
        {"b", topic} => lag.(20, nil),
        {"c", topic} => lag.(30, 900),
        {"d", topic} => lag.(40, 700)
      })

      assert Enum.sort_by(rows.(), & &1.unread_bytes) == [
               %{topic: topic, reader: :group, group: "a", unread_bytes: 10, headroom_ms: 500},
               %{topic: topic, reader: :other, group: "", unread_bytes: 90, headroom_ms: 700}
             ]

      Telemetry.retention_group_lag(%{{"a", topic} => lag.(0, nil)})
      assert rows.() == [%{topic: topic, reader: :group, group: "a", unread_bytes: 0, headroom_ms: nil}]

      Telemetry.retention_group_lag(%{})
      assert rows.() == []
    end

    test "the blocked ranges of every healer add up, and one with nothing to say leaves the count" do
      forget_stopped_reporters()
      before = Metrics.blocked_ranges() || 0
      report = in_process(&Telemetry.blocked_ranges/1)
      other = in_process(&Telemetry.blocked_ranges/1)

      report.([[:a, :b]])
      other.([[]])
      assert Metrics.blocked_ranges() == before + 2

      report.([[:a, :b, :c]])
      other.([[:d]])
      assert Metrics.blocked_ranges() == before + 4

      assert Enum.sort(Metrics.blocked_segments() -- [:other]) |> Enum.filter(&(&1 in [:a, :b, :c, :d])) == [
               :a,
               :b,
               :c,
               :d
             ]

      report.([nil])
      assert Metrics.blocked_ranges() == before + 1
    end

    test "what each group is behind replaces the previous report, and the unmeasured ones are counted" do
      topic = unique_topic()
      report = in_process(&Telemetry.consumer_group_lag/2)
      forget_stopped_reporters()
      unmeasured = Metrics.group_lag_snapshot().unmeasured

      report.([%{{"a", topic} => 60, {"b", topic} => 0}, [{"c", topic}]])

      assert behind(topic) == [
               %{topic: topic, reader: :group, group: "a", records: 60},
               %{topic: topic, reader: :group, group: "b", records: 0}
             ]

      assert Metrics.group_lag_snapshot().unmeasured == unmeasured + 1

      report.([%{{"c", topic} => 5}, []])
      assert behind(topic) == [%{topic: topic, reader: :group, group: "c", records: 5}]
      assert Metrics.group_lag_snapshot().unmeasured == unmeasured

      report.([%{}, []])
      assert behind(topic) == []
    end

    test "a group gives its place under the cap back when its reporter no longer names it, or stops" do
      [topic, other] = [unique_topic(), unique_topic()]
      original = Application.get_env(:malachi, :group_metrics_max_groups)
      on_exit(fn -> restore_env(:group_metrics_max_groups, original) end)
      forget_stopped_reporters()
      Application.put_env(:malachi, :group_metrics_max_groups, :ets.info(:malachi_lag_groups, :size) + 1)
      {first, stop} = in_stoppable_process(&Telemetry.consumer_group_lag/2)
      second = in_process(&Telemetry.consumer_group_lag/2)
      labels = fn topic -> topic |> behind() |> Enum.map(&{&1.reader, &1.group, &1.records}) |> Enum.sort() end

      first.([%{{"a", topic} => 1, {"b", topic} => 2, {"c", topic} => 3}, []])
      assert labels.(topic) == [{:group, "a", 1}, {:other, "", 5}]

      # unmeasured for a pass, it keeps its place
      first.([%{{"b", topic} => 2}, [{"a", topic}]])
      assert labels.(topic) == [{:other, "", 2}]
      first.([%{{"a", topic} => 1, {"b", topic} => 2}, []])
      assert labels.(topic) == [{:group, "a", 1}, {:other, "", 2}]

      # gone, it does not
      first.([%{{"b", topic} => 2}, []])
      assert labels.(topic) == [{:group, "b", 2}]
      second.([%{{"d", other} => 4}, []])
      assert labels.(other) == [{:other, "", 4}]

      # the vnode changed hands on this node: the place goes with whoever reports the group now
      second.([%{{"b", topic} => 2}, []])
      first.([%{}, []])
      assert labels.(topic) == [{:group, "b", 2}]

      second.([%{}, []])
      first.([%{{"b", topic} => 2}, []])
      _ = :sys.get_state(Malachi.Metrics)
      stop.()
      _ = :sys.get_state(Malachi.Metrics)
      assert labels.(topic) == []
      second.([%{{"d", other} => 4}, []])
      assert labels.(other) == [{:group, "d", 4}]
    end

    test "names that are not valid text are exported as text, added up where they come out the same" do
      topic = unique_topic()
      report = in_process(&Telemetry.consumer_group_lag/2)
      report.([%{{<<"g", 0xFE>>, topic} => 1, {<<"g", 0xFF>>, topic} => 2, {"g", topic <> <<0xFF>>} => 4}, []])
      assert behind(topic) == [%{topic: topic, reader: :group, group: "g\uFFFD", records: 3}]
      assert [%{group: "g", records: 4}] = behind(topic <> "\uFFFD")
    end

    # What the reporters of an earlier test left goes when the metrics process hears that they stopped.
    defp forget_stopped_reporters, do: :sys.get_state(Malachi.Metrics)

    defp behind(topic), do: Enum.filter(Metrics.group_lag_snapshot().records, &(&1.topic == topic))

    # Runs `emit` in a process of its own, as each lag reporter does, one call at a time.
    defp in_stoppable_process(emit) do
      agent = start_supervised!({Agent, fn -> nil end}, id: make_ref(), restart: :temporary)
      {&Agent.get(agent, fn nil -> apply(emit, &1) end), fn -> Agent.stop(agent) end}
    end

    defp in_process(emit), do: emit |> in_stoppable_process() |> elem(0)

    test "a sweep lands in the duration histogram" do
      before = Metrics.retention_snapshot().sweeps.count

      Telemetry.retention_sweep(2_500, 1, 0)

      assert Metrics.retention_snapshot().sweeps.count == before + 1
    end

    # A process standing for one retention coordinator: `report` emits a held report from it and waits until
    # it is recorded; `stop` ends it.
    defp reporter do
      parent = self()

      pid =
        spawn(fn ->
          receive_loop = fn loop ->
            receive do
              {:report, held, ref} ->
                Telemetry.retention_held(held)
                send(parent, {:reported, ref})
                loop.(loop)

              :stop ->
                :ok
            end
          end

          receive_loop.(receive_loop)
        end)

      report = fn held ->
        ref = make_ref()
        send(pid, {:report, held, ref})
        assert_receive {:reported, ^ref}
      end

      stop = fn ->
        ref = Process.monitor(pid)
        send(pid, :stop)
        assert_receive {:DOWN, ^ref, :process, _pid, _reason}
      end

      {report, stop}
    end

    defp restore_env(key, nil), do: Application.delete_env(:malachi, key)
    defp restore_env(key, value), do: Application.put_env(:malachi, key, value)
  end

  describe "a process suspended on a full distribution buffer" do
    setup do
      previous = Application.get_env(:malachi, :log_nodes)
      Application.put_env(:malachi, :log_nodes, [node(), :dist_busy@b, :dist_busy@c])

      on_exit(fn ->
        if previous,
          do: Application.put_env(:malachi, :log_nodes, previous),
          else: Application.delete_env(:malachi, :log_nodes)
      end)
    end

    defp busy_counts do
      for %{peer: peer, sender: sender, count: count} <- Metrics.get_system_metrics().distribution.busy,
          into: %{},
          do: {{peer, sender}, count}
    end

    test "is counted by peer and sender, every series present from zero" do
      before = busy_counts()

      assert Enum.sort(Map.keys(before)) ==
               Enum.sort(
                 for peer <- [:dist_busy@b, :dist_busy@c, :other],
                     sender <- [:replication, :membership, :broker, :other],
                     do: {peer, sender}
               )

      Telemetry.dist_busy(:dist_busy@b, :replication, self())
      Telemetry.dist_busy(:dist_busy@b, :replication, self())

      assert busy_counts() == Map.update!(before, {:dist_busy@b, :replication}, &(&1 + 2))
    end

    test "for an unknown node, a lost connection or an unknown sender is counted as other" do
      before = busy_counts()

      Telemetry.dist_busy(:"rpc-1a2b@host", :broker, self())
      Telemetry.dist_busy(nil, :broker, self())
      Telemetry.dist_busy(:dist_busy@c, :some_future_server, self())

      assert busy_counts() ==
               before
               |> Map.update!({:other, :broker}, &(&1 + 2))
               |> Map.update!({:dist_busy@c, :other}, &(&1 + 1))
    end

    test "the limit in force is reported beside them" do
      assert Metrics.get_system_metrics().distribution.buffer_busy_limit_bytes ==
               :erlang.system_info(:dist_buf_busy_limit)
    end
  end

  describe "a message a long-lived server had no clause for" do
    setup do
      # Emitted from this process on purpose, so the suite's guard must not count it.
      UnknownMessages.expect_from(self())
    end

    defp unexpected_count(server, kind) do
      Enum.find_value(Metrics.get_system_metrics().operations.unexpected_messages, fn
        %{server: ^server, kind: ^kind, count: count} -> count
        _other -> nil
      end)
    end

    test "is counted by server and kind" do
      before = unexpected_count(:replication, :cast)
      other_kinds = {unexpected_count(:replication, :info), unexpected_count(:membership, :cast)}

      Telemetry.unexpected_message(:replication, :cast, {:replica_append_v2, 8})
      Telemetry.unexpected_message(:replication, :cast, {:replica_append_v2, 8})

      assert unexpected_count(:replication, :cast) == before + 2
      assert {unexpected_count(:replication, :info), unexpected_count(:membership, :cast)} == other_kinds
    end

    test "from a server outside the known set is counted as other, so the label set stays closed" do
      before = unexpected_count(:other, :call)

      Telemetry.unexpected_message(:some_future_server, :call, :status)

      assert unexpected_count(:other, :call) == before + 1
      refute Enum.any?(Metrics.get_system_metrics().operations.unexpected_messages, &(&1.server == :some_future_server))
    end

    test "every server and kind is reported, zero included, so the series exists before the first drop" do
      reported =
        for %{server: server, kind: kind} <- Metrics.get_system_metrics().operations.unexpected_messages,
            do: {server, kind}

      expected =
        for server <- UnexpectedMessage.servers() ++ [:other], kind <- UnexpectedMessage.kinds(), do: {server, kind}

      assert reported == expected
      # One entry per server label plus `other`, times the three kinds. The count is asserted so a new
      # label has to be a deliberate change here rather than a silent widening of the exported series.
      assert length(reported) == 48
    end
  end
end
