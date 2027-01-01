defmodule Malachi.Metrics.PrometheusTest do
  use ExUnit.Case, async: true

  alias Malachi.Broker.ServePath
  alias Malachi.Histogram
  alias Malachi.Metrics.ConsumeCounters
  alias Malachi.Metrics.Prometheus
  alias Malachi.Test.MetricsFixtures

  @formats %{record: %{active: 1, sealed: 2}, batch: %{active: 0, sealed: 4}}

  # 1000 flushes below 4ms, 900 of them below 1ms, and 2 past the last edge, which only `+Inf` counts.
  defp flush do
    buckets =
      for edge <- Histogram.edges() do
        cond do
          edge < 1000 -> {edge, 0}
          edge < 4000 -> {edge, 900}
          true -> {edge, 1000}
        end
      end

    %{buckets: buckets, count: 1002, sum_us: 1_500_000, bytes: 2_048_000, records: 10_000, created: 1_789_000_000.25}
  end

  # A node that has not flushed yet, which is what `Malachi.Metrics.storage_flush_histogram/0` returns
  # before the first flush.
  defp no_flush do
    %{buckets: Enum.map(Histogram.edges(), &{&1, 0}), count: 0, sum_us: 0, bytes: 0, records: 0, created: 0.0}
  end

  defp render(topics, flush \\ flush()),
    do: Prometheus.export(MetricsFixtures.system(), topics, flush) |> IO.iodata_to_binary()

  defp bucket_lines(out) do
    for line <- String.split(out, "\n"),
        [_, le, count] <- [Regex.run(~r/^malachi_storage_flush_duration_seconds_bucket\{le="([^"]+)"\} (\d+)$/, line)] do
      {le, String.to_integer(count)}
    end
  end

  test "emits HELP/TYPE and a value line per series" do
    out = render([])

    assert out =~ "# HELP malachi_up 1 while the metrics endpoint is serving"
    assert out =~ "# TYPE malachi_up gauge"
    assert out =~ "\nmalachi_up 1\n"
    assert out =~ "# TYPE malachi_process_count gauge\nmalachi_process_count 120\n"
    assert out =~ "# TYPE malachi_uptime_seconds gauge\nmalachi_uptime_seconds 3600\n"
  end

  test "labeled series carry their labels and integer values" do
    out = render([])

    assert out =~ ~s(malachi_memory_bytes{kind="total"} #{round(40.0 * 1_048_576)})
    assert out =~ ~s(malachi_rate_limit_blocked_total{action="auth"} 5)
    assert out =~ ~s(malachi_rate_limit_blocked_total{action="publish"} 4)
    assert out =~ ~s(malachi_rate_limit_blocked_total{action="publish_bytes"} 6)
    assert out =~ ~s(malachi_rate_limit_blocked_total{action="subscribe"} 1)
    assert out =~ ~s(malachi_rate_limit_blocked_total{action="dashboard_api"} 2)
    assert out =~ ~s(malachi_rate_limit_blocked_total{action="api_token"} 4)
    refute out =~ ~s(malachi_rate_limit_blocked_total{action="dashboard_auth"})
    assert out =~ ~s(malachi_dashboard_auth_total{outcome="success"} 10)
    assert out =~ ~s(malachi_io_bytes_total{direction="output"} 2000)
    # booleans render as 0/1
    assert out =~ "malachi_tls_enabled 1\n"
  end

  test "failed socket hand-offs are a counter" do
    out = render([])

    assert out =~ "# TYPE malachi_socket_hand_off_failed_total counter\nmalachi_socket_hand_off_failed_total 11\n"
  end

  test "segments refused below the replica floor are a counter" do
    out = render([])

    assert out =~
             "# TYPE malachi_segments_refused_insufficient_replicas_total counter\n" <>
               "malachi_segments_refused_insufficient_replicas_total 7\n"
  end

  test "the degraded-reconcile series carries every reason, zeroes included" do
    # A node that stops reconciling keeps serving the view it holds, correctly and increasingly stale,
    # so this total is the only thing that says the control plane stopped answering. Every reason is
    # exported even at zero: a series that appears only after the first degraded tick cannot be alerted
    # on with `increase()` nor asserted to be zero.
    out = render([])

    assert out =~ "# TYPE malachi_broker_reconcile_degraded_total counter\n"
    assert out =~ ~s(malachi_broker_reconcile_degraded_total{reason="skipped"} 4)
    assert out =~ ~s(malachi_broker_reconcile_degraded_total{reason="down"} 0)
    assert out =~ ~s(malachi_broker_reconcile_degraded_total{reason="timeout"} 1)
    assert out =~ ~s(malachi_broker_reconcile_degraded_total{reason="other"} 0)
  end

  test "operation counters are emitted" do
    out = render([])

    assert out =~ "# TYPE malachi_records_produced_total counter\nmalachi_records_produced_total 100\n"
    assert out =~ "malachi_bytes_produced_total 4096\n"
    assert out =~ "malachi_records_consumed_total 80\n"
    assert out =~ ~s(malachi_auth_attempts_total{result="ok"} 12)
    assert out =~ ~s(malachi_auth_attempts_total{result="error"} 3)
    assert out =~ ~s(malachi_replication_commits_total{result="no_quorum"} 1)
    assert out =~ ~s(malachi_storage_integrity_failures_total{reason="bad_crc"} 2)
    assert out =~ ~s(malachi_storage_integrity_failures_total{reason="incomplete"} 1)
    assert out =~ ~s(malachi_storage_integrity_failures_total{reason="bad_index"} 4)
    assert out =~ "# TYPE malachi_producer_streams_total counter\n"
    assert out =~ ~s(malachi_producer_streams_total{event="opened"} 5)
    assert out =~ ~s(malachi_producer_streams_total{event="closed"} 2)
    assert out =~ ~s(malachi_producer_streams_total{event="moved"} 1)
    assert out =~ "# TYPE malachi_producer_streams_open gauge\nmalachi_producer_streams_open 2\n"
    assert out =~ "# TYPE malachi_purges_total counter\n"
    assert out =~ ~s(malachi_purges_total{result="applied",kind="position",request="true"} 3)
    assert out =~ ~s(malachi_purges_total{result="refused",kind="group",request="false"} 1)
    assert out =~ "# TYPE malachi_purged_offsets_total counter\n"
    assert out =~ "malachi_purged_offsets_total 120"
    assert out =~ "# TYPE malachi_storage_failures_total counter\n"
    assert out =~ ~s(malachi_storage_failures_total{reason="enospc"} 6)
    assert out =~ ~s(malachi_storage_failures_total{reason="eio"} 1)
    assert out =~ ~s(malachi_storage_failures_total{reason="eacces"} 0)
    assert out =~ ~s(malachi_storage_failures_total{reason="other"} 2)
    assert out =~ "# TYPE malachi_segments_sealed_with_loss_total counter\n"
    assert out =~ "malachi_segments_sealed_with_loss_total 3"
    assert out =~ ~s(malachi_offsets_declared_lost_total{bound="exact"} 7)
    assert out =~ ~s(malachi_offsets_declared_lost_total{bound="upper"} 40)
    assert out =~ ~s(malachi_storage_scrub_segments_total{result="verified"} 4200)
    assert out =~ ~s(malachi_storage_scrub_segments_total{result="repaired"} 3)
    assert out =~ ~s(malachi_storage_scrub_segments_total{result="unrepairable"} 2)

    # The pair that says whether an orphaned fence healed: detections rising while reconciliations stay
    # flat is a range that has stopped accepting writes, which neither series alone can express.
    assert out =~ ~s(malachi_cluster_orphaned_fences_total{result="detected"} 3)
    assert out =~ ~s(malachi_cluster_orphaned_fences_total{result="reconciled"} 2)

    # Settling a copy of a sealed segment splits by outcome for the same reason: on the first pass after
    # an upgrade `fenced` is every copy in the cluster, and `trimmed` is the copy that was holding
    # records its seal excludes. One series would make the second unfindable inside the first.
    assert out =~ ~s(malachi_cluster_sealed_copies_settled_total{result="fenced"} 9)
    assert out =~ ~s(malachi_cluster_sealed_copies_settled_total{result="trimmed"} 1)
    assert out =~ ~s(malachi_cluster_sealed_copies_settled_total{result="failed"} 0)
    assert out =~ ~s(malachi_cluster_sealed_copies_settled_total{result="recorded_size_below"} 2)
    assert out =~ "malachi_cluster_sealed_records_dropped_total 1"

    # One sample per server and kind, zero included: a series that appears only after the first drop can
    # be neither alerted on with increase() nor asserted to be zero.
    assert out =~ "# TYPE malachi_unexpected_messages_total counter\n"
    assert out =~ ~s(malachi_unexpected_messages_total{server="replication",kind="cast"} 5)
    assert out =~ ~s(malachi_unexpected_messages_total{server="membership",kind="info"} 0)
    assert out =~ ~s(malachi_unexpected_messages_total{server="other",kind="call"} 1)
  end

  test "the distribution buffer: suspensions by peer and sender, and the limit in force" do
    out = render([])

    assert out =~ "# TYPE malachi_dist_busy_total counter\n"
    assert out =~ ~s(malachi_dist_busy_total{peer="malachi@b",sender="replication"} 6)
    assert out =~ ~s(malachi_dist_busy_total{peer="other",sender="other"} 0)
    assert out =~ "# TYPE malachi_dist_buffer_busy_limit_bytes gauge\n"
    assert out =~ "malachi_dist_buffer_busy_limit_bytes 33554432\n"
  end

  test "per-topic series get one HELP/TYPE and a sample per topic" do
    topics = [
      %{
        name: "events",
        range_count: 3,
        active_range_count: 2,
        segment_count: 5,
        segment_formats: @formats,
        total_bytes: 4096,
        groups: ["g1", "g2"]
      },
      %{
        name: "orders",
        range_count: 1,
        active_range_count: 1,
        segment_count: 0,
        segment_formats: @formats,
        total_bytes: 0,
        groups: []
      }
    ]

    out = render(topics)

    # a single TYPE line, then one sample per topic
    assert out =~ "# TYPE malachi_topic_ranges gauge\n"
    assert out =~ ~s(malachi_topic_ranges{topic="events"} 3)
    assert out =~ ~s(malachi_topic_ranges{topic="orders"} 1)
    assert out =~ ~s(malachi_topic_segments{topic="events"} 5)
    assert out =~ ~s(malachi_topic_bytes{topic="events"} 4096)
    assert out =~ ~s(malachi_topic_consumer_groups{topic="events"} 2)
    assert out =~ ~s(malachi_topic_consumer_groups{topic="orders"} 0)
  end

  test "segments are counted by format and state over every topic, with no topic label" do
    topic = %{name: "a", range_count: 1, active_range_count: 1, segment_count: 7, total_bytes: 0, groups: []}
    topics = for name <- ~w(a b), do: Map.merge(topic, %{name: name, segment_formats: @formats})
    out = render(topics)

    assert out =~ "# TYPE malachi_segments gauge\n"
    assert out =~ ~s(malachi_segments{format="record",state="active"} 2\n)
    assert out =~ ~s(malachi_segments{format="record",state="sealed"} 4\n)
    assert out =~ ~s(malachi_segments{format="batch",state="active"} 0\n)
    assert out =~ ~s(malachi_segments{format="batch",state="sealed"} 8\n)
    assert length(Regex.scan(~r/^malachi_segments\{/m, out)) == 4
  end

  test "domain_violations gauge is emitted per topic, and left out where nobody could count" do
    topics = [
      %{
        name: "events",
        range_count: 1,
        active_range_count: 1,
        segment_count: 2,
        segment_formats: @formats,
        total_bytes: 0,
        groups: [],
        domain_violations: 3
      },
      %{
        name: "orders",
        range_count: 1,
        active_range_count: 1,
        segment_count: 0,
        segment_formats: @formats,
        total_bytes: 0,
        groups: [],
        domain_violations: 0
      },
      %{
        name: "unmeasured",
        range_count: 1,
        active_range_count: 1,
        segment_count: 0,
        segment_formats: @formats,
        total_bytes: 0,
        groups: [],
        domain_violations: nil
      }
    ]

    out = render(topics)

    assert out =~ "# TYPE malachi_domain_violations gauge\n"
    assert out =~ ~s(malachi_domain_violations{topic="events"} 3)
    assert out =~ ~s(malachi_domain_violations{topic="orders"} 0)
    refute out =~ ~s(malachi_domain_violations{topic="unmeasured"})
  end

  test "no topic series are emitted when there are no topics" do
    refute render([]) =~ "malachi_topic_ranges"
  end

  test "label values are escaped (defensive, topic names are normally restricted)" do
    out =
      render([
        %{
          name: ~s(a"b\\c),
          range_count: 1,
          active_range_count: 1,
          segment_count: 0,
          segment_formats: @formats,
          total_bytes: 0,
          groups: []
        }
      ])

    assert out =~ ~S(malachi_topic_ranges{topic="a\"b\\c"} 1)
  end

  describe "storage flush histogram" do
    test "renders a histogram block in seconds: every edge, +Inf, sum and count" do
      out = render([])

      assert out =~
               "# HELP malachi_storage_flush_duration_seconds Group-commit flush latency: the write plus sync " <>
                 "every acknowledged produce waits behind\n" <>
                 "# TYPE malachi_storage_flush_duration_seconds histogram\n" <>
                 ~s(malachi_storage_flush_duration_seconds_bucket{le="8.0e-6"} 0\n)

      # Microseconds in, seconds out; 1024us and 2048us are exact edges.
      assert out =~ ~s(\nmalachi_storage_flush_duration_seconds_bucket{le="0.001024"} 900\n)
      assert out =~ ~s(\nmalachi_storage_flush_duration_seconds_bucket{le="0.004096"} 1000\n)
      assert out =~ ~s(\nmalachi_storage_flush_duration_seconds_bucket{le="16.777216"} 1000\n)

      assert out =~
               ~s(\nmalachi_storage_flush_duration_seconds_bucket{le="+Inf"} 1002\n) <>
                 "malachi_storage_flush_duration_seconds_sum 1.5\n" <>
                 "malachi_storage_flush_duration_seconds_count 1002\n"
    end

    test "the buckets are the exported edges, ascending, with +Inf last" do
      lines = bucket_lines(render([]))
      {finite, [{"+Inf", 1002}]} = Enum.split(lines, -1)

      assert Enum.map(finite, fn {le, _count} -> String.to_float(le) end) ==
               Enum.map(Histogram.edges(), &(&1 / 1_000_000))
    end

    test "renders when the histogram began as a gauge of its own" do
      out = render([])

      assert out =~
               "# TYPE malachi_storage_flush_duration_seconds_created gauge\n" <>
                 "malachi_storage_flush_duration_seconds_created 1789000000.25\n"
    end

    test "renders the durability totals as counters" do
      out = render([])

      assert out =~ "# TYPE malachi_storage_flushed_bytes_total counter\nmalachi_storage_flushed_bytes_total 2048000\n"

      assert out =~
               "# TYPE malachi_storage_flushed_records_total counter\nmalachi_storage_flushed_records_total 10000\n"
    end

    # A freshly booted node is scraped before its first flush. It must render zeros rather than crash or
    # omit the series: a scraper that only sees the series under load cannot alert on its absence.
    test "a node that has never flushed renders every series at zero" do
      out = render([], no_flush())

      assert length(bucket_lines(out)) == length(Histogram.edges()) + 1
      assert Enum.all?(bucket_lines(out), fn {_le, count} -> count == 0 end)
      assert out =~ "\nmalachi_storage_flush_duration_seconds_sum 0.0\n"
      assert out =~ "\nmalachi_storage_flush_duration_seconds_count 0\n"
      assert out =~ "\nmalachi_storage_flushed_bytes_total 0\n"
      assert out =~ "\nmalachi_storage_flushed_records_total 0\n"
    end
  end

  describe "retention series" do
    defp sweeps(count, created) do
      buckets = for edge <- Histogram.edges(), do: {edge, if(edge >= 2_000_000, do: count, else: 0)}
      %{buckets: buckets, count: count, sum_us: count * 1_500_000, created: created}
    end

    defp retention do
      %{
        skips: [
          %{
            topic: "orders",
            reader: :group,
            group: "billing",
            origin: :cursor,
            span: :exact,
            cause: :expired,
            events: 3,
            offsets: 120
          },
          %{
            topic: "orders",
            reader: :none,
            group: "",
            origin: :start,
            span: :upper_bound,
            cause: :expired,
            events: 1,
            offsets: 7
          },
          %{
            topic: "orders",
            reader: :other,
            group: "",
            origin: :cursor,
            span: :unknown,
            cause: :expired,
            events: 2,
            offsets: 0
          },
          %{
            topic: "orders",
            reader: :group,
            group: "__other__",
            origin: :cursor,
            span: :exact,
            cause: :expired,
            events: 5,
            offsets: 9
          },
          %{
            topic: "orders",
            reader: :group,
            group: ~s(we"ird\nname),
            origin: :cursor,
            span: :exact,
            cause: :expired,
            events: 1,
            offsets: 1
          }
        ],
        expired: [%{topic: "orders", segments: 4, bytes: 4096}, %{topic: "audit", segments: 1, bytes: 10}],
        ttl_reclaimed: [%{topic: "orders", segments: 6, bytes: 600}],
        ttl_filtered: [%{topic: "orders", offsets: 60}],
        orphans_left: [%{topic: "orders", directories: 3}],
        orphans_removed: 2,
        unresolved_policies: [%{topic: "orders", sweeps: 4}],
        held: [%{topic: "audit", segments: 7, bytes: 7_000}],
        group_lags: [
          %{topic: "orders", reader: :group, group: "billing", unread_bytes: 900, headroom_ms: 1_500},
          %{topic: "orders", reader: :other, group: "", unread_bytes: 5, headroom_ms: nil}
        ],
        pinned: [%{topic: "orders", reader: :group, group: "billing", segments: 2, bytes: 640}],
        pin_overrides: [%{topic: "orders", cap: :age, segments: 4}],
        backlogs: [%{topic: "orders", bytes: 900, limit: 800}],
        backlog_refused: [%{topic: "orders", appends: 7}],
        failures: %{migrating: 1, segment_active: 0, legal_hold: 3, last_segment: 5, other: 2},
        sweeps: sweeps(5, 1_789_000_100.5)
      }
    end

    test "the records each group is behind, and the groups that could not be measured" do
      records = [
        %{topic: "orders", reader: :group, group: "billing", records: 60},
        %{topic: "orders", reader: :other, group: "", records: 0}
      ]

      export =
        &(MetricsFixtures.system() |> Prometheus.export([], flush(), retention(), [], &1) |> IO.iodata_to_binary())

      out = export.(%{records: records, unmeasured: 2})

      assert out =~ "# TYPE malachi_group_records_behind gauge\n"
      assert out =~ ~s(malachi_group_records_behind{topic="orders",reader="group",group="billing"} 60\n)
      assert out =~ ~s(malachi_group_records_behind{topic="orders",reader="other",group=""} 0\n)
      assert out =~ "malachi_group_lag_unmeasured 2\n"
      assert render_retention(retention()) =~ "malachi_group_lag_unmeasured 0\n"
    end

    test "the blocked ranges are a gauge with no series while no healer here has counted them" do
      export = fn blocked ->
        MetricsFixtures.system()
        |> Prometheus.export([], flush(), retention(), [], %{records: [], unmeasured: 0}, blocked)
        |> IO.iodata_to_binary()
      end

      assert export.(3) =~ "malachi_blocked_ranges 3\n"
      assert export.(0) =~ "malachi_blocked_ranges 0\n"
      assert export.(nil) =~ "# TYPE malachi_blocked_ranges gauge\n"
      refute export.(nil) =~ ~r/^malachi_blocked_ranges/m
    end

    defp render_retention(retention),
      do: Prometheus.export(MetricsFixtures.system(), [], flush(), retention) |> IO.iodata_to_binary()

    test "skips are counted as events and as offsets, per topic, reader, group, origin and span" do
      out = render_retention(retention())

      assert out =~ "# TYPE malachi_retention_skips_total counter\n"
      assert out =~ "# TYPE malachi_retention_offsets_skipped_total counter\n"

      billing = ~s(topic="orders",reader="group",group="billing",origin="cursor",span="exact",cause="expired")
      assert out =~ ~s(malachi_retention_skips_total{#{billing}} 3\n)
      assert out =~ ~s(malachi_retention_offsets_skipped_total{#{billing}} 120\n)
    end

    test "the reader label keeps a fetch with no group, a folded group and a group named __other__ apart" do
      # Nothing reserves a group name, so the label that says WHICH KIND of reader this is has to be its
      # own dimension: without it, a group called __other__ would share a series with the folded ones,
      # and a group called "" with a fetch outside a group.
      out = render_retention(retention())
      series = fn labels -> ~s(malachi_retention_skips_total{topic="orders",#{labels}}) end

      assert out =~ series.(~s(reader="none",group="",origin="start",span="upper_bound",cause="expired")) <> " 1\n"
      assert out =~ series.(~s(reader="other",group="",origin="cursor",span="unknown",cause="expired")) <> " 2\n"
      assert out =~ series.(~s(reader="group",group="__other__",origin="cursor",span="exact",cause="expired")) <> " 5\n"
    end

    test "the offsets series says it is not a count of records lost" do
      out = render_retention(retention())
      assert out =~ ~r/# HELP malachi_retention_offsets_skipped_total .*upper bound.*not records lost/
    end

    test "a group name is escaped like any label value" do
      out = render_retention(retention())
      # a double quote and a newline in the name come out as \" and \n
      assert out =~ ~S(group="we\"ird\nname")
    end

    test "expired segments and bytes are per topic" do
      out = render_retention(retention())

      assert out =~ ~s(malachi_retention_segments_expired_total{topic="orders"} 4\n)
      assert out =~ ~s(malachi_retention_bytes_expired_total{topic="orders"} 4096\n)
      assert out =~ ~s(malachi_retention_bytes_expired_total{topic="audit"} 10\n)
    end

    test "the orphan directories an expire left behind and the ones the sweep reclaimed are both exported" do
      out = render_retention(retention())

      assert out =~ ~s(malachi_retention_orphan_directories_left_total{topic="orders"} 3\n)
      assert out =~ ~s(malachi_retention_orphan_directories_removed_total 2\n)
    end

    test "a topic held back by a policy name that does not resolve is named, so the disk is not invisible" do
      out = render_retention(retention())

      assert out =~ ~s(malachi_retention_unresolved_policy_sweeps_total{topic="orders"} 4\n)
    end

    test "every refusal reply has a series, including the ones that never happened" do
      out = render_retention(retention())

      assert out =~ ~s(malachi_retention_expire_failures_total{reply="migrating"} 1\n)
      assert out =~ ~s(malachi_retention_expire_failures_total{reply="segment_active"} 0\n)
      assert out =~ ~s(malachi_retention_expire_failures_total{reply="other"} 2\n)
      assert out =~ ~s(malachi_retention_expire_failures_total{reply="legal_hold"} 3\n)
      assert out =~ ~s(malachi_retention_expire_failures_total{reply="last_segment"} 5\n)
    end

    test "what the messages' TTL took is per topic, in series of its own" do
      out = render_retention(retention())
      assert out =~ ~s(malachi_ttl_segments_reclaimed_total{topic="orders"} 6\n)
      assert out =~ ~s(malachi_ttl_bytes_reclaimed_total{topic="orders"} 600\n)
      assert out =~ ~s(malachi_ttl_offsets_filtered_total{topic="orders"} 60\n)
    end

    test "how consumers were served is a counter per path of the sealed reads, and per reason of the pages" do
      # every counter there is, so one added without its series fails here
      counts =
        Map.merge(Map.new(ConsumeCounters.snapshot(), fn {counter, _count} -> {counter, 0} end), %{
          {:sealed_read, :local} => 7,
          {:page, :stored} => 5,
          {:inflated, :ttl} => 2
        })

      system = MetricsFixtures.system()
      groups = %{records: [], unmeasured: 0}
      out = system |> Prometheus.export([], flush(), retention(), [], groups, nil, counts) |> IO.iodata_to_binary()
      assert out =~ ~s(malachi_consume_sealed_reads_total{path="local"} 7\n)
      assert out =~ ~s(malachi_consume_sealed_reads_total{path="server"} 0\n)
      assert out =~ ~s(malachi_consume_pages_total{mode="stored",reason="none"} 5\n)

      for reason <- ServePath.reasons() do
        pages = if reason == :ttl, do: 2, else: 0
        assert out =~ ~s(malachi_consume_pages_total{mode="inflated",reason="#{reason}"} #{pages}\n)
      end
    end

    test "what a legal hold kept is a gauge per held topic" do
      out = render_retention(retention())

      assert out =~ "# TYPE malachi_retention_held_segments gauge\n"
      assert out =~ "# TYPE malachi_retention_held_bytes gauge\n"
      assert out =~ ~s(malachi_retention_held_segments{topic="audit"} 7\n)
      assert out =~ ~s(malachi_retention_held_bytes{topic="audit"} 7000\n)
    end

    test "how far behind a listed group is, with no headroom series while nothing unread can expire" do
      out = render_retention(retention())
      billing = ~s(topic="orders",reader="group",group="billing")
      other = ~s(topic="orders",reader="other",group="")

      assert out =~ "# TYPE malachi_retention_group_unread_bytes gauge\n"
      assert out =~ ~s(malachi_retention_group_unread_bytes{#{billing}} 900\n)
      assert out =~ ~s(malachi_retention_group_unread_bytes{#{other}} 5\n)
      assert out =~ ~s(malachi_retention_group_headroom_seconds{#{billing}} 1.5\n)
      refute out =~ ~s(malachi_retention_group_headroom_seconds{#{other}})
    end

    test "what a listed group keeps is a gauge, and what a cap released is a counter per cap" do
      out = render_retention(retention())
      billing = ~s(topic="orders",reader="group",group="billing")

      assert out =~ "# TYPE malachi_retention_segments_pinned gauge\n"
      assert out =~ ~s(malachi_retention_segments_pinned{#{billing}} 2\n)
      assert out =~ ~s(malachi_retention_pinned_bytes{#{billing}} 640\n)
      assert out =~ "# TYPE malachi_retention_pin_overrides_total counter\n"
      assert out =~ ~s(malachi_retention_pin_overrides_total{topic="orders",cap="age"} 4\n)
      assert out =~ ~s(malachi_backlog_bytes{topic="orders"} 900\n)
      assert out =~ ~s(malachi_backlog_limit_bytes{topic="orders"} 800\n)
      assert out =~ "# TYPE malachi_backlog_refused_total counter\n"
      assert out =~ ~s(malachi_backlog_refused_total{topic="orders"} 7\n)
    end

    test "the sweep duration is a histogram in seconds whose count is the number of sweeps" do
      out = render_retention(retention())

      assert out =~ "# TYPE malachi_retention_sweep_duration_seconds histogram\n"
      assert out =~ ~s(malachi_retention_sweep_duration_seconds_bucket{le="+Inf"} 5\n)
      assert out =~ "\nmalachi_retention_sweep_duration_seconds_count 5\n"
      assert out =~ "\nmalachi_retention_sweep_duration_seconds_sum 7.5\n"
      assert out =~ "# HELP malachi_retention_sweep_duration_seconds_created Unix time the retention sweep"
      assert out =~ "\nmalachi_retention_sweep_duration_seconds_created 1789000100.5\n"
    end

    test "a node that never swept or skipped renders the fixed series at zero and no per-topic sample" do
      out = render([])

      assert out =~ "\nmalachi_retention_sweep_duration_seconds_count 0\n"
      assert out =~ ~s(malachi_retention_expire_failures_total{reply="migrating"} 0\n)
      refute out =~ "malachi_retention_skips_total{"
      refute out =~ "malachi_retention_segments_expired_total{"
    end

    test "the flush histogram keeps its own created help" do
      assert render([]) =~ "# HELP malachi_storage_flush_duration_seconds_created Unix time the flush latency histogram"
    end
  end

  describe "machine versions" do
    defp member(machine, member, effective, supported \\ 2),
      do: %{machine: machine, member: member, effective: effective, supported: supported, stuck: effective > supported}

    defp render_versions(versions) do
      MetricsFixtures.system()
      |> Prometheus.export([], flush(), Prometheus.empty_retention(), versions)
      |> IO.iodata_to_binary()
    end

    test "one series per machine, the worst member deciding, and none without members" do
      out =
        render_versions([
          member("metadata", "vnode_1", 2),
          member("metadata", "vnode_2", 3),
          member("ring", "ring", 2)
        ])

      assert out =~ ~s(malachi_ra_machine_version{machine="metadata",kind="effective"} 3\n)
      assert out =~ ~s(malachi_ra_machine_version{machine="metadata",kind="supported"} 2\n)
      assert out =~ ~s(malachi_ra_machine_version{machine="ring",kind="effective"} 2\n)
      assert out =~ ~s(malachi_ra_machine_version_stuck{machine="metadata"} 1\n)
      assert out =~ ~s(malachi_ra_machine_version_stuck{machine="ring"} 0\n)
      assert out =~ "# TYPE malachi_ra_machine_version gauge"
      # one series per machine, never per member
      refute out =~ "vnode_1"

      refute render_versions([]) =~ "malachi_ra_machine_version"
      refute render([]) =~ "malachi_ra_machine_version"
    end
  end
end
