defmodule Malachi.Metrics.Prometheus do
  @moduledoc """
  Renders the system snapshot (`Malachi.Metrics.get_system_metrics/0`) and the topic overview
  (`Malachi.Metadata.overview/1`) as the Prometheus **text exposition format** (version 0.0.4). Pure:
  takes the two maps, returns `iodata`. Every series is namespaced `malachi_`. Served from the dashboard's
  `/metrics` when the client asks for `text/plain` (content negotiation with the JSON dashboard payload).
  """

  alias Malachi.Histogram
  alias Malachi.Metadata
  alias Malachi.Metrics.ConsumeCounters

  @content_type "text/plain; version=0.0.4; charset=utf-8"

  @doc "The `Content-Type` a scraper expects for the exposition format."
  @spec content_type() :: String.t()
  def content_type, do: @content_type

  @doc """
  Builds the exposition text (as iodata) from a system snapshot, the topic overview, the storage flush
  histogram (`Malachi.Metrics.storage_flush_histogram/0`) and the retention counters
  (`Malachi.Metrics.retention_snapshot/0`; a node with none when omitted), the machine versions of
  the replicated state machine members this node hosts (`Malachi.Console.Reads.machine_versions/0`), the
  consumer group lag (`Malachi.Metrics.group_lag_snapshot/0`), and the blocked ranges
  (`Malachi.Metrics.blocked_ranges/0`, `nil` when no healer here has counted them), and how consumers were served
  (`Malachi.Metrics.ConsumeCounters.snapshot/0`).
  """
  @spec export(map(), [map()], map(), map(), [map()], map(), non_neg_integer() | nil, map()) :: iodata()
  def export(
        system,
        topics,
        flush,
        retention \\ empty_retention(),
        machine_versions \\ [],
        group_lag \\ %{records: [], unmeasured: 0},
        blocked_ranges \\ nil,
        consume \\ ConsumeCounters.snapshot()
      ) do
    mem = system.memory
    ops = system.operations

    [
      metric("malachi_up", :gauge, "1 while the metrics endpoint is serving", [{[], 1}]),
      metric("malachi_process_count", :gauge, "BEAM process count", [{[], system.process_count}]),
      metric("malachi_process_limit", :gauge, "BEAM process limit", [{[], system.process_limit}]),
      metric("malachi_run_queue", :gauge, "BEAM run-queue length", [{[], system.run_queue}]),
      metric("malachi_schedulers_online", :gauge, "Online schedulers", [{[], system.schedulers_online}]),
      metric("malachi_ets_tables", :gauge, "ETS table count", [{[], system.ets_tables}]),
      metric("malachi_uptime_seconds", :gauge, "Node uptime in seconds", [{[], system.uptime_seconds}]),
      metric("malachi_memory_bytes", :gauge, "BEAM memory by kind (bytes)", [
        {[kind: "total"], mb_to_bytes(mem.total_mb)},
        {[kind: "processes"], mb_to_bytes(mem.processes_mb)},
        {[kind: "ets"], mb_to_bytes(mem.ets_mb)},
        {[kind: "atom"], mb_to_bytes(mem.atom_mb)},
        {[kind: "binary"], mb_to_bytes(mem.binary_mb)}
      ]),
      metric("malachi_io_bytes_total", :counter, "Bytes transferred over all ports", [
        {[direction: "input"], system.io.input_bytes},
        {[direction: "output"], system.io.output_bytes}
      ]),
      metric("malachi_atom_count", :gauge, "Atoms in the atom table", [{[], system.atom_table.atom_count}]),
      metric("malachi_atom_limit", :gauge, "Atom-table limit", [{[], system.atom_table.atom_limit}]),
      metric("malachi_rate_limit_blocked_total", :counter, "Requests blocked by rate limiting", [
        {[action: "auth"], system.rate_limiting.auth_blocked},
        {[action: "publish"], system.rate_limiting.publish_blocked},
        {[action: "publish_bytes"], system.rate_limiting.publish_bytes_blocked},
        {[action: "subscribe"], system.rate_limiting.subscribe_blocked},
        # Login throttling has no series here: it is `malachi_dashboard_auth_total{outcome="blocked"}`, and a
        # second series for the same event would count it twice in a `sum by (action)`.
        {[action: "dashboard_api"], system.rate_limiting.dashboard_api_blocked},
        {[action: "api_token"], system.rate_limiting.api_token_blocked}
      ]),
      metric("malachi_connection_limit_blocked_total", :counter, "Connections blocked by limits", [
        {[], system.rate_limiting.connection_blocks}
      ]),
      metric(
        "malachi_socket_hand_off_failed_total",
        :counter,
        "Accepted sockets whose ownership hand-off to their connection process failed",
        [{[], system.connections.hand_off_failed}]
      ),
      metric(
        "malachi_segments_refused_insufficient_replicas_total",
        :counter,
        "New active segments refused because the membership view held fewer brokers than the replica floor",
        [{[], system.segments.refused_insufficient_replicas}]
      ),
      metric("malachi_failed_auth_total", :counter, "Failed authentication attempts", [
        {[], system.security.failed_auth_attempts}
      ]),
      metric("malachi_account_lockouts_total", :counter, "Account lockouts triggered", [
        {[], system.security.account_lockouts}
      ]),
      metric("malachi_active_sessions", :gauge, "Active authenticated sessions", [{[], system.security.active_sessions}]),
      metric("malachi_active_lockouts", :gauge, "Currently locked-out accounts", [{[], system.security.active_lockouts}]),
      metric("malachi_dashboard_auth_total", :counter, "Dashboard authentication outcomes", [
        {[outcome: "success"], system.security.dashboard.auth_success},
        {[outcome: "failed"], system.security.dashboard.auth_failed},
        {[outcome: "blocked"], system.security.dashboard.auth_blocked}
      ]),
      metric("malachi_tls_handshakes_total", :counter, "TLS handshake outcomes", [
        {[outcome: "success"], system.tls.handshakes_success},
        {[outcome: "failed"], system.tls.handshakes_failed}
      ]),
      metric("malachi_tls_enabled", :gauge, "1 if TLS is enabled", [{[], bool(system.tls.enabled)}]),
      metric("malachi_records_produced_total", :counter, "Records appended across all topics", [
        {[], ops.records_produced}
      ]),
      metric("malachi_bytes_produced_total", :counter, "Value bytes appended across all topics", [
        {[], ops.bytes_produced}
      ]),
      metric("malachi_records_consumed_total", :counter, "Records read across all topics", [{[], ops.records_consumed}]),
      metric("malachi_auth_attempts_total", :counter, "Authentication attempts by result", [
        {[result: "ok"], ops.auth_ok},
        {[result: "error"], ops.auth_error}
      ]),
      metric("malachi_replication_commits_total", :counter, "Quorum replications by result", [
        {[result: "ok"], ops.replication_ok},
        {[result: "no_quorum"], ops.replication_no_quorum}
      ]),
      metric(
        "malachi_storage_integrity_failures_total",
        :counter,
        "Segments that failed checksum verification, by reason (non-zero means data at rest is damaged)",
        [
          {[reason: "bad_crc"], ops.integrity_bad_crc},
          {[reason: "bad_magic"], ops.integrity_bad_magic},
          {[reason: "incomplete"], ops.integrity_incomplete},
          {[reason: "short_copy"], ops.integrity_short_copy},
          {[reason: "bad_index"], ops.integrity_bad_index}
        ]
      ),
      metric("malachi_producer_streams_total", :counter, "Producer streams on this node, by what happened to them", [
        {[event: "opened"], ops.producer_streams_opened},
        {[event: "closed"], ops.producer_streams_closed},
        {[event: "moved"], ops.producer_streams_moved}
      ]),
      metric("malachi_producer_streams_open", :gauge, "Producer streams open on this node", [
        {[], ops.producer_streams_open}
      ]),
      metric(
        "malachi_purges_total",
        :counter,
        "Manual purges by outcome (applied moved a logical start, nothing moved none, refused), kind of point " <>
          "(before, position, group, other) and whether a data subject request came with it",
        Enum.map(ops.purges, &{[result: &1.result, kind: &1.kind, request: &1.request], &1.count})
      ),
      metric(
        "malachi_purged_offsets_total",
        :counter,
        "Offsets manual purges stopped serving to every reader (a logical purge: the bytes stay on disk)",
        [{[], ops.purged_offsets}]
      ),
      metric(
        "malachi_segments_sealed_with_loss_total",
        :counter,
        "Single-copy segments sealed past a rotted tail, declaring offsets lost that no copy can serve",
        [{[], ops.segments_sealed_with_loss}]
      ),
      metric(
        "malachi_offsets_declared_lost_total",
        :counter,
        "Offsets those seals declared lost: bound=exact counted exactly, bound=upper an upper bound past a " <>
          "stretch that could not be read; offsets, not records",
        [{[bound: "exact"], ops.offsets_lost_exact}, {[bound: "upper"], ops.offsets_lost_upper}]
      ),
      metric(
        "malachi_storage_failures_total",
        :counter,
        "Storage operations that failed on a segment copy, which was then taken out of service, by reason " <>
          "(enospc is a full volume, eio a failing device)",
        [
          {[reason: "enospc"], ops.storage_failure_enospc},
          {[reason: "eio"], ops.storage_failure_eio},
          {[reason: "eacces"], ops.storage_failure_eacces},
          {[reason: "other"], ops.storage_failure_other}
        ]
      ),
      metric(
        "malachi_storage_scrub_segments_total",
        :counter,
        "Segments the integrity scrub has processed (a total that stops advancing means it stopped)",
        [
          {[result: "verified"], ops.scrub_segments_verified},
          {[result: "repaired"], ops.scrub_segments_repaired},
          {[result: "unrepairable"], ops.scrub_segments_unrepairable}
        ]
      ),
      metric(
        "malachi_cluster_orphaned_fences_total",
        :counter,
        "Segments fenced whose control-plane seal failed, and the ones a heal pass has since reconciled " <>
          "(detected rising while reconciled stays flat means a range is stuck for writes)",
        [
          {[result: "detected"], ops.orphaned_fences},
          {[result: "reconciled"], ops.fences_reconciled}
        ]
      ),
      metric(
        "malachi_cluster_sealed_copies_settled_total",
        :counter,
        "Copies of sealed segments settled against the length the control plane recorded, by the heal pass or by " <>
          "the node " <>
          "that trims (trimmed means the " <>
          "copy held records past its segment's sealed end, which is a defect that reached disk; " <>
          "recorded_size_below is a copy holding exactly its seal's records that measures above the recorded " <>
          "byte_size, which may mean the recorded size is the low one)",
        [
          {[result: "fenced"], ops.sealed_copies_fenced},
          {[result: "trimmed"], ops.sealed_copies_trimmed},
          {[result: "failed"], ops.sealed_copies_unsettled},
          {[result: "recorded_size_below"], ops.sealed_copies_recorded_below}
        ]
      ),
      metric(
        "malachi_cluster_sealed_records_dropped_total",
        :counter,
        "Records dropped from copies that held them past their segment's sealed end",
        [{[], ops.sealed_records_dropped}]
      ),
      metric(
        "malachi_broker_reconcile_degraded_total",
        :counter,
        "Ticks on which the broker's control plane reconcile did not complete (the node keeps serving " <>
          "from the view it holds, which goes stale: a rising total means the control plane is not answering)",
        for(%{reason: reason, count: count} <- ops.reconcile_degraded, do: {[reason: to_string(reason)], count})
      ),
      metric(
        "malachi_unexpected_messages_total",
        :counter,
        "Messages a long-lived server had no clause for and dropped (or answered unknown_call) instead of " <>
          "crashing (non-zero outside a rolling upgrade means a bug)",
        unexpected_message_samples(ops.unexpected_messages)
      ),
      metric(
        "malachi_dist_busy_total",
        :counter,
        "Processes the VM suspended because a peer's distribution buffer was full, by peer and sender (a total " <>
          "that keeps growing on one peer means that peer reads slower than this node sends to it)",
        for(
          %{peer: peer, sender: sender, count: count} <- system.distribution.busy,
          do: {[peer: peer, sender: sender], count}
        )
      ),
      metric(
        "malachi_dist_buffer_busy_limit_bytes",
        :gauge,
        "Distribution buffer busy limit the VM applies, per peer (MALACHI_DIST_BUF_BUSY_LIMIT_KB)",
        [{[], system.distribution.buffer_busy_limit_bytes}]
      ),
      histogram(
        "malachi_storage_flush_duration_seconds",
        "Group-commit flush latency: the write plus sync every acknowledged produce waits behind",
        "flush latency",
        flush
      ),
      metric("malachi_storage_flushed_bytes_total", :counter, "Encoded bytes made durable by group-commit flushes", [
        {[], flush.bytes}
      ]),
      metric(
        "malachi_storage_flushed_records_total",
        :counter,
        "Records made durable by group-commit flushes (divided by the flush count: records per sync)",
        [{[], flush.records}]
      ),
      topic_metrics(topics),
      retention_metrics(retention),
      group_lag_metrics(group_lag),
      blocked_ranges_metric(blocked_ranges),
      machine_version_metrics(machine_versions),
      consume_metrics(consume)
    ]
  end

  defp consume_metrics(consume) do
    inflated = for {{:inflated, reason}, pages} <- Enum.sort(consume), do: {"inflated", to_string(reason), pages}

    [
      metric(
        "malachi_consume_pages_total",
        :counter,
        "Pages of records sent to consumers: stored in the batches they are stored in, inflated record by record " <>
          "for the reason given",
        for {mode, reason, pages} <- [{"stored", "none", Map.fetch!(consume, {:page, :stored})} | inflated] do
          {[mode: mode, reason: reason], pages}
        end
      ),
      sealed_reads_metric(consume)
    ]
  end

  defp sealed_reads_metric(consume) do
    metric(
      "malachi_consume_sealed_reads_total",
      :counter,
      "Reads of sealed segments for consumers, by path: local read this node's copy in the consumer's own process, " <>
        "server asked a replication server, here or on another node",
      for(path <- [:local, :server], do: {[path: to_string(path)], Map.fetch!(consume, {:sealed_read, path})})
    )
  end

  @doc "What `Malachi.Metrics.retention_snapshot/0` answers on a node that never swept nor skipped."
  @spec empty_retention() :: map()
  def empty_retention do
    %{
      skips: [],
      expired: [],
      ttl_reclaimed: [],
      ttl_filtered: [],
      orphans_left: [],
      orphans_removed: 0,
      unresolved_policies: [],
      held: [],
      group_lags: [],
      pinned: [],
      pin_overrides: [],
      backlogs: [],
      backlog_refused: [],
      failures: Map.new(Malachi.Metrics.retention_failure_replies(), &{&1, 0}),
      sweeps: %{buckets: Enum.map(Histogram.edges(), &{&1, 0}), count: 0, sum_us: 0, created: 0.0}
    }
  end

  defp group_labels(row), do: [topic: row.topic, reader: row.reader, group: row.group]

  defp group_lag_metrics(group_lag) do
    [
      metric(
        "malachi_group_records_behind",
        :gauge,
        "Records of a topic a consumer group has not read, the active segments included, for every group that " <>
          "committed an offset there; reported by the node that leads the topic's metadata, so add the nodes up. " <>
          "After a range splits, what a group had left of it is not counted from its first commit in one of " <>
          "the new ranges until it commits in the others; reader=other adds up the groups past the label cap",
        Enum.map(group_lag.records, &{group_labels(&1), &1.records})
      ),
      metric(
        "malachi_group_lag_unmeasured",
        :gauge,
        "Consumer groups with no malachi_group_records_behind in the latest pass, because the node that leads " <>
          "one of the ranges they read did not say where it ends (it did not answer, or has yet to recover the range), " <>
          "or the metadata could not be read; a vnode with no leader reports nothing here",
        [{[], group_lag.unmeasured}]
      )
    ]
  end

  defp blocked_ranges_metric(blocked_ranges) do
    metric(
      "malachi_blocked_ranges",
      :gauge,
      "Ranges that refuse writes because too few replicas of their active segment are left to seal it, at the latest " <>
        "heal pass; reported by the node that heals them, so add the nodes up. No series means this node heals none, " <>
        "or could not read them, not that none is blocked",
      if(blocked_ranges == nil, do: [], else: [{[], blocked_ranges}])
    )
  end

  # The retention series. Skips carry `topic`, `reader` and `group`, which `Malachi.Metrics` keeps
  # bounded (a pair past its cap becomes reader=other with no name); expiries carry `topic` only, and
  # refusals the closed set of replies.
  defp retention_metrics(retention) do
    skip_labels = fn skip ->
      [
        topic: skip.topic,
        reader: skip.reader,
        group: skip.group,
        origin: skip.origin,
        span: skip.span,
        cause: skip.cause
      ]
    end

    [
      metric(
        "malachi_retention_skips_total",
        :counter,
        "Times a consumer was moved past data no longer served, counted once per distinct skip; " <>
          "cause=expired is data retention or an operator removed, cause=purged a stretch below the range's " <>
          "logical start (an operator's purge), cause=lost a stretch a seal declared lost or an ancestor's no copy " <>
          "that answered could read, cause=ttl messages removed after their TTL; origin=cursor is a reader that fell " <>
          "behind, origin=start one " <>
          "that had no position; " <>
          "reader=group names the group, reader=none is a fetch outside a group and reader=other a group " <>
          "folded by the label cap (both with an empty group)",
        Enum.map(retention.skips, &{skip_labels.(&1), &1.events})
      ),
      metric(
        "malachi_retention_offsets_skipped_total",
        :counter,
        "Offsets those skips stepped over: exact for span=exact, an upper bound for span=upper_bound " <>
          "(an ancestor's whole range, of which the reader gets only its key slice), 0 for span=unknown; " <>
          "offsets, not records lost",
        Enum.map(retention.skips, &{skip_labels.(&1), &1.offsets})
      ),
      metric(
        "malachi_retention_segments_expired_total",
        :counter,
        "Sealed segments the retention sweep expired, per topic, those that went for their messages' TTL apart",
        Enum.map(retention.expired, &{[topic: &1.topic], &1.segments})
      ),
      metric(
        "malachi_retention_bytes_expired_total",
        :counter,
        "Bytes the retention sweep expired, per topic",
        Enum.map(retention.expired, &{[topic: &1.topic], &1.bytes})
      ),
      metric(
        "malachi_ttl_segments_reclaimed_total",
        :counter,
        "Sealed segments the retention sweep removed because every message in them was past its TTL, per topic",
        Enum.map(retention.ttl_reclaimed, &{[topic: &1.topic], &1.segments})
      ),
      metric(
        "malachi_ttl_bytes_reclaimed_total",
        :counter,
        "Bytes of those segments, per topic",
        Enum.map(retention.ttl_reclaimed, &{[topic: &1.topic], &1.bytes})
      ),
      metric(
        "malachi_ttl_offsets_filtered_total",
        :counter,
        "Offsets consumer reads passed because their messages were past their TTL and still stored, per topic; " <>
          "counted again each time they are read, and an upper bound where a range reads the history of the one it split from",
        Enum.map(retention.ttl_filtered, &{[topic: &1.topic], &1.offsets})
      ),
      metric(
        "malachi_retention_orphan_directories_left_total",
        :counter,
        "Replica directories an expire left behind because the replica did not answer its delete, per topic; " <>
          "the orphan sweeper reclaims them and counts that separately",
        Enum.map(retention.orphans_left, &{[topic: &1.topic], &1.directories})
      ),
      metric(
        "malachi_retention_orphan_directories_removed_total",
        :counter,
        "Replica directories the orphan sweeper reclaimed; read against " <>
          "malachi_retention_orphan_directories_left_total to see whether it is keeping up",
        [{[], retention.orphans_removed}]
      ),
      metric(
        "malachi_retention_unresolved_policy_sweeps_total",
        :counter,
        "Sweeps that found a topic bound to a policy name they could not resolve and expired nothing " <>
          "of it, per topic; a series that keeps moving is a binding an operator has to fix",
        Enum.map(retention.unresolved_policies, &{[topic: &1.topic], &1.sweeps})
      ),
      metric(
        "malachi_retention_expire_failures_total",
        :counter,
        "Segment deletes the control plane refused during a retention sweep, by reply",
        Enum.map(Malachi.Metrics.retention_failure_replies(), &{[reply: &1], Map.get(retention.failures, &1, 0)})
      ),
      metric(
        "malachi_retention_held_segments",
        :gauge,
        "Sealed segments a legal hold kept from the latest retention sweep, per held topic",
        Enum.map(retention.held, &{[topic: &1.topic], &1.segments})
      ),
      metric(
        "malachi_retention_held_bytes",
        :gauge,
        "Bytes on disk a legal hold kept from the latest retention sweep, per held topic",
        Enum.map(retention.held, &{[topic: &1.topic], &1.bytes})
      ),
      metric(
        "malachi_retention_group_unread_bytes",
        :gauge,
        "Bytes on disk of sealed segments a consumer group its topic's policy lists has not read, at the " <>
          "latest retention sweep; the active segment is not counted, and a segment read in part counts in " <>
          "proportion; reader=other sums the groups folded by the label cap",
        Enum.map(retention.group_lags, &{group_labels(&1), &1.unread_bytes})
      ),
      metric(
        "malachi_retention_group_headroom_seconds",
        :gauge,
        "Time left before age retention removes the oldest sealed data that group has not read, the pin's " <>
          "max_pin_age_ms included when it is on; 0 in a sweep where max_pin_bytes releases some of it, which " <>
          "malachi_retention_pinned_bytes shows coming; no series while nothing it has not read can expire by age",
        for(%{headroom_ms: ms} = lag when is_integer(ms) <- retention.group_lags, do: {group_labels(lag), ms / 1000})
      ),
      metric(
        "malachi_retention_segments_pinned",
        :gauge,
        "Sealed segments a consumer group kept from the latest retention sweep because it has not read them; " <>
          "one that two groups keep counts for both",
        Enum.map(retention.pinned, &{group_labels(&1), &1.segments})
      ),
      metric(
        "malachi_retention_pinned_bytes",
        :gauge,
        "Bytes on disk of those segments",
        Enum.map(retention.pinned, &{group_labels(&1), &1.bytes})
      ),
      metric(
        "malachi_retention_pin_overrides_total",
        :counter,
        "Sealed segments the sweep deleted although a consumer group had not read them, because the pin " <>
          "reached a cap: cap=age is max_pin_age_ms, cap=bytes is max_pin_bytes",
        Enum.map(retention.pin_overrides, &{[topic: &1.topic, cap: &1.cap], &1.segments})
      ),
      metric(
        "malachi_backlog_bytes",
        :gauge,
        "Sealed bytes the slowest counted consumer group of a topic under a backlog quota has not read; every " <>
          "node reports the same topics, so take the maximum across nodes, not the sum",
        Enum.map(retention.backlogs, &{[topic: &1.topic], &1.bytes})
      ),
      metric(
        "malachi_backlog_limit_bytes",
        :gauge,
        "The backlog quota of those topics (backlog_max_bytes)",
        Enum.map(retention.backlogs, &{[topic: &1.topic], &1.limit})
      ),
      metric(
        "malachi_backlog_refused_total",
        :counter,
        "Appends this node refused with backlog_full, per topic",
        Enum.map(retention.backlog_refused, &{[topic: &1.topic], &1.appends})
      ),
      histogram(
        "malachi_retention_sweep_duration_seconds",
        "Retention sweep duration; its count is the number of sweeps this node ran (only the leader sweeps)",
        "retention sweep",
        retention.sweeps
      )
    ]
  end

  # One series per replicated state machine, not per member: a sharded control plane runs a metadata member
  # per vnode, and a label per member would grow with the ring. The worst member decides: the highest
  # effective version, and stuck when any member is. The per member detail is `GET /api/v1/cluster`.
  defp machine_version_metrics([]), do: []

  defp machine_version_metrics(versions) do
    by_machine = versions |> Enum.group_by(& &1.machine) |> Enum.sort()

    [
      metric(
        "malachi_ra_machine_version",
        :gauge,
        "Replicated state machine version on this node: the highest effective version among its members, " <>
          "and the version this release supports",
        Enum.flat_map(by_machine, fn {machine, members} ->
          [
            {[machine: machine, kind: "effective"], members |> Enum.map(& &1.effective) |> Enum.max()},
            {[machine: machine, kind: "supported"], members |> Enum.map(& &1.supported) |> Enum.max()}
          ]
        end)
      ),
      metric(
        "malachi_ra_machine_version_stuck",
        :gauge,
        "1 while a member of this replicated state machine on this node met a version above what this " <>
          "release supports and stopped applying its log until the node runs newer code",
        Enum.map(by_machine, fn {machine, members} -> {[machine: machine], bool(Enum.any?(members, & &1.stuck))} end)
      )
    ]
  end

  # A Prometheus histogram in seconds: one cumulative `_bucket` per edge, the `+Inf` bucket (every flush),
  # then `_sum` and `_count`. Buckets rather than a summary's quantiles because buckets subtract: two
  # scrapes give the distribution of the flushes between them, and nodes add up, neither of which a
  # quantile allows. `_created` (when the histogram began, which is how a reader tells a restarted node
  # from one whose counters kept growing) follows as a gauge of its own: this endpoint serves the 0.0.4
  # text format, where a histogram family has no `_created` sample.
  defp histogram(name, help, what, %{buckets: buckets, count: count, sum_us: sum_us, created: created}) do
    bucket_name = name <> "_bucket"

    [
      header(name, :histogram, help),
      Enum.map(buckets, fn {edge_us, below} -> sample(bucket_name, [le: us_to_seconds(edge_us)], below) end),
      sample(bucket_name, [le: "+Inf"], count),
      sample(name <> "_sum", [], us_to_seconds(sum_us)),
      sample(name <> "_count", [], count),
      metric(
        name <> "_created",
        :gauge,
        "Unix time the #{what} histogram began (changes when the node restarts)",
        [
          {[], created}
        ]
      )
    ]
  end

  defp unexpected_message_samples(counts),
    do: for(%{server: server, kind: kind, count: count} <- counts, do: {[server: server, kind: kind], count})

  # Prometheus convention is base units, so latencies are exposed in seconds, not microseconds.
  defp us_to_seconds(us), do: us / 1_000_000

  # One block per per-topic series: a single HELP/TYPE then a sample per topic (labeled by name).
  defp topic_metrics([]), do: []

  defp topic_metrics(topics) do
    [
      metric(
        "malachi_segments",
        :gauge,
        "Segments of the whole cluster by storage format and state, as this node's view of the control plane has " <>
          "them. Every node reports the same segments: take one node, never the sum",
        for(
          {format, by_state} <- topics |> Metadata.sum_segment_formats() |> Enum.sort(),
          {state, count} <- Enum.sort(by_state),
          do: {[format: format, state: state], count}
        )
      ),
      metric("malachi_topic_ranges", :gauge, "Ranges per topic", samples(topics, & &1.range_count)),
      metric(
        "malachi_topic_ranges_active",
        :gauge,
        "Active ranges per topic",
        samples(topics, & &1.active_range_count)
      ),
      metric("malachi_topic_segments", :gauge, "Segments per topic", samples(topics, & &1.segment_count)),
      metric("malachi_topic_bytes", :gauge, "Stored bytes per topic", samples(topics, & &1.total_bytes)),
      metric("malachi_topic_consumer_groups", :gauge, "Consumer groups per topic", samples(topics, &length(&1.groups))),
      metric(
        "malachi_domain_violations",
        :gauge,
        "Segments spanning fewer than min_domains failure domains, per topic (0 unless configured, absent while unmeasured)",
        for(%{domain_violations: count} = topic when not is_nil(count) <- topics, do: {[topic: topic.name], count})
      )
    ]
  end

  defp samples(topics, value_fun), do: Enum.map(topics, fn t -> {[topic: t.name], value_fun.(t)} end)

  # --- exposition format ---

  defp metric(name, type, help, samples) do
    [header(name, type, help), Enum.map(samples, fn {labels, value} -> sample(name, labels, value) end)]
  end

  defp header(name, type, help), do: ["# HELP ", name, " ", help, "\n# TYPE ", name, " ", Atom.to_string(type), "\n"]

  defp sample(name, labels, value), do: [name, labels(labels), " ", value(value), "\n"]

  defp labels([]), do: ""

  defp labels(labels) do
    inner =
      labels
      |> Enum.map(fn {key, value} -> [Atom.to_string(key), "=\"", escape(to_string(value)), "\""] end)
      |> Enum.intersperse(",")

    ["{", inner, "}"]
  end

  defp value(v) when is_integer(v), do: Integer.to_string(v)
  defp value(v) when is_float(v), do: Float.to_string(v)

  # Label values must escape backslash, double-quote, and newline (Prometheus text format).
  defp escape(string) do
    string
    |> String.replace("\\", "\\\\")
    |> String.replace("\"", "\\\"")
    |> String.replace("\n", "\\n")
  end

  defp mb_to_bytes(mb), do: round(mb * 1_048_576)
  defp bool(true), do: 1
  defp bool(false), do: 0
end
