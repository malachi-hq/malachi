defmodule Malachi.Metrics do
  @moduledoc """
  Real-time operational and security metrics kept in ETS (atomic `update_counter`), plus a
  periodically-sampled system snapshot and its recent history.

  The `increment_*`/`record_*` functions bump counters on the hot path (fast, lock-free), rate-limit and
  connection-limit blocks, failed socket hand-offs, auth failures and account lockouts, audit events,
  dashboard-auth outcomes, and TLS handshakes; `get_system_metrics/0` reads the live BEAM snapshot
  (memory, processes, io) folded together with those counters, and `get_history/1` returns the recent
  snapshots. A counter is created on first touch, so callers never need to initialize one.
  """
  use GenServer
  require Logger
  alias Malachi.Auth.{LockoutManager, SessionManager}
  alias Malachi.Cluster.{DistBuffer, StallMonitor}
  alias Malachi.Histogram
  alias Malachi.I18n
  alias Malachi.Metrics.ConsumeCounters
  alias Malachi.Telemetry.MetricsReporter
  alias Malachi.Text
  alias Malachi.UnexpectedMessage

  @metrics_table :malachi_metrics

  # The closed label set of `record_reconcile_degraded/2`; see `Malachi.Telemetry.reconcile_degraded/1`.
  @reconcile_degraded_reasons [:skipped, :down, :timeout]
  # The storage flush numbers live in :atomics reached through :persistent_term, not in ETS. Every
  # segment's owner flushes on its own, so tens of thousands of writers a second hit the same few
  # counters, and an ETS row serializes concurrent writers to one key while an :atomics add takes no lock
  # at all. persistent_term is read-mostly by design (a put triggers a global scan), so the term is put
  # once, at the first init, and reused by every restart after it.
  @storage_flush_key {__MODULE__, :storage_flush}
  @flushed_bytes_slot 1
  @flushed_records_slot 2

  # Retention. The skip and expiry counters live in the ETS table under tuple keys, off the hot path: a
  # skip is counted only when a reader was actually moved past missing data, and an expiry once per
  # segment a sweep tried. The sweep duration histogram is shaped like the flush one.
  @retention_sweep_key {__MODULE__, :retention_sweep}
  # The {topic, group} pairs admitted as their own label, so the exported series stay bounded however many
  # groups clients invent (`:retention_metrics_max_groups`).
  @retention_groups_table :malachi_retention_groups
  # The same for the consumer group lag (`:group_metrics_max_groups`), each pair with the reporter that named it.
  # A table of its own: these groups come and go with every report, while one admitted above stays admitted.
  @lag_groups_table :malachi_lag_groups
  @default_max_groups 1000
  # Every refusal a delete can get, so each has a series at zero from boot (`Retention.reply_label/1`).
  @retention_failure_replies [:migrating, :segment_active, :legal_hold, :last_segment, :other]

  @doc "Starts the metrics server (owns the ETS counter table)."
  def start_link(_) do
    GenServer.start_link(__MODULE__, :ok, name: __MODULE__)
  end

  @doc """
  Increment rate limit blocked counter for specific action.
  """
  def increment_rate_limit_blocked(action) do
    key = {:rate_limit_blocked, action}
    :ets.update_counter(@metrics_table, key, {2, 1}, {key, 0})
    :ok
  end

  @doc """
  Increment connection limit blocked counter.
  """
  def increment_connection_limit_blocked do
    :ets.update_counter(@metrics_table, :connection_limit_blocked, {2, 1}, {:connection_limit_blocked, 0})
    :ok
  end

  @doc """
  Increment the counter of accepted sockets whose ownership hand-off to their connection process failed
  (see `Malachi.TCPAcceptor`). For `:gen_tcp` that is any `controlling_process/2` error; for `:ssl` it
  is only the case where the TLS connection process was already gone, since an ssl hand-off to a dead
  process returns `:ok` and the socket ends on its own.
  """
  def increment_socket_hand_off_failed do
    :ets.update_counter(@metrics_table, :socket_hand_off_failed, {2, 1}, {:socket_hand_off_failed, 0})
    :ok
  end

  @doc """
  Increment the counter of new active segments a frontend refused to open because the membership view it
  placed them by held fewer brokers than the replica floor (`Malachi.Broker.replica_floor/1`). Each one is a
  produce answered `insufficient_replicas`, which stored nothing and is sent again by the client. A broker
  can run where the metrics server does not (a peer node of the multinode tests): the refusal is then not
  counted, rather than failing the produce over a counter.
  """
  def increment_segment_refused_insufficient_replicas do
    key = :segment_refused_insufficient_replicas
    if :ets.whereis(@metrics_table) != :undefined, do: :ets.update_counter(@metrics_table, key, {2, 1}, {key, 0})
    :ok
  end

  # --- operation counters (fed by the telemetry -> metrics reporter, O4) ---

  @doc "Records `count` records and `bytes` value bytes produced (from the produce telemetry event)."
  def record_produce(count, bytes) do
    :ets.update_counter(@metrics_table, :records_produced, {2, count}, {:records_produced, 0})
    :ets.update_counter(@metrics_table, :bytes_produced, {2, bytes}, {:bytes_produced, 0})
    :ok
  end

  @doc "Records `count` records consumed (from the consume telemetry event)."
  def record_consume(count) do
    :ets.update_counter(@metrics_table, :records_consumed, {2, count}, {:records_consumed, 0})
    :ok
  end

  @doc """
  Records one group-commit flush (from the storage flush telemetry event): `duration_us` into the latency
  histogram, plus the bytes and records it made durable.

  Four lock-free adds, not one atomic write: a scrape that lands between them can see a flush in the
  count before its duration is in the sum, which skews a windowed mean by at most one flush. A no-op when
  `Malachi.Metrics` never started, so a store used on its own does not need it.
  """
  @spec record_flush(non_neg_integer(), non_neg_integer(), non_neg_integer()) :: :ok
  def record_flush(duration_us, bytes, records) do
    case :persistent_term.get(@storage_flush_key, nil) do
      nil ->
        :ok

      %{histogram: histogram, totals: totals} ->
        :ok = Histogram.record(histogram, duration_us)
        :ok = :atomics.add(totals, @flushed_bytes_slot, bytes)
        :atomics.add(totals, @flushed_records_slot, records)
    end
  end

  @doc """
  The storage flush histogram as the Prometheus exporter needs it: the count of flushes at or below each
  of `Malachi.Histogram.edges/0`, the total count and the sum in microseconds, the durability totals, and
  `created`, the Unix time in seconds when this node's histogram began.

  `created` is what tells two scrapes of one histogram from scrapes on either side of a node restart: it
  changes only when the node boots again, never on a `Malachi.Metrics` restart, which keeps the samples.
  Counters alone cannot tell, since a restarted node can flush past its old totals before the next scrape.
  Kept out of `get_system_metrics/0`, which is snapshotted every second and sent to the dashboard, neither
  of which has any use for the buckets. All zeros when `Malachi.Metrics` never started.
  """
  @spec storage_flush_histogram() :: %{
          buckets: [{float(), non_neg_integer()}],
          count: non_neg_integer(),
          sum_us: non_neg_integer(),
          bytes: non_neg_integer(),
          records: non_neg_integer(),
          created: float()
        }
  def storage_flush_histogram do
    case :persistent_term.get(@storage_flush_key, nil) do
      nil ->
        Map.merge(histogram_snapshot(nil), %{bytes: 0, records: 0})

      state ->
        Map.merge(storage_flush_totals(state), histogram_snapshot(state))
    end
  end

  # A histogram kept in :persistent_term as the Prometheus exporter renders it: the cumulative buckets,
  # the count and the sum in microseconds, and when it began. All zeros when it was never created.
  defp histogram_snapshot(nil), do: %{buckets: Enum.map(Histogram.edges(), &{&1, 0}), count: 0, sum_us: 0, created: 0.0}

  defp histogram_snapshot(%{histogram: histogram, created: created}) do
    # The count comes from the same pass as the buckets, so `+Inf` is never below the last edge.
    {buckets, count} = Histogram.cumulative(histogram)
    %{buckets: buckets, count: count, sum_us: Histogram.sum(histogram), created: created}
  end

  # The flush summary the dashboard shows: totals plus percentiles cumulative since the node booted (the
  # histogram never decays). A windowed view comes from subtracting two scrapes of the exported buckets.
  defp storage_flush_summary do
    case :persistent_term.get(@storage_flush_key, nil) do
      nil ->
        %{count: 0, sum_us: 0, bytes: 0, records: 0, p50_us: 0.0, p99_us: 0.0, p999_us: 0.0}

      %{histogram: histogram} = state ->
        Map.merge(storage_flush_totals(state), %{
          p50_us: Histogram.percentile(histogram, 50),
          p99_us: Histogram.percentile(histogram, 99),
          p999_us: Histogram.percentile(histogram, 99.9)
        })
    end
  end

  defp storage_flush_totals(%{histogram: histogram, totals: totals}) do
    %{
      count: Histogram.count(histogram),
      sum_us: Histogram.sum(histogram),
      bytes: :atomics.get(totals, @flushed_bytes_slot),
      records: :atomics.get(totals, @flushed_records_slot)
    }
  end

  @doc """
  Records one skip (from the retention skip telemetry event): a reader of `group` on `topic` was moved
  past `offsets` offsets no longer served. Counted as one event and as the offsets, under the reader's
  `origin`, the skip's `span` and its `cause` (`:expired`, `:purged`, `:lost` or `:ttl`, see `Malachi.Broker.Skip`), so a
  loss to retention is never counted together with an operator's purge or with damage.

  The series carry WHICH KIND of reader they count (`reader`) beside the name (`group`): `:group` with
  the name as it is, `:none` with an empty name for a fetch outside a group (`group` is `nil`), and
  `:other` with an empty name for a group folded by the cap. Nothing reserves a group name, so the kind
  has to be its own label: with the name alone, a group a client called `"__other__"` would share a
  series with the folded ones, and one called `""` with a fetch outside a group.

  A `{topic, group}` pair keeps its own name while fewer than `:retention_metrics_max_groups` (default
  1000) pairs have been admitted on this node, and is folded into `:other` after that, so a client
  inventing group names cannot grow the scrape without bound. The per-topic sum stays exact. Admission
  is check-then-insert across the few processes that report (one skip reporter per data-plane shard), so
  concurrent first skips can admit a pair or two past the cap: a bound, not an exact limit.
  """
  @spec record_retention_skip(String.t(), String.t() | nil, atom(), atom(), atom(), non_neg_integer()) :: :ok
  def record_retention_skip(topic, group, origin, span, cause, offsets) do
    {reader, label} = retention_reader(topic, group)
    key = {:retention_skip, topic, reader, label, origin, span, cause}
    :ets.update_counter(@metrics_table, key, [{2, 1}, {3, offsets}], {key, 0, 0})
    # What a consumer's own committed position lost, in one counter the history keeps.
    if origin == :cursor and cause == :expired do
      :ets.update_counter(@metrics_table, :consumer_records_expired, {2, offsets}, {:consumer_records_expired, 0})
    end

    :ok
  end

  @doc "How many `{topic, group}` pairs have their own retention skip label on this node."
  @spec retention_group_count() :: non_neg_integer()
  def retention_group_count, do: :ets.info(@retention_groups_table, :size)

  # A fetch outside a group has no name to fold and takes no room in the cap.
  defp retention_reader(_topic, nil), do: {:none, ""}

  defp retention_reader(topic, group),
    do: group_label(@retention_groups_table, :retention_metrics_max_groups, {{topic, group}})

  # The label of the pair that keys `row`, admitted into `table` as that row while there is room.
  defp group_label(table, setting, row) do
    {_topic, group} = key = elem(row, 0)

    cond do
      :ets.member(table, key) ->
        {:group, group}

      :ets.info(table, :size) < Application.get_env(:malachi, setting, @default_max_groups) ->
        # `insert_new` losing a race only means another reporter admitted the same pair first.
        _ = :ets.insert_new(table, row)
        {:group, group}

      # The name is dropped rather than exported: keeping it is what the cap exists to prevent.
      true ->
        {:other, ""}
    end
  end

  @doc """
  Records what one expire answered (from the retention expire telemetry event): an expired segment
  (`:ok`) counts itself and its `bytes` under `topic`, apart from the others when its `cause` is `:ttl`, since
  nothing a reader could still have been given went with it; a segment already gone (`:no_such_segment`)
  counts nowhere, since an earlier sweep expired it; anything else is a refusal counted under its reply.
  """
  @spec record_retention_expire(String.t(), non_neg_integer(), atom(), atom()) :: :ok
  def record_retention_expire(topic, bytes, :ok, cause) do
    key = {if(cause == :ttl, do: :ttl_reclaimed, else: :retention_expired), topic}
    :ets.update_counter(@metrics_table, key, [{2, 1}, {3, bytes}], {key, 0, 0})
    :ok
  end

  def record_retention_expire(_topic, _bytes, :no_such_segment, _cause), do: :ok

  def record_retention_expire(_topic, _bytes, reply, _cause) do
    key = {:retention_expire_failure, if(reply in @retention_failure_replies, do: reply, else: :other)}
    :ets.update_counter(@metrics_table, key, {2, 1}, {key, 0})
    :ok
  end

  @doc "Records `offsets` offsets of `topic` a page left out because their messages are past their TTL."
  @spec record_ttl_filtered(String.t(), non_neg_integer()) :: :ok
  def record_ttl_filtered(topic, offsets) do
    key = {:ttl_filtered, topic}
    :ets.update_counter(@metrics_table, key, {2, offsets}, {key, 0})
    :ok
  end

  @doc """
  Records `count` replica directories an expire of `topic` left behind, because the replica holding them
  did not answer its delete (from the retention orphan telemetry event). The counterpart of what the
  orphan sweeper reclaims: the two together say whether the sweeper is keeping up.
  """
  @spec record_retention_orphan_left(String.t(), non_neg_integer()) :: :ok
  def record_retention_orphan_left(topic, count) do
    key = {:retention_orphan_left, topic}
    :ets.update_counter(@metrics_table, key, {2, count}, {key, 0})
    :ok
  end

  @doc """
  Records that a sweep found `topic` bound to a policy name it could not resolve, and expired nothing
  of it. Counted per sweep, so a name that stays unresolved keeps the series moving: the disk it holds
  is invisible otherwise, and the fix is a binding an operator has to make.
  """
  @spec record_retention_unresolved_policy(String.t(), non_neg_integer()) :: :ok
  def record_retention_unresolved_policy(topic, count) do
    key = {:retention_unresolved_policy, topic}
    :ets.update_counter(@metrics_table, key, {2, count}, {key, 0})
    :ok
  end

  @doc """
  The refusals the expire-failure counter keeps apart, by `Malachi.Cluster.Retention.reply_label/1`; any
  other reply counts as `:other`. The exporter lists every one, zero included.
  """
  @spec retention_failure_replies() :: [atom()]
  def retention_failure_replies, do: @retention_failure_replies

  @doc """
  Replaces `reporter`'s latest report of one `kind` with `report`:

    * `:held` - what legal holds kept from its sweep, topic to `segments` and `bytes`;
    * `:group_lag` - how far behind each listed consumer group is, `{group, topic}` to `unread_bytes` and
      `headroom_ms`. A pair past the group label cap is folded as `record_retention_skip/6` folds it, the
      bytes added and the least headroom kept;
    * `:pinned` - what each of those groups keeps past the other rules, `{group, topic}` to `segments` and
      `bytes`, folded the same way;
    * `:backlog` - the backlog of each topic under a quota, topic to `bytes` and `limit`, reported by this
      node's `Malachi.Retention.BacklogQuota`.

  A gauge, not a counter, kept per reporter: a node runs one retention coordinator per vnode it leads (or one
  for the node when the control plane is not sharded), each sweeping only its own topics, so each replaces
  only the rows it reported. A label missing from `report` (a released hold, a group no longer listed, or a
  coordinator that no longer leads its vnode) is dropped from that reporter's rows; the new values are
  written before the stale ones are dropped, so a scrape in between sees no topic vanish and return.

  A reporter that stops (its vnode moved to another node) never reports again, so the first report of a
  reporter has this server monitor it, and its rows go when it does.
  """
  @spec record_retention_report(:held | :group_lag | :pinned | :backlog, pid(), map()) :: :ok
  def record_retention_report(kind, reporter, report) when is_pid(reporter) and is_map(report) do
    put_report(kind, reporter, report_rows(kind, report))
  end

  defp put_report(kind, reporter, rows) do
    :ets.insert(@metrics_table, for({label, row} <- rows, do: {{:report, kind, reporter, label}, row}))

    for [label] <- :ets.match(@metrics_table, {{:report, kind, reporter, :"$1"}, :_}),
        not Map.has_key?(rows, label),
        do: :ets.delete(@metrics_table, {:report, kind, reporter, label})

    if :ets.insert_new(@metrics_table, {{:reporter, reporter}}),
      do: GenServer.cast(__MODULE__, {:watch_reporter, reporter})

    :ok
  end

  defp report_rows(:held, held),
    do: Map.new(held, fn {topic, %{segments: n, bytes: b}} -> {topic, %{segments: n, bytes: b}} end)

  defp report_rows(:backlog, backlogs),
    do: Map.new(backlogs, fn {topic, backlog} -> {topic, Map.take(backlog, [:bytes, :limit])} end)

  defp report_rows(:group_lag, lags), do: by_group_label(lags, [:unread_bytes, :headroom_ms])
  defp report_rows(:pinned, pinned), do: by_group_label(pinned, [:segments, :bytes])

  # Sorted, so which pairs the cap admits does not depend on the order of a map.
  defp by_group_label(report, fields) do
    for {{group, topic}, values} <- Enum.sort(report), reduce: %{} do
      rows ->
        {reader, name} = retention_reader(topic, group)
        row = Map.take(values, fields)
        Map.update(rows, {topic, reader, name}, row, &Map.merge(&1, row, fn field, a, b -> fold(field, a, b) end))
    end
  end

  # `nil` sorts after every number, so it stands only when no group of the fold has a headroom.
  defp fold(:headroom_ms, a, b), do: min(a, b)
  defp fold(_amount, a, b), do: a + b

  @doc """
  Replaces `reporter`'s latest report of how far behind the consumer groups it measures are
  (`Malachi.Consumer.LagReporter`): the records each has left, by `{group, topic}`, and the pairs it could not
  measure, which are counted and have no series.

  Labels are bounded as `record_retention_skip/6` bounds them, under `:group_metrics_max_groups` (default 1000)
  and with room of their own, which a pair gives back once its reporter no longer names it. One that is only
  unmeasured keeps its place, so a node that does not answer does not move a group in and out of `:other`.

  A name that is not valid text is exported with the bad bytes replaced, since a scraper would refuse the whole
  page for it; names that come out the same are added up.
  """
  @spec record_group_lag(
          pid(),
          %{Malachi.Metadata.group_topic() => non_neg_integer()},
          [Malachi.Metadata.group_topic()]
        ) :: :ok
  def record_group_lag(reporter, lags, unmeasured) when is_pid(reporter) and is_map(lags) and is_list(unmeasured) do
    named = MapSet.new(Map.keys(lags) ++ unmeasured, fn {group, topic} -> {topic, group} end)

    for [pair] <- :ets.match(@lag_groups_table, {:"$1", reporter}),
        pair not in named,
        do: :ets.delete(@lag_groups_table, pair)

    # A pair another reporter admitted is this one's from now on (its vnode changed hands on this node).
    for pair <- named, do: :ets.update_element(@lag_groups_table, pair, {2, reporter})

    # Sorted, so which pairs the cap admits does not depend on the order of a map.
    rows =
      for {{group, topic}, records} <- Enum.sort(lags), reduce: %{} do
        rows ->
          {reader, name} = group_label(@lag_groups_table, :group_metrics_max_groups, {{topic, group}, reporter})
          label = {Text.printable(topic), reader, Text.printable(name)}
          Map.update(rows, label, %{records: records}, &%{records: &1.records + records})
      end

    put_report(:group_records, reporter, rows)
    put_report(:group_unmeasured, reporter, %{all: %{groups: length(unmeasured)}})
  end

  @doc """
  The consumer group lag as the Prometheus exporter needs it: the `records` each group is behind on a topic
  (`topic`, `reader`, `group`), and how many groups could not be measured in the latest pass.
  """
  @spec group_lag_snapshot() :: %{records: [map()], unmeasured: non_neg_integer()}
  def group_lag_snapshot do
    records =
      for {{topic, reader, group}, row} <- report_snapshot(:group_records, :records),
          do: Map.merge(row, %{topic: topic, reader: reader, group: group})

    unmeasured = :ets.match(@metrics_table, {{:report, :group_unmeasured, :_, :all}, %{groups: :"$1"}})
    %{records: Enum.sort(records), unmeasured: unmeasured |> List.flatten() |> Enum.sum()}
  end

  @doc """
  Replaces `reporter`'s list of the `segments` whose range is blocked for lack of replicas (one healer per vnode this node
  leads, or one for the node), or drops it when it is `nil`: a healer that no longer leads, skipped its pass, or read no
  segment, knows nothing, and a zero would say that nothing is blocked.
  """
  @spec record_blocked_ranges(pid(), [Malachi.Metadata.segment_id()] | nil) :: :ok
  def record_blocked_ranges(reporter, nil) when is_pid(reporter), do: put_report(:blocked_ranges, reporter, %{})

  def record_blocked_ranges(reporter, segments) when is_pid(reporter) and is_list(segments),
    do: put_report(:blocked_ranges, reporter, %{all: %{segments: segments}})

  @doc "The blocked ranges of the vnodes this node heals, added up, or `nil` when no healer here has reported."
  @spec blocked_ranges() :: non_neg_integer() | nil
  def blocked_ranges do
    case blocked_reports() do
      [] -> nil
      reports -> reports |> Enum.map(&length/1) |> Enum.sum()
    end
  end

  @doc "The segments behind `blocked_ranges/0`: the ones the last pass of each healer here could not seal."
  @spec blocked_segments() :: [Malachi.Metadata.segment_id()]
  def blocked_segments, do: Enum.concat(blocked_reports())

  # A node whose metrics are not up (they restart on their own) has no report, and still answers for its copies.
  defp blocked_reports do
    for [segments] <- :ets.match(@metrics_table, {{:report, :blocked_ranges, :_, :all}, %{segments: :"$1"}}),
        do: segments
  rescue
    ArgumentError -> []
  end

  # One row per label. A topic belongs to one vnode, so one reporter names it; two do only while a vnode
  # split moves it between two vnodes this node leads, and then the larger report is the one that stands,
  # rather than a sum that would count the same disk twice.
  defp report_snapshot(kind, weight) do
    @metrics_table
    |> :ets.match({{:report, kind, :_, :"$1"}, :"$2"})
    |> Enum.group_by(&hd/1, &List.last/1)
    |> Enum.map(fn {label, rows} -> {label, Enum.max_by(rows, &Map.fetch!(&1, weight))} end)
  end

  @doc """
  Records that a sweep deleted `segments` of `topic` that a consumer group its policy lists has not read,
  because the pin reached its `cap` (from the retention pin override telemetry event).
  """
  @spec record_retention_pin_override(String.t(), :age | :bytes, pos_integer()) :: :ok
  def record_retention_pin_override(topic, cap, segments) do
    key = {:retention_pin_override, topic, cap}
    :ets.update_counter(@metrics_table, key, {2, segments}, {key, 0})
    :ok
  end

  @doc "Records `count` appends to `topic` refused because it is over its backlog quota."
  @spec record_backlog_refused(String.t(), pos_integer()) :: :ok
  def record_backlog_refused(topic, count) do
    key = {:backlog_refused, topic}
    :ets.update_counter(@metrics_table, key, {2, count}, {key, 0})
    :ok
  end

  @doc """
  Records `count` replica directories the orphan sweeper reclaimed (from the retention orphan
  telemetry event). Unlabeled: a reclaimed directory is named by the sweeper's log line, and the
  segment it belonged to is exactly what the control plane no longer knows.
  """
  @spec record_retention_orphan_removed(non_neg_integer()) :: :ok
  def record_retention_orphan_removed(count) do
    :ets.update_counter(@metrics_table, :retention_orphan_removed, {2, count}, {:retention_orphan_removed, 0})
    :ok
  end

  @doc """
  Records one retention sweep's duration (from the retention sweep telemetry event). The histogram exists
  from this server's first start, before the reporter that calls this is attached.
  """
  @spec record_retention_sweep(non_neg_integer()) :: :ok
  def record_retention_sweep(duration_us) do
    %{histogram: histogram} = :persistent_term.get(@retention_sweep_key)
    :ets.update_counter(@metrics_table, :retention_sweeps, {2, 1}, {:retention_sweeps, 0})
    Histogram.record(histogram, duration_us)
  end

  @doc """
  The retention counters as the Prometheus exporter needs them: every skip series (`topic`, `reader`,
  `group`, `origin`, `span`, `cause`, with its `events` and `offsets`), the expired `segments` and `bytes` per topic, those
  that went for their messages' TTL (`ttl_reclaimed`) and the `offsets` pages left out for it (`ttl_filtered`), the
  refusals per reply (every known reply, zero included), the replica directories expiries left behind per
  topic, the ones the sweeper reclaimed, and the sweep duration histogram in the shape
  of `storage_flush_histogram/0` (its `count` is the number of sweeps). Read only at scrape time.
  """
  @spec retention_snapshot() :: %{
          skips: [map()],
          expired: [map()],
          ttl_reclaimed: [map()],
          ttl_filtered: [map()],
          orphans_left: [map()],
          orphans_removed: non_neg_integer(),
          unresolved_policies: [map()],
          held: [map()],
          group_lags: [map()],
          pinned: [map()],
          pin_overrides: [map()],
          backlogs: [map()],
          backlog_refused: [map()],
          failures: %{atom() => non_neg_integer()},
          sweeps: map()
        }
  def retention_snapshot do
    skips =
      for [topic, reader, group, origin, span, cause, events, offsets] <-
            :ets.match(
              @metrics_table,
              {{:retention_skip, :"$1", :"$2", :"$3", :"$4", :"$5", :"$6"}, :"$7", :"$8"}
            ) do
        %{
          topic: topic,
          reader: reader,
          group: group,
          origin: origin,
          span: span,
          cause: cause,
          events: events,
          offsets: offsets
        }
      end

    removed = fn kind ->
      for [topic, segments, bytes] <- :ets.match(@metrics_table, {{kind, :"$1"}, :"$2", :"$3"}),
          do: %{topic: topic, segments: segments, bytes: bytes}
    end

    ttl_filtered =
      for [topic, offsets] <- :ets.match(@metrics_table, {{:ttl_filtered, :"$1"}, :"$2"}),
          do: %{topic: topic, offsets: offsets}

    orphans_left =
      for [topic, directories] <- :ets.match(@metrics_table, {{:retention_orphan_left, :"$1"}, :"$2"}) do
        %{topic: topic, directories: directories}
      end

    unresolved_policies =
      for [topic, sweeps] <- :ets.match(@metrics_table, {{:retention_unresolved_policy, :"$1"}, :"$2"}) do
        %{topic: topic, sweeps: sweeps}
      end

    held = for {topic, row} <- report_snapshot(:held, :bytes), do: Map.put(row, :topic, topic)

    group_lags =
      for {{topic, reader, group}, row} <- report_snapshot(:group_lag, :unread_bytes),
          do: Map.merge(row, %{topic: topic, reader: reader, group: group})

    pinned =
      for {{topic, reader, group}, row} <- report_snapshot(:pinned, :bytes),
          do: Map.merge(row, %{topic: topic, reader: reader, group: group})

    backlogs = for {topic, row} <- report_snapshot(:backlog, :bytes), do: Map.put(row, :topic, topic)

    backlog_refused =
      for [topic, appends] <- :ets.match(@metrics_table, {{:backlog_refused, :"$1"}, :"$2"}),
          do: %{topic: topic, appends: appends}

    pin_overrides =
      for [topic, cap, segments] <- :ets.match(@metrics_table, {{:retention_pin_override, :"$1", :"$2"}, :"$3"}),
          do: %{topic: topic, cap: cap, segments: segments}

    %{
      skips: Enum.sort(skips),
      expired: Enum.sort(removed.(:retention_expired)),
      ttl_reclaimed: Enum.sort(removed.(:ttl_reclaimed)),
      ttl_filtered: Enum.sort(ttl_filtered),
      orphans_left: Enum.sort(orphans_left),
      orphans_removed: get_counter(:retention_orphan_removed),
      unresolved_policies: Enum.sort(unresolved_policies),
      held: Enum.sort(held),
      group_lags: Enum.sort(group_lags),
      pinned: Enum.sort(pinned),
      pin_overrides: Enum.sort(pin_overrides),
      backlogs: Enum.sort(backlogs),
      backlog_refused: Enum.sort(backlog_refused),
      failures: Map.new(@retention_failure_replies, &{&1, get_counter({:retention_expire_failure, &1})}),
      sweeps: histogram_snapshot(:persistent_term.get(@retention_sweep_key, nil))
    }
  end

  @doc "Records an authentication attempt with `result` (`:ok` / `:error`)."
  def record_auth(result) do
    key = {:auth_result, result}
    :ets.update_counter(@metrics_table, key, {2, 1}, {key, 0})
    :ok
  end

  @doc "Records a producer stream `event` on this node: `:opened`, `:closed` or `:moved`."
  def record_producer_stream(event) when event in [:opened, :closed, :moved] do
    key = {:producer_stream, event}
    :ets.update_counter(@metrics_table, key, {2, 1}, {key, 0})
    :ok
  end

  @doc "Records a quorum replication with `result` (`:ok` / `:no_quorum`)."
  def record_replication(result) do
    key = {:replication_result, result}
    :ets.update_counter(@metrics_table, key, {2, 1}, {key, 0})
    :ok
  end

  @doc """
  Records a segment that failed checksum verification, by `reason` (`:bad_crc`, `:bad_magic`,
  `:incomplete`). Non-zero means data at rest is damaged somewhere on this node, which is otherwise
  a silent condition: a damaged copy serves short reads without any error.
  """
  def record_integrity_failure(reason) do
    key = {:integrity_failure, reason}
    :ets.update_counter(@metrics_table, key, {2, 1}, {key, 0})
    :ok
  end

  @doc """
  Records a storage operation that failed on a segment's copy (`Malachi.Cluster.ReplicationServer` took
  the copy out of service), bucketed by `reason`: `:enospc` (a full volume), `:eio` (a failing device),
  `:eacces` (a permission problem), and `:other` for anything else. Buckets rather than the raw reason
  because a Prometheus label must come from a closed set, and these three are the ones that call for
  different operator actions.
  """
  def record_storage_failure(reason) do
    key = {:storage_failure, storage_failure_bucket(reason)}
    :ets.update_counter(@metrics_table, key, {2, 1}, {key, 0})
    :ok
  end

  @doc """
  Records a single-copy segment sealed with lost offsets (`[:malachi, :storage, :sealed_with_loss]`): one more
  segment, `exact` offsets lost counted exactly and `ceiling` as an upper bound.
  """
  def record_sealed_with_loss(exact, ceiling) do
    :ets.update_counter(@metrics_table, :sealed_with_loss, {2, 1}, {:sealed_with_loss, 0})
    :ets.update_counter(@metrics_table, {:offsets_lost, :exact}, {2, exact}, {{:offsets_lost, :exact}, 0})
    :ets.update_counter(@metrics_table, {:offsets_lost, :upper}, {2, ceiling}, {{:offsets_lost, :upper}, 0})
    :ok
  end

  @purge_results [:applied, :nothing, :refused]
  @purge_kinds [:before, :position, :group, :other]

  @doc """
  Records one purge (`[:malachi, :purge, :done]`): its outcome (`:applied` when a start moved, `:nothing`
  when none did, `:refused`), the kind of point, whether a data subject request came with it, and how
  many offsets it stopped serving. Every label comes from a closed set, so the series are fixed.
  """
  @spec record_purge(atom(), atom(), boolean(), non_neg_integer()) :: :ok
  def record_purge(result, kind, request, offsets) when result in @purge_results and is_boolean(request) do
    kind = if kind in @purge_kinds, do: kind, else: :other
    key = {:purge, result, kind, request}
    :ets.update_counter(@metrics_table, key, {2, 1}, {key, 0})
    :ets.update_counter(@metrics_table, :purged_offsets, {2, offsets}, {:purged_offsets, 0})
    :ok
  end

  # Every combination of the purge labels, zero included, so a series exists before its first purge. Plain
  # maps, since the operations are also served as JSON on `/metrics`.
  defp purge_counts do
    for result <- @purge_results, kind <- @purge_kinds, request <- [true, false] do
      %{
        result: Atom.to_string(result),
        kind: Atom.to_string(kind),
        request: to_string(request),
        count: get_counter({:purge, result, kind, request})
      }
    end
  end

  defp storage_failure_bucket(reason) when reason in [:enospc, :eio, :eacces], do: reason
  defp storage_failure_bucket(_reason), do: :other

  @doc """
  Records one integrity scrub pass: how many segments it verified, repaired, and could not repair. A
  verified total that stops advancing is how an operator sees that the scrub itself has stopped,
  which the failure counters alone cannot show (they stay at zero both when all is well and when
  nothing is checking). The unrepairable total is the one that calls for a human: it counts damage
  the cluster could not heal by itself, which on a single node is every finding there is.
  """
  def record_scrub_pass(verified, repaired, unrepairable) do
    :ets.update_counter(@metrics_table, :scrub_segments_verified, {2, verified}, {:scrub_segments_verified, 0})
    :ets.update_counter(@metrics_table, :scrub_segments_repaired, {2, repaired}, {:scrub_segments_repaired, 0})

    :ets.update_counter(
      @metrics_table,
      :scrub_segments_unrepairable,
      {2, unrepairable},
      {:scrub_segments_unrepairable, 0}
    )

    :ok
  end

  @doc """
  Records one segment whose store was fenced while recording its seal in the control plane failed, so
  it is closed to writes while the metadata still calls it active and its range accepts nothing.

  Counted separately from `record_fences_reconciled/1` because it is the RATIO that carries the
  meaning: a detection that a later pass reconciles is a split that recovered, and a detection nothing
  reconciles is a range that is stuck. One counter could not tell those apart.
  """
  def record_orphaned_fence do
    :ets.update_counter(@metrics_table, :orphaned_fences, {2, 1}, {:orphaned_fences, 0})
    :ok
  end

  @doc """
  Records that a heal pass finished the seal for `count` segments whose store was already fenced,
  which is what lets their ranges take writes again. See `record_orphaned_fence/0` for why both halves
  are counted.
  """
  def record_fences_reconciled(count) do
    :ets.update_counter(@metrics_table, :fences_reconciled, {2, count}, {:fences_reconciled, 0})
    :ok
  end

  @doc """
  Records `copies` copies of sealed segments settled against the recorded length, by the heal pass or by the node that
  trims, and tells them apart by `result` (`:fenced`, `:trimmed`, `:failed` or `:recorded_size_below`), and the
  `records` a trim gave up.

  Split by result for the same reason `record_orphaned_fence/0` is split from
  `record_fences_reconciled/1`: settling a copy is overwhelmingly a marker and nothing else, and the
  rare copy that gave up records was holding data its segment's seal excludes. One counter would make
  the second unfindable inside the first, and the first pass after an upgrade produces thousands of it.
  """
  def record_sealed_copies_settled(result, copies, records) do
    :ets.update_counter(
      @metrics_table,
      {:sealed_copies_settled, result},
      {2, copies},
      {{:sealed_copies_settled, result}, 0}
    )

    if records > 0 do
      :ets.update_counter(@metrics_table, :sealed_records_dropped, {2, records}, {:sealed_records_dropped, 0})
    end

    :ok
  end

  @doc """
  Records `count` ticks on which the broker's control plane reconcile did not complete, by `reason`
  (`:skipped`, `:down` or `:timeout`; anything else is counted as `:other`, so the exported label set
  stays closed). See `Malachi.Telemetry.reconcile_degraded/1`.
  """
  def record_reconcile_degraded(reason, count \\ 1) do
    key = {:reconcile_degraded, reconcile_degraded_bucket(reason)}
    :ets.update_counter(@metrics_table, key, {2, count}, {key, 0})
    :ok
  end

  defp reconcile_degraded_bucket(reason) when reason in @reconcile_degraded_reasons, do: reason
  defp reconcile_degraded_bucket(_reason), do: :other

  # Every reason, zero included: a series that appears only after the first degraded tick cannot be
  # alerted on with `increase()` nor asserted to be zero.
  defp reconcile_degraded_counts do
    for reason <- @reconcile_degraded_reasons ++ [:other],
        do: %{reason: reason, count: get_counter({:reconcile_degraded, reason})}
  end

  @doc """
  Records one message a long-lived server had no clause for (see `Malachi.UnexpectedMessage`), by the
  server's label and the `kind` it arrived as. A label outside `Malachi.UnexpectedMessage.servers/0` is
  counted as `:other`, so the exported label set stays closed whatever a caller passes.
  """
  def record_unexpected_message(server, kind) do
    key = {:unexpected_message, unexpected_message_bucket(server), kind}
    :ets.update_counter(@metrics_table, key, {2, 1}, {key, 0})
    :ok
  end

  defp unexpected_message_bucket(server) do
    if server in UnexpectedMessage.servers(), do: server, else: :other
  end

  # Every server and kind, zero included: a series that exists only after the first drop cannot be
  # alerted on with `increase()` nor asserted to be zero. Maps rather than tuples: the snapshot is also
  # served to the dashboard as JSON.
  defp unexpected_message_counts do
    for server <- UnexpectedMessage.servers() ++ [:other], kind <- UnexpectedMessage.kinds() do
      %{server: server, kind: kind, count: get_counter({:unexpected_message, server, kind})}
    end
  end

  @doc """
  Records one process suspended because the distribution buffer of `peer` was full, by the sender's label. A peer
  outside `Malachi.Cluster.DistBuffer.peers/1`, or a sender outside `Malachi.Cluster.StallMonitor.sender_labels/0`,
  is counted as `:other`, so the exported label set stays closed whatever connects to this node.
  """
  def record_dist_busy(peer, sender) do
    key = {:dist_busy, known(peer, DistBuffer.peers()), known(sender, StallMonitor.sender_labels())}
    :ets.update_counter(@metrics_table, key, {2, 1}, {key, 0})
    :ok
  end

  defp known(label, labels), do: if(label in labels, do: label, else: :other)

  # Every peer and sender, zero included, for the reason the unexpected message counts are.
  defp dist_busy_counts do
    for peer <- DistBuffer.peers() ++ [:other], sender <- StallMonitor.sender_labels() ++ [:other] do
      %{peer: peer, sender: sender, count: get_counter({:dist_busy, peer, sender})}
    end
  end

  @doc """
  Increment failed authentication attempt counter.
  """
  def increment_failed_auth_attempt do
    key = :failed_auth_attempts
    :ets.update_counter(@metrics_table, key, {2, 1}, {key, 0})
    :ok
  end

  @doc """
  Increment account lockout counter.
  """
  def increment_account_lockout do
    key = :account_lockouts
    :ets.update_counter(@metrics_table, key, {2, 1}, {key, 0})
    :ok
  end

  @doc """
  Increment account lockout blocked attempt counter.
  """
  def increment_account_lockout_blocked do
    key = :account_lockout_blocked
    :ets.update_counter(@metrics_table, key, {2, 1}, {key, 0})
    :ok
  end

  @doc """
  Increment audit event counter by event type.
  """
  def increment_audit_event(event_type) do
    key = {:audit_event, event_type}
    :ets.update_counter(@metrics_table, key, {2, 1}, {key, 0})
    :ok
  end

  @doc """
  Increment dashboard authentication success counter.
  """
  def increment_dashboard_auth_success do
    key = :dashboard_auth_success
    :ets.update_counter(@metrics_table, key, {2, 1}, {key, 0})
    :ok
  end

  @doc """
  Increment dashboard authentication failure counter.
  """
  def increment_dashboard_auth_failed do
    key = :dashboard_auth_failed
    :ets.update_counter(@metrics_table, key, {2, 1}, {key, 0})
    :ok
  end

  @doc """
  Increment dashboard authentication blocked (rate limited) counter.
  """
  def increment_dashboard_auth_blocked do
    key = :dashboard_auth_blocked
    :ets.update_counter(@metrics_table, key, {2, 1}, {key, 0})
    :ok
  end

  @doc """
  Increment TLS handshake success counter.
  """
  def increment_tls_handshake_success do
    key = :tls_handshake_success
    :ets.update_counter(@metrics_table, key, {2, 1}, {key, 0})
    :ok
  end

  @doc """
  Increment TLS handshake failure counter.
  """
  def increment_tls_handshake_failed do
    key = :tls_handshake_failed
    :ets.update_counter(@metrics_table, key, {2, 1}, {key, 0})
    :ok
  end

  @doc """
  Record the negotiated TLS version for a connection.
  """
  def record_tls_version(version) do
    key = {:tls_version, version}
    :ets.update_counter(@metrics_table, key, {2, 1}, {key, 0})
    :ok
  end

  @doc "How long this node has been up, in whole seconds."
  @spec uptime_seconds() :: non_neg_integer()
  def uptime_seconds, do: :erlang.statistics(:wall_clock) |> elem(0) |> div(1000)

  @doc "A snapshot of system-wide metrics (memory, processes, connections, auth) for the dashboard."
  def get_system_metrics do
    memory = :erlang.memory()
    {{:input, input_bytes}, {:output, output_bytes}} = :erlang.statistics(:io)

    %{
      timestamp: System.system_time(:second),
      schedulers_online: :erlang.system_info(:schedulers_online),
      process_count: :erlang.system_info(:process_count),
      process_limit: :erlang.system_info(:process_limit),
      run_queue: :erlang.statistics(:run_queue),
      memory: %{
        total_mb: memory[:total] / 1_048_576,
        processes_mb: memory[:processes] / 1_048_576,
        ets_mb: memory[:ets] / 1_048_576,
        atom_mb: memory[:atom] / 1_048_576,
        binary_mb: memory[:binary] / 1_048_576
      },
      ets_tables: length(:ets.all()),
      io: %{
        input_bytes: input_bytes,
        output_bytes: output_bytes
      },
      uptime_seconds: uptime_seconds(),
      rate_limiting: %{
        auth_blocked: get_counter({:rate_limit_blocked, :auth}),
        publish_blocked: get_counter({:rate_limit_blocked, :publish}),
        publish_bytes_blocked: get_counter({:rate_limit_blocked, :publish_bytes}),
        subscribe_blocked: get_counter({:rate_limit_blocked, :subscribe}),
        dashboard_api_blocked: get_counter({:rate_limit_blocked, :dashboard_api}),
        api_token_blocked: get_counter({:rate_limit_blocked, :api_token}),
        connection_blocks: get_counter(:connection_limit_blocked)
      },
      connections: %{
        hand_off_failed: get_counter(:socket_hand_off_failed)
      },
      segments: %{
        refused_insufficient_replicas: get_counter(:segment_refused_insufficient_replicas)
      },
      security: %{
        failed_auth_attempts: get_counter(:failed_auth_attempts),
        account_lockouts: get_counter(:account_lockouts),
        lockout_blocks: get_counter(:account_lockout_blocked),
        active_lockouts: get_active_lockout_count(),
        active_sessions: get_active_session_count(),
        dashboard: %{
          auth_success: get_counter(:dashboard_auth_success),
          auth_failed: get_counter(:dashboard_auth_failed),
          auth_blocked: get_counter(:dashboard_auth_blocked)
        },
        audit_events: %{
          auth_success: get_counter({:audit_event, :auth_success}),
          auth_failure: get_counter({:audit_event, :auth_failure}),
          auth_lockout: get_counter({:audit_event, :auth_lockout}),
          session_created: get_counter({:audit_event, :session_created}),
          session_revoked: get_counter({:audit_event, :session_revoked}),
          session_expired: get_counter({:audit_event, :session_expired}),
          session_hijack_attempt: get_counter({:audit_event, :session_hijack_attempt}),
          account_unlocked: get_counter({:audit_event, :account_unlocked}),
          config_validation_failed: get_counter({:audit_event, :config_validation_failed}),
          dashboard_access: get_counter({:audit_event, :dashboard_access}),
          dashboard_login_success: get_counter({:audit_event, :dashboard_login_success}),
          dashboard_auth_failure: get_counter({:audit_event, :dashboard_auth_failure})
        }
      },
      tls: %{
        enabled: Application.get_env(:malachi, :enable_tls, false),
        required: Application.get_env(:malachi, :require_tls, false),
        handshakes_success: get_counter(:tls_handshake_success),
        handshakes_failed: get_counter(:tls_handshake_failed),
        versions: %{
          "tlsv1.3": get_counter({:tls_version, :"tlsv1.3"}),
          "tlsv1.2": get_counter({:tls_version, :"tlsv1.2"})
        }
      },
      operations: %{
        records_produced: get_counter(:records_produced),
        bytes_produced: get_counter(:bytes_produced),
        records_consumed: get_counter(:records_consumed),
        auth_ok: get_counter({:auth_result, :ok}),
        auth_error: get_counter({:auth_result, :error}),
        replication_ok: get_counter({:replication_result, :ok}),
        replication_no_quorum: get_counter({:replication_result, :no_quorum}),
        producer_streams_opened: get_counter({:producer_stream, :opened}),
        producer_streams_closed: get_counter({:producer_stream, :closed}),
        producer_streams_moved: get_counter({:producer_stream, :moved}),
        producer_streams_open: Malachi.ProducerDirectory.open_count(),
        integrity_bad_crc: get_counter({:integrity_failure, :bad_crc}),
        integrity_bad_magic: get_counter({:integrity_failure, :bad_magic}),
        integrity_incomplete: get_counter({:integrity_failure, :incomplete}),
        integrity_short_copy: get_counter({:integrity_failure, :short_copy}),
        integrity_bad_index: get_counter({:integrity_failure, :bad_index}),
        storage_failure_enospc: get_counter({:storage_failure, :enospc}),
        storage_failure_eio: get_counter({:storage_failure, :eio}),
        storage_failure_eacces: get_counter({:storage_failure, :eacces}),
        storage_failure_other: get_counter({:storage_failure, :other}),
        segments_sealed_with_loss: get_counter(:sealed_with_loss),
        offsets_lost_exact: get_counter({:offsets_lost, :exact}),
        offsets_lost_upper: get_counter({:offsets_lost, :upper}),
        purges: purge_counts(),
        purged_offsets: get_counter(:purged_offsets),
        scrub_segments_verified: get_counter(:scrub_segments_verified),
        scrub_segments_repaired: get_counter(:scrub_segments_repaired),
        scrub_segments_unrepairable: get_counter(:scrub_segments_unrepairable),
        orphaned_fences: get_counter(:orphaned_fences),
        fences_reconciled: get_counter(:fences_reconciled),
        sealed_copies_fenced: get_counter({:sealed_copies_settled, :fenced}),
        sealed_copies_recorded_below: get_counter({:sealed_copies_settled, :recorded_size_below}),
        sealed_copies_trimmed: get_counter({:sealed_copies_settled, :trimmed}),
        sealed_copies_unsettled: get_counter({:sealed_copies_settled, :failed}),
        sealed_records_dropped: get_counter(:sealed_records_dropped),
        reconcile_degraded: reconcile_degraded_counts(),
        retention_sweeps: get_counter(:retention_sweeps),
        consumer_records_expired: get_counter(:consumer_records_expired),
        unexpected_messages: unexpected_message_counts()
      },
      distribution: %{
        busy: dist_busy_counts(),
        buffer_busy_limit_bytes: DistBuffer.effective_bytes()
      },
      storage_flush: storage_flush_summary(),
      atom_table: get_atom_monitor_stats(),
      memory_details: get_memory_monitor_stats()
    }
  end

  defp get_atom_monitor_stats do
    if Code.ensure_loaded?(Malachi.AtomMonitor) and Process.whereis(Malachi.AtomMonitor) do
      try do
        Malachi.AtomMonitor.get_stats()
      rescue
        _ -> %{atom_count: 0, atom_limit: 0, usage_percent: 0.0, status: :unknown}
      end
    else
      %{atom_count: :erlang.system_info(:atom_count), atom_limit: 1_048_576, usage_percent: 0.0, status: :unavailable}
    end
  end

  defp get_memory_monitor_stats do
    if Code.ensure_loaded?(Malachi.MemoryMonitor) and Process.whereis(Malachi.MemoryMonitor) do
      try do
        Malachi.MemoryMonitor.get_memory_stats()
      rescue
        _ -> %{}
      end
    else
      %{}
    end
  end

  @impl true
  def init(:ok) do
    :ets.new(@metrics_table, [
      :set,
      :public,
      :named_table,
      read_concurrency: true,
      write_concurrency: true
    ])

    :ets.new(:malachi_metrics_history, [
      :ordered_set,
      :public,
      :named_table,
      read_concurrency: true
    ])

    :ets.new(@retention_groups_table, [:set, :public, :named_table, read_concurrency: true])
    :ets.new(@lag_groups_table, [:set, :public, :named_table])

    # Before the reporter is attached, so no flush event can arrive to a missing histogram. Reused across
    # restarts: the samples are the node's history, and dropping them on a Metrics crash would silently
    # reset a percentile an operator is watching.
    put_new_histogram(@storage_flush_key, %{totals: :atomics.new(2, signed: false)})
    put_new_histogram(@retention_sweep_key, %{})
    :ok = ConsumeCounters.create()

    # Fold the telemetry hot-path events into these counters. Attached here so the ETS table exists
    # first; idempotent, so a Metrics restart re-attaches cleanly.
    MetricsReporter.attach()

    schedule_snapshot()
    schedule_cleanup()

    Logger.info(I18n.t(:metrics_started))
    {:ok, %{}}
  end

  @impl true
  def handle_cast({:watch_reporter, reporter}, state) do
    _ref = Process.monitor(reporter)
    {:noreply, state}
  end

  @impl true
  def handle_info({:DOWN, _ref, :process, reporter, _reason}, state) do
    :ets.match_delete(@metrics_table, {{:report, :_, reporter, :_}, :_})
    :ets.delete(@metrics_table, {:reporter, reporter})
    :ets.match_delete(@lag_groups_table, {:_, reporter})
    {:noreply, state}
  end

  def handle_info(:snapshot, state) do
    take_snapshot()
    schedule_snapshot()
    {:noreply, state}
  end

  @impl true
  def handle_info(:cleanup, state) do
    cleanup_old_snapshots()
    schedule_cleanup()
    {:noreply, state}
  end

  # Creates the :persistent_term histogram under `key` (with `extra` fields) unless an earlier start of
  # this server already did, keeping the node's samples across a Metrics restart.
  defp put_new_histogram(key, extra) do
    if :persistent_term.get(key, nil) == nil do
      :persistent_term.put(
        key,
        Map.merge(extra, %{histogram: Histogram.new(), created: System.system_time(:millisecond) / 1000})
      )
    end
  end

  defp get_counter(key) do
    case :ets.lookup(@metrics_table, key) do
      [{^key, value}] -> value
      [] -> 0
    end
  end

  defp get_active_lockout_count do
    if Code.ensure_loaded?(LockoutManager) and Process.whereis(LockoutManager) do
      try do
        LockoutManager.list_locked_accounts() |> length()
      rescue
        ArgumentError -> 0
      end
    else
      0
    end
  end

  defp get_active_session_count do
    if Code.ensure_loaded?(SessionManager) do
      try do
        SessionManager.count_active()
      rescue
        ArgumentError -> 0
      end
    else
      0
    end
  end

  defp schedule_snapshot do
    interval = Application.get_env(:malachi, :metrics_snapshot_interval_ms, 1_000)
    Process.send_after(self(), :snapshot, interval)
  end

  defp schedule_cleanup do
    interval = Application.get_env(:malachi, :metrics_cleanup_interval_ms, 60_000)
    Process.send_after(self(), :cleanup, interval)
  end

  defp take_snapshot do
    timestamp = System.system_time(:second)

    snapshot = %{
      timestamp: timestamp,
      system: get_system_metrics()
    }

    :ets.insert(:malachi_metrics_history, {timestamp, snapshot})
  end

  defp cleanup_old_snapshots do
    history_seconds = Application.get_env(:malachi, :metrics_history_seconds, 300)
    cutoff = System.system_time(:second) - history_seconds

    :ets.select_delete(:malachi_metrics_history, [
      {{:"$1", :_}, [{:<, :"$1", cutoff}], [true]}
    ])
  end

  @doc "The recent per-second history samples for the last `seconds` (default 60)."
  def get_history(seconds \\ 60) do
    cutoff = System.system_time(:second) - seconds

    :ets.select(:malachi_metrics_history, [
      {{:"$1", :"$2"}, [{:>=, :"$1", cutoff}], [:"$2"]}
    ])
  end

  @doc """
  The oldest and the newest sample of the last `seconds`, for what changed between them without copying the
  ones in the middle, or `nil` with fewer than two.
  """
  @spec history_edges(pos_integer()) :: {map(), map()} | nil
  def history_edges(seconds) do
    cutoff = System.system_time(:second) - seconds
    oldest = :ets.next(:malachi_metrics_history, cutoff - 1)
    newest = :ets.last(:malachi_metrics_history)

    with true <- is_integer(oldest) and is_integer(newest) and oldest < newest,
         [{_from, first}] <- :ets.lookup(:malachi_metrics_history, oldest),
         [{_to, last}] <- :ets.lookup(:malachi_metrics_history, newest) do
      {first, last}
    else
      _too_few -> nil
    end
  rescue
    # the table goes with the metrics server, and a read between a crash and the restart finds none
    ArgumentError -> nil
  end
end
