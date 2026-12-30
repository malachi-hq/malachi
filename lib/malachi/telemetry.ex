defmodule Malachi.Telemetry do
  @moduledoc """
  The telemetry events Malachi emits on its hot paths. Attach a handler with `:telemetry.attach/4` (or
  `attach_many/4`) to feed metrics, logs, or traces: Malachi ships a default handler that folds a few of
  these into the ETS `Malachi.Metrics` (which the Prometheus endpoint exposes).

  Events, `event name` - `measurements` / `metadata`:

    * `[:malachi, :produce]`: `%{count, bytes}` / `%{topic}` - records appended to a topic.
    * `[:malachi, :consume]`: `%{count}` / `%{topic}` - records read from a topic.
    * `[:malachi, :auth]`. `%{count: 1}` / `%{result: :ok | :error}` - an authentication attempt.
    * `[:malachi, :producer_stream, :opened | :closed | :moved]`. `%{count: 1}` / `%{topic}` - a producer
      stream opened on this node, closed (by its client, or ended by an append out of sequence), or moved
      (its segment sealed, failed over or split, or its broker restarted). A connection that goes away
      emits nothing for the streams it held; the open count is read from `Malachi.ProducerDirectory`,
      which a connection's exit clears however it exits.
    * `[:malachi, :replication, :commit]`. `%{count}` / `%{result: :ok | :no_quorum}` - a quorum
      replication of a batch (`count` = records in the batch; `result` is whether a quorum stored it).
    * `[:malachi, :storage, :flush]`. `%{duration_us, bytes, records}` / `%{segment, directory}` - one
      group-commit flush reached the disk: the buffered frames were written and the segment was synced.
      That write plus sync is the durability barrier every acknowledged produce waits behind, so
      `duration_us` is the latency that bounds produce throughput on an fsync-bound disk. Only a flush
      that wrote something and succeeded emits, so the event count is the number of syncs the data
      plane paid (a failed one is `[:malachi, :storage, :failure]`). The metadata names the segment
      that paid it, so one slow range can be told apart from a node-wide slowdown; it is deliberately
      not folded into the exported metric, where it would be unbounded label cardinality.
    * `[:malachi, :storage, :integrity]`. `%{position, unreadable_bytes}` /
      `%{result, sealed, source, segment}` - a stored segment failed verification. `result` is what
      the verification found, and the list is open rather than closed, so a consumer should have a
      fallback branch: today it is `:bad_crc` or `:bad_magic` (a frame that does not decode),
      `:incomplete` (a frame cut short), `:short_copy` (every frame decodes, but there are fewer
      records or bytes than the control plane recorded at seal time), `:bad_index` (the sparse index
      sidecar does not describe the segment) or a POSIX reason when the device itself could not be
      read. `position` is the byte where the damage starts, `sealed` whether the segment was
      immutable (damage there is corruption at rest, not a crash mid-write), and `source` where the
      verdict came from (`:recover` when a segment was opened, `:scrub` from the background pass).
    * `[:malachi, :storage, :failure]`. `%{count: 1}` / `%{segment, reason}` - a storage operation on a
      segment's copy failed on this node (`reason` is the POSIX reason, `:enospc` for a full volume),
      so `Malachi.Cluster.ReplicationServer` stopped using that copy and the heal pass will seal the
      segment on its other replicas. A failed WRITE, unlike `:integrity`, which is damage found by
      reading. Alert on any: a volume that fills or a device that fails shows up here first.
    * `[:malachi, :storage, :sealed_with_loss]`. `%{count: 1, exact, ceiling}` / `%{segment}` - the heal pass
      sealed a single-copy segment whose tail rotted, and the control plane recorded the offsets it declared
      lost: `exact` counted exactly, `ceiling` as an upper bound past a stretch that could not be read. Records
      on both sides stay readable, and a reader that crosses the stretch is moved past it (a `:lost` skip).
      Counted from what the control plane recorded, re-read after the pass, so a seal whose re-read failed is
      not counted. Alert on any: it is acknowledged data that can no longer be read.
    * `[:malachi, :cluster, :orphaned_fence]`. `%{count: 1}` / `%{segment, reason}` - a segment's store
      was fenced but the control-plane seal that had to follow it FAILED, so the segment is closed to
      writes while the metadata still calls it active and its range accepts nothing until a heal pass
      reconciles the two. Alert on this rising while `[:malachi, :cluster, :fence_reconciled]` stays
      flat: that pair is the difference between a divergence that healed and a range that is stuck.
    * `[:malachi, :cluster, :fence_reconciled]`. `%{count}` / `%{}` - a heal pass finished the seal for
      `count` such segments, which is what unblocks their ranges.
    * `[:malachi, :cluster, :sealed_copies_settled]`. `%{copies, records}` / `%{result}` - a heal pass
      settled `copies` copies of sealed segments against the length the control plane recorded. `result:
      :fenced` is the routine case and only writes a marker; `result: :trimmed` gave up `records`
      records a copy held past its segment's sealed end, which is a defect that reached disk, so alert
      on it outside the first pass after an upgrade; `result: :failed` is a copy still divergent from
      what the control plane promises; `result: :recorded_size_below` is a copy holding exactly the
      records its seal names that measures above the recorded `byte_size`, so the recorded size may be the
      low one. A sealed size is immutable and no pass can clear it, so the copy is reported, then confirmed as settled
      when its marker lands, and the batch takes turns, so such copies do not keep every slot from the others.
    * `[:malachi, :cluster, :vnode_reconcile]`. `%{ring, hosted, leading, started, stopped}` /
      `%{placement: :ok | :unreadable}` - one reconcile pass of `Malachi.Cluster.VnodeCoordinatorManager`
      on a sharded control plane. `ring` is how many vnodes the live ring names, `hosted` how many of
      them this node holds an `ra` member of, and `leading` how many of those it leads and therefore
      runs coordinators for; `started` and `stopped` are what this pass changed. `placement: :unreadable`
      means the pass could not read the placement and deliberately changed nothing: `ring`, `started` and
      `stopped` are then 0, while `hosted` and `leading` describe the set still running from the last
      good read. `started` or `stopped` staying non-zero pass after pass is a placement or a leadership
      that flaps; `hosted` above `leading` is normal (a follower hosts without coordinating).
    * `[:malachi, :storage, :scrub]`. `%{verified, damaged, repaired, unrepairable}` / `%{}` - one
      background verification pass finished, with how many segments it covered. Steady progress
      with `damaged: 0` is what a healthy node looks like; no events at all means the scrub is not
      running.
    * `[:malachi, :cluster, :dist_busy]`. `%{count: 1}` / `%{peer, sender, pid}` - the VM suspended the process
      `pid` because the distribution buffer of the node `peer` was full (`nil` when that connection was already
      gone). `sender` is `:replication`, `:membership`, `:broker` or `:other`. A total that grows on one peer
      means that peer reads slower than this node sends to it, under load or because it stopped reading. See
      `Malachi.Cluster.DistBuffer`.
    * `[:malachi, :process, :unexpected_message]`. `%{count: 1}` / `%{server, kind, shape, pid}` - a
      long-lived server received a message it has no clause for and dropped it (`kind` is `:cast` or
      `:info`) or answered it `{:error, :unknown_call}` (`kind` is `:call`) instead of crashing. See
      `Malachi.UnexpectedMessage`: `shape` identifies the sender without carrying the message's data, and
      `pid` is the server that received it. Non-zero on a cluster where every node runs the same build
      means a bug; during a rolling upgrade it means a newer node is sending a shape an older one does
      not know.

    * `[:malachi, :retention, :skip]`. `%{count: 1, offsets}` / `%{topic, group, range, source_range,
      origin, span, cause}` - a consumer was moved past data that is no longer served, once per distinct
      skip (a re-read before the commit is not counted again). `cause` is `:expired` for data that
      retention expired or an operator removed, and `:purged` for a stretch below the range's logical
      start, set by an operator's purge (#198), whose records may still be on disk, and `:lost` for a
      stretch a segment's seal declared lost to a damaged tail, or the rest of an ancestor's segment that no copy that
      answered could read, and `:ttl` for messages retention removed after their TTL. `group` is `nil` for
      a fetch outside a group. `origin` is `:start` for a reader that had
      no position (a new group, or a child range after a split) and `:cursor` for one that resumed from
      a position, which is the reader that fell behind retention. `span` says how far `offsets` can be
      trusted: `:exact`, `:upper_bound` (the data was an ancestor's, of which this range would only have
      received its key slice) or `:unknown` (the ancestor's end was not recovered after a restart;
      `offsets` is then 0). See `Malachi.Broker.Skip`.

    * `[:malachi, :ttl, :filtered]`. `%{offsets}` / `%{topic}` - a page read for a consumer left out that many
      offsets whose messages were past their TTL and still stored. A stretch read again counts again, and one of an
      ancestor segment passed unread counts whole, whatever share of it was the reader's.

    * `[:malachi, :purge, :done]`. `%{count: 1, ranges, offsets}` / `%{topic, kind, result, reason,
      request}` - a manual purge (`Malachi.Purge`, #198, #308) answered. `result` is `:applied` (a logical
      start moved: `ranges` of them, `offsets` no longer served), `:nothing` (the point moved none) or
      `:refused` (`reason` says why). `kind` is the point's (`:before`, `:position`, `:group`, `:other`),
      `request` whether a data subject request came with it; its id and reason are in the audit trail, not
      here. `topic` is recorded by its size when the name was refused.

    * `[:malachi, :retention, :expire]`. `%{count: 1, bytes}` / `%{topic, segment, result, cause}` - the
      retention sweep tried to expire one sealed segment of `topic` (`bytes` is its size). `result` is
      `Malachi.Cluster.Retention.reply_label/1` of what the control plane answered: `:ok` (expired),
      `:no_such_segment` (already gone), `:migrating`, `:segment_active`, `:legal_hold`, `:last_segment` or
      `:other`. Only `:ok` freed the bytes. `cause` is `:ttl` for a segment whose messages were all past their TTL
      and `:retention` for any other rule. The segment is metadata for a handler, not a label of the exported metric.
    * `[:malachi, :retention, :sweep]`. `%{duration_us, expired, failed}` / `%{}` - one retention sweep
      ran on this node (only the leader sweeps), with how many segments it expired and how many deletes
      were refused. No events at all means no sweep is running.

    * `[:malachi, :retention, :orphan_left]`. `%{count: 1}` / `%{topic}` - an expire deleted a segment
      from the control plane and one of its replicas did not answer the delete, so that replica kept a
      directory no later sweep can name. `Malachi.Retention.OrphanSweeper` is what reclaims it.

    * `[:malachi, :retention, :orphan_removed]`. `%{count}` / `%{}` - replica directories
      `Malachi.Retention.OrphanSweeper` reclaimed in one pass.
    * `[:malachi, :retention, :unresolved_policy]`. `%{count: 1}` / `%{topic}` - a sweep found `topic`
      bound to a policy name it could not resolve, and expired nothing of it. Once per sweep per topic,
      so it is a gauge of the misconfiguration rather than a count of anything.
    * `[:malachi, :retention, :held]`. `%{topics}` / `%{held}` - what a legal hold (#307) kept from the
      latest sweep: `held` maps each held topic to the `segments` and `bytes` the retention rules would
      have expired, and `topics` is how many it names. Each retention coordinator (one per vnode a node
      leads) emits it after every sweep it completes, and empty on a tick where it does not lead, so it
      replaces that coordinator's previous report rather than adding to it. A tick that skips its sweep
      (the policies or the metadata could not be read) emits nothing, and the last report stands.
    * `[:malachi, :retention, :group_lag]`. `%{groups}` / `%{lags}` - how far behind each consumer group
      that a topic's policy lists is, at the latest sweep: `lags` maps `{group, topic}` to its
      `unread_bytes` (sealed segments only, a segment read in part counted in proportion), its
      `headroom_ms` before the age rule removes the first of them (`nil` when nothing unread can expire by
      age, 0 in a sweep where `max_pin_bytes` releases one) and whether it is `near_expiry`. A listed group the topic does not know is left out. Emitted and
      replaced as `:held` is.
    * `[:malachi, :retention, :pinned]`. `%{groups}` / `%{pinned}` - what each listed consumer group kept
      from the latest sweep because it has not read it: `pinned` maps `{group, topic}` to the `segments`
      and `bytes` the other rules would have expired, and whether a range of it is `near_cap` of
      `max_pin_bytes`. A segment two groups keep counts for both. Emitted and replaced as `:held` is.
    * `[:malachi, :retention, :pin_override]`. `%{segments}` / `%{topic, cap}` - a sweep deleted segments a
      listed group has not read, because the pin reached its `cap`: `:age` (`max_pin_age_ms`) or `:bytes`
      (`max_pin_bytes`). A segment counts when its delete is confirmed: not while it is refused, and
      not when the answer was lost, even if the delete landed. Nothing is emitted for a topic whose caps
      released nothing unread.
    * `[:malachi, :backlog, :measured]`. `%{topics}` / `%{backlogs}` - a pass of this node's backlog quota
      worker: `backlogs` maps every topic under a quota to the sealed `bytes` its slowest counted group has
      not read, the `limit`, and that `group`. Each pass replaces the one before. Every node emits its own,
      of the same topics, so they are not to be added up.
    * `[:malachi, :consumer, :group_lag]`. `%{groups, unmeasured}` / `%{lags, unmeasured}` - how many records
      every consumer group that committed is behind, the active segments included
      (`Malachi.Consumer.LagReporter`): `lags` maps `{group, topic}` to the count, and `unmeasured` lists the
      pairs that have none in this pass, because the node that leads a range they read did not say where it ends
      or the metadata could not be read. Each reporter (one per vnode a node leads) emits it every pass, and empty
      on a tick where it does not lead, so it replaces that reporter's previous one.
    * `[:malachi, :heal, :blocked_ranges]`. `%{ranges}` / `%{segments}` - a heal pass found that many ranges refusing writes
      because too few replicas of their active segment are left to seal it; `ranges` is `nil` when the healer has
      nothing to say (it stopped leading, skipped its pass, or read no segment), and `segments` the ids of those
      segments. Drives the blocked ranges gauge, and the listing names the segments.
    * `[:malachi, :backlog, :refused]`. `%{count: 1}` / `%{topic}` - an append was answered `backlog_full`.

  Reserved for later retention work, not emitted yet, so that the name is chosen once:

    * `[:malachi, :storage, :roll]` with `reason: :size | :time` - why a segment was rolled.

  Emitting is a no-op fast path when nothing is attached, so these are safe on the hot path.
  """

  alias Malachi.Broker.Skip

  @doc "Records appended to `topic` (`count` records, `bytes` total value bytes)."
  @spec produce(String.t(), non_neg_integer(), non_neg_integer()) :: :ok
  def produce(topic, count, bytes) do
    :telemetry.execute([:malachi, :produce], %{count: count, bytes: bytes}, %{topic: topic})
  end

  @doc "Records read from `topic` (`count` records)."
  @spec consume(String.t(), non_neg_integer()) :: :ok
  def consume(topic, count) do
    :telemetry.execute([:malachi, :consume], %{count: count}, %{topic: topic})
  end

  @doc "A page read on `topic` left out `offsets` offsets whose messages are past their TTL. Silent for none."
  @spec ttl_filtered(String.t(), non_neg_integer()) :: :ok
  def ttl_filtered(_topic, 0), do: :ok

  def ttl_filtered(topic, offsets),
    do: :telemetry.execute([:malachi, :ttl, :filtered], %{offsets: offsets}, %{topic: topic})

  @doc "A producer stream on `topic` that `event` happened to: `:opened`, `:closed` or `:moved`."
  @spec producer_stream(:opened | :closed | :moved, String.t()) :: :ok
  def producer_stream(event, topic) when event in [:opened, :closed, :moved] do
    :telemetry.execute([:malachi, :producer_stream, event], %{count: 1}, %{topic: topic})
  end

  @doc "An authentication attempt with its `result` (`:ok` or `:error`)."
  @spec auth(:ok | :error) :: :ok
  def auth(result) do
    :telemetry.execute([:malachi, :auth], %{count: 1}, %{result: result})
  end

  @doc "A quorum replication of a batch of `count` records with its `result`."
  @spec replication_commit(non_neg_integer(), :ok | :no_quorum) :: :ok
  def replication_commit(count, result) do
    :telemetry.execute([:malachi, :replication, :commit], %{count: count}, %{result: result})
  end

  @doc """
  One group-commit flush was made durable: the write plus sync took `duration_us`, over `records` records
  and `bytes` encoded bytes, on the segment `segment_id` in `directory`.
  """
  @spec storage_flush(non_neg_integer(), non_neg_integer(), non_neg_integer(), term(), Path.t()) :: :ok
  def storage_flush(duration_us, bytes, records, segment_id, directory) do
    :telemetry.execute(
      [:malachi, :storage, :flush],
      %{duration_us: duration_us, bytes: bytes, records: records},
      %{segment: segment_id, directory: directory}
    )
  end

  @doc """
  A stored segment failed verification: `verdict` is the storage layer's finding (`:reason`,
  `:position`, `:unreadable_bytes`, `:sealed?`), `segment_id` names the segment and `source` says
  whether it surfaced while opening the segment (`:recover`) or during the background scrub.
  """
  @spec storage_integrity(map(), term(), :recover | :scrub) :: :ok
  def storage_integrity(verdict, segment_id, source) do
    :telemetry.execute(
      [:malachi, :storage, :integrity],
      %{position: verdict.position, unreadable_bytes: verdict.unreadable_bytes},
      %{result: verdict.reason, sealed: verdict.sealed?, source: source, segment: segment_id}
    )
  end

  @doc """
  A storage operation on `segment_id`'s copy failed on this node with `reason` (the POSIX reason), and
  the copy was taken out of service.
  """
  @spec storage_failure(term(), term()) :: :ok
  def storage_failure(segment_id, reason) do
    :telemetry.execute([:malachi, :storage, :failure], %{count: 1}, %{segment: segment_id, reason: reason})
  end

  @doc """
  The control plane recorded the seal of `segment_id`, a single-copy segment whose tail rotted, declaring
  offsets lost (`Malachi.Cluster.RottedTail`): `exact` of them counted exactly and `ceiling` as an upper bound.
  """
  @spec sealed_with_loss(term(), non_neg_integer(), non_neg_integer()) :: :ok
  def sealed_with_loss(segment_id, exact, ceiling) do
    :telemetry.execute([:malachi, :storage, :sealed_with_loss], %{count: 1, exact: exact, ceiling: ceiling}, %{
      segment: segment_id
    })
  end

  @doc """
  A segment's store was fenced but recording the seal in the control plane failed, leaving the segment
  closed to writes while the metadata still calls it active. `reason` is what the command answered.
  """
  @spec orphaned_fence(term(), term()) :: :ok
  def orphaned_fence(segment_id, reason) do
    :telemetry.execute([:malachi, :cluster, :orphaned_fence], %{count: 1}, %{segment: segment_id, reason: reason})
  end

  @doc "A heal pass recorded the seal for `count` segments whose store was already fenced."
  @spec fence_reconciled(non_neg_integer()) :: :ok
  def fence_reconciled(count) do
    :telemetry.execute([:malachi, :cluster, :fence_reconciled], %{count: count}, %{})
  end

  @doc """
  Copies of sealed segments settled against the length the control plane recorded, reported by the heal pass and by the
  node that performs a trim (a trim whose caller gave up is still reported by that node):
  `:fenced` wrote only a marker, `:trimmed` also gave up `records` records held past the sealed end,
  `:recorded_size_below` is a copy holding exactly the records its seal names that measures above the
  recorded `byte_size`, and `:failed` means the copy was not settled: either the seal did not complete, or
  a copy holding fewer records than its seal names was fenced at its short length and reported as
  `:failed`. The count covers only the copies attempted in that pass, since a silent replica stops the
  batch. A storage error latches the copy as failed in this process, and a heal pass replaces a latched
  copy when a spare broker is available. A copy whose directory a read cannot list is not latched, nor is one that
  cannot be reached. A write or fsync that fails on a seal's directory latches the copy, as any other storage failure
  does, except the SETTLED marker, whose failure only answers its error. A copy that does not answer the byte-count
  probe is skipped by that pass
  and left to the next heal pass, which settles by default at most 64 copies longer than their seals per
  pass once the node's replication server answers; a copy past that cap waits for a later pass, the batch
  taking turns, and a pass stops at the first replica that does not answer. A copy missing records whose bytes are
  below the recorded size is attempted by the heal pass when its segment has at least the replicas achievable
  (the lower of the replication factor and the live brokers), every replica is live, and a copy with bytes at
  least the recorded size exists to copy from. Its segment is left out when a replica's latch state was not read this
  tick.
  A copy missing records whose bytes are not below the recorded
  size is not repaired by this pass; when its bytes are above it, the copy is settled at its short length and
  reported as `:failed`. A latched copy is never probed or used as a source; with a spare broker it is
  replaced, and without one it stays behind the healthy replicas. A failed attempt that returns an error is
  reported as a failure; an attempt whose copy cannot be reached is also reported, with a warning, and tried again on
  a later pass. A copy whose intact sources do not answer is listed among the heal pass's failures with those
  unreachable replicas, and is tried again on a later pass; with every probed replica answering and none
  intact, that failure says there is no intact copy. A copy with all records present and bytes short is listed
  among the heal pass's failures, not counted under this event's failed result, and the scrubber finds it on
  its own cycle, which verifies local copies; its repair waits for a later cycle while that server does not
  answer, except an index rebuild, which is not deferred. One that fails between the probe and the settle is counted as
  `:failed` by the coordinator, and a trim is counted by the node that performs it, so a settle that times out
  is still counted as `:trimmed` when the server trims records afterwards. Those are two reports, which can come
  from one node or two, so one copy can appear under both results in the same pass. A directory that cannot be
  listed reads as lost. The repair path refuses it when the segment's log is not open; a log already open repairs from
  its memory, and the directory's listing does not stop it. A copy trimmed
  but unfenced stays so after a restart, unless
  its bytes are still above the recorded size, in which case a pass selects it until it is confirmed, while its
  segment is fully live, not under-replicated, the copy is not latched, its segment's latch state was readable
  this tick, and its own probe answers that tick.
  `records` is 0 for anything but `:trimmed`.
  """
  @spec sealed_copies_settled(
          :fenced | :trimmed | :failed | :recorded_size_below,
          non_neg_integer(),
          non_neg_integer()
        ) :: :ok
  def sealed_copies_settled(result, copies, records) do
    :telemetry.execute(
      [:malachi, :cluster, :sealed_copies_settled],
      %{copies: copies, records: records},
      %{result: result}
    )
  end

  @doc """
  `group` (a consumer group, or `nil` outside one) was moved past the data `skip` describes on `topic`.
  """
  @spec retention_skip(String.t(), String.t() | nil, Skip.t()) :: :ok
  def retention_skip(topic, group, %Skip{} = skip) do
    offsets = if skip.offsets == :unknown, do: 0, else: skip.offsets

    :telemetry.execute([:malachi, :retention, :skip], %{count: 1, offsets: offsets}, %{
      topic: topic,
      group: group,
      range: skip.range_id,
      source_range: skip.source_range_id,
      origin: skip.origin,
      span: Skip.span(skip),
      cause: skip.cause
    })
  end

  @doc """
  The retention sweep tried to expire `segment_id` of `topic`, `bytes` long, and the control plane's answer
  was labeled `result`. `cause` is why it went (`t:Malachi.Cluster.Retention.cause/0`).
  """
  @spec retention_expire(String.t(), term(), non_neg_integer(), atom(), atom()) :: :ok
  def retention_expire(topic, segment_id, bytes, result, cause) do
    :telemetry.execute([:malachi, :retention, :expire], %{count: 1, bytes: bytes}, %{
      topic: topic,
      segment: segment_id,
      result: result,
      cause: cause
    })
  end

  @doc """
  An expire removed `topic`'s segment from the control plane and a replica did not answer the delete,
  leaving a directory behind on it.
  """
  @spec retention_orphan_left(String.t()) :: :ok
  def retention_orphan_left(topic) do
    :telemetry.execute([:malachi, :retention, :orphan_left], %{count: 1}, %{topic: topic})
  end

  @doc """
  A retention sweep found `topic` bound to a policy name its definitions do not resolve, so nothing of
  that topic was expired.
  """
  @spec retention_unresolved_policy(String.t()) :: :ok
  def retention_unresolved_policy(topic) do
    :telemetry.execute([:malachi, :retention, :unresolved_policy], %{count: 1}, %{topic: topic})
  end

  @doc """
  What a legal hold kept from the latest retention sweep, per held topic (`Malachi.Cluster.Retention.plan/5`);
  an empty map when nothing was held or this node did not sweep.
  """
  @spec retention_held(%{String.t() => %{segments: non_neg_integer(), bytes: non_neg_integer()}}) :: :ok
  def retention_held(held) when is_map(held) do
    :telemetry.execute([:malachi, :retention, :held], %{topics: map_size(held)}, %{held: held})
  end

  @doc """
  How far behind each listed consumer group is, by `{group, topic}` (`Malachi.Cluster.Retention.plan/5`); an
  empty map when no policy lists one or this node did not sweep.
  """
  @spec retention_group_lag(%{Malachi.Metadata.group_topic() => Malachi.Cluster.Retention.lag()}) :: :ok
  def retention_group_lag(lags) when is_map(lags) do
    :telemetry.execute([:malachi, :retention, :group_lag], %{groups: map_size(lags)}, %{lags: lags})
  end

  @doc """
  How many records every consumer group that committed is behind, by `{group, topic}`
  (`Malachi.Consumer.Lag.of_views/2`), and the pairs that could not be measured; both empty when this node did
  not measure.
  """
  @spec consumer_group_lag(
          %{Malachi.Metadata.group_topic() => non_neg_integer()},
          [Malachi.Metadata.group_topic()]
        ) :: :ok
  def consumer_group_lag(lags, unmeasured) when is_map(lags) and is_list(unmeasured) do
    :telemetry.execute(
      [:malachi, :consumer, :group_lag],
      %{groups: map_size(lags), unmeasured: length(unmeasured)},
      %{lags: lags, unmeasured: unmeasured}
    )
  end

  @doc """
  What each listed consumer group kept from the latest retention sweep, by `{group, topic}`
  (`Malachi.Cluster.Retention.plan/5`); an empty map when none kept anything or this node did not sweep.
  """
  @spec retention_pinned(%{Malachi.Metadata.group_topic() => Malachi.Cluster.Retention.pin()}) :: :ok
  def retention_pinned(pinned) when is_map(pinned) do
    :telemetry.execute([:malachi, :retention, :pinned], %{groups: map_size(pinned)}, %{pinned: pinned})
  end

  @doc "A sweep released `segments` of `topic` that a listed group has not read, because the pin reached `cap`."
  @spec retention_pin_override(String.t(), Malachi.Cluster.Retention.pin_cap(), pos_integer()) :: :ok
  def retention_pin_override(topic, cap, segments) do
    :telemetry.execute([:malachi, :retention, :pin_override], %{segments: segments}, %{topic: topic, cap: cap})
  end

  @doc """
  The backlog of every topic under a quota (`Malachi.Retention.BacklogQuota.run_now/1`), over it or not; an
  empty map when no policy sets one.
  """
  @spec backlog(%{Malachi.Metadata.topic_name() => Malachi.Retention.BacklogQuota.backlog()}) :: :ok
  def backlog(backlogs) when is_map(backlogs) do
    :telemetry.execute([:malachi, :backlog, :measured], %{topics: map_size(backlogs)}, %{backlogs: backlogs})
  end

  @doc """
  The active `segments` a heal pass found blocked for lack of replicas (`Malachi.Cluster.BlockedRange`), or `nil` when the
  healer has nothing to say, which takes its row off the gauge.
  """
  @spec blocked_ranges([Malachi.Metadata.segment_id()] | nil) :: :ok
  def blocked_ranges(nil), do: :telemetry.execute([:malachi, :heal, :blocked_ranges], %{ranges: nil}, %{segments: []})

  def blocked_ranges(segments) when is_list(segments),
    do: :telemetry.execute([:malachi, :heal, :blocked_ranges], %{ranges: length(segments)}, %{segments: segments})

  @doc "An append to `topic` was refused because the topic is over its backlog quota."
  @spec backlog_refused(String.t()) :: :ok
  def backlog_refused(topic) do
    :telemetry.execute([:malachi, :backlog, :refused], %{count: 1}, %{topic: topic})
  end

  @doc "The orphan sweeper reclaimed `count` replica directories in one pass."
  @spec retention_orphan_removed(non_neg_integer()) :: :ok
  def retention_orphan_removed(count) do
    :telemetry.execute([:malachi, :retention, :orphan_removed], %{count: count}, %{})
  end

  @doc "One retention sweep ran for `duration_us`, expiring `expired` segments with `failed` refusals."
  @spec retention_sweep(non_neg_integer(), non_neg_integer(), non_neg_integer()) :: :ok
  def retention_sweep(duration_us, expired, failed) do
    :telemetry.execute(
      [:malachi, :retention, :sweep],
      %{duration_us: duration_us, expired: expired, failed: failed},
      %{}
    )
  end

  @doc """
  The server labeled `server` received a message of `shape` as `kind` (`:cast`, `:info` or `:call`) with
  no clause for it, and dropped it rather than crash. Emitted from the server's own process.
  """
  @spec unexpected_message(atom(), :cast | :info | :call, term()) :: :ok
  def unexpected_message(server, kind, shape) do
    :telemetry.execute(
      [:malachi, :process, :unexpected_message],
      %{count: 1},
      %{server: server, kind: kind, shape: shape, pid: self()}
    )
  end

  @doc """
  The VM suspended `pid`, the server labeled `sender`, because the distribution buffer of the node `peer` was full.
  `peer` is `nil` when the connection was gone by the time the event was read. Emitted by
  `Malachi.Cluster.StallMonitor`, not by the suspended process.
  """
  @spec dist_busy(node() | nil, atom(), pid()) :: :ok
  def dist_busy(peer, sender, pid) do
    :telemetry.execute([:malachi, :cluster, :dist_busy], %{count: 1}, %{peer: peer, sender: sender, pid: pid})
  end

  @doc """
  The broker's control plane reconcile did not complete this tick, for `reason`:

    * `:skipped` - the previous tick's reconcile was still running, so this one did not start one;
    * `:down` - the reconcile task crashed;
    * `:timeout` - the reconcile task overran its deadline and was killed.

  All three leave the node serving from the view it already holds, which is correct but increasingly
  stale, so a rising total is the signal that the control plane is not answering. Emitted from the
  broker's own process.
  """
  @spec reconcile_degraded(:skipped | :down | :timeout) :: :ok
  def reconcile_degraded(reason) do
    :telemetry.execute([:malachi, :cluster, :reconcile_degraded], %{count: 1}, %{reason: reason})
  end

  @doc """
  One reconcile pass of the vnode coordinator manager: the vnodes the live ring named, how many this
  node hosts and leads, and how many coordinator trees the pass started and stopped. `placement` is
  `:unreadable` when the pass kept its set because the placement could not be read.
  """
  @spec vnode_reconcile(
          non_neg_integer(),
          non_neg_integer(),
          non_neg_integer(),
          non_neg_integer(),
          non_neg_integer(),
          :ok | :unreadable
        ) :: :ok
  def vnode_reconcile(ring, hosted, leading, started, stopped, placement) do
    :telemetry.execute(
      [:malachi, :cluster, :vnode_reconcile],
      %{ring: ring, hosted: hosted, leading: leading, started: started, stopped: stopped},
      %{placement: placement}
    )
  end

  @doc "One background scrub pass finished, with the segments it verified, found damaged and repaired."
  @spec scrub_pass(non_neg_integer(), non_neg_integer(), non_neg_integer(), non_neg_integer()) :: :ok
  def scrub_pass(verified, damaged, repaired, unrepairable) do
    :telemetry.execute(
      [:malachi, :storage, :scrub],
      %{verified: verified, damaged: damaged, repaired: repaired, unrepairable: unrepairable},
      %{}
    )
  end
end
