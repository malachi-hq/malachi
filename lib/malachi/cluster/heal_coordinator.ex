defmodule Malachi.Cluster.HealCoordinator do
  @moduledoc """
  Drives reactive self-healing: periodically (and on demand) it re-replicates under-replicated
  **sealed** segments to the currently live brokers, closing the loop *broker dies → membership
  marks it gone → its segments are healed*.

  It is decoupled from where membership and metadata actually live, via injected seams, so it can
  be tested in-process and wired to the real `Malachi.Cluster.MembershipServer` and control plane
  later without change:

    * `:live_brokers` - `(-> [broker])`, the currently alive broker set (e.g. from
      `Malachi.Cluster.MembershipServer.alive_members/1`). A read that exits (the server did not answer in
      time) skips the pass, as a `:metadata_source` that exits does, and is logged once per cause;
    * `:metadata_source` - `(-> Malachi.Metadata.t())`, the current metadata;
    * `:apply_command` - `(Malachi.Metadata.command() -> any)`, applies a `:set_segment_replicas`
      command to the control plane;
    * `:replication_factor` - the target replica count;
    * `:replica_floor` - the fewest replicas an active segment may hold
      (`Malachi.Cluster.ReplicaTracker.replica_floor/2`); one placed on fewer is a failover candidate while the
      live set holds that many brokers (see `Malachi.Cluster.Failover`). Default `nil`, no floor;
    * `:interval` - the healing period in ms (default 5000). No environment variable sets it, which is
      why the warning about a value that cannot be a period names the option rather than a setting an
      operator could look for;
    * `:leader?` - `(-> boolean())`, whether this node should heal this pass (default always). Only the
      cluster's membership leader heals, so N nodes do not redo the same work (1C); a non-leader still
      ticks but skips the pass. `heal_now/1` is a manual trigger and always runs;
    * `:heal_opts` - forwarded to `Malachi.Cluster.SelfHealing.heal_sealed/4` (e.g. `:batch_size`, and the
      placement options `:spread_by`, `:broker_attributes` and `:min_domains`). A heal command the pass plans
      for a set below `:min_domains` is reported in one warning per pass, whether or not it then lands, as
      `heal_now/2`'s `applied` is.

  Each pass **reconciles** against the live set: it runs `Malachi.Cluster.SelfHealing.heal_sealed/4`
  (re-replicating under-replicated sealed segments, backfilling via `Malachi.Cluster.Catchup`) and
  `Malachi.Cluster.Failover.plan/5` (sealing active segments whose primary died, that have a copy that
  failed in storage, or whose live replicas fall below the acknowledgement quorum, so writing rolls to a
  fresh segment), and hands the resulting commands to the control
  plane, seals first, stopping at the first one the broker does not answer. A refusal does not stop the rest: the
  first refusal of a pass is logged unless the last recorded skip already has its kind, and the commands after it
  still go out. A later refused pass logs
  again only when the kind of skip differs from the last one recorded, and a pass with neither a refusal nor an unanswered
  call resets that record. The commands after an
  unanswered one wait for the next pass,
  which plans them again, except a failover seal whose reason is gone by then (see `apply_commands/2`'s
  comment, and #269). Membership is a view, so before fencing for failover the pass asks, read-only, each
  broker the view calls gone that a candidate needs, and leaves alone a segment that is no candidate once
  those that answered are counted: a suspicion is not a failure. The exception is a segment an earlier
  pass already fenced a follower of for a seal that did not land, which is kept so the seal is retried.
  `heal_now/1` runs one pass
  synchronously and returns the combined result, for tests and manual triggers; its `applied` is what the pass
  planned, as in `Malachi.Cluster.SelfHealing`, not what reached the control plane.

  Failover needs to know what each surviving replica holds, which no pure function can answer, so this
  pass does the probing, in two steps whose order carries the safety. `Failover.candidates/3` names the
  segments; each live replica is MEASURED (`:probe`), which leaves it writable; and only once those
  answers reach the seal quorum (`Failover.seal_quorum/1`) is each answering replica FENCED (`:fence`),
  which is what makes its answer final. The fence answers go to `Failover.plan/5`, which applies the
  same rule again to them, so a fence that fails on enough replicas still declines rather than sealing on
  too few.

  Fencing before knowing whether enough answered would close replicas of a segment the pass then
  declines to seal, and nothing unseals a store: see `Malachi.Cluster.Failover`'s moduledoc. A replica
  that does not answer in time simply does not count, which is what leaves a segment below the seal
  quorum unsealed and its range blocked; that case is logged every pass, because a blocked range that
  says nothing is the failure mode worth avoiding.

    * `:probe` - `((replica, segment_id, base_offset) -> {end_offset, byte_size} | :error)`, how a
      replica is MEASURED (default `Malachi.Cluster.ReplicationServer.durable_stats/4` with a short
      timeout, so an unreachable replica cannot stall the pass);
    * `:fence` - the same shape, how a replica is CLOSED once the seal quorum has answered (default
      `Malachi.Cluster.ReplicationServer.seal/4`). Separate from `:probe` so a test can watch a pass
      measure without fencing, which is the property that must hold below the seal quorum;
    * `:seal_state` - `((replica, [{segment_id, base_offset}]) -> %{segment_id => {end_offset, byte_size}})`,
      which of a replica's segments are ALREADY fenced (default
      `Malachi.Cluster.ReplicationServer.fenced_segments/3`, answering `%{}` on any error). See the
      orphaned-fence pass below; the failover pass also asks it, batched per follower, about the few
      candidates a suspected broker's answer would otherwise drop;
    * `:failed_state` - `((replica, [segment_id]) -> MapSet.t(segment_id) | :unknown)`, which of a replica's
      segments have a copy that FAILED there in storage (default
      `Malachi.Cluster.ReplicationServer.failed_segments/3`, answering `:unknown` on any error, which leaves
      those segments out of the integrity pass for that tick; while a live replica stays silent, its segments
      wait there, which is a deliberate trade for never probing a copy that may be latched. The membership
      pass is not held back by this, but it never backfills from a replica whose latch was not read: a segment with no
      other source waits for a later tick). An
      active one becomes a failover candidate (see "A copy that failed" in `Malachi.Cluster.Failover`); a
      sealed one is a lost replica `Malachi.Cluster.SelfHealing` replaces on another broker;
    * `:discard_copy` - `((replica, segment_id) -> any)`, how a failed copy that was replaced is removed
      from the broker it failed on (default `Malachi.Cluster.ReplicationServer.delete/2`, which also clears
      the latch there). Called only once the control plane shows the copy gone from the replica set: a
      copy deleted while still listed would answer a read with nothing rather than an error, and a read
      that finds nothing takes the range as drained;
    * `:probe_timeout` - ms for the probing defaults `:probe`, `:fence`, `:seal_state`, `:seal_evidence`, `:failed_state`,
      `:settled_confirmed`, `:damaged_reasons`, `:measure_damaged`, `:release_damaged` and `:copy_ends` (default 1000).

  ## The rotted-tail pass

  A single-copy segment whose active tail rotted is latched by its only replica, so neither failover nor
  healing can seal or replace it (`Malachi.Cluster.RottedTail` documents why, and why the end it seals at hands no
  offset out twice). Each pass takes the copies the failure probe found latched, asks only the ones
  `RottedTail.candidates/2` names why they are latched, and measures those latched for their damaged tail and
  seals them like every other seal of the pass. Every live copy of a segment its control plane sealed with lost
  stretches is asked to release itself, since a restart between the seal and the release forgets the latch; a
  copy already released answers from memory. Measuring and releasing read the whole copy, so its replication server runs them outside its loop
  and the pass never waits on them: a copy still being worked on is asked again on the next tick. The seal is
  logged as it is planned, with what it declares lost, and a measurement the pass cannot seal on is logged once.

    * `:damaged_reasons` - `((replica, [segment_id]) -> %{segment_id => reason})`, why each latched copy
      failed (default `Malachi.Cluster.ReplicationServer.failed_segment_reasons/3`, answering `%{}` on any error);
    * `:measure_damaged` - `((replica, segment_id) -> {:ok, measurement} | :measuring | {:error, reason})`
      (default `Malachi.Cluster.ReplicationServer.measure_damaged/3`);
    * `:release_damaged` - `((replica, segment_id, lost, end_offset) -> :ok | :releasing | {:error, reason})`
      (default `Malachi.Cluster.ReplicationServer.release_damaged/5`).

  ## The stalled-follower pass

  A follower of an active segment catches up on the next push, and a segment nothing writes to has none. Each pass asks
  the live copies of every active segment where they end, and asks a follower that has been behind its primary at the
  same offset for two passes to catch up (`Malachi.Cluster.StalledFollower`). A replica that did not answer the failure
  probe is not asked, so one that hangs does not cost the pass another timeout.

    * `:copy_ends` - `((replica, [segment_id]) -> %{segment_id => copy_end})` (default
      `Malachi.Cluster.ReplicationServer.copy_ends/3`, answering what it learned before any error);
    * `:catch_up` - `((replica, segment, source) -> any)` (default
      `Malachi.Cluster.ReplicationServer.catch_up/5`).

  ## The orphaned-fence pass

  Alongside failover, each pass reconciles the state where a segment's store is FENCED while the
  control plane still calls it active, which stops its range from taking any write and which nothing
  else converges (`Malachi.Cluster.OrphanedFence` documents how it arises and why it is terminal).
  `OrphanedFence.candidates/2` names the copies, `:seal_state` asks each live replica which of them are fenced, and
  `OrphanedFence.judge/4` decides, on a control plane read again after the answers: a fenced primary is sealed at its
  end when its peers confirm it, or, with too few of them left, when `:seal_evidence` shows that the primary is still the
  process the segment was opened with and so holds every acknowledged record; and a segment with a fenced follower is closed by the failover
  pass.

    * `:seal_evidence` - `((replica, segment) -> {:ok, copy} | {:error, :unreachable} | :unknown)`, what a segment's primary says of its own copy
      (default `Malachi.Cluster.ReplicationServer.seal_evidence/4`). Asked only about a segment whose primary was found
      fenced with too few followers answering.

  Three seams rather than two, because this one differs from `:probe` on both axes that matter. It is
  asked about EVERY active segment on every pass rather than a handful of failover candidates, so it is
  batched per replica and its default answers from a marker check rather than opening and flushing each
  log. And like `:probe` it must never fence: this pass visits the whole workload, so a probe that
  fenced here would close a replica of every range it asked about, and nothing unseals a store.

  ## The settling pass

  The other half of the same split, on SEALED segments: the control plane records a length and a copy
  on disk does not agree with it (`Malachi.Cluster.SealedOverrun` documents how a copy comes to hold
  more than the seal says, and why the recorded length is the one that wins). The copies to settle come
  from the integrity probe `Malachi.Cluster.SelfHealing` already runs over sealed segments whose replicas are
  all live, not under-replicated, and whose latch state was readable this tick, as its `:unsettled` list, so
  this pass asks the probe for the bytes (batched per replica, one `ReplicationServer.stored_bytes_of/4` call per chunk of segments) and, for each copy above the recorded size, whether its marker is on disk:
  `SealedOverrun.plan/4` turns that list into `seal_at` calls, starting
  just past the copy the last pass reached, the
  `:settle_copy` seam makes them, and the `:confirm_settled` seam then records, for each copy that holds
  exactly its seal's records without trimming this pass, the marker that `:settled_confirmed` reads on the next pass.
  A copy trimmed this pass is confirmed on a later pass only if its bytes are still above the recorded size.

    * `:settle_copy` - `((replica, segment_id, base_offset, end_offset) ->
      {:ok, dropped, byte_size, held_end} | :unreachable | :error)`,
      how one copy is trimmed to the recorded length and fenced there, or fenced at its shorter length when it
      holds fewer records (default
      `Malachi.Cluster.ReplicationServer.seal_at/5`). `:unreachable` stops the pass, so the copies after it wait
      for the next tick. Unlike `:fence` it takes the length, because the
      whole point is that the number is the control plane's and not the replica's;
    * `:settle_timeout` - ms for that call (default 5000, not `:probe_timeout`). It bounds the trim
      and fence, which open the log, check the records kept and fsync. A probe's
      one second would time out on a large segment and have the pass retry work it had already done;
    * `:confirm_settled` - `((replica, segment_id) -> :ok | {:error, reason})`, writes the marker that
      records a copy as settled (default `Malachi.Cluster.ReplicationServer.confirm_settled/3`).
      `{:error, :unreachable}` ends the confirmations of the pass, which resume on the next tick;
    * `:settled_confirmed` - `((replica, segment_id) -> boolean)`, whether that marker is on disk (default
      `Malachi.Cluster.ReplicationServer.settled_confirmed?/3`, with `:probe_timeout`);
    * `:confirm_timeout` - ms for the marker write and directory sync of `:confirm_settled` (default 2000). The
      confirmation runs inside the tick, and each one is bounded by this timeout. The pass's total is not: a call
      already started finishes past its budget, as `:settle_budget` describes. A call that times out ends the pass's
      confirmations, and the copy is confirmed on a later pass;
    * `:settle_budget` - ms a settle pass may spend starting its trims (default 2000), and ms its confirmations may
      spend starting theirs, on a clock of their own. A call already started finishes, so each phase can run one call
      past its budget; what it does not reach waits for the next tick;
    * `:settle_batch_size` - copies attempted per pass (default 64), taken in turn: each pass starts just past the
      last copy the previous one attempted. The FIRST pass after this ships
      may find many sealed copies over their recorded size at once, and an unbounded pass would put that
      whole scan and fsync load on the disk the produce path is using. Separate from `:heal_opts`'
      `:batch_size`, which bounds how much a backfill copies, because the two answer different
      questions and tying them would make one of them unexplainable.

  Fencing here is safe, unlike fencing while probing an active segment: the control plane has already
  sealed the segment, so the pass has no decision left to decline and there is no copy it can close
  that it might have wanted open. `SealedOverrun`'s moduledoc carries the full argument.
  """

  use GenServer

  require Logger

  alias Malachi.Cluster.BlockedRange
  alias Malachi.Cluster.Failover
  alias Malachi.Cluster.OrphanedFence
  alias Malachi.Cluster.PeriodicWorker
  alias Malachi.Cluster.Placement
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Cluster.RottedTail
  alias Malachi.Cluster.SealedOverrun
  alias Malachi.Cluster.SelfHealing
  alias Malachi.Cluster.StalledFollower
  alias Malachi.I18n
  alias Malachi.Metadata
  alias Malachi.Telemetry

  @default_interval 5_000

  # How many segments one question about fences, or about where copies end, names (`in_chunks/4`).
  @fence_chunk 100

  # Copies settled per pass. Small on purpose: each one opens a log, verifies every record it keeps and
  # fsyncs, and the first pass after this ships finds every sealed copy in the cluster at once.
  @default_settle_batch_size 64

  @doc "Starts the coordinator. See the module doc for required options."
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    {gen_server_opts, opts} = Keyword.split(opts, [:name])
    GenServer.start_link(__MODULE__, opts, gen_server_opts)
  end

  @doc """
  Runs one healing pass synchronously and returns the `SelfHealing.heal_sealed/4` result. The call waits up to
  `timeout` ms (default 30 seconds): a pass with settling work can run longer than the five-second default.
  """
  @spec heal_now(GenServer.server(), timeout()) :: SelfHealing.result()
  def heal_now(server, timeout \\ 30_000), do: GenServer.call(server, :heal_now, timeout)

  # --- server ---

  @impl true
  def init(opts) do
    state =
      Map.merge(PeriodicWorker.new(opts, :heal, @default_interval, :heal_coordinator_interval), %{
        live_brokers: Keyword.fetch!(opts, :live_brokers),
        metadata_source: Keyword.fetch!(opts, :metadata_source),
        apply_command: Keyword.fetch!(opts, :apply_command),
        replication_factor: Keyword.fetch!(opts, :replication_factor),
        replica_floor: Keyword.get(opts, :replica_floor),
        leader?: Keyword.get(opts, :leader?, fn -> true end),
        heal_opts: Keyword.get(opts, :heal_opts, []),
        # The segments whose heal failed, taken after the others until they heal, so a segment that keeps failing
        # at the head of the order does not hold back the rest (`SelfHealing.heal_sealed/4`, `deferred/3`).
        heal_deferred: MapSet.new(),
        # The brokers the cluster is configured with, and the name its pass reports are logged under. A pass whose
        # live set lacks one of them is a pass during an outage, which is when what the pass did is worth a line:
        # see `report_pass/6`. No brokers configured (discovery, or a test) leaves only a pass with a failover
        # candidate to report.
        expected_brokers: Keyword.get(opts, :expected_brokers, fn -> [] end),
        label: Keyword.get(opts, :label, "node-wide"),
        # Whether the last pass that ran was one during an outage: a pass that is skipped then says so every time,
        # where `PeriodicWorker.skip/3` logs only the first of a run.
        degraded?: false,
        # Two seams, not one, because the two calls differ in consequence: `:probe` measures and leaves
        # the replica writable, `:fence` closes it. Injectable separately so a test can watch a pass
        # measure without fencing, which is exactly the case that must hold below the seal quorum.
        probe: Keyword.get(opts, :probe, default_probe(Keyword.get(opts, :probe_timeout, 1_000))),
        fence: Keyword.get(opts, :fence, default_fence(Keyword.get(opts, :probe_timeout, 1_000))),
        # The third seam. Read-only like `:probe`, batched per replica unlike either, and asked about every
        # active segment's primary (and a rescued failover candidate's followers). See the moduledoc.
        seal_state: Keyword.get(opts, :seal_state, default_seal_state(Keyword.get(opts, :probe_timeout, 1_000))),
        seal_evidence:
          Keyword.get(opts, :seal_evidence, default_seal_evidence(Keyword.get(opts, :probe_timeout, 1_000))),
        # The fourth seam, as cheap as `:seal_state` (a lookup, no disk) and batched per replica, because it is
        # asked of every live replica of every active segment.
        failed_state: Keyword.get(opts, :failed_state, default_failed_state(Keyword.get(opts, :probe_timeout, 1_000))),
        discard_copy: Keyword.get(opts, :discard_copy, &ReplicationServer.delete/2),
        # The fifth seam, and one of the seams that WRITE. Its timeout and its batch are its own for
        # the reasons in the moduledoc: it opens and fsyncs where the others stat or look up a marker.
        settle_copy: Keyword.get(opts, :settle_copy, default_settle_copy(Keyword.get(opts, :settle_timeout, 5_000))),
        settle_batch_size: Keyword.get(opts, :settle_batch_size, @default_settle_batch_size),
        settle_budget: Keyword.get(opts, :settle_budget, 2_000),
        confirm_settled:
          Keyword.get(opts, :confirm_settled, default_confirm_settled(Keyword.get(opts, :confirm_timeout, 2_000))),
        settled_confirmed:
          Keyword.get(opts, :settled_confirmed, default_settled_confirmed(Keyword.get(opts, :probe_timeout, 1_000))),
        # The rotted-tail pass's seams (see the moduledoc), and the measurements it could not seal on, by segment, so
        # each is logged once rather than on every tick.
        damaged_reasons:
          Keyword.get(opts, :damaged_reasons, default_damaged_reasons(Keyword.get(opts, :probe_timeout, 1_000))),
        measure_damaged:
          Keyword.get(opts, :measure_damaged, default_measure_damaged(Keyword.get(opts, :probe_timeout, 1_000))),
        release_damaged:
          Keyword.get(opts, :release_damaged, default_release_damaged(Keyword.get(opts, :probe_timeout, 1_000))),
        rotted_unsealed: %{},
        # The stalled-follower pass's seams, and the followers the last pass found behind.
        copy_ends: Keyword.get(opts, :copy_ends, default_copy_ends(Keyword.get(opts, :probe_timeout, 1_000))),
        catch_up: Keyword.get(opts, :catch_up, &default_catch_up/3),
        followers_behind: %{},
        # The last copy a settle pass attempted. Not persisted: a restart of the process starts the rotation at the
        # beginning of the list, which costs time and nothing else, since the pass is level-triggered.
        settle_after: nil
      })

    PeriodicWorker.schedule(state)
    {:ok, state}
  end

  @impl true
  def handle_call(:heal_now, _from, state) do
    {result, state} = run(state)
    {:reply, result, state}
  end

  def handle_call(message, _from, state), do: PeriodicWorker.unknown_call(state, message)

  # Nothing casts to this server; without this clause, `use GenServer` would stop it on the first cast.
  @impl true
  def handle_cast(message, state), do: PeriodicWorker.unknown_cast(state, message)

  @impl true
  def handle_info(:tick, state), do: PeriodicWorker.tick(state, &heal_if_leader/1)

  def handle_info(message, state), do: PeriodicWorker.unknown_info(state, message)

  # The gate belongs to the tick alone: `heal_now/1` is a manual trigger and ignores it.
  defp heal_if_leader(state) do
    if state.leader?.() do
      state |> run() |> elem(1)
    else
      Telemetry.blocked_ranges(nil)
      state
    end
  end

  # --- internals ---

  # A pass that could not read the metadata is a pass that did not happen: reported once per cause
  # (`PeriodicWorker.skip/3`), not crashed, as the scrubber does (see `PeriodicWorker.ask/1`). A broker busy
  # for longer than the call's timeout while other nodes restart is the ordinary case, and a crash would say
  # nothing an operator could act on. Only the node-wide coordinator's source can exit (a call to the
  # broker): a vnode's answers an empty metadata when its group cannot be read
  # (`Malachi.Application.vnode_metadata_source/1`), and that pass finds nothing to do.
  #
  # The live broker set is read the same way, for the same reason. It comes from the membership server, which
  # can stay silent past its call's timeout while a peer leaves or rejoins (met in the rolling upgrade drill,
  # on a node that was neither restarting nor partitioned). A pass with no live set does not act, as one with
  # no metadata does not: the liveness every probe, fence and seal below is judged against is exactly what it
  # could not read. Only the node-wide coordinator's `leader?` gate reads the membership server (and takes a
  # silent one as "not the leader"), so there this read meets silence only when it starts between the gate and
  # the read. A vnode's coordinator is gated on leading its ra group, which never asks the membership server,
  # so for it this is the only membership read of the pass, and every tick of a silence is skipped here.
  defp run(state) do
    started = System.monotonic_time(:millisecond)

    with {:metadata, {:ok, metadata}} <- {:metadata, PeriodicWorker.ask(state.metadata_source)},
         {:membership, {:ok, live}} <- {:membership, PeriodicWorker.ask(state.live_brokers)} do
      run(state, metadata, live, %{started: started})
    else
      {:metadata, {:error, reason}} -> skipped(state, :heal_metadata_unavailable, reason, started)
      {:membership, {:error, reason}} -> skipped(state, :heal_membership_unavailable, reason, started)
    end
  end

  # During an outage a skipped pass is the healer not acting while a range may be blocked, so it is said on every
  # pass, not only the first of a run.
  #
  # What the last pass counted as blocked is taken back: a pass that saw nothing knows nothing, and the count may stand
  # for as long as the reads keep failing.
  defp skipped(state, message, reason, started) do
    Telemetry.blocked_ranges(nil)

    if state.degraded? do
      Logger.info(
        I18n.t(:heal_pass_skipped_during_outage,
          label: state.label,
          skip: message,
          reason: short_inspect(reason),
          ms: System.monotonic_time(:millisecond) - started
        )
      )
    end

    {%{applied: [], below_min_domains: [], failed: [], repaired: []}, PeriodicWorker.skip(state, message, reason)}
  end

  # `clock` holds the monotonic times of the pass's start and of its fence probe, so an orphan line can say
  # when the read it judged by was taken.
  defp run(state, metadata, live, %{started: started} = clock) do
    now_ms = System.system_time(:millisecond)

    # Asked first, because both halves below act on it: a failed copy of an active segment is a failover
    # candidate, and one of a sealed segment is a lost replica to replace.
    {failed, unknown_replicas} = probe_failures(state, metadata, live)

    heal_opts =
      state.heal_opts
      |> Keyword.put(:failed, failed)
      |> Keyword.put(:unknown_replicas, unknown_replicas)
      |> Keyword.put(:settled_confirmed, state.settled_confirmed)
      |> Keyword.put(:deferred, state.heal_deferred)

    healed = SelfHealing.heal_sealed(metadata, live, state.replication_factor, heal_opts)
    still = {metadata, live, state.replication_factor, failed}
    state = %{state | heal_deferred: deferred(state.heal_deferred, healed, still)}
    {rotted_reports, state} = rotted_tail(state, metadata, {live, failed}, now_ms)
    rotted = Enum.map(rotted_reports, &elem(&1, 0))
    state = catch_up_followers(state, metadata, live, unknown_replicas)
    probe_started = System.monotonic_time(:millisecond)
    fences = probe_fences(state, metadata, live)
    clock = Map.merge(clock, %{probe_started: probe_started, probed_at: System.monotonic_time(:millisecond)})
    view = {live, failed, unknown_replicas}
    {judged, clock} = judge_fences(state, metadata, fences, view, clock)

    {probes, candidates} = probe_candidates(state, judged, live, failed)
    closed = Map.keys(judged.closed)
    seals = Failover.plan(judged.metadata, live, probes, now_ms, failed, state.replica_floor, closed)
    # A segment can be both a failover candidate and one whose primary was found fenced. It is sealed once, and not
    # counted as a divergence the orphaned-fence pass healed.
    sealed_here = MapSet.new(seals, &Metadata.sealed_segment_id/1)
    orphans = OrphanedFence.plan(judged.metadata, judged.orphans, now_ms)
    orphans = Enum.reject(orphans, &(Metadata.sealed_segment_id(&1) in sealed_here))

    applied = healed.applied ++ seals ++ orphans ++ rotted
    state = apply_commands(state, seals ++ orphans ++ rotted ++ healed.applied)
    state = report_pass(state, metadata, live, candidates, seals, started)
    discard_replaced_copies(state, replaced_copies(healed.applied, failed))
    report_blocked(metadata, live, failed, candidates, report_orphans(orphans, state, clock))
    report_rotted_seals(state, rotted_reports)
    state = settle_sealed_copies(state, metadata, healed.unsettled)

    # A heal that cannot complete leaves the cluster under-replicated; the periodic tick used to
    # discard the result, making persistent failures invisible until something else broke.
    if healed.failed != [] do
      Logger.warning(I18n.t(:heal_repair_failed, count: length(healed.failed), failures: inspect(healed.failed)))
    end

    report_below_min_domains(healed.below_min_domains)

    {%{applied: applied, below_min_domains: healed.below_min_domains, failed: healed.failed, repaired: healed.repaired},
     state}
  end

  # The blocked ranges, for the gauge and the listing: the candidates probed without reaching the seal quorum,
  # less the ones `sealed` on a fenced primary's proof, once the control plane shows them sealed, and the segments
  # with no replica left to probe, which are never candidates. A vnode whose metadata could not be read answers an
  # empty one, and that would read as nothing blocked, so a pass over no segment reports nothing.
  defp report_blocked(%{segments: segments}, _live, _failed, _candidates, _sealed) when map_size(segments) == 0,
    do: Telemetry.blocked_ranges(nil)

  defp report_blocked(metadata, live, failed, candidates, sealed) do
    probed = MapSet.new(candidates, fn {segment, _statuses, _answered, _reason} -> segment.id end)

    below =
      for {segment, _statuses, answered, _reason} <- candidates,
          segment.id not in sealed,
          not Failover.seal_quorum?(answered, segment.replica_set),
          do: segment.id

    unreachable =
      for %{available: 0, segment: segment} <- BlockedRange.blocked(metadata, MapSet.new(live), failed),
          segment.id not in probed,
          do: segment.id

    Telemetry.blocked_ranges(below ++ unreachable)
  end

  # Handed to the broker one at a time, and stopped at the first that does not answer: a broker busy past the
  # call's timeout is the ordinary case `run/1` describes, and every command after it would wait on the same
  # broker. A command that timed out may still have landed, which is why what follows re-reads the control
  # plane rather than trusting this list.
  #
  # Seals are handed over first (`run/3`), because this pass has already fenced their replicas. A heal command
  # or an orphan seal that did not land is planned again by the next pass, but a failover seal is planned only
  # while its reason lasts: its primary dead, a copy latched as failed in storage, or its live replicas below
  # the acknowledgement quorum. One that did not land, whose reason is gone by the next pass (the primary
  # back in the view, the primary's failed copy unlatched by a restart of its replication server, or enough
  # replicas back), leaves the segment active with fenced followers and an unfenced primary. The next pass finds the
  # fenced follower and seals it then (`judge_fences/5`). Going first keeps a slow heal command from being what holds
  # one back in the meantime, and nothing more: the first command that does not answer stops every command after it,
  # so a failover seal can still be left behind by its own call, by an earlier seal, or by the head move
  # `Malachi.Cluster.Failover.plan/7` pairs with each seal of a segment before it (#269).
  # A refusal is different: the broker answered, with `{:error, reason}` from the control plane (a migrating topic,
  # for one). It does not stop the rest, so a refused seal of one topic does not hold back the heal commands and seals
  # of the others on this vnode. The first refusal of a pass is the one logged; a later refusal in the same pass
  # is not. A refusal followed by a command the broker does not answer logs both, unless the last recorded skip
  # already has the refusal's kind. An
  # already-sealed answer is convergence, not a refusal: the metadata holds a seal at a different length, which
  # `{:already_sealed, length}` reports only when it differs from the one sent. The winner's length stands, so this
  # pass neither skips nor logs, and the next pass re-reads the control plane to see the recorded length.
  defp apply_commands(state, commands) do
    outcome =
      Enum.reduce_while(commands, %{refused: nil, unanswered: nil}, fn command, outcome ->
        case PeriodicWorker.ask(fn -> state.apply_command.(command) end) do
          {:ok, {:error, {:already_sealed, _length}}} ->
            {:cont, outcome}

          # A transport failure that ra returns as a value is no answer from the control plane, so it stops the pass
          # like one that exited. Those values are the ones ra's process_command gives for a server that timed out, is
          # gone or was stopped: `timeout`, `noproc`, `nodedown` and `shutdown`.
          {:ok, {:error, transport}} when transport in [:timeout, :noproc, :nodedown, :shutdown] ->
            {:halt, %{outcome | unanswered: transport}}

          {:ok, {:error, reason}} ->
            {:cont, %{outcome | refused: outcome.refused || reason}}

          {:ok, _reply} ->
            {:cont, outcome}

          {:error, reason} ->
            {:halt, %{outcome | unanswered: reason}}
        end
      end)

    state =
      if outcome.refused,
        do: PeriodicWorker.skip(state, :heal_commands_refused, outcome.refused),
        else: state

    cond do
      outcome.unanswered -> PeriodicWorker.skip(state, :heal_commands_unapplied, outcome.unanswered)
      outcome.refused -> state
      true -> PeriodicWorker.resume(state)
    end
  end

  # The most failover candidates one pass describes line by line; the rest are counted. A whole broker lost puts
  # every active segment it led in the list at once.
  @candidates_sample 10

  # What a pass did while the cluster is short of a broker, or while it had a failover candidate: one summary line
  # (the live set, how many active segments have their primary outside it, how many were candidates and sealed,
  # how long the pass took), one line for each of the first `@candidates_sample` candidates (what each replica
  # answered and whether the seal quorum was reached), and one for each failover seal handed to the control plane
  # with whether the control plane took this pass's commands. Nothing otherwise: a healthy cluster logs no line.
  # Without it, a range blocked during an outage left no trace of whether the healer saw the broker gone, asked
  # the survivors, or sealed at all.
  defp report_pass(state, metadata, live, candidates, seals, started) do
    degraded? = short_of_a_broker?(state, live) or candidates != []

    if degraded? do
      live_set = MapSet.new(live)
      active = for {_id, %{state: :active} = segment} <- metadata.segments, do: segment
      sealed = Enum.filter(seals, &Metadata.sealed_segment_id/1)

      Logger.info(
        I18n.t(:heal_pass_during_outage,
          label: state.label,
          live: short_inspect(Enum.map(live, &broker_name/1)),
          active: length(active),
          primary_down: Enum.count(active, &primary_outside?(&1, live_set)),
          candidates: length(candidates),
          sealed: length(sealed),
          ms: System.monotonic_time(:millisecond) - started
        )
      )

      report_candidates(candidates)
      report_seals(seals, sealed, state.skipping)
    end

    %{state | degraded?: degraded?}
  end

  defp short_of_a_broker?(state, live) do
    live_set = MapSet.new(live)
    Enum.any?(state.expected_brokers.(), &(not MapSet.member?(live_set, &1)))
  end

  defp primary_outside?(%{replica_set: replica_set}, live_set),
    do: replica_set != [] and not MapSet.member?(live_set, hd(replica_set))

  defp report_candidates(candidates) do
    candidates
    |> Enum.take(@candidates_sample)
    |> Enum.each(fn {segment, statuses, answered, reason} ->
      Logger.info(
        I18n.t(:heal_failover_candidate,
          segment_id: inspect(segment.id),
          reason: reason,
          replicas: short_inspect(Enum.map(statuses, fn {r, status} -> {broker_name(r), replica_outcome(status)} end)),
          outcome: if(Failover.seal_quorum?(answered, segment.replica_set), do: :will_seal, else: :below_quorum)
        )
      )
    end)

    if length(candidates) > @candidates_sample do
      Logger.info(I18n.t(:heal_failover_candidates_more, count: length(candidates) - @candidates_sample))
    end
  end

  defp replica_outcome({:ok, {end_offset, _sizes}}), do: {:end_offset, end_offset}
  defp replica_outcome(other), do: other

  # A seal and the head it moves come in pairs from `Failover.plan/7`; the head is found by id rather than by
  # position. `skipping` is what `apply_commands/2` left: a refusal or an unanswered command means the control
  # plane may not hold this seal, and the next pass plans it again.
  defp report_seals(seals, sealed, skipping) do
    heads = for {:set_segment_replicas, id, [head | _], _expected} <- seals, into: %{}, do: {id, head}

    applied =
      if skipping in [:heal_commands_refused, :heal_commands_unapplied], do: skipping, else: :heal_commands_applied

    for seal <- sealed do
      id = Metadata.sealed_segment_id(seal)

      Logger.info(
        I18n.t(:heal_failover_sealed,
          segment_id: inspect(id),
          length: elem(seal, 2),
          head: inspect(broker_name(Map.get(heads, id))),
          applied: applied
        )
      )
    end

    :ok
  end

  defp broker_name({_name, node}) when is_atom(node), do: node
  defp broker_name(other), do: other

  defp short_inspect(term), do: inspect(term, limit: 20, printable_limit: 200)

  # The most segment ids one below-min-domains warning names. Losing a whole zone puts every segment it held
  # below the target at once, and one line per segment would flood the log with the same fact.
  @below_min_domains_sample 10

  # One line per pass for every heal command this pass planned for a set below `:min_domains` (healing never
  # refuses a set for domain diversity, see `Malachi.Cluster.SelfHealing`): the count and the first few ids.
  # Planned, not landed: a command the control plane did not take is planned, and reported, again next pass.
  defp report_below_min_domains([]), do: :ok

  defp report_below_min_domains(segment_ids) do
    Logger.warning(
      I18n.t(:heal_below_min_domains,
        count: length(segment_ids),
        sample: inspect(Enum.take(segment_ids, @below_min_domains_sample))
      )
    )
  end

  # The rotted-tail pass (see the moduledoc): the seal commands it plans, each with what it declares, which `run/4`
  # applies with the others, and
  # the state with the measurements it could not seal on. A release is asked for and its answer left: a copy
  # still being released, or refused, is asked again next tick, and its replication server logs what it refused.
  defp rotted_tail(state, metadata, {live, failed}, now_ms) do
    reasons =
      for {replica, segment_ids} <- RottedTail.candidates(metadata, failed), into: %{} do
        {replica, state.damaged_reasons.(replica, segment_ids)}
      end

    work = RottedTail.measurements(metadata, reasons) ++ RottedTail.releases(metadata, live)
    {seals, unsealed} = Enum.flat_map_reduce(work, %{}, &rotted_step(state, metadata, &1, now_ms, &2))
    {seals, report_unsealed(state, unsealed)}
  end

  defp rotted_step(state, _metadata, {:release, replica, segment_id, lost, end_offset}, _now_ms, unsealed) do
    _answer = state.release_damaged.(replica, segment_id, lost, end_offset)
    {[], unsealed}
  end

  defp rotted_step(state, metadata, {:measure, replica, segment_id}, now_ms, unsealed) do
    with {:ok, measurement} <- state.measure_damaged.(replica, segment_id),
         {:ok, command, report} <- RottedTail.seal(Map.fetch!(metadata.segments, segment_id), measurement, now_ms) do
      Logger.error(I18n.t(:rotted_tail_sealing, Keyword.new(Map.put(report, :segment_id, inspect(segment_id)))))
      {[{command, report}], unsealed}
    else
      {:error, reason} -> {[], Map.put(unsealed, segment_id, reason)}
      _measuring -> {[], unsealed}
    end
  end

  # Counted from what LANDED, re-read from the control plane, as `report_orphans/3` counts: a seal planned here can
  # fail on the very call that applies it, and is planned again by the next pass. A re-read that fails counts
  # nothing, which undercounts rather than counting a loss twice.
  defp report_rotted_seals(_state, []), do: :ok

  defp report_rotted_seals(state, rotted) do
    with {:ok, fresh} <- PeriodicWorker.ask(state.metadata_source) do
      for {command, report} <- rotted,
          segment_id = Metadata.sealed_segment_id(command),
          %{state: :sealed} = segment <- [Map.get(fresh.segments, segment_id)],
          Metadata.lost(segment) == elem(command, 6),
          do: Telemetry.sealed_with_loss(segment_id, report.exact, report.ceiling)
    end

    :ok
  end

  # A copy this pass could not seal on is logged when it first is, or when the reason changes, and forgotten once
  # it is not met again, so a later one is logged afresh.
  defp report_unsealed(state, unsealed) do
    for {segment_id, reason} <- Enum.sort(unsealed), Map.get(state.rotted_unsealed, segment_id) != reason do
      Logger.warning(I18n.t(:rotted_tail_not_sealed, segment_id: inspect(segment_id), reason: inspect(reason)))
    end

    %{state | rotted_unsealed: unsealed}
  end

  # The stalled-follower pass (see the moduledoc). Nothing is waited on: the follower copies in the background.
  defp catch_up_followers(state, metadata, live, unknown_replicas) do
    silent = MapSet.new(unknown_replicas, fn {_segment_id, replica} -> replica end)

    ends =
      for {replica, segment_ids} <- StalledFollower.candidates(metadata, Enum.reject(live, &(&1 in silent))),
          {segment_id, copy_end} <- state.copy_ends.(replica, segment_ids),
          into: %{},
          do: {{segment_id, replica}, copy_end}

    {work, behind} = StalledFollower.plan(metadata, ends, state.followers_behind)

    for {follower, %{id: id, replica_set: [primary | _followers]} = segment} <- work do
      Logger.info(
        I18n.t(:stalled_follower_catching_up,
          segment_id: inspect(id),
          replica: inspect(follower),
          at: inspect(Map.fetch!(behind, {id, follower})),
          to: Map.fetch!(ends, {id, primary})
        )
      )

      state.catch_up.(follower, segment, primary)
    end

    %{state | followers_behind: behind}
  end

  # Asks each live replica which of the active segments it holds are already fenced, as `%{segment_id => %{replica =>
  # answer}}`. The impure half of the orphaned-fence decision, and the mirror of `probe_candidates/5` for failover:
  # batched per replica, and `state.fence` is deliberately not reachable from here. Asked before the failover
  # probe, so a fence this pass places is never mistaken for one it found.
  defp probe_fences(state, metadata, live) do
    for {replica, segments} <- OrphanedFence.candidates(metadata, live),
        {segment_id, answer} <- state.seal_state.(replica, segments),
        reduce: %{},
        do: (acc -> Map.update(acc, segment_id, %{replica => answer}, &Map.put(&1, replica, answer)))
  end

  # Loud on both halves: the seal that never landed is reported where it failed
  # (`Malachi.BrokerServer.fence_and_seal/2`), and this is the other end of that pair, so an operator
  # can tell a divergence that healed from a range that is still refusing writes.
  #
  # Counted from what LANDED, re-read from the control plane, not from what was planned. A seal applied
  # here can fail on the very timeout that created the divergence, and counting a planned seal as a
  # reconciled one would put `fence_reconciled` above `orphaned_fence` while the range was still
  # refusing every write, inverting the one signal this pair exists to give. The extra read costs a
  # round trip only on the passes that found something, which is the rare case.
  # A re-read that exits (only the node-wide coordinator's source can, see `run/1`) reports nothing: a seal
  # that did not land is found again by the next pass, and one that did is left uncounted, which undercounts
  # `fence_reconciled` rather than inverting it. A vnode's source answers an empty metadata instead, so there
  # every orphan of that pass is reported as unrecorded, landed or not.
  # A fence answered against the view this pass read at its start, which can be a minute old by then: the
  # probes before it wait out their timeouts while a node is down. A roll that fences and seals its segment in
  # between leaves the store fenced and the control plane sealed, and judged by the old view that is an orphan
  # that never was. So a pass that found a fence reads the control plane again and judges by that read,
  # which leaves only the moment between a roll's fence and its record (the window `Malachi.Cluster.OrphanedFence`
  # already accepts). A re-read that fails judges nothing: the next pass probes again.
  #
  # Answers the orphans to seal (`%{segment_id => answer}`), the segments failover must close although it would not
  # name them (`closed`, `%{segment_id => reason}`), and the metadata with those segments as just read.
  defp judge_fences(_state, metadata, fences, _view, clock) when fences == %{},
    do: {%{metadata: metadata, orphans: %{}, closed: %{}}, clock}

  defp judge_fences(state, metadata, fences, view, clock) do
    fresh =
      case PeriodicWorker.ask(state.metadata_source) do
        {:ok, fresh} -> fresh
        {:error, _reason} -> Metadata.new()
      end

    {live, failed, unknown_replicas} = view

    # A replica that already kept this pass waiting out its timeout is not asked again, whatever the segment: one that
    # hangs would otherwise cost a timeout per segment it leads or follows.
    silent = MapSet.new(unknown_replicas, fn {_segment_id, replica} -> replica end)

    {judged, _silent} =
      for {segment_id, fenced} <- fences,
          %{state: :active, replica_set: [_ | _]} = segment <- [Map.get(fresh.segments, segment_id)],
          reduce: {%{metadata: metadata, orphans: %{}, closed: %{}}, silent} do
        {acc, silent} ->
          {measured, silent} =
            if OrphanedFence.primary_alone?(segment, fenced),
              do: measure(state, segment, live, failed, silent),
              else: {%{}, silent}

          {lossless?, silent} =
            if OrphanedFence.needs_proof?(segment, fenced, measured),
              do: lossless?(state, fresh, segment, measured, silent),
              else: {false, silent}

          {put_verdict(acc, segment, OrphanedFence.judge(segment, fenced, measured, lossless?)), silent}
      end

    {judged, Map.put(clock, :reread_at, System.monotonic_time(:millisecond))}
  end

  defp put_verdict(acc, _segment, :wait), do: acc
  defp put_verdict(acc, segment, {:orphan, answer}), do: put_judged(acc, :orphans, segment, answer)
  defp put_verdict(acc, segment, {:failover, reason}), do: put_judged(acc, :closed, segment, reason)

  defp put_judged(acc, kind, segment, value) do
    acc
    |> put_in([kind, segment.id], value)
    |> Map.update!(:metadata, &%{&1 | segments: Map.put(&1.segments, segment.id, segment)})
  end

  # Where the live followers of a segment end, measured and not fenced, and the replicas found `silent` so far. A copy
  # that failed is not asked, nor is a silent replica, and one that does not answer is left out.
  defp measure(state, %{replica_set: [_primary | followers]} = segment, live, failed, silent) do
    for replica <- followers,
        replica in live,
        not MapSet.member?(failed, {segment.id, replica}),
        reduce: {%{}, silent} do
      {measured, silent} ->
        case replica not in silent && probe_status(state.probe, replica, segment.id, segment.start_offset) do
          {:ok, {end_offset, _sizes}} -> {Map.put(measured, replica, end_offset), silent}
          {:error, :unreachable} -> {measured, MapSet.put(silent, replica)}
          _not_asked_or_no_measurement -> {measured, silent}
        end
    end
  end

  # Whether the fenced primary itself proves that sealing at its end loses nothing acknowledged. A group committed past
  # that end contradicts the proof, so the positions come from the same read the segment does.
  defp lossless?(state, metadata, %{replica_set: [primary | _followers]} = segment, measured, silent) do
    case primary not in silent && state.seal_evidence.(primary, segment) do
      {:ok, %{fenced: true} = copy} -> {proves?(metadata, segment, copy, measured), silent}
      {:error, :unreachable} -> {false, MapSet.put(silent, primary)}
      _not_asked_or_no_evidence -> {false, silent}
    end
  end

  defp proves?(metadata, segment, copy, measured) do
    case Metadata.get_range(metadata, segment.range_id) do
      nil ->
        false

      range ->
        positions = metadata |> BlockedRange.positions([range]) |> Map.get(range.id, [])
        BlockedRange.lossless?(segment, copy, measured, positions)
    end
  end

  # Answers the ids of the segments the control plane now shows sealed.
  defp report_orphans([], _state, _clock), do: MapSet.new()

  defp report_orphans(orphans, state, clock) do
    timing = [
      reread_ms: clock.reread_at - clock.probed_at,
      probe_ms: clock.probed_at - clock.probe_started,
      pass_ms: System.monotonic_time(:millisecond) - clock.started
    ]

    case PeriodicWorker.ask(state.metadata_source) do
      {:ok, metadata} -> report_orphans_landed(orphans, metadata, state.label, timing)
      {:error, _reason} -> MapSet.new()
    end
  end

  # The label says which healer saw the orphan, and so which view it judged by: the node-wide healer reads this
  # node's broker cache, a vnode's healer reads the vnode's control plane linearizably.
  defp report_orphans_landed(orphans, metadata, label, timing) do
    {landed, pending} = Enum.split_with(orphans, &sealed_now?(metadata, &1))

    if landed != [] do
      Telemetry.fence_reconciled(length(landed))

      Logger.warning(
        I18n.t(
          :heal_orphaned_fence_reconciled,
          [label: label, count: length(landed), segments: inspect(Enum.map(landed, &elem(&1, 1)))] ++ timing
        )
      )
    end

    # Retried next pass (level-triggered), but silence here is what let the original divergence go
    # unnoticed, so a seal this pass could not land says so.
    if pending != [] do
      Logger.error(
        I18n.t(
          :heal_orphaned_fence_unrecorded,
          [count: length(pending), segments: inspect(Enum.map(pending, &elem(&1, 1)))] ++ timing
        )
      )
    end

    MapSet.new(landed, &Metadata.sealed_segment_id/1)
  end

  # Brings the copies of sealed segments that do not match their recorded length back to it. Level
  # triggered: a copy this pass could not settle is reported by the integrity probe again and retried next
  # tick. A copy the batch leaves out waits for a later pass, and the batch takes turns through the cursor,
  # so a copy that never settles (the report below counts it as not settled) cannot keep the only slot.
  #
  # The batch takes turns: the cursor is the last copy this pass attempted, so the next pass starts just past
  # it. A replica that does not answer stops the pass, as it does for the commands, and the copies after it
  # wait for the next tick, so one silent replica costs one timeout per pass rather than one per copy.
  defp settle_sealed_copies(state, metadata, unsettled) do
    planned = SealedOverrun.plan(metadata, unsettled, state.settle_batch_size, state.settle_after)

    # A pass stops starting copies once its budget is spent, so a batch of slow trims cannot hold the tick, and the
    # heal_now call that runs it, for minutes. A copy already started finishes; the rest wait for the next tick.
    deadline = System.monotonic_time(:millisecond) + state.settle_budget

    results =
      Enum.reduce_while(planned, [], fn {replica, segment_id, base_offset, end_offset}, acc ->
        if System.monotonic_time(:millisecond) >= deadline do
          {:halt, acc}
        else
          recorded = {Metadata.get_segment(metadata, segment_id).byte_size, end_offset}
          outcome = state.settle_copy.(replica, segment_id, base_offset, end_offset)
          acc = [{segment_id, replica, recorded, outcome} | acc]
          if outcome == :unreachable, do: {:halt, acc}, else: {:cont, acc}
        end
      end)

    below = report_settled(Enum.reverse(results))

    # The confirmations have a budget of their own, so a pass whose trims spend theirs still records what it settled.
    # A copy left for a later pass stays selected until its marker lands.
    confirm_deadline = System.monotonic_time(:millisecond) + state.settle_budget

    _ =
      Enum.reduce_while(below, :ok, fn {segment_id, replica}, :ok ->
        cond do
          System.monotonic_time(:millisecond) >= confirm_deadline ->
            {:halt, :ok}

          # A replica that does not answer stops the confirmations, as it stops the settle: the rest are retried
          # next pass.
          confirm_settled(state, segment_id, replica) == :unreachable ->
            {:halt, :ok}

          true ->
            {:cont, :ok}
        end
      end)

    case results do
      [{segment_id, replica, _recorded, _outcome} | _] -> %{state | settle_after: {segment_id, replica}}
      [] -> state
    end
  end

  # A copy that holds exactly the records its seal names and measures above the recorded size is settled once:
  # the marker says so, and the probe stops selecting it. A failed write leaves it selected, which is the retry. A
  # marker whose sync failed and could not be removed stays, and the probe then skips the copy, which holds its records.
  defp confirm_settled(state, segment_id, replica) do
    case state.confirm_settled.(replica, segment_id) do
      :ok ->
        :ok

      {:error, reason} ->
        Logger.warning(
          I18n.t(:heal_sealed_copy_confirm_failed,
            segment_id: inspect(segment_id),
            replica: inspect(replica),
            reason: inspect(reason)
          )
        )

        if reason == :unreachable, do: :unreachable, else: :error
    end
  end

  # Counted and logged apart, because the outcomes are not the same event wearing different numbers. A copy
  # that only gained a marker is routine and happens in the thousands on the first pass; a copy that gave up
  # records was holding data its segment's seal excludes, which is the defect this pass exists for. A copy
  # that holds exactly the records its seal names, and still measures above the recorded `byte_size`, is a
  # third case: the recorded size may be the low one, which the code cannot tell from the copy (issue #248).
  # It is reported as that, not counted as a fence, or the fence count climbs on every pass for a copy
  # nothing can improve.
  defp report_settled([]), do: []

  defp report_settled(results) do
    outcomes = Enum.map(results, &classify/1)
    below = for {:recorded_below, segment_id, replica} <- outcomes, do: {segment_id, replica}
    fenced = Enum.count(outcomes, &match?({:fenced, _segment_id, _replica}, &1))
    unsettled = for {:failed, segment_id, replica} <- outcomes, do: {segment_id, replica}

    if fenced > 0, do: Telemetry.sealed_copies_settled(:fenced, fenced, 0)

    if below != [] do
      Telemetry.sealed_copies_settled(:recorded_size_below, length(below), 0)
      Logger.warning(I18n.t(:heal_sealed_copy_recorded_below, count: length(below), copies: inspect(below)))
    end

    # Retried next pass, but a copy that keeps refusing to settle stays divergent from what the control
    # plane promises, and a pass that said nothing about it is how this defect went unseen for so long.
    if unsettled != [] do
      Telemetry.sealed_copies_settled(:failed, length(unsettled), 0)
      Logger.warning(I18n.t(:heal_sealed_copy_not_settled, count: length(unsettled), copies: inspect(unsettled)))
    end

    below
  end

  defp classify({segment_id, replica, _recorded, {:ok, dropped, _bytes, _held_end}}) when dropped > 0,
    do: {:trimmed, segment_id, replica, dropped}

  # A copy holding fewer records than its seal names is not length-correct, whatever its bytes say: there was
  # nothing to trim, and this pass cannot repair it, so it is reported as not settled.
  defp classify({segment_id, replica, {_recorded_bytes, end_offset}, {:ok, 0, _bytes, held_end}})
       when held_end < end_offset,
       do: {:failed, segment_id, replica}

  defp classify({segment_id, replica, {recorded_bytes, _end_offset}, {:ok, 0, bytes, _held_end}})
       when bytes > recorded_bytes,
       do: {:recorded_below, segment_id, replica}

  defp classify({segment_id, replica, _recorded, {:ok, 0, _bytes, _held_end}}), do: {:fenced, segment_id, replica}

  defp classify({segment_id, replica, _recorded, outcome}) when outcome in [:error, :unreachable],
    do: {:failed, segment_id, replica}

  defp sealed_now?(metadata, command) do
    match?(%{state: :sealed}, Map.get(metadata.segments, Metadata.sealed_segment_id(command)))
  end

  # The failed copies a heal command left out of its segment's new replica set: `SelfHealing` never places
  # a segment on a broker whose copy of it failed, so every one of them was replaced.
  defp replaced_copies(heal_commands, failed) do
    for {:set_segment_replicas, segment_id, new_set} <- heal_commands,
        {^segment_id, replica} <- failed,
        replica not in new_set,
        do: {segment_id, replica}
  end

  defp discard_replaced_copies(_state, []), do: :ok

  # Re-read like `report_orphans/2`, and for a sharper reason: a copy deleted while the control plane still
  # lists it answers reads with nothing, where the latched copy answered with an error. A re-read that exits
  # discards nothing, and neither does a vnode's empty answer (`left_the_set?/3` finds no segment). Such a
  # copy is not found again: once its heal command landed the replica is out of the segment's set, and no
  # later pass probes it, so it stays latched on its broker until retention deletes the segment.
  defp discard_replaced_copies(state, replaced) do
    case PeriodicWorker.ask(state.metadata_source) do
      {:ok, metadata} -> discard_replaced_copies(state, replaced, metadata)
      {:error, _reason} -> :ok
    end
  end

  defp discard_replaced_copies(state, replaced, metadata) do
    discarded = Enum.filter(replaced, fn {segment_id, replica} -> left_the_set?(metadata, segment_id, replica) end)

    Enum.each(discarded, fn {segment_id, replica} -> state.discard_copy.(replica, segment_id) end)

    if discarded != [] do
      Logger.warning(I18n.t(:heal_failed_copy_replaced, count: length(discarded), copies: inspect(discarded)))
    end
  end

  defp left_the_set?(metadata, segment_id, replica) do
    case Map.get(metadata.segments, segment_id) do
      %{replica_set: replica_set} -> replica not in replica_set
      nil -> false
    end
  end

  # The segments the next pass takes last: those whose heal failed on this one, and those that failed before and
  # this one never reached (its cap or its budget ran out first), so a segment that keeps failing is not back at
  # the head of the order every other pass. One that no longer needs a heal, neither under-replicated nor holding
  # a failed copy, is forgotten. The under-replicated ones are counted again only while something is deferred, so
  # a pass with nothing deferred pays nothing.
  defp deferred(previous, healed, {metadata, live, replication_factor, failed_copies}) do
    failed = MapSet.new(healed.failed, &elem(&1, 0))

    if MapSet.size(previous) == 0 do
      failed
    else
      healed_ids = MapSet.new(healed.applied, fn {:set_segment_replicas, id, _set} -> id end)

      still =
        metadata
        |> Placement.under_replicated(live, replication_factor)
        |> MapSet.new()
        |> MapSet.union(MapSet.new(failed_copies, &elem(&1, 0)))

      previous
      |> MapSet.difference(healed_ids)
      |> MapSet.intersection(still)
      |> MapSet.union(failed)
    end
  end

  # Asks every live replica which of its segments have a copy that failed there, as the
  # `{segment_id, replica}` pairs `Failover` and `SelfHealing` take. Read-only and batched per replica, like
  # `probe_fences/3`.
  # Returns `{failed, unknown}`: the latched copies that were seen, and the `{segment_id, replica}` pairs whose latch
  # state could not be read this tick. Those segments are left out of the integrity pass, and those replicas are
  # never backfill sources.
  defp probe_failures(state, metadata, live) do
    metadata
    |> Failover.failure_probes(live)
    |> Enum.reduce({MapSet.new(), MapSet.new()}, fn {replica, segment_ids}, {failed, unknown} ->
      case state.failed_state.(replica, segment_ids) do
        :unknown -> {failed, MapSet.union(unknown, MapSet.new(segment_ids, &{&1, replica}))}
        seen -> {Enum.reduce(seen, failed, &MapSet.put(&2, {&1, replica})), unknown}
      end
    end)
  end

  # Asks every live replica of every failover candidate what it holds. The impure half of the
  # failover decision: `Failover` stays a pure function of these answers. A failed copy is not asked,
  # since `Failover.candidates/3` already leaves it out.
  #
  # Membership is a view, and a broker it calls gone may only be suspected: one missed ack is enough for
  # SWIM, well before it confirms a failure. Fencing on that view would seal a segment that can still take
  # writes. So the replicas the view leaves out are asked too, read-only, and one that answers counts as
  # live: a segment that is no candidate once they are counted is left alone this pass, unfenced, unless an
  # earlier pass already fenced one of its followers (`fenced_followers/3`).
  #
  # Liveness is a broker's, not a segment's, so each broker the view leaves out is asked once per pass,
  # about one of its candidate segments: a dead broker costs one probe timeout per pass, not one per
  # segment it held.
  #
  # A segment kept is probed over every replica that answers, the view's and the ones it left out alike,
  # except a copy latched as failed.
  #
  # `closed` names the segments a copy of which was found fenced (`judge_fences/5`): probed and sealed like the
  # candidates, whatever the view says of their replicas.
  #
  # A segment among `orphans` is sealed by this pass on its fenced primary's word, so it is not said to be blocked.
  defp probe_candidates(state, %{metadata: metadata, closed: closed, orphans: orphans}, live, failed) do
    live_set = MapSet.new(live)
    floor = state.replica_floor

    named = metadata |> Failover.candidates(live, failed, floor) |> Enum.map(&elem(&1, 0))
    candidates = named |> Enum.concat(Map.keys(closed)) |> Enum.uniq() |> Enum.map(&Map.fetch!(metadata.segments, &1))

    reachable = MapSet.union(live_set, answering_absent(state, candidates, live_set))

    {still, rescued} =
      Enum.split_with(candidates, &(is_map_key(closed, &1.id) or Failover.candidate?(&1, reachable, failed, floor)))

    fenced = fenced_followers(state, rescued, reachable)

    {probes, statuses} =
      (still ++ Enum.filter(rescued, &MapSet.member?(fenced, &1.id)))
      |> Enum.map(fn segment ->
        statuses = for r <- segment.replica_set, do: {r, replica_status(state, r, segment, reachable, failed)}
        answers = for {r, {:ok, stats}} <- statuses, into: %{}, do: {r, stats}

        if not is_map_key(orphans, segment.id), do: warn_if_blocked(segment.id, answers, segment.replica_set)

        # A segment that is no candidate now is probed only for a copy an earlier pass, or an operator's seal, fenced.
        reason =
          Failover.candidate_reason(segment, reachable, failed, floor) ||
            Map.get(closed, segment.id, :fenced_follower)

        {{segment.id, fence_answered(state, segment, answers)}, {segment, statuses, map_size(answers), reason}}
      end)
      |> Enum.unzip()

    {Map.new(probes), statuses}
  end

  # What one replica of a candidate told this pass: its measurement, why it gave none, or why it was not asked.
  # A copy latched as failed and a broker that is neither in the view nor answered `answering_absent/3` are not
  # asked; the second is what leaves a survivor out of a seal when the view has lost it too.
  defp replica_status(state, replica, segment, reachable, failed) do
    cond do
      MapSet.member?(failed, {segment.id, replica}) -> :failed_copy
      not MapSet.member?(reachable, replica) -> :not_live
      true -> probe_status(state.probe, replica, segment.id, segment.start_offset)
    end
  end

  # The brokers the view leaves out of some candidate's replica set that answer a read-only probe, each
  # asked once, about the first candidate segment it holds. An answer that is an error counts as no answer:
  # a broker whose copy of that one segment failed in storage is taken as gone for the pass, which costs its
  # other segments a seal they did not need, never a write they acknowledged.
  defp answering_absent(state, candidates, live_set) do
    candidates
    |> Enum.flat_map(fn segment ->
      for replica <- segment.replica_set, not MapSet.member?(live_set, replica), do: {replica, segment}
    end)
    |> Enum.uniq_by(&elem(&1, 0))
    |> Enum.filter(fn {replica, segment} -> probe(state, replica, segment.id, segment.start_offset) != nil end)
    |> MapSet.new(&elem(&1, 0))
  end

  # The `rescued` segments (no candidate once the brokers that answered are counted) that an earlier pass
  # already fenced a follower of. Only a failover fences an active segment's follower, so that pass
  # committed to a seal that did not land; a primary that answers now does not undo it (a fenced follower
  # refuses its appends, so it cannot close a quorum), so the segment is kept and the seal retried, rather
  # than left with its followers closed and nothing to finish it (#269). Followers only: a fenced primary is
  # a roll, a split or an orphaned failover, which `Malachi.Cluster.OrphanedFence` finishes and reports.
  # Asked like `probe_fences/3`, batched per replica.
  defp fenced_followers(_state, [], _reachable), do: MapSet.new()

  defp fenced_followers(state, rescued, reachable) do
    rescued
    |> Enum.flat_map(fn segment ->
      for follower <- Enum.drop(segment.replica_set, 1),
          MapSet.member?(reachable, follower),
          do: {follower, {segment.id, segment.start_offset}}
    end)
    |> Enum.group_by(&elem(&1, 0), &elem(&1, 1))
    |> Enum.reduce(MapSet.new(), fn {follower, segments}, acc ->
      state.seal_state.(follower, segments) |> Map.keys() |> MapSet.new() |> MapSet.union(acc)
    end)
  end

  # Measure first, fence second, and only once the measurement has reached the seal quorum
  # (`Failover.seal_quorum/1`).
  #
  # The fence is what makes a seal point final, so it has to happen before the point is recorded. But it
  # has no inverse: nothing in the system unseals a replica's store. Fencing every replica that answers,
  # before knowing whether enough did, therefore closes replicas of a segment this pass may then decline
  # to seal, and those replicas keep refusing writes after their primary comes back, shrinking every later
  # write quorum for nothing.
  #
  # Below the seal quorum the pass leaves the replicas untouched and the range simply stays blocked until
  # enough return, which is the CP choice `Malachi.Cluster.Failover` already documents. At or above it, the
  # fence answers are what `Failover.plan/7` seals on, and it applies the same rule again to them, so a
  # fence that fails on enough replicas still declines rather than sealing on too few.
  defp fence_answered(state, segment, answers) do
    if Failover.seal_quorum?(map_size(answers), segment.replica_set) do
      for {replica, _measured} <- answers,
          fenced = fence(state, replica, segment),
          into: %{},
          do: {replica, fenced}
    else
      answers
    end
  end

  # One fence, said either way. A fence whose call did not answer in time may still land on the replica
  # afterwards, closing it to writes under a segment this pass does not seal: that is an orphaned fence
  # (`Malachi.Cluster.OrphanedFence`), and this line is what ties it to the pass.
  defp fence(state, replica, segment) do
    case probe_status(state.fence, replica, segment.id, segment.start_offset) do
      {:ok, {end_offset, _sizes} = stats} ->
        Logger.info(
          I18n.t(:heal_fenced, segment_id: inspect(segment.id), replica: inspect(replica), end_offset: end_offset)
        )

        stats

      {:error, reason} ->
        Logger.warning(
          I18n.t(:heal_fence_failed,
            segment_id: inspect(segment.id),
            replica: inspect(replica),
            reason: inspect(reason)
          )
        )

        nil
    end
  end

  # `nil` (rather than an error tuple) so the comprehension above filters a silent replica out: a
  # replica that cannot answer tells us nothing about what it holds, and counting it would be the same
  # mistake as sealing on a guess.
  defp probe(state, replica, segment_id, base_offset), do: probe_with(state.probe, replica, segment_id, base_offset)

  defp probe_with(fun, replica, segment_id, base_offset) do
    case probe_status(fun, replica, segment_id, base_offset) do
      {:ok, stats} -> stats
      {:error, _reason} -> nil
    end
  end

  # The answer with the reason kept, for the log: the decision above only ever sees the measurement or `nil`.
  defp probe_status(fun, replica, segment_id, base_offset) do
    case fun.(replica, segment_id, base_offset) do
      {end_offset, sizes} = stats when is_integer(end_offset) ->
        if Metadata.sizes?(sizes), do: {:ok, stats}, else: {:error, {:unexpected_answer, stats}}

      {:error, reason} ->
        {:error, reason}

      other ->
        {:error, other}
    end
  end

  defp warn_if_blocked(segment_id, answers, replica_set) do
    unless Failover.seal_quorum?(map_size(answers), replica_set) do
      Logger.warning(
        I18n.t(:heal_seal_no_quorum,
          segment_id: inspect(segment_id),
          answered: map_size(answers),
          replicas: length(replica_set),
          needed: Failover.seal_quorum(replica_set)
        )
      )
    end
  end

  # Read-only: this is the measurement that decides whether the seal quorum is even present, and whether a
  # broker the membership view calls gone still answers. It flushes
  # before answering (see `ReplicationServer.durable_stats/4`), so what it reports is what a read can
  # serve, but it leaves the replica writable. `fence` below is the half with consequences.
  defp default_probe(timeout), do: answer_fun(&ReplicationServer.durable_stats/4, timeout)

  # The fence, applied only to segments the pass has already decided to seal (see `fence_answered/3`).
  # After it returns, that replica refuses every append to the segment, so the end it reports cannot
  # move afterwards: the seal point becomes a consequence of closing the segment rather than a number
  # racing it, which is what the `Malachi.Cluster.Failover` moduledoc claims.
  defp default_fence(timeout), do: answer_fun(&ReplicationServer.seal/4, timeout)

  # Seals nothing, though a copy whose log fails to open is latched as failed on the way, except for a failure that
  # may clear by the next request, which is refused and reopened on the next request (see `ReplicationServer`'s
  # moduledoc). Asked @fence_chunk segments at a time: a replication server serves nothing else while it answers, and a
  # copy it has not opened since it started costs a stat, so one call over every segment would hold back each produce
  # queued there for all of them. A chunk that gets no answer ends the asking, so a replica that hangs costs one
  # timeout. What it said before that stands, and the rest is what a segment nothing could be learned about
  # deserves: no answer means no seal.
  defp default_seal_state(timeout) do
    &in_chunks(fn replica, chunk -> ReplicationServer.fenced_segments(replica, chunk, timeout) end, &1, &2)
  end

  defp default_copy_ends(timeout),
    do: &in_chunks(fn replica, chunk -> ReplicationServer.copy_ends(replica, chunk, timeout) end, &1, &2)

  defp default_catch_up(follower, segment, source),
    do: ReplicationServer.catch_up(follower, segment.id, segment.start_offset, source, Metadata.segment_format(segment))

  defp in_chunks(ask, replica, segments) do
    segments
    |> Enum.chunk_every(@fence_chunk)
    |> Enum.reduce_while(%{}, fn chunk, answers ->
      case ask.(replica, chunk) do
        {:ok, more} -> {:cont, Map.merge(answers, more)}
        {:error, _reason} -> {:halt, answers}
      end
    end)
  end

  defp default_seal_evidence(timeout) do
    fn replica, %{id: id, start_offset: start_offset} ->
      case ReplicationServer.seal_evidence(replica, [{id, start_offset}], timeout) do
        {:ok, %{^id => {:ok, copy}}, _unmeasured} -> {:ok, copy}
        {:error, :unreachable} -> {:error, :unreachable}
        _no_evidence -> :unknown
      end
    end
  end

  # An error leaves the copies' reasons unknown, which the rotted-tail pass reads as nothing to act on this tick.
  defp default_damaged_reasons(timeout) do
    fn replica, segment_ids ->
      case ReplicationServer.failed_segment_reasons(replica, segment_ids, timeout) do
        {:ok, reasons} -> reasons
        {:error, _reason} -> %{}
      end
    end
  end

  defp default_measure_damaged(timeout),
    do: fn replica, segment_id -> ReplicationServer.measure_damaged(replica, segment_id, timeout) end

  defp default_release_damaged(timeout) do
    fn replica, segment_id, lost, end_offset ->
      ReplicationServer.release_damaged(replica, segment_id, lost, end_offset, timeout)
    end
  end

  # The confirmation writes and syncs a marker, so it takes its own timeout (`:confirm_timeout`), not the probe's.
  @doc false
  def default_confirm_settled(timeout) do
    fn replica, segment_id -> ReplicationServer.confirm_settled(replica, segment_id, timeout) end
  end

  defp default_settled_confirmed(timeout) do
    fn replica, segment_id -> ReplicationServer.settled_confirmed?(replica, segment_id, timeout) end
  end

  # Unlike `default_seal_state/1`, an error here does not mean "no failed copy": the latch state is UNKNOWN,
  # not empty, so it is not stalled or crashed on either.
  # On an error the latch state is UNKNOWN, not empty: a latched copy that cannot be seen would be probed and
  # could be used as a source. The segment is then left out of the integrity pass for this tick.
  defp default_failed_state(timeout) do
    fn replica, segment_ids ->
      case ReplicationServer.failed_segments(replica, segment_ids, timeout) do
        {:ok, failed} -> failed
        {:error, _reason} -> :unknown
      end
    end
  end

  # The default that trims a copy. It answers the dropped count, the bytes measured after the trim, and the
  # offset the copy holds: what the pass has to tell apart is a copy that merely gained a marker from one
  # that gave up records, and a copy short of its seal holds an offset below the sealed end.
  defp default_settle_copy(timeout) do
    fn replica, segment_id, base_offset, end_offset ->
      case ReplicationServer.seal_at(replica, segment_id, base_offset, end_offset, timeout) do
        # The settle check compares against the recorded `byte_size`, which is logical.
        {:ok, held_end, sizes, dropped} -> {:ok, dropped, Metadata.logical_bytes(sizes), held_end}
        {:error, :unreachable} -> :unreachable
        {:error, _reason} -> :error
      end
    end
  end

  # Both calls answer `{:ok, end_offset, byte_size}` or an error, and both catch an unreachable replica
  # themselves, so a silent one costs the pass a timeout rather than a crash.
  defp answer_fun(call, timeout) do
    fn replica, segment_id, base_offset ->
      case call.(replica, segment_id, base_offset, timeout) do
        {:ok, end_offset, byte_size} -> {end_offset, byte_size}
        {:error, reason} -> {:error, reason}
      end
    end
  end
end
