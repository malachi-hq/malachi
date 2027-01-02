defmodule Malachi.Cluster.SelfHealing do
  @moduledoc """
  Closes the self-healing loop for **sealed** segments: the decision comes from
  `Malachi.Cluster.Placement` and the execution from `Malachi.Cluster.Catchup`.

  Given the current `Malachi.Metadata`, the set of **live** brokers, and the replication factor,
  `heal_sealed/4` finds the sealed segments that are under-replicated (a replica left), refills the
  vacated slots around the replicas still there with `Placement.replenish/5`, under the topic's own
  placement policy (see "Placement" below), and **backfills** each newly added replica with the
  segment's records (copied from a surviving replica via `Catchup.run/6`). It returns the
  `:set_segment_replicas` commands whose backfill succeeded, for the caller to apply through the
  control plane (`Malachi.Metadata` / the replicated DS-RSM), plus any segments it could not heal.

  Only **sealed** segments are handled here: their offset range `[start_offset, start_offset +
  length)` is fixed, so a backfill is a well-defined copy. The active segment grows as it is
  written, so a follower that falls behind on it rejoins via the write-path catch-up, or via
  `Malachi.Cluster.StalledFollower` when nothing is written, rather than a one-shot backfill.

  Brokers are `Malachi.Cluster.ReplicationServer` references. The live-broker set is supplied by
  the caller (membership is a separate concern); a segment whose every replica is dead cannot be
  backfilled and is reported as failed rather than silently dropped.

  Besides the metadata-level pass, `heal_sealed/4` also runs a **physical integrity pass** over
  sealed segments whose replica set looks healthy: a live node can lose a sealed copy without the
  metadata noticing (a deleted or truncated file, a swapped disk), leaving the cluster silently
  below its replication factor while every replica is "alive". The pass probes each live replica's
  stored bytes (`Malachi.Cluster.ReplicationServer.stored_bytes_of/4`, a read-only measurement that never
  opens the log, so steady state costs no descriptors). It asks each replica about every segment it is
  probed for in one call per `:probe_chunk` segments, not one call per segment, so a pass costs each replica
  the number of its segments divided by the chunk, rounded up, where it cost the number of its segments, and a
  replica that does not answer costs it one timeout. A call measures until the replica's budget for it is spent and
  hands the rest back, which is asked again at once, so a call never holds a replica's data plane for more than
  that budget plus one measurement. The segments are asked in a different random order on
  every pass, so one copy too slow to measure within that timeout does not hide the same segments from every
  pass. A replica too old to know that call answers
  `{:error, :unknown_call}` and is asked one segment at a time (`ReplicationServer.stored_bytes/3`), as
  before. Only a replica whose bytes fall short of
  the sealed `byte_size` is then opened for its exact durable end
  (`Malachi.Cluster.ReplicationServer.durable_end/4`) and re-backfilled from an intact replica via
  `Malachi.Cluster.Catchup`, resuming at the truncation point rather than recopying the segment.
  In-place corruption that keeps the byte size is out of this probe's reach by construction, since it
  compares sizes: that is what `Malachi.Cluster.Scrubber` verifies checksums for.

  The same probe answers the opposite question at no extra cost. A copy whose bytes RUN PAST the sealed
  `byte_size` is reported as `:unsettled`, for `Malachi.Cluster.SealedOverrun` to bring back down to
  the recorded length and fence there. Until that has happened a copy can be past the recorded length
  for two very different reasons, one benign (a follower that never sealed its store still carries its
  preallocated tail) and one not (it holds a record the seal excludes), and the byte count alone cannot
  tell them apart. It does not have to: both end at the same place, and a copy that has been settled is
  byte-exact and is no longer selected. The exception is a copy that still measures above the recorded size
  after it is settled, such as one that holds exactly its seal's records: it is returned again in the unsettled
  list until it is confirmed, on every pass in which its segment is fully live, not under-replicated and the
  copy is not latched, and whose segment's latch state was readable this tick, unless its own probe times out on
  that tick. A sealed size is immutable, so the copy is confirmed once and not selected again. Nothing is
  repaired from this list. Settling such a copy costs a directory fsync per pass that selects it until it is
  confirmed, round-robin and bounded by the settle batch. On a copy whose log is not yet sealed, its first
  settle also costs the seal marker write, and, when the log has an active segment, a data sync and a roll.

  ## Placement

  A healed set is spread over the attribute its topic's placement uses: the topic's storage policy
  `spread_by` when the policy sets that key (an explicit `nil` opts the topic out), otherwise the
  cluster-wide `:spread_by` (`Malachi.Cluster.Policy.spread_key/2`, the rule `Malachi.Broker` applies to a
  new segment). The policy NAME comes from the metadata this pass already holds; each distinct name is
  resolved once per pass, and a name that does not resolve (undefined, or a store that does not answer)
  falls back to the cluster-wide attribute. Once the store fails to answer, the pass stops asking it.

  Healing never refuses a set for failure-domain diversity: a lost replica costs durability, and a
  replica on the "wrong" rack still holds the data. The replacement goes to the domain the surviving
  replicas cover least, which is all a placement can prefer, and a healed set that still spans fewer than
  `:min_domains` domains is reported in `below_min_domains`. The surviving replicas never move, so a set
  placed under another attribute (its topic's policy changed since) keeps them where they are and only the
  replacement follows the current rule.

  The broker attributes are read at most once per pass, and only when some segment to heal spreads. When
  they cannot be read, the segments that spread wait for a later pass (`{:spread_attributes_unavailable,
  reason}` in `failed`) rather than take a replica placed without their rule, which nothing would move
  afterwards; the others are healed.

  A policy store that cannot be read is treated the other way on purpose. Without it the pass cannot tell
  which topics spread at all, so holding back would hold back every segment of every topic bound to a
  policy, on the one occasion (a lost replica) where waiting costs durability. It fails open instead, as
  `Malachi.Broker` does when it places a new segment (`Malachi.Cluster.PolicyStore`): the replacement
  follows the cluster-wide attribute and stays where it lands.

  ## A copy that failed in storage

  A sealed copy its replication server has latched as failed (see "Storage failures" in
  `Malachi.Cluster.ReplicationServer`, and the `:failed` option) is a lost replica on a live broker: it
  refuses every request, so it is neither a backfill source nor a placement target for that segment, and
  the segment is healed as if that broker had left it. The healed set leaves the copy out, and the caller
  deletes it once the new set is recorded (`Malachi.Cluster.HealCoordinator`).

  A failed copy is REPLACED, never merely dropped while the set needs it. With no spare broker to take its
  place it stays in the set, moved behind the healthy replicas so reads avoid it, and the segment is reported
  as failed with `{:no_spare_broker, copies}` on every pass. Dropping it would give up the one chance it has
  left: the latch lives in memory, and after a restart a copy whose sealed bytes were intact serves again.
  The one exception is a set whose healthy replicas already reach the replication factor on their own (the
  factor was lowered since the set was placed): the failed copy is then left out of the healed set, which
  loses no replica the factor asks for, and the caller deletes it as it does a replaced one.
  """

  require Logger

  alias Malachi.Cluster.Catchup
  alias Malachi.Cluster.PeriodicWorker
  alias Malachi.Cluster.Placement
  alias Malachi.Cluster.Policy
  alias Malachi.Cluster.PolicyStore
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.I18n
  alias Malachi.Log.Holes
  alias Malachi.Metadata

  # Bounds each integrity probe call, so one hung replica cannot stall the healing pass for the
  # default five seconds per segment it holds.
  @probe_timeout 2_000

  # The most segments one `ReplicationServer.stored_bytes_of/4` call asks about. Each one is measured inside the
  # replica's replication server, which serves nothing else meanwhile. Chosen as the largest chunk whose call stays
  # within 100 ms at the 99th percentile with 10,000 sealed segments on Linux (benchmark/integrity_probe_ab.exs,
  # #241): 128 measured 38 ms (51 ms at most) and 237 calls per pass, where the per-segment probe made 30,000. That
  # is the steady state, where every copy's logical size is cached. A copy whose size is not cached yet (a batch
  # copy just backfilled) is measured by a scan, 100 to 300 ms per 64 MiB on Linux, and the server's own budget per
  # call (`stored_bytes_of/4`, 100 ms) is what bounds those: it hands the rest of the chunk back and is asked again.
  # Measured with 32 such copies, one call without the budget held the server for 4.0 s; with it, 205 ms at most.
  @probe_chunk 128

  @type result :: %{
          applied: [Metadata.command()],
          below_min_domains: [Metadata.segment_id()],
          failed: [{Metadata.segment_id(), term()}],
          repaired: [{Metadata.segment_id(), Metadata.broker()}],
          unsettled: [{Metadata.segment_id(), Metadata.broker()}]
        }

  @doc """
  Backfills and heals every under-replicated **sealed** segment. Returns `%{applied: commands,
  failed: [{segment_id, reason}]}`, `applied` are `:set_segment_replicas` commands to apply
  through the control plane; `below_min_domains` are the segments of `applied` whose healthy replicas span
  fewer than `:min_domains` failure domains; `failed` segments could not be backfilled (e.g. `:no_live_source`,
  `{:unread_latch_source, replicas}` when the only live source's latch was not read, or
  `{:unreachable_sources, replicas}` when the replicas that are not latched did not answer the probe, `:no_intact_copy`
  when every probed replica answered; latched replicas are not probed and are not counted).

  ## Options
    * `:batch_size` - forwarded to `Malachi.Cluster.Catchup.run/6`.
    * `:spread_by` - the cluster-wide attribute key a set spreads over when its topic's policy does not
      say (default `nil`: no spread). See "Placement" above.
    * `:broker_attributes` - `(-> %{broker => attributes})`, the brokers' attributes, read at most once
      per pass (default: none).
    * `:policy_fun` - `(policy_name -> {:ok, policy | nil} | {:error, reason})` (default
      `Malachi.Cluster.PolicyStore.fetch/1`).
    * `:min_domains` - the failure domains a healed set should span; a set below it is still applied and
      is reported in `below_min_domains` (default `nil`: no target).
    * `:failed` - a `MapSet` of `{segment_id, replica}` whose copy failed in storage there (default
      empty). See "A copy that failed in storage" above.
    * `:unknown_replicas` - a `MapSet` of `{segment_id, replica}` pairs whose latch state could not be read. Those
      replicas are never backfill sources, and their segment is left out of the integrity pass for this tick.
    * `:settled_confirmed` - `((replica, segment_id) -> boolean)`, whether a copy's settled marker is on disk. A copy
      with its marker is not selected again.
    * `:stored_bytes_of` - `((replica, [segment_id]) -> answer)`, the integrity probe's batched question
      (default `Malachi.Cluster.ReplicationServer.stored_bytes_of/4` with a 2 second timeout).
    * `:probe_chunk` - the most segments one probe call asks about (default 128).
    * `:max_segments_per_pass` - the most under-replicated segments one pass backfills (default `:infinity`).
      Segments with a failed copy are not counted against it. See "Pacing" below.
    * `:pass_budget_ms` - past this many milliseconds from the pass's start no new backfill starts, and past half
      of them no integrity probe call or repair starts (default `:infinity`). See "Pacing" below.
    * `:deferred` - a `MapSet` of the segment ids whose heal failed on the previous pass, taken after the others
      (default empty).
    * `:now_ms` - `(-> integer)`, the monotonic clock the budget is read from (default
      `System.monotonic_time(:millisecond)`).

  ## Pacing

  A cluster that grows from one broker, or that loses one, can have thousands of sealed segments to copy at once.
  One pass backfills them one after the other, and the failover plan that runs after the heal in the same pass
  waits for it. So the segments are taken in order of risk, the fewest live copies first (ties by id), the ones
  whose heal failed on the previous pass after every other, at most `:max_segments_per_pass` of them, and none
  starts once `:pass_budget_ms` is spent. The integrity probe and repairs of the segments whose replica set is whole
  run first, within half of that budget, so a long backfill never holds them back from one pass to the next, and
  a probe over many segments never spends what the backfills need: the copies it did not reach this pass are
  unknown, never short, and probed on a later one. What is left
  is taken by the next pass, in the same order, so nothing is dropped: the factor is restored over several
  passes instead of one long one. Segments with a failed copy come first and are not counted against the cap,
  since one of their copies is known to be bad.
  """
  @spec heal_sealed(Metadata.t(), [Metadata.broker()], pos_integer(), keyword()) :: result()
  def heal_sealed(%Metadata{} = metadata, live_brokers, replication_factor, opts \\ []) do
    failed = Keyword.get(opts, :failed, MapSet.new())
    now_ms = Keyword.get(opts, :now_ms, fn -> System.monotonic_time(:millisecond) end)
    {pass_deadline, integrity_deadline} = deadlines(now_ms, Keyword.get(opts, :pass_budget_ms, :infinity))
    opts = Keyword.put(opts, :deadline, pass_deadline)
    live_counts = Map.new(Placement.under_replicated_live(metadata, live_brokers, replication_factor))
    under_replicated = Map.keys(live_counts)
    # A segment whose latch state could not be read this tick is left out of the integrity pass, and its replicas
    # with an unread latch are not backfill sources: the membership pass waits for a later tick rather than copy
    # from one.
    unknown_replicas = Keyword.get(opts, :unknown_replicas, MapSet.new())

    unknown_failed = MapSet.new(unknown_replicas, fn {segment_id, _replica} -> segment_id end)

    # First, as the copies they repair are known to be short (see "Pacing"). Only a segment that is
    # under-replicated is left to the membership pass. One held in `to_heal` just because of a latched copy
    # still gets its integrity probe, with the latched replica left out of it. A segment whose latch state could
    # not be read this tick is left out of the integrity pass as well.
    integrity =
      repair_lost_copies(
        metadata,
        MapSet.union(MapSet.new(under_replicated), unknown_failed),
        live_brokers,
        failed,
        Keyword.put(opts, :deadline, integrity_deadline)
      )

    sealed = paced(metadata, live_counts, with_failed_copy(metadata, failed), opts)
    placement = placement_opts(sealed, metadata, opts)

    healed =
      Enum.reduce(sealed, %{applied: [], failed: [], below_min_domains: []}, fn segment, acc ->
        within_budget(
          acc,
          opts,
          &heal_segment(
            segment,
            live_brokers,
            replication_factor,
            {Map.fetch!(placement, segment.id), Keyword.get(opts, :min_domains)},
            opts,
            failed_copies(failed, segment),
            unreadable_copies(unknown_replicas, segment),
            &1
          )
        )
      end)

    finalize(%{
      applied: healed.applied,
      below_min_domains: healed.below_min_domains,
      failed: healed.failed ++ integrity.failed,
      repaired: integrity.repaired,
      unsettled: integrity.unsettled
    })
  end

  # The sealed segments one pass heals, in order (see "Pacing" in `heal_sealed/4`): those with a failed copy first,
  # then the under-replicated ones by risk, capped.
  defp paced(metadata, live_counts, failed_copy, opts) do
    deferred = Keyword.get(opts, :deferred, MapSet.new())
    order = fn segment -> {MapSet.member?(deferred, segment.id), Map.get(live_counts, segment.id, 0), segment.id} end

    sealed =
      (Map.keys(live_counts) ++ failed_copy)
      |> Enum.uniq()
      |> Enum.map(&Metadata.get_segment(metadata, &1))
      |> Enum.filter(&(&1.state == :sealed))

    {with_failed_copy, under_replicated} = Enum.split_with(sealed, &(&1.id in failed_copy))

    Enum.sort_by(with_failed_copy, order) ++
      (under_replicated |> Enum.sort_by(order) |> capped(Keyword.get(opts, :max_segments_per_pass, :infinity)))
  end

  defp capped(segments, :infinity), do: segments
  defp capped(segments, max) when is_integer(max) and max >= 0, do: Enum.take(segments, max)

  # The pass's deadline and the integrity pass's, at most half the budget in (see "Pacing" in `heal_sealed/4`), both
  # from one read of the clock.
  defp deadlines(_now_ms, :infinity), do: {{:infinity, nil}, {:infinity, nil}}

  defp deadlines(now_ms, budget_ms) when is_integer(budget_ms) and budget_ms >= 0 do
    start = now_ms.()
    {{start + budget_ms, now_ms}, {start + div(budget_ms, 2), now_ms}}
  end

  # Runs `step` on `acc` unless the pass's budget is spent, which leaves the rest to the next pass.
  defp within_budget(acc, opts, step), do: if(spent?(opts), do: acc, else: step.(acc))

  defp spent?(opts) do
    case Keyword.fetch!(opts, :deadline) do
      {:infinity, _now_ms} -> false
      {deadline, now_ms} -> now_ms.() >= deadline
    end
  end

  # Sealed segments with a copy that failed on a broker still in their replica set.
  defp with_failed_copy(metadata, failed) do
    for {segment_id, replica} <- failed,
        segment = Map.get(metadata.segments, segment_id),
        segment != nil and segment.state == :sealed and replica in segment.replica_set,
        uniq: true,
        do: segment_id
  end

  defp failed_copies(failed, segment) do
    for {segment_id, replica} <- failed, segment_id == segment.id, replica in segment.replica_set, do: replica
  end

  # This segment's replicas whose latch state could not be read this tick: never a backfill source.
  defp unreadable_copies(unknown_replicas, segment) do
    for {segment_id, replica} <- unknown_replicas, segment_id == segment.id, replica in segment.replica_set, do: replica
  end

  # The placement options of every segment to heal, `%{segment_id => {:ok, opts} | {:error, reason}}`: its
  # topic's spread (see "Placement" in the moduledoc), resolved with one policy read per distinct name and
  # one attribute read per pass at most.
  defp placement_opts(segments, metadata, opts) do
    names = Map.new(segments, &{&1.id, Metadata.topic_policy_name(metadata, topic_of(&1))})
    policies = resolve_policies(names |> Map.values() |> Enum.uniq() |> Enum.sort(), opts)
    global = Keyword.get(opts, :spread_by)
    keys = Map.new(names, fn {segment_id, name} -> {segment_id, Policy.spread_key(policies[name], global)} end)

    attributes =
      if Enum.all?(keys, fn {_segment_id, key} -> key == nil end),
        do: {:ok, %{}},
        else: PeriodicWorker.ask(Keyword.get(opts, :broker_attributes, fn -> %{} end))

    Map.new(keys, fn {segment_id, key} -> {segment_id, spread_opts(key, attributes)} end)
  end

  defp topic_of(segment), do: elem(segment.range_id, 0)

  defp spread_opts(nil, _attributes), do: {:ok, []}
  defp spread_opts(key, {:ok, attributes}), do: {:ok, Placement.spread_opts(key, attributes)}
  defp spread_opts(_key, {:error, reason}), do: {:error, {:spread_attributes_unavailable, reason}}

  # `%{name => policy | nil}` for `names`, asking the store once per name. The first read that fails stops the
  # asking, so a store that does not answer costs the pass one timeout rather than one per name: every name
  # left then resolves to nil, which is the cluster-wide spread, as an undefined name does.
  defp resolve_policies(names, opts) do
    fetch = Keyword.get(opts, :policy_fun, &PolicyStore.fetch/1)

    names
    |> Enum.reduce({%{}, :reading}, fn
      nil, state -> state
      _name, {policies, :stopped} -> {policies, :stopped}
      name, {policies, :reading} -> read_policy(policies, name, PeriodicWorker.ask(fn -> fetch.(name) end))
    end)
    |> elem(0)
  end

  defp read_policy(policies, name, {:ok, {:ok, policy}}), do: {Map.put(policies, name, policy), :reading}
  defp read_policy(policies, _name, _error_or_exit), do: {policies, :stopped}

  # `lost` are this segment's failed copies: a broker holding one is live, but not for this segment.
  # `placement` is `{place_opts_result, min_domains}`.
  defp heal_segment(segment, live_brokers, replication_factor, placement, opts, lost, unreadable, acc) do
    available = live_brokers -- lost
    sources = Enum.filter(segment.replica_set, &(&1 in available and &1 not in unreadable))

    case placement do
      {{:error, reason}, _min_domains} ->
        record_failed(acc, segment.id, reason)

      {{:ok, place_opts}, min_domains} ->
        # The surviving replicas stay where they are, in their order; only the vacated slots are placed. Heal is
        # durability-first, so :min_domains is never handed to placement: an empty broker list is the only error.
        case Placement.replenish(segment.id, segment.replica_set, available, replication_factor, place_opts) do
          {:ok, new_set} ->
            heal_to(
              acc,
              segment,
              {new_set, replication_factor},
              {sources, lost, unreadable},
              {place_opts, min_domains},
              opts
            )

          # Every live broker holds a failed copy of it, so there is no broker left to hold it.
          {:error, :no_brokers} ->
            record_failed(acc, segment.id, :no_live_source)
        end
    end
  end

  defp heal_to(acc, segment, {new_set, replication_factor}, {sources, lost, unreadable}, domains, opts) do
    to_add = new_set -- segment.replica_set

    cond do
      # The healthy replicas reach the factor without the failed copies, so they leave the set (see the moduledoc).
      to_add == [] and lost != [] and length(new_set) >= replication_factor ->
        record_healed(acc, segment.id, new_set, new_set, domains)

      # Nothing to put in a failed copy's place: it stays, behind the healthy replicas (see the moduledoc).
      to_add == [] and lost != [] ->
        keep_failed_copies(acc, segment, new_set, lost, domains)

      # The healed set drops replicas but adds none, so no data has to move.
      to_add == [] ->
        record_healed(acc, segment.id, new_set, new_set, domains)

      sources == [] ->
        record_failed(acc, segment.id, membership_no_source(segment, unreadable))

      true ->
        backfill_and_record(acc, segment, new_set, to_add, hd(sources), domains, opts)
    end
  end

  # A live source whose latch was not read is not a missing replica: name it, so the operator is not told none exists.
  defp membership_no_source(segment, unreadable) do
    case Enum.filter(segment.replica_set, &(&1 in unreadable)) do
      [] -> :no_live_source
      unread -> {:unread_latch_source, unread}
    end
  end

  defp keep_failed_copies(acc, segment, new_set, lost, domains) do
    kept = new_set ++ lost
    acc = record_failed(acc, segment.id, {:no_spare_broker, lost})

    # Its domains are counted without the failed copies: they hold the data nowhere a read can reach.
    if kept == segment.replica_set, do: acc, else: record_healed(acc, segment.id, kept, new_set, domains)
  end

  defp backfill_and_record(acc, segment, new_set, to_add, source, domains, opts) do
    case backfill(to_add, source, segment, opts) do
      :ok -> record_healed(acc, segment.id, new_set, new_set, domains)
      {:error, reason} -> record_failed(acc, segment.id, reason)
    end
  end

  # Records the command that sets `replica_set`, and the segment in `below_min_domains` when its `healthy`
  # replicas span fewer failure domains than required. Only where a command is emitted: a segment the pass
  # leaves as it is would otherwise be reported again on every pass.
  defp record_healed(acc, segment_id, replica_set, healthy, {place_opts, min_domains}) do
    acc = record_applied(acc, segment_id, replica_set)

    if is_integer(min_domains) and Placement.domains_covered(healthy, place_opts) < min_domains,
      do: %{acc | below_min_domains: [segment_id | acc.below_min_domains]},
      else: acc
  end

  defp backfill(to_add, source, segment, opts) do
    to = segment.start_offset + segment.length

    Enum.reduce_while(to_add, :ok, fn replica, :ok ->
      case backfill_copy(replica, source, segment, to, opts) do
        {:ok, ^to} -> {:cont, :ok}
        {:ok, reached} -> {:halt, {:error, {:incomplete_source, reached}}}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
  end

  # Starts at the end of what the new replica already holds, as `repair_copy/5` does, never at the
  # segment's base: a pass cut short after a batch was fsynced (the target restarted, or a follow timed
  # out after landing) leaves a partial copy, placement picks the same broker next pass, and a copy
  # restarted at the base would be refused as out of sync on every pass after that. A copy that already
  # reaches the end needs nothing; one that runs past it is settled by the integrity pass once the
  # replica is in the set (`Malachi.Cluster.SealedOverrun`).
  #
  # Asks `durable_end/4` itself rather than through `probe_durable_end/3`, which folds a storage failure
  # into :unreachable because the integrity pass skips both alike. Here either one fails the segment,
  # and a copy that failed on a disk that answers is not a broker that is down: the reason is what the
  # heal warning shows.
  defp backfill_copy(replica, source, segment, to, opts) do
    case target_durable_end(replica, segment.id, segment.start_offset) do
      {:ok, from} ->
        if Holes.reaches?(from, to, Malachi.Metadata.lost(segment)),
          do: {:ok, to},
          else: Catchup.run(replica, source, segment.id, from, to, with_format(opts, segment))

      {:error, reason} ->
        {:error, {:target, reason}}
    end
  end

  defp target_durable_end(replica, segment_id, base_offset) do
    case ReplicationServer.durable_end(replica, segment_id, base_offset, @probe_timeout) do
      {:error, reason} -> {:error, reason}
      end_offset -> {:ok, end_offset}
    end
  catch
    :exit, _reason -> {:error, :unreachable}
  end

  # --- physical integrity pass (lost sealed copies on live replicas) ---

  # Probes every sealed segment the metadata considers healthy (fully live replica set, not already
  # being healed by the membership pass) and re-backfills any live replica whose stored bytes fall
  # short of the sealed byte_size. The replica set is unchanged, so no metadata command results;
  # repairs are reported for observability.
  defp repair_lost_copies(metadata, under_replicated, live_brokers, failed, opts) do
    if spent?(opts),
      do: %{repaired: [], failed: [], unsettled: []},
      else: probe_lost_copies(metadata, under_replicated, live_brokers, failed, opts)
  end

  defp probe_lost_copies(metadata, under_replicated, live_brokers, failed, opts) do
    segments =
      metadata.segments
      |> Map.values()
      |> Enum.filter(fn segment ->
        segment.state == :sealed and is_integer(segment.byte_size) and
          not MapSet.member?(under_replicated, segment.id) and
          Enum.all?(segment.replica_set, &(&1 in live_brokers))
      end)

    answers = probe_replicas(segments, failed, opts)

    Enum.reduce(segments, %{repaired: [], failed: [], unsettled: []}, fn segment, acc ->
      within_budget(acc, opts, &probe_and_repair(segment, failed, answers, opts, &1))
    end)
  end

  # Asks every replica about all the segments it is probed for, in calls of at most `:probe_chunk` ids, and
  # answers `%{{segment_id, replica} => {:ok, bytes} | :unreachable}`. A latched copy is not asked, as before.
  # That is one call per replica per chunk, not one per segment per replica. Each replica's segments are
  # shuffled first: a chunk that fails takes every later chunk of its replica with it (see `probe_chunks/4`),
  # so with a fixed order one copy that is always too slow would hide the same segments on every pass.
  defp probe_replicas(segments, failed, opts) do
    ask = Keyword.get(opts, :stored_bytes_of, &default_stored_bytes_of/2)
    chunk = Keyword.get(opts, :probe_chunk, @probe_chunk)

    segments
    |> Enum.flat_map(fn segment ->
      latched = failed_copies(failed, segment)
      for replica <- segment.replica_set, replica not in latched, do: {replica, segment.id}
    end)
    |> Enum.group_by(&elem(&1, 0), &elem(&1, 1))
    |> Enum.reduce(%{}, fn {replica, segment_ids}, answers ->
      segment_ids
      |> Enum.shuffle()
      |> Enum.chunk_every(chunk)
      |> probe_chunks(replica, ask, [], opts)
      |> Enum.reduce(answers, fn {segment_id, answer}, acc -> Map.put(acc, {segment_id, replica}, answer) end)
    end)
  end

  defp default_stored_bytes_of(replica, segment_ids),
    do: ReplicationServer.stored_bytes_of(replica, segment_ids, @probe_timeout)

  # One call per chunk while the replica answers. A call that spends its budget before the end of its chunk hands
  # the rest back unmeasured, and those are asked again at once, ahead of the next chunk. A replica too old to know
  # the batched call is asked one segment at a time, as before it existed. Any other failure, a timeout included,
  # marks every segment left for that replica unreachable without asking again, so a silent replica costs the pass
  # one timeout. No call starts once the integrity pass's budget is spent: what is left is unknown this pass, and
  # asked on a later one (the shuffle above takes other segments first then).
  defp probe_chunks([], _replica, _ask, acc, _opts), do: acc

  defp probe_chunks([segment_ids | rest] = chunks, replica, ask, acc, opts) do
    if spent?(opts),
      do: for(segment_id <- Enum.concat(chunks), do: {segment_id, :unreachable}) ++ acc,
      else: probe_chunk(segment_ids, rest, replica, ask, acc, opts)
  end

  defp probe_chunk(segment_ids, rest, replica, ask, acc, opts) do
    chunks = [segment_ids | rest]

    case ask.(replica, segment_ids) do
      {:ok, bytes_by_id, unmeasured} when is_map(bytes_by_id) and is_list(unmeasured) ->
        left = MapSet.new(unmeasured)

        acc =
          for(
            segment_id <- segment_ids,
            segment_id not in left,
            do: {segment_id, batch_answer(bytes_by_id, segment_id)}
          ) ++ acc

        cond do
          unmeasured == [] -> probe_chunks(rest, replica, ask, acc, opts)
          length(unmeasured) < length(segment_ids) -> probe_chunks([unmeasured | rest], replica, ask, acc, opts)
          # Nothing of the chunk was measured, so asking again could go on forever. The server always measures at
          # least one, so only an answer from something else lands here: what is left is unknown this pass.
          true -> for(segment_id <- Enum.concat([unmeasured | rest]), do: {segment_id, :unreachable}) ++ acc
        end

      {:error, :unknown_call} ->
        for(segment_id <- Enum.concat(chunks), do: {segment_id, probe_stored_bytes(replica, segment_id)}) ++ acc

      _error ->
        for(segment_id <- Enum.concat(chunks), do: {segment_id, :unreachable}) ++ acc
    end
  end

  # A segment the answer leaves out, or one its replica could not measure, is unknown, never 0 bytes: a copy
  # is repaired only on a measurement that says it is short.
  defp batch_answer(bytes_by_id, segment_id) do
    case Map.fetch(bytes_by_id, segment_id) do
      {:ok, bytes} when is_integer(bytes) and bytes >= 0 -> {:ok, bytes}
      _missing_or_error -> :unreachable
    end
  end

  # A replica that did not answer may still be intact, so when that is the only reason no source was found,
  # the reason names the silent replicas instead of claiming there is no intact copy. Latched replicas are
  # not probed, so they are not counted here; see heal_sealed/4.
  defp no_source_reason([]), do: :no_intact_copy
  defp no_source_reason(unreachable), do: {:unreachable_sources, unreachable}

  defp probe_and_repair(segment, failed, answers, opts, acc) do
    # A latched copy refuses every request, so it is not probed, is not a source, and is not repaired here.
    # With a spare broker the heal pass replaces it; without one it stays behind the healthy replicas.
    latched = failed_copies(failed, segment)

    probes =
      for replica <- segment.replica_set,
          replica not in latched,
          do: {replica, Map.get(answers, {segment.id, replica}, :unreachable)}

    lost = for {replica, {:ok, bytes}} <- probes, bytes < segment.byte_size, do: replica
    unreachable = for {replica, :unreachable} <- probes, do: replica
    # A copy confirmed as settled (its records are the seal's and only its size is past the recorded one) is not
    # selected again: the confirmation is what stops a size the metadata can never correct from recurring.
    confirmed? =
      Keyword.get(opts, :settled_confirmed, fn replica, segment_id ->
        ReplicationServer.settled_confirmed?(replica, segment_id, @probe_timeout)
      end)

    over =
      for {replica, {:ok, bytes}} <- probes,
          bytes > segment.byte_size and not confirmed?.(replica, segment.id),
          do: replica

    # A copy above the recorded size is still a valid SOURCE: what a backfill copies is bounded by the
    # segment's recorded end (`repair_copy/5`), so the bytes past it cannot travel. Narrowing this to
    # equality would leave a short copy with no source at all for as long as its peers were untrimmed,
    # which is every copy in a cluster that has not run the settling pass yet.
    sources = for {replica, {:ok, bytes}} <- probes, bytes >= segment.byte_size, do: replica

    acc = %{acc | unsettled: Enum.map(over, &{segment.id, &1}) ++ acc.unsettled}

    cond do
      lost == [] -> acc
      sources == [] -> %{acc | failed: [{segment.id, no_source_reason(unreachable)} | acc.failed]}
      true -> Enum.reduce(lost, acc, &repair_copy(segment, &1, hd(sources), opts, &2))
    end
  end

  defp repair_copy(segment, replica, source, opts, acc) do
    expected_end = segment.start_offset + segment.length

    with {:ok, from} <- probe_durable_end(replica, segment.id, segment.start_offset),
         true <- not Holes.reaches?(from, expected_end, Malachi.Metadata.lost(segment)),
         {:ok, ^expected_end} <-
           Catchup.run(replica, source, segment.id, from, expected_end, with_format(opts, segment)) do
      %{acc | repaired: [{segment.id, replica} | acc.repaired]}
    else
      # Offsets complete but bytes short: not a truncation Catchup can mend; leave it to the scrub,
      # which verifies checksums and repairs from an intact replica, rather than recopying blindly.
      false ->
        %{acc | failed: [{segment.id, {:integrity_suspect, replica}} | acc.failed]}

      {:ok, reached} ->
        %{acc | failed: [{segment.id, {:incomplete_source, reached}} | acc.failed]}

      {:error, reason} ->
        %{acc | failed: [{segment.id, reason} | acc.failed]}

      :unreachable ->
        Logger.warning(I18n.t(:heal_repair_unreachable, segment_id: inspect(segment.id), replica: inspect(replica)))
        acc
    end
  end

  # A replica that does not answer the probe is skipped, never "repaired" on unknown state: if it is
  # truly gone the membership pass owns it; if it is merely slow, the next pass probes again.
  defp probe_stored_bytes(replica, segment_id) do
    case ReplicationServer.stored_bytes(replica, segment_id, @probe_timeout) do
      {:error, _reason} -> :unreachable
      bytes -> {:ok, bytes}
    end
  catch
    :exit, _reason -> :unreachable
  end

  # A copy that failed in storage answers an error, and it is skipped like a silent replica: it will not
  # take a repair (it refuses every write), and the failover pass is what deals with it.
  defp probe_durable_end(replica, segment_id, base_offset) do
    case ReplicationServer.durable_end(replica, segment_id, base_offset, @probe_timeout) do
      {:error, _reason} -> :unreachable
      end_offset -> {:ok, end_offset}
    end
  catch
    :exit, _reason -> :unreachable
  end

  defp record_applied(acc, segment_id, replica_set) do
    %{acc | applied: [{:set_segment_replicas, segment_id, replica_set} | acc.applied]}
  end

  defp record_failed(acc, segment_id, reason) do
    %{acc | failed: [{segment_id, reason} | acc.failed]}
  end

  defp finalize(acc) do
    %{
      applied: Enum.reverse(acc.applied),
      below_min_domains: Enum.reverse(acc.below_min_domains),
      failed: Enum.reverse(acc.failed),
      repaired: Enum.reverse(acc.repaired),
      unsettled: Enum.reverse(acc.unsettled)
    }
  end

  # A copy made here takes the format the control plane registered the segment with.
  # The segment's format, and the stretches its seal declared lost, which a copy steps over (`Malachi.Cluster.Catchup`).
  defp with_format(opts, segment),
    do: Keyword.merge(opts, format: Malachi.Metadata.segment_format(segment), lost: Malachi.Metadata.lost(segment))
end
