defmodule Malachi.Console.Reads do
  @moduledoc """
  The reads one node answers for itself, for `Malachi.Console.Fanout` to gather across the cluster.

  Every function here is called by `:erpc` from whichever node received an `/api/v1` request, so the rules
  are strict: it reads only this node's state, it is bounded in time, it reaches a process that serves clients
  (the produce and consume path, the gossip loop, a coordinator) only through `Malachi.Console.Samples`, so
  at most once per interval however many ask, and it returns plain data (maps, lists, strings and numbers), never a pid or a
  reference that means nothing on the node that asked. A function removed or renamed here is a breaking
  change for the nodes of a rolling upgrade, which report it as unsupported; add a new function instead.
  """

  alias Malachi.AuditLog
  alias Malachi.Auth.SessionManager
  alias Malachi.Cluster.ClusterFlagsCache
  alias Malachi.Cluster.MachineVersion
  alias Malachi.ConnectionRegistry
  alias Malachi.Console.Access
  alias Malachi.Console.AuditView
  alias Malachi.Console.LowPriority
  alias Malachi.Console.Samples
  alias Malachi.Consumer.FirstUnread
  alias Malachi.Flags
  alias Malachi.Metadata
  alias Malachi.Metrics
  alias Malachi.Storage.FormatMarker

  # The replicated state machines by the name of their ra cluster. Every other cluster a node runs is the
  # metadata: the node-wide one (`MALACHI_LOG_CLUSTER`) or one per vnode on a sharded control plane.
  @machines %{
    Malachi.LogRing => "ring",
    Malachi.LogLease => "lease",
    Malachi.LogPolicies => "policy",
    Malachi.LogClusterFlags => "cluster_flags",
    Malachi.LogUsers => "user",
    Malachi.LogLockouts => "lockout",
    Malachi.LogAcls => "acl"
  }

  @doc """
  The producer streams open on this node, each naming the node that holds it, and how many connections did
  not answer within `timeout_ms`, from the node's sample of its connections
  (`Malachi.Console.Samples.producers/1`). A listing that could not be taken at all exits, which the
  fan-out counts as a node that did not answer, rather than as a node with no streams.
  """
  @spec producers(non_neg_integer()) :: %{streams: [map()], unanswered: non_neg_integer()}
  def producers(timeout_ms) do
    case Samples.producers(timeout_ms) do
      {:ok, %{value: %{streams: streams, unanswered: unanswered}}} ->
        node = Atom.to_string(node())
        %{streams: Enum.map(streams, &Map.put(&1, :node, node)), unanswered: unanswered}

      {:error, :unavailable} ->
        exit(:producer_listing_unavailable)
    end
  end

  @doc """
  What this node says about itself for the Cluster view (section 6.8 of
  `docs/design/operator-interfaces.md`): how long it has been up, the release it runs, the format marker of
  its data directory, and the effective machine version of every replicated state machine member it hosts.

  The format marker is read from disk (a few hundred bytes) and the versions from `ra`'s counters, so no
  process is called.
  """
  @spec node_info() :: map()
  def node_info do
    %{
      uptime_seconds: Metrics.uptime_seconds(),
      version: release_version(),
      format: format_marker(),
      machine_versions: machine_versions()
    }
  end

  @doc """
  What this node knows of the cluster's flags, for `Malachi.Flags`: the ones it has seen enabled and paused, or
  `read: false` when it has not read the store yet, with the format marker and the machine versions `node_info/0`
  gives, which say what it can be rolled back to.
  """
  @spec flag_adoption() :: map()
  def flag_adoption do
    %{
      read: ClusterFlagsCache.read?(),
      enabled: Enum.map(ClusterFlagsCache.enabled(), &Atom.to_string/1),
      paused: Enum.map(ClusterFlagsCache.paused(), &Atom.to_string/1),
      format: format_marker(),
      machine_versions: machine_versions()
    }
  end

  @doc """
  The effective machine version of every `ra` member this node hosts, with the version this release
  supports and whether the member is stuck (it met a version above that, and stops applying until it runs
  newer code). Sorted by machine, then member. `system` is the `ra` system the members run in; none when
  it is not running (an in-memory node, or one starting or stopping).
  """
  @spec machine_versions(atom()) :: [map()]
  def machine_versions(system \\ :default) do
    supported = MachineVersion.version()

    for {name, _uid} <- registered_members(system),
        effective = MachineVersion.effective_version({name, node()}),
        effective != nil do
      %{
        machine: Map.get(@machines, name, "metadata"),
        member: member_name(name),
        effective: effective,
        supported: supported,
        stuck: effective > supported
      }
    end
    |> Enum.sort_by(&{&1.machine, &1.member})
  end

  defp registered_members(system) do
    :ra_directory.list_registered(system)
  rescue
    _not_running -> []
  end

  # `Malachi.LogRing` reads as `ring`, a vnode id as itself
  defp member_name(name) do
    case Atom.to_string(name) do
      "Elixir.Malachi.Log" <> rest -> Macro.underscore(rest)
      other -> other
    end
  end

  defp release_version do
    case Application.spec(:malachi, :vsn) do
      nil -> nil
      vsn -> List.to_string(vsn)
    end
  end

  # The marker of the log data directory, or why it could not be read. A node with no data directory
  # configured (in memory) has none.
  defp format_marker do
    case Application.get_env(:malachi, :log_data_dir) do
      nil -> %{state: "none"}
      dir -> dir |> FormatMarker.read() |> marker()
    end
  end

  defp marker({:ok, {:ok, %{format: format, written_by: written_by, requires: requires}}}),
    do: %{state: "present", format: format, written_by: written_by, requires: requires}

  defp marker({:ok, {:absent, _kind}}), do: %{state: "absent"}
  defp marker({:ok, {:error, _parse_error}}), do: %{state: "invalid"}
  defp marker({:error, {:io, _posix}}), do: %{state: "unreadable"}

  @doc """
  The health of the segment copies this node holds, for the Segments view (section 6.6 of
  `docs/design/operator-interfaces.md`): the segments whose copy here failed in storage, and those the
  scrubber found damaged, each as a list of segment ids, or `:unknown` when it could not be read. A node
  that runs no scrubber reports `damaged: :not_scrubbed`, which says nothing either way.

  Both are taken through `Malachi.Console.Sampler` on this node, since the replication server and the
  scrubber are the processes that serve the data, and the two are taken at once, so a slow scrubber costs
  its own bound rather than adding to the other's. A list that could not be read this time is `:unknown`
  even when an older one is kept: a copy that failed after that older list was taken must not show as
  healthy.

  `blocked` is the segments the last pass of the healers on this node could not seal for lack of answers
  (`Malachi.Metrics.blocked_segments/0`), for the blocked ranges listing. A node of a release from before the listing
  answers without it.
  """
  @spec copy_health() :: %{
          failed: [term()] | :unknown,
          damaged: [term()] | :unknown | :not_scrubbed,
          blocked: [term()]
        }
  def copy_health do
    failed = Task.async(fn -> Samples.failed() end)
    damaged = Samples.damaged()

    %{
      # a sample answers within its own bound; this one is only a backstop
      failed:
        case Task.await(failed, 5_000) do
          {:ok, %{value: failed, stale: false}} -> MapSet.to_list(failed)
          :none -> []
          _stale_or_unavailable -> :unknown
        end,
      damaged:
        case damaged do
          {:ok, %{value: damaged, stale: false}} -> damaged
          :none -> :not_scrubbed
          _stale_or_unavailable -> :unknown
        end,
      blocked: Metrics.blocked_segments()
    }
  end

  @signals_window_seconds 300

  # The counters a signal is raised from when they grow, each the sum of the snapshot fields named here.
  defp signal_counters do
    %{
      orphaned_fences: [[:operations, :orphaned_fences]],
      scrub_verified: [[:operations, :scrub_segments_verified]],
      scrub_unrepairable: [[:operations, :scrub_segments_unrepairable]],
      storage_failures: [
        [:operations, :storage_failure_enospc],
        [:operations, :storage_failure_eio],
        [:operations, :storage_failure_eacces],
        [:operations, :storage_failure_other]
      ],
      retention_sweeps: [[:operations, :retention_sweeps]],
      consumer_records_expired: [[:operations, :consumer_records_expired]],
      unexpected_messages: [[:operations, :unexpected_messages, Elixir.Access.all(), :count]]
    }
  end

  @doc """
  What this node knows that may need an operator's attention, for `Malachi.Console.Signals`: how much each
  counter grew over the history it keeps (`nil` with fewer than two samples), the ranges its healers could not
  seal (`nil` when none here reported), the copies its scrubber found damaged and the ones whose storage failed,
  and what it runs. From one sample (`Malachi.Console.Samples.signals/1`); one that could not be taken now exits,
  which the fan-out counts as a node that did not answer, since an old report would hide what began after it.
  """
  @spec signals() :: Malachi.Console.Signals.report()
  def signals do
    case Samples.signals(fn -> {:ok, read_signals()} end) do
      {:ok, %{value: report, stale: false}} -> report
      _stale_or_unavailable -> exit(:signals_unavailable)
    end
  end

  defp read_signals do
    health = copy_health()
    {window, growth} = counter_growth()
    versions = machine_versions()
    format = format_marker()

    %{
      version: release_version(),
      window_seconds: window,
      growth: growth,
      blocked: if(Metrics.blocked_ranges(), do: health.blocked),
      damaged: health.damaged,
      failed: health.failed,
      machine_versions: versions,
      rollback_floor: Flags.rollback_floor([%{format: format, machine_versions: versions}]),
      retention_interval_ms: Application.get_env(:malachi, :retention_interval_ms, 60_000)
    }
  end

  defp counter_growth do
    case Metrics.history_edges(@signals_window_seconds) do
      nil ->
        {0, nil}

      {first, last} ->
        growth =
          Map.new(signal_counters(), fn {name, paths} -> {name, max(sum(last, paths) - sum(first, paths), 0)} end)

        {last.timestamp - first.timestamp, growth}
    end
  end

  defp sum(%{system: system}, paths),
    do: paths |> Enum.flat_map(&List.wrap(get_in(system, &1))) |> Enum.sum()

  @doc """
  Where this node's copies of some segments end, by segment id, for the plan of a topic's delete
  (`Malachi.Console.Samples.replica_ends/2`), at the sampling interval. `copies` names each replication server of this
  node with the segments it is asked about. A sample that could not be taken now exits, which the fan-out counts as a
  node that did not answer: an operator decides what to give up on these numbers, so an older one is not offered as
  current. The listing of blocked ranges reads through `blocked_replica_ends/1` instead.
  """
  @spec replica_ends([{term(), [{term(), non_neg_integer()}]}]) :: %{optional(term()) => term()}
  def replica_ends(copies), do: current_ends(Samples.replica_ends(copies))

  @doc """
  Where this node's copies of the blocked ranges end, by segment id, for the listing of blocked ranges. `blocks` holds,
  for each block of the listing that has copies here, the copies `replica_ends/1` takes: the same blocks whatever page
  was asked for, so pages and their sizes share one sample. Each block is a sample of its own, read at the listing's
  interval (`Malachi.Console.Samples.listing_interval_ms/0`), so what this answers may be that old: it shows the
  operator where to look, and the seal reads the copies again before it fences any. The blocks are read at once, each
  within the sampler's bound, so two cost no more time than one. A block that could not be sampled now exits, as
  `replica_ends/1` does.
  """
  @spec blocked_replica_ends([[{term(), [{term(), non_neg_integer()}]}]]) :: %{optional(term()) => term()}
  def blocked_replica_ends(blocks) do
    interval = Samples.listing_interval_ms()

    blocks
    |> Enum.map(fn copies -> Task.async(fn -> Samples.replica_ends(copies, interval_ms: interval) end) end)
    # each read is bounded by the sampler, and the fan-out bounds the whole call
    |> Task.await_many(:infinity)
    |> Enum.reduce(%{}, &Map.merge(&2, current_ends(&1)))
  end

  defp current_ends({:ok, %{value: evidence, stale: false}}), do: evidence
  defp current_ends(_stale_or_unavailable), do: exit(:replica_ends_unavailable)

  # The node-wide coordinator's name, and the prefix of each vnode's (`Malachi.Consumer.CoordinatorRouter`).
  @coordinator Malachi.LogGroupCoordinator
  @vnode_coordinator_prefix "#{@coordinator}."

  @doc """
  The consumer groups the coordinators on this node hold, for the Consumers view (section 6.5 of
  `docs/design/operator-interfaces.md`): the node-wide coordinator, and one per vnode this node leads on a
  sharded control plane. Each is read through `Malachi.Console.Sampler`, since it serves its members' group
  keys, and they are read at once, so the time this takes is one coordinator's bound however many vnodes
  this node leads. A coordinator that could not be read at all is counted in `unanswered`; one whose read
  failed this time answers with what it held at its last sample.
  """
  @spec groups() :: %{groups: [map()], unanswered: non_neg_integer()}
  def groups do
    coordinators = local_coordinators()

    results =
      coordinators
      # every one at once: the default concurrency is the scheduler count, which would read a node leading more
      # vnodes than it has schedulers in waves, past the fan-out's bound
      |> Task.async_stream(&Samples.group_coordinator/1,
        ordered: false,
        max_concurrency: max(length(coordinators), 1),
        timeout: 5_000,
        on_timeout: :kill_task
      )
      |> Enum.map(fn
        {:ok, result} -> result
        {:exit, _timeout} -> {:error, :unavailable}
      end)

    %{
      groups: for({:ok, %{value: groups}} <- results, group <- groups, do: group),
      unanswered: Enum.count(results, &match?({:error, :unavailable}, &1))
    }
  end

  defp local_coordinators do
    Enum.filter(Process.registered(), fn name ->
      name == @coordinator or String.starts_with?(Atom.to_string(name), @vnode_coordinator_prefix)
    end)
  end

  @doc """
  Where each range of `topics` this node leads ends for its readers, for the lag of their consumer groups
  (`Malachi.Consumer.Lag`), `:unknown` while this node has yet to recover it. A range that is not in it is not led
  here.

  An older sample does not answer: the groups go on committing, so against an end that stopped moving they
  would look caught up. A node that has no fresh one exits, which the fan-out counts as one that did not answer.
  """
  @spec range_ends([Metadata.topic_name()]) :: %{Metadata.range_id() => non_neg_integer() | :unknown}
  def range_ends(topics) do
    topics = MapSet.new(topics)

    case Samples.range_ends() do
      {:ok, %{value: ends, stale: false}} -> Map.filter(ends, fn {{topic, _seq}, _end} -> topic in topics end)
      :none -> %{}
      _stale_or_unavailable -> exit(:range_ends_unavailable)
    end
  end

  @doc """
  The timestamp of the record at or after each of `positions` in `topic`, read here within `timeout_ms`
  (`Malachi.Consumer.FirstUnread.times/3`). One that was not read is left out. Nothing else of a record is in it.
  """
  @spec first_unread_times(Metadata.topic_name(), [FirstUnread.position()], pos_integer()) ::
          %{FirstUnread.position() => integer()}
  def first_unread_times(topic, positions, timeout_ms), do: FirstUnread.times(topic, positions, timeout_ms)

  @doc """
  The active sessions of this node, which keeps its own (`Malachi.Auth.SessionManager`), each named by
  `Malachi.Console.Access.session_digest/1`, the identifier the API rate limit and its audit events use,
  and never by any part of its token. A read of an ETS table: no process is called.
  """
  @spec sessions() :: [map()]
  def sessions do
    node = Atom.to_string(node())

    for session <- SessionManager.list_sessions(), do: Map.put(session, :node, node)
  end

  @doc """
  The session of this node named `digest`, for `Malachi.Sessions`: whose it is, when it was created and how many
  wire connections it holds, or `nil`. A scan of an ETS table that digests each active session: rare, an operator's
  own action asks for it.
  """
  @spec session(String.t()) ::
          %{username: String.t(), created_at: integer(), connections: non_neg_integer()} | nil
  def session(digest) do
    with %{} = identity <- SessionManager.find_identified(&Access.session_digest/1, digest),
         do: Map.put(identity, :connections, length(ConnectionRegistry.sessions_of({:session, digest})))
  end

  @doc "The sessions `username` has on this node, by digest, and how many wire connections they hold."
  @spec user_sessions(String.t()) :: %{
          sessions: [%{session: String.t(), created_at: integer()}],
          connections: non_neg_integer()
        }
  def user_sessions(username) do
    %{
      sessions: SessionManager.user_sessions(&Access.session_digest/1, username),
      connections: length(ConnectionRegistry.sessions_of({:user, username}))
    }
  end

  # The series `metrics_history/2` serves, by the name a client asks for, each a path into a sample of
  # `Malachi.Metrics.get_system_metrics/0`. Explicit, so the payload stays bounded and a renamed field in the
  # snapshot fails a test here rather than shipping an empty series. Counters are cumulative since the node
  # started: a rate is the difference between two points.
  @history_series %{
    "process_count" => [:process_count],
    "run_queue" => [:run_queue],
    "memory.total_mb" => [:memory, :total_mb],
    "memory.processes_mb" => [:memory, :processes_mb],
    "memory.ets_mb" => [:memory, :ets_mb],
    "memory.binary_mb" => [:memory, :binary_mb],
    "io.input_bytes" => [:io, :input_bytes],
    "io.output_bytes" => [:io, :output_bytes],
    "operations.records_produced" => [:operations, :records_produced],
    "operations.bytes_produced" => [:operations, :bytes_produced],
    "operations.records_consumed" => [:operations, :records_consumed],
    "operations.replication_ok" => [:operations, :replication_ok],
    "operations.replication_no_quorum" => [:operations, :replication_no_quorum],
    "operations.producer_streams_open" => [:operations, :producer_streams_open],
    "operations.scrub_segments_verified" => [:operations, :scrub_segments_verified],
    "storage_flush.count" => [:storage_flush, :count],
    "storage_flush.p50_us" => [:storage_flush, :p50_us],
    "storage_flush.p99_us" => [:storage_flush, :p99_us],
    "storage_flush.p999_us" => [:storage_flush, :p999_us],
    "security.active_sessions" => [:security, :active_sessions],
    "security.active_lockouts" => [:security, :active_lockouts]
  }

  @doc "The names of every series `metrics_history/2` serves, sorted."
  @spec history_series() :: [String.t()]
  def history_series, do: @history_series |> Map.keys() |> Enum.sort()

  @doc """
  This node's per second metrics history over the last `window_seconds` (`Malachi.Metrics.get_history/1`,
  an ETS read), as columns: the sample times in Unix seconds, oldest first, and one list of values per
  series in `series` (names from `history_series/0`), aligned with the times. A name it does not serve is
  left out, and a value missing from a sample is `nil`.
  """
  @spec metrics_history(pos_integer(), [String.t()]) :: %{timestamps: [integer()], series: %{String.t() => list()}}
  def metrics_history(window_seconds, series) do
    samples = window_seconds |> Metrics.get_history() |> Enum.sort_by(& &1.timestamp)

    %{
      timestamps: Enum.map(samples, & &1.timestamp),
      series:
        for name <- series, Map.has_key?(@history_series, name), into: %{} do
          path = Map.fetch!(@history_series, name)
          {name, Enum.map(samples, &get_in(&1.system, path))}
        end
    }
  end

  # How many outcomes one request's read returns; a revoke of a user's sessions writes one per node.
  @max_linked_outcomes 100

  @doc """
  One page of this node's console mutation requests, newest first, as `Malachi.Console.AuditView` rows, for
  `GET /api/v1/audit`. `query` is built by the node that asked, never by a client: `after` (where this node
  resumes, as `Malachi.AuditLog.mutation_page/4` takes it), `limit`, `scan_cap` and `filter`. Answers the rows
  and the frontier the walk stopped at, which is `:end` when nothing older is left.

  It runs at low process priority, as a plan does, and a node whose audit log is not running (restarting)
  answers no rows and `:end`, rather than not answering.
  """
  @spec audit(%{after: term(), limit: pos_integer(), scan_cap: pos_integer(), filter: map()}) ::
          %{rows: [AuditView.row()], frontier: AuditLog.frontier()}
  def audit(%{after: after_key, limit: limit, scan_cap: scan_cap, filter: filter}) do
    LowPriority.run(fn ->
      {entries, frontier} = AuditLog.mutation_page(after_key, limit, filter, scan_cap)
      %{rows: Enum.map(entries, &row/1), frontier: frontier}
    end)
  end

  # A dry run has no outcomes, and neither has a request refused before its apply; the rest read theirs.
  defp row(%{event_type: :mutation_requested, status: :success} = entry) do
    {outcomes, _truncated} = AuditLog.outcomes(entry.event_id, @max_linked_outcomes)
    AuditView.summarize(entry, outcomes)
  end

  defp row(entry), do: AuditView.summarize(entry, [])

  @doc """
  What this node holds of the console request `audit_id`: its entry, `nil` when another node holds it, and up
  to #{@max_linked_outcomes} of the outcome entries linked to it written here, with `truncated` past that.
  `audit_id` is checked by the node that asked. At low process priority, as `audit/1`.
  """
  @spec audit_linked(String.t()) :: %{request: map() | nil, outcomes: [map()], truncated: boolean()}
  def audit_linked(audit_id) when is_binary(audit_id) do
    LowPriority.run(fn ->
      {request, outcomes, truncated} = AuditLog.linked(audit_id, @max_linked_outcomes)
      %{request: request, outcomes: outcomes, truncated: truncated}
    end)
  end
end
