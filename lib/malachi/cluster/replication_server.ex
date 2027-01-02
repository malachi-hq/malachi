defmodule Malachi.Cluster.ReplicationServer do
  @moduledoc """
  The transport for segment replication: a `GenServer`, one per broker, that ships an active
  segment's records from the **primary** to its **followers** and acknowledges a write once a
  **quorum** has durably stored it.

  A broker is identified by this server's process reference (a registered name locally, or a
  `{name, node}` tuple across nodes: `GenServer.call/3` accepts both, so the same code path runs
  in-process for tests and over distributed Erlang in production). A segment's `replica_set` (from
  `Malachi.Cluster.Placement`) is a list of those references; the first is the primary.

  On `replicate/5` the primary appends the batch durably to its local copy, then PUSHES it to the
  followers as pipelined replica-appends (the NorthGuard replication protocol): the caller is parked
  and the pushes go out as casts from the primary's own loop, up to `:replication_window` unacked
  batches per segment, so the loop never blocks waiting on a follower (a synchronous fan-out let
  primaries on different nodes block each other's loops in a circular wait). Casting from one fixed
  process gives per-follower FIFO, so the appends arrive in offset order with no extra coordination.
  Each push carries the segment's commit progress; each follower ack carries the follower's durable
  end offset and feeds a `Malachi.Cluster.ReplicaTracker`. A segment's log opens at the segment's
  `base_offset` (its first range-relative offset), so the offsets of a range's segments are
  contiguous rather than restarting at zero per segment. The parked call is replied `{:ok, last}`
  as soon as a quorum (the primary plus enough followers) has the batch durably, tolerating up to
  ⌊(N-1)/2⌋ slow or unreachable followers, or `{:error, :no_quorum}` when the quorum does not close
  within the follow timeout. Both the primary and the followers `fsync` before counting toward the
  quorum, so "committed" means "durable on a majority".

  Scope: the active segment's happy path with quorum tolerance, plus **automatic catch-up** of a
  follower that is behind: when the primary's fan-out reaches a follower whose end is below the
  batch's offset, the follower kicks off a background pull from the primary (`Malachi.Cluster.Catchup`)
  and rejoins the quorum on a later batch. This covers both a follower that missed some batches and
  a **brand-new replica** that joins an active segment: it opens at the segment's `base`, sees the
  gap, backfills, and converges on the moving head as later fan-outs re-trigger. Sealed-segment
  re-replication and primary failover live in their own modules (`Malachi.Cluster.SelfHealing` driven
  by the heal coordinator, and `Malachi.Cluster.Failover`), not here.

  ## Closing a segment

  `seal/4` is the write fence: it seals the segment's log durably and answers where it ended. Afterwards
  every write entry point here refuses that segment, across restarts, while reads and repair
  (`follow/4`) keep working. That is what makes a control-plane sealed length a consequence of closing
  the segment rather than a number measured beside a log that is still growing. The caller-facing entry
  points answer `{:error, {:sealed, end_offset}}`; the primary's `:replica_append` fan-out answers
  `{:error, :sealed}` alone, for the reason given on `seal/4`.

  `fenced_segments/3` reports which segments are ALREADY fenced, without sealing anything, so a
  reconciling pass can find a fence whose control-plane seal never landed and finish it. It is not free
  of effects, though: answering for a fenced segment opens its log, and a copy whose log fails to open is
  latched as failed, as any other storage failure on that path is. The one exception is a failure that may
  clear by the next request: a directory or seal marker that a read cannot list or stat is refused, and never
  latched, since it may come back. A seal marker whose directory fsync fails latches at once, without a retry. Until a
  copy latches, it is left out of the report and is not in `failed_segments/3`, which lists only latched copies.

  ## Storage failures

  This one process holds every log on the node, so a storage failure in one segment must never take
  the process down: that would take every OTHER segment with it, and a condition like a full volume does
  not clear between supervisor restarts. A failed storage operation is instead answered to its caller as
  `{:error, {:storage, reason}}` (the POSIX reason, `{:storage, :enospc}`). For a failure that latches, the
  segment is FAILED on this server, and that means:

    * its log is closed and dropped, its parked batches are answered with the same error, and deferred
      follower acks for it are discarded, so nothing acknowledges records that never became durable;
    * every later request for it, writes and reads alike, is refused with that error WITHOUT touching
      the disk, until the segment is deleted here or the server restarts. Four requests do not answer that error:
      `settled_confirmed?/3` answers `false` for it without touching the disk, `end_offset/3` answers `:empty`, because
      its log is dropped, `failed_segments/3` reports it, as the next bullet says, and `fenced_segments/3` leaves it out
      of its batched answer,
      since one failed segment must not refuse the whole batch;
    * it is reported by `failed_segments/3`, which is how `Malachi.Cluster.HealCoordinator` finds it and
      seals the segment on its surviving replicas so producers move to a new one, as NorthGuard does
      when a replica fails.

  A copy whose recovery kept a damaged tail (rot, or a frame of a newer format) latches as `:damaged_tail` the
  first time anything asks it for an end: a fence (`seal/4`, `seal_at/5`, `seal_async/5`, the fence check a
  write makes), `durable_end/4`, `durable_stats/4` or `fenced_segments/3`. It reads up to the damage and holds
  bytes past it that it cannot read, so any end it gave could be below records it acknowledged. It is the one
  latch that still serves reads, through a log kept apart from the ones in service, so a prefix that was
  readable before stays readable. `failed_segment_reasons/3` tells it apart from a failing disk, which is what
  lets `Malachi.Cluster.Scrubber` refetch it from an intact copy.

  A latched copy is never retried. This store writes through the page cache (no Direct I/O), and after a
  failed fsync the cache can claim bytes are written that never reached the device, so a retry could
  report success over lost data.

  The error a parked batch gets from a failed segment can be indeterminate, in either mode, whatever made the
  segment fail: for example a LATER write to it in durable mode, while earlier batches still wait for follower
  acks, or the primary's own flush tick under group commit, since a batch is answered only after that tick. A
  batch already pushed to the followers may be stored on one of them, and the heal pass's seal, placed at the
  furthest end a surviving replica reports, keeps it even when only that one replica holds it. A producer that
  retries such a batch may store its records twice, as with a retried `:no_quorum`. A batch still queued
  behind the replication window was never pushed, so for it the error is definite.

  Two failures do not latch on the first answer, and for them the open IS repeated on each later request: a
  directory or seal marker that a read cannot list or stat, and a node with no file descriptor left
  (`Malachi.Storage.Descriptors`) when it opens a copy or reads it. Both are refused, since they may pass. A write
  that meets the second latches like any other failed write: an append, a flush, the cut of a copy down to its
  segment's end, and two of the seals. `seal_async/5` is a produce roll, whose primary would hold its range without
  writes for as long as it cannot seal: latched, the heal pass seals the segment on the other replicas, where they reach
  the seal quorum (`Malachi.Cluster.Failover.seal_quorum/1`). With a replication factor of 1 there is no other, and the
  range waits for this server to restart. `seal_at/5` settles a copy of a segment the control plane has sealed already,
  so no write waits for it: latched, the copy is replaced from another replica, where there is one to copy from.
  `seal/4` and `seal_if/5` refuse there without latching, and their callers ask again or fail what they were doing: a
  failover fences the very replicas that have to close the segment, and one of them latched could leave the range
  short of that quorum for good.
  A seal marker whose directory fsync fails latches at once, and is never fsynced again: the failed fsync is the one the
  paragraph above rules out retrying. Every other failure of the bytes latches at once too, except the SETTLED
  marker: a failed write or sync of it answers its error and never latches, because the copy is only selected again.

  ## Messages from another version

  For the same reason, a message this server has no clause for never takes it down: during a rolling
  upgrade a newer primary can push a replication message an older follower does not know. An unknown
  cast or info message is counted and dropped, and an unknown call is answered `{:error, :unknown_call}`
  (see `Malachi.UnexpectedMessage`). Dropping a push does not ack it, so the batch it carried waits for
  the replication timeout on the primary; keeping a new shape from being sent before every replica
  understands it is not this server's job: the push that carries frames is sent for a batch segment, which exists
  only once the cluster flag `:batch_format` was on, and for a record one only once `:verbatim_replication` is on.
  Either takes every node listed in `MALACHI_LOG_NODES` advertising it.

  A caller that asks a newer question of an older server can fall back on that answer instead. The sealed-copy
  integrity probe does: an older replica answers `stored_bytes_of/4` with `{:error, :unknown_call}`, and
  `Malachi.Cluster.SelfHealing` asks it one segment at a time with `stored_bytes/3`, as every release before
  the batched call did.

  ## The two pushes

  With the cluster flag `:verbatim_replication` off, the push of a record segment carries the records and each
  follower encodes them again. With it on, and for a batch segment always, a push carries the frames the primary wrote (`t:Malachi.Log.FrameRun.run/0`), and a follower
  verifies them and writes the same bytes. A run that does not verify is refused with `{:error, :bad_frames}`,
  nothing of it is written, the copy stays in service, and the follower catches up from the primary.
  """

  use GenServer

  import Malachi.Log.FrameRun, only: [is_run: 1]

  require Logger
  require OpenTelemetry.Tracer, as: Tracer

  alias Malachi.Cluster.Catchup
  alias Malachi.Cluster.ReplicaIdentity
  alias Malachi.Cluster.ReplicaTracker
  alias Malachi.I18n
  alias Malachi.Log
  alias Malachi.Log.Expiry
  alias Malachi.Log.FrameRun
  alias Malachi.Log.Frames
  alias Malachi.Storage.Descriptors
  alias Malachi.Storage.Directory
  alias Malachi.Storage.FormatMarker
  alias Malachi.Storage.Layout
  alias Malachi.Storage.SegmentStore
  alias Malachi.Telemetry
  alias Malachi.UnexpectedMessage
  alias OpenTelemetry.Ctx

  @follow_timeout 5_000
  # Max unacked replica-append batches in flight per segment (the NorthGuard replication window; static
  # in this slice, a follower-advertised dynamic window is a later protocol evolution).
  @default_replication_window 32
  # Group-commit time trigger under replication (NorthGuard fsyncs every 10ms / 20k records / 10MB; the
  # count and size triggers already live in the store, this is the time one).
  @default_gc_interval_ms 10
  # How much of a segment one `read_frames/5` reads, unless one frame is larger. Each one is read and verified
  # inside this server, which serves nothing else meanwhile.
  @read_frames_bytes 262_144

  @typep reply_target :: {:call, GenServer.from()} | {:notify, pid(), term()}
  @typep batch :: %{
           ref: reference(),
           reply: reply_target(),
           last: non_neg_integer(),
           count: pos_integer(),
           timer: reference()
         }

  # The one measurement or release of a copy latched for its damaged tail that runs at a time on this server
  # (`measure_damaged/3`, `release_damaged/5`), and what each that finished answered, with the identity of the
  # files it read.
  @typep damaged_work :: %{
           running: nil | %{monitor: reference(), segment_id: term(), kind: :measure | :release, stale?: boolean()},
           done: %{term() => {:measure | :release, term(), term()}},
           released: MapSet.t()
         }

  @typep state :: %{
           ref: term(),
           directory: Path.t(),
           log_opts: keyword(),
           logs: %{term() => Log.t()},
           trackers: %{term() => ReplicaTracker.t()},
           catching_up: MapSet.t(),
           catchup_monitors: %{reference() => term()},
           follow_timeout: pos_integer(),
           replication_window: pos_integer(),
           inflight: %{term() => [batch()]},
           pending: %{term() => :queue.queue()},
           committed: %{term() => non_neg_integer()},
           identity: Malachi.Cluster.ReplicaIdentity.t(),
           opened_ends: %{term() => non_neg_integer()},
           group_commit: boolean(),
           gc_interval: pos_integer(),
           gc_timer: reference() | nil,
           verbatim: (Malachi.Log.Frames.format() -> boolean()),
           pending_acks: %{{term(), term()} => non_neg_integer()},
           failed: %{term() => term()},
           damaged_logs: %{term() => Log.t()},
           damaged_work: damaged_work(),
           lost_unflushed: %{term() => term()},
           unexpected_shapes: UnexpectedMessage.seen()
         }

  @doc """
  Starts a replication server.

  ## Options
    * `:name` (optional) - the broker reference this server is registered under and known by in
      replica sets. When omitted, the server is unregistered and its reference is its pid.
    * `:directory` (required) - where replicated segment logs are stored.
    * `:follow_timeout` - ms a parked replicate waits for its quorum before `:no_quorum` (default 5000).
    * `:replication_window` - max unacked replica-append batches in flight per segment (default 32).
    * `:group_commit` - coalesce fsyncs under replication (NorthGuard: fsync on every replica by
      time/count/size triggers, before the produce ack). Default false (fsync per batch).
    * `:group_commit_interval_ms` - the time trigger for that coalescing (default 10).
    * `:verbatim` - `(format -> boolean)`, whether pushes to a segment of that format, and the catch-up a push
      triggers, carry the frames the primary wrote, byte for byte, rather than the records. Asked once per push
      and once per catch-up (default `Malachi.Cluster.Catchup.verbatim?/1`).
    * `:min_heap_size` - the server process's minimum heap, in words. Defaults to the `:malachi`
      application's `:replication_min_heap_size`, and to 0 (the VM's own default) when that is unset.
    * any remaining options are forwarded to each segment's `Malachi.Log`.
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    gen_server_opts =
      case Keyword.fetch(opts, :name) do
        {:ok, name} -> [name: name]
        :error -> []
      end

    min_heap_size =
      Keyword.get_lazy(opts, :min_heap_size, fn -> Application.get_env(:malachi, :replication_min_heap_size) || 0 end)

    GenServer.start_link(__MODULE__, opts, with_min_heap_size(gen_server_opts, min_heap_size))
  end

  # Every produce hands this process a whole batch to encode, index and write, so at the VM's default heap
  # size its young generation fills and is collected several times per batch. Measured on Linux with
  # benchmark/throughput_1m.exs (batches of 1000 x 100B): 3.6 minor collections per batch at the default, 1.7
  # with a floor of 256K words (2MB), and no fewer at 512K, 1M or 2M words.
  #
  # The heap used to get most of that floor by accident. A produce roll that sealed only the metadata left
  # every rolled segment's store open here, index and all, and that live data kept the heap large; once the
  # roll fenced and sealed the segment for real, the store was released, the heap shrank back, and the
  # collections came back with it, which the end-to-end A/B for #153 measured as a slower produce p50.
  defp with_min_heap_size(gen_server_opts, 0), do: gen_server_opts

  defp with_min_heap_size(gen_server_opts, words) when is_integer(words) and words > 0,
    do: Keyword.put(gen_server_opts, :spawn_opt, min_heap_size: words)

  @doc """
  Replicates `records` for `segment_id` across `replica_set`, called on the primary (the first
  broker of the set). `base_offset` is the segment's first offset; it is used only when the
  segment's log is opened for the first time, so a segment's offsets continue its range
  (`start_offset, start_offset + 1, ...`) rather than restarting at zero.

  Returns `{:ok, last_offset}` once a quorum has the batch durably, `{:error, :no_quorum}` if too
  few replicas acked, `{:error, :not_primary}` if this server is not the set's primary,
  `{:error, :empty}` for an empty batch, `{:error, {:sealed, end_offset}}` for a fenced segment, or
  `{:error, {:storage, reason}}` when this server's copy failed (see "Storage failures").
  """
  @spec replicate(term(), term(), [term()], non_neg_integer(), [Malachi.Log.Record.t()], Malachi.Log.Frames.format()) ::
          {:ok, non_neg_integer()}
          | {:error,
             :no_quorum
             | :not_primary
             | :empty
             | :empty_replica_set
             | :unreachable
             | {:sealed, non_neg_integer()}
             | {:storage, term()}}
  def replicate(primary, segment_id, replica_set, base_offset, records, format \\ :record) do
    # Carry the caller's trace context (the broker produce span, possibly on another node) so the quorum
    # replication becomes a child span: distributed tracing across the produce -> replication hop.
    GenServer.call(
      primary,
      with_format({:replicate, segment_id, replica_set, base_offset, records}, format, Ctx.get_current()),
      @follow_timeout + 10_000
    )
  catch
    # A dead/unreachable primary must not crash the caller; surface it as an error to handle.
    :exit, _reason -> {:error, :unreachable}
  end

  @doc """
  Fire-and-forget variant of `replicate/5` for a frontend that must never block its loop on
  replication (the NorthGuard end-to-end pipelined produce): same semantics and quorum rules, but the
  result is DELIVERED as a message `{:replicate_result, tag, {:ok, last} | {:error, reason}}` to
  `notify_pid` instead of a call reply. The caller owns retry/timeout policy for a lost cast (an
  unreachable primary never answers), typically with its own safety timer.
  """
  @spec replicate_async(
          term(),
          term(),
          [term()],
          non_neg_integer(),
          [Malachi.Log.Record.t()],
          pid(),
          term(),
          Malachi.Log.Frames.format()
        ) :: :ok
  def replicate_async(primary, segment_id, replica_set, base_offset, records, notify_pid, tag, format \\ :record) do
    # Same trace propagation as replicate/5: the broker produce span becomes this commit's parent.
    GenServer.cast(
      primary,
      with_format(
        {:replicate_async, segment_id, replica_set, base_offset, records},
        format,
        [{notify_pid, tag}, Ctx.get_current()]
      )
    )
  end

  @doc """
  Group-commit append: buffers `records` for `segment_id` on the primary WITHOUT fsyncing, returning
  `{:ok, last_offset}` as soon as they are in the buffer. Durability comes from a later `flush/1`,
  which coalesces the fsyncs of many appends into one. Single-broker (rf=1) only: it does no follower
  fan-out, so the caller must use `replicate/5` when the replica set has followers. Same offset and
  return contract as `replicate/5`, so the two are interchangeable as the broker's write function.
  """
  @spec append(term(), term(), [term()], non_neg_integer(), [Malachi.Log.Record.t()], Malachi.Log.Frames.format()) ::
          {:ok, non_neg_integer()} | {:error, :not_primary | :empty | :empty_replica_set | term()}
  def append(primary, segment_id, replica_set, base_offset, records, format \\ :record) do
    GenServer.call(primary, with_format({:append, segment_id, replica_set, base_offset, records}, format, []))
  end

  @doc """
  Fsyncs every segment on this server that has buffered (un-synced) records, making all prior
  `append/5`s durable in one pass. This is the flush half of group commit.

  Returns `:ok` only when every record appended since the previous flush is durable. Otherwise it
  returns `{:error, [{segment_id, reason}]}` naming each segment whose buffered records were lost to a
  storage failure, whether that failure happened in this flush or earlier, between the append and it:
  either way the append was already answered `{:ok, last}`, and a caller that acks on this reply must
  not ack those records.
  """
  @spec flush(term()) :: :ok | {:error, [{term(), term()}]}
  def flush(ref) do
    GenServer.call(ref, :flush)
  end

  @doc """
  Reads up to `max_records` records of `segment_id` stored on this server, from `offset`.

  A server that is down or on an unreachable node answers `{:error, :unreachable}` rather than exiting
  the caller. The caller is the broker loop serving a consumer, and letting it exit would take the
  whole node's reads down with the one segment whose primary went away.

  `timeout` (5 seconds by default) bounds the wait. A call that runs past it answers `{:error, :unreachable}`
  too, the same answer a server that is down gives, so a caller that passes a short timeout must not read
  that answer as proof the replica is gone: a slow but live server gives it as well.
  """
  @spec read(term(), term(), non_neg_integer(), pos_integer(), timeout()) ::
          {:ok, [Malachi.Log.Record.t()]} | :eof | {:error, term()}
  def read(ref, segment_id, offset, max_records, timeout \\ 5_000) do
    GenServer.call(ref, {:read, segment_id, offset, max_records}, timeout)
  catch
    :exit, _reason -> {:error, :unreachable}
  end

  @doc """
  Reads committed frames of `segment_id` as this server stores them, whole ones from `offset` and none past
  `to_offset`, about #{div(@read_frames_bytes, 1024)} KiB at a time and always at least one: the answers of
  `c:Malachi.Storage.SegmentStore.read_frames/4`. This is how another replica copies the segment byte for byte;
  consumers use `read/5`. A gap or damage is only reported: it never takes the copy out of service, since this
  server cannot tell whether the segment still has a better one.
  """
  @spec read_frames(term(), term(), non_neg_integer(), non_neg_integer(), timeout()) ::
          {:ok, FrameRun.run()} | :eof | {:inside, non_neg_integer()} | {:error, term()}
  def read_frames(ref, segment_id, offset, to_offset, timeout \\ 5_000) do
    GenServer.call(ref, {:read_frames, segment_id, offset, to_offset}, timeout)
  catch
    :exit, _reason -> {:error, :unreachable}
  end

  @doc """
  The data directory of the server `ref`, as a replica set names it, when it runs on this node: for a reader of its
  sealed files (`Malachi.Log.SealedReader`). Answered from what the server published as it started, without asking it.
  """
  @spec directory(term()) :: {:ok, Path.t()} | :error
  def directory({name, server_node}) when is_atom(name) and server_node == node(), do: published_directory(name)
  def directory(ref) when is_atom(ref) or is_pid(ref), do: published_directory(ref)
  def directory(_on_another_node), do: :error

  defp published_directory(key) do
    case :persistent_term.get({__MODULE__, :directory, key}, nil) do
      nil -> :error
      directory -> {:ok, directory}
    end
  end

  @doc """
  Reads committed frames of `segment_id` for a consumer, as this server stores them: the answers of
  `c:Malachi.Storage.SegmentStore.read_batches/4`, at most #{div(@read_frames_bytes, 1024)} KiB at a time unless the
  first frame is larger. The records are decoded by the caller (`Malachi.Broker.StoredRead`), not in this process,
  which also serves the writes of every segment. As `read_frames/5`, damage is only reported. A server of a release
  without this call answers `{:error, :unknown_call}`.
  """
  @spec read_batches(term(), term(), non_neg_integer(), pos_integer(), SegmentStore.read_limits(), timeout()) ::
          {:ok, FrameRun.run()} | :eof | {:large_frame, pos_integer()} | {:error, term()}
  def read_batches(ref, segment_id, offset, max_records, limits, timeout \\ 5_000) do
    GenServer.call(ref, {:read_batches, segment_id, offset, max_records, limits}, timeout)
  catch
    :exit, _reason -> {:error, :unreachable}
  end

  @doc """
  Deletes `segment_id`'s stored data from this server (used by retention once the control plane has
  dropped the segment). Idempotent. Deleting an unknown or already-removed segment is `:ok`, and it
  also clears any on-disk files left after a restart when the log was not reopened.

  A server that is down or on an unreachable node answers `{:error, :unreachable}` rather than exiting
  the caller, like `read/4`: retention's periodic sweep must survive a replica that is not there. It
  says so rather than answering `:ok` because the difference is a directory that stayed on that
  replica's disk with no control-plane metadata left to name it, which is what
  `Malachi.Retention.OrphanSweeper` exists to reclaim and what an operator watching the sweep needs to
  see. The caller cannot retry it either: once the control plane has dropped the segment, no later
  sweep returns that id.
  """
  @spec delete(term(), term()) :: :ok | {:error, :unreachable}
  def delete(ref, segment_id) do
    GenServer.call(ref, {:delete, segment_id})
  catch
    :exit, _reason -> {:error, :unreachable}
  end

  @doc """
  Latches `segment_id`'s copy on this server as failed, for `reason`, exactly as a storage failure on the copy
  does: reads and writes are refused, `failed_segments/3` reports it, and healing replaces the copy. The scrubber
  uses it when a copy it rebuilt cannot be fenced: a copy that is not sealed must not stay in service.
  """
  @spec fail_copy(term(), term(), term(), timeout()) :: :ok | {:error, :unreachable}
  def fail_copy(ref, segment_id, reason, timeout \\ 5_000) do
    GenServer.call(ref, {:fail_copy, segment_id, reason}, timeout)
  catch
    :exit, _reason -> {:error, :unreachable}
  end

  @doc """
  Deletes one directory under this server's data directory by NAME, closing the log it holds if this
  server has it open.

  What `Malachi.Retention.OrphanSweeper` calls, and the reason it exists: the mapping from a segment id
  to its directory is one-way (`Malachi.Storage.Layout`), so a directory the control plane no longer
  names cannot be turned back into a segment id to pass to `delete/2`. Routing the removal through this
  server anyway is what keeps one owner of the files: a directory that looks orphaned may still have an
  open handle here, and removing it behind this server's back would leave that log writing into an
  unlinked inode. The caller decides WHETHER a directory should go; this decides HOW.

  `name` must be a single path segment. Anything with a separator or a parent reference is refused
  rather than joined, because a name that escapes the data directory is not something to act on even
  when it came from a listing of that directory.

  Answers `:ok`, `{:error, :invalid_name}`, or `{:error, :unreachable}` when this server is not there.
  """
  @spec delete_directory(term(), String.t(), timeout()) :: :ok | {:error, term()}
  def delete_directory(ref, name, timeout \\ 5_000) do
    GenServer.call(ref, {:delete_directory, name}, timeout)
  catch
    :exit, _reason -> {:error, :unreachable}
  end

  @doc """
  Appends a replicated batch of `segment_id` to this server (the follower side). `expected_first`
  is the offset the batch must start at: it must equal this server's current end for the segment
  (or the segment's base when it is opened here for the first time). Returns `{:ok, last_offset}`
  or `{:error, :out_of_sync}` if this server is behind.

  This is the **directed** append, used by `Malachi.Cluster.Catchup` to copy a span into a target
  replica. The primary's own fan-out does not come through here: it pushes `:replica_append` casts
  from its loop, which is what keeps the pipeline per-pair FIFO. A batch that arrives here never
  triggers a catch-up, since the caller is already driving one.

  `{:error, :unreachable}` when the target cannot be called (a server that is not running, its node
  restarting, or a call that times out), as `read/4` answers: the caller is a healing pass, and the exit
  would take it down with the copy.
  """
  @spec follow(term(), term(), non_neg_integer(), [Malachi.Log.Record.t()], Malachi.Log.Frames.format()) ::
          {:ok, non_neg_integer()} | {:error, :out_of_sync | :unreachable | {:storage, term()}}
  def follow(ref, segment_id, expected_first, records, format \\ :record) do
    GenServer.call(ref, with_format({:follow, segment_id, expected_first, records}, format, []))
  catch
    :exit, _reason -> {:error, :unreachable}
  end

  @doc """
  Moves this replica's end for `segment_id` from `from` to `to`, past a stretch of offsets the segment's seal
  declared lost (`Malachi.Log.skip_to/2`): the copy's next file starts at `to`, so a copy of a segment with a hole
  holds the records on both sides of it. Only from exactly this replica's end, as `follow/5` appends, and
  idempotent once the end is `to`: `{:ok, to}`, or `{:error, :out_of_sync}` at any other end.

  `Malachi.Cluster.Catchup` calls it with a stretch the control plane recorded, never one inferred from the
  source: a batch's base offset is outside its checksum, so a gap in what a source hands out proves nothing.
  """
  @spec follow_past(term(), term(), non_neg_integer(), non_neg_integer(), Malachi.Log.Frames.format()) ::
          {:ok, non_neg_integer()} | {:error, term()}
  def follow_past(ref, segment_id, from, to, format \\ :record) do
    GenServer.call(ref, {:follow_past, segment_id, from, to, format})
  catch
    :exit, _reason -> {:error, :unreachable}
  end

  @doc """
  Like `follow/5`, for frames: writes `run` byte for byte once everything it claims verifies, and only when it
  starts exactly at this replica's end. A run that does not verify answers `{:error, :bad_frames}`, with nothing
  written and the copy still in service. A fenced copy takes it, as it takes `follow/5`, because repair must be
  able to fill one; the caller bounds what it copies by the sealed end.
  """
  @spec follow_frames(term(), term(), FrameRun.run(), timeout()) :: {:ok, non_neg_integer()} | {:error, term()}
  def follow_frames(ref, segment_id, run, timeout \\ 5_000) do
    GenServer.call(ref, {:follow_frames, segment_id, run}, timeout)
  catch
    :exit, _reason -> {:error, :unreachable}
  end

  @doc """
  This server's next offset for `segment_id`, or `:empty` if it stores none of it yet. `timeout`
  bounds the call: pollers (the broker's periodic range-state refresh) pass a short one so an
  unreachable replica cannot block their loop for the default five seconds.
  """
  @spec end_offset(term(), term(), timeout()) :: non_neg_integer() | :empty
  def end_offset(ref, segment_id, timeout \\ 5_000) do
    GenServer.call(ref, {:end_offset, segment_id}, timeout)
  end

  @doc """
  Where this server's copy of each of `segment_ids` ends, as `{:ok, %{segment_id => end}}`: the next offset of a copy
  that is open and takes writes, `:fenced` or `:failed` for one that does not, and `:unopened` for one this server has
  not touched since it started, whether or not it holds any of it on disk.

  Read-only and free of disk access: the heal pass asks it about every active segment it holds on every tick, to find
  a follower that fell behind (`Malachi.Cluster.StalledFollower`).
  """
  @spec copy_ends(term(), [term()], timeout()) ::
          {:ok, %{optional(term()) => Malachi.Cluster.StalledFollower.copy_end()}} | {:error, term()}
  def copy_ends(ref, segment_ids, timeout \\ 5_000) do
    GenServer.call(ref, {:copy_ends, segment_ids}, timeout)
  catch
    :exit, _reason -> {:error, :unreachable}
  end

  @doc """
  Asks this server to bring its copy of an active segment up to where `source` ends: the catch-up a push past the
  copy's end starts, without the push. `base_offset` and `format` are the segment's, for a copy that does not exist yet.

  Answers at once. The copy runs in the background, one at a time per segment, and leaves a fenced or a failed copy
  alone.
  """
  @spec catch_up(term(), term(), non_neg_integer(), term(), Malachi.Log.Frames.format()) :: :ok
  def catch_up(ref, segment_id, base_offset, source, format),
    do: GenServer.cast(ref, {:catch_up, segment_id, base_offset, source, format})

  @doc """
  The on-disk byte size this server stores for `segment_id`: the sum of its segment files' sizes,
  read without opening the log (no descriptors, no state change), so it is cheap enough to poll.
  0 when nothing is stored. A segment that failed in storage answers the storage error instead. A **sealed**
  segment whose stored bytes fall short of the metadata's sealed `byte_size` has lost data on this replica.
  Only meaningful for sealed segments; an active segment's file legitimately trails its in-memory log by the
  unflushed buffer.

  This is the question for ONE segment. The sealed-copy integrity probe (`Malachi.Cluster.SelfHealing`) asks
  `stored_bytes_of/4` instead, and comes back here only for a replica too old to know that call.
  """
  @spec stored_bytes(term(), term(), timeout()) :: non_neg_integer() | {:error, term()}
  def stored_bytes(ref, segment_id, timeout \\ 5_000) do
    GenServer.call(ref, {:stored_bytes, segment_id}, timeout)
  end

  @doc """
  `stored_bytes/3` for the segments in `segment_ids`, in one call, measured in order until `budget_ms` is spent.
  Answers `{:ok, measured, unmeasured}`: `measured` maps each id it reached to the answer `stored_bytes/3` would
  give, so a segment this server does not hold answers 0 and one that failed in storage answers its storage
  error, and an error on one segment does not fail the others. `unmeasured` lists, in order, the ids the
  budget left for another call. At least one id is measured on every call, so asking again for `unmeasured`
  always makes progress.

  The first stage of the sealed-copy integrity probe (`Malachi.Cluster.SelfHealing`), which asks each replica
  about every healthy sealed segment it holds on every pass. Batched for the same reason as
  `failed_segments/3`: one call per replica per chunk of segments rather than one per segment per replica, so a
  replica that does not answer costs the pass one timeout rather than one per segment it holds.

  Each segment is measured inside this server, which serves nothing else meanwhile, and the budget is what keeps
  one call from holding it. Measuring a copy is a stat once its logical size is cached, and a scan of the whole
  file until then: a batch copy just backfilled to a follower, whose store never sealed it, costs about 200 to
  300 ms per 64 MiB on Linux. Without the budget a call over many such copies would hold the server for all of
  them in a row; with it, a call holds the server for the budget plus at most one measurement, which is the most
  a per-segment `stored_bytes/3` held it for.

  A dead or unreachable server answers `{:error, :unreachable}` rather than exiting the caller. A server too
  old to know this call answers `{:error, :unknown_call}` (see "Messages from another version").
  """
  @spec stored_bytes_of(term(), [term()], timeout(), non_neg_integer()) ::
          {:ok, %{optional(term()) => non_neg_integer() | {:error, term()}}, [term()]} | {:error, term()}
  def stored_bytes_of(ref, segment_ids, timeout \\ 5_000, budget_ms \\ 100) do
    GenServer.call(ref, {:stored_bytes_of, segment_ids, budget_ms}, timeout)
  catch
    :exit, _reason -> {:error, :unreachable}
  end

  @typedoc "What `seal_evidence/4` answers of one copy."
  @type seal_evidence :: {:ok, Malachi.Cluster.BlockedRange.copy()} | :missing | {:error, term()}

  @doc """
  What this server's copies of `segments` (each `{segment_id, base_offset}`) say about where a blocked segment may
  be sealed (`Malachi.Cluster.BlockedRange`), as `{:ok, evidence, unmeasured}`. Nothing is fenced.

  Two things set it apart from `durable_stats/4`. A copy with no file on disk is `:missing` and stays so: seating an
  empty log at the segment's base would make a replaced disk look like a copy that ends where the segment starts.
  And each copy says which of its records this process may have acknowledged, or found on disk when it opened the
  log and so cannot speak for: nothing at or past its `floor` was acknowledged, provided this server is the
  segment's primary. The floor of a follower says nothing. And it carries the server's `identity`
  (`Malachi.Cluster.ReplicaIdentity`), which says whether it is still the process the segment was opened with.

  Batched, with the budget and the unmeasured rest of `stored_bytes_of/4` and for the same reason: opening a copy
  this process has not touched yet scans its file.
  """
  @spec seal_evidence(term(), [{term(), non_neg_integer()}], timeout(), non_neg_integer()) ::
          {:ok, %{optional(term()) => seal_evidence()}, [term()]} | {:error, term()}
  def seal_evidence(ref, segments, timeout \\ 5_000, budget_ms \\ 100) do
    GenServer.call(ref, {:seal_evidence, segments, budget_ms}, timeout)
  catch
    :exit, _reason -> {:error, :unreachable}
  end

  @doc """
  Records, durably, that this server's copy of `segment_id` is settled. The caller has already checked that the
  copy holds exactly the records its seal names and measures above the recorded `byte_size`. This server does not
  read the seal, so it writes the marker it is asked for and the check stays with the caller. The integrity probe
  then stops selecting the copy, so one whose only divergence is a size the metadata can never correct is settled
  once, not on every pass.

  Answers `:ok` once the marker is on disk and its directory entry is synced. An error reply means the marker is not
  known to be durable. A failed write removes the marker only when this call created it, and leaves the copy
  selected again, which is the level-triggered retry. An earlier marker stays in place. A marker that survives a
  failed sync stays until the segment's directory is removed, and the probe keeps skipping its copy, which is safe
  because the copy holds exactly its seal's records.
  """
  @spec confirm_settled(term(), term(), timeout()) :: :ok | {:error, term()}
  def confirm_settled(ref, segment_id, timeout \\ 5_000) do
    GenServer.call(ref, {:confirm_settled, segment_id}, timeout)
  catch
    # A replica that stops answering after its seal is not confirmed: the copy stays selected and the next pass retries.
    :exit, _reason -> {:error, :unreachable}
  end

  @doc """
  Whether `confirm_settled/3` has been recorded for this server's copy of `segment_id`. A single check that the
  segment's `SETTLED` file is a regular file: the probe asks it only for copies it already found above the recorded
  size. A latched segment answers `false`, since its marker is not read while it refuses every request.
  """
  @spec settled_confirmed?(term(), term(), timeout()) :: boolean()
  def settled_confirmed?(ref, segment_id, timeout \\ 5_000) do
    GenServer.call(ref, {:settled_confirmed, segment_id}, timeout)
  catch
    # A server that does not answer is not confirmed: the copy stays selected and the next pass asks again.
    :exit, _reason -> false
  end

  @doc """
  The durable end offset this server holds for `segment_id`, recovering the log from disk when it
  is not open yet. Unlike `end_offset/3` (which answers `:empty` for a segment that exists on disk
  but has not been touched since this server booted), this gives the true resume point after a
  restart, which is what a repair needs as its copy start. `base_offset` seats a missing or empty
  log at the segment's base. A copy that failed here answers `{:error, {:storage, reason}}`.
  """
  @spec durable_end(term(), term(), non_neg_integer(), timeout()) :: non_neg_integer() | {:error, term()}
  def durable_end(ref, segment_id, base_offset, timeout \\ 5_000) do
    GenServer.call(ref, {:durable_end, segment_id, base_offset}, timeout)
  end

  @doc """
  What this server durably holds for `segment_id`, as `{end_offset, byte_size}`, WITHOUT fencing it.

  The measuring half of `seal/4`, kept separate because the two answer different questions and only one
  of them has consequences. A failover pass has to learn what its replicas hold before it knows whether
  enough answered to seal (`Malachi.Cluster.Failover.seal_quorum/1`), and fencing to find that out would
  close replicas of a segment the pass then declines to seal: a fence has no inverse, so those replicas
  keep refusing writes after their primary returns, and every later write needs its quorum without them.
  So the pass measures first with this, and fences with `seal/4` only once it knows it is going to seal.

  Flushes before answering, for the same reason `seal/4` does: a log's next offset counts buffered
  records while the store serves only committed ones, so an unflushed answer describes records a read
  cannot return. `base_offset` seats a missing or empty log at the segment's base.
  """
  @spec durable_stats(term(), term(), non_neg_integer(), timeout()) ::
          {:ok, non_neg_integer(), Malachi.Metadata.sizes()} | {:error, term()}
  def durable_stats(ref, segment_id, base_offset, timeout \\ 5_000) do
    GenServer.call(ref, {:durable_stats, segment_id, base_offset}, timeout)
  catch
    :exit, _reason -> {:error, :unreachable}
  end

  @doc """
  Seals `segment_id` on this server and reports what it durably holds: `{:ok, end_offset, byte_size}`.

  The write fence. After it returns, `replicate/5`, `replicate_async/7` and `append/5` are all refused
  here with `{:error, {:sealed, end_offset}}`, and again after a restart, so the segment's log can never
  grow past the offset reported. That is what lets a caller RECORD the returned end as the sealed length
  instead of measuring one beside it: the length becomes a consequence of closing the segment rather
  than a number racing it.

  The primary's `:replica_append` fan-out is refused as well, but it answers `{:error, :sealed}` WITHOUT
  the end offset. The primary discards an ack's error reason and only stops counting that replica toward
  the quorum, so an offset nobody reads would be one more message shape to keep in step across a rolling
  upgrade, for no reader.

  Idempotent and cheap on an already-fenced segment (no fsync, the same pair). `base_offset` seats a
  missing or empty log at the segment's base, so fencing a segment this server never stored succeeds at
  `{:ok, base_offset, 0}` and refuses a later stray append rather than silently accepting it. Reads
  (`read/4`) and repair (`follow/4`) still work on a fenced segment.

  A dead or unreachable server answers `{:error, :unreachable}` rather than exiting the caller, as
  `read/4` and `delete/2` already do: the caller is the broker loop, and letting it exit would take a
  node's writes down with one segment.
  """
  @spec seal(term(), term(), non_neg_integer(), timeout()) ::
          {:ok, non_neg_integer(), Malachi.Metadata.sizes()} | {:error, term()}
  def seal(ref, segment_id, base_offset, timeout \\ 5_000) do
    GenServer.call(ref, {:seal, segment_id, base_offset}, timeout)
  catch
    :exit, _reason -> {:error, :unreachable}
  end

  @doc """
  Brings `segment_id` down to `end_offset` and fences it there: `{:ok, end_offset, byte_size, dropped}`.

  The same fence as `seal/4`, for a copy whose disk disagrees with the control plane. A replica can
  come back holding records past the length its segment was sealed at (an old primary that wrote
  locally, lost quorum and rejoined after the seal landed on the others), and nothing else brings it
  back: the fence only stops a copy GROWING after the seal reached this server, and the sealed-copy
  integrity probe reports a copy that falls short, never one that runs past.

  For a SEALED segment only, and the length is the caller's, never this server's. A sealed length is
  immutable once the control plane records it (`Malachi.Metadata`), and the offsets above it already
  belong to the successor segment, so the recorded number is the one that decides and the bytes above
  it were never acknowledged to anyone. This server holds no control-plane state of its own and reads
  none; `Malachi.Cluster.SealedOverrun` is what knows the number and passes it in.

  Truncating comes first and fencing second, always. The reverse order leaves a copy fenced ABOVE the
  recorded length, which is the same defect wearing a marker, and the marker is what later passes use
  to skip a copy they have already settled.

  An `end_offset` at or above what this server holds trims nothing and fences as `seal/4` does: a copy
  that is SHORT of the recorded length is a different defect, repaired from a peer by
  `Malachi.Cluster.SelfHealing`, and repair still works on a fenced segment (`follow/4`).

  An `end_offset` below the base offset the caller passed answers `{:error, :below_base_offset}` without
  opening the log and without failing the copy. An `end_offset` below the log's real base is refused by the log,
  after the log is opened and flushed; that refusal does not fail the copy, though an error opening or flushing the
  log can. So is a cut of a log whose file declares lost stretches (`{:error, :declared_holes}`).
  Every storage error here takes the copy out of
  service, except a segment directory or seal marker that a read cannot list or stat. Those answer their reason and
  leave the copy in service, as opening does: bare on a log that is already open, as `{:storage, reason}` on one that
  has to be opened. A write or an fsync that fails on the directory latches like any other storage error, and so
  does a directory that cannot be opened to fsync. A coordinator that passed the wrong number must not cost a healthy
  replica.

  `dropped` is how many records the truncation removed, and it is why this answers a four-tuple where
  `seal/4` answers three. Settling a copy is overwhelmingly a no-op that only writes a marker, and one
  that actually drops a record is the defect this exists for happening in production. A caller that
  counted both the same way would bury the second in the first on the very first pass, which is the
  one pass that touches every copy in the cluster.
  """
  @spec seal_at(term(), term(), non_neg_integer(), non_neg_integer(), timeout()) ::
          {:ok, non_neg_integer(), Malachi.Metadata.sizes(), non_neg_integer()} | {:error, term()}
  def seal_at(ref, segment_id, base_offset, end_offset, timeout \\ 5_000) do
    GenServer.call(ref, {:seal_at, segment_id, base_offset, end_offset}, timeout)
  catch
    :exit, _reason -> {:error, :unreachable}
  end

  @typedoc """
  What a copy must hold for `seal_if/5` to fence it: exactly the end somebody saw, or, on a segment's primary, any
  end from there up of which nothing past the given one was acknowledged.
  """
  @type seal_condition :: {:exactly, non_neg_integer()} | {:down_to, non_neg_integer()}

  @doc """
  The segments whose copy this server has open with a file `Malachi.Log.seal/1` has not closed: the ones being written,
  and the followers' copies of segments sealed since, which no message tells a follower about
  (`Malachi.Cluster.Scrubber`).
  """
  @spec unsealed_segments(term(), timeout()) :: {:ok, [term()]} | {:error, term()}
  def unsealed_segments(ref, timeout \\ 5_000) do
    GenServer.call(ref, :unsealed_segments, timeout)
  catch
    :exit, _reason -> {:error, :unreachable}
  end

  @doc """
  Fences this server's copy of `segment_id` only while it still holds what `condition` says, comparing and closing in
  one call so no append can land in between: `{:ok, end_offset, sizes, dropped}`, or a refusal that fenced and cut
  nothing. For the seal an operator orders (`Malachi.Cluster.BlockedRange`), where a fence nobody can undo must not
  close a copy that is no longer the one the operator was shown, and for the copies the scrub seals once the control
  plane has sealed their segment (`Malachi.Cluster.Scrubber`), which it must not cut, nor create when they are gone.

    * `{:exactly, end_offset}` closes a copy that ends there;
    * `{:down_to, end_offset}` also takes a copy that ends past it, provided nothing at or past it was acknowledged
      by this process or found on disk when it opened the log (the `floor` of `seal_evidence/4`). Every batch waiting
      for its quorum that reaches past the cut is answered `{:error, {:sealed, end_offset}}` BEFORE its records go,
      so none is acknowledged after them. Only for a primary with followers: a follower acknowledges nothing, and a
      set of one acknowledges without recording how far.

  A copy that holds anything else answers `{:error, {:moved, end_offset}}`, and one with no file `{:error, :missing}`,
  leaving nothing on disk. Repeating the call on a copy it fenced answers the same end again. A server of a release
  that does not know the request answers `{:error, :unknown_call}`.
  """
  @spec seal_if(term(), term(), non_neg_integer(), seal_condition(), timeout()) ::
          {:ok, non_neg_integer(), Malachi.Metadata.sizes(), non_neg_integer()} | {:error, term()}
  def seal_if(ref, segment_id, base_offset, condition, timeout \\ 5_000) do
    GenServer.call(ref, {:seal_if, segment_id, base_offset, condition}, timeout)
  catch
    :exit, _reason -> {:error, :unreachable}
  end

  @doc """
  The same fence as `seal/4`, without waiting for it: the answer is DELIVERED to `notify_pid` as
  `{:seal_result, tag, {:ok, end_offset, byte_size} | {:error, reason}}`.

  For a caller that must not block its loop on a network call, which is the produce roll in
  `Malachi.BrokerServer`. A cast to a dead or unreachable server is simply never answered, so the caller
  owns the retry: sending the fence again is safe, since it is idempotent and answers the same numbers.
  """
  @spec seal_async(term(), term(), non_neg_integer(), pid(), term()) :: :ok
  def seal_async(ref, segment_id, base_offset, notify_pid, tag) do
    GenServer.cast(ref, {:seal_async, segment_id, base_offset, {notify_pid, tag}})
  end

  @doc """
  Which of `segments` this server has already FENCED, as `%{segment_id => {end_offset, byte_size}}`.
  Never fences anything: it reports a latch somebody else already closed.

  `segments` is a list of `{segment_id, base_offset}` pairs, batched into one call on purpose. The
  caller (`Malachi.Cluster.HealCoordinator`) asks about EVERY active segment on every pass, which is a
  different shape of question from `durable_stats/4`'s: that one is asked about a handful of failover
  candidates and pays an open plus a flush per segment, and paying that for every active segment of a
  cluster would put descriptors and I/O on a poll where there is none today.

  A fenced segment this server cannot measure for want of a file descriptor is absent too: the caller records the sizes
  it is given, once, and asks again on its next pass.

  A segment that is not fenced is simply absent from the answer and costs a map lookup, or a stat of the seal
  marker when this server has not opened it since booting (the same test `replicate/5` itself
  applies). Only the fenced ones, which is the rare case this exists to find, pay an open, and that open
  fsyncs the segment's directory before it believes the marker (`Malachi.Log.recover/2`), so a fenced answer
  is never built on a marker that a power failure could still take away.

  A dead or unreachable server answers `{:error, :unreachable}` rather than exiting the caller, as
  `durable_stats/4` and `seal/4` do: the caller is a coordinator loop that must survive a replica it
  cannot reach.
  """
  @spec fenced_segments(term(), [{term(), non_neg_integer()}], timeout()) ::
          {:ok, %{optional(term()) => {non_neg_integer(), Malachi.Metadata.sizes()}}} | {:error, term()}
  def fenced_segments(ref, segments, timeout \\ 5_000) do
    GenServer.call(ref, {:fenced_segments, segments}, timeout)
  catch
    :exit, _reason -> {:error, :unreachable}
  end

  @doc """
  Which of `segment_ids` have FAILED on this server (see "Storage failures"), as a `MapSet`.

  Read-only and free of disk access: it is a lookup in the failure latch, so a heal pass can ask every
  replica about every active segment it holds on each pass. A failed copy is one this server will never
  write again, which is what `Malachi.Cluster.Failover` needs to know to seal the segment elsewhere.

  A dead or unreachable server answers `{:error, :unreachable}` rather than exiting the caller.
  """
  @spec failed_segments(term(), [term()], timeout()) :: {:ok, MapSet.t()} | {:error, term()}
  def failed_segments(ref, segment_ids, timeout \\ 5_000) do
    GenServer.call(ref, {:failed_segments, segment_ids}, timeout)
  catch
    :exit, _reason -> {:error, :unreachable}
  end

  @doc """
  Why each of `segment_ids` that FAILED on this server failed, as `%{segment_id => reason}`: the same latch as
  `failed_segments/3`, with the reason it was latched for. Read-only and free of disk access.

  Kept beside `failed_segments/3` rather than replacing it, because that one's answer is what an older heal
  pass walks during a rolling upgrade. A caller that needs the reason (`:damaged_tail` is the one a repair or a
  seal can act on, where a failing disk is not) asks only about the ids that call already reported failed. A
  server that does not know the call answers `{:error, :unknown_call}`, and one that does not answer
  `{:error, :unreachable}`.
  """
  @spec failed_segment_reasons(term(), [term()], timeout()) :: {:ok, %{optional(term()) => term()}} | {:error, term()}
  def failed_segment_reasons(ref, segment_ids, timeout \\ 5_000) do
    GenServer.call(ref, {:failed_segment_reasons, segment_ids}, timeout)
  catch
    :exit, _reason -> {:error, :unreachable}
  end

  @doc """
  Measures this server's copy of `segment_id`, latched as failed for its damaged tail, through to the end of
  its files (`Malachi.Log.measure/2`): every offset it ever assigned and the stretches it lost. What a seal of
  a single-copy segment is built from (`Malachi.Cluster.RottedTail`).

  The measurement reads the whole log, so it runs outside the server's loop, one at a time on this server,
  and the call never waits on it: `:measuring` while it runs (or while another copy's work does), then
  `{:ok, measurement}` for as long as the files keep the identity they were measured with. A copy that is not
  latched for its damaged tail is `{:error, :not_damaged}`. A measurement the device failed is logged and not
  kept, so the next call measures again; any other answer is the files', and kept like a measurement.
  """
  @spec measure_damaged(term(), term(), timeout()) :: {:ok, map()} | :measuring | {:error, term()}
  def measure_damaged(ref, segment_id, timeout \\ 5_000) do
    GenServer.call(ref, {:measure_damaged, segment_id}, timeout)
  catch
    :exit, _reason -> {:error, :unreachable}
  end

  @doc """
  Releases this server's copy of `segment_id` once the control plane has sealed the segment with the
  stretches `lost` declared and `end_offset` as its end (`Malachi.Log.seal_over_holes/4`): the copy is sealed on
  disk across its holes, the latch for its damaged tail is cleared, and the next read opens it again, serving
  both sides of every hole.

  Run outside the loop like `measure_damaged/3`: `:releasing` while it runs, and `:ok` when it is done. A copy
  with no latch is opened once, as a read opens it, since a restart forgets every latch: one whose damage is
  still undeclared on disk (a crash cut its release short) is latched and released, and any other has nothing to
  release, which is remembered, so the call costs no disk access again. A copy latched for any other reason is the disk failing
  and answers `{:error, {:storage, reason}}`; a release whose device fails latches the copy for that failure,
  and the latch for the damaged tail is cleared only while it is still the reason. A copy whose files
  disagree with the seal (`{:error, :undeclared_damage}`, `{:error, :end_past_seal}`) is refused, said once,
  and answered that refusal without being measured again until its files change or it is deleted.
  """
  @spec release_damaged(term(), term(), Malachi.Log.Holes.t(), non_neg_integer(), timeout()) ::
          :ok | :releasing | {:error, term()}
  def release_damaged(ref, segment_id, lost, end_offset, timeout \\ 5_000) do
    GenServer.call(ref, {:release_damaged, segment_id, lost, end_offset}, timeout)
  catch
    :exit, _reason -> {:error, :unreachable}
  end

  # --- GenServer ---

  @impl true
  def init(opts) do
    # When unregistered, the server's reference is its own pid (set in replica sets by the caller). A
    # registered server's ref is `{name, node()}`: replica sets built for a cluster carry `{name, node}`
    # tuples (see `Malachi.Application.broker_refs/1`), and a bare-atom ref would never equal them, so
    # the primary check would reject every clustered produce with `:not_primary`.
    ref =
      case Keyword.get(opts, :name) do
        nil -> self()
        name -> {name, node()}
      end

    directory = Keyword.fetch!(opts, :directory)
    File.mkdir_p!(directory)
    :persistent_term.put({__MODULE__, :directory, Keyword.get(opts, :name) || self()}, directory)

    state = %{
      ref: ref,
      directory: directory,
      log_opts:
        Keyword.drop(opts, [
          :name,
          :directory,
          :follow_timeout,
          :replication_window,
          :group_commit,
          :group_commit_interval_ms,
          :verbatim,
          :min_heap_size,
          :format_marker_dir,
          :announce
        ]),
      # The data directory whose format marker must be raised before a batch segment's first byte is
      # written (`Malachi.Storage.FormatMarker`), or `nil` when nothing guards this directory (a test).
      format_marker_dir: Keyword.get(opts, :format_marker_dir),
      logs: %{},
      trackers: %{},
      catching_up: MapSet.new(),
      catchup_monitors: %{},
      # Pipelined replication (NorthGuard style). `inflight` holds the pushed-but-unresolved batches per
      # segment in offset order, each with its parked caller; `pending` queues batches past the window;
      # `committed` is the per-segment commit progress pushed to followers with each replica append.
      follow_timeout: Keyword.get(opts, :follow_timeout, @follow_timeout),
      replication_window: Keyword.get(opts, :replication_window, @default_replication_window),
      inflight: %{},
      pending: %{},
      committed: %{},
      # What tells the records this process may have acknowledged from the ones it cannot have (`seal_evidence/4`):
      # which process it is, and where each log it holds open ended when it opened it.
      identity: ReplicaIdentity.new(),
      opened_ends: %{},
      # Group commit under replication (NorthGuard: fsync on every replica, coalesced by time/count/size,
      # before the produce ack). With it on, appends buffer, the primary defers its own tracker ack and
      # each follower defers its cumulative durable ack to the next `:gc_flush` tick (`gc_interval`),
      # so many batches share one fsync per replica while the reply still waits for a durable quorum.
      group_commit: Keyword.get(opts, :group_commit, false),
      gc_interval: Keyword.get(opts, :group_commit_interval_ms, @default_gc_interval_ms),
      gc_timer: nil,
      # A server sends the new push only when this says so, and applies both shapes always, so the flag can be
      # seen by one node before another.
      verbatim: Keyword.get(opts, :verbatim, &Catchup.verbatim?/1),
      pending_acks: %{},
      # The failure latch (see "Storage failures"): segment => the reason its copy failed here.
      failed: %{},
      # The reader of each copy latched for a damaged tail that a read reopened (see `read_damaged/3`).
      damaged_logs: %{},
      # The measurement or release of a copy latched for its damaged tail (see `measure_damaged/3`).
      damaged_work: %{running: nil, done: %{}, released: MapSet.new()},
      # Segments that failed while holding buffered records, which `:flush` has to report because those
      # appends were already answered `{:ok, last}`. One entry per segment, cleared by the flush.
      lost_unflushed: %{},
      # The unknown message shapes already logged (see `Malachi.UnexpectedMessage`).
      unexpected_shapes: MapSet.new()
    }

    :ok = Keyword.get(opts, :announce, fn _identity -> :ok end).(state.identity)
    {:ok, state}
  end

  @impl true
  # The marker is written and synced before it is reported, so a crash after the reply cannot lose it.
  def handle_call({:confirm_settled, segment_id}, _from, state) do
    if Map.has_key?(state.failed, segment_id) do
      # A latched segment is refused on every request, as the moduledoc says: its marker is not written.
      {:reply, storage_error(state, segment_id), state}
    else
      confirm_marker(state, segment_id)
    end
  end

  def handle_call({:settled_confirmed, segment_id}, _from, state) do
    # A regular file, not any entry: a directory that happens to sit under the marker's name is not a confirmation.
    # A latched segment answers false: its marker is not read as a confirmation while it refuses every request.
    confirmed? =
      not Map.has_key?(state.failed, segment_id) and
        File.regular?(settled_marker_path(segment_directory(state.directory, segment_id)))

    {:reply, confirmed?, state}
  end

  # The shapes without a format are a record segment's (`with_format/3`).
  def handle_call({:replicate, segment_id, replica_set, base_offset, records, ctx}, from, state),
    do: handle_call({:replicate, segment_id, replica_set, base_offset, records, :record, ctx}, from, state)

  def handle_call({:append, segment_id, replica_set, base_offset, records}, from, state),
    do: handle_call({:append, segment_id, replica_set, base_offset, records, :record}, from, state)

  def handle_call({:follow, segment_id, expected_first, records}, from, state),
    do: handle_call({:follow, segment_id, expected_first, records, :record}, from, state)

  def handle_call({:replicate, _segment_id, _replica_set, _base_offset, [], _format, _ctx}, _from, state) do
    {:reply, {:error, :empty}, state}
  end

  def handle_call({:replicate, _segment_id, [], _base_offset, _records, _format, _ctx}, _from, state) do
    {:reply, {:error, :empty_replica_set}, state}
  end

  def handle_call({:replicate, segment_id, replica_set, base_offset, records, format, ctx}, from, state) do
    token = Ctx.attach(ctx)
    replica_set = Enum.map(replica_set, &canonical_ref/1)

    try do
      # The span covers the primary's local durable append; the follower fan-out completes
      # asynchronously (see the :replica_ack handler), so it is not inside this span.
      Tracer.with_span "malachi.replication.commit" do
        case write_refusal(state, segment_id, base_offset) do
          {:refuse, reply, state} ->
            {:reply, reply, state}

          :proceed when hd(replica_set) == state.ref ->
            case do_replicate(state, {:call, from}, segment_id, replica_set, base_offset, {records, format}) do
              {:done, result, state} -> {:reply, result, state}
              {:parked, state} -> {:noreply, state}
            end

          :proceed ->
            {:reply, {:error, :not_primary}, state}
        end
      end
    after
      Ctx.detach(token)
    end
  end

  def handle_call({:append, _segment_id, _replica_set, _base_offset, [], _format}, _from, state) do
    {:reply, {:error, :empty}, state}
  end

  def handle_call({:append, _segment_id, [], _base_offset, _records, _format}, _from, state) do
    {:reply, {:error, :empty_replica_set}, state}
  end

  def handle_call({:append, segment_id, replica_set, base_offset, records, format}, _from, state) do
    # Buffer only, no fsync (that is `:flush`). Single-broker: the primary is the sole replica, so there
    # is no follower fan-out here; the broker routes multi-replica sets through `:replicate` instead.
    replica_set = Enum.map(replica_set, &canonical_ref/1)

    case write_refusal(state, segment_id, base_offset) do
      {:refuse, reply, state} ->
        {:reply, reply, state}

      :proceed when hd(replica_set) == state.ref ->
        with {:ok, state, log} <- open_segment(state, segment_id, base_offset, format),
             {:ok, state, _first, last} <- write_records(state, segment_id, log, records, :buffered) do
          {:reply, {:ok, last}, state}
        else
          {:error, reason, state} -> {:reply, {:error, reason}, state}
        end

      :proceed ->
        {:reply, {:error, :not_primary}, state}
    end
  end

  def handle_call(:flush, _from, state) do
    # `sync_pending/1` fails every segment whose sync fails, and failing a segment that held buffered
    # records records the loss, so after it the losses are exactly what this flush must not call durable.
    state = sync_pending(state)

    reply = if state.lost_unflushed == %{}, do: :ok, else: {:error, Enum.sort(state.lost_unflushed)}
    {:reply, reply, %{state | lost_unflushed: %{}}}
  end

  def handle_call({:follow_past, segment_id, from, to, format}, _from, state) when to > from do
    case open_segment(state, segment_id, from, format) do
      {:ok, state, %Log{next_offset: ^to}} ->
        {:reply, {:ok, to}, state}

      {:ok, state, %Log{next_offset: ^from} = log} ->
        case run_log(state, segment_id, log, &Log.skip_to(&1, to)) do
          {:ok, state, _log} -> {:reply, {:ok, to}, state}
          {:error, reason, state} -> {:reply, {:error, reason}, state}
        end

      {:ok, state, _log_at_another_offset} ->
        {:reply, {:error, :out_of_sync}, state}

      {:error, reason, state} ->
        {:reply, {:error, reason}, state}
    end
  end

  def handle_call({:follow, segment_id, expected_first, records, format}, _from, state) do
    # A fresh log opens exactly where this batch starts: the caller (Catchup) copies a span it chose,
    # so there is no earlier gap for this replica to backfill. The primary's fan-out, which does have
    # to seat a new replica at the segment's base, comes in through :replica_append instead.
    case open_segment(state, segment_id, expected_first, format) do
      {:ok, state, %Log{next_offset: ^expected_first} = log} ->
        case write_records(state, segment_id, log, records, :durable) do
          {:ok, state, _first, last} -> {:reply, {:ok, last}, state}
          {:error, reason, state} -> {:reply, {:error, reason}, state}
        end

      {:ok, state, _log_at_another_offset} ->
        {:reply, {:error, :out_of_sync}, state}

      {:error, reason, state} ->
        {:reply, {:error, reason}, state}
    end
  end

  # A refusal decided before the segment is opened, for the reason given at `:replica_append_frames`.
  def handle_call({:follow_frames, segment_id, run}, _from, state) when is_run(run) do
    with :ok <- magic_agrees(run),
         {:ok, state, %Log{next_offset: next_offset} = log} when next_offset == run.first <-
           open_segment(state, segment_id, run.first, run.format),
         {:ok, state, _first, last} <- write_payload(state, segment_id, log, {:frames, run}, :durable) do
      {:reply, {:ok, last}, state}
    else
      {:bad_frames, reason} ->
        warn_bad_frames(segment_id, run, reason)
        {:reply, {:error, :bad_frames}, state}

      {:ok, state, _log_at_another_offset} ->
        {:reply, {:error, :out_of_sync}, state}

      {:error, reason, state} ->
        {:reply, {:error, reason}, state}
    end
  end

  def handle_call({:follow_frames, _segment_id, _not_a_run}, _from, state), do: {:reply, {:error, :bad_frames}, state}

  def handle_call({:read, segment_id, offset, max_records}, _from, state),
    do: read_segment(state, segment_id, &Log.read(&1, offset, max_records))

  def handle_call({:read_frames, segment_id, offset, to_offset}, _from, state)
      when is_integer(offset) and is_integer(to_offset),
      do: read_segment(state, segment_id, &Log.read_frames(&1, offset, to_offset, @read_frames_bytes))

  def handle_call(
        {:read_batches, segment_id, offset, max_records, %{max_bytes: _, max_frame: _} = limits},
        _from,
        state
      )
      when is_integer(offset) and is_integer(max_records) and max_records > 0 do
    limits = %{limits | max_bytes: min(limits.max_bytes, @read_frames_bytes)}
    read_segment(state, segment_id, &Log.read_batches(&1, offset, max_records, limits))
  end

  def handle_call({:fail_copy, segment_id, reason}, _from, state) do
    {:reply, :ok, fail_segment(state, segment_id, reason)}
  end

  def handle_call({:delete, segment_id}, _from, state) do
    # Deleting clears the failure latch too: the copy is gone, and a segment that comes back under this id later is a
    # new copy with nothing wrong with it.
    state = %{
      close_damaged(state, segment_id)
      | failed: Map.delete(state.failed, segment_id),
        lost_unflushed: Map.delete(state.lost_unflushed, segment_id),
        opened_ends: Map.delete(state.opened_ends, segment_id),
        damaged_work: forget_damaged_work(state.damaged_work, &(&1 == segment_id))
    }

    case Map.pop(state.logs, segment_id) do
      # Open here: close and drop its whole directory.
      {%Log{} = log, logs} ->
        :ok = Log.delete(log)
        {:reply, :ok, %{state | logs: logs}}

      # Not open (never replicated here, or not reopened after a restart, or failed): clear any files.
      {nil, logs} ->
        _ = File.rm_rf(segment_directory(state.directory, segment_id))
        {:reply, :ok, %{state | logs: logs}}
    end
  end

  def handle_call({:delete_directory, name}, _from, state) do
    if safe_name?(name) do
      {:reply, drop_directory(state, name), forget_directory(state, name)}
    else
      {:reply, {:error, :invalid_name}, state}
    end
  end

  def handle_call({:end_offset, segment_id}, _from, state) do
    reply =
      case Map.fetch(state.logs, segment_id) do
        {:ok, log} -> log.next_offset
        :error -> :empty
      end

    {:reply, reply, state}
  end

  def handle_call({:copy_ends, segment_ids}, _from, state),
    do: {:reply, {:ok, Map.new(segment_ids, &{&1, copy_end(state, &1)})}, state}

  def handle_call({:stored_bytes, segment_id}, _from, state) do
    {:reply, logical_bytes_answer(state, segment_id), state}
  end

  # Every id asked is either measured or handed back as unmeasured, so the caller never has to read an absent key
  # as 0 bytes.
  def handle_call({:stored_bytes_of, segment_ids, budget_ms}, _from, state) do
    deadline = System.monotonic_time(:millisecond) + budget_ms
    {:reply, measure_until(state, segment_ids, deadline, %{}), state}
  end

  def handle_call({:seal_evidence, segments, budget_ms}, _from, state) do
    deadline = System.monotonic_time(:millisecond) + budget_ms
    {state, evidence, unmeasured} = evidence_until(state, segments, deadline, %{})
    {:reply, {:ok, evidence, unmeasured}, state}
  end

  def handle_call({:durable_end, segment_id, base_offset}, _from, state) do
    case vouching_segment(state, segment_id, base_offset) do
      {:ok, state, log} -> {:reply, log.next_offset, state}
      {:error, reason, state} -> {:reply, {:error, reason}, state}
    end
  end

  @impl true
  def handle_call({:seal, segment_id, base_offset}, {caller, _tag}, state) do
    # `Log.seal/1` fsyncs before it writes its marker, so the numbers below describe records that can
    # actually be READ back. A log's next offset counts buffered records too, and the store serves only
    # committed ones, so answering unflushed would seal a segment at a length its own replicas cannot
    # serve: the metadata would promise records that read as :eof and the range's reads would stop dead.
    #
    # The byte count is taken from the SEALED log, never from the one that was in the state: that is the
    # pre-seal one, whose committed byte count predates the flush that sealing just did.
    {reply, state} = seal_segment(state, segment_id, base_offset, :whole, node(caller), :seal)
    {:reply, without_dropped(reply), state}
  end

  def handle_call({:seal_at, _segment_id, base_offset, end_offset}, _from, state)
      when end_offset < base_offset do
    {:reply, {:error, :below_base_offset}, state}
  end

  def handle_call({:seal_at, segment_id, base_offset, end_offset}, {caller, _tag}, state) do
    {reply, state} = seal_segment(state, segment_id, base_offset, end_offset, node(caller), :seal_at)
    {:reply, reply, state}
  end

  def handle_call(:unsealed_segments, _from, state),
    do: {:reply, {:ok, for({segment_id, log} <- state.logs, Log.sealable?(log), do: segment_id)}, state}

  def handle_call({:seal_if, segment_id, base_offset, condition}, {caller, _tag}, state) do
    with :ok <- copy_present(state, segment_id),
         {:ok, state, log} <- vouching_segment(state, segment_id, base_offset),
         {:ok, target} <- seal_target(state, segment_id, log.next_offset, condition) do
      state = refuse_batches_past(state, segment_id, target)
      {reply, state} = seal_segment(state, segment_id, base_offset, target, node(caller), :seal_if)
      {:reply, reply, state}
    else
      :missing -> {:reply, {:error, :missing}, state}
      {:moved, end_offset} -> {:reply, {:error, {:moved, end_offset}}, state}
      {:error, reason, state} -> {:reply, {:error, reason}, state}
    end
  end

  # The batched fence report. It seals nothing: `fenced?/2` is the same test the write paths use, and only
  # a segment it answers TRUE for is opened (to report where it ended). That open can latch a copy as
  # failed (see the moduledoc), which is why the probe is not free of side effects. A segment that is
  # merely active is never touched, which is the property that keeps this safe to run over every active
  # segment: a pass that fenced while probing is what wedged a range at `replication_factor: 2` before.
  def handle_call({:fenced_segments, segments}, _from, state) do
    # A FAILED copy is left out even when it carries a fence marker: its end cannot be trusted, and a
    # failed segment is `failed_segments/3`'s to report, where the heal pass seals it on the intact copies.
    {state, fenced} =
      Enum.reduce(segments, {state, %{}}, fn {segment_id, base_offset}, {acc_state, acc} ->
        if not Map.has_key?(acc_state.failed, segment_id) and fenced?(acc_state, segment_id),
          do: report_fence(acc_state, acc, segment_id, base_offset),
          else: {acc_state, acc}
      end)

    {:reply, {:ok, fenced}, state}
  end

  def handle_call({:failed_segments, segment_ids}, _from, state) do
    failed = for segment_id <- segment_ids, Map.has_key?(state.failed, segment_id), into: MapSet.new(), do: segment_id
    {:reply, {:ok, failed}, state}
  end

  def handle_call({:failed_segment_reasons, segment_ids}, _from, state) do
    {:reply, {:ok, Map.take(state.failed, segment_ids)}, state}
  end

  def handle_call({:measure_damaged, segment_id}, _from, state) do
    if Map.get(state.failed, segment_id) == :damaged_tail,
      do: damaged_work(state, {segment_id, :measure}, fn directory -> Log.measure(directory, work_opts(state)) end),
      else: {:reply, {:error, :not_damaged}, state}
  end

  def handle_call({:release_damaged, segment_id, lost, end_offset}, _from, state) do
    work = fn directory -> Log.seal_over_holes(directory, lost, end_offset, work_opts(state)) end
    request = {segment_id, {:release, lost, end_offset}}

    case Map.fetch(state.failed, segment_id) do
      :error -> release_unlatched(state, request, work)
      {:ok, :damaged_tail} -> damaged_work(close_damaged(state, segment_id), request, work)
      {:ok, reason} -> {:reply, {:error, {:storage, reason}}, state}
    end
  end

  def handle_call({:durable_stats, segment_id, base_offset}, _from, state) do
    # The same measurement as the seal above, without the latch: flush so the answer describes readable
    # records, then report. Sharing the flush matters more than sharing the code, since a probe that
    # answered unflushed would hand a failover pass a seal point its own replicas could not serve.
    with {:ok, state, log} <- vouching_segment(state, segment_id, base_offset),
         {:ok, state, log} <- flush_log(state, segment_id, log) do
      {:reply, {:ok, log.next_offset, segment_sizes(state, segment_id, base_offset)}, state}
    else
      {:error, reason, state} -> {:reply, {:error, reason}, state}
    end
  end

  # A call from a newer node that this build does not know: answered, so the caller can fall back instead
  # of waiting out its timeout, and never fatal (see `Malachi.UnexpectedMessage`).
  def handle_call(message, _from, state) do
    {:reply, UnexpectedMessage.unknown_call_reply(), drop_unexpected(state, :call, message)}
  end

  defp confirm_marker(state, segment_id) do
    directory = segment_directory(state.directory, segment_id)

    marker = settled_marker_path(directory)
    # A marker an earlier confirmation wrote is not this call's to remove: only one created here is taken back.
    created? = not File.regular?(marker)

    reply =
      case File.write(marker, <<>>, [:sync]) do
        :ok ->
          case Directory.sync(directory) do
            :ok ->
              :ok

            {:error, _reason} = error ->
              # The marker is not durable without its directory entry, so the failure takes it back. If that also
              # fails, the marker may remain: the reply is still an error, and `confirm_settled/3` documents that.
              if created?, do: _ = File.rm(marker)
              error
          end

        {:error, _reason} = error ->
          # A write that fails after creating the file leaves it behind: take it back, as the sync failure does.
          if created?, do: _ = File.rm(marker)
          error
      end

    {:reply, reply, state}
  end

  # The asynchronous fence (`seal_async/5`): the same seal as the call, answered as a message.

  @impl true
  def handle_cast({:seal_async, segment_id, base_offset, {notify_pid, _tag} = notify}, state) do
    {reply, state} = seal_segment(state, segment_id, base_offset, :whole, node(notify_pid), :seal_async)
    notify_seal(notify, without_dropped(reply))
    {:noreply, state}
  end

  # The fire-and-forget produce path (a frontend that must not block its loop): same flow as the
  # :replicate call, but completions are DELIVERED as messages to the notify target.
  def handle_cast({:replicate_async, segment_id, replica_set, base_offset, records, notify, ctx}, state),
    do: handle_cast({:replicate_async, segment_id, replica_set, base_offset, records, :record, notify, ctx}, state)

  def handle_cast({:replicate_async, _segment_id, _replica_set, _base_offset, records, _format, notify, _ctx}, state)
      when records == [] do
    notify_result(notify, {:error, :empty})
    {:noreply, state}
  end

  def handle_cast({:replicate_async, _segment_id, [], _base_offset, _records, _format, notify, _ctx}, state) do
    notify_result(notify, {:error, :empty_replica_set})
    {:noreply, state}
  end

  def handle_cast(
        {:replicate_async, segment_id, replica_set, base_offset, records, format, {pid, tag} = notify, ctx},
        state
      ) do
    token = Ctx.attach(ctx)
    replica_set = Enum.map(replica_set, &canonical_ref/1)

    try do
      # As in the call path, the span covers the primary's local durable append; the fan-out completes
      # asynchronously.
      Tracer.with_span "malachi.replication.commit" do
        case write_refusal(state, segment_id, base_offset) do
          {:refuse, reply, state} ->
            notify_result(notify, reply)
            {:noreply, state}

          :proceed when hd(replica_set) == state.ref ->
            case do_replicate(state, {:notify, pid, tag}, segment_id, replica_set, base_offset, {records, format}) do
              {:done, result, state} ->
                notify_result(notify, result)
                {:noreply, state}

              {:parked, state} ->
                {:noreply, state}
            end

          :proceed ->
            notify_result(notify, {:error, :not_primary})
            {:noreply, state}
        end
      end
    after
      Ctx.detach(token)
    end
  end

  # Follower side of the pipelined push: append durably and ack the primary with the durable end
  # offset (the NorthGuard replica ack). Pushes from one primary arrive in offset order (per-pair
  # FIFO), so a mismatch means this replica is genuinely behind (or ahead via catch-up), not reordered.
  # A push for a record segment keeps the shape every release has applied; a batch segment's push carries its
  # format, so the follower creates the segment with the frames the control plane registered. A batch segment
  # needs its vnode at machine version 10 (`Malachi.Metadata`), which every member OF THAT VNODE must support.
  # That is not every broker: a segment's replicas are placed over all of them, so a broker on an older release
  # outside the vnode can be one, and it would drop this push. The gate of the `batch_format` flag keeps the nodes of
  # `MALACHI_LOG_NODES` from being that broker. It asks no other: one that is alive and not listed there can still be
  # placed, and never acknowledges, which is why the operations guide has every broker listed.
  def handle_cast({:replica_append, segment_id, base, expected_first, records, committed, source}, state),
    do: handle_cast({:replica_append, segment_id, base, expected_first, records, committed, source, :record}, state)

  def handle_cast({:replica_append, segment_id, base, expected_first, records, _committed, source, format}, state)
      when format in [:record, :batch] do
    case open_segment(state, segment_id, base, format) do
      # A failed copy acks the error like a fenced one does below: silence would have the primary wait out
      # its follow timeout for an ack that can never come, while an error just drops this replica from
      # the quorum count.
      {:error, reason, state} ->
        GenServer.cast(source, {:replica_ack, segment_id, state.ref, {:error, reason}})
        {:noreply, state}

      {:ok, state, log} ->
        # A list of records that starts below this copy's end is taken as held, whatever its length: it is what
        # every release has answered, and a catch-up copies whole batches, so it stops where a push ends.
        push = %{segment_id: segment_id, base: base, first: expected_first, held_past: expected_first, source: source}
        follow_push(state, log, push, {:records, records})
    end
  end

  # The push that carries frames. Its magic is compared with the format it names before the segment is opened,
  # because opening is what creates a copy in a format, or fails one that holds the other.
  def handle_cast({:replica_append_frames, segment_id, base, run, _committed, source}, state)
      when is_integer(base) and base >= 0 and is_run(run) do
    with :ok <- magic_agrees(run),
         {:ok, state, log} <- open_segment(state, segment_id, base, run.format) do
      push = %{segment_id: segment_id, base: base, first: run.first, held_past: run.last, source: source}
      follow_push(state, log, push, {:frames, run})
    else
      {:bad_frames, reason} ->
        {:noreply, refuse_push(state, segment_id, base, source, run, reason)}

      {:error, reason, state} ->
        GenServer.cast(source, {:replica_ack, segment_id, state.ref, {:error, reason}})
        {:noreply, state}
    end
  end

  # Primary side: fold a follower's durable-offset ack into the tracker and complete every parked
  # batch the quorum now covers. Errors (out_of_sync, and stale acks from a replica no longer in the
  # set) do not count toward the quorum, mirroring the old synchronous gather.
  def handle_cast({:replica_ack, segment_id, follower, {:ok, offset}}, state) do
    with tracker when tracker != nil <- Map.get(state.trackers, segment_id),
         {:ok, tracker} <- ReplicaTracker.ack(tracker, follower, offset) do
      state = put_in(state.trackers[segment_id], tracker)
      {:noreply, resolve_batches(state, segment_id)}
    else
      _stale -> {:noreply, state}
    end
  end

  def handle_cast({:catch_up, segment_id, base, source, format}, state) do
    case open_segment(state, segment_id, base, format) do
      {:ok, state, log} ->
        {:noreply, if(Log.sealed?(log), do: state, else: trigger_catchup(state, segment_id, base, source))}

      # refused or latched, which the next heal pass sees
      {:error, _reason, state} ->
        {:noreply, state}
    end
  end

  def handle_cast({:replica_ack, _segment_id, _follower, {:error, _reason}}, state) do
    {:noreply, state}
  end

  # A push or an ack in a shape this build does not know, which is what a newer primary sends an older
  # follower during a rolling upgrade. Dropping it costs that one batch its ack (the primary waits out its
  # replication timeout for it); crashing would cost every log on this node (see "Storage failures").
  def handle_cast(message, state), do: {:noreply, drop_unexpected(state, :cast, message)}

  # The follower side of one pipelined push, once its log is open.
  defp follow_push(state, log, %{segment_id: segment_id, source: source} = push, payload) do
    cond do
      # Fenced here: ack an ERROR rather than stay silent, so the primary simply does not count this
      # replica toward the quorum instead of waiting out the follow timeout for an ack that can never
      # come. Bare `:sealed`, with no end offset, for the reason spelled out on `seal/4`.
      Log.sealed?(log) ->
        GenServer.cast(source, {:replica_ack, segment_id, state.ref, {:error, :sealed}})
        {:noreply, state}

      log.next_offset == push.first ->
        # Group commit on the follower: buffer the append and defer the durable ack to the next flush
        # tick, so one fsync (and one cumulative ack per primary) covers every batch since the last.
        durability = if state.group_commit, do: :buffered, else: :durable

        case write_payload(state, segment_id, log, payload, durability) do
          {:ok, state, _first, last} ->
            {:noreply, ack_held(state, segment_id, source, last)}

          {:bad_frames, reason} ->
            {:noreply, refuse_push(state, segment_id, push.base, source, elem(payload, 1), reason)}

          {:error, reason, state} ->
            GenServer.cast(source, {:replica_ack, segment_id, state.ref, {:error, reason}})
            {:noreply, state}
        end

      log.next_offset > push.held_past ->
        # Already have this batch (a background catch-up overtook the push stream). Under group commit
        # recent buffered records may not be durable yet, so defer the cumulative ack to the flush;
        # otherwise the durable end is an honest immediate ack.
        {:noreply, ack_held(state, segment_id, source, log.next_offset - 1)}

      true ->
        # Behind (a new replica from base, or missed batches), or holding part of a run of frames, which is
        # never cut to fit: nack and pull from the primary in the background; this batch commits via the
        # up-to-date replicas and we rejoin on a later one.
        GenServer.cast(source, {:replica_ack, segment_id, state.ref, {:error, :out_of_sync}})
        {:noreply, trigger_catchup(state, segment_id, push.base, source)}
    end
  end

  # Acks the source up to `last`, now or, under group commit, once the next flush makes it durable.
  defp ack_held(%{group_commit: true} = state, segment_id, source, last),
    do: ensure_gc_timer(%{state | pending_acks: Map.put(state.pending_acks, {segment_id, source}, last)})

  defp ack_held(state, segment_id, source, last) do
    GenServer.cast(source, {:replica_ack, segment_id, state.ref, {:ok, last}})
    state
  end

  # A push whose frames do not verify says nothing about this copy, which stays in service: the source is told,
  # and the records are pulled from it. Not into a fenced copy, whose end is decided, nor into one that is not
  # open, since a run that cannot be trusted must not be what creates a copy: the next push does both.
  defp refuse_push(state, segment_id, base, source, run, reason) do
    warn_bad_frames(segment_id, run, reason)
    GenServer.cast(source, {:replica_ack, segment_id, state.ref, {:error, :bad_frames}})

    case Map.fetch(state.logs, segment_id) do
      {:ok, log} -> if Log.sealed?(log), do: state, else: trigger_catchup(state, segment_id, base, source)
      :error -> state
    end
  end

  defp magic_agrees(run), do: if(Frames.detect(run.bytes) == run.format, do: :ok, else: {:bad_frames, :bad_magic})

  defp warn_bad_frames(segment_id, run, reason) do
    Logger.warning(
      I18n.t(:replication_frames_refused,
        segment_id: inspect(segment_id),
        first: run.first,
        last: run.last,
        reason: inspect(reason)
      )
    )
  end

  # The group-commit flush tick: one fsync per replica covers every batch buffered since the last tick.
  # As the PRIMARY, self-ack the now-durable end of every segment with parked batches and resolve them;
  # as a FOLLOWER, send one cumulative durable ack per (segment, primary). Both roles run here because a
  # server is usually primary for some segments and follower for others at once.
  @impl true
  def handle_info(:gc_flush, state) do
    # A segment whose sync fails is failed on the spot (`fail_segment/3`): its parked batches get the
    # error and its deferred acks are dropped, so nothing below can release an ack, or self-ack a durable
    # end, for records that did not become durable.
    state = sync_pending(%{state | gc_timer: nil})

    # Follower role: everything appended is durable now, so release the deferred cumulative acks.
    Enum.each(state.pending_acks, fn {{segment_id, source}, last} ->
      GenServer.cast(source, {:replica_ack, segment_id, state.ref, {:ok, last}})
    end)

    state = %{state | pending_acks: %{}}

    # Primary role: fold the local durable end into each parked segment's tracker and resolve.
    state =
      state.inflight
      |> Map.keys()
      |> Enum.concat(Map.keys(state.pending))
      |> Enum.uniq()
      |> Enum.reduce(state, &self_ack_durable_end/2)

    {:noreply, state}
  end

  # A parked batch whose quorum never closed within the follow timeout: give its caller the same
  # no_quorum the synchronous path returned. A batch already resolved by acks is simply gone.
  def handle_info({:replicate_timeout, segment_id, batch_ref}, state) do
    inflight = Map.get(state.inflight, segment_id, [])
    queue = Map.get(state.pending, segment_id, :queue.new())

    case Enum.split_with(inflight, &(&1.ref == batch_ref)) do
      {[batch], rest} ->
        reply_batch(batch, {:error, :no_quorum})
        Telemetry.replication_commit(batch.count, :no_quorum)
        state = put_in(state.inflight[segment_id], rest)
        {:noreply, drain_pending(state, segment_id)}

      {[], _} ->
        queued = :queue.to_list(queue)

        case Enum.split_with(queued, fn {batch, _push} -> batch.ref == batch_ref end) do
          {[{batch, _push}], rest} ->
            reply_batch(batch, {:error, :no_quorum})
            Telemetry.replication_commit(batch.count, :no_quorum)
            {:noreply, put_in(state.pending[segment_id], :queue.from_list(rest))}

          {[], _} ->
            {:noreply, state}
        end
    end
  end

  def handle_info(
        {:DOWN, monitor_ref, :process, _pid, reason},
        %{damaged_work: %{running: %{monitor: monitor_ref}}} = state
      ),
      do: {:noreply, damaged_work_done(state, reason)}

  def handle_info({:DOWN, monitor_ref, :process, _pid, _reason}, state) do
    case Map.pop(state.catchup_monitors, monitor_ref) do
      {nil, _monitors} ->
        {:noreply, state}

      {segment_id, monitors} ->
        {:noreply, %{state | catching_up: MapSet.delete(state.catching_up, segment_id), catchup_monitors: monitors}}
    end
  end

  def handle_info(message, state), do: {:noreply, drop_unexpected(state, :info, message)}

  @impl true
  def terminate(_reason, state) do
    Enum.each(Map.values(state.logs) ++ Map.values(state.damaged_logs), &Log.close/1)
    :ok
  end

  @impl true
  def format_status(status), do: Malachi.CrashReport.format_status(status)

  # --- internals ---

  defp drop_unexpected(state, kind, message) do
    %{state | unexpected_shapes: UnexpectedMessage.drop(state.unexpected_shapes, :replication, kind, message)}
  end

  # Pipelined replication (NorthGuard style). The primary appends durably, acks itself in the tracker,
  # and, with followers, PARKS the caller and pushes the batch to every follower as a cast from this
  # loop, without ever blocking on them. Waiting synchronously here (the previous design) let primaries
  # on different nodes block each other's loops in a circular wait: with several cross-node primaries
  # even light traffic deadlocked until every call timed out.
  @spec do_replicate(
          state(),
          reply_target(),
          term(),
          [term()],
          non_neg_integer(),
          {[Malachi.Log.Record.t()], Malachi.Log.Frames.format()}
        ) ::
          {:done, {:ok, non_neg_integer()} | {:error, term()}, state()} | {:parked, state()}
  defp do_replicate(state, reply_target, segment_id, replica_set, base_offset, {records, format}) do
    # Distinct replicas, and never the primary itself among the followers. The ack math also assumes
    # distinct replicas.
    replica_set = Enum.uniq(replica_set)
    followers = replica_set -- [state.ref]

    if state.group_commit do
      do_replicate_grouped(state, reply_target, segment_id, replica_set, followers, base_offset, {records, format})
    else
      do_replicate_durable(state, reply_target, segment_id, replica_set, followers, base_offset, {records, format})
    end
  end

  # Per-batch durability: append + fsync locally, self-ack, push. The original semantics.
  defp do_replicate_durable(state, reply_target, segment_id, replica_set, followers, base_offset, {records, format}) do
    with {:ok, state, log} <- open_segment(state, segment_id, base_offset, format),
         framed = FrameRun.build(format, records, log.next_offset),
         {:ok, state, first, last} <- write_frames(state, segment_id, log, format, framed, :durable) do
      batch = {records, format, framed}
      commit_local(state, reply_target, {segment_id, replica_set, followers, base_offset, batch}, first, last)
    else
      {:error, reason, state} -> {:done, {:error, reason}, state}
    end
  end

  # The primary's own copy of the batch is durable: self-ack it and either reply (no followers) or park
  # the caller and push to the followers.
  defp commit_local(state, reply_target, {segment_id, replica_set, followers, base_offset, batch}, first, last) do
    tracker = tracker_for(state, segment_id, replica_set)
    {:ok, tracker} = ReplicaTracker.ack(tracker, state.ref, last)
    state = put_in(state.trackers[segment_id], tracker)

    if followers == [] do
      reply = if ReplicaTracker.committed?(tracker, last), do: {:ok, last}, else: {:error, :no_quorum}
      Telemetry.replication_commit(last - first + 1, if(match?({:ok, _}, reply), do: :ok, else: :no_quorum))
      {:done, reply, state}
    else
      {:parked, park_and_push(state, reply_target, segment_id, base_offset, {first, last}, followers, batch)}
    end
  end

  # Group commit (NorthGuard: fsync on every replica coalesced by time/count/size, before the produce
  # ack): append WITHOUT fsync (the store's count/size triggers may still fire) and push right away, but
  # defer the primary's own tracker ack to the next :gc_flush tick, when one fsync covers every batch
  # buffered since the last. The caller parks even with no followers: a reply must never precede local
  # durability.
  defp do_replicate_grouped(state, reply_target, segment_id, replica_set, followers, base_offset, {records, format}) do
    with {:ok, state, log} <- open_segment(state, segment_id, base_offset, format),
         framed = FrameRun.build(format, records, log.next_offset),
         {:ok, state, first, last} <- write_frames(state, segment_id, log, format, framed, :buffered) do
      # Ensure the tracker exists now, so a follower ack arriving before our first flush still lands.
      state = put_in(state.trackers[segment_id], tracker_for(state, segment_id, replica_set))

      state
      |> park_and_push(reply_target, segment_id, base_offset, {first, last}, followers, {records, format, framed})
      |> ensure_gc_timer()
      |> then(&{:parked, &1})
    else
      {:error, reason, state} -> {:done, {:error, reason}, state}
    end
  end

  # Parks the caller's batch and pushes it to the followers (with none it still parks; the batch then
  # resolves once the deferred local durable ack covers it, on the next flush).
  defp park_and_push(state, reply_target, segment_id, base_offset, {first, last}, followers, batch_of) do
    ref = make_ref()
    # The no-quorum timer arms at park time (not push time), so a caller queued behind a full window
    # still gets its reply well before its own call timeout. Its reference travels in the batch so a
    # normal resolution cancels it; otherwise every committed batch would still fire a stale timeout
    # message follow_timeout later, each one walking the inflight list and the pending queue for nothing.
    timer = Process.send_after(self(), {:replicate_timeout, segment_id, ref}, state.follow_timeout)
    batch = %{ref: ref, reply: reply_target, last: last, count: last - first + 1, timer: timer}

    message = if followers != [], do: push_message(state, segment_id, base_offset, first, batch_of)
    park_batch(state, segment_id, batch, {followers, message})
  end

  # A request for a record segment keeps the shape every release before the batch format sends and answers, so
  # nodes on either side of a rolling upgrade keep producing and copying to each other. A batch segment's request
  # names its format after the fields every shape shares; no older node ever holds one (see the
  # `:replica_append` handler). `rest` is what follows the shared fields in both shapes.
  defp with_format(request, format, rest) when is_list(rest), do: build(request, format, rest)
  defp with_format(request, format, ctx), do: build(request, format, [ctx])

  defp build(request, :record, rest), do: List.to_tuple(Tuple.to_list(request) ++ rest)
  defp build(request, format, rest), do: List.to_tuple(Tuple.to_list(request) ++ [format | rest])

  # The bytes to push are joined here, once for every follower, and only when there is one to push to.
  defp push_message(state, segment_id, base_offset, first, {records, format, framed}) do
    committed = committed_of(state, segment_id)

    if state.verbatim.(format),
      do: {:replica_append_frames, segment_id, base_offset, FrameRun.new(format, framed), committed, state.ref},
      else: replica_append(segment_id, base_offset, first, records, committed, state.ref, format)
  end

  # The push a follower applies (see the `:replica_append` handler): the shape every release knows for a record
  # segment, and one that also names the format for a batch segment.
  defp replica_append(segment_id, base_offset, first, records, committed, source, :record),
    do: {:replica_append, segment_id, base_offset, first, records, committed, source}

  defp replica_append(segment_id, base_offset, first, records, committed, source, format),
    do: {:replica_append, segment_id, base_offset, first, records, committed, source, format}

  # Completes a parked batch toward whoever is waiting: a synchronous caller (GenServer.reply) or an
  # async notify target (a plain message, the fire-and-forget produce path).
  defp reply_batch(%{reply: {:call, from}}, result), do: GenServer.reply(from, result)
  defp reply_batch(%{reply: {:notify, pid, tag}}, result), do: send(pid, {:replicate_result, tag, result})

  defp notify_result({pid, tag}, result), do: send(pid, {:replicate_result, tag, result})

  # Parks a batch: pushes it right away when the segment's window has room, otherwise queues it FIFO.
  # The local append already assigned its offsets under this serial loop, so draining in FIFO order
  # preserves the follower-side expected_first chain.
  defp park_batch(state, segment_id, batch, push) do
    if length(Map.get(state.inflight, segment_id, [])) < state.replication_window do
      do_push(push)
      update_in(state.inflight[segment_id], &((&1 || []) ++ [batch]))
    else
      update_in(state.pending[segment_id], &:queue.in({batch, push}, &1 || :queue.new()))
    end
  end

  # Casting from the primary's own loop (never from a helper process) is what guarantees per-follower
  # FIFO: Erlang orders messages between a fixed pair of processes, so the appends arrive in offset
  # order and pipelining needs no per-batch synchronization.
  defp do_push({followers, message}), do: Enum.each(followers, &GenServer.cast(&1, message))

  # Replies (in offset order) every inflight batch that `answerable?/3` clears, then refills the window
  # from the pending queue. Both of its checks are monotone in the offset, so the walk can stop at the
  # first batch it does not clear.
  defp resolve_batches(state, segment_id) do
    tracker = Map.fetch!(state.trackers, segment_id)
    inflight = Map.get(state.inflight, segment_id, [])
    {done, still} = Enum.split_while(inflight, &answerable?(tracker, state.ref, &1))

    state =
      Enum.reduce(done, state, fn batch, acc ->
        Process.cancel_timer(batch.timer)
        reply_batch(batch, {:ok, batch.last})
        Telemetry.replication_commit(batch.count, :ok)
        %{acc | committed: Map.put(acc.committed, segment_id, batch.last)}
      end)

    state = put_in(state.inflight[segment_id], still)
    drain_pending(state, segment_id)
  end

  # A batch is answered once a quorum holds it AND the primary itself has it durably. The quorum alone is
  # not enough under group commit: the primary acks itself only on its flush tick, so the followers can
  # form the majority first, and answering then would acknowledge records the primary cannot serve yet.
  # In durable mode the primary acks before it parks the batch, so the second check always holds there.
  # A segment whose log is gone here (deleted) gets no more self-acks, so its parked batches end with the
  # no_quorum timeout rather than being acknowledged by the followers alone.
  defp answerable?(tracker, primary, %{last: last}) do
    ReplicaTracker.committed?(tracker, last) and ReplicaTracker.acked?(tracker, primary, last)
  end

  # Pushes queued batches while the window has room.
  defp drain_pending(state, segment_id) do
    inflight = Map.get(state.inflight, segment_id, [])
    queue = Map.get(state.pending, segment_id, :queue.new())

    if length(inflight) < state.replication_window do
      case :queue.out(queue) do
        {{:value, {batch, push}}, rest} ->
          do_push(push)

          state
          |> put_in([Access.key(:inflight), segment_id], inflight ++ [batch])
          |> put_in([Access.key(:pending), segment_id], rest)
          |> drain_pending(segment_id)

        {:empty, _} ->
          state
      end
    else
      state
    end
  end

  defp committed_of(state, segment_id), do: Map.get(state.committed, segment_id, -1)

  # Schedules the next group-commit flush only when none is pending, so a burst shares one timer.
  defp ensure_gc_timer(%{gc_timer: nil} = state) do
    %{state | gc_timer: Process.send_after(self(), :gc_flush, state.gc_interval)}
  end

  defp ensure_gc_timer(state), do: state

  # After a flush, acks the local (now durable) end of `segment_id` into its tracker and resolves the
  # parked batches it covers. Skips segments whose log is gone (deleted) or empty.
  defp self_ack_durable_end(segment_id, state) do
    with {:ok, log} <- Map.fetch(state.logs, segment_id),
         durable_end = log.next_offset - 1,
         true <- durable_end >= 0,
         tracker when tracker != nil <- Map.get(state.trackers, segment_id),
         {:ok, tracker} <- ReplicaTracker.ack(tracker, state.ref, durable_end) do
      state
      |> put_in([Access.key(:trackers), segment_id], tracker)
      |> resolve_batches(segment_id)
    else
      _skip -> state
    end
  end

  # Reuses the segment's tracker (so acks accumulate across batches), rebuilding it if the replica
  # set changed.
  defp tracker_for(state, segment_id, replica_set) do
    case Map.get(state.trackers, segment_id) do
      %ReplicaTracker{replica_set: ^replica_set} = tracker -> tracker
      _ -> ReplicaTracker.new(replica_set)
    end
  end

  # Starts one background catch-up per segment (deduped via `catching_up`): it pulls everything the
  # source has past our current end. Monitored so the in-progress flag is cleared on completion or
  # crash; the offset check in `follow` keeps concurrent appends safe, so a racing produce just
  # makes the catch-up abort and the next gap re-trigger.
  # Normalizes a replica ref for comparison with `state.ref`: a bare atom names a locally registered
  # server (single-node deployments and tests), so it is equivalent to `{name, node()}`; pids and
  # `{name, node}` tuples (cluster replica sets) pass through unchanged.
  defp canonical_ref(ref) when is_atom(ref), do: {ref, node()}
  defp canonical_ref(ref), do: ref

  defp trigger_catchup(state, segment_id, base, source) do
    if MapSet.member?(state.catching_up, segment_id) do
      state
    else
      target = state.ref
      format = state.logs |> Map.fetch!(segment_id) |> Log.format() || :record
      opts = [format: format, verbatim: state.verbatim.(format)]
      {_pid, monitor_ref} = spawn_monitor(fn -> run_catchup(target, source, segment_id, base, opts) end)

      %{
        state
        | catching_up: MapSet.put(state.catching_up, segment_id),
          catchup_monitors: Map.put(state.catchup_monitors, monitor_ref, segment_id)
      }
    end
  end

  defp run_catchup(target, source, segment_id, base, opts) do
    from = current_end(target, segment_id, base)
    to = current_end(source, segment_id, base)

    if to > from do
      case Catchup.run(target, source, segment_id, from, to, opts) do
        {:ok, _offset} ->
          :ok

        {:error, reason} ->
          # A failed catch-up leaves the replica behind; the offset check in `follow` re-triggers it on
          # the next fan-out, or the heal pass does when none comes (`Malachi.Cluster.StalledFollower`). Log it so
          # a persistently failing catch-up is visible rather than silent.
          Logger.warning(
            I18n.t(:replication_catchup_failed,
              segment_id: inspect(segment_id),
              from: from,
              to: to,
              reason: inspect(reason)
            )
          )
      end
    end
  end

  # `base` is the segment's range-relative first offset, used as the fallback when `ref` holds none of the
  # segment yet (a brand-new or far-behind replica). Falling back to 0 here would make Catchup.run read the
  # source below its real base and fail with :out_of_range for any non-zero-base segment.
  defp current_end(ref, segment_id, base) do
    case end_offset(ref, segment_id) do
      :empty -> base
      offset -> offset
    end
  end

  # `base_offset` is used only when the segment's log does not exist yet, so a fresh segment starts
  # at its range-relative first offset.
  # The sizes of every segment file this server holds for the segment, sealed ones included, which is what
  # makes them the whole logical segment rather than whichever piece is open right now: `logical`, what the
  # records weigh in the record frame, and `stored`, what the frames take on disk.
  #
  # `logical` is recorded as the segment's `byte_size` when it is sealed or fenced, and the lost-copy probe in
  # `Malachi.Cluster.SelfHealing` re-backfills any replica whose logical bytes fall short of it. It is the same
  # on every replica that holds the same records, however each stores them, which is why the comparison uses
  # it and never a file size. `stored` is recorded beside it for a batch segment, and retention counts it.
  #
  # An OPEN log is asked rather than stat'd, because a store may size the active segment's file ahead of what
  # it has written (`Malachi.Storage.Preallocation`) and stat would then report the room instead of the
  # records. Every caller that needs the numbers to be exact opens the log first, and one whose numbers are recorded
  # (a seal, `:fenced_segments`) asks `fenced_sizes/2`.
  #
  # `expiry` is what the seal records of the messages' TTL (`t:Malachi.Log.Expiry.segment/0`), over every offset from
  # `base_offset` to where the log ends: a copy that holds fewer records than that does not vouch for them all.
  #
  # Either format answers the same map (`t:Malachi.Metadata.sizes/0`). A node of the 0.29 line, the one a rolling
  # upgrade starts from, reads it for a record segment too and ignores the key it does not know.
  defp segment_sizes(state, segment_id, base_offset) do
    case Map.fetch(state.logs, segment_id) do
      {:ok, log} ->
        log_sizes(log, base_offset, Log.logical_bytes(log), Log.stored_bytes(log))

      :error ->
        directory = segment_directory(state.directory, segment_id)

        sizes(
          Log.directory_format(directory),
          zero_on_error(Log.directory_logical_bytes(directory, state.log_opts)),
          zero_on_error(Log.directory_stored_bytes(directory)),
          :some
        )
    end
  end

  # The sizes a fence answers. The control plane records them once, so a node that could not open a file to measure
  # it refuses instead of answering 0: the fence stands, and the request that asks again measures it.
  defp fenced_sizes(log, base_offset) do
    with {:ok, logical} <- log |> Log.listed_logical_bytes() |> zero_unless_exhausted(),
         {:ok, stored} <- log |> Log.listed_stored_bytes() |> zero_unless_exhausted(),
         do: {:ok, log_sizes(log, base_offset, logical, stored)}
  end

  defp zero_unless_exhausted({:ok, _bytes} = measured), do: measured

  defp zero_unless_exhausted({:error, reason}),
    do: if(Descriptors.exhausted?(reason), do: {:error, {:storage, reason}}, else: {:ok, 0})

  # What a fenced copy answers the heal pass (`:fenced_segments`), which seals the segment with it. One that cannot be
  # opened, or measured, is left out, and the next pass asks again.
  defp report_fence(state, fenced, segment_id, base_offset) do
    case vouching_segment(state, segment_id, base_offset) do
      {:ok, state, log} ->
        case fenced_sizes(log, base_offset) do
          {:ok, sizes} -> {state, Map.put(fenced, segment_id, {log.next_offset, sizes})}
          {:error, _no_descriptor} -> {state, fenced}
        end

      {:error, _reason, state} ->
        {state, fenced}
    end
  end

  defp log_sizes(log, base_offset, logical, stored) do
    expiry = Expiry.segment(Log.expiry(log), log.next_offset - base_offset)
    sizes(Log.format(log), logical, stored, expiry)
  end

  defp sizes(:batch, logical, stored, expiry), do: %{logical: logical, stored: stored, expiry: expiry}
  defp sizes(_record_or_undecided, logical, _stored, expiry), do: %{logical: logical, stored: logical, expiry: expiry}

  defp zero_on_error({:ok, bytes}), do: bytes
  defp zero_on_error({:error, _reason}), do: 0

  # Only `open_segment/3` calls this: it is what applies the failure latch before and after.
  defp fetch_or_open(state, segment_id, base_offset, format) do
    case Map.fetch(state.logs, segment_id) do
      {:ok, log} ->
        # A log opened before its first write (a read or a probe got there first) has no format yet, and the
        # first write decides it; one that has a format takes only writes of it.
        case {Log.format(log), format} do
          {_held, nil} -> {:ok, state, log}
          {nil, format} -> with_log_format(state, segment_id, log, format)
          {format, format} -> {:ok, state, log}
          {held, format} -> {:error, {:format_mismatch, held, format}}
        end

      :error ->
        # recover, not open: after a restart the segment's files may already exist on disk (a durable
        # replica), and a blind open would crash the first append with :already_exists. recover resumes
        # at the true durable end (a push past it nacks out_of_sync and catch-up backfills the gap) and
        # falls back to a fresh open when the directory is empty.
        opts = [base_offset: base_offset] ++ format_opt(format) ++ state.log_opts

        with :ok <- raise_format_marker(state, format),
             {:ok, log} <- Log.recover(segment_directory(state.directory, segment_id), opts) do
          report_integrity(log.integrity, segment_id)
          state = put_in(state.opened_ends[segment_id], log.next_offset)
          {:ok, put_log(state, segment_id, log), log}
        end
    end
  end

  # A binary older than the batch format reads a batch frame as damage, so the data directory says it holds the
  # new format BEFORE the first byte of it exists, and an older binary refuses to start on it instead
  # (`Malachi.Storage.FormatMarker`). Idempotent, so a segment opened again only fsyncs the directory again.
  defp raise_format_marker(%{format_marker_dir: dir}, :batch) when is_binary(dir) do
    case FormatMarker.raise_to(dir, FormatMarker.batch_format()) do
      :ok -> :ok
      {:error, reason} -> {:error, {:format_marker, reason}}
    end
  end

  defp raise_format_marker(_state, _format), do: :ok

  defp with_log_format(state, segment_id, log, format) do
    with :ok <- raise_format_marker(state, format) do
      log = Log.with_format(log, format)
      {:ok, put_log(state, segment_id, log), log}
    end
  end

  defp format_opt(nil), do: []
  defp format_opt(format), do: [format: format]

  # Recovery already scanned the segment, so it knows whether the bytes on disk are intact. Reporting
  # that here, at the one place a segment is opened, is what makes damage visible the moment a node
  # touches it: the background scrub verifies every segment eventually, but on its own slow cadence,
  # so without this a node could serve a damaged copy for days without a word. Fires once per segment
  # (the log is cached afterwards), so it cannot spam.
  defp report_integrity(:ok, _segment_id), do: :ok

  defp report_integrity(verdict, segment_id) do
    Telemetry.storage_integrity(verdict, segment_id, :recover)

    # Three separate keys rather than one shared stem with an appended clause: a translated sentence
    # cannot be assembled by concatenating a fragment onto a stem and stay grammatical.
    bindings = [
      segment_id: inspect(segment_id),
      position: verdict.position,
      reason: verdict.reason,
      bytes: verdict.unreadable_bytes
    ]

    cond do
      # Immutable and fully durable when it was sealed, so a short scan is corruption at rest. The
      # copy now serves only its valid prefix and needs repair from a peer.
      verdict.sealed? ->
        Logger.warning(I18n.t(:replication_sealed_segment_damaged, bindings))

      # A torn frame at the end of an active segment is ordinary crash recovery: those bytes were
      # never acked. Worth a line because it quantifies what the crash cost, not an alarm.
      verdict.reason == :incomplete ->
        Logger.info(
          I18n.t(:replication_partial_write_dropped,
            segment_id: inspect(segment_id),
            bytes: verdict.unreadable_bytes
          )
        )

      # A full frame that fails its checksum was written completely and is wrong: rot or a bug, not
      # a torn write, even though the segment is still active.
      true ->
        Logger.warning(I18n.t(:replication_active_segment_damaged, bindings))
    end
  end

  # Cheap when the log is open, which is the hot case: the in-memory flag is the answer, and nothing is
  # re-read. The marker check is the cold one (a restarted server that has not touched this segment yet)
  # and is what makes the fence survive a restart. A `true` from the marker is confirmed by the open that
  # follows (`fenced_end/3`), which runs `Log.recover/2` and fsyncs the directory before trusting the marker.
  # A marker that cannot be examined answers `true`, so that open fails closed rather than reading the copy
  # as unfenced. The guard sits here, not in `Log.append/2`, because repair must still be able to write into
  # a fenced segment: `follow/4` appends records that already carry their offsets, bounded above by the
  # source's end, and a fenced source's end IS the sealed edge, so a repair cannot overshoot it.
  defp fenced?(state, segment_id) do
    case Map.fetch(state.logs, segment_id) do
      {:ok, log} ->
        Log.sealed?(log)

      :error ->
        case Log.seal_marker_visible(segment_directory(state.directory, segment_id)) do
          {:ok, visible?} -> visible?
          {:error, _reason} -> true
        end
    end
  end

  # Where `seal_if/5` fences a copy that ends at `held`, or that it holds something else.
  defp seal_target(_state, _segment_id, held, {_condition, held}), do: {:ok, held}

  defp seal_target(state, segment_id, held, {:down_to, target}) when target < held do
    if floor_of(state, segment_id) <= target, do: {:ok, target}, else: {:moved, held}
  end

  defp seal_target(_state, _segment_id, held, _condition), do: {:moved, held}

  # Answers every batch parked on this segment that holds a record at or past `target`, which is about to be cut.
  # Left parked, a batch whose followers had already acknowledged it would be answered `:ok` by the next flush.
  defp refuse_batches_past(state, segment_id, target) do
    queued = state.pending |> Map.get(segment_id, :queue.new()) |> :queue.to_list()
    {inflight, cut} = state.inflight |> Map.get(segment_id, []) |> Enum.split_with(&(&1.last < target))
    {queued, cut_queued} = Enum.split_with(queued, fn {batch, _push} -> batch.last < target end)

    for batch <- cut ++ Enum.map(cut_queued, &elem(&1, 0)) do
      Process.cancel_timer(batch.timer)
      reply_batch(batch, {:error, {:sealed, target}})
      Telemetry.replication_commit(batch.count, :no_quorum)
    end

    state
    |> put_in([Access.key(:inflight), segment_id], inflight)
    |> put_in([Access.key(:pending), segment_id], :queue.from_list(queued))
  end

  # The trim is counted where it happens: this node holds the copy and knows what it dropped, and a settle whose
  # caller gave up still trims. A repeat seal finds nothing past the end and reports nothing.
  defp report_trim(segment_id, dropped) when dropped > 0 do
    Telemetry.sealed_copies_settled(:trimmed, 1, dropped)

    Logger.warning(I18n.t(:replication_sealed_copy_trimmed, records: dropped, segment_id: inspect(segment_id)))
    :ok
  end

  defp report_trim(_segment_id, _dropped), do: :ok

  # The write fence behind `seal/4`, `seal_async/5` and `seal_at/5`, answering what the sealed log
  # holds. `target` is `:whole` for the plain fence and an end offset for the one that first brings the
  # copy down to a length the control plane recorded.
  # `requester` is the node that asked and `via` the request it sent, named in the line a segment's first
  # fence logs: a fence that never reaches the control plane leaves the range refusing writes until a heal
  # pass reconciles it, and this line is what says who closed it. The requests have one caller kind
  # each but one: `:seal_async` is a produce roll, `:seal_at` a copy trimmed to its segment's length, `:seal_if` an
  # operator's seal of a blocked segment or the scrub's of a copy of one already sealed, and
  # `:seal` a failover, a split or merge, or a scrubbed copy, which those callers name in their own lines.
  # A fence of a segment already fenced logs nothing.
  defp seal_segment(state, segment_id, base_offset, target, requester, via) do
    with {:ok, state, log} <- vouching_segment(state, segment_id, base_offset),
         was_fenced = Log.sealed?(log),
         held = log.next_offset,
         {:ok, state, log} <- trim_copy(state, segment_id, log, target, held, base_offset),
         {:ok, state, log} <- seal_log(state, segment_id, log, via) do
      unless was_fenced do
        Logger.info(
          I18n.t(:segment_fenced,
            segment_id: inspect(segment_id),
            end_offset: log.next_offset,
            requester: inspect(requester),
            via: via
          )
        )
      end

      case fenced_sizes(log, base_offset) do
        {:ok, sizes} -> {{:ok, log.next_offset, sizes, max(held - log.next_offset, 0)}, state}
        {:error, _no_descriptor} = error -> {error, state}
      end
    else
      {:error, reason, state} -> {{:error, reason}, state}
    end
  end

  # The trim is reported as soon as it has run, whether or not its call answers: a cut that removed records and
  # then failed to sync has still removed them. A cut flushes the buffered records first, as the first step of
  # the trim, so the logical end is the disk end by the time anything is removed. When the cut fails, the count is
  # the logical end minus what the directory still holds, read without writing to it. Two exceptions: a directory
  # with no segment files left counts every record from the segment's base (all of them are gone), and a directory
  # that cannot be read counts nothing and says so in a warning.
  defp trim_copy(state, segment_id, log, target, held, base_offset) do
    if cut?(target, held),
      do: cut_copy(state, segment_id, log, target, held, base_offset),
      else: untouched_trim(state, segment_id, log, target, held)
  end

  # A trim that changes nothing (the plain fence, or a target at or past the end) removes nothing and is not measured.
  defp cut?(:whole, _held), do: false
  defp cut?(target, held), do: target < held

  defp untouched_trim(state, segment_id, log, target, held) do
    case run_trim(state, segment_id, log, target) do
      {:ok, state, log} ->
        report_trim(segment_id, max(held - log.next_offset, 0))
        {:ok, state, log}

      {:error, reason, state} ->
        {:error, reason, state}
    end
  end

  defp cut_copy(state, segment_id, log, target, held, base_offset) do
    # A flush that fails removes nothing, so nothing is counted: the error is the answer.
    case run_log(state, segment_id, log, &Log.sync/1) do
      {:ok, state, log} ->
        case run_trim(state, segment_id, log, target) do
          {:ok, state, log} ->
            report_trim(segment_id, max(held - log.next_offset, 0))
            {:ok, state, log}

          # A refusal removes nothing, so there is nothing to count.
          {:error, refusal, state} when refusal in [:below_base_offset, :declared_holes] ->
            {:error, refusal, state}

          {:error, reason, state} ->
            report_trim(segment_id, removed_by_failed_cut(segment_id, held, base_offset, log))
            {:error, reason, state}
        end

      {:error, reason, state} ->
        {:error, reason, state}
    end
  end

  # What the directory still holds decides what the cut removed. Nothing left at all means every record is gone.
  defp removed_by_failed_cut(segment_id, held, base_offset, log) do
    case remaining_end(log) do
      {:ok, :none} ->
        held - base_offset

      {:ok, remaining} ->
        max(held - remaining, 0)

      {:error, reason} ->
        Logger.warning(
          I18n.t(:replication_trim_count_unknown, segment_id: inspect(segment_id), reason: inspect(reason))
        )

        0
    end
  end

  # The end the directory still holds: the first record on disk plus the records it counts, or `:none` when no
  # segment file is left. `first` is read from the directory, so it is the origin whatever the caller passed; the
  # caller's `base_offset` is used only when no segment file is left, to count from the segment's first record.
  # This reads the directory on the failure path only, inside the server process, so its cost grows with the
  # segment's size: a documented limit, not a bound.
  defp remaining_end(log) do
    opts = [store: log.store] ++ log.segment_opts

    case Log.segment_offsets(log.directory) do
      {:ok, []} ->
        {:ok, :none}

      {:ok, [first | _]} ->
        case Log.verify(log.directory, opts) do
          {:ok, %{records: records}} -> {:ok, first + records}
          # With files found above, an :enoent here means the directory became unreadable, or a segment was removed
          # mid-read by retention. Both are unknowable from here, so both count zero with a warning.
          {:error, reason} -> {:error, reason}
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  # `seal/4` and `seal_async/5` answer three elements and always would: the plain fence removes nothing,
  # so a count there would be a constant zero every caller had to carry.
  defp without_dropped({:ok, end_offset, byte_size, _dropped}), do: {:ok, end_offset, byte_size}
  defp without_dropped({:error, _reason} = error), do: error

  # Trimming is run through `run_log/4` like every other whole-log operation, so a copy whose device
  # will not give the bytes up is failed here rather than half-truncated and left in service. A caller
  # error is kept out of that path deliberately: `seal_at/5` rejects a target below the caller's base offset
  # before this is ever reached. A target below the log's real base is the log's refusal, handled in `run_trim/4`.
  # A cut below the segment's first record is the caller's wrong number, not a failing copy: the log refuses it
  # after the flush every cut starts with, writes nothing itself, and the copy stays in service: the caller hears the
  # refusal.
  defp run_trim(state, segment_id, log, :whole), do: {:ok, put_log(state, segment_id, log), log}

  defp run_trim(state, segment_id, log, end_offset) do
    case Log.truncate_to(log, end_offset) do
      {:ok, log} ->
        {:ok, put_log(state, segment_id, log), log}

      # A log whose seal declared lost stretches is never cut: refused like a wrong number, and the copy, which can
      # still serve every record past the holes, stays in service.
      {:error, refusal} when refusal in [:below_base_offset, :declared_holes] ->
        {:error, refusal, state}

      # An unreadable directory is not the caller's number and not a failed copy: it answers its reason, and the copy
      # stays in service, as opening it does.
      {:error, {:segments_unreadable, _reason} = reason} ->
        {:error, reason, state}

      # The cut has changed the disk, so the cached log is stale. An unreadable reopen is not latched, and it leaves
      # the cache so the next request opens the segment again; any other reopen failure is a storage fault.
      {:error, {:reopen_after_cut, reason}} ->
        if unreadable?(reason),
          do: {:error, reason, forget_log(state, segment_id)},
          else: {:error, {:storage, reason}, fail_segment(state, segment_id, reason)}

      {:error, reason} ->
        {:error, {:storage, reason}, fail_segment(state, segment_id, reason)}
    end
  end

  # Running out of descriptors is refused by `:seal` and `:seal_if`, and the copy stays in service (the moduledoc says
  # why the other two latch): the buffered records are made durable first, and what comes after only writes the files
  # that close the log, so nothing is lost. The handle may have been closed half way, so it leaves the cache, but only
  # once the batches it holds durably are acknowledged: with no log in the state their acknowledgement would never
  # come, and producers would send again what is already stored. Any other failure latches, whoever asked.
  defp seal_log(state, segment_id, log, via) when via in [:seal, :seal_if] do
    with {:ok, state, log} <- run_log(state, segment_id, log, &Log.flush/1) do
      case Log.seal(log) do
        {:ok, log} ->
          {:ok, put_log(state, segment_id, log), log}

        {:error, reason} ->
          if Descriptors.exhausted?(reason),
            do: {:error, {:storage, reason}, segment_id |> self_ack_durable_end(state) |> forget_log(segment_id)},
            else: {:error, {:storage, reason}, fail_segment(state, segment_id, reason)}
      end
    end
  end

  defp seal_log(state, segment_id, log, _via), do: run_log(state, segment_id, log, &Log.seal/1)

  defp notify_seal({pid, tag}, reply), do: send(pid, {:seal_result, tag, reply})

  # The end a refused writer should seat itself at, so its retry opens the successor where this segment
  # closed instead of racing the control plane's tiling rule.
  defp fenced_end(state, segment_id, base_offset) do
    with {:ok, state, log} <- vouching_segment(state, segment_id, base_offset) do
      {:ok, state, log.next_offset}
    end
  end

  # Why a write to `segment_id` must not proceed here, asked the same way by every write entry point
  # (`replicate/5`, `replicate_async/7`, `append/5`). The failure latch comes first because it answers
  # without touching the disk, which the fence check may not.
  defp write_refusal(state, segment_id, base_offset) do
    cond do
      Map.has_key?(state.failed, segment_id) ->
        {:refuse, storage_error(state, segment_id), state}

      fenced?(state, segment_id) ->
        case fenced_end(state, segment_id, base_offset) do
          {:ok, state, end_offset} -> {:refuse, {:error, {:sealed, end_offset}}, state}
          {:error, reason, state} -> {:refuse, {:error, reason}, state}
        end

      true ->
        :proceed
    end
  end

  # --- storage failures (see the moduledoc) ---

  # The one way a handler reaches a segment's log. A segment that already failed here is refused without
  # touching the disk; one whose log fails to open now is failed on the spot.
  #
  # `format` is the segment's format when the caller is writing to it (`Malachi.Log.Frames`): it decides the
  # frames of a segment created here, and a copy that already holds the other format is a copy that cannot
  # take this write, which is a storage failure like any other. `nil` reads or fences whatever is there.
  @spec open_segment(state(), term(), non_neg_integer(), Malachi.Log.Frames.format() | nil) ::
          {:ok, state(), Log.t()} | {:error, term(), state()}
  defp open_segment(state, segment_id, base_offset, format \\ nil) do
    if Map.has_key?(state.failed, segment_id) do
      {:error, {:storage, Map.fetch!(state.failed, segment_id)}, state}
    else
      case fetch_or_open(state, segment_id, base_offset, format) do
        {:ok, state, log} -> {:ok, state, log}
        {:error, reason} -> open_failed(state, segment_id, reason)
      end
    end
  end

  # `open_segment/4` for a caller that is about to report where the segment ends, or to fence it there. A copy
  # whose recovery kept a damaged tail cannot say: it reads up to the damage and holds bytes past it that it
  # cannot read, and an end taken there may be below records it acknowledged. So it is refused and latched as
  # failed (`:damaged_tail`), which is what `failed_segments/3` reports and what the heal pass acts on. Without
  # the latch the refusal would be silent, and no pass would seal the segment or replace the copy.
  defp vouching_segment(state, segment_id, base_offset) do
    with {:ok, state, log} <- open_segment(state, segment_id, base_offset) do
      if Log.damaged?(log),
        do: {:error, {:storage, :damaged_tail}, fail_segment(state, segment_id, :damaged_tail)},
        else: {:ok, state, log}
    end
  end

  # A read that cannot list or stat a directory or seal marker, or that ran out of file descriptors, is
  # refused, and never latched: it may come back by the next request. Every other open failure is a finding
  # about the bytes, a failed fsync included, and latches at once: the copy is taken out of service, and the
  # heal path seals the segment away from its replicas.
  defp open_failed(state, segment_id, reason) do
    if unreadable?(reason) do
      {:error, {:storage, reason}, state}
    else
      {:error, {:storage, reason}, fail_segment(state, segment_id, reason)}
    end
  end

  defp unreadable?({:segments_unreadable, _reason}), do: true
  defp unreadable?({:seal_marker_unreadable, _reason}), do: true
  defp unreadable?(reason), do: Descriptors.exhausted?(reason)

  defp copy_end(state, segment_id) do
    case state do
      %{failed: %{^segment_id => _reason}} -> :failed
      %{logs: %{^segment_id => log}} -> if(Log.sealed?(log), do: :fenced, else: log.next_offset)
      _never_opened -> :unopened
    end
  end

  defp storage_error(state, segment_id), do: {:error, {:storage, Map.fetch!(state.failed, segment_id)}}

  # The answer of `stored_bytes/3` and of each entry of `stored_bytes_of/4`: one function, so the batched probe
  # and its per-segment fallback cannot measure a copy differently.
  defp logical_bytes_answer(state, segment_id) do
    cond do
      Map.has_key?(state.failed, segment_id) ->
        storage_error(state, segment_id)

      Map.has_key?(state.logs, segment_id) ->
        storage_answer(Log.listed_logical_bytes(Map.fetch!(state.logs, segment_id)))

      true ->
        # A directory that cannot be listed, or a file that cannot be measured, is refused, not counted as 0
        # bytes. A sealed file answers from its manifest only while the manifest still matches the file's
        # size, so a copy cut short after it sealed is measured as what it holds now and seen as short.
        storage_answer(Log.directory_logical_bytes(segment_directory(state.directory, segment_id), state.log_opts))
    end
  end

  # Measures `segment_ids` in order until `deadline`, always at least the first one, and answers the rest unmeasured.
  defp measure_until(_state, [], _deadline, measured), do: {:ok, measured, []}

  defp measure_until(state, [segment_id | rest] = segment_ids, deadline, measured) do
    if map_size(measured) > 0 and System.monotonic_time(:millisecond) >= deadline do
      {:ok, measured, segment_ids}
    else
      measure_until(state, rest, deadline, Map.put(measured, segment_id, logical_bytes_answer(state, segment_id)))
    end
  end

  defp evidence_until(state, [], _deadline, evidence), do: {state, evidence, []}

  defp evidence_until(state, [{segment_id, base_offset} | rest] = segments, deadline, evidence) do
    if map_size(evidence) > 0 and System.monotonic_time(:millisecond) >= deadline do
      {state, evidence, Enum.map(segments, &elem(&1, 0))}
    else
      {answer, state} = evidence_of(state, segment_id, base_offset)
      evidence_until(state, rest, deadline, Map.put(evidence, segment_id, answer))
    end
  end

  defp evidence_of(state, segment_id, base_offset) do
    with :ok <- copy_present(state, segment_id),
         {:ok, state, log} <- vouching_segment(state, segment_id, base_offset) do
      copy = %{
        end_offset: log.next_offset,
        fenced: Log.sealed?(log),
        floor: floor_of(state, segment_id),
        identity: state.identity
      }

      {{:ok, copy}, state}
    else
      :missing -> {:missing, state}
      {:error, reason, state} -> {{:error, reason}, state}
    end
  end

  # A failed copy is left to `open_segment/3`, which answers why it failed.
  defp copy_present(state, segment_id) do
    if Map.has_key?(state.logs, segment_id) or Map.has_key?(state.failed, segment_id) do
      :ok
    else
      case Log.segment_offsets(segment_directory(state.directory, segment_id)) do
        {:ok, []} -> :missing
        {:ok, _base_offsets} -> :ok
        {:error, reason} -> {:error, {:storage, reason}, state}
      end
    end
  end

  # The lowest end this copy can be cut to and still hold every record this process acknowledged, and every one it
  # found on disk, which an earlier process may have acknowledged.
  defp floor_of(state, segment_id),
    do: max(committed_of(state, segment_id) + 1, Map.get(state.opened_ends, segment_id, 0))

  defp storage_answer({:ok, bytes}), do: bytes
  defp storage_answer({:error, reason}), do: {:error, {:storage, reason}}

  # Writes what a push or a copy brought. Frames from another node are verified first, and only here: the ones this
  # server built are not checked again.
  defp write_payload(state, segment_id, log, {:records, records}, durability),
    do: write_records(state, segment_id, log, records, durability)

  defp write_payload(state, segment_id, log, {:frames, run}, durability) do
    case FrameRun.check(run) do
      {:ok, framed} -> write_frames(state, segment_id, log, run.format, framed, durability)
      {:error, reason} -> {:bad_frames, reason}
    end
  end

  # Appends to `segment_id`'s open `log`, either `:durable` (appended and fsynced) or `:buffered` (appended
  # only, for group commit to make durable later), and records the result in the state.
  @spec write_records(state(), term(), Log.t(), [Malachi.Log.Record.t()], :durable | :buffered) ::
          {:ok, state(), non_neg_integer(), non_neg_integer()} | {:error, term(), state()}
  defp write_records(state, segment_id, log, records, durability),
    do: write_to(state, segment_id, log, &Log.append(&1, records), durability)

  @spec write_frames(state(), term(), Log.t(), Frames.format(), [FrameRun.framed(), ...], :durable | :buffered) ::
          {:ok, state(), non_neg_integer(), non_neg_integer()} | {:error, term(), state()}
  defp write_frames(state, segment_id, log, format, framed, durability),
    do: write_to(state, segment_id, log, &Log.append_frames(&1, format, framed), durability)

  defp write_to(state, segment_id, log, append, durability) do
    case write(log, append, durability) do
      {:ok, log, first, last} ->
        {:ok, put_log(state, segment_id, log), first, last}

      {:error, reason, latest_log} ->
        {:error, {:storage, reason}, fail_segment(put_log(state, segment_id, latest_log), segment_id, reason)}
    end
  end

  # A failure answers the NEWEST log along with the reason, because that is the one `fail_segment/3` has
  # to close: an append that reaches a segment's next file opens it, and only the appended log holds that
  # descriptor. `Log.append/2` closes a file it opened and then failed to write, so after a failed append
  # the newest log is the one we started with.
  defp write(log, append, :buffered) do
    case append.(log) do
      {:ok, _log, _first, _last} = appended -> appended
      {:error, reason} -> {:error, reason, log}
    end
  end

  defp write(log, append, :durable) do
    case append.(log) do
      {:ok, appended, first, last} ->
        case Log.sync(appended) do
          {:ok, synced} -> {:ok, synced, first, last}
          {:error, reason} -> {:error, reason, appended}
        end

      {:error, reason} ->
        {:error, reason, log}
    end
  end

  # Runs one whole-log `operation` (`Log.sync/1`, `Log.flush/1`) on `segment_id`'s open log and records the
  # result, failing the segment when it fails.
  defp run_log(state, segment_id, log, operation) do
    case operation.(log) do
      {:ok, log} -> {:ok, put_log(state, segment_id, log), log}
      {:error, reason} -> {:error, {:storage, reason}, fail_segment(state, segment_id, reason)}
    end
  end

  defp flush_log(state, segment_id, log) do
    if Log.pending?(log), do: run_log(state, segment_id, log, &Log.sync/1), else: {:ok, state, log}
  end

  # Syncs every log holding buffered records, failing each one whose sync fails.
  defp sync_pending(state) do
    Enum.reduce(state.logs, state, fn {segment_id, log}, acc ->
      case flush_log(acc, segment_id, log) do
        {:ok, acc, _log} -> acc
        {:error, _reason, acc} -> acc
      end
    end)
  end

  # Latches `segment_id` as failed on this server. It decides nothing about the segment beyond this copy:
  # sealing it where it can still be served is the heal pass's job, which finds it via
  # `failed_segments/3`.
  @spec fail_segment(state(), term(), term()) :: state()
  defp fail_segment(state, segment_id, reason) do
    # A reader kept open for a copy latched earlier is closed too: whether the new latch still lets it read is
    # decided on the next read (`read_segment/3`), which opens it again.
    state = close_damaged(state, segment_id)
    {log, logs} = Map.pop(state.logs, segment_id)
    lost_buffer? = log != nil and Log.pending?(log)
    if log, do: :ok = Log.close(log)

    # Every caller parked on this segment is answered now. Their records either never became durable
    # here or cannot be vouched for, and leaving them parked would only turn this failure into a
    # misleading `:no_quorum` when their timers fire.
    {inflight, inflight_by_segment} = Map.pop(state.inflight, segment_id, [])
    {queued, pending_by_segment} = Map.pop(state.pending, segment_id, :queue.new())
    reply = {:error, {:storage, reason}}

    for batch <- inflight ++ Enum.map(:queue.to_list(queued), &elem(&1, 0)) do
      Process.cancel_timer(batch.timer)
      reply_batch(batch, reply)
    end

    Logger.error(I18n.t(:replication_segment_storage_failed, segment_id: inspect(segment_id), reason: inspect(reason)))
    Telemetry.storage_failure(segment_id, reason)

    %{
      state
      | logs: logs,
        trackers: Map.delete(state.trackers, segment_id),
        committed: Map.delete(state.committed, segment_id),
        opened_ends: Map.delete(state.opened_ends, segment_id),
        inflight: inflight_by_segment,
        pending: pending_by_segment,
        # Deferred follower acks for records that will now never be synced here.
        pending_acks: Map.reject(state.pending_acks, fn {{acked, _source}, _last} -> acked == segment_id end),
        failed: Map.put(state.failed, segment_id, reason),
        lost_unflushed:
          if(lost_buffer?, do: Map.put(state.lost_unflushed, segment_id, reason), else: state.lost_unflushed)
    }
  end

  defp read_segment(state, segment_id, read) do
    cond do
      # A copy latched for its damaged tail still reads up to the damage, as it did before anything asked it for
      # an end: the latch stops writes and every answer about where the segment ends, not the records it can
      # vouch for. A copy latched for anything else is the disk failing, and is not read.
      Map.get(state.failed, segment_id) == :damaged_tail ->
        read_damaged(state, segment_id, read)

      Map.has_key?(state.failed, segment_id) ->
        {:reply, storage_error(state, segment_id), state}

      Map.has_key?(state.logs, segment_id) ->
        read_open(state, segment_id, read)

      # Cold read: a restarted server holds durable segments nothing has opened yet, and only the
      # append path used to open them, so every pre-restart record answered :eof until some write
      # happened to touch its segment (the storage-chaos harness read 0 of 4592 acked records off
      # a fully healthy cluster this way). Recover from disk when files exist; reading a segment
      # this server never stored stays :eof and must not create an empty log as a side effect. A directory
      # that cannot be listed is not an empty one: it falls through to the open, which refuses the read with
      # an error and does not latch the copy.
      Log.segment_offsets(segment_directory(state.directory, segment_id)) == {:ok, []} ->
        {:reply, :eof, state}

      true ->
        # The base offset opt only seats an EMPTY log; with files present recover derives the
        # true offsets from them, so 0 here is inert.
        case open_segment(state, segment_id, 0) do
          {:ok, state, _log} -> read_open(state, segment_id, read)
          {:error, reason, state} -> {:reply, {:error, reason}, state}
        end
    end
  end

  # Reads from a segment whose log is open. `:out_of_range` is the log's own answer for an offset below
  # its start (`Malachi.Log.read/3`), not a failure, and frames that stop at a gap or damage are only reported
  # (`read_frames/5`); any other error is the copy failing to be read.
  # The log a latched copy is read through is kept apart from `state.logs`, which holds only copies in service: every
  # write, fence and end report looks there, and none of them may find this one. It is opened on the first read after
  # the latch, closed when the copy is deleted or latched again, and never written to.
  defp read_damaged(state, segment_id, read) do
    case damaged_log(state, segment_id) do
      {:ok, state, log} -> answer_read(state, segment_id, read.(log))
      :eof -> {:reply, :eof, state}
      {:error, reason} -> {:reply, {:error, {:storage, reason}}, state}
    end
  end

  defp damaged_log(state, segment_id) do
    directory = segment_directory(state.directory, segment_id)

    with :error <- Map.fetch(state.damaged_logs, segment_id),
         {:ok, [_ | _]} <- Log.segment_offsets(directory),
         {:ok, log} <- Log.recover(directory, state.log_opts) do
      {:ok, put_in(state.damaged_logs[segment_id], log), log}
    else
      {:ok, %Log{} = log} -> {:ok, state, log}
      {:ok, []} -> :eof
      {:error, _reason} = error -> error
    end
  end

  defp close_damaged(state, segment_id) do
    case Map.pop(state.damaged_logs, segment_id) do
      {nil, _damaged_logs} ->
        state

      {log, damaged_logs} ->
        _ = Log.close(log)
        %{state | damaged_logs: damaged_logs}
    end
  end

  defp read_open(state, segment_id, read), do: answer_read(state, segment_id, read.(Map.fetch!(state.logs, segment_id)))

  # One answer for a read of a copy in service and of one latched for its damaged tail. A storage error latches the
  # copy, and for a latched one it replaces the reason: a disk that fails a read is no longer only a rotted tail, and
  # a copy latched for it is not one the scrubber refetches onto the same disk.
  defp answer_read(state, segment_id, answer) do
    case answer do
      {:error, :out_of_range} = out_of_range ->
        {:reply, out_of_range, state}

      {:error, {reason, _offset, _what}} = found when reason in [:damaged, :offset_gap] ->
        {:reply, found, state}

      # A sealed file is opened for each read, so a node out of descriptors fails the read and says nothing of the copy.
      {:error, reason} ->
        state = if Descriptors.exhausted?(reason), do: state, else: fail_segment(state, segment_id, reason)
        {:reply, {:error, {:storage, reason}}, state}

      records_or_eof ->
        {:reply, records_or_eof, state}
    end
  end

  defp put_log(state, segment_id, log), do: put_in(state.logs[segment_id], log)

  # A cached log whose cut changed the disk but could not be reopened has a closed handle, so it leaves the cache.
  # Nothing is latched: the next request opens the segment again and answers with what it finds.
  defp forget_log(state, segment_id) do
    case Map.pop(state.logs, segment_id) do
      {nil, _logs} ->
        state

      {log, logs} ->
        _ = Log.close(log)
        %{state | logs: logs}
    end
  end

  # The on-disk mapping lives in Malachi.Storage.Layout: the scrubber reads the same directories to
  # verify their checksums, and a second copy of this rule could drift from the writer's.
  defp segment_directory(base, segment_id), do: Layout.segment_directory(base, segment_id)

  defp settled_marker_path(directory), do: Path.join(directory, "SETTLED")

  # A single path segment that is not a parent reference. Mirrors the defense in
  # `Malachi.Storage.Layout`, at the other end of the same path.
  defp safe_name?(name) do
    is_binary(name) and name not in ["", ".", ".."] and not String.contains?(name, "/")
  end

  # Closes the log this directory holds, if it is open here, and removes the directory either way,
  # reporting the removal in both cases.
  #
  # The open case used to be `Log.delete/1`, which closes and then removes best effort and always answers
  # `:ok`. That contract is right where it came from: `{:delete, segment_id}` runs after the control
  # plane dropped the segment, and a file nothing lists any more is harmless, which is exactly the
  # leftover `Malachi.Retention.OrphanSweeper` exists to reclaim later. It is wrong for the sweeper
  # itself, whose entire answer is whether the directory is gone: a failed removal came back as `:ok`,
  # the pass reported the directory under `removed`, and `malachi_retention_orphan_directories_removed`
  # moved for a directory still on disk, which is the counter an operator reads against the one for
  # directories left behind. So the close and the removal are split and both branches end in the same
  # reporting removal.
  #
  # The caller forgets the log either way, including after a failed removal. The log is closed by then,
  # so leaving it in `state.logs` would keep a handle nothing can use; the directory that survived is
  # opened again from disk if anything writes to it, and the next sweep retries it through the branch
  # below, where it is no longer open here.
  defp drop_directory(state, name) do
    Enum.each(state.damaged_logs, fn {segment_id, log} ->
      if in_directory?(state, segment_id, name), do: Log.close(log)
    end)

    case open_log_in(state, name) do
      {_segment_id, log} ->
        _ = Log.close(log)
        remove_directory(state, name)

      nil ->
        remove_directory(state, name)
    end
  end

  defp remove_directory(state, name) do
    case File.rm_rf(Path.join(state.directory, name)) do
      {:ok, _removed} -> :ok
      {:error, reason, _path} -> {:error, reason}
    end
  end

  defp forget_directory(state, name) do
    state = %{
      state
      | damaged_logs: Map.reject(state.damaged_logs, fn {id, _log} -> in_directory?(state, id, name) end),
        damaged_work: forget_damaged_work(state.damaged_work, &in_directory?(state, &1, name))
    }

    case open_log_in(state, name) do
      {segment_id, _log} ->
        %{
          state
          | logs: Map.delete(state.logs, segment_id),
            failed: Map.delete(state.failed, segment_id),
            lost_unflushed: Map.delete(state.lost_unflushed, segment_id),
            opened_ends: Map.delete(state.opened_ends, segment_id)
        }

      nil ->
        state
    end
  end

  # `state.logs` is keyed by segment id and the directory mapping is one-way, so the only way to ask
  # "which open log lives in this directory" is to map every open id forward and compare.
  defp open_log_in(state, name) do
    Enum.find(state.logs, fn {segment_id, _log} -> in_directory?(state, segment_id, name) end)
  end

  defp in_directory?(state, segment_id, name), do: Path.basename(segment_directory(state.directory, segment_id)) == name

  # --- the measurement and release of a copy with a damaged tail ---

  # A finished answer for the same request over files that have not changed is the answer; work running, for this
  # copy or another, is waited for; anything else starts it. Started in a monitored process that exits with its
  # result, so a crash in it is a message here and never this server's.
  #
  # Linked while it runs, from the moment it is spawned, and unlinked before it exits: a server that stops takes its
  # work with it, so no worker left behind writes a manifest or a seal marker into a directory a restarted server
  # has opened, or deleted, or releases a copy in parallel with the new server's own release.
  defp damaged_work(state, {segment_id, request}, work) do
    directory = segment_directory(state.directory, segment_id)
    identity = {files_identity(directory), request}
    {kind, waiting} = if request == :measure, do: {:measure, :measuring}, else: {:release, :releasing}

    case {state.damaged_work, Map.get(state.damaged_work.done, segment_id)} do
      {_work, {^kind, ^identity, answer}} ->
        {:reply, answer, state}

      {%{running: %{}}, _done} ->
        {:reply, waiting, state}

      {%{done: done} = damaged_work, _stale_or_none} ->
        {_pid, monitor} = :erlang.spawn_opt(linked_work(self(), identity, directory, work), [:link, :monitor])
        running = %{monitor: monitor, segment_id: segment_id, kind: kind, stale?: false}
        damaged_work = %{damaged_work | running: running, done: Map.delete(done, segment_id)}
        {:reply, waiting, %{state | damaged_work: damaged_work}}
    end
  end

  defp linked_work(server, identity, directory, work) do
    fn ->
      result =
        try do
          work.(directory)
        after
          Process.unlink(server)
        end

      exit({:damaged_work, identity, result})
    end
  end

  # A copy with no latch: remembered as released, absent here, or opened as a write would open it, which latches
  # one whose damage is still undeclared.
  defp release_unlatched(state, {segment_id, _release} = request, work) do
    cond do
      MapSet.member?(state.damaged_work.released, segment_id) ->
        {:reply, :ok, state}

      Log.segment_offsets(segment_directory(state.directory, segment_id)) == {:ok, []} ->
        {:reply, :ok, state}

      true ->
        case vouching_segment(state, segment_id, 0) do
          {:ok, state, _log} -> {:reply, :ok, mark_released(state, segment_id)}
          {:error, {:storage, :damaged_tail}, state} -> damaged_work(state, request, work)
          {:error, reason, state} -> {:reply, {:error, reason}, state}
        end
    end
  end

  defp mark_released(state, segment_id),
    do: update_in(state.damaged_work.released, &MapSet.put(&1, segment_id))

  defp damaged_work_done(state, reason) do
    %{running: running} = state.damaged_work
    state = put_in(state.damaged_work.running, nil)

    case reason do
      # Work over a copy deleted while it ran describes files that are gone.
      _any when running.stale? ->
        state

      {:damaged_work, identity, answer} ->
        damaged_answer(state, running, identity, answer)

      # A crash is this code failing, not the copy: logged, nothing kept, and the copy's latch left as it was, so
      # the next pass asks again.
      crash ->
        Logger.error(
          I18n.t(:damaged_copy_work_crashed,
            segment_id: inspect(running.segment_id),
            kind: running.kind,
            reason: inspect(crash, limit: 20)
          )
        )

        state
    end
  end

  defp damaged_answer(state, %{kind: :release, segment_id: segment_id}, _identity, :ok) do
    # A release clears only the latch it was for: a copy latched since for its device failing keeps that latch.
    state = close_damaged(state, segment_id)

    if Map.get(state.failed, segment_id) == :damaged_tail,
      do: mark_released(%{state | failed: Map.delete(state.failed, segment_id)}, segment_id),
      else: state
  end

  defp damaged_answer(state, %{kind: :release, segment_id: segment_id}, identity, {:error, refusal})
       when refusal in [:undeclared_damage, :end_past_seal] do
    Logger.error(I18n.t(:damaged_copy_release_refused, segment_id: inspect(segment_id), reason: refusal))
    keep_damaged_answer(state, segment_id, {:release, identity, {:error, refusal}})
  end

  # A release the device failed is a failing copy, latched for that failure like any other write here.
  defp damaged_answer(state, %{kind: :release, segment_id: segment_id}, _identity, {:error, reason}) do
    if Map.get(state.failed, segment_id) == :damaged_tail,
      do: fail_segment(state, segment_id, reason),
      else: state
  end

  defp damaged_answer(state, %{kind: :measure, segment_id: segment_id}, identity, answer) do
    # The device failing is not kept: the next call measures again. Any other answer is the file's, and kept.
    if device_failure?(answer) do
      Logger.warning(I18n.t(:damaged_copy_measure_failed, segment_id: inspect(segment_id), reason: inspect(answer)))
      state
    else
      keep_damaged_answer(state, segment_id, {:measure, identity, answer})
    end
  end

  defp keep_damaged_answer(state, segment_id, entry),
    do: put_in(state.damaged_work.done[segment_id], entry)

  defp device_failure?({:error, reason}) when is_atom(reason), do: true
  defp device_failure?(_answer), do: false

  defp forget_damaged_work(%{running: running, done: done, released: released}, forget?) do
    running = if running && forget?.(running.segment_id), do: %{running | stale?: true}, else: running

    %{
      running: running,
      done: Map.reject(done, fn {segment_id, _entry} -> forget?.(segment_id) end),
      released: MapSet.reject(released, forget?)
    }
  end

  # What a finished answer was measured over: each data file's name, size and inode. A file that grew, was cut,
  # replaced or added since is another copy, and its answer is worked out again.
  defp files_identity(directory) do
    case File.ls(directory) do
      {:ok, names} ->
        for name <- Enum.sort(names), String.ends_with?(name, ".log") do
          case File.stat(Path.join(directory, name)) do
            {:ok, %{size: size, inode: inode}} -> {name, size, inode}
            {:error, reason} -> {name, reason}
          end
        end

      {:error, reason} ->
        reason
    end
  end

  defp work_opts(state), do: Keyword.take(state.log_opts, [:store])
end
