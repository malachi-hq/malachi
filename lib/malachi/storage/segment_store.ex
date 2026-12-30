defmodule Malachi.Storage.SegmentStore do
  @moduledoc """
  Behaviour for a pluggable segment storage engine.

  NorthGuard's segment storage is explicitly pluggable ("fps-store" is just the primary
  implementation). Malachi mirrors that: the durable hot path lives behind this
  behaviour so the pure-Elixir implementation (`Malachi.Storage.ElixirStore`) can later
  be swapped for a native one (Direct I/O via a Rust NIF) *only if* profiling under real
  concurrency shows the BEAM file layer to be the bottleneck. See
  `docs/ARCHITECTURE.md`.

  ## Durability contract

  `append/2` only buffers; records become durable and readable after `sync/1`, which
  must fsync before returning. `read/3` serves only committed (synced) records, never
  buffered-but-unsynced data, matching NorthGuard's "ack only committed records".

  ## Failure contract

  Every callback whose type includes `{:error, term()}` returns it when a storage operation fails (a
  full volume, a failing device, a missing permission), carrying the POSIX reason the file layer
  reported (`{:error, :enospc}`), and never raises for one. `verify/3` is the one that reports such a
  failure inside its damage map instead, with the POSIX reason as `:reason`, because to a scrub a copy
  that cannot be read is a copy that is damaged here.

  A store reports a failure and decides nothing about what it means. Whether the segment is fenced,
  retried or sealed belongs to the caller (`Malachi.Cluster.ReplicationServer`), for the same reason
  `c:integrity/1` exists: the caller owns the segment id and the deployment context.

  A handle that answered an error is unusable. An operation can fail after changing the file (a write
  that landed before its sync failed), and the handle does not describe that state, so it must not be
  retried. `close/1` stays safe to call on it.
  """

  alias Malachi.Log.Record

  @typedoc "Opaque handle to an open segment, threaded through calls."
  @type handle :: term()

  @doc "Creates and opens a new, empty segment. Fails if one already exists."
  @callback open(directory :: Path.t(), segment_id :: term(), opts :: keyword()) ::
              {:ok, handle()} | {:error, term()}

  @doc "Reopens an existing segment, recovering committed state and truncating any partial trailing write."
  @callback recover(directory :: Path.t(), segment_id :: term(), opts :: keyword()) ::
              {:ok, handle()} | {:error, term()}

  @doc """
  Opens an existing *sealed* segment read-only, cheaply (no full scan): the committed
  `:record_count` and `:base_offset` are supplied by the caller (which knows them from
  log metadata) and the sparse index is loaded from the persisted sidecar.
  """
  @callback open_read(directory :: Path.t(), segment_id :: term(), opts :: keyword()) ::
              {:ok, handle()} | {:error, term()}

  @doc """
  Buffers `records` (assigning each a logical offset). Returns the updated handle and the
  first/last offsets assigned. Buffered records are durable after `sync/1`, or sooner if
  an implementation flushes automatically on a size threshold.
  """
  @callback append(handle(), [Record.t()]) ::
              {:ok, handle(), first :: non_neg_integer(), last :: non_neg_integer()}
              | {:error, term()}

  @doc """
  Buffers one batch that was already read and checked (`t:Malachi.BatchCodec.Validated.t/0`), stamping it at
  the next offset as it is, compressed or not. Only a segment whose format is `:batch` takes one; a record
  segment answers `{:error, {:wrong_format, :record}}`. Same answers as `append/2`.
  """
  @callback append_encoded(handle(), Malachi.BatchCodec.Validated.t()) ::
              {:ok, handle(), first :: non_neg_integer(), last :: non_neg_integer()}
              | {:error, term()}

  @doc """
  Buffers frames that are already encoded (`Malachi.Log.FrameRun`), consecutive and in `format`, byte for
  byte. Nothing is checked again: the caller built them or verified them. Same answers as `append/2`, plus
  `{:error, {:wrong_format, held}}` for a segment of the other format and
  `{:error, {:wrong_offset, expected, found}}` for frames that do not start at the segment's next offset.
  """
  @callback append_frames(handle(), Malachi.Log.Frames.format(), [Malachi.Log.FrameRun.framed(), ...]) ::
              {:ok, handle(), first :: non_neg_integer(), last :: non_neg_integer()}
              | {:error, term()}

  @doc """
  Flushes buffered records and makes them durable. After this, appended records are committed and
  readable. An implementation may skip the sync when nothing is buffered, so callers must not use
  this as a barrier for writes made through anything but `append/2`.
  """
  @callback sync(handle()) :: {:ok, handle()} | {:error, term()}

  @doc """
  Reads up to `max_records` committed records starting at logical `offset`.
  Returns `:eof` if `offset` is at or beyond the committed end.
  """
  @callback read(handle(), offset :: non_neg_integer(), max_records :: pos_integer()) ::
              {:ok, [Record.t()]} | :eof | {:error, term()}

  @doc """
  Reads committed frames as they are stored, for another replica to append byte for byte: whole frames, the
  first one starting at `offset` and none reaching past `to_offset`, about `max_bytes` of them and always at
  least one. Every frame's checksum is verified and no batch is inflated, except the one `to_offset` falls
  inside, which is cut to the records below it.

  Answers `{:ok, run}` (`t:Malachi.Log.FrameRun.run/0`), `:eof` when nothing is committed in the range, or:

    * `{:inside, last}` - `offset` falls inside a frame whose last record is at `last`
    * `{:error, {:offset_gap, expected, found}}` - the next frame does not start where the one before ended
    * `{:error, {:damaged, offset, reason}}` - the frame at `offset` cannot be read

  Frames before a gap or damage are answered first, and the call that starts at it reports it. Any other
  error is a storage failure.
  """
  @callback read_frames(
              handle(),
              offset :: non_neg_integer(),
              to_offset :: non_neg_integer(),
              max_bytes :: pos_integer()
            ) :: {:ok, Malachi.Log.FrameRun.run()} | :eof | {:inside, non_neg_integer()} | {:error, term()}

  @typedoc "How much one `c:read_batches/4` reads: about `max_bytes`, and no frame above `max_frame` bytes."
  @type read_limits :: %{max_bytes: pos_integer(), max_frame: pos_integer()}

  @doc """
  Reads committed frames as they are stored, for a consumer: whole frames, the first one HOLDING `offset`, so it can
  start below it, and the others while they end within `max_records` of `offset`. The first is answered whole however
  many records it holds, and nothing is decoded: the reader takes from the run the records it asked for. Nor is any
  CRC checked: the frames were followed by their headers, and the reader checks each one it uses.

  Answers as `c:read_frames/4` does, without `{:inside, last}`, or `{:large_frame, bytes}` when a frame on the way
  claims more than `max_frame`, which is then not read. The claim comes from a header nothing has verified.
  """
  @callback read_batches(handle(), offset :: non_neg_integer(), max_records :: pos_integer(), read_limits()) ::
              {:ok, Malachi.Log.FrameRun.run()} | :eof | {:large_frame, pos_integer()} | {:error, term()}

  @doc "Flushes, fsyncs, and seals the segment (immutable). Subsequent `append/2` must fail."
  @callback seal(handle()) :: {:ok, handle()} | {:error, term()}

  @doc """
  Truncates the segment so that `end_offset` becomes the offset after its last record, dropping every
  record at or above it, and makes the result durable before answering.

  The only callback that destroys committed bytes on purpose, and the only one allowed on a SEALED
  segment. It exists because a copy can recover holding records past the length the control plane
  recorded for its segment, and a seal that does not reach the bytes is a seal in name only
  (`Malachi.Cluster.SealedOverrun`). A sealed segment is immutable in the sense that matters, which is
  that no new offset is ever issued inside it; bringing a copy DOWN to the recorded length issues
  nothing and is what makes the record of the seal true.

  Three refusals, none of them optional:

    * an `end_offset` below the segment's base offset answers `{:error, :below_base_offset}`, since a
      segment cannot hold fewer than zero records and the caller has asked about the wrong segment;
    * a handle with records still buffered answers `{:error, :pending_records}`, because they describe
      bytes the file does not have yet and truncating around them is meaningless;
    * a handle that refuses appends refuses this too, with the same reason, because the bytes it chose
      to preserve are exactly the ones a truncation would rewrite.

  An `end_offset` at or above the segment's own end is a no-op that answers `{:ok, handle}`: a copy
  that is short of the recorded length is a different defect, repaired by refetching from a peer.
  """
  @callback truncate_to(handle(), end_offset :: non_neg_integer()) :: {:ok, handle()} | {:error, term()}

  @doc "The logical offset the next appended record will receive."
  @callback next_offset(handle()) :: non_neg_integer()

  @doc """
  What the committed records weigh in the record frame (`Malachi.Log.Record.encoded_size/1`), whatever
  the format they are stored in: the segment's LENGTH, as every replica comparison and the sealed
  `byte_size` count it.

  It is not how large the file is, for two reasons. An implementation may size a segment's file ahead of
  its contents (`Malachi.Storage.Preallocation`), and a batch segment may store its records compressed. For
  the bytes actually stored, ask `c:stored_bytes/1`; `File.stat` answers a third question and, for a segment
  being written, answers it wrongly.
  """
  @callback logical_bytes(handle()) :: non_neg_integer()

  @doc """
  The CRC of the committed records' logical content, chained frame by frame (`Malachi.Log.Frames`): two
  copies of a segment in the same format that hold the same records answer the same hash.
  """
  @callback logical_hash(handle()) :: non_neg_integer()

  @doc """
  What the committed records say about expiry (`t:Malachi.Log.Expiry.tally/0`): how many carry a stamp and the
  latest one, or `:unknown` for a handle that did not count them, or whose file lost some.
  """
  @callback expiry(handle()) :: Malachi.Log.Expiry.tally()

  @doc "How many bytes of committed frames the segment's file holds: what retention counts against the disk."
  @callback stored_bytes(handle()) :: non_neg_integer()

  @doc """
  How the segment's records are framed on disk (`t:Malachi.Log.Frames.format/0`), or `nil` while that is not
  decided: a segment with no frame, recovered without a format.
  """
  @callback format(handle()) :: Malachi.Log.Frames.format() | nil

  @doc "The handle with `format` as its format when it has none yet, and unchanged otherwise."
  @callback adopt_format(handle(), Malachi.Log.Frames.format()) :: handle()

  @doc "Whether the segment is sealed (immutable)."
  @callback sealed?(handle()) :: boolean()

  @doc """
  What the last scan of this segment concluded: `:ok`, or a map describing the first damage found,
  with at least `:reason`, `:position` and `:unreadable_bytes`. Only `recover/3` scans, so handles
  from `open/3` and `open_read/3` answer `:ok`.

  This exists because the recovery scan already knows a segment is damaged, and a store must not
  decide what to do about it: the caller (`Malachi.Cluster.ReplicationServer`) owns the segment id
  and the deployment context, so it is the one that logs and emits the telemetry.
  """
  @callback integrity(handle()) :: :ok | map()

  @doc "Whether the segment has buffered records not yet flushed (an explicit `sync/1` is due)."
  @callback pending?(handle()) :: boolean()

  @doc "Whether an active segment has hit a seal threshold (size or age) at time `now_ms`."
  @callback should_seal?(handle(), now_ms :: non_neg_integer()) :: boolean()

  @doc """
  Closes the segment's file handle. Best-effort: it always answers `:ok`, including on a handle that
  answered an error, because a close that fails has nothing left for its caller to do.
  """
  @callback close(handle()) :: :ok

  @doc """
  Verifies a stored segment's integrity **read-only**, without opening it for writing and without
  ever repairing or truncating it: every frame's checksum is checked and the scan must consume the
  file exactly. Used by the background scrub (`Malachi.Cluster.Scrubber`) to catch corruption at
  rest, which is invisible to the byte-size probe when the damage keeps the file's length.

  Returns `{:ok, %{records: n, bytes: b}}` for an intact segment, `{:error, %{position: byte,
  reason: reason, file: path}}` for the first damaged frame, or `{:error, :enoent}` when the
  segment is not stored here (a segment deleted by retention mid-scan is not a failure).
  """
  @callback verify(directory :: Path.t(), segment_id :: term(), opts :: keyword()) ::
              {:ok, %{records: non_neg_integer(), bytes: non_neg_integer()}}
              | {:error, %{position: non_neg_integer(), reason: atom(), file: Path.t()} | :enoent}

  @doc """
  Reads a damaged segment through to its end, **read-only**, stepping over every damaged frame whose end can
  be proven, and answers every offset the segment ever assigned: its readable frames, and the stretches of
  offsets it lost, each exact or a ceiling. `:end_limit` is the base offset of the file that follows in the
  same log, when there is one. See `Malachi.Storage.ElixirStore.measure/3`.
  """
  @callback measure(directory :: Path.t(), segment_id :: term(), opts :: keyword()) ::
              {:ok, Malachi.Storage.ElixirStore.measurement()} | {:error, term()}

  @doc """
  Rewrites the segment's index from the segment itself, replacing whatever was there.

  This is the repair for a damaged index, and it needs no replica: the index is **derived** from the
  records, so a node can always rebuild its own from the segment it already holds, unlike a damaged
  segment, which has to be refetched from a peer. Only call it on a segment whose records verify, or
  the rebuilt index will faithfully describe the damage.
  """
  @callback rebuild_index(directory :: Path.t(), segment_id :: term(), opts :: keyword()) ::
              :ok | {:error, term()}
end
