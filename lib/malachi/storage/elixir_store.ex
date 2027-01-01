defmodule Malachi.Storage.ElixirStore do
  @moduledoc """
  Pure-Elixir `Malachi.Storage.SegmentStore` implementation.

  File-per-segment, append-only, with batched writes and an fsync-before-ack durability
  contract. `append/2` buffers; the buffer is flushed and fsynced on an explicit `sync/1`
  or automatically once it reaches `:flush_bytes` (default 10MB) or `:flush_count` records
  (default 20k): NorthGuard's size and count triggers. Maintains an in-memory sparse index
  (`{offset, file_position}` every `:index_interval` bytes) for seeking, kept in an `:array`
  sorted by offset so a lookup is an O(log n) binary search; the index is persisted to a
  sidecar on `seal/1` and rebuilt by scanning on `recover/3`.

  This is deliberately a plain module operating on an immutable handle (no GenServer), so
  it is deterministic and trivial to property-test. The time-based flush trigger (~10ms)
  and concurrency belong in a higher layer (`Malachi.BrokerServer`) built on top of this.

  Reads via `:file.pread/3` and writes via `:file.pwrite/3` use explicit positions, so
  the single file descriptor serves both append and random read without position races.
  Recovery scans the segment in bounded chunks, so it never loads the whole file at once.

  ## Preallocation

  With `:prealloc_bytes` set, an active segment's file is sized ahead of its writes, up to that many
  bytes (`Malachi.Storage.Preallocation`), so that appends overwrite an already-allocated region
  instead of extending the file. When and by whom the room is made is below. Measured on an `ubuntu-latest` runner in the regime the pinned ceiling
  harness runs (batch 10 x 256B, one sync per produce), that takes the per-flush p50 from 317us to
  96us, a 70% cut, against a measured noise floor of 2us. The reason is that a growing file changes
  its size on every append, and a size change is metadata the following sync has to journal; a
  1-byte sync costs 257us on a growing file and 75us on a sized one.

  It is a trade rather than a free win: it also gives up the filesystem's delayed allocation, which
  costs more than the journal saves once a flush is large. The crossover is around 170KB per flush
  and `Malachi.Storage.Preallocation` carries the measured curve.

  It costs writing those zeros (36ms for 64MB on that runner, paid a step at a time) and it changes what the
  unwritten tail looks like, which recovery has to understand: see `classify_tail/2`. The tail is
  truncated away on `seal/1` and on `close/1`, so a segment this store is not actively writing is
  byte-exact, and every size the rest of the system reads off disk keeps meaning what it meant.

  ### Who pays the zeros, and when (issue #283)

  The handle that writes a segment is owned by a process every other segment of the node waits on
  (`Malachi.Cluster.ReplicationServer`), so the zeros are never written all at once on its behalf:

    * `open/3` creates an empty file. Its room is made in steps of `:prealloc_step_bytes` (4MB by
      default): a flush that would end past the room made so far first makes room to one step past its
      end, up to `:prealloc_bytes` and never past it. One step costs a bounded write; the whole region,
      never. A pool of files zeroed ahead of time was measured against the steps and lost: its refills
      wrote whole regions while appends ran, and the appends of a burst of new segments waited longer
      behind them than behind the steps (the measurement is on #283).
    * `recover/3` does not extend a segment at all. Learning where a segment ends (the recovery after a
      restart, a probe, a cold read) must not cost a write, and before #283 it cost the whole region for
      every active segment a broker asked about. Its first flush makes room in steps, like a new one.

  ## Failures

  Every file operation's error comes back as `{:error, posix}`, per the failure contract in
  `Malachi.Storage.SegmentStore`. That includes a read that fails while recovery scans the segment:
  it is answered as the storage failure it is, never classified as damage to the bytes and recovered
  around. The one deliberate exception is preallocation: it is an optimization, so an extension that
  fails degrades the handle to an unpreallocated segment rather than failing the flush that needed the
  room, and that handle asks for no room again. It degrades only if the file can be put back to its
  previous size; when it cannot, the flush fails with the error, before writing anything (see
  `Malachi.Storage.Preallocation.extend_or_restore/4`).
  """

  @behaviour Malachi.Storage.SegmentStore

  alias Malachi.BatchCodec
  alias Malachi.BatchCodec.Validated
  alias Malachi.Log.BatchFrame
  alias Malachi.Log.Expiry
  alias Malachi.Log.FrameRun
  alias Malachi.Log.Frames
  alias Malachi.Log.Manifest
  alias Malachi.Log.Record
  alias Malachi.Log.Segment
  alias Malachi.Log.SegmentFiles
  alias Malachi.Storage.Directory
  alias Malachi.Storage.FileFormat
  alias Malachi.Storage.Preallocation
  alias Malachi.Storage.TailProof
  alias Malachi.Telemetry

  @default_index_interval 4096
  @read_window_bytes 262_144
  # Enough to see a whole frame header in either format, which is what says how long the frame is.
  @min_frame_window_bytes 64
  # One persisted sparse-index entry: `<<offset::64, position::64>>` (see persist_index/1).
  @index_entry_bytes 16
  # NorthGuard flushes a batch once it reaches ~10MB or ~20k records.
  @default_flush_bytes 10_485_760
  @default_flush_count 20_000
  # Off unless asked for. A store is a library and `open/3` writing tens of megabytes by default
  # would be hostile; `Malachi.Application` is what turns it on for a real deployment.
  @default_prealloc_bytes 0
  # How much room one extension makes: bounded, so a flush that has
  # to make room pays a few megabytes of zeros instead of the whole region (see the moduledoc).
  @default_prealloc_step_bytes 4 * 1_048_576
  # How far past the last valid frame recovery looks to tell a torn write from rot. Bounded on
  # purpose: the alternative is scanning the whole preallocated region on every damaged recovery,
  # and what a bounded window cannot see (isolated garbage stranded in the middle of the unwritten
  # tail) is not a shape any crash produces.
  @tail_window_bytes 65_536
  # How far a zero frame header has to stay zero before the scan believes it is unwritten space
  # rather than damage. A zeroed region with valid frames behind it is a real disk failure (a
  # remapped sector, a firmware bug, a power loss with a lying cache), and taking the header at face
  # value would have recovery report the segment healthy while dropping every frame past the hole.
  #
  # Nothing is taken on faith here: a zero frame header is believed only once every byte after it has
  # been read and found zero. That costs 8.2 ms per MB of tail, measured on the runner, and a blank
  # tail exists only on a segment being written, so a restart pays it once per range.
  #
  # A bounded check was tried first and does not work, which is worth recording because it looks like
  # it should. Sampling the tail catches only NON-ZERO bytes that land on a sample, and a frame
  # carries very few of them: a 3MB record whose value is zeros has about thirty, in its header. Put
  # a hole in front of it so that header falls between two samples and the record vanishes with the
  # segment reporting itself healthy. Reproduced at a 4KB sample every 64KB. The blind spot is not in
  # the interval, it is in what the samples can see, so no interval fixes it.
  @typedoc "One sparse-index entry: a logical offset and the byte position where it starts."
  @type index_entry :: {offset :: non_neg_integer(), file_position :: non_neg_integer()}

  @typedoc """
  One buffered, not-yet-flushed frame: the offset of its first record, its bytes, its size on disk, and
  its summary (`t:Malachi.Log.Frames.summary/0`: how many records, their logical size and CRC).
  """
  @type pending_frame ::
          {offset :: non_neg_integer(), frame :: iodata(), frame_size :: pos_integer(), Frames.summary()}

  @type t :: %__MODULE__{
          segment: Segment.t(),
          format: Frames.format() | nil,
          logical_bytes: non_neg_integer(),
          logical_hash: non_neg_integer(),
          expiry: Expiry.tally(),
          file_descriptor: :file.fd(),
          write_position: non_neg_integer(),
          next_offset: non_neg_integer(),
          pending: [pending_frame()],
          pending_bytes: non_neg_integer(),
          pending_count: non_neg_integer(),
          # sparse index entries kept sorted by offset in an :array for O(log n) floor lookup
          index: :array.array(),
          index_interval: pos_integer(),
          last_indexed_position: integer(),
          flush_bytes: pos_integer(),
          flush_count: pos_integer(),
          prealloc_bytes: non_neg_integer(),
          prealloc_step_bytes: pos_integer(),
          preallocated_to: non_neg_integer() | :deferred | nil,
          integrity: :ok | integrity_verdict(),
          append_refusal: nil | :damaged_tail,
          holes: [Manifest.hole()]
        }

  @typedoc """
  What the last scan of this segment concluded: `:ok`, or the first damage it hit, with the byte
  position and how much of the file could not be read. Only `recover/3` scans, so a freshly opened
  or read-only handle is `:ok` by construction.
  """
  @type integrity_verdict :: %{
          reason: atom(),
          position: non_neg_integer(),
          unreadable_bytes: non_neg_integer(),
          sealed?: boolean()
        }

  defstruct [
    :segment,
    :file_descriptor,
    # How this segment's records are framed (`Malachi.Log.Frames`): fixed for the segment's life.
    format: :record,
    # What the committed records weigh in the record frame, and the CRC of their logical content: the
    # numbers every replica comparison uses, whatever the format (`Malachi.Log.Frames`).
    logical_bytes: 0,
    logical_hash: 0,
    # What the committed records say about expiry. Unknown until a scan or an empty file says otherwise.
    expiry: :unknown,
    write_position: 0,
    next_offset: 0,
    pending: [],
    pending_bytes: 0,
    pending_count: 0,
    index: nil,
    index_interval: @default_index_interval,
    last_indexed_position: 0,
    flush_bytes: @default_flush_bytes,
    # Set by `recover/3` when an ACTIVE segment's tail was preserved rather than repaired: the handle
    # still reads, but `append/2` answers `{:error, :damaged_tail}` instead of writing over the damage.
    append_refusal: nil,
    flush_count: @default_flush_count,
    # How far this handle may still preallocate. A failed extension sets it to 0, so a device that refused
    # room once is not asked again on every flush (see `make_room/2`).
    prealloc_bytes: @default_prealloc_bytes,
    prealloc_step_bytes: @default_prealloc_step_bytes,
    # How far this handle preallocated: an integer when it made room, `:deferred` when it is allowed to and
    # has not yet (its first flush will), or `nil` when it did not and must not. It is what authorizes
    # trimming the tail on `seal/1` and `close/1`, which only `nil` skips, and it is deliberately a field
    # rather than a test on `prealloc_bytes`: a read-only
    # handle from `open_read/3` must never be able to truncate a sealed segment, whatever options it was
    # passed. A `:deferred` handle trims too: recovery can leave a tail behind it (a crash's blank space,
    # or a torn run zeroed by `discard_tail/4`) that a seal must not count as the segment's size.
    preallocated_to: nil,
    integrity: :ok,
    # The stretches a sealed file declares lost, with where reading resumes past each (`declared_holes/2`).
    # Reads and recovery step over exactly these, and over nothing else.
    holes: []
  ]

  @impl true
  def open(directory, segment_id, opts \\ []) do
    segment = Segment.new(segment_id, directory, opts)
    path = Segment.path(segment)

    # A failure between creating the file and opening it leaves an empty `.log` behind, on purpose:
    # removing a file from a volume that just failed can fail too, and the leftover is harmless. `open/3`
    # answers `:already_exists` for it, and `recover/3`, which is what reopens a segment after a restart,
    # reads an empty file as a clean one.
    index_interval = Keyword.get(opts, :index_interval, @default_index_interval)
    prealloc_bytes = Keyword.get(opts, :prealloc_bytes, @default_prealloc_bytes)

    with {:ok, format} <- requested_format(opts),
         :ok <- File.mkdir_p(directory),
         :ok <- absent(path),
         :ok <- File.touch(path),
         {:ok, file_descriptor} <- :file.open(path, [:read, :write, :raw, :binary]) do
      {:ok,
       %__MODULE__{
         segment: segment,
         file_descriptor: file_descriptor,
         format: format,
         logical_hash: Frames.empty_hash(),
         expiry: Expiry.empty(),
         next_offset: segment.base_offset,
         index: empty_index(),
         index_interval: index_interval,
         # Start "behind" by one interval so the segment's first record is always indexed.
         last_indexed_position: -index_interval,
         flush_bytes: Keyword.get(opts, :flush_bytes, @default_flush_bytes),
         flush_count: Keyword.get(opts, :flush_count, @default_flush_count),
         prealloc_bytes: prealloc_bytes,
         prealloc_step_bytes: step_bytes(opts),
         # Room is made by the flushes, in steps; with preallocation off, by nobody.
         preallocated_to: if(prealloc_bytes > 0, do: :deferred)
       }}
    end
  end

  defp step_bytes(opts), do: Keyword.get(opts, :prealloc_step_bytes, @default_prealloc_step_bytes)

  defp absent(path), do: if(File.exists?(path), do: {:error, :already_exists}, else: :ok)

  # The format a caller asks for (`:format`, `:record` by default), refused when it is not one: a typo here
  # must not quietly write the wrong frames into a segment registered as the other format.
  defp requested_format(opts) do
    format = Keyword.get(opts, :format) || :record
    if format in Frames.formats(), do: {:ok, format}, else: {:error, {:unknown_format, format}}
  end

  # The format a file holds (`Malachi.Storage.FileFormat`), checked against the one the caller expects.
  # A file that shows none (empty, blank, or damaged right at the start) holds whatever the caller says, and its
  # scan will report the damage if there is any. A file that holds the OTHER format is
  # refused: the control plane registered the segment as one format, and writing or trusting the other
  # would make this copy differ from its peers.
  #
  # A file that holds no frame yet, opened by a caller that did not say which format it expects (a read or a
  # probe that reaches a segment before its first write, after a crash left the file empty or blank), has no
  # format: `nil`, decided by the first write (`adopt_format/2`). Calling it record would make the next batch
  # write a mismatch and fail a healthy copy.
  defp file_format(file_descriptor, opts) do
    expected = Keyword.get(opts, :format)

    with {:ok, requested} <- requested_format(opts),
         {:ok, found} <- FileFormat.of(file_descriptor, expected) do
      case {found, expected} do
        {nil, nil} -> {:ok, nil}
        {nil, _expected} -> {:ok, requested}
        {^requested, _expected} -> {:ok, requested}
        {found, nil} -> {:ok, found}
        {found, _expected} -> {:error, {:format_mismatch, found, requested}}
      end
    end
  end

  @impl true
  def recover(directory, segment_id, opts \\ []) do
    segment = Segment.new(segment_id, directory, opts)
    path = Segment.path(segment)

    if File.exists?(path) do
      with :ok <- remove_orphan_rewrite(segment),
           {:ok, file_descriptor} <- :file.open(path, [:read, :write, :raw, :binary]) do
        # A recovery that fails hands back no handle, so nothing else could ever close this descriptor.
        case recover_from(segment, path, file_descriptor, opts) do
          {:ok, _store} = recovered ->
            recovered

          {:error, _reason} = error ->
            _ = :file.close(file_descriptor)
            error
        end
      end
    else
      {:error, :enoent}
    end
  end

  # A rewrite the process died in the middle of (`truncate_to/2` cutting inside a batch) left its temporary
  # file behind. The rename is the commit point, so whatever `.log` is there is the segment, old or new, and
  # the temporary file is garbage.
  defp remove_orphan_rewrite(%Segment{} = segment) do
    case File.rm(rewrite_path(segment)) do
      :ok -> :ok
      {:error, :enoent} -> :ok
      {:error, _reason} = error -> error
    end
  end

  defp rewrite_path(%Segment{directory: directory, id: id}), do: SegmentFiles.path(directory, to_string(id), :rewrite)

  defp recover_from(%Segment{} = segment, path, file_descriptor, opts) do
    with {:ok, format} <- file_format(file_descriptor, opts),
         {:ok, holes} <- declared_holes(segment, path) do
      recover_from(segment, path, file_descriptor, opts, format, holes)
    end
  end

  defp recover_from(%Segment{} = segment, path, file_descriptor, opts, format, holes) do
    index_interval = Keyword.get(opts, :index_interval, @default_index_interval)
    prealloc_bytes = Keyword.get(opts, :prealloc_bytes, @default_prealloc_bytes)

    sealed? = File.exists?(Segment.seal_marker_path(segment))

    # Scan the file in bounded chunks (never loading it whole), counting records and
    # building the sparse index. `valid_bytes` is where valid frames end. A file with declared holes is
    # walked across them, so its records past a hole are as much the segment's as those before it. The stamps are
    # counted only while every record has one: a restart must not cost a topic with no TTL a search of its records,
    # and one record without a stamp is enough to keep a segment from ever expiring whole.
    {scanned, valid_bytes, index_entries, halt, end_offset} =
      scan_segment(file_descriptor, format, segment.base_offset, index_interval, holes, :while_stamped)

    # The offsets the file spans, lost ones included: what its end is counted from.
    record_count = end_offset - segment.base_offset

    # A scan stopped by a read error is not a finding about the bytes, it is the device failing, and it is
    # answered as one, before anything classifies or repairs the tail. Recovering around it used to hand
    # back a writable handle positioned where the read gave out, so the next append overwrote bytes nobody
    # had been able to read, and the failure never reached the replication server as a storage failure.
    with :ok <- readable(halt),
         {:ok, %{size: file_size}} <- File.stat(path),
         {:ok, shape} <- tail_shape(file_descriptor, valid_bytes, file_size),
         expected = segment.base_offset + record_count,
         {classification, key} =
           proven(
             classify_tail(halt, shape),
             sealed?,
             {file_descriptor, format},
             valid_bytes,
             expected,
             file_size,
             halt
           ),
         action = action_for(classification, sealed?),
         :ok <- apply_tail_action(action, file_descriptor, valid_bytes, shape, prealloc_bytes),
         {:ok, preallocated_to} <- recovered_preallocation(action, sealed?, prealloc_bytes) do
      integrity = integrity_verdict(key, valid_bytes, shape, sealed?, prealloc_bytes > 0)

      segment = %Segment{
        segment
        | state: if(sealed?, do: :sealed, else: :active),
          byte_size: valid_bytes,
          record_count: record_count,
          sealed_at: if(sealed?, do: System.system_time(:millisecond), else: nil)
      }

      index = :array.from_list(index_entries)

      {:ok,
       %__MODULE__{
         segment: segment,
         file_descriptor: file_descriptor,
         format: format,
         logical_bytes: scanned.logical_bytes,
         logical_hash: scanned.logical_hash,
         expiry: across(scanned.expiry, holes),
         write_position: valid_bytes,
         next_offset: segment.base_offset + record_count,
         index: index,
         index_interval: index_interval,
         last_indexed_position: last_indexed_position(index, index_interval),
         flush_bytes: Keyword.get(opts, :flush_bytes, @default_flush_bytes),
         flush_count: Keyword.get(opts, :flush_count, @default_flush_count),
         prealloc_bytes: prealloc_bytes,
         prealloc_step_bytes: step_bytes(opts),
         preallocated_to: preallocated_to,
         integrity: integrity,
         append_refusal: append_refusal(action, sealed?),
         holes: holes
       }}
    end
  end

  # The holes a sealed file declares, from its version 2 manifest (`Malachi.Log.Manifest`), and only when that
  # manifest is believed: the file still has the size it was written for, the marker says the file is sealed,
  # the manifest names this file's segment directory and base offset, and its stretches are in order inside
  # the file. Anything else declares nothing, so the file reads, and is scanned, as it would without one: up to
  # its first damaged frame. A manifest that could not be opened for want of a descriptor is an error, not one
  # that declares nothing: taken for that, the holes of an intact copy would read as damage.
  defp declared_holes(%Segment{} = segment, path) do
    with true <- File.exists?(Segment.seal_marker_path(segment)),
         {:ok, %Manifest{holes: [_ | _] = holes} = manifest} <- Manifest.trusted(manifest_path(segment), path),
         true <- Manifest.describes?(manifest, Path.basename(segment.directory), segment.base_offset),
         true <- coherent_holes?(holes, segment.base_offset, manifest.stored_bytes) do
      {:ok, holes}
    else
      {:error, _no_descriptor} = error -> error
      _nothing_declared -> {:ok, []}
    end
  end

  # Each stretch starts at or past the base offset, the next ones past the end of the one before (readable
  # frames lie between two), and each resumes further into the file than the one before, never past its end.
  defp coherent_holes?([{from, _count, _bound, _resume} | _] = holes, base_offset, file_size) do
    {_offset, _position, coherent?} =
      Enum.reduce(holes, {from, 0, from >= base_offset}, fn {from, count, _bound, resume}, {lowest, position, ok?} ->
        {from + count + 1, resume, ok? and from >= lowest and count > 0 and resume > position and resume <= file_size}
      end)

    coherent?
  end

  # A preserved tail on an active segment is the one case recovery hands back a handle whose
  # `write_position` sits at the START of bytes it chose to keep. Appending there would overwrite them:
  # a frame the scan could not read may be rot, or a record written by a newer release in a format this
  # one does not know, and either way it and everything after it may have been acknowledged. So the
  # handle refuses to append, and the replication server takes that as the storage failure it is: the
  # copy leaves service and, with enough intact copies to cover every acknowledged write, the segment is
  # sealed on them and writing
  # rolls to a new one (NorthGuard: "we just seal it, make a new one, move the producers over"). A
  # sealed segment already refuses every append, so the refusal only needs to be recorded for an
  # active one.
  defp append_refusal(:preserve, false), do: :damaged_tail
  defp append_refusal(_action, _sealed?), do: nil

  # A tail classified torn is discarded, and a torn write is safe to discard only because it was never
  # acknowledged. So an active segment's torn tail is first checked for proof that its frame was written
  # whole (`Malachi.Storage.TailProof`), and kept as rot when there is any. A sealed segment skips it: its
  # tail is preserved whatever it is called. Answers the classification and the verdict key together.
  defp proven(:torn, false, {file_descriptor, format}, valid_bytes, expected, file_size, halt) do
    case TailProof.prove(file_descriptor, format || :record, valid_bytes, expected, file_size, halt) do
      {:rot, reason} -> {:rot, {:rot, reason}}
      :torn -> {:torn, :torn}
    end
  end

  defp proven(classification, _sealed?, _file, _valid_bytes, _expected, _file_size, halt),
    do: {classification, verdict_key(classification, halt)}

  defp readable({:read_error, reason}), do: {:error, reason}
  defp readable(_halt), do: :ok

  # `:preserve` means this handle does not touch the file, and that has to include preallocating it. Not
  # because extending is destructive by itself (it starts from the file's size and only ever adds room), but
  # because `preallocated_to` is what authorizes `seal/1` and `close/1` to trim back to `write_position`,
  # and `write_position` is `valid_bytes`: the byte the damage STARTS at. Setting it here would have closing
  # the handle delete the damaged frame and every valid frame behind it, which is the same loss the
  # extension itself was just fixed for, one door further along.
  #
  # An active segment is not extended here at all, only marked `:deferred`: its first flush makes the room
  # (`make_room/2`). Recovery is how a segment's end is learned, after a restart or by a probe that never
  # writes, and writing the whole region of every active segment to answer that is what held a restarted
  # broker for a quarter of a second per range (#283).
  defp recovered_preallocation(:preserve, _sealed?, _prealloc_bytes), do: {:ok, nil}
  defp recovered_preallocation(_action, true, _prealloc_bytes), do: {:ok, nil}
  defp recovered_preallocation(_action, false, 0), do: {:ok, nil}
  defp recovered_preallocation(_action, false, _prealloc_bytes), do: {:ok, :deferred}

  defp apply_tail_action(:discard_tail, file_descriptor, valid_bytes, shape, prealloc_bytes),
    do: discard_tail(file_descriptor, valid_bytes, shape, prealloc_bytes)

  defp apply_tail_action(_none_or_preserve, _file_descriptor, _valid_bytes, _shape, _prealloc_bytes), do: :ok

  @typedoc """
  What the bytes past the last valid frame are.

    * `:clean` - there are none: valid frames consumed the file exactly.
    * `:blank` - unwritten preallocated space. Not damage, and not a shape a growing segment can
      produce, since it has no room past its last write.
    * `:torn` - a write that did not finish. Either the file ended inside a frame (the only shape a
      growing segment can make) or, in a preallocated segment, a frame whose bytes stop partway and
      give out into the unwritten zeros behind it. Nothing valid follows it by construction.
    * `:rot` - a frame that is there and is wrong. Valid frames may well follow it, so these bytes
      are a peer's problem to fix and never this node's to discard.
  """
  @type tail_classification :: :clean | :blank | :torn | :rot

  @doc """
  Classifies the bytes past the last valid frame from the scan's `halt` and the shape of the tail.

  Pure, and separate from what recovery then DOES about it (`action_for/2`), because the two answer
  different questions and only one of them depends on whether the segment is sealed.

  Telling `:torn` from `:rot` is the whole difficulty, and preallocation is what makes it hard.
  While a segment grows, "the file ended inside this frame" is proof the writer died there, because
  there is nowhere else for bytes to be. A preallocated segment has no such end: a torn write leaves
  a frame header intact and its payload completed by the zeros that were already there, so it comes
  back as `:bad_crc`, exactly like rot.

  What still separates them is where the zeros start. A torn write stops partway through the frame
  and the unwritten region takes over from there, so the zeros begin INSIDE the frame the header
  describes. Rot flips bytes in a frame that was written whole, so the zeros (if any) begin at or
  after its end. That is the test, and it is bounded: it looks at one window past the damage rather
  than scanning the rest of the segment.

  The signature is not enough on its own, because some rot carries it too: a last entry with no
  headers ends in the four zeros of its header count, and a rotted length runs the scan out of bytes.
  So recovery checks a torn tail for proof that its frame was written whole before it discards it,
  and keeps it as rot when there is any (`Malachi.Storage.TailProof`, which lists the rules and what
  they cannot tell). What stays out of reach is deliberate: a last frame whose written bytes end in
  zeros beyond its last four, rotted, is still read as torn and dropped rather than reported. It is
  pinned by a test that names it. The trade is that the alternative, calling every interrupted flush
  corruption, would have every unclean restart report damage.
  """
  @spec classify_tail(:eof | :blank | {:error, atom()}, map()) :: tail_classification()
  def classify_tail(:eof, %{trailing_bytes: 0}), do: :clean
  def classify_tail(:eof, _shape), do: :torn
  def classify_tail(:blank, _shape), do: :blank

  def classify_tail({:error, _reason}, shape) do
    if shape.zeros_start_inside_frame? and shape.zeros_reach_the_end?, do: :torn, else: :rot
  end

  @doc """
  What recovery may do about a classified tail: nothing, discard it, or leave it alone and report.

  The state matters here and not in the classification, because it is about permission rather than
  about what the bytes are. The rule keys on the DAMAGE and not only on the seal marker, because a
  replica's file carries a marker only when its log rolled locally (by size or age): sealing a
  segment is a control-plane decision, so a segment the cluster considers immutable usually has no
  marker on disk, and keying the guard on the marker alone would leave the destructive path wide
  open in exactly the deployment that matters.

  `:preserve` on an active segment also withdraws permission to append: the recovered handle reads
  up to the damage and answers `{:error, :damaged_tail}` to `append/2`, since its write position is
  where the preserved bytes begin.
  """
  @spec action_for(tail_classification(), boolean()) :: :none | :discard_tail | :preserve
  def action_for(:clean, _sealed?), do: :none
  def action_for(:blank, _sealed?), do: :none
  def action_for(:torn, false), do: :discard_tail
  def action_for(:torn, true), do: :preserve
  def action_for(:rot, _sealed?), do: :preserve

  # What the recovery scan concluded, for the caller to report (this module never logs). A clean or
  # blank tail is `:ok`; anything else is described so the warning can name the byte position and
  # how much of the file is unreadable.
  #
  # `unreadable_bytes` counts the bytes past the last valid frame that are not preallocated space.
  # Without preallocation that is all of them, exactly as before, and it stays all of them even when
  # some happen to be zeros: a torn frame full of NULs is still a torn frame, and the number is
  # meant to say what recovery dropped. With preallocation the blank tail comes off, because
  # reporting a fresh 64MB segment as having 64MB unreadable would make the number meaningless.
  defp integrity_verdict(:clean, _valid_bytes, _shape, _sealed?, _preallocated?), do: :ok
  defp integrity_verdict(:blank, _valid_bytes, _shape, _sealed?, _preallocated?), do: :ok

  # `:incomplete` whichever way the scan hit it: the file ending inside a frame and a frame giving
  # out into unwritten space are the same event, a write that did not finish, and callers that
  # already handle the first must not have to learn a second name for it.
  defp integrity_verdict(:torn, valid_bytes, shape, sealed?, preallocated?) do
    verdict_map(:incomplete, valid_bytes, shape, sealed?, preallocated?)
  end

  defp integrity_verdict({:rot, reason}, valid_bytes, shape, sealed?, preallocated?) do
    verdict_map(reason, valid_bytes, shape, sealed?, preallocated?)
  end

  defp verdict_map(reason, valid_bytes, shape, sealed?, preallocated?) do
    %{
      reason: reason,
      position: valid_bytes,
      unreadable_bytes: unreadable_bytes(shape, preallocated?),
      sealed?: sealed?
    }
  end

  defp unreadable_bytes(shape, true), do: shape.trailing_bytes - shape.blank_tail_bytes
  defp unreadable_bytes(shape, false), do: shape.trailing_bytes

  # Reads one bounded window past the last valid frame and describes it, which is the only part of
  # the torn-versus-rot decision that touches the disk.
  #
  #   * `trailing_bytes` - how much of the file is past the last valid frame at all.
  #   * `written_bytes` - the leading run of the tail that is not zeros, so the extent of what a
  #     torn write actually left behind.
  #   * `blank_tail_bytes` - the rest, when the tail ends in zeros. The window is bounded, so zeros
  #     that fill it are taken to continue to the end of the file: garbage stranded past the window
  #     is not a shape a crash makes, and refusing to look for it is what keeps recovery O(1) in
  #     the size of the preallocated region.
  #   * `zeros_start_inside_frame?` - whether the zeros begin before the end of the frame the
  #     damaged header claims. A frame whose header is itself unreadable has no claimed end, so the
  #     answer is false and the tail is treated as rot, which is the conservative direction.
  #   * `zeros_reach_the_end?` - whether the tail ends in zeros at all.
  # A tail that cannot be read is an error, not an empty tail: read as empty, it classified as whatever an
  # empty tail would have been, and recovery went on to act on bytes it never saw.
  defp tail_shape(file_descriptor, valid_bytes, file_size) do
    trailing_bytes = max(file_size - valid_bytes, 0)
    window = min(@tail_window_bytes, trailing_bytes)

    case :file.pread(file_descriptor, valid_bytes, window) do
      {:ok, chunk} -> widen(file_descriptor, valid_bytes, file_size, chunk, shape_of(chunk, trailing_bytes))
      :eof -> {:ok, shape_of(<<>>, trailing_bytes)}
      {:error, _reason} = error -> error
    end
  end

  # A window with no zeros in it, opening a frame that claims more than the window, says nothing about
  # where the write stopped: a frame larger than the window is ordinary in a batch segment. So the zeros
  # are looked for up to the end the frame declares, when that end is inside the file, and the shape is
  # taken from where they start. That is what lets a write interrupted past the window still read as
  # torn, and it is what the discard zeroes up to: stopping at the window would leave the rest of the
  # torn frame past the write position, where smaller appends would not cover it.
  defp widen(file_descriptor, valid_bytes, file_size, chunk, %{written_bytes: written} = shape)
       when written == byte_size(chunk) and written > 0 and shape.trailing_bytes > written do
    claimed = claimed_frame_size(chunk, written)
    frame_end = valid_bytes + claimed

    with true <- claimed > written and frame_end <= file_size,
         {:ok, last_written} <- last_written(file_descriptor, valid_bytes + written, frame_end),
         true <- last_written < frame_end,
         {:ok, blank_after?} <- blank_window_at(file_descriptor, frame_end, file_size) do
      written = last_written - valid_bytes

      {:ok,
       %{
         shape
         | written_bytes: written,
           blank_tail_bytes: if(blank_after?, do: shape.trailing_bytes - written, else: 0),
           zeros_start_inside_frame?: true,
           zeros_reach_the_end?: blank_after?
       }}
    else
      {:error, _reason} = error -> error
      _whole_or_beyond_the_file -> {:ok, shape}
    end
  end

  defp widen(_file_descriptor, _valid_bytes, _file_size, _chunk, shape), do: {:ok, shape}

  # Where the last written byte in `[from, to)` ends, searching back from `to` a window at a time, or
  # `from` when the whole range is zeros.
  defp last_written(_file_descriptor, from, to) when to <= from, do: {:ok, from}

  defp last_written(file_descriptor, from, to) do
    start = max(from, to - @tail_window_bytes)

    case :file.pread(file_descriptor, start, to - start) do
      {:ok, chunk} ->
        case non_zero_prefix(chunk) do
          0 -> last_written(file_descriptor, from, start)
          length -> {:ok, start + length}
        end

      :eof ->
        {:ok, from}

      {:error, _reason} = error ->
        error
    end
  end

  # Whether the window at `position` is unwritten, the same bounded look `shape_of/2` takes.
  defp blank_window_at(_file_descriptor, position, file_size) when position >= file_size, do: {:ok, true}

  defp blank_window_at(file_descriptor, position, file_size) do
    case :file.pread(file_descriptor, position, min(@tail_window_bytes, file_size - position)) do
      {:ok, chunk} -> {:ok, all_zero?(chunk)}
      :eof -> {:ok, true}
      {:error, _reason} = error -> error
    end
  end

  defp shape_of(bytes, trailing_bytes) do
    written_bytes = non_zero_prefix(bytes)
    ends_in_zeros? = written_bytes < byte_size(bytes)

    %{
      trailing_bytes: trailing_bytes,
      written_bytes: written_bytes,
      blank_tail_bytes: if(ends_in_zeros?, do: trailing_bytes - written_bytes, else: 0),
      zeros_start_inside_frame?: written_bytes < claimed_frame_size(bytes, written_bytes),
      zeros_reach_the_end?: ends_in_zeros?
    }
  end

  # Whether everything from `position` to the end of the file is zero. Reads in the same bounded
  # windows the scan uses and stops at the first non-zero byte, so the expensive answer is the
  # reassuring one: a segment with data behind the hole bails almost immediately and a healthy one
  # pays in full.
  defp blank_from(file_descriptor, position) do
    case :file.pread(file_descriptor, position, @read_window_bytes) do
      {:ok, chunk} ->
        if all_zero?(chunk), do: blank_from(file_descriptor, position + byte_size(chunk)), else: :written

      :eof ->
        :blank

      # A descriptor that cannot be read vouches for nothing, neither unwritten space nor data behind a
      # hole, so the scan hands the read error on rather than guessing either way.
      {:error, _reason} = error ->
        error
    end
  end

  defp all_zero?(binary), do: binary == :binary.copy(<<0>>, byte_size(binary))

  # Where the trailing run of zeros starts, as a length from the front. A window that is entirely
  # zeros answers 0, and one with no zeros at all answers its own size.
  defp non_zero_prefix(bytes), do: non_zero_prefix(bytes, byte_size(bytes))
  defp non_zero_prefix(_bytes, 0), do: 0

  defp non_zero_prefix(bytes, length) do
    case :binary.at(bytes, length - 1) do
      0 -> non_zero_prefix(bytes, length - 1)
      _non_zero -> length
    end
  end

  # How long the damaged frame says it is, from its own header. Zero when the header is not a frame
  # header at all, which makes `zeros_start_inside_frame?` false: with no claimed extent there is
  # nothing to say the write stopped short, so the bytes are treated as rot.
  defp claimed_frame_size(bytes, written_bytes), do: Frames.claimed_size(bytes, written_bytes)

  # Drops the bytes a torn write left behind. Without preallocation that means truncating the file,
  # which is what has always happened. With it, truncating would throw away the preallocated region
  # itself, so the damaged run is overwritten with zeros instead: the next append starts at
  # `valid_bytes` and covers it anyway, and zeroing it now restores the invariant that everything
  # past the last valid frame is unwritten space, which is what keeps a recovered replica's file
  # byte-identical to one that never crashed.
  defp discard_tail(file_descriptor, valid_bytes, _shape, 0) do
    with {:ok, _position} <- :file.position(file_descriptor, valid_bytes) do
      :file.truncate(file_descriptor)
    end
  end

  defp discard_tail(file_descriptor, valid_bytes, shape, _prealloc_bytes) do
    Preallocation.extend(file_descriptor, valid_bytes, valid_bytes + shape.written_bytes, :zeros)
  end

  # Makes room for a flush that will end at `end_position`, a step at a time (see the moduledoc): when that
  # end is past the room made so far, the room grows to one step past it, never past `prealloc_bytes`. A
  # flush that ends inside the room changes no size, which is the saving preallocation exists for, so it is
  # only the flush that crosses the room's edge that pays for the next step. A segment that already has its
  # whole room, or does not preallocate, is left as it is.
  #
  # The sync is not optional, and it was measured. Preallocating leaves the region dirty in the page
  # cache, and without a sync the commits that follow inherit that writeback: in the batch 1024 x 1KB
  # case the per-flush p99 went from 23.7ms growing to 72.0ms preallocated, three times worse. Paying it
  # with the extension is what keeps it a property of making room rather than of committing records.
  # `Preallocation.extend_or_restore/4` syncs before it answers.
  #
  # Preallocation is an optimization, and a segment works without it, so an extension that fails degrades
  # to the behavior this store had before it existed rather than failing the flush. ENOSPC is the
  # realistic trigger, and it is not hidden: the append that follows still reports a full volume. The file
  # is put back to the size it had first, and the handle stops asking (`prealloc_bytes` goes to 0), so a
  # device that refused room once is not asked again on every flush. The room made before the failure
  # still authorizes trimming: everything past `write_position` is zeros this handle or a crash put there.
  #
  # Putting the file back can fail too, and that one does NOT degrade: the file may keep zeros past its
  # last record that nothing is authorized to trim, and a sealed segment is measured off its file size, so
  # those zeros would enter the sealed `byte_size` and make every intact copy on the other replicas look
  # short. The flush fails instead, which the replication server treats as the storage failure it is.
  defp make_room(%__MODULE__{prealloc_bytes: 0} = store, _end_position), do: {:ok, store}
  defp make_room(%__MODULE__{preallocated_to: nil} = store, _end_position), do: {:ok, store}

  defp make_room(%__MODULE__{} = store, end_position) do
    case file_size(store) do
      {:ok, size} ->
        target = min(store.prealloc_bytes, end_position + store.prealloc_step_bytes)

        if size >= store.prealloc_bytes or end_position <= size,
          do: {:ok, %{store | preallocated_to: size}},
          else: extend_room(store, size, target)

      # A size that cannot be read degrades like an extension that fails, with nothing to put back.
      {:error, _reason} ->
        {:ok, %{store | prealloc_bytes: 0}}
    end
  end

  # The file's size, from what the handle knows when it can: the room it made, or the records it wrote
  # past it. A `:deferred` handle has made none, so it asks the file, which may still hold the blank tail
  # of a process that died writing it. The extension always starts here, never at `write_position`: the
  # bytes between the two are room already made, and for a recovered segment they are what recovery
  # decided about its tail.
  defp file_size(%__MODULE__{preallocated_to: :deferred} = store), do: Preallocation.file_size(store.file_descriptor)
  defp file_size(%__MODULE__{} = store), do: {:ok, max(store.preallocated_to, store.write_position)}

  defp extend_room(store, size, target) do
    case Preallocation.extend_or_restore(store.file_descriptor, size, target, :zeros) do
      :extended -> {:ok, %{store | preallocated_to: target}}
      :restored -> {:ok, %{store | preallocated_to: size, prealloc_bytes: 0}}
      {:error, _reason} = error -> error
    end
  end

  # Gives back the preallocated tail, so a segment this store is no longer writing is byte-exact.
  # It is what keeps every file size the rest of the system reads meaning what it meant: the sparse
  # index sidecar, `Malachi.Cluster.Scrubber`, retention's `byte_size`, and the lost-copy probe in
  # `Malachi.Cluster.SelfHealing` all measure sealed segments off disk.
  defp trim_tail(%__MODULE__{preallocated_to: nil}), do: :ok

  defp trim_tail(%__MODULE__{} = store) do
    with {:ok, _position} <- :file.position(store.file_descriptor, store.write_position) do
      :file.truncate(store.file_descriptor)
    end
  end

  @impl true
  def verify(directory, segment_id, opts \\ []) do
    segment = Segment.new(segment_id, directory, opts)
    path = Segment.path(segment)

    if File.exists?(path) do
      case :file.open(path, [:read, :raw, :binary]) do
        {:ok, file_descriptor} ->
          # A scrub reaches this without the segment's options (it walks a directory, not a handle),
          # so an unstated preallocation makes the reported `unreadable_bytes` conservative rather
          # than wrong: a blank tail is already `:ok` by classification, and only the size attached to
          # real damage is affected.
          preallocated? = Keyword.get(opts, :prealloc_bytes, @default_prealloc_bytes) > 0

          try do
            verify_open(segment, path, file_descriptor, opts, preallocated?)
          after
            :file.close(file_descriptor)
          end

        {:error, reason} ->
          unreadable(path, reason)
      end
    else
      {:error, :enoent}
    end
  end

  defp verify_open(segment, path, file_descriptor, opts, preallocated?) do
    case file_format(file_descriptor, opts) do
      {:ok, format} ->
        # Damage the file holds beyond what is declared makes the holes moot: the scan then stops at the first
        # damaged frame, declared or not, and reports it.
        holes =
          case file_holes(segment, path, file_descriptor, format, opts) do
            {:ok, holes} -> holes
            {:error, _undeclared_or_unreadable} -> []
          end

        {scanned, valid_bytes, halt} = check_scan(file_descriptor, format, segment.base_offset, holes)

        # Frames first: with the segment itself damaged the sidecar's verdict is moot, and
        # rebuilding an index over damaged frames would only bake the damage in.
        with {:ok, counts} <- verdict(file_descriptor, path, scanned, valid_bytes, halt, preallocated?),
             counts = Map.merge(counts, %{format: format, holes: holes}),
             {:ok, counts} <- verify_index(segment, format, file_descriptor, valid_bytes, counts),
             {:ok, counts} <- verify_manifest(segment, counts) do
          {:ok, reported(counts)}
        end

      {:error, {:format_mismatch, _found, _requested} = reason} ->
        {:error, %{position: 0, reason: reason, unreadable_bytes: 0, file: path}}

      {:error, reason} ->
        unreadable(path, reason)
    end
  end

  # What `verify/3` answers: the scan's counts, and the holes it walked across when there were any.
  defp reported(%{holes: []} = counts), do: Map.drop(counts, [:holes, :file_size])
  defp reported(counts), do: Map.delete(counts, :file_size)

  # A segment that cannot be opened or measured is reported the way a frame that cannot be read already
  # is: damage at byte 0 carrying the POSIX reason, because to a scrub a copy nobody can read is damaged.
  # Except `:enoent`, which keeps its own meaning: the segment was removed between the existence check
  # and the open (retention, mid-scan), and a deleted segment is not a damaged one.
  defp unreadable(_path, :enoent), do: {:error, :enoent}

  defp unreadable(path, reason),
    do: {:error, %{position: 0, reason: reason, unreadable_bytes: 0, file: path}}

  # The sparse index sidecar has no checksum of its own and is trusted by every sealed read, so the
  # scrub checks it too: each entry must point at the start of a real frame whose record carries the
  # offset the entry claims. An absent sidecar is not damage (reads simply scan from the start), and
  # a rotted one is repairable locally by `rebuild_index/3`, since the index is derived from the
  # segment and never holds anything the segment does not.
  defp verify_index(segment, format, file_descriptor, valid_bytes, counts) do
    index_path = Segment.index_path(segment)

    case File.read(index_path) do
      {:ok, binary} ->
        entries = parse_index(binary, [])

        cond do
          # A sidecar is a whole number of fixed-size entries, so a remainder means the file was cut
          # mid-entry. Counting the parsed entries cannot see that: `parse_index/2` drops the partial
          # tail, so the count always equals what the file size implies, damaged or not.
          rem(byte_size(binary), @index_entry_bytes) != 0 ->
            {:error, index_damage(index_path, valid_bytes, :trailing_bytes)}

          bad = Enum.find(entries, &bad_index_entry?(&1, format, file_descriptor, valid_bytes)) ->
            {:error, index_damage(index_path, elem(bad, 1), :entry)}

          true ->
            {:ok, counts}
        end

      {:error, :enoent} ->
        {:ok, counts}

      {:error, reason} ->
        {:error, index_damage(index_path, 0, reason)}
    end
  end

  # The manifest is derived from the file like the index, so it is checked the same way: against a scan.
  # Absent is fine (a file sealed before manifests, or not sealed at all); present, every number it
  # carries must be what the scan just found, or it is reported for a local rewrite.
  #
  # Only a file its own store sealed carries a manifest that vouches for it (`seal/1` writes the manifest, then
  # the marker). Any other manifest is a cache a probe left on a copy it measured (`Malachi.Log`), believed
  # only while the file keeps the size it recorded and rewritten by the next scan, so it is not this check's to
  # judge: a cache that went stale as the copy was caught up, or that a power loss left torn, is not damage.
  defp verify_manifest(segment, counts) do
    if File.exists?(Segment.seal_marker_path(segment)), do: verify_sealed_manifest(segment, counts), else: {:ok, counts}
  end

  defp verify_sealed_manifest(segment, counts) do
    manifest_path = manifest_path(segment)

    case Manifest.read(manifest_path) do
      {:ok, manifest} ->
        # A manifest from before the expiry was recorded says nothing about it, which is not a disagreement.
        found = manifest_of(segment, counts)
        found = if manifest.expiry == :unknown, do: %{found | expiry: :unknown}, else: found

        if manifest == found,
          do: {:ok, counts},
          else: {:error, manifest_damage(manifest_path, counts, :mismatch)}

      {:error, :enoent} ->
        {:ok, counts}

      {:error, reason} ->
        {:error, manifest_damage(manifest_path, counts, reason)}
    end
  end

  # What the readable records of a file say about expiry, once the ones it lost are counted in: nobody knows.
  defp across(expiry, []), do: expiry
  defp across(_expiry, _holes), do: :unknown

  # The manifest a scan's `counts` describe: version 3 for a file that declares no hole, and version 2, naming the
  # file and recording its whole size, for one that does (`Malachi.Log.Manifest`).
  defp manifest_of(segment, %{holes: [_ | _] = holes} = counts) do
    %Manifest{} = without_holes = manifest_of(segment, %{counts | holes: []})

    %{
      without_holes
      | stored_bytes: counts.file_size,
        holes: holes,
        expiry: across(counts.expiry, holes),
        segment: Path.basename(segment.directory),
        base_offset: segment.base_offset
    }
  end

  defp manifest_of(_segment, counts) do
    %Manifest{
      format: counts.format,
      record_count: counts.records,
      logical_bytes: counts.logical_bytes,
      logical_hash: counts.logical_hash,
      stored_bytes: counts.bytes,
      expiry: counts.expiry
    }
  end

  defp manifest_damage(manifest_path, counts, detail) do
    %{position: counts.bytes, reason: :bad_manifest, unreadable_bytes: 0, file: manifest_path, detail: detail}
  end

  defp manifest_path(%Segment{directory: directory, id: id}), do: SegmentFiles.path(directory, to_string(id), :manifest)

  # A segment with no frame and no format has nothing for a manifest to describe (`file_format/2` left it
  # undecided), and a manifest cannot name a format nothing chose. It seals without one, as a file sealed before
  # manifests existed does, and its probe scans an empty file.
  defp persist_manifest(%__MODULE__{format: nil}), do: :ok

  defp persist_manifest(%__MODULE__{} = store) do
    Manifest.write(manifest_path(store.segment), %Manifest{
      format: store.format,
      record_count: store.segment.record_count,
      logical_bytes: store.logical_bytes,
      logical_hash: store.logical_hash,
      stored_bytes: store.write_position,
      expiry: store.expiry
    })
  end

  defp remove_manifest(%__MODULE__{} = store) do
    case File.rm(manifest_path(store.segment)) do
      :ok -> :ok
      {:error, :enoent} -> :ok
      {:error, _reason} = error -> error
    end
  end

  defp index_damage(index_path, position, detail) do
    %{position: position, reason: :bad_index, unreadable_bytes: 0, file: index_path, detail: detail}
  end

  # An entry is good when a frame starts exactly at its position and that frame's first record carries the
  # entry's offset. The whole frame is read, so its CRC is checked: a batch frame can be larger than the read
  # window, and it is bounded by `Malachi.Log.BatchFrame.max_frame_size/1` like every other read of one.
  defp bad_index_entry?({offset, position}, format, file_descriptor, valid_bytes) do
    if position < 0 or position >= valid_bytes do
      true
    else
      case read_frame_at(file_descriptor, position, valid_bytes) do
        {:ok, chunk} ->
          not match?({:ok, %{base_offset: ^offset}, _size, _rest}, Frames.summarize_one(format, chunk, :skip))

        :eof ->
          true

        # An entry whose frame cannot be read is not an entry a read can trust, whatever the reason.
        # Reporting it as a bad entry is also the safe verdict: the repair for a bad index is a local
        # rebuild, which re-reads the segment and fails loudly if the device is the real problem.
        {:error, _reason} ->
          true
      end
    end
  end

  # A clean scan must consume the file EXACTLY: `halt == :eof` with valid frames ending short of the
  # file size means the tail is a partial frame, which for a sealed segment is damage just like a
  # checksum mismatch (an active segment's torn tail is normal and is handled by `recover/3`).
  # The damage map carries the same keys `recover/3` reports, so a caller (and the telemetry event)
  # handles findings from either path identically.
  defp verdict(file_descriptor, path, scanned, valid_bytes, halt, preallocated?) do
    with {:ok, %{size: file_size}} <- File.stat(path),
         {:ok, shape} <- tail_shape(file_descriptor, valid_bytes, file_size) do
      with {:ok, counts} <-
             classified_verdict(classify_tail(halt, shape), path, scanned, valid_bytes, halt, shape, preallocated?),
           do: {:ok, Map.put(counts, :file_size, file_size)}
    else
      {:error, reason} -> unreadable(path, reason)
    end
  end

  defp classified_verdict(classification, _path, scanned, valid_bytes, _halt, _shape, _preallocated?)
       when classification in [:clean, :blank] do
    {:ok,
     %{
       records: scanned.records,
       bytes: valid_bytes,
       logical_bytes: scanned.logical_bytes,
       logical_hash: scanned.logical_hash,
       expiry: scanned.expiry
     }}
  end

  defp classified_verdict(classification, path, _scanned, valid_bytes, halt, shape, preallocated?) do
    damage = integrity_verdict(verdict_key(classification, halt), valid_bytes, shape, true, preallocated?)
    {:error, damage |> Map.delete(:sealed?) |> Map.put(:file, path)}
  end

  # Folds the scan's halt into the classification so the verdict has one thing to match on: only a
  # `:rot` verdict carries the halt's reason, and only a halt that is an error can produce one.
  defp verdict_key(:rot, {:error, reason}), do: {:rot, reason}
  defp verdict_key(classification, _halt), do: classification

  # The verification scan: `walk/5` with an accumulator that only totals the summaries, which verify the
  # checksum without building a record (`Malachi.Log.Frames.summarize_one/2`). A scrub walks whole segments
  # only to confirm their checksums and count what they hold.
  defp check_scan(file_descriptor, format, base_offset, holes) do
    on_frame = fn summary, _position, totals -> total(totals, summary) end

    {valid_bytes, scanned, halt, _end_offset} =
      walk_over(file_descriptor, {format, on_frame}, base_offset, 0, empty_totals(), holes)

    # Unlike recovery, a scrub reports a copy it cannot read as damage, carrying the POSIX reason: to the
    # scrub a copy nobody can read IS damaged, and the replication server is not the one asking.
    {scanned, valid_bytes, as_damage(halt)}
  end

  defp as_damage({:read_error, reason}), do: {:error, reason}
  defp as_damage(halt), do: halt

  defp empty_totals, do: %{records: 0, logical_bytes: 0, logical_hash: Frames.empty_hash(), expiry: Expiry.empty()}

  defp total(totals, summary) do
    %{
      records: totals.records + summary.count,
      logical_bytes: totals.logical_bytes + summary.logical_bytes,
      logical_hash: Frames.chain(totals.logical_hash, summary),
      expiry: Expiry.merge(totals.expiry, summary.expiry)
    }
  end

  @impl true
  def rebuild_index(directory, segment_id, opts \\ []) do
    segment = Segment.new(segment_id, directory, opts)
    path = Segment.path(segment)

    if File.exists?(path) do
      index_interval = Keyword.get(opts, :index_interval, @default_index_interval)

      with {:ok, file_descriptor} <- :file.open(path, [:read, :raw, :binary]) do
        try do
          with {:ok, format} <- file_format(file_descriptor, opts),
               {:ok, holes} <- file_holes(segment, path, file_descriptor, format, opts) do
            {scanned, valid_bytes, entries, halt, _end_offset} =
              scan_segment(file_descriptor, format, segment.base_offset, index_interval, holes, :read)

            # A scan cut short by a read error only indexed what it reached, and writing that would replace
            # the sidecar with a partial one while reporting success. A file that holds damage nothing declares
            # is not rewritten either: a manifest from that scan would describe the frames before the damage
            # as the whole file, and replace one that declared the rest.
            with :ok <- readable(halt),
                 {:ok, counts} <- verdict(file_descriptor, path, scanned, valid_bytes, halt, false),
                 :ok <- write_index(Segment.index_path(segment), entries) do
              rebuild_manifest(segment, Map.merge(counts, %{format: format, holes: holes}))
            end
          end
        after
          :file.close(file_descriptor)
        end
      end
    else
      {:error, :enoent}
    end
  end

  # The manifest is rewritten from the same scan when the segment has one to replace, or carries its seal
  # marker: both say the file is sealed, which is the only kind a manifest describes.
  defp rebuild_manifest(segment, counts) do
    path = manifest_path(segment)

    if File.exists?(path) or File.exists?(Segment.seal_marker_path(segment)),
      do: Manifest.write(path, manifest_of(segment, counts)),
      else: :ok
  end

  # The holes a file is scanned across, with where reading resumes past each. Those the caller declares in
  # `:lost`, the stretches the segment's seal declared (`Malachi.Metadata.lost/1`), come first: they are matched
  # against the damage the file holds (`matched_holes/5`). A caller with none, which never knows the control
  # plane's (`Malachi.Log.rebuild_index/2` from a directory), gets the holes the file's own manifest declares
  # (`declared_holes/2`), and a file with neither declares nothing.
  defp file_holes(segment, path, file_descriptor, format, opts) do
    case clip_holes(Keyword.get(opts, :lost, []), segment.base_offset, Keyword.get(opts, :end_limit)) do
      [] -> declared_holes(segment, path)
      declared -> matched_holes(segment, path, file_descriptor, format, {declared, Keyword.get(opts, :end_limit)})
    end
  end

  # The part of each stretch of `lost` that falls in this file: from its base offset up to `end_limit`, the next
  # file's, when there is one.
  defp clip_holes(lost, base_offset, end_limit) do
    for {from, count, bound} <- lost,
        first = max(from, base_offset),
        last = if(end_limit, do: min(from + count, end_limit), else: from + count),
        last > first,
        do: {first, last - first, bound}
  end

  # The declared stretches with where reading resumes past each, when every damaged frame the file holds lies
  # inside one of them and each that covers any starts and ends where the damage it covers does (a stretch joined
  # from two (`Malachi.Log.Holes.coalesce/2`) covers the readable frames between them too, and resumes past the last).
  # A stretch none of whose offsets are in the file is dropped (`match_stretch/3`).
  # `{:error, :undeclared_damage}` otherwise: the file changed since its seal declared what it lost.
  defp matched_holes(segment, path, file_descriptor, format, {declared, end_limit}) do
    with {:ok, %{size: file_size}} <- File.stat(path),
         scan = %{file_descriptor: file_descriptor, format: format, file_size: file_size, limit: end_limit},
         {:ok, end_offset, _totals, measured} <- measure_from(scan, segment.base_offset, 0, empty_totals(), []) do
      measured = Enum.reverse(measured)
      matched = Enum.map(declared, &match_stretch(&1, measured, end_offset))
      covered = Enum.count(measured, fn hole -> Enum.any?(declared, &inside?(hole, &1)) end)

      if Enum.all?(matched, & &1) and covered == length(measured),
        do: {:ok, Enum.reject(matched, &(&1 == :absent))},
        else: {:error, :undeclared_damage}
    end
  end

  # One declared stretch against what the file holds: the hole to read across, `:absent` when none of its offsets
  # is in the file, or nil when it does not match. A file that ends cleanly below the next file's base holds a gap
  # there (`clean_end/4`), offsets in no file, as does everything past where the last file ends: a copy that
  # stepped over a hole starts its next file past it, and one whose last stretch was lost ends where it starts.
  # Those are declared, with nothing to read across. A stretch over readable frames is not absent, and does not
  # match.
  defp match_stretch({from, count, bound} = stretch, measured, end_offset) do
    {gaps, damaged} = Enum.split_with(measured, &Map.get(&1, :gap, false))

    case Enum.filter(damaged, &inside?(&1, stretch)) do
      [%{from: ^from} | _] = inside -> resumed(List.last(inside), from, count, bound)
      [_starts_inside | _] -> nil
      [] -> if from >= end_offset or Enum.any?(gaps, &covers?(&1, stretch)), do: :absent
    end
  end

  defp covers?(%{from: gap_from, count: gap_count}, {from, count, _bound}),
    do: gap_from <= from and gap_from + gap_count >= from + count

  defp resumed(%{from: last_from, count: last_count, resume: resume}, from, count, bound)
       when last_from + last_count == from + count,
       do: {from, count, bound, resume}

  defp resumed(_last, _from, _count, _bound), do: nil

  defp inside?(%{from: from, count: count}, {start, length, _bound}),
    do: from >= start and from + count <= start + length

  @typedoc """
  A stretch of offsets `measure/3` found no readable frame for: from `from`, `count` offsets, `bound` saying
  whether the count is exact or a ceiling (`Malachi.Log.Holes`), and `resume`, the byte position the next
  readable frame starts at (the file's size when nothing readable follows).
  """
  @type measured_hole :: %{
          from: non_neg_integer(),
          count: pos_integer(),
          bound: Malachi.Log.Holes.bound(),
          resume: non_neg_integer()
        }

  @typedoc "What `measure/3` found in one file: its frames' totals, where it ends, and what it lost."
  @type measurement :: %{
          format: Frames.format(),
          base_offset: non_neg_integer(),
          end_offset: non_neg_integer(),
          stored_bytes: non_neg_integer(),
          records: non_neg_integer(),
          logical_bytes: non_neg_integer(),
          logical_hash: non_neg_integer(),
          holes: [measured_hole()]
        }

  @doc """
  Reads a damaged file through to its end, read-only, and answers every offset it ever assigned: the frames
  it can read, and the stretches it cannot (`t:measured_hole/0`).

  The scan is the one every other scan runs (`walk/5`). Where it stops at a damaged frame, it jumps to where
  that frame ends (`Malachi.Storage.TailProof.reach/4`) and resumes only if a valid frame starting there
  carries the offsets that follow (`Malachi.Storage.TailProof.landing/5`). It never searches the bytes for a
  frame: every position it resumes at comes from a length the broker wrote or one the CRC proves, so what a
  producer wrote cannot choose it. Each damaged frame jumped over is a hole of exact size, and every frame
  reached that way is readable. The scan ends in one of three ways:

    * it reaches the end of the data cleanly (the end of the file, or unwritten space up to it): the end is
      exact;
    * the last frame is damaged and the extent it reaches is the end of the data: its offsets are counted
      from its bytes alone, as a ceiling;
    * a jump fails: everything from the last valid frame to the file's physical end is lost, counted from
      those bytes as a ceiling.

  A ceiling is as many offsets as the smallest frame of the format could fit in the bytes
  (`Malachi.Log.Record.min_frame_size/0`, and for a batch `Malachi.Log.BatchFrame.min_frame_size/0` times
  `Malachi.Log.BatchFrame.max_count/0`), so no offset written there is above it. With `:end_limit`, the base
  offset of the file that follows this one in the same log, the end is known exactly and every lost stretch
  that runs to it is exact, including one past a tail that reads as clean.

  Not damage, and refused rather than measured: a frame of a newer format, whose CRC verifies and whose
  version, attributes or codec this release does not know (`{:error, {:newer_format, reason}}`), and a
  read the device fails (`{:error, posix}`). A missing file is `{:error, :enoent}`.
  """
  @impl true
  @spec measure(Path.t(), term(), keyword()) :: {:ok, measurement()} | {:error, term()}
  def measure(directory, segment_id, opts \\ []) do
    segment = Segment.new(segment_id, directory, opts)
    path = Segment.path(segment)

    with {:ok, file_descriptor} <- :file.open(path, [:read, :raw, :binary]) do
      try do
        with {:ok, format} <- file_format(file_descriptor, opts),
             {:ok, %{size: file_size}} <- File.stat(path) do
          format = format || :record

          scan = %{
            file_descriptor: file_descriptor,
            format: format,
            file_size: file_size,
            limit: Keyword.get(opts, :end_limit)
          }

          with {:ok, end_offset, totals, holes} <- measure_from(scan, segment.base_offset, 0, empty_totals(), []) do
            {:ok,
             %{
               format: format,
               base_offset: segment.base_offset,
               end_offset: end_offset,
               stored_bytes: file_size,
               records: totals.records,
               logical_bytes: totals.logical_bytes,
               logical_hash: totals.logical_hash,
               holes: Enum.reverse(holes)
             }}
          end
        end
      after
        :file.close(file_descriptor)
      end
    end
  end

  # Skips the count of stamps: neither caller answers with it, and reading it can inflate every batch.
  defp measure_from(scan, expected, position, totals, holes) do
    on_frame = fn summary, _position, {totals, _next} ->
      {total(totals, summary), summary.base_offset + summary.count}
    end

    {valid_bytes, {totals, next}, halt} =
      do_walk(scan.file_descriptor, {scan.format, on_frame}, expected, position, <<>>, {totals, expected}, :skip)

    case halt do
      {:read_error, reason} -> {:error, reason}
      {:error, reason} when reason in [:unknown_version, :bad_attributes] -> {:error, {:newer_format, reason}}
      {:error, {:unknown_codec, _code} = reason} -> {:error, {:newer_format, reason}}
      :blank -> clean_end(scan, next, totals, holes)
      :eof when valid_bytes == scan.file_size -> clean_end(scan, next, totals, holes)
      _damaged -> resync(scan, next, valid_bytes, totals, holes)
    end
  end

  # A tail that reads as clean ends the file exactly, unless the next file of the log starts above it: the
  # offsets in between were assigned here, and nothing that holds them is left to read.
  defp clean_end(%{limit: limit} = scan, next, totals, holes) when is_integer(limit) and limit > next,
    do: {:ok, limit, totals, [Map.put(hole(next, limit - next, :exact, scan.file_size), :gap, true) | holes]}

  defp clean_end(_scan, next, totals, holes), do: {:ok, next, totals, holes}

  defp resync(scan, expected, position, totals, holes) do
    case TailProof.reach(scan.file_descriptor, scan.format, position, scan.file_size) do
      {_proven_or_declared, extent} -> land(scan, expected, position, extent, totals, holes)
      :none -> lost_tail(scan, expected, scan.file_size - position, totals, holes)
    end
  end

  defp land(scan, expected, position, extent, totals, holes) do
    target = position + extent

    with {:ok, false} <- past_the_data?(scan, target),
         {:ok, next} <- TailProof.landing(scan.file_descriptor, scan.format, target, expected, scan.file_size) do
      measure_from(scan, next, target, totals, [hole(expected, next - expected, :exact, target) | holes])
    else
      {:ok, true} -> lost_tail(scan, expected, extent, totals, holes)
      {:error, _reason} = error -> error
      :none -> lost_tail(scan, expected, scan.file_size - position, totals, holes)
    end
  end

  defp past_the_data?(%{file_size: file_size}, target) when target >= file_size, do: {:ok, true}

  defp past_the_data?(scan, target) do
    case blank_from(scan.file_descriptor, target) do
      :blank -> {:ok, true}
      :written -> {:ok, false}
      {:error, _reason} = error -> error
    end
  end

  # The offsets `bytes` of unreadable data can have held, from `expected` on: exactly up to the next file of
  # the log when there is one, or the ceiling the smallest frame gives.
  defp lost_tail(%{limit: limit} = scan, expected, _bytes, totals, holes) when is_integer(limit) do
    if limit > expected,
      do: {:ok, limit, totals, [hole(expected, limit - expected, :exact, scan.file_size) | holes]},
      else: {:ok, expected, totals, holes}
  end

  defp lost_tail(scan, expected, bytes, totals, holes) do
    count = ceiling(scan.format, bytes)
    {:ok, expected + count, totals, [hole(expected, count, :upper_bound, scan.file_size) | holes]}
  end

  @doc """
  The most offsets `bytes` of `format` frames can hold: as many of the smallest frame as fit, rounded up, and
  for a batch each of those holding the most records a frame can. Never 0, so a stretch of damage always
  declares something lost.
  """
  @spec ceiling(Frames.format(), non_neg_integer()) :: pos_integer()
  def ceiling(:record, bytes), do: max(1, ceil_div(bytes, Record.min_frame_size()))
  def ceiling(:batch, bytes), do: max(1, ceil_div(bytes, BatchFrame.min_frame_size())) * BatchFrame.max_count()

  defp ceil_div(numerator, denominator), do: div(numerator + denominator - 1, denominator)

  defp hole(from, count, bound, resume), do: %{from: from, count: count, bound: bound, resume: resume}

  @impl true
  def open_read(directory, segment_id, opts) do
    segment = Segment.new(segment_id, directory, opts)
    path = Segment.path(segment)

    if File.exists?(path) do
      record_count = Keyword.fetch!(opts, :record_count)
      index_interval = Keyword.get(opts, :index_interval, @default_index_interval)

      # Measured before opening, so a failure to measure cannot strand a descriptor. A sealed segment
      # is immutable, so the size cannot change between the two.
      with {:ok, %{size: file_size}} <- File.stat(path),
           {:ok, file_descriptor} <- :file.open(path, [:read, :raw, :binary]),
           {:ok, {format, holes}} <- described_or_close(segment, path, file_descriptor, opts) do
        index = load_index_file(Segment.index_path(segment))

        segment = %Segment{segment | state: :sealed, byte_size: file_size, record_count: record_count}

        {:ok,
         %__MODULE__{
           segment: segment,
           file_descriptor: file_descriptor,
           format: format,
           write_position: file_size,
           next_offset: segment.base_offset + record_count,
           index: index,
           index_interval: index_interval,
           last_indexed_position: last_indexed_position(index, index_interval),
           holes: holes
         }}
      end
    else
      {:error, :enoent}
    end
  end

  defp described_or_close(segment, path, file_descriptor, opts) do
    with {:ok, format} <- file_format(file_descriptor, opts),
         {:ok, holes} <- declared_holes(segment, path) do
      {:ok, {format, holes}}
    else
      {:error, _reason} = error ->
        _ = :file.close(file_descriptor)
        error
    end
  end

  @impl true
  def append(%__MODULE__{segment: %Segment{state: :sealed}}, _records), do: {:error, :sealed}
  def append(%__MODULE__{append_refusal: reason}, [_ | _]) when reason != nil, do: {:error, reason}

  # A segment with no frame and no format yet takes the format of its first write: records sent without a
  # format are record frames, as they always were.
  def append(%__MODULE__{format: nil} = store, records), do: append(%{store | format: :record}, records)

  def append(%__MODULE__{} = store, [_ | _] = records),
    do: buffer(store, FrameRun.build(store.format, records, store.next_offset))

  def append(%__MODULE__{} = store, []), do: {:ok, store, store.next_offset, store.next_offset - 1}

  @doc """
  Appends one batch that was already read and checked (`Malachi.BatchCodec.validate/5` or
  `Malachi.BatchCodec.build/2`), stamping it at the next offset without computing its CRC again. Only a
  batch segment takes one, and only a batch that fits in one frame (`Malachi.BatchCodec.max_inflated_bytes/0`).

  Same answers as `append/2`: `{:ok, store, first_offset, last_offset}`, or an error.
  """
  @impl true
  def append_encoded(%__MODULE__{segment: %Segment{state: :sealed}}, %Validated{}), do: {:error, :sealed}
  def append_encoded(%__MODULE__{append_refusal: reason}, %Validated{}) when reason != nil, do: {:error, reason}
  def append_encoded(%__MODULE__{format: :record}, %Validated{}), do: {:error, {:wrong_format, :record}}

  def append_encoded(%__MODULE__{format: nil} = store, %Validated{} = v),
    do: append_encoded(%{store | format: :batch}, v)

  def append_encoded(%__MODULE__{} = store, %Validated{} = validated) do
    if validated.inflated_size > BatchCodec.max_inflated_bytes(),
      do: {:error, :batch_too_large},
      else: buffer(store, [FrameRun.frame(validated, store.next_offset)])
  end

  @impl true
  def append_frames(%__MODULE__{segment: %Segment{state: :sealed}}, _format, _framed), do: {:error, :sealed}
  def append_frames(%__MODULE__{append_refusal: reason}, _format, _framed) when reason != nil, do: {:error, reason}

  def append_frames(%__MODULE__{format: nil} = store, format, framed),
    do: append_frames(%{store | format: format}, format, framed)

  def append_frames(%__MODULE__{format: held}, format, _framed) when held != format, do: {:error, {:wrong_format, held}}

  def append_frames(%__MODULE__{next_offset: next_offset} = store, _format, [{next_offset, _, _, _} | _] = framed),
    do: buffer(store, framed)

  def append_frames(%__MODULE__{next_offset: next_offset}, _format, [{found, _, _, _} | _]),
    do: {:error, {:wrong_offset, next_offset, found}}

  # The one way a frame enters a store: buffered with its summary, whoever built it. The store is updated once
  # for the whole call, never per frame: a record segment has one frame per record.
  defp buffer(%__MODULE__{} = store, framed) do
    {pending, bytes, count} =
      Enum.reduce(framed, {store.pending, 0, 0}, fn {_offset, _frame, size, summary} = entry, {pending, bytes, count} ->
        {[entry | pending], bytes + size, count + summary.count}
      end)

    first_offset = store.next_offset
    next_offset = first_offset + count

    store = %{
      store
      | pending: pending,
        pending_bytes: store.pending_bytes + bytes,
        pending_count: store.pending_count + count,
        next_offset: next_offset
    }

    flush_if_full(store, first_offset, next_offset - 1)
  end

  # NorthGuard's size and count triggers: once the buffer reaches `:flush_bytes` or
  # `:flush_count` records, flush+fsync it automatically without waiting for `sync/1`.
  defp flush_if_full(
         %__MODULE__{
           pending_bytes: pending_bytes,
           pending_count: pending_count,
           flush_bytes: flush_bytes,
           flush_count: flush_count
         } = store,
         first_offset,
         last_offset
       )
       when pending_bytes >= flush_bytes or pending_count >= flush_count do
    with {:ok, flushed_store} <- sync(store) do
      {:ok, flushed_store, first_offset, last_offset}
    end
  end

  defp flush_if_full(%__MODULE__{} = store, first_offset, last_offset),
    do: {:ok, store, first_offset, last_offset}

  @impl true
  def sync(%__MODULE__{pending_count: 0} = store) do
    # Nothing buffered means nothing to make durable: the only write to this descriptor is the
    # pwrite in the clause below, which is followed by its fsync in the same breath, so no written
    # byte is ever left unsynced for this clause to catch up on.
    #
    # `recover/3` truncates a torn tail without syncing, and this clause used to make that
    # truncation durable by accident. Losing it is safe because recovery is deterministic and
    # idempotent: the scan stops at the last CRC-valid frame, so a crash before the truncation
    # reaches the disk simply has the next recovery compute the same boundary again.
    {:ok, store}
  end

  def sync(%__MODULE__{} = store) do
    frames_in_order = Enum.reverse(store.pending)

    # Write the frames and, in the same pass, compute each frame's file position so we can
    # add a sparse-index entry roughly every `index_interval` bytes.
    {frames_iodata, new_index_entries, end_position, last_indexed_position, totals} =
      Enum.reduce(
        frames_in_order,
        {[], [], store.write_position, store.last_indexed_position,
         %{records: 0, logical_bytes: store.logical_bytes, logical_hash: store.logical_hash, expiry: store.expiry}},
        fn {offset, frame, frame_size, summary}, {iodata, index_entries, position, last_indexed_position, totals} ->
          {index_entries, last_indexed_position} =
            if position - last_indexed_position >= store.index_interval do
              {[{offset, position} | index_entries], position}
            else
              {index_entries, last_indexed_position}
            end

          {[frame | iodata], index_entries, position + frame_size, last_indexed_position, total(totals, summary)}
        end
      )

    # On either failure the handle is returned untouched, still describing the file as it was before
    # this sync, which may no longer be true: the write can have landed and only its sync failed. That
    # is why a handle that answered an error must not be retried (see the failure contract).
    #
    # The write and the sync are timed as one unit because they are one durability barrier: an
    # acknowledged produce waits for both, so splitting them would report a latency no caller sees. Only
    # a flush that succeeded is reported. A failed one made nothing durable, and it is already counted as
    # a storage failure by the caller that takes the copy out of service.
    started_us = System.monotonic_time(:microsecond)

    # Room first, so the frames land in allocated space. Inside the timed unit: a flush that makes room
    # is a flush a producer waits on, and leaving the step out would report a latency no caller sees.
    with {:ok, store} <- make_room(store, end_position),
         :ok <- :file.pwrite(store.file_descriptor, store.write_position, Enum.reverse(frames_iodata)),
         :ok <- :file.sync(store.file_descriptor) do
      %Segment{} = current_segment = store.segment

      Telemetry.storage_flush(
        System.monotonic_time(:microsecond) - started_us,
        store.pending_bytes,
        store.pending_count,
        current_segment.id,
        current_segment.directory
      )

      segment = %Segment{
        current_segment
        | byte_size: end_position,
          record_count: current_segment.record_count + store.pending_count
      }

      {:ok,
       %{
         store
         | segment: segment,
           logical_bytes: totals.logical_bytes,
           logical_hash: totals.logical_hash,
           expiry: totals.expiry,
           write_position: end_position,
           pending: [],
           pending_bytes: 0,
           pending_count: 0,
           index: append_index_entries(store.index, Enum.reverse(new_index_entries)),
           last_indexed_position: last_indexed_position
       }}
    end
  end

  @impl true
  def read(%__MODULE__{segment: segment} = store, offset, max_records)
      when is_integer(offset) and is_integer(max_records) and max_records > 0 do
    committed_end_offset = Segment.end_offset(segment)

    cond do
      offset < segment.base_offset ->
        {:error, :out_of_range}

      offset >= committed_end_offset ->
        :eof

      true ->
        case do_read(store, offset, max_records) do
          {:error, _reason} = error -> error
          records -> {:ok, records}
        end
    end
  end

  @impl true
  def read_frames(%__MODULE__{segment: segment} = store, offset, to_offset, max_bytes) do
    to_offset = min(to_offset, Segment.end_offset(segment))

    cond do
      offset < segment.base_offset -> {:error, :out_of_range}
      offset >= to_offset -> :eof
      true -> do_read_frames(store, offset, to_offset, max_bytes)
    end
  end

  @impl true
  def read_batches(%__MODULE__{segment: segment} = store, offset, max_records, limits) do
    cond do
      offset < segment.base_offset -> {:error, :out_of_range}
      offset >= Segment.end_offset(segment) -> :eof
      true -> do_read_batches(store, offset, max_records, limits)
    end
  end

  @impl true
  def seal(%__MODULE__{segment: %Segment{state: :sealed}} = store), do: {:ok, store}

  # A handle whose tail was preserved refuses to be sealed as well as to be appended to, and for a
  # sharper reason. `durable_stats/4` reports what this copy can READ, which stops at the damage, while
  # the records past it are still on disk and may have been acknowledged by a quorum this copy was part
  # of. Sealing it would make that understatement final: the fence answers are what `Failover.plan/5`
  # counts and seals on, so this copy could complete a seal quorum at a point BELOW a record it holds
  # and cannot read. Refusing takes the copy out of service instead (the caller fails the segment), and
  # the next heal pass seals on the copies that can vouch for themselves.
  def seal(%__MODULE__{append_refusal: reason}) when reason != nil, do: {:error, reason}

  def seal(%__MODULE__{} = store) do
    # The trim comes before the index and the marker: past this point the segment is immutable, so the
    # tail it will never write into is given back, and the handle stops claiming it may trim anything.
    with {:ok, store} <- sync(store),
         :ok <- trim_tail(store),
         :ok <- persist_index(store),
         :ok <- persist_manifest(store),
         :ok <- File.touch(Segment.seal_marker_path(store.segment)) do
      %Segment{} = current_segment = store.segment
      segment = %Segment{current_segment | state: :sealed, sealed_at: System.system_time(:millisecond)}
      {:ok, %{store | segment: segment, preallocated_to: nil}}
    end
  end

  # A truncation walks every frame BELOW the cut, not just the ones above it. That is not waste: the
  # walk is the only thing that can say where record `keep` starts, and having it verify the records
  # that survive is the property this operation needs most, since it is the one that cannot be undone.
  @impl true
  def truncate_to(%__MODULE__{append_refusal: reason}, _end_offset) when reason != nil, do: {:error, reason}

  def truncate_to(%__MODULE__{pending_count: pending_count}, _end_offset) when pending_count > 0,
    do: {:error, :pending_records}

  def truncate_to(%__MODULE__{segment: segment} = store, end_offset) when is_integer(end_offset) do
    keep = end_offset - segment.base_offset

    cond do
      keep < 0 -> {:error, :below_base_offset}
      end_offset >= store.next_offset -> {:ok, store}
      true -> cut_to(store, keep)
    end
  end

  defp cut_to(%__MODULE__{} = store, keep) do
    with {:ok, cut, entries, totals} <-
           scan_to(store.file_descriptor, store.format, store.segment.base_offset, store.index_interval, keep) do
      case cut do
        {:at, cut_position} -> cut_at(store, keep, cut_position, entries, totals)
        {:inside, position, prefix} -> cut_inside(store, keep, position, prefix, entries, totals)
      end
    end
  end

  # The cut falls between two frames: the file is truncated there, in place, as it always was.
  defp cut_at(%__MODULE__{} = store, keep, cut_position, entries, totals) do
    with {:ok, _position} <- :file.position(store.file_descriptor, cut_position),
         :ok <- :file.truncate(store.file_descriptor),
         :ok <- :file.sync(store.file_descriptor) do
      cut_done(store, store.file_descriptor, keep, cut_position, entries, totals)
    end
  end

  # The cut falls inside a batch, so the batch's prefix has to be framed again, with the same codec, where
  # the batch was. Doing that in place would leave a window where a crash destroys the records the cut
  # keeps: the old batch overwritten, the new one not yet whole. So the segment is rewritten beside itself,
  # in `<id>.log.rewrite` (everything below the batch, then the new frame), fsynced, and renamed over the
  # original, with the directory fsynced after. The rename is the commit point: a crash before it leaves the
  # old segment and an orphan that `recover/3` deletes, and a crash after it leaves the new one.
  defp cut_inside(%__MODULE__{} = store, keep, position, prefix, entries, totals) do
    segment = store.segment
    path = Segment.path(segment)
    tmp = rewrite_path(segment)

    with {:ok, frame} <- read_frame_at(store.file_descriptor, position, store.write_position),
         {:ok, {base_offset, new_frame, new_size, summary}} <- FrameRun.cut(frame, prefix),
         :ok <- write_rewrite(store.file_descriptor, tmp, position, new_frame),
         :ok <- File.rename(tmp, path),
         :ok <- Directory.sync(segment.directory),
         {:ok, file_descriptor} <- :file.open(path, [:read, :write, :raw, :binary]) do
      _ = :file.close(store.file_descriptor)

      entries = index_with(entries, base_offset, position, store.index_interval)
      cut_done(store, file_descriptor, keep, position + new_size, entries, total(totals, summary))
    else
      {:error, _reason} = error ->
        _ = File.rm(tmp)
        error

      # The file got shorter since the walk above found the batch. Nothing was written yet.
      :eof ->
        {:error, :short_segment}
    end
  end

  # The index of the frames below the cut, plus the rewritten batch when it is due an entry.
  defp index_with(entries, offset, position, index_interval) do
    last = if entries == [], do: -index_interval, else: elem(List.last(entries), 1)
    if position - last >= index_interval, do: entries ++ [{offset, position}], else: entries
  end

  # Copies the bytes below `position` and appends `new_frame`, then fsyncs, into a file of its own.
  defp write_rewrite(source, tmp, position, new_frame) do
    with {:ok, target} <- :file.open(tmp, [:write, :raw, :binary, :exclusive]) do
      try do
        with :ok <- copy_prefix(source, target, 0, position),
             :ok <- :file.write(target, new_frame) do
          :file.sync(target)
        end
      after
        :file.close(target)
      end
    end
  end

  defp copy_prefix(_source, _target, from, to) when from >= to, do: :ok

  defp copy_prefix(source, target, from, to) do
    case :file.pread(source, from, min(@read_window_bytes, to - from)) do
      {:ok, chunk} ->
        with :ok <- :file.write(target, chunk), do: copy_prefix(source, target, from + byte_size(chunk), to)

      :eof ->
        {:error, :short_segment}

      {:error, _reason} = error ->
        error
    end
  end

  defp cut_done(%__MODULE__{} = store, file_descriptor, keep, cut_position, entries, totals) do
    index = :array.from_list(entries)
    %Segment{} = current_segment = store.segment

    segment = %{current_segment | byte_size: cut_position, record_count: keep}

    # `preallocated_to` goes back to nil because the file no longer HAS a preallocated tail: the
    # truncation gave every byte past the cut back at once, and leaving the claim standing would let
    # a later `seal/1` or `close/1` truncate a file it did not size.
    store = %{
      store
      | segment: segment,
        file_descriptor: file_descriptor,
        logical_bytes: totals.logical_bytes,
        logical_hash: totals.logical_hash,
        expiry: totals.expiry,
        write_position: cut_position,
        next_offset: segment.base_offset + keep,
        index: index,
        last_indexed_position: last_indexed_position(index, store.index_interval),
        preallocated_to: nil
    }

    # The sidecar is rewritten AFTER the data is durable, never before: an index describing records
    # the file no longer has is the one ordering a reader cannot recover from, while an index that is
    # merely stale is rejected entry by entry (`bad_index_entry?/4`) and rebuilt by the scrub.
    #
    # The manifest described the file before the cut, so it goes too; a sealed segment is given a new one,
    # since it is the one kind of file a manifest is for.
    with :ok <- persist_index(store),
         :ok <- remove_manifest(store),
         :ok <- if(Segment.sealed?(store.segment), do: persist_manifest(store), else: :ok) do
      {:ok, store}
    end
  end

  # Where record `keep` of this segment falls: `{:at, position}` when a frame starts with it, or
  # `{:inside, position, prefix}` when it is inside the batch at `position`, of which the first `prefix`
  # records stay. Also the sparse index and the logical totals of every frame wholly below it.
  defp scan_to(file_descriptor, format, base_offset, index_interval, keep) do
    on_frame = fn summary, position, {count, cut, entries, last_indexed_position, totals} ->
      first = count
      next = count + summary.count

      cond do
        next <= keep and position - last_indexed_position >= index_interval ->
          {next, cut, [{summary.base_offset, position} | entries], position, total(totals, summary)}

        next <= keep ->
          {next, cut, entries, last_indexed_position, total(totals, summary)}

        first == keep ->
          {next, {:at, position}, entries, last_indexed_position, totals}

        first < keep ->
          {next, {:inside, position, keep - first}, entries, last_indexed_position, totals}

        true ->
          {next, cut, entries, last_indexed_position, totals}
      end
    end

    {valid_bytes, {count, cut, entries, _last_indexed_position, totals}, halt} =
      walk(file_descriptor, format, base_offset, on_frame, {0, nil, [], -index_interval, empty_totals()})

    cond do
      # A device that would not give the bytes up says nothing about where the cut belongs, and
      # truncating on a guess would delete records this copy holds and can still serve.
      match?({:read_error, _reason}, halt) -> {:error, elem(halt, 1)}
      count < keep -> {:error, :short_segment}
      # No frame at `keep`: the file already ends at or below the cut, so its own end is the answer.
      cut == nil -> {:ok, {:at, valid_bytes}, Enum.reverse(entries), totals}
      true -> {:ok, cut, Enum.reverse(entries), totals}
    end
  end

  @impl true
  def next_offset(%__MODULE__{next_offset: next_offset}), do: next_offset

  @impl true
  def logical_bytes(%__MODULE__{logical_bytes: logical_bytes}), do: logical_bytes

  @impl true
  def logical_hash(%__MODULE__{logical_hash: logical_hash}), do: logical_hash

  @impl true
  def expiry(%__MODULE__{expiry: expiry}), do: expiry

  @impl true
  def stored_bytes(%__MODULE__{segment: segment}), do: segment.byte_size

  @impl true
  def format(%__MODULE__{format: format}), do: format

  @doc """
  The handle with `format` as its format when it has none yet (a segment with no frame, recovered without a
  format), and unchanged otherwise: a segment's format never changes once it holds a frame or was given one.
  """
  @impl true
  def adopt_format(%__MODULE__{format: nil} = store, format) when format in [:record, :batch],
    do: %{store | format: format}

  def adopt_format(%__MODULE__{} = store, _format), do: store

  @impl true
  def sealed?(%__MODULE__{segment: segment}), do: Segment.sealed?(segment)

  @impl true
  def integrity(%__MODULE__{integrity: integrity}), do: integrity

  @impl true
  def pending?(%__MODULE__{pending_count: pending_count}), do: pending_count > 0

  @impl true
  def should_seal?(%__MODULE__{segment: segment}, now_ms), do: Segment.should_seal?(segment, now_ms)

  @impl true
  def close(%__MODULE__{} = store) do
    # A cleanly closed segment is byte-exact too, so only a file whose process died still carries a
    # tail, and it carries one for as long as it takes something to reopen it. `preallocated_to` is
    # `nil` on a sealed handle and on every read-only one from `open_read/3`, which is what keeps
    # this from ever truncating a segment it did not size itself.
    #
    # Best-effort on both, and safely so. A trim that fails leaves the preallocated tail in place, which
    # is exactly what a process that died mid-write leaves, and recovery already reads a blank tail as
    # unwritten space. A close that fails has nothing left to do.
    _ = trim_tail(store)
    _ = :file.close(store.file_descriptor)
    :ok
  end

  # --- reading ---

  defp do_read(%__MODULE__{holes: []} = store, target_offset, max_records) do
    case floor_position(store.index, target_offset) do
      0 -> collect(store, target_offset, max_records, 0, <<>>, [])
      start_position -> read_from_hint(store, target_offset, max_records, start_position)
    end
  end

  # A file with declared holes is read one readable stretch at a time: from where the stretch holding
  # `target_offset` starts (the file's start, or where the hole before it resumes), up to the next hole, whose
  # damaged frame is never decoded. A target inside a hole reads from the first offset past it, since nothing
  # in the hole can be served; the caller learns of the hole from the segment's metadata, not from this page.
  defp do_read(%__MODULE__{} = store, target_offset, max_records) do
    {target_offset, region_start, stop} = readable_region(store.holes, store.segment.base_offset, target_offset)

    if target_offset >= Segment.end_offset(store.segment) do
      []
    else
      # The index is a hint inside the stretch only: an entry before its start would lead into the hole.
      start_position =
        case floor_entry(store.index, target_offset) do
          {indexed_offset, position} when is_integer(indexed_offset) and indexed_offset >= region_start.offset ->
            position

          _before_the_stretch ->
            region_start.position
        end

      case collect(store, target_offset, max_records, start_position, stop) do
        [%Record{offset: offset} | _rest] = records when offset <= target_offset ->
          records

        {:error, _reason} = error ->
          error

        # The same check as `read_from_hint/4`, redone from the start of the stretch.
        _empty_or_past_the_target when start_position != region_start.position ->
          collect(store, target_offset, max_records, region_start.position, stop)

        answer ->
          answer
      end
    end
  end

  defp collect(store, target_offset, max_records, position, stop),
    do: collect(store, target_offset, max_records, position, <<>>, [], stop)

  # Where the readable stretch holding `target_offset` starts and the offset its next hole starts at (`nil` when
  # none follows), with the target moved past a hole it falls in.
  defp readable_region(holes, base_offset, target_offset) do
    Enum.reduce_while(holes, {target_offset, %{offset: base_offset, position: 0}, nil}, fn
      {from, count, _bound, resume}, {target, _start, nil} when target >= from ->
        {:cont, {max(target, from + count), %{offset: from + count, position: resume}, nil}}

      {from, _count, _bound, _resume}, {target, start, nil} ->
        {:halt, {target, start, from}}
    end)
  end

  # The sparse index is a HINT, and it comes from a sidecar file with no checksum of its own, so a
  # rotted entry must never change what a read returns. Two ways it can lie, both silent:
  #
  #   * it points inside a frame, so decoding fails from the first byte and the read comes back empty,
  #     which the broker reads as "this source is drained": the consumer stalls there forever;
  #   * it points at a real frame boundary but PAST the target, so the read skips the records in
  #     between and nobody notices.
  #
  # Both show up in the result, so they are caught by looking at it rather than by validating the
  # index up front: an empty page, or a first record already past what was asked for. Either way the
  # read is redone from the start of the segment, which is what an absent index does anyway. The
  # happy path pays nothing; a lying index costs one rescan and still answers correctly.
  defp read_from_hint(store, target_offset, max_records, start_position) do
    case collect(store, target_offset, max_records, start_position, <<>>, []) do
      [%Record{offset: offset} | _rest] = records when offset <= target_offset ->
        records

      # A device that cannot be read is not a lying index, and a rescan from byte 0 would only read the
      # same failing region again, and report success if the failure happened not to repeat.
      {:error, _reason} = error ->
        error

      _empty_or_past_the_target ->
        collect(store, target_offset, max_records, 0, <<>>, [])
    end
  end

  # The index is a hint here too, for the reason above: damage or a gap met from where it led is looked at again
  # from the start of the segment before it is reported. The frame it leads to must start at the offset it claims,
  # because a batch frame's base offset is outside its CRC. A device that cannot be read is answered as it is.
  # Read one readable stretch at a time, as `do_read/3` reads records: from where the stretch holding `offset`
  # starts, never past the next declared hole, whose damaged frame is never handed out. An offset inside a hole is
  # `{:offset_gap, offset, past_it}`, the answer for a run that does not start where it was asked to: no frame starts
  # there that a copy could follow, and nothing is wrong with the copy, so the caller is not told it failed.
  defp do_read_frames(store, offset, to_offset, max_bytes) do
    {target, region_start, stop} = readable_region(store.holes, store.segment.base_offset, offset)
    to_offset = if stop, do: min(to_offset, stop), else: to_offset

    if target != offset do
      {:error, {:offset_gap, offset, target}}
    else
      from_hint(store, offset, region_start, fn position, expected, window ->
        case seek_frame(store, position, expected, offset, {window, :infinity, &next_frame/3}) do
          {:ok, position, _chunk} -> frames_at(store, position, offset, to_offset, max_bytes)
          {:inside, _position, _first, last, _chunk} -> {:inside, last}
          stopped -> stopped
        end
      end)
    end
  end

  @doc """
  A read-only handle on the sealed file `segment_id` that `file` describes (its `base_offset` and its manifest), over a
  descriptor the caller opened and closes. It has no index: it is for `read_batches_from/5`.
  """
  @spec sealed_handle(Path.t(), String.t(), :file.fd(), %{
          :base_offset => non_neg_integer(),
          :manifest => Manifest.t(),
          optional(atom()) => term()
        }) :: t()
  def sealed_handle(directory, segment_id, file_descriptor, %{base_offset: base_offset, manifest: manifest}) do
    segment = Segment.new(segment_id, directory, base_offset: base_offset)

    %__MODULE__{
      segment: %Segment{
        segment
        | state: :sealed,
          byte_size: manifest.stored_bytes,
          record_count: manifest.record_count
      },
      file_descriptor: file_descriptor,
      format: manifest.format,
      write_position: manifest.stored_bytes,
      next_offset: base_offset + manifest.record_count,
      index: empty_index(),
      expiry: manifest.expiry
    }
  end

  @doc """
  `read_batches/4` from the index entry `{indexed_offset, position}`, at or before `offset`, for a file with no holes. An
  entry that leads to no frame, or to one that starts at another offset, is an error: nothing is searched again.
  """
  @spec read_batches_from(
          t(),
          {non_neg_integer(), non_neg_integer()},
          non_neg_integer(),
          pos_integer(),
          Malachi.Storage.SegmentStore.read_limits()
        ) :: {:ok, FrameRun.run()} | {:large_frame, pos_integer()} | {:error, term()}
  def read_batches_from(%__MODULE__{} = store, {indexed_offset, position}, offset, max_records, limits),
    do: holding_at(store, position, indexed_offset, store.index_interval, offset, max_records, limits)

  # A consumer's offset inside a hole starts past it, as `do_read/3` starts it. The frame that holds the offset is
  # answered whole even past `max_records`, but nothing past the readable stretch is: a frame that says it ends there
  # is not one this store wrote.
  defp do_read_batches(store, offset, max_records, limits) do
    {target, region_start, stop} = readable_region(store.holes, store.segment.base_offset, offset)

    if target >= (stop || Segment.end_offset(store.segment)) do
      {:error, {:offset_gap, offset, target}}
    else
      from_hint(store, target, region_start, fn position, expected, window ->
        holding_at(store, position, expected, window, target, max_records, limits, stop)
      end)
    end
  end

  # The run whose first frame holds `offset`, walking from `position`, where a frame starts at `expected`.
  #
  # Frames are followed by their headers, without their CRCs: whoever reads the run checks each frame it uses, and this
  # may be the process that also takes the writes. A header that lies leads to bytes that are no frame, or to one that
  # starts at another offset. The walk and the run are one read of the file: the frame looked for starts less than one
  # window past `position`, so a read of the window and the bytes asked for holds both.
  defp holding_at(store, position, expected, window, offset, max_records, limits, stop \\ nil) do
    readable_end = stop || Segment.end_offset(store.segment)

    case seek_frame(store, position, expected, offset, {window + limits.max_bytes, limits.max_frame, &peek_frame/3}) do
      {:ok, position, chunk} ->
        batches_at(store, position, chunk, offset, offset + max_records, readable_end, limits)

      {:inside, position, first, _last, chunk} ->
        batches_at(store, position, chunk, first, offset + max_records, readable_end, limits)

      stopped ->
        stopped
    end
  end

  # Runs `from` where the index says the frame holding `offset` is near, and again from the start of its readable
  # stretch when what it found there is damage or a gap.
  defp from_hint(store, offset, region_start, from) do
    from_region = fn -> from.(region_start.position, region_start.offset, @read_window_bytes) end

    case floor_entry(store.index, offset) do
      # A frame with no entry of its own starts less than one interval after the entry before it. An entry before
      # the stretch would lead into the hole, so the stretch is walked from its start instead.
      {indexed_offset, position} when indexed_offset >= region_start.offset and position != region_start.position ->
        case from.(position, indexed_offset, store.index_interval) do
          {:error, {reason, _at, _what}} when reason in [:damaged, :offset_gap] -> from_region.()
          answer -> answer
        end

      _stretch_start ->
        from_region.()
    end
  end

  # Walks frames from `position`, where one starts at `expected`, until the one that starts at `offset`, reading
  # `window` bytes at a time: what is read here is only walked over, so it is no more than the walk needs. An offset
  # inside a frame answers `{:inside, position, first, last}`, that frame's place and its first and last offsets. Both
  # answers end with what was read of the file from that frame on, `<<>>` when nothing was.
  defp seek_frame(_store, position, offset, offset, _reading), do: {:ok, position, <<>>}

  defp seek_frame(store, position, expected, offset, {window, max_frame, frame_at} = reading) do
    with {:ok, chunk} <- read_frames_at(store, position, window, expected, max_frame) do
      case frame_at.(store.format, chunk, expected) do
        {:ok, _summary, _size, _rest} -> seek_in(store, chunk, position, expected, offset, reading)
        stop -> stopped(stop, expected)
      end
    end
  end

  # What stops the walk inside a chunk (its end, or a frame that is not one) is read again as the front of the
  # next chunk, where it is told apart.
  defp seek_in(_store, chunk, position, offset, offset, _reading), do: {:ok, position, chunk}

  defp seek_in(store, chunk, position, expected, offset, {_window, _max_frame, frame_at} = reading) do
    case frame_at.(store.format, chunk, expected) do
      {:ok, %{count: count}, size, rest} when expected + count <= offset ->
        seek_in(store, rest, position + size, expected + count, offset, reading)

      {:ok, %{count: count}, _size, _rest} ->
        {:inside, position, expected, expected + count - 1, chunk}

      _stops_the_chunk ->
        seek_frame(store, position, expected, offset, reading)
    end
  end

  # The whole frames from `position`, the first one starting at `offset`, up to `max_bytes` and at least one.
  # They are one slice of one read, never joined. What stops the run after its first frame, the end of the
  # chunk, damage or a gap, is left for the next call to answer.
  defp frames_at(store, position, offset, to_offset, max_bytes) do
    with {:ok, chunk} <- read_frames_at(store, position, max_bytes, offset) do
      case next_frame(store.format, chunk, offset) do
        {:ok, %{count: count}, _size, _rest} when offset + count > to_offset ->
          cut_frame(store, chunk, offset, to_offset)

        {:ok, %{count: count}, size, rest} ->
          {:ok, whole_run(store, chunk, offset, offset + count, to_offset, size, rest, &next_frame/3)}

        other ->
          stopped(other, offset)
      end
    end
  end

  # The frames from `position` for a consumer: the first, which starts at `first`, whole, and the ones after it that end
  # by `to_offset`. `read` is what the walk to it already read from there on.
  defp batches_at(store, position, read, first, to_offset, readable_end, limits) do
    with {:ok, chunk} <- frames_read(store, position, read, first, limits) do
      case peek_frame(store.format, chunk, first) do
        {:ok, %{count: count}, _size, _rest} when first + count > readable_end ->
          {:error, {:damaged, first, :past_the_readable_end}}

        {:ok, %{count: count}, size, rest} ->
          {:ok, whole_run(store, chunk, first, first + count, min(to_offset, readable_end), size, rest, &peek_frame/3)}

        other ->
          stopped(other, first)
      end
    end
  end

  # The bytes a read of `max_bytes` from `position` gives, out of `read` when it holds them.
  defp frames_read(store, position, read, first, limits) do
    wanted = min(max(limits.max_bytes, @min_frame_window_bytes), store.write_position - position)

    if wanted > 0 and byte_size(read) >= wanted and Frames.claimed_size(read) <= wanted,
      do: {:ok, binary_part(read, 0, wanted)},
      else: read_frames_at(store, position, limits.max_bytes, first, limits.max_frame)
  end

  # The first frame of `chunk`, which ends at `next_offset` and takes `size` bytes, with those of `rest` that follow.
  defp whole_run(store, chunk, first, next_offset, to_offset, size, rest, frame_at) do
    {next_offset, size} = whole_frames(store.format, rest, next_offset, to_offset, size, frame_at)
    run(store, first, next_offset, binary_part(chunk, 0, size))
  end

  defp whole_frames(format, binary, expected, to_offset, total, frame_at) do
    case frame_at.(format, binary, expected) do
      {:ok, %{count: count}, size, rest} when expected + count <= to_offset ->
        whole_frames(format, rest, expected + count, to_offset, total + size, frame_at)

      _stops_the_run ->
        {expected, total}
    end
  end

  # `to_offset` falls inside the batch, which is how a segment sealed below what this copy holds is copied: the
  # batch is cut as `truncate_to/2` would cut it here.
  defp cut_frame(store, chunk, offset, to_offset) do
    case FrameRun.cut(chunk, to_offset - offset) do
      {:ok, {_offset, frame, _size, _summary}} -> {:ok, run(store, offset, to_offset, frame)}
      {:error, reason} -> {:error, {:damaged, offset, reason}}
    end
  end

  # The copy counted its own records as it stored them, so it can tell the one it feeds that none is stamped.
  defp run(store, offset, next_offset, bytes) do
    count = next_offset - offset

    FrameRun.declare(
      %{format: store.format, first: offset, last: next_offset - 1, count: count, bytes: bytes},
      store.expiry
    )
  end

  # The frame at the front of `binary`, which must start at `expected`, checked against its CRC.
  defp next_frame(format, binary, expected), do: format |> Frames.summarize_one(binary, :skip) |> starting_at(expected)

  # The same by its header alone, for a reader that checks the CRC itself.
  defp peek_frame(format, binary, expected), do: format |> Frames.peek_one(binary) |> starting_at(expected)

  defp starting_at({:ok, %{base_offset: base}, _size, _rest}, expected) when base != expected,
    do: {:error, {:offset_gap, expected, base}}

  defp starting_at(frame_or_stop, _expected), do: frame_or_stop

  # Inside the committed bytes there is always a whole frame to find, so anything else is damage.
  defp stopped({:error, {:offset_gap, _expected, _found}} = gap, _offset), do: gap
  defp stopped({:error, reason}, offset), do: {:error, {:damaged, offset, reason}}
  defp stopped(incomplete_or_blank, offset), do: {:error, {:damaged, offset, incomplete_or_blank}}

  defp read_frames_at(store, position, max_bytes, offset, max_frame \\ :infinity) do
    window = max(max_bytes, @min_frame_window_bytes)

    case read_frame_at(store.file_descriptor, position, store.write_position, window, max_frame) do
      {:ok, _chunk} = ok -> ok
      {:large_frame, _bytes} = large -> large
      # The committed bytes end before the records they should hold.
      :eof -> {:error, {:damaged, offset, :incomplete}}
      {:error, _reason} = error -> error
    end
  end

  # `remaining_records` is a decreasing counter so we never call `length/1` per record
  # (which would make a large read O(max_records^2)).
  defp collect(store, target_offset, remaining_records, position, leftover_bytes, collected, stop \\ nil) do
    cond do
      remaining_records <= 0 ->
        Enum.reverse(collected)

      position >= store.write_position and leftover_bytes == <<>> ->
        Enum.reverse(collected)

      true ->
        bytes_to_read = min(@read_window_bytes, store.write_position - position)

        case read_chunk(store.file_descriptor, position, bytes_to_read) do
          :eof ->
            Enum.reverse(collected)

          {:error, _reason} = error ->
            error

          {:ok, chunk} ->
            buffer = leftover_bytes <> chunk
            {records, consumed_bytes} = Frames.decode_all(store.format, buffer)
            {records, at_stop?} = before_stop(records, stop)

            {collected, remaining_records} = take_matching(records, target_offset, remaining_records, collected)

            unconsumed_bytes = binary_part(buffer, consumed_bytes, byte_size(buffer) - consumed_bytes)

            if at_stop?,
              do: Enum.reverse(collected),
              else:
                collect(
                  store,
                  target_offset,
                  remaining_records,
                  position + byte_size(chunk),
                  unconsumed_bytes,
                  collected,
                  stop
                )
        end
    end
  end

  # The records below `stop`, the offset the next declared hole starts at, and whether the read reached it. The
  # frame there is damaged and is never served, even when it decodes: a batch frame whose base offset rotted
  # does, its offset being outside the CRC.
  defp before_stop(records, nil), do: {records, false}

  defp before_stop(records, stop) do
    kept = Enum.take_while(records, &(&1.offset < stop))

    reached? =
      length(kept) < length(records) or match?(%Record{offset: offset} when offset + 1 >= stop, List.last(kept))

    {kept, reached?}
  end

  # Prepends records with offset >= target_offset to `collected`, decrementing the
  # remaining budget; stops once it reaches zero.
  defp take_matching(records, target_offset, remaining_records, collected) do
    Enum.reduce_while(records, {collected, remaining_records}, fn
      record, {collected, remaining_records} ->
        cond do
          remaining_records <= 0 -> {:halt, {collected, remaining_records}}
          record.offset >= target_offset -> {:cont, {[record | collected], remaining_records - 1}}
          true -> {:cont, {collected, remaining_records}}
        end
    end)
  end

  # The whole frame that starts at `position`: one window, or as much as its header claims when that is
  # more, never past the valid end and never past the largest frame (`Malachi.Log.Frames.claimed_size/1`
  # answers 0 for a claim beyond it). One that claims more than `max_frame` is answered with its claim and not read.
  defp read_frame_at(
         file_descriptor,
         position,
         valid_bytes,
         window \\ @read_window_bytes,
         max_frame \\ :infinity
       ) do
    with {:ok, head} <- read_chunk(file_descriptor, position, min(window, valid_bytes - position)) do
      claimed = Frames.claimed_size(head)

      cond do
        claimed <= byte_size(head) or position + claimed > valid_bytes -> {:ok, head}
        max_frame != :infinity and claimed > max_frame -> {:large_frame, claimed}
        true -> read_chunk(file_descriptor, position, claimed)
      end
    end
  end

  # Nothing left at `position`, or a position past the end, which only an index that lies can give.
  defp read_chunk(_file_descriptor, _position, length) when length <= 0, do: :eof

  defp read_chunk(file_descriptor, position, length) do
    case :file.pread(file_descriptor, position, length) do
      {:ok, chunk} -> {:ok, chunk}
      :eof -> :eof
      {:error, _reason} = error -> error
    end
  end

  # --- sparse index (an :array sorted by offset, for O(log n) floor lookups) ---

  # File position of the greatest indexed offset <= target_offset; 0 if none.
  defp floor_position(index, target_offset), do: index |> floor_entry(target_offset) |> elem(1)

  # The greatest index entry `{offset, position}` with offset <= target_offset; `{nil, 0}` if none.
  defp floor_entry(index, target_offset), do: binary_floor(index, target_offset, 0, :array.size(index) - 1, {nil, 0})

  defp binary_floor(_index, _target_offset, low, high, best) when low > high, do: best

  defp binary_floor(index, target_offset, low, high, best) do
    middle = div(low + high, 2)
    {offset, _position} = entry = :array.get(middle, index)

    if offset <= target_offset,
      do: binary_floor(index, target_offset, middle + 1, high, entry),
      else: binary_floor(index, target_offset, low, middle - 1, best)
  end

  # Appends already-ascending entries to the index array (each insert is O(log n)).
  defp append_index_entries(index, entries) do
    Enum.reduce(entries, index, fn entry, accumulated ->
      :array.set(:array.size(accumulated), entry, accumulated)
    end)
  end

  # Scans a segment file in bounded chunks, returning {record_count, valid_bytes, entries, halt}
  # where `entries` is the ascending sparse index, `valid_bytes` is the end of the last valid frame
  # (the safe truncation point after a crash), and `halt` says WHY the scan stopped: `:eof` (clean
  # end of file), `:blank` (unwritten preallocated space), `{:error, reason}` from `Malachi.Log.Record`
  # (a frame that is not one), or `{:read_error, posix}` (the device would not give the bytes up). The
  # last two are kept apart because they mean different things: a bad frame is a finding about the bytes,
  # which recovery classifies, while a failed read says nothing about them and recovery answers it as a
  # storage failure. Never loads the whole file.
  # `expiry` is how the walk counts stamps (`do_walk/7`).
  defp scan_segment(file_descriptor, format, base_offset, index_interval, holes, expiry) do
    on_frame = fn summary, position, {totals, entries, last_indexed_position} ->
      if position - last_indexed_position >= index_interval do
        {total(totals, summary), [{summary.base_offset, position} | entries], position}
      else
        {total(totals, summary), entries, last_indexed_position}
      end
    end

    # Start "behind" by one interval so the segment's first frame is always indexed.
    {valid_bytes, {totals, entries, _last_indexed_position}, halt, end_offset} =
      walk_over(
        file_descriptor,
        {format, on_frame},
        base_offset,
        0,
        {empty_totals(), [], -index_interval},
        holes,
        expiry
      )

    {totals, valid_bytes, Enum.reverse(entries), halt, end_offset}
  end

  # `do_walk/7` across the holes a sealed file declares (`declared_holes/2`), answering where it stopped as
  # `do_walk/7` does and the offset it stopped at. Where the walk stops at exactly the offset a hole starts at, it
  # goes on from the byte position the hole names, at the offset past it; a hole that resumes at the end of the
  # file ends the walk there, cleanly. Damage anywhere else stops it as it stops any walk, and so does a device
  # that cannot be read, wherever.
  defp walk_over(file_descriptor, {format, on_frame}, expected, position, accumulator, holes, expiry \\ :read) do
    tracked = fn summary, at, {inner, _next} -> {on_frame.(summary, at, inner), summary.base_offset + summary.count} end

    {valid_bytes, {accumulator, next}, halt} =
      do_walk(file_descriptor, {format, tracked}, expected, position, <<>>, {accumulator, expected}, expiry)

    case {halt, holes} do
      {{:read_error, _reason}, _holes} ->
        {valid_bytes, accumulator, halt, next}

      {_halt, [{^next, count, _bound, resume} | rest]} ->
        resume_after_hole(file_descriptor, {format, on_frame}, next + count, resume, accumulator, rest, expiry)

      _no_hole_here ->
        {valid_bytes, accumulator, halt, next}
    end
  end

  defp resume_after_hole(file_descriptor, scan, next, resume, accumulator, holes, expiry) do
    case :file.position(file_descriptor, :eof) do
      {:ok, ^resume} -> {resume, accumulator, :eof, next}
      {:ok, _size} -> walk_over(file_descriptor, scan, next, resume, accumulator, holes, expiry)
      {:error, reason} -> {resume, accumulator, {:read_error, reason}, next}
    end
  end

  # The one loop both scans run. It reads the file in bounded windows, hands every complete frame to
  # `on_frame` with the byte position it starts at, and stops at the first thing that is not a
  # frame, returning {valid_bytes, accumulator, halt}. Having exactly one of these matters more than
  # the duplication it removes: `valid_bytes` is where the segment logically ends, and recovery and
  # the scrub disagreeing about that would be a silent split brain over what a copy contains.
  #
  # A `:file.pread/3` error stops the walk with `{:read_error, reason}`, never with the `{:error, reason}`
  # a decoder answers. The detector must not die of the condition it was built to report, and it must not
  # mistake it for another one either: recovery refuses a copy it cannot read (`readable/1`), and the
  # verification scan reports it as damage (`as_damage/1`).
  #
  # Every frame must start at the offset the previous one ended at, the first one at the segment's base
  # offset. A batch frame's base offset is outside its CRC (`Malachi.Log.BatchFrame`), so this is the check
  # that catches a flip there; a frame that fails it is damage like any other (`{:error, :bad_offset}`).
  defp walk(file_descriptor, format, base_offset, on_frame, accumulator) do
    do_walk(file_descriptor, {format, on_frame}, base_offset, 0, <<>>, accumulator)
  end

  # `expiry` is how the frames of `carry` are asked for their stamps. `:read` counts every one: once a read ends the
  # frame `carry` starts with, what is held is searched for the stamp's name, and without it the frames are walked as
  # `:unstamped`, so those of a topic with no TTL are not looked at one by one. `:while_stamped` looks at each frame
  # up to the first that holds a record without a stamp, and goes on as `:skip`, which leaves the count unknown.
  defp do_walk(file_descriptor, {format, on_frame} = scan, expected, valid_bytes, carry, accumulator, expiry \\ :read) do
    case Frames.summarize_one(format, carry, frame_scan(expiry)) do
      {:ok, %{base_offset: ^expected} = summary, frame_size, rest} ->
        accumulator = on_frame.(summary, valid_bytes, accumulator)
        expiry = after_frame(expiry, summary)
        do_walk(file_descriptor, scan, expected + summary.count, valid_bytes + frame_size, rest, accumulator, expiry)

      {:ok, _out_of_place, _frame_size, _rest} ->
        {valid_bytes, accumulator, {:error, :bad_offset}}

      :incomplete ->
        if beyond_the_file?(file_descriptor, valid_bytes, carry),
          do: {valid_bytes, accumulator, :eof},
          else: read_on(file_descriptor, scan, expected, valid_bytes, carry, accumulator, expiry)

      # Unwritten preallocated space, but only if it stays unwritten. A zero frame header with data
      # behind it is damage wearing the shape of empty room, and believing it would end the scan
      # early and report the segment clean while every frame past the hole disappeared.
      :blank ->
        case blank_from(file_descriptor, valid_bytes) do
          :blank -> {valid_bytes, accumulator, :blank}
          :written -> {valid_bytes, accumulator, {:error, :bad_magic}}
          {:error, reason} -> {valid_bytes, accumulator, {:read_error, reason}}
        end

      {:error, reason} ->
        {valid_bytes, accumulator, {:error, reason}}
    end
  end

  # A frame that claims more than one more window, checked against the file before any of it is read:
  # a length that rotted can claim gigabytes, and gathering windows up to the end of the file to learn
  # that it ends there held the whole file in the loop that recovers it. The answer is the one the
  # reads would have reached, the file ending inside the frame.
  defp beyond_the_file?(file_descriptor, valid_bytes, carry) do
    claimed = Frames.claimed_size(carry)

    claimed > byte_size(carry) + @read_window_bytes and
      :file.pread(file_descriptor, valid_bytes + claimed - 1, 1) == :eof
  end

  defp frame_scan(:while_stamped), do: :read
  defp frame_scan(expiry), do: expiry

  defp after_frame(:while_stamped, %{expiry: {count, _at}, count: count}), do: :while_stamped
  defp after_frame(:while_stamped, _summary), do: :skip
  defp after_frame(expiry, _summary), do: expiry

  defp window_scan(expiry, _window) when expiry in [:while_stamped, :skip], do: expiry

  # A window that ends inside its first frame has no frame to ask yet. Searching it at every read of a large frame
  # would go over the same bytes each time.
  defp window_scan(_counting, window) do
    if Frames.claimed_size(window) <= byte_size(window) and not Expiry.maybe_stamped?(window),
      do: :unstamped,
      else: :read
  end

  defp read_on(file_descriptor, scan, expected, valid_bytes, carry, accumulator, expiry) do
    case :file.pread(file_descriptor, valid_bytes + byte_size(carry), @read_window_bytes) do
      {:ok, chunk} ->
        window = carry <> chunk
        do_walk(file_descriptor, scan, expected, valid_bytes, window, accumulator, window_scan(expiry, window))

      :eof ->
        {valid_bytes, accumulator, :eof}

      {:error, reason} ->
        {valid_bytes, accumulator, {:read_error, reason}}
    end
  end

  defp last_indexed_position(index, index_interval) do
    case :array.size(index) do
      0 -> -index_interval
      size -> elem(:array.get(size - 1, index), 1)
    end
  end

  defp persist_index(store) do
    write_index(Segment.index_path(store.segment), :array.to_list(store.index))
  end

  defp write_index(path, entries) do
    binary =
      for {offset, position} <- entries, into: <<>> do
        <<offset::64, position::64>>
      end

    File.write(path, binary)
  end

  defp load_index_file(path) do
    case File.read(path) do
      {:ok, binary} -> :array.from_list(parse_index(binary, []))
      _ -> empty_index()
    end
  end

  defp empty_index, do: :array.new([])

  defp parse_index(<<offset::64, position::64, remaining::binary>>, entries),
    do: parse_index(remaining, [{offset, position} | entries])

  defp parse_index(_remaining, entries), do: Enum.reverse(entries)
end
