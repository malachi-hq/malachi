defmodule Malachi.Log do
  @moduledoc """
  An append-only log made of a sequence of segments: the building block beneath
  NorthGuard's `Range`.

  A log owns a directory of segment files. At most one segment is *active* (appendable);
  the rest are *sealed* (immutable). When the active segment hits a seal threshold (size
  or age), the log **rolls**: it seals the active segment and a subsequent append opens a
  new one. New brokers/segments are created cheaply, which is what gives NorthGuard its
  "balanced by design" property, modelled here at the single-node level.

  ## Offsets and segment naming

  Offsets are globally monotonic across the whole log. Each segment is named by its
  zero-padded `base_offset` (Kafka-style), so segments sort by base offset and each
  sealed segment's end offset is simply the next segment's base offset: no manifest and
  no scan of sealed segments is needed to route reads.

  ## Reads

  `read/3` serves committed records from the *single* segment containing `offset`. To
  read across a roll boundary, the caller advances `offset` and calls again (the normal
  consumer paging pattern). Sealed segments are opened read-only on demand using their
  persisted sparse index, then closed.

  ## Sealing a file versus sealing the log

  Rolling seals one segment *file* and opens another; the log stays open. `seal/1` closes the **log**,
  and records that on disk (`seal_marker_path/1`) so it survives a reopen. That is the durable record a
  fence is built on: `Malachi.Cluster.ReplicationServer` refuses writes to a sealed log and answers
  where it ended, which is how a control-plane segment gets a sealed length it cannot outgrow.

  ## Failures

  A storage failure comes back as the store reported it (`{:error, :enospc}`), unchanged and
  uninterpreted, per the failure contract in `Malachi.Storage.SegmentStore`. A log that answered an
  error is unusable, for the same reason the store's handle is: the operation may have changed the files
  before it failed. The caller closes it and recovers from disk if it wants the segment back.

  Like `Malachi.Storage.ElixirStore`, this is a functional module over an immutable
  handle (no GenServer). Time-based flushing and concurrency belong in a layer on top.
  """

  alias Malachi.Log.Expiry
  alias Malachi.Log.FrameRun
  alias Malachi.Log.Frames
  alias Malachi.Log.Holes
  alias Malachi.Log.Manifest
  alias Malachi.Log.SegmentFiles
  alias Malachi.Storage.Descriptors
  alias Malachi.Storage.Directory
  alias Malachi.Storage.ElixirStore
  alias Malachi.Storage.FileFormat

  @default_store ElixirStore

  @type t :: %__MODULE__{
          directory: Path.t(),
          store: module(),
          sealed_base_offsets: [non_neg_integer()],
          active: term() | nil,
          active_base_offset: non_neg_integer() | nil,
          next_offset: non_neg_integer(),
          segment_opts: keyword(),
          sealed?: boolean(),
          integrity: :ok | map()
        }

  defstruct directory: nil,
            store: @default_store,
            sealed_base_offsets: [],
            active: nil,
            active_base_offset: nil,
            next_offset: 0,
            segment_opts: [],
            # Whether the log as a WHOLE is closed (see `seal/1`), as opposed to the routine sealing of
            # one segment FILE inside a live log. Recovered from the on-disk marker, so the latch
            # survives a restart.
            sealed?: false,
            # What recovery concluded about the ONE segment it scanned (the last/active one), carried
            # here because a sealed handle is closed immediately below and the verdict would be lost
            # with it. `verify/2` is the whole-directory answer; this is the free one, computed by a
            # scan that had to happen anyway.
            integrity: :ok

  @doc """
  Opens a fresh, empty log in `directory`.

  ## Options
    * `:base_offset` - first offset of the log (default `0`)
    * `:store` - `SegmentStore` implementation (default `ElixirStore`)
    * any remaining options (`:max_bytes`, `:max_age_ms`, `:index_interval`,
      `:flush_bytes`) are passed through to each segment.
  """
  @spec open(Path.t(), keyword()) :: {:ok, t()} | {:error, term()}
  def open(directory, opts \\ []) do
    with :ok <- File.mkdir_p(directory) do
      {:ok,
       %__MODULE__{
         directory: directory,
         store: Keyword.get(opts, :store, @default_store),
         next_offset: Keyword.get(opts, :base_offset, 0),
         segment_opts: Keyword.drop(opts, [:base_offset, :store])
       }}
    end
  end

  @doc """
  Reopens an existing log, recovering all segments. Only the last (active) segment is
  scanned; sealed segments are trusted via their file names.

  A visible seal marker is fsynced through its directory before it is trusted, and a failed fsync is
  returned rather than trusted. A marker or segment directory that cannot be examined is an error too,
  never an absent marker. What this does not cover is a directory entry lost before any recovery ran: once
  that entry is gone, nothing here can see the marker, so the log comes back unsealed.

  `:sync_fun` replaces the directory fsync (`Malachi.Storage.Directory.sync/1` by default), the same seam
  `Malachi.Storage.DataDirGuard` takes, so a test can make it fail.
  """
  @spec recover(Path.t(), keyword()) :: {:ok, t()} | {:error, term()}
  def recover(directory, opts \\ []) do
    store = Keyword.get(opts, :store, @default_store)
    sync_fun = Keyword.get(opts, :sync_fun, &Directory.sync/1)
    opts = Keyword.delete(opts, :sync_fun)
    segment_opts = Keyword.drop(opts, [:base_offset, :store])

    with {:ok, sealed?} <- sealed_marker(directory, sync_fun),
         {:ok, base_offsets} <- segment_offsets(directory) do
      if base_offsets == [] do
        with {:ok, log} <- open(directory, opts) do
          {:ok, %{log | sealed?: sealed?}}
        end
      else
        recover_with_segments(directory, store, segment_opts, base_offsets, sealed?)
      end
    end
  end

  # The marker is checked before any segment is read, on both branches of `recover/2`. Its directory
  # is fsynced before the marker is believed: a marker left visible by a seal whose directory fsync
  # failed exists in the page cache, and a power failure can still lose the entry that makes it exist.
  # Only `:enoent` means the marker is absent. Any other stat error, such as EACCES from a directory
  # without search permission, is an error: `File.exists?/1` would answer it as absent and recover an
  # unfenced log. An absent marker costs nothing here, which is the common case for an active log.
  defp sealed_marker(directory, sync_fun) do
    case seal_marker_visible(directory) do
      {:ok, true} ->
        case sync_fun.(directory) do
          :ok -> {:ok, true}
          {:error, reason} -> {:error, {:seal_marker_unsynced, reason}}
        end

      {:ok, false} ->
        {:ok, false}

      {:error, _reason} = error ->
        error
    end
  end

  @doc """
  Whether a seal marker is visible in `directory`. An absent marker answers `{:ok, false}`; a marker that
  cannot be examined is an error, never an absent one. It makes no durability promise: `recover/2` is what
  fsyncs a visible marker before trusting it.
  """
  @spec seal_marker_visible(Path.t()) :: {:ok, boolean()} | {:error, {:seal_marker_unreadable, term()}}
  def seal_marker_visible(directory) do
    case File.stat(seal_marker_path(directory)) do
      {:ok, _stat} -> {:ok, true}
      {:error, reason} when reason in [:enoent, :enotdir] -> {:ok, false}
      {:error, reason} -> {:error, {:seal_marker_unreadable, reason}}
    end
  end

  @doc """
  Buffers `records`, assigning each a globally monotonic offset. Records are not durable
  until `sync/1`. Returns the updated log and the first/last offsets assigned.

  When the segment file the log is about to create is already on disk, it is taken over in place if it is zero
  bytes long and has no manifest, or one that counts no record: its sidecars are removed, the file is reopened, and
  the reopened handle is used only if it is empty, intact and unsealed. Any other file there answers
  `{:error, {:segment_file_exists, %{base_offset: n, bytes: b, sealed?: s}}}`, where `bytes` is the file's size
  (`:unknown` when it cannot be read) and `sealed?` whether it carries a seal marker, so an empty leftover is told
  apart from a populated file. A failure while taking a file over (removing a sidecar, syncing the directory,
  reopening the file) answers that failure's own error, as the store or the filesystem gave it.
  """
  @spec append(t(), [Malachi.Log.Record.t()]) ::
          {:ok, t(), non_neg_integer(), non_neg_integer()} | {:error, term()}
  def append(%__MODULE__{} = log, []), do: {:ok, log, log.next_offset, log.next_offset - 1}

  def append(%__MODULE__{} = log, records) when is_list(records) and records != [],
    do: append_active(log, fn store, active -> store.append(active, records) end)

  @doc """
  Appends frames that are already encoded, byte for byte (`c:Malachi.Storage.SegmentStore.append_frames/3`).
  They must start at the log's next offset. Same answers as `append/2`, plus that callback's refusals. A log
  with no format yet takes `format`.
  """
  @spec append_frames(t(), Frames.format(), [FrameRun.framed(), ...]) ::
          {:ok, t(), non_neg_integer(), non_neg_integer()} | {:error, term()}
  def append_frames(%__MODULE__{} = log, format, [_ | _] = framed) do
    log
    |> with_format(format)
    |> append_active(fn store, active -> store.append_frames(active, format, framed) end)
  end

  defp append_active(log, append) do
    with {:ok, opened} <- ensure_active(log) do
      case append.(opened.store, opened.active) do
        {:ok, active, first_offset, last_offset} ->
          {:ok, %{opened | active: active, next_offset: last_offset + 1}, first_offset, last_offset}

        {:error, _reason} = error ->
          # A segment this very call opened is known to nobody else: the caller still holds the log from
          # before it existed, so closing that log would never reach this descriptor. A segment that was
          # already active is the caller's to close, and closing it here would pull it out from under them.
          if log.active == nil, do: _ = opened.store.close(opened.active)
          error
      end
    end
  end

  @doc "Flushes and fsyncs the active segment, then rolls it if a seal threshold is hit."
  @spec sync(t()) :: {:ok, t()} | {:error, term()}
  def sync(%__MODULE__{active: nil} = log), do: {:ok, log}

  def sync(%__MODULE__{} = log) do
    with {:ok, log} <- flush(log), do: maybe_roll(log)
  end

  @doc """
  Makes every buffered record durable and nothing else: `sync/1` without the roll that may follow it, so an error
  is always the records' own and never that of a file the roll could not write.
  """
  @spec flush(t()) :: {:ok, t()} | {:error, term()}
  def flush(%__MODULE__{active: nil} = log), do: {:ok, log}

  def flush(%__MODULE__{} = log) do
    with {:ok, active} <- log.store.sync(log.active), do: {:ok, %{log | active: active}}
  end

  @doc """
  Forces the active segment to seal (no-op if there is no active segment). An active segment that holds no record
  and can still be written is closed without a seal and cut to zero bytes instead: sealing it would keep its name
  taken while the next append needs it, and that append takes the empty file over. A cut that fails is the error.
  """
  @spec roll(t()) :: {:ok, t()} | {:error, term()}
  def roll(%__MODULE__{active: nil} = log), do: {:ok, log}
  def roll(%__MODULE__{} = log), do: do_roll(log)

  @doc """
  Seals the whole log: flushes and fsyncs, seals and closes whatever segment file is still open, and
  records the seal on disk so a reopened log comes back sealed. Idempotent. An open file that holds no record is
  closed without a seal marker of its own (see `roll/1`), and a file a repair writes after the seal carries none
  until it rolls or the log is sealed again: the log's marker is the fence, not the marker of any one file.

  The flag is the durable RECORD of the seal, not its enforcement. `Malachi.Cluster.ReplicationServer`
  is what refuses a write to a sealed segment, because repair must still be able to write into one:
  its `follow/4` copies records that already carry their assigned offsets, bounded by the sealed end,
  so it can never hand out a new offset, which is the only thing a fence has to prevent.
  """
  @spec seal(t()) :: {:ok, t()} | {:error, term()}
  # Already sealed, so the marker is on disk. Its directory is fsynced again all the same: a seal whose
  # marker was written and whose directory fsync failed leaves the marker visible but not durable, and
  # answering `:ok` here is what tells the caller the fence is final.
  def seal(%__MODULE__{} = log) do
    if damaged?(log), do: {:error, :damaged_tail}, else: seal_undamaged(log)
  end

  # A copy fenced early and completed by a repair after it has a file open whose records nothing sealed.
  defp seal_undamaged(%__MODULE__{sealed?: true} = log) do
    with {:ok, log} <- if(open_records?(log), do: seal_open_file(log), else: {:ok, log}),
         :ok <- Directory.sync(log.directory),
         do: {:ok, log}
  end

  defp seal_undamaged(%__MODULE__{} = log) do
    with {:ok, log} <- seal_open_file(log),
         :ok <- write_seal_marker(log.directory) do
      {:ok, %{log | sealed?: true}}
    end
  end

  defp seal_open_file(log) do
    with {:ok, log} <- sync(log), do: roll(log)
  end

  @doc """
  Whether the log has a file open that `seal/1` would close: any file in a log not sealed, and in a sealed one a file
  that holds records.
  """
  @spec sealable?(t()) :: boolean()
  def sealable?(%__MODULE__{sealed?: true} = log), do: open_records?(log)
  def sealable?(%__MODULE__{active: active}), do: active != nil

  defp open_records?(%__MODULE__{active: nil}), do: false
  defp open_records?(%__MODULE__{} = log), do: log.next_offset > log.active_base_offset

  @doc """
  What a copy whose records are all there still misses on disk to be read without its server
  (`Malachi.Log.SealedReader`): `:unsealed` when the log, or a file with records, has no seal marker, which `seal/1`
  writes; `:undescribed` when only an index or a manifest is missing, which `rebuild_index/2` writes; `:complete`
  otherwise.
  """
  @spec seal_state(Path.t()) :: {:ok, :unsealed | :undescribed | :complete} | {:error, term()}
  def seal_state(directory) do
    with {:ok, marked?} <- seal_marker_visible(directory),
         {:ok, base_offsets} <- segment_offsets(directory) do
      ids = for base <- base_offsets, id = segment_id_for(base), has_bytes?(directory, id), do: id
      has? = fn id, kind -> File.exists?(SegmentFiles.path(directory, id, kind)) end

      cond do
        not marked? or not Enum.all?(ids, &has?.(&1, :seal_marker)) -> {:ok, :unsealed}
        Enum.all?(ids, &(has?.(&1, :index) and has?.(&1, :manifest))) -> {:ok, :complete}
        true -> {:ok, :undescribed}
      end
    end
  end

  defp has_bytes?(directory, id), do: not match?({:ok, %{size: 0}}, File.stat(SegmentFiles.path(directory, id, :log)))

  defp write_seal_marker(directory) do
    # Written after the fsync above, so a marker on disk always means the records it closes over are
    # durable. Empty on purpose: `recover/2` derives `next_offset` from the files, so a marker
    # carrying an end offset would be redundant state that can disagree with them.
    #
    # `:sync` and then an fsync of the directory, rather than `File.touch!/1`, because the marker IS
    # the fence after a restart: a create left in the page cache can be lost by a power failure that
    # keeps the log data, and recovery would then find an unfenced log and start accepting appends into
    # a segment the control plane has sealed. The file's own fsync makes its content durable but not
    # its name; only the directory's fsync persists the entry that makes the marker exist at all.
    with :ok <- File.write(seal_marker_path(directory), <<>>, [:sync]) do
      Directory.sync(directory)
    end
  end

  @doc """
  How the log's records are framed on disk (`t:Malachi.Log.Frames.format/0`), or `nil` while that is not
  decided: a log that holds no segment file yet and was opened without a format (by a read or a probe that
  reaches a segment before its first write). The first write decides it (`with_format/2`). A log recovered
  from files takes the format they hold.
  """
  @spec format(t()) :: Frames.format() | nil
  def format(%__MODULE__{segment_opts: segment_opts}), do: Keyword.get(segment_opts, :format)

  @doc """
  The log with `format` as the format of the segments it creates, when it has none yet. A log that already
  holds a format keeps it, and the caller compares (`format/1`): formats never mix inside a log.
  """
  @spec with_format(t(), Frames.format()) :: t()
  def with_format(%__MODULE__{} = log, format) do
    if format(log) == nil do
      active = if log.active, do: log.store.adopt_format(log.active, format), else: nil
      %{log | active: active, segment_opts: Keyword.put(log.segment_opts, :format, format)}
    else
      log
    end
  end

  @doc """
  Whether recovery kept a damaged tail in the log's last file: rot, a frame in a format this release does
  not know, or a torn write in a file that was already sealed. Such a log reads up to the damage and holds
  bytes past it that it cannot read, so it cannot say where it ends. Everything that would vouch for an end
  refuses it, `seal/1` included, whether or not the file carries a seal marker: an end taken below the
  damage would be below records the copy may hold.

  A torn tail on an active file is not damage: recovery discarded it, and the log ends where it says.
  """
  @spec damaged?(t()) :: boolean()
  def damaged?(%__MODULE__{integrity: :ok}), do: false
  def damaged?(%__MODULE__{integrity: %{reason: :incomplete, sealed?: false}}), do: false
  def damaged?(%__MODULE__{integrity: %{}}), do: true

  @doc "Whether the log as a whole is sealed (no further append will ever be accepted for it)."
  @spec sealed?(t()) :: boolean()
  def sealed?(%__MODULE__{sealed?: sealed?}), do: sealed?

  @doc """
  Where a log records that it is closed as a whole, one level above `Malachi.Log.Segment.seal_marker_path/1`.

  A separate marker on purpose: `sync/1` seals FILES routinely on `:max_bytes`/`:max_age_ms` inside a
  live log, so "the last file is sealed" says nothing about whether the log is closed.
  """
  @spec seal_marker_path(Path.t()) :: Path.t()
  def seal_marker_path(directory), do: Path.join(directory, "SEALED")

  @doc """
  Truncates the whole log so that `end_offset` becomes the offset after its last record: every segment
  file that begins at or above it is removed, and the file that straddles it keeps only the records
  below it. Idempotent, and a no-op when the log already ends at or below `end_offset`.

  This is how a copy is brought back to the length the control plane recorded for its segment. It is
  deliberately NOT the inverse of `seal/1`: sealing a log is a latch and truncating one is not, so a
  caller that does both must truncate first and seal second, or it leaves a fenced copy still holding
  records past the fence. `Malachi.Cluster.ReplicationServer.seal_at/5` is the only caller and does
  exactly that.

  Answers `{:error, :below_base_offset}` for an `end_offset` under the log's first record, which is a
  caller asking about the wrong log rather than a log that needs emptying. An unreadable segment directory
  answers `{:error, {:segments_unreadable, reason}}` instead, because it says nothing about the caller's number.
  A log whose file declares lost stretches (`Malachi.Log.Manifest`) answers `{:error, :declared_holes}`: what its
  seal declared lost never changes afterwards, so no number is the caller's to cut it to. A cut that removes records flushes buffered records first, as `seal/1` flushes: they are not durable, so nothing
  has acknowledged them, but a truncation measured against a file that a pending write is about to extend would
  answer for the wrong bytes. A no-op or a refusal answers before that flush.

  After a cut has changed the disk, a reopen that fails answers `{:error, {:reopen_after_cut, reason}}`: the caller
  must drop the log it holds, whose handle is closed and whose end is stale.
  """
  @spec truncate_to(t(), non_neg_integer()) :: {:ok, t()} | {:error, term()}
  def truncate_to(%__MODULE__{} = log, end_offset) when is_integer(end_offset) do
    if end_offset >= log.next_offset do
      {:ok, log}
    else
      with {:ok, base_offsets} <- segment_offsets(log.directory) do
        cond do
          base_offsets == [] -> {:error, :below_base_offset}
          end_offset < hd(base_offsets) -> {:error, :below_base_offset}
          true -> cut_unless_holed(log, end_offset, base_offsets)
        end
      end
    end
  end

  @doc """
  Reads up to `max_records` committed records from the segment containing `offset`.
  Returns `:eof` past the end of the log, or `{:error, :out_of_range}` below its start.
  """
  @spec read(t(), non_neg_integer(), pos_integer()) ::
          {:ok, [Malachi.Log.Record.t()]} | :eof | {:error, term()}
  def read(%__MODULE__{} = log, offset, max_records)
      when is_integer(offset) and is_integer(max_records) and max_records > 0,
      do: read_file(log, offset, &log.store.read(&1, offset, max_records))

  @doc """
  Reads committed frames as they are stored, from the file holding `offset`: same answers as
  `c:Malachi.Storage.SegmentStore.read_frames/4`, and `read/3`'s for an offset outside the log. A run never
  crosses into the next file, so the caller advances and calls again.
  """
  @spec read_frames(t(), non_neg_integer(), non_neg_integer(), pos_integer()) ::
          {:ok, FrameRun.run()} | :eof | {:inside, non_neg_integer()} | {:error, term()}
  def read_frames(%__MODULE__{} = log, offset, to_offset, max_bytes)
      when is_integer(offset) and is_integer(to_offset) and is_integer(max_bytes) and max_bytes > 0,
      do: read_file(log, offset, &log.store.read_frames(&1, offset, to_offset, max_bytes))

  @doc """
  Reads committed frames for a consumer, the first one holding `offset`: the answers of
  `c:Malachi.Storage.SegmentStore.read_batches/4`, from one file as `read_frames/4`.
  """
  @spec read_batches(t(), non_neg_integer(), pos_integer(), Malachi.Storage.SegmentStore.read_limits()) ::
          {:ok, FrameRun.run()} | :eof | {:large_frame, pos_integer()} | {:error, term()}
  def read_batches(%__MODULE__{} = log, offset, max_records, %{max_bytes: _, max_frame: _} = limits)
      when is_integer(offset) and is_integer(max_records) and max_records > 0,
      do: read_file(log, offset, &log.store.read_batches(&1, offset, max_records, limits))

  # Runs `read` on the one file that holds `offset`, opened for it when it is not the active one.
  defp read_file(log, offset, read) do
    case Enum.find(segment_entries(log), fn {base_offset, end_offset} ->
           offset >= base_offset and offset < end_offset
         end) do
      nil ->
        if offset >= log.next_offset, do: :eof, else: {:error, :out_of_range}

      {base_offset, end_offset} ->
        read_segment(log, base_offset, end_offset, read)
    end
  end

  @doc """
  What this log's committed records weigh in the record frame, whatever format they are stored in: its
  logical length (`c:Malachi.Storage.SegmentStore.logical_bytes/1`). `0` when it cannot be measured.

  This is the number anything that compares replicas wants: it is what gets recorded as a segment's
  `byte_size` when it is sealed, and from there it drives the lost-copy probe that compares replicas. Two
  copies that hold the same records answer the same number, however each stores them.
  """
  @spec logical_bytes(t()) :: non_neg_integer()
  def logical_bytes(%__MODULE__{} = log) do
    case listed_logical_bytes(log) do
      {:ok, bytes} -> bytes
      {:error, _reason} -> 0
    end
  end

  @doc """
  `logical_bytes/1`, but a directory that cannot be listed, or a file that cannot be measured, is an error
  rather than zero bytes. A directory that does not exist holds no sealed files, so only the active segment
  counts.

  The ACTIVE segment is asked (its store keeps the count as it writes). Every other file answers from its
  manifest while the manifest still describes it (`Malachi.Log.Manifest.trusted/2`), and from a scan
  otherwise, so a file cut short after it sealed is measured as what it holds now.
  """
  @spec listed_logical_bytes(t()) :: {:ok, non_neg_integer()} | {:error, term()}
  def listed_logical_bytes(%__MODULE__{} = log) do
    active_bytes = if log.active, do: log.store.logical_bytes(log.active), else: 0
    sum_files(log.directory, log.active_base_offset, active_bytes, &file_logical_bytes(log.directory, &1, log))
  end

  @doc """
  `listed_logical_bytes/1` for a log nobody has open: every file in `directory` answers from its manifest
  or a scan. `opts` are the log's options (`:store` and the segment options).
  """
  @spec directory_logical_bytes(Path.t(), keyword()) :: {:ok, non_neg_integer()} | {:error, term()}
  def directory_logical_bytes(directory, opts \\ []) do
    log = %__MODULE__{
      directory: directory,
      store: Keyword.get(opts, :store, @default_store),
      segment_opts: Keyword.drop(opts, [:store, :base_offset])
    }

    sum_files(directory, nil, 0, &file_logical_bytes(directory, &1, log))
  end

  @doc """
  How many bytes this log's committed frames take on disk: what retention counts against the disk, and
  what `seal_segment` records as `stored_bytes`. Sealed files are measured with `File.stat/1`; the ACTIVE
  segment is asked, because a store may size its file ahead of what it has written
  (`Malachi.Storage.Preallocation`) and stat would then report the room rather than the log.
  """
  @spec stored_bytes(t()) :: non_neg_integer()
  def stored_bytes(%__MODULE__{} = log) do
    case listed_stored_bytes(log) do
      {:ok, bytes} -> bytes
      {:error, _reason} -> 0
    end
  end

  @doc "`stored_bytes/1`, but a directory that cannot be listed, or a file that cannot be sized, is an error."
  @spec listed_stored_bytes(t()) :: {:ok, non_neg_integer()} | {:error, term()}
  def listed_stored_bytes(%__MODULE__{} = log) do
    active_bytes = if log.active, do: log.store.stored_bytes(log.active), else: 0
    sum_files(log.directory, log.active_base_offset, active_bytes, &file_size(log.directory, &1))
  end

  @doc "`stored_bytes/1` for a log nobody has open: the size of every segment file in `directory`."
  @spec directory_stored_bytes(Path.t()) :: {:ok, non_neg_integer()} | {:error, term()}
  def directory_stored_bytes(directory), do: sum_files(directory, nil, 0, &file_size(directory, &1))

  @doc """
  The format of the segment files in `directory`, from the first one that has a frame
  (`Malachi.Storage.FileFormat`), or `nil`
  when none does (no file, or files that hold nothing yet). Formats never mix inside a log.
  """
  @spec directory_format(Path.t()) :: Frames.format() | nil
  def directory_format(directory) do
    case SegmentFiles.log_paths(directory) do
      {:ok, paths} ->
        Enum.find_value(paths, fn path ->
          case FileFormat.of_path(path) do
            {:ok, format} -> format
            {:error, _reason} -> nil
          end
        end)

      {:error, _reason} ->
        nil
    end
  end

  @doc """
  What this log's committed records say about expiry (`t:Malachi.Log.Expiry.tally/0`): the active segment's count,
  and each other file's from its manifest. `:unknown` as soon as one file cannot say, since a tally that left a
  file out would claim something about records nobody looked at.
  """
  @spec expiry(t()) :: Expiry.tally()
  def expiry(%__MODULE__{} = log) do
    active = if log.active, do: log.store.expiry(log.active), else: Expiry.empty()
    files_expiry(log.directory, log.active_base_offset, active)
  end

  @doc "`expiry/1` for a log nobody has open. `:unknown` for a directory with no file."
  @spec directory_expiry(Path.t()) :: Expiry.tally()
  def directory_expiry(directory) do
    case SegmentFiles.list(directory) do
      {:ok, [_ | _]} -> files_expiry(directory, nil, Expiry.empty())
      _none_or_unreadable -> :unknown
    end
  end

  defp files_expiry(directory, skip_base_offset, initial) do
    case fold_files(directory, skip_base_offset, initial, &file_expiry(directory, &1), &Expiry.merge/2) do
      {:ok, tally} -> tally
      {:error, _reason} -> :unknown
    end
  end

  # Only from a manifest: measuring the file's logical length has already scanned a batch file without one and
  # left it (`cache_manifest/4`), and a record file without one is sized without being read.
  defp file_expiry(directory, base_offset) do
    id = segment_id_for(base_offset)

    case Manifest.trusted(SegmentFiles.path(directory, id, :manifest), SegmentFiles.path(directory, id, :log)) do
      {:ok, manifest} -> {:ok, manifest.expiry}
      :untrusted -> {:ok, :unknown}
      {:error, _no_descriptor} = error -> error
    end
  end

  defp sum_files(directory, skip_base_offset, initial, measure),
    do: fold_files(directory, skip_base_offset, initial, measure, &Kernel.+/2)

  defp fold_files(directory, skip_base_offset, initial, measure, combine) do
    case SegmentFiles.list(directory) do
      {:error, reason} ->
        {:error, reason}

      {:ok, base_offsets} ->
        base_offsets
        |> Enum.reject(&(&1 == skip_base_offset))
        |> Enum.reduce_while({:ok, initial}, fn base_offset, {:ok, sum} ->
          case measure.(base_offset) do
            {:ok, measured} -> {:cont, {:ok, combine.(sum, measured)}}
            {:error, reason} -> {:halt, {:error, reason}}
          end
        end)
    end
  end

  defp file_size(directory, base_offset) do
    case File.stat(SegmentFiles.log_path(directory, base_offset)) do
      {:ok, %{size: size}} -> {:ok, size}
      # removed between the listing and the stat (retention, a truncation): it holds nothing now
      {:error, :enoent} -> {:ok, 0}
      {:error, _reason} = error -> error
    end
  end

  defp file_logical_bytes(directory, base_offset, %__MODULE__{} = log) do
    id = segment_id_for(base_offset)
    log_path = SegmentFiles.path(directory, id, :log)

    case Manifest.trusted(SegmentFiles.path(directory, id, :manifest), log_path) do
      {:ok, manifest} -> {:ok, manifest.logical_bytes}
      :untrusted -> scanned_logical_bytes(directory, base_offset, log, log_path)
      {:error, _no_descriptor} = error -> error
    end
  end

  # A record file weighs what it holds, frame for frame, so its size is its logical length, as it has always
  # been measured. A batch file is scanned; one the scan reports damaged counts for nothing, so the copy reads
  # as short and is repaired rather than vouched for.
  defp scanned_logical_bytes(directory, base_offset, log, log_path) do
    with {:ok, format} <- FileFormat.of_path(log_path) do
      case format do
        :batch ->
          opts = [base_offset: base_offset] ++ Keyword.delete(log.segment_opts, :format)

          case log.store.verify(directory, segment_id_for(base_offset), opts) do
            {:ok, %{logical_bytes: bytes} = counts} ->
              _ = cache_manifest(directory, base_offset, log_path, counts)
              {:ok, bytes}

            {:error, verdict} ->
              unscanned_bytes(verdict)
          end

        _record_or_unknown ->
          file_size(directory, base_offset)
      end
    end
  end

  # A scan that could not open the file, or the index or manifest beside it, says nothing about it: not a copy that
  # holds nothing. The verdict carries the refusal as its reason, or as its detail for the files beside.
  defp unscanned_bytes(%{reason: reason} = verdict) do
    case Enum.find([reason, Map.get(verdict, :detail)], &Descriptors.exhausted?/1) do
      nil -> {:ok, 0}
      no_descriptor -> {:error, no_descriptor}
    end
  end

  defp unscanned_bytes(_gone), do: {:ok, 0}

  # A clean scan's numbers, kept as the file's manifest so the next question about it is a stat instead of a
  # scan: a follower's copy is never sealed by its own store, so without this every probe of it after a restart
  # would scan the whole file again, inside the replication server's loop.
  #
  # It is a cache, and it is written as one. It records the file's size as it is now, a preallocated tail
  # included, so it is believed exactly while the file keeps that size (`Malachi.Log.Manifest.trusted/2`): a copy
  # that is caught up, cut or rewritten is scanned again and cached again. It goes through a temporary file and
  # a rename, so a reader never sees half of one, and without an fsync, since losing it costs one scan. The scrub
  # does not judge it: it checks only the manifest of a file its own store sealed (`Malachi.Storage.ElixirStore`).
  defp cache_manifest(directory, base_offset, log_path, counts) do
    id = segment_id_for(base_offset)

    with {:ok, %{size: size}} <- File.stat(log_path) do
      # A scan that walked across declared holes is cached with them, as the version 2 it replaces: a version 1
      # would describe the file as ending at its first hole.
      manifest = %Manifest{
        format: counts.format,
        record_count: counts.records,
        logical_bytes: counts.logical_bytes,
        logical_hash: counts.logical_hash,
        stored_bytes: size,
        holes: Map.get(counts, :holes, []),
        expiry: counts.expiry,
        segment: Path.basename(directory),
        base_offset: base_offset
      }

      temporary = SegmentFiles.path(directory, id, :manifest_cache)

      with :ok <- File.write(temporary, Manifest.encode(manifest)) do
        File.rename(temporary, SegmentFiles.path(directory, id, :manifest))
      end
    end
  end

  @doc "Whether the log has buffered records not yet flushed."
  @spec pending?(t()) :: boolean()
  def pending?(%__MODULE__{active: nil}), do: false
  def pending?(%__MODULE__{} = log), do: log.store.pending?(log.active)

  @doc "Closes the active segment's file handle, if any."
  @spec close(t()) :: :ok
  def close(%__MODULE__{active: nil}), do: :ok
  def close(%__MODULE__{} = log), do: log.store.close(log.active)

  @doc """
  Closes the log and removes its directory with every segment file, irreversible. The log owns its
  directory, so this drops all of its data (used by retention to expire a whole segment). Best-effort
  on the file removal: a leftover file without control-plane metadata is harmless.
  """
  @spec delete(t()) :: :ok
  def delete(%__MODULE__{} = log) do
    _ = close(log)
    _ = File.rm_rf(log.directory)
    :ok
  end

  @doc """
  Verifies every segment file in `directory` **read-only**, checking each record's checksum, and
  aggregates the result. Unlike `recover/2` it opens nothing for writing, repairs nothing, and
  trusts nothing by filename: this is what a background scrub uses to catch corruption at rest in
  segments that are sealed and therefore never re-scanned by the normal open path.

  Returns `{:ok, %{records: n, bytes: b, files: k}}` when every file is intact, `{:error, details}`
  for the first damaged file (with its path, byte position and reason), or `{:error, :enoent}` when
  the directory holds no segment files at all (nothing stored here, or retention removed it).

  ## Options
    * `:store` - `SegmentStore` implementation (default `Malachi.Storage.ElixirStore`)
  """
  @spec verify(Path.t(), keyword()) ::
          {:ok,
           %{
             records: non_neg_integer(),
             bytes: non_neg_integer(),
             logical_bytes: non_neg_integer(),
             files: non_neg_integer()
           }}
          | {:error, map() | :enoent}
  def verify(directory, opts \\ []) do
    store = Keyword.get(opts, :store, @default_store)
    segment_opts = Keyword.drop(opts, [:base_offset, :store])

    case base_offsets_in(directory) do
      [] ->
        {:error, :enoent}

      base_offsets ->
        initial = {:ok, %{records: 0, bytes: 0, logical_bytes: 0, files: 0}}

        Enum.reduce_while(file_opts(base_offsets, segment_opts), initial, fn {base_offset, opts}, {:ok, totals} ->
          case store.verify(directory, segment_id_for(base_offset), opts) do
            {:ok, %{records: records, bytes: bytes, logical_bytes: logical}} ->
              {:cont,
               {:ok,
                %{
                  totals
                  | records: totals.records + records,
                    bytes: totals.bytes + bytes,
                    logical_bytes: totals.logical_bytes + logical,
                    files: totals.files + 1
                }}}

            {:error, _details} = error ->
              {:halt, error}
          end
        end)
    end
  end

  @doc """
  Reads a log whose files may hold damage through to its end, read-only, and answers every offset it ever
  assigned: `end_offset`, the stretches it lost as a seal declares them (`Malachi.Log.Holes`), and what each
  file holds (`c:Malachi.Storage.SegmentStore.measure/3`, `files`, in order).

  Each file but the last is bounded by the base offset of the file after it, which is where its offsets end
  exactly; only the last file's lost tail can be a ceiling. A stretch that runs from the end of one file into
  the start of the next is declared once. `{:error, :enoent}` for a log with no file; a file that cannot be
  measured answers its own error, and nothing is measured past it.
  """
  @spec measure(Path.t(), keyword()) ::
          {:ok, %{end_offset: non_neg_integer(), holes: Holes.t(), files: [map()]}} | {:error, term()}
  def measure(directory, opts \\ []) do
    store = Keyword.get(opts, :store, @default_store)
    segment_opts = Keyword.drop(opts, [:base_offset, :store])

    with {:ok, base_offsets} <- segment_offsets(directory) do
      base_offsets
      |> file_opts(segment_opts)
      |> Enum.reduce_while({:ok, []}, fn {base_offset, opts}, {:ok, files} ->
        case store.measure(directory, segment_id_for(base_offset), opts) do
          {:ok, file} -> {:cont, {:ok, [file | files]}}
          {:error, _reason} = error -> {:halt, error}
        end
      end)
      |> measured()
    end
  end

  defp measured({:ok, []}), do: {:error, :enoent}

  defp measured({:ok, [last | _] = reversed}) do
    files = Enum.reverse(reversed)
    holes = for file <- files, %{from: from, count: count, bound: bound} <- file.holes, do: {from, count, bound}
    {:ok, %{end_offset: last.end_offset, holes: Holes.join_touching(holes), files: files}}
  end

  defp measured(error), do: error

  @doc """
  Moves the log's end from where it is to `offset`, past offsets a seal declared lost, so a copy of a segment
  with a hole holds the readable records on both sides of it and none in it: the file being written is closed
  (`roll/1`), and the next append opens a file that starts at `offset`. Idempotent at `offset`; an `offset`
  below the end is `{:error, :below_end}`, since the records there are held.

  `Malachi.Cluster.Catchup` is the only caller, and moves only across a stretch the control plane declared
  lost, never one it inferred: nothing here can tell the two apart.
  """
  @spec skip_to(t(), non_neg_integer()) :: {:ok, t()} | {:error, term()}
  def skip_to(%__MODULE__{next_offset: offset} = log, offset), do: {:ok, log}
  def skip_to(%__MODULE__{next_offset: next_offset}, offset) when offset < next_offset, do: {:error, :below_end}

  def skip_to(%__MODULE__{} = log, offset) do
    with {:ok, log} <- sync(log),
         {:ok, log} <- roll(log),
         do: {:ok, %{log | next_offset: offset}}
  end

  @doc """
  Seals, on disk, a log whose files hold damage, as the control plane sealed its segment: `lost` is the
  segment's declared stretches (`Malachi.Metadata.lost/1`) and `end_offset` its recorded end.

  The log is measured first (`measure/2`), and refused when the measurement and the seal disagree: a damaged
  stretch outside every declared one is `{:error, :undeclared_damage}`, and an end past the recorded one is
  `{:error, :end_past_seal}`. Neither happens to a copy the seal measured, which nothing has written since;
  they are a copy that changed, and nothing is written for one. Otherwise every file is sealed on its own
  marker, its index and manifest are rebuilt across the part of `lost` that falls in it (`rebuild_index/2`,
  which writes a version 2 manifest for a file that declares a hole, `Malachi.Log.Manifest`), and the log's
  marker is written last, each durable before the next. A crash between two steps leaves a log whose damage
  is still undeclared on disk, which recovery opens as damaged, as it did before: the call is repeated.

  Idempotent, and read-only until the measurement agrees. `opts` are those of `measure/2`.
  """
  @spec seal_over_holes(Path.t(), Holes.t(), non_neg_integer(), keyword()) :: :ok | {:error, term()}
  def seal_over_holes(directory, lost, end_offset, opts \\ []) do
    with {:ok, measured} <- measure(directory, opts),
         :ok <- within_seal(measured, lost, end_offset),
         {:ok, base_offsets} <- segment_offsets(directory),
         :ok <- write_file_seal_markers(directory, base_offsets),
         :ok <- rebuild_index(directory, [lost: lost] ++ opts) do
      write_seal_marker(directory)
    end
  end

  defp within_seal(%{end_offset: measured_end}, _lost, end_offset) when measured_end > end_offset,
    do: {:error, :end_past_seal}

  defp within_seal(%{holes: measured}, lost, _end_offset) do
    declared? = fn {from, count, _bound} ->
      Enum.any?(lost, fn {start, length, _bound} -> from >= start and from + count <= start + length end)
    end

    if Enum.all?(measured, declared?), do: :ok, else: {:error, :undeclared_damage}
  end

  # Each file's own marker, as a roll leaves it, synced, and the directory once for every name.
  defp write_file_seal_markers(directory, base_offsets) do
    base_offsets
    |> Enum.reduce_while(:ok, fn base_offset, :ok ->
      case File.write(SegmentFiles.path(directory, segment_id_for(base_offset), :seal_marker), <<>>, [:sync]) do
        :ok -> {:cont, :ok}
        {:error, _reason} = error -> {:halt, error}
      end
    end)
    |> then(fn result -> with :ok <- result, do: Directory.sync(directory) end)
  end

  @doc """
  Rebuilds the sparse index of every segment in `directory` from the segments themselves.

  The repair for a damaged index: it is derived data, so no replica is involved, unlike a damaged
  segment. Only call it after `verify/2` reports the records intact, or the rebuilt index will
  faithfully describe the damage. An absent index file is not an error to begin with (reads just
  scan from the start of the segment), so a rebuild simply puts the fast path back.
  """
  @spec rebuild_index(Path.t(), keyword()) :: :ok | {:error, term()}
  def rebuild_index(directory, opts \\ []) do
    store = Keyword.get(opts, :store, @default_store)
    segment_opts = Keyword.drop(opts, [:base_offset, :store])

    case base_offsets_in(directory) do
      [] ->
        {:error, :enoent}

      base_offsets ->
        Enum.reduce_while(file_opts(base_offsets, segment_opts), :ok, fn {base_offset, opts}, :ok ->
          case store.rebuild_index(directory, segment_id_for(base_offset), opts) do
            :ok -> {:cont, :ok}
            {:error, _reason} = error -> {:halt, error}
          end
        end)
    end
  end

  # --- internals ---

  # What a seal declared lost never changes after it, so a log with a file that declares lost stretches in a
  # manifest that is believed is never cut. One whose manifests cannot be opened is not cut either.
  defp cut_unless_holed(log, end_offset, base_offsets) do
    case Enum.find_value(base_offsets, &uncuttable(log.directory, &1)) do
      nil -> do_truncate_to(log, end_offset, base_offsets)
      reason -> {:error, reason}
    end
  end

  defp uncuttable(directory, base_offset) do
    id = segment_id_for(base_offset)

    case Manifest.trusted(SegmentFiles.path(directory, id, :manifest), SegmentFiles.path(directory, id, :log)) do
      {:ok, %Manifest{holes: [_ | _]}} -> :declared_holes
      {:error, reason} -> {:segments_unreadable, reason}
      _nothing_declared -> nil
    end
  end

  # Each file's options: its base offset and, for every file but the last, where the next one starts, which
  # bounds the offsets it holds and so the part of a declared lost stretch (`:lost`) that is its.
  defp file_opts(base_offsets, segment_opts) do
    base_offsets
    |> Enum.zip(Enum.drop(base_offsets, 1) ++ [nil])
    |> Enum.map(fn
      {base_offset, nil} -> {base_offset, [base_offset: base_offset] ++ segment_opts}
      {base_offset, limit} -> {base_offset, [base_offset: base_offset, end_limit: limit] ++ segment_opts}
    end)
  end

  defp do_truncate_to(%__MODULE__{} = log, end_offset, base_offsets) do
    {kept, dropped} = Enum.split_with(base_offsets, &(&1 < end_offset))

    # Flush, then close, before a single file is touched. Closing is what gives the preallocated tail
    # back (`c:Malachi.Storage.SegmentStore.close/1`), so the file the cut lands in is measured as its
    # contents rather than as the room it was given.
    with {:ok, log} <- sync(log),
         :ok <- close(log),
         :ok <- drop_segments(log, dropped),
         :ok <- cut_last_segment(log, kept, end_offset),
         # The removals are made durable here rather than inside the loop: a directory fsync persists
         # every entry it has, so one at the end covers them all, and a crash before it simply leaves
         # files a later pass removes again.
         :ok <- Directory.sync(log.directory) do
      # The cut has already changed the disk, so a failed reopen is tagged: the caller must not keep the log it holds,
      # whose handle is closed and whose end is stale.
      case recover(log.directory, [base_offset: end_offset, store: log.store] ++ log.segment_opts) do
        {:ok, reopened} -> {:ok, reopened}
        {:error, reason} -> {:error, {:reopen_after_cut, reason}}
      end
    end
  end

  defp drop_segments(%__MODULE__{} = log, base_offsets) do
    Enum.reduce_while(base_offsets, :ok, fn base_offset, :ok ->
      id = segment_id_for(base_offset)

      # The sidecar and the per-segment seal marker go with the data file. A `.sealed` left behind
      # would make a later segment reusing that name come back sealed, and an orphan `.idx` would be
      # loaded by the next reader of a file that no longer matches it.
      #
      # The data file goes LAST, and that order is the only thing that makes a failure here recoverable.
      # `Malachi.Log.SegmentFiles.list/1` finds a segment through its `.log` and nothing else, so removing that
      # first and then failing on a sidecar takes the segment out of every later pass's view while its
      # leftovers stay on disk. While the `.log` is still there, a retried truncation finds the segment
      # again and finishes the job. `SegmentFiles.removal_order/0` is that order.
      case remove_files(log.directory, id, SegmentFiles.removal_order()) do
        :ok -> {:cont, :ok}
        {:error, _reason} = error -> {:halt, error}
      end
    end)
  end

  # Removes `kinds` of segment `id`'s files in the order given, stopping at the first that cannot be removed.
  # A file that is already gone is not an error.
  defp remove_files(directory, id, kinds) do
    kinds
    |> Enum.map(&SegmentFiles.path(directory, id, &1))
    |> Enum.find_value(:ok, &removal_error/1)
  end

  defp removal_error(path) do
    case File.rm(path) do
      :ok -> nil
      {:error, :enoent} -> nil
      {:error, _reason} = error -> error
    end
  end

  defp cut_last_segment(_log, [], _end_offset), do: :ok

  defp cut_last_segment(%__MODULE__{} = log, kept, end_offset) do
    base_offset = List.last(kept)
    opts = [base_offset: base_offset] ++ log.segment_opts

    # Recovered rather than kept from the handle above: the file this cut lands in is usually a SEALED
    # one, which `recover/2` closes and does not hold open, and reopening it is also what re-verifies
    # the records the cut is about to make permanent.
    with {:ok, handle} <- log.store.recover(log.directory, segment_id_for(base_offset), opts) do
      case log.store.truncate_to(handle, end_offset) do
        {:ok, handle} ->
          _ = log.store.close(handle)
          :ok

        {:error, _reason} = error ->
          _ = log.store.close(handle)
          error
      end
    end
  end

  @doc """
  The base offsets of the segment files in `directory`, sorted, as `Malachi.Log.SegmentFiles.list/1` finds them.
  A directory that does not exist (or whose parent is a file) holds no segments, so `{:ok, []}`; one that cannot be
  listed is an error, never an empty list.
  """
  @spec segment_offsets(Path.t()) :: {:ok, [non_neg_integer()]} | {:error, {:segments_unreadable, term()}}
  def segment_offsets(directory) do
    case SegmentFiles.list(directory) do
      {:ok, offsets} -> {:ok, offsets}
      {:error, reason} -> {:error, {:segments_unreadable, reason}}
    end
  end

  # The other readers (`verify/2` and `rebuild_index/2`) keep their answer for an unreadable directory as it was:
  # no segments. `truncate_to/2` reports the error instead.
  defp base_offsets_in(directory) do
    case segment_offsets(directory) do
      {:ok, base_offsets} -> base_offsets
      {:error, _reason} -> []
    end
  end

  defp recover_with_segments(directory, store, segment_opts, base_offsets, sealed?) do
    last_base_offset = List.last(base_offsets)
    opts = [base_offset: last_base_offset] ++ segment_opts

    with {:ok, handle} <- store.recover(directory, segment_id_for(last_base_offset), opts) do
      recovered_log(directory, store, segment_opts, base_offsets, sealed?, handle)
    end
  end

  defp recovered_log(directory, store, segment_opts, base_offsets, sealed?, handle) do
    last_base_offset = List.last(base_offsets)
    next_offset = store.next_offset(handle)

    # The files say which format the log holds, and a segment it rolls to next takes the same one: formats
    # never mix inside a log, which is one control-plane segment.
    # The last file's own frames say which format the log holds; a last file with none yet (a crash left it
    # empty or blank) takes the format of the files before it, and a log with no frame anywhere stays
    # undecided until its first write (`with_format/2`).
    format = store.format(handle) || directory_format(directory) || Keyword.get(segment_opts, :format)
    handle = if format, do: store.adopt_format(handle, format), else: handle

    log = %__MODULE__{
      directory: directory,
      store: store,
      segment_opts: Keyword.put(segment_opts, :format, format),
      next_offset: next_offset,
      sealed?: sealed?,
      integrity: store.integrity(handle)
    }

    if store.sealed?(handle) do
      _ = store.close(handle)
      {:ok, %{log | sealed_base_offsets: base_offsets, active: nil, active_base_offset: nil}}
    else
      {:ok,
       %{
         log
         | sealed_base_offsets: base_offsets -- [last_base_offset],
           active: handle,
           active_base_offset: last_base_offset
       }}
    end
  end

  defp ensure_active(%__MODULE__{active: nil} = log) do
    base_offset = log.next_offset
    opts = [base_offset: base_offset] ++ log.segment_opts

    case log.store.open(log.directory, segment_id_for(base_offset), opts) do
      {:ok, active} -> {:ok, %{log | active: active, active_base_offset: base_offset}}
      {:error, :already_exists} -> adopt_existing(log, base_offset, opts)
      {:error, _reason} = error -> error
    end
  end

  defp ensure_active(%__MODULE__{} = log), do: {:ok, log}

  # The file this log is about to create is already on disk. One that holds no record is taken over where it
  # is: a crash between creating a file and flushing into it leaves one, so does an open that failed after
  # creating it, and so did a binary that sealed an empty file. Its sidecars go (a seal marker on a file with
  # nothing to make immutable, and a manifest or index describing nothing), the `.log` itself never does, and
  # the reopened handle is used only if it really is empty and writable.
  #
  # A file that holds anything, or whose manifest says it held something or cannot be read, is a disagreement
  # between this log and the disk. It is refused with what the disk holds, so the copy fails with a reason that
  # tells an empty leftover from a populated file.
  defp adopt_existing(log, base_offset, opts) do
    id = segment_id_for(base_offset)
    found = existing_file(log.directory, id, base_offset)

    with true <- found.bytes == 0 and manifest_counts_nothing?(log.directory, id),
         :ok <- remove_files(log.directory, id, SegmentFiles.removal_order() -- [:log]),
         :ok <- Directory.sync(log.directory),
         {:ok, handle} <- log.store.recover(log.directory, id, opts) do
      adopt(log, handle, base_offset, found)
    else
      false -> {:error, {:segment_file_exists, found}}
      {:error, _reason} = error -> error
    end
  end

  defp existing_file(directory, id, base_offset) do
    bytes =
      case File.stat(SegmentFiles.path(directory, id, :log)) do
        {:ok, %File.Stat{size: size}} -> size
        {:error, _reason} -> :unknown
      end

    %{base_offset: base_offset, bytes: bytes, sealed?: File.exists?(SegmentFiles.path(directory, id, :seal_marker))}
  end

  # Read, not `Manifest.trusted/2`: that answers `:untrusted` precisely for an empty file whose manifest says it
  # held records, which must refuse rather than pass as a file with no manifest.
  defp manifest_counts_nothing?(directory, id) do
    case Manifest.read(SegmentFiles.path(directory, id, :manifest)) do
      {:error, :enoent} -> true
      {:ok, %Manifest{record_count: 0}} -> true
      _counted_or_unreadable -> false
    end
  end

  defp adopt(log, handle, base_offset, found) do
    if log.store.next_offset(handle) == base_offset and log.store.integrity(handle) == :ok and
         not log.store.sealed?(handle) do
      {:ok,
       %{
         log
         | active: handle,
           active_base_offset: base_offset,
           # A sealed file is listed there by recovery; adopted, it is the active one, and listing it twice would
           # give the same base offset two entries.
           sealed_base_offsets: log.sealed_base_offsets -- [base_offset]
       }}
    else
      _ = log.store.close(handle)
      {:error, {:segment_file_exists, found}}
    end
  end

  defp maybe_roll(%__MODULE__{} = log) do
    now_ms = System.system_time(:millisecond)

    if not log.store.sealed?(log.active) and log.store.should_seal?(log.active, now_ms) do
      do_roll(log)
    else
      {:ok, log}
    end
  end

  defp do_roll(%__MODULE__{} = log) do
    if holds_nothing?(log), do: close_unsealed(log), else: seal_active(log)
  end

  # Sealing a file that holds no record makes nothing immutable and keeps its name taken while `next_offset`
  # still points at it, so the next append would try to create that same file. Such a file is closed without a
  # seal and cut to zero bytes instead, and the next append takes the empty file over (`adopt_existing/3`). It is
  # not listed as sealed, because it is not.
  #
  # Asked of the HANDLE, never of `log.integrity`, which recovery set and a roll leaves stale. A clean file, or one
  # whose torn tail recovery dropped (`:incomplete`), is writable and stays. Anything else, rot above all, is a
  # tail the store kept and refuses to write past, and goes on to `seal/1` of the store, which refuses it too, so
  # the copy fails instead of vouching for an end below records it may hold. A torn SEALED file reports
  # `:incomplete` too, but recovery never makes a sealed file the active one.
  defp holds_nothing?(%__MODULE__{} = log) do
    log.store.next_offset(log.active) == log.active_base_offset and writable_verdict?(log.store.integrity(log.active))
  end

  defp writable_verdict?(:ok), do: true
  defp writable_verdict?(%{reason: :incomplete}), do: true
  defp writable_verdict?(_kept_tail), do: false

  defp close_unsealed(%__MODULE__{} = log) do
    _ = log.store.close(log.active)

    with :ok <- cut_to_empty(SegmentFiles.path(log.directory, segment_id_for(log.active_base_offset), :log)) do
      {:ok, %{log | active: nil, active_base_offset: nil}}
    end
  end

  # The store's close gives room back only when it allocated that room, and as a best effort. The file holds no
  # record, so whatever bytes remain are blank room or a torn tail recovery dropped: they are cut here and fsynced,
  # and a cut that fails is the answer, as it was when a file like this went through the store's seal. A file left
  # with bytes in it would be measured by its size and could not be taken over by the next append.
  defp cut_to_empty(path) do
    with {:ok, file_descriptor} <- :file.open(path, [:read, :write, :raw, :binary]) do
      result =
        with :ok <- :file.truncate(file_descriptor) do
          :file.sync(file_descriptor)
        end

      _ = :file.close(file_descriptor)
      result
    end
  end

  defp seal_active(%__MODULE__{} = log) do
    with {:ok, sealed} <- log.store.seal(log.active) do
      _ = log.store.close(sealed)

      {:ok,
       %{
         log
         | sealed_base_offsets: log.sealed_base_offsets ++ [log.active_base_offset],
           active: nil,
           active_base_offset: nil
       }}
    end
  end

  # Returns [{base_offset, end_offset}] for every segment, in ascending order.
  defp segment_entries(%__MODULE__{} = log) do
    active = if log.active_base_offset, do: [log.active_base_offset], else: []

    case log.sealed_base_offsets ++ active do
      [] -> []
      base_offsets -> Enum.zip(base_offsets, tl(base_offsets) ++ [log.next_offset])
    end
  end

  defp read_segment(%__MODULE__{active_base_offset: base_offset} = log, base_offset, _end_offset, read),
    do: read.(log.active)

  defp read_segment(%__MODULE__{} = log, base_offset, end_offset, read) do
    opts = [base_offset: base_offset, record_count: end_offset - base_offset] ++ log.segment_opts

    case log.store.open_read(log.directory, segment_id_for(base_offset), opts) do
      {:ok, handle} ->
        result = read.(handle)
        _ = log.store.close(handle)
        result

      {:error, _reason} = error ->
        error
    end
  end

  defp segment_id_for(base_offset), do: SegmentFiles.id(base_offset)
end
