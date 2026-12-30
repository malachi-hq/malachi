defmodule Malachi.Log.SealedReader do
  @moduledoc """
  Reads the frames of one sealed segment straight from this node's copy, read only, in the calling process: a consumer
  going through history does not wait behind the writes the copy's `Malachi.Cluster.ReplicationServer` serves.

  ## Which copies it opens

  Only a copy that says it is whole and agrees with the control plane (`open/2`): the segment is sealed with nothing
  declared lost, its directory carries the `SEALED` marker, and every file with data in it has an index and a manifest
  its size still matches (`Malachi.Log.Manifest.trusted/2`), the files following one another from the segment's start
  and their records and logical bytes adding up to the `length` and `byte_size` the seal recorded. Anything else is
  `{:error, {:unqualified, what}}`: the copy may be fine, but the server is the one that can tell.

  ## What it checks on every read

  The manifest says how long the data file was; the descriptor that was opened must be that long, and nothing past it
  is read. The index is only a hint, searched on disk without being loaded, and the frame it leads to must start at
  exactly the offset the entry names, since a batch frame's base offset is outside its checksum. Every frame after it
  must follow the one before. Checksums are the caller's to verify, as it opens each frame (`Malachi.Broker.StoredRead`):
  this module does not look inside them. A read that does not hold up is an error, never an end of
  the data and never a second search: the caller asks the server.

  A reader keeps one file open at a time, two descriptors with its index. They belong to the process that opened them,
  and close with it.
  """

  alias Malachi.Log
  alias Malachi.Log.Manifest
  alias Malachi.Log.SegmentFiles
  alias Malachi.Metadata
  alias Malachi.Storage.ElixirStore
  alias Malachi.Storage.Layout
  alias Malachi.Storage.SegmentStore

  @entry_bytes 16
  # The search ends by reading this many entries at once, one 4 KiB block, in place of the last probes.
  @block_entries 256

  @enforce_keys [:directory, :files]
  defstruct [:directory, :files, open: nil]

  @typep file :: %{base_offset: non_neg_integer(), end_offset: pos_integer(), manifest: Manifest.t()}

  @type t :: %__MODULE__{
          directory: Path.t(),
          files: [file()],
          open: nil | %{file: file(), store: ElixirStore.t(), index: :file.fd(), entries: non_neg_integer()}
        }

  @doc """
  A reader of `segment` from the copy under the data directory `base`, with no file open yet. `{:error, reason}` is
  `{:unqualified, what}` for a copy it does not read (see the moduledoc), or the error of a device that failed.
  """
  @spec open(Path.t(), Metadata.segment_meta()) :: {:ok, t()} | {:error, term()}
  def open(base, segment) do
    directory = Layout.segment_directory(base, segment.id)

    with :ok <- sealed_whole(segment),
         :ok <- marked(directory),
         {:ok, offsets} <- SegmentFiles.list(directory),
         {:ok, files} <- described(directory, offsets, segment.start_offset, []),
         :ok <- agrees(files, segment) do
      {:ok, %__MODULE__{directory: directory, files: files}}
    end
  end

  defp sealed_whole(%{state: :sealed, length: length, byte_size: bytes} = segment)
       when is_integer(length) and length > 0 and is_integer(bytes),
       do: if(Metadata.lost(segment) == [], do: :ok, else: {:error, {:unqualified, :lost}})

  defp sealed_whole(_segment), do: {:error, {:unqualified, :not_sealed}}

  defp marked(directory),
    do: if(File.exists?(Log.seal_marker_path(directory)), do: :ok, else: {:error, {:unqualified, :not_marked}})

  # The files with data in them, each starting where the one before it ended. A roll or a cut can leave an empty one,
  # which holds nothing to vouch for.
  defp described(_directory, [], _next_offset, files), do: {:ok, Enum.reverse(files)}

  defp described(directory, [base_offset | rest], next_offset, files) do
    path = &SegmentFiles.path(directory, SegmentFiles.id(base_offset), &1)

    case File.stat(path.(:log)) do
      {:ok, %{size: 0}} ->
        described(directory, rest, next_offset, files)

      {:ok, _stat} when base_offset == next_offset ->
        with {:ok, manifest} <- whole(Manifest.trusted(path.(:manifest), path.(:log))) do
          file = %{base_offset: base_offset, end_offset: base_offset + manifest.record_count, manifest: manifest}
          described(directory, rest, file.end_offset, [file | files])
        end

      {:ok, _stat} ->
        {:error, {:unqualified, :gap}}

      {:error, _reason} = error ->
        error
    end
  end

  defp whole({:ok, %Manifest{holes: [], record_count: count}} = trusted) when count > 0, do: trusted
  defp whole({:error, _no_descriptor} = error), do: error
  defp whole(_untrusted_or_with_holes), do: {:error, {:unqualified, :manifest}}

  defp agrees(files, segment) do
    records = files |> Enum.map(& &1.manifest.record_count) |> Enum.sum()
    bytes = files |> Enum.map(& &1.manifest.logical_bytes) |> Enum.sum()

    if records == segment.length and bytes == segment.byte_size,
      do: :ok,
      else: {:error, {:unqualified, :disagrees}}
  end

  @doc """
  Reads from the frame holding `offset`, as `c:Malachi.Storage.SegmentStore.read_batches/4` answers, opening the file
  that holds it. Never `:eof`: an offset the segment does not hold is an error. The reader comes back with whatever it
  has open, on an error too, for `close/1`.
  """
  @spec read(t(), non_neg_integer(), pos_integer(), SegmentStore.read_limits()) ::
          {{:ok, Malachi.Log.FrameRun.run()} | {:large_frame, pos_integer()} | {:error, term()}, t()}
  def read(%__MODULE__{} = reader, offset, max_records, limits) do
    with {:ok, file} <- holding(reader.files, offset),
         {:ok, reader} <- opened(reader, file) do
      answer =
        with {:ok, entry} <- index_floor(reader.open, offset),
             do: ElixirStore.read_batches_from(reader.open.store, entry, offset, max_records, limits)

      {answer, reader}
    else
      {:error, _reason} = error -> {error, close(reader)}
    end
  end

  defp holding(files, offset) do
    case Enum.find(files, &(offset >= &1.base_offset and offset < &1.end_offset)) do
      nil -> {:error, :out_of_range}
      file -> {:ok, file}
    end
  end

  defp opened(%{open: %{file: file}} = reader, file), do: {:ok, reader}

  defp opened(reader, file) do
    reader = close(reader)
    path = &SegmentFiles.path(reader.directory, SegmentFiles.id(file.base_offset), &1)

    with {:ok, data} <- :file.open(path.(:log), [:read, :raw, :binary]),
         {:ok, index} <- or_close(:file.open(path.(:index), [:read, :raw, :binary]), [data]),
         {:ok, index_bytes} <- or_close(measured(data, index, file.manifest.stored_bytes), [data, index]) do
      store = ElixirStore.sealed_handle(reader.directory, SegmentFiles.id(file.base_offset), data, file)
      {:ok, %{reader | open: %{file: file, store: store, index: index, entries: div(index_bytes, @entry_bytes)}}}
    end
  end

  # The size of the descriptor, not of the path: the file opened is the one that must match its manifest.
  defp measured(data, index, stored_bytes) do
    case :file.position(data, :eof) do
      {:ok, ^stored_bytes} -> :file.position(index, :eof)
      {:ok, _other_size} -> {:error, {:unqualified, :size}}
      {:error, _reason} = error -> error
    end
  end

  defp or_close({:ok, _value} = ok, _descriptors), do: ok

  defp or_close({:error, _reason} = error, descriptors) do
    Enum.each(descriptors, &:file.close/1)
    error
  end

  # The last entry at or below `offset`, or the start of the file when there is none.
  defp index_floor(%{file: file, index: index, entries: entries}, offset),
    do: search(index, offset, 0, entries, {file.base_offset, 0})

  defp search(_index, _offset, low, high, best) when low >= high, do: {:ok, best}

  defp search(index, offset, low, high, best) when high - low <= @block_entries do
    with {:ok, block} <- entries_at(index, low, high - low) do
      entries = for <<entry::64, position::64 <- block>>, entry <= offset, do: {entry, position}
      {:ok, List.last(entries, best)}
    end
  end

  defp search(index, offset, low, high, best) do
    middle = div(low + high, 2)

    case entries_at(index, middle, 1) do
      {:ok, <<entry::64, position::64>>} when entry <= offset ->
        search(index, offset, middle + 1, high, {entry, position})

      {:ok, _above} ->
        search(index, offset, low, middle, best)

      {:error, _reason} = error ->
        error
    end
  end

  defp entries_at(index, first, count) do
    case :file.pread(index, first * @entry_bytes, count * @entry_bytes) do
      :eof -> {:error, :index_cut_short}
      answer -> answer
    end
  end

  @doc "Closes the file the reader has open, if any. It can read again, opening it anew."
  @spec close(t()) :: t()
  def close(%__MODULE__{open: nil} = reader), do: reader

  def close(%__MODULE__{open: open} = reader) do
    _ = :file.close(open.store.file_descriptor)
    _ = :file.close(open.index)
    %{reader | open: nil}
  end
end
