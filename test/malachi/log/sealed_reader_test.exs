defmodule Malachi.Log.SealedReaderTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.Broker.StoredRead
  alias Malachi.Log
  alias Malachi.Log.Manifest
  alias Malachi.Log.Record
  alias Malachi.Log.SealedReader
  alias Malachi.Log.SegmentFiles
  alias Malachi.Storage.Layout
  alias Malachi.Test.TmpDir

  @moduletag :tmp_dir
  @id {{"events", 0}, 3}
  @start 100
  @limits %{max_bytes: 262_144, max_frame: 1_048_576}

  defp recs(values), do: Enum.map(values, &Record.new(&1, key: "k", timestamp: 1))

  # A sealed copy under `base`, one append per list of values, and what the control plane says of it.
  defp sealed(base, appends, opts \\ []) do
    directory = Layout.segment_directory(base, @id)
    {:ok, log} = Log.open(directory, [base_offset: @start, format: :batch, index_interval: 1] ++ opts)

    log =
      Enum.reduce(appends, log, fn values, log ->
        {:ok, log, _first, _last} = Log.append(log, recs(values))
        {:ok, log} = Log.sync(log)
        log
      end)

    {:ok, log} = Log.seal(log)

    segment = %{
      id: @id,
      state: :sealed,
      start_offset: @start,
      length: log.next_offset - @start,
      byte_size: Log.logical_bytes(log)
    }

    :ok = Log.close(log)
    {directory, segment}
  end

  defp file(directory, base, kind), do: SegmentFiles.path(directory, SegmentFiles.id(base), kind)

  defp values({{:ok, run}, _reader}, offset, max \\ 1_000) do
    {:ok, records} = StoredRead.records(run.format, run.bytes, offset, max, 1_048_576)
    Enum.map(records, & &1.value)
  end

  defp overwrite(path, position, bytes) do
    {:ok, fd} = :file.open(path, [:read, :write, :raw, :binary])
    :ok = :file.pwrite(fd, position, bytes)
    :ok = :file.close(fd)
  end

  test "reads from the batch holding the offset, from file to file, and ends at none", %{tmp_dir: base} do
    # Each append rolls a file of its own.
    {directory, segment} = sealed(base, [~w(a b), ~w(c), ~w(d e)], max_bytes: 1)
    assert {:ok, offsets} = SegmentFiles.list(directory)
    assert length(offsets) >= 3
    {:ok, reader} = SealedReader.open(base, segment)

    assert {{:ok, %{first: 100, last: 101}}, reader} = read = SealedReader.read(reader, 101, 10, @limits)
    assert values(read, 101) == ["b"]
    assert {{:ok, %{first: 102, last: 102}}, reader} = SealedReader.read(reader, 102, 10, @limits)
    assert {{:ok, %{first: 103, last: 104}}, reader} = SealedReader.read(reader, 104, 10, @limits)
    assert {{:error, :out_of_range}, %{open: nil} = reader} = SealedReader.read(reader, 105, 10, @limits)
    assert {{:error, :out_of_range}, _reader} = SealedReader.read(reader, 99, 10, @limits)
  end

  test "a batch above the limit is answered with its size", %{tmp_dir: base} do
    {_directory, segment} = sealed(base, [["a"], [String.duplicate("x", 300_000)]])
    {:ok, reader} = SealedReader.open(base, segment)
    limits = %{max_bytes: 1_000, max_frame: 100_000}
    assert {{:large_frame, size}, reader} = SealedReader.read(reader, 101, 1, limits)
    assert {{:ok, %{first: 101}}, reader} = SealedReader.read(reader, 101, 1, %{limits | max_frame: size})
    assert %{open: nil} = SealedReader.close(SealedReader.close(reader))
  end

  describe "a copy that does not qualify" do
    test "by what the control plane says of the segment", %{tmp_dir: base} do
      {_directory, segment} = sealed(base, [~w(a b)])
      refused = &SealedReader.open(base, Map.merge(segment, &1))

      assert refused.(%{state: :active, length: nil}) == {:error, {:unqualified, :not_sealed}}
      assert refused.(%{length: 0}) == {:error, {:unqualified, :not_sealed}}
      assert refused.(%{byte_size: nil}) == {:error, {:unqualified, :not_sealed}}
      assert refused.(%{lost: [{100, 1, :exact}]}) == {:error, {:unqualified, :lost}}
      assert refused.(%{length: 1}) == {:error, {:unqualified, :disagrees}}
      assert refused.(%{length: 3}) == {:error, {:unqualified, :disagrees}}
      assert refused.(%{byte_size: segment.byte_size + 1}) == {:error, {:unqualified, :disagrees}}
      assert refused.(%{start_offset: 99}) == {:error, {:unqualified, :gap}}
      assert refused.(%{id: {{"events", 0}, 4}}) == {:error, {:unqualified, :not_marked}}
      assert {:ok, _reader} = refused.(%{})
    end

    test "by its files", %{tmp_dir: base} do
      {directory, segment} = sealed(base, [~w(a b)])
      manifest = file(directory, @start, :manifest)
      written = File.read!(manifest)

      File.rm!(manifest)
      assert SealedReader.open(base, segment) == {:error, {:unqualified, :manifest}}

      {:ok, described} = Manifest.decode(written)
      holed = %{described | holes: [{100, 1, :exact, 10}], segment: Path.basename(directory), base_offset: @start}
      :ok = Manifest.write(manifest, holed)
      assert SealedReader.open(base, segment) == {:error, {:unqualified, :manifest}}

      File.write!(manifest, written)
      assert {:ok, _reader} = SealedReader.open(base, segment)

      # The zeros a follower preallocated and never cut.
      File.write!(file(directory, @start, :log), :binary.copy(<<0>>, 4096), [:append])
      assert SealedReader.open(base, segment) == {:error, {:unqualified, :manifest}}

      File.rm!(Log.seal_marker_path(directory))
      assert SealedReader.open(base, segment) == {:error, {:unqualified, :not_marked}}
    end

    test "but an empty file beside the data is passed over", %{tmp_dir: base} do
      {directory, segment} = sealed(base, [~w(a b)])
      File.write!(file(directory, @start + 2, :log), "")
      assert {:ok, reader} = SealedReader.open(base, segment)
      assert values(SealedReader.read(reader, 100, 10, @limits), 100) == ["a", "b"]
    end
  end

  describe "a file that changes after the copy qualified" do
    test "gone, without its index, or of another size", %{tmp_dir: base} do
      {directory, segment} = sealed(base, [~w(a b)])
      {:ok, reader} = SealedReader.open(base, segment)
      log = file(directory, @start, :log)

      File.write!(log, "more", [:append])
      assert {{:error, {:unqualified, :size}}, %{open: nil}} = SealedReader.read(reader, 100, 1, @limits)
      File.rm!(file(directory, @start, :index))
      assert {{:error, :enoent}, %{open: nil}} = SealedReader.read(reader, 100, 1, @limits)
      File.rm!(log)
      assert {{:error, :enoent}, %{open: nil}} = SealedReader.read(reader, 100, 1, @limits)
    end

    test "deleted while open, it is still read to its end", %{tmp_dir: base} do
      {directory, segment} = sealed(base, [~w(a b), ~w(c)])
      {:ok, reader} = SealedReader.open(base, segment)
      {{:ok, _run}, reader} = SealedReader.read(reader, 100, 1, @limits)
      File.rm_rf!(directory)
      assert values(SealedReader.read(reader, 102, 1, @limits), 102) == ["c"]
    end
  end

  describe "bytes that do not hold up" do
    setup %{tmp_dir: base} do
      {directory, segment} = sealed(base, [~w(a b), ~w(c d), ~w(e)])
      {:ok, reader} = SealedReader.open(base, segment)
      index = File.read!(file(directory, @start, :index))
      %{directory: directory, reader: reader, positions: for(<<o::64, p::64 <- index>>, into: %{}, do: {o, p})}
    end

    test "a checksum", ctx do
      overwrite(file(ctx.directory, @start, :log), ctx.positions[102] + 40, <<0xFFFF::16>>)
      # is left to who reads the run, and takes nothing from that frame on
      assert {{:ok, %{first: 102, bytes: bytes}}, _reader} = SealedReader.read(ctx.reader, 103, 9, @limits)
      assert StoredRead.records(:batch, bytes, 103, 9, 1_048_576) == {:error, :bad_crc}
      assert {{:ok, %{first: 100, bytes: bytes}}, _reader} = SealedReader.read(ctx.reader, 100, 9, @limits)
      assert {:ok, [%{value: "a"}, %{value: "b"}]} = StoredRead.records(:batch, bytes, 100, 9, 1_048_576)
    end

    test "a base offset one off, which no checksum covers", ctx do
      overwrite(file(ctx.directory, @start, :log), ctx.positions[102] + 2, <<103::64>>)
      assert {{:error, {:offset_gap, 102, 103}}, _reader} = SealedReader.read(ctx.reader, 103, 9, @limits)
    end

    test "an index entry that names another frame's place, the middle of one, or the end of the file", ctx do
      for wrong <- [ctx.positions[104], ctx.positions[102] + 5, 1_000_000] do
        File.write!(file(ctx.directory, @start, :index), <<102::64, wrong::64>>)
        assert {{:error, {reason, _at, _what}}, reader} = SealedReader.read(ctx.reader, 103, 9, @limits)
        assert reason in [:damaged, :offset_gap]
        SealedReader.close(reader)
      end
    end

    test "an index cut short while it was open", ctx do
      {{:ok, _run}, reader} = SealedReader.read(ctx.reader, 100, 1, @limits)
      File.write!(file(ctx.directory, @start, :index), "")
      assert {{:error, :index_cut_short}, _reader} = SealedReader.read(reader, 100, 1, @limits)
    end
  end

  test "an index with no entry is no help and no harm: the read walks from the start", %{tmp_dir: base} do
    {directory, segment} = sealed(base, [~w(a b), ~w(c)])
    {:ok, reader} = SealedReader.open(base, segment)
    File.write!(file(directory, @start, :index), "")
    assert {{:ok, %{first: 102, last: 102}}, reader} = SealedReader.read(reader, 102, 10, @limits)
    SealedReader.close(reader)
  end

  test "an index too large for one block is searched on disk", %{tmp_dir: base} do
    {directory, segment} = sealed(base, for(i <- 0..1_299, do: ["v#{i}"]), format: :record)
    assert File.stat!(file(directory, @start, :index)).size > 4 * 4096
    {:ok, reader} = SealedReader.open(base, segment)

    Enum.reduce([0, 1, 255, 256, 257, 512, 640, 1_000, 1_299], reader, fn i, reader ->
      assert {{:ok, %{first: first}}, reader} = read = SealedReader.read(reader, @start + i, 1, @limits)
      assert first == @start + i and values(read, first) == ["v#{i}"]
      reader
    end)
  end

  property "going through a segment hands out every record once, in order", %{tmp_dir: _base} do
    check all(
            sizes <- list_of(integer(1..7), min_length: 1, max_length: 12),
            format <- member_of([:record, :batch]),
            file_max_bytes <- member_of([1, 300, 1_000_000]),
            index_interval <- member_of([1, 200, 4096]),
            max <- integer(1..9),
            max_bytes <- member_of([1, 300, 262_144]),
            max_runs: 40
          ) do
      base = TmpDir.path("malachi_sealed_reader")
      total = Enum.sum(sizes)
      {appends, []} = Enum.map_reduce(sizes, Enum.map(1..total, &"v#{&1}"), &Enum.split(&2, &1))
      opts = [format: format, max_bytes: file_max_bytes, index_interval: index_interval]
      {_directory, segment} = sealed(base, appends, opts)
      {:ok, reader} = SealedReader.open(base, segment)

      {seen, reader} = drain(reader, @start, @start + total, max, %{@limits | max_bytes: max_bytes}, [])
      SealedReader.close(reader)
      File.rm_rf!(base)
      assert seen == List.flatten(appends)
    end
  end

  defp drain(reader, stop, stop, _max, _limits, seen), do: {seen, reader}

  defp drain(reader, offset, stop, max, limits, seen) do
    {{:ok, _run}, reader} = read = SealedReader.read(reader, offset, max, limits)
    values = values(read, offset, max)
    drain(reader, offset + length(values), stop, max, limits, seen ++ values)
  end
end
