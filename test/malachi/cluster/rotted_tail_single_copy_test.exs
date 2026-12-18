defmodule Malachi.Cluster.RottedTailSingleCopyTest do
  @moduledoc """
  A single-copy segment whose active tail rotted, seen from the heal pass and from a reader.

  With one copy nothing else can prove where the segment ends, so today the copy refuses writes
  (`:damaged_tail`), nobody seals the segment, and the range takes no writes until an operator steps
  in. The heal pass has to seal it above every offset already handed out, so producers move to a new
  segment and no acknowledged offset is ever written again.
  """
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias Malachi.Cluster.HealCoordinator
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Cluster.Scrubber
  alias Malachi.Log.Manifest
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Storage.Layout
  alias Malachi.Test.SegmentBytes
  alias Malachi.Test.SegmentFilesHelper
  alias Malachi.Test.TmpDir

  defp records(values), do: for(value <- values, do: Record.new(value, key: value))

  defp start_server(name, directory),
    do: start_supervised!({ReplicationServer, [name: name, directory: directory]}, id: name)

  defp metadata_store(metadata) do
    {:ok, agent} = start_supervised({Agent, fn -> metadata end}, id: {:meta, System.unique_integer([:positive])})
    source = fn -> Agent.get(agent, & &1) end
    apply = fn command -> Agent.update(agent, fn meta -> elem(Metadata.apply(meta, command), 0) end) end
    {source, apply}
  end

  defp flip_byte(path, position) do
    {:ok, fd} = :file.open(path, [:read, :write, :raw, :binary])
    {:ok, <<byte>>} = :file.pread(fd, position, 1)
    :ok = :file.pwrite(fd, position, <<Bitwise.bxor(byte, 0xFF)>>)
    :ok = :file.close(fd)
  end

  # One copy holding five records of an active segment, one frame each, then a byte flipped inside the
  # payload of frame `damaged` with the server stopped, so the restart recovers it with rot there.
  defp rotted_single_copy(damaged) do
    name = :"single_#{System.unique_integer([:positive])}"
    directory = TmpDir.path("malachi_single_rot")
    on_exit(fn -> File.rm_rf!(directory) end)

    {metadata, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "events", 4})
    segment_id = {root, 0}
    {metadata, :ok} = Metadata.apply(metadata, {:register_segment, root, segment_id, [name], 0})

    start_server(name, directory)

    for {value, offset} <- Enum.with_index(~w(a b c d e)) do
      assert {:ok, ^offset} = ReplicationServer.replicate(name, segment_id, [name], offset, records([value]))
    end

    :ok = stop_supervised(name)
    [log_file] = SegmentFilesHelper.log_files(Layout.segment_directory(directory, segment_id))
    {frames, _valid_bytes} = Record.decode_all(File.read!(log_file))
    {_record, position} = Enum.at(frames, damaged)
    flip_byte(log_file, position + 12)
    start_server(name, directory)

    {name, metadata, segment_id, log_file, directory}
  end

  @tag :skip
  test "the heal pass seals the segment above every acknowledged offset, so the range takes writes again" do
    {name, metadata, segment_id, _log_file, _directory} = rotted_single_copy(2)
    {source, apply} = metadata_store(metadata)

    coordinator =
      start_supervised!(
        {HealCoordinator,
         interval: 60_000,
         replication_factor: 1,
         live_brokers: fn -> [name] end,
         metadata_source: source,
         apply_command: apply,
         probe_timeout: 500}
      )

    capture_log(fn -> HealCoordinator.heal_now(coordinator) end)

    sealed = Metadata.get_segment(source.(), segment_id)
    assert sealed.state == :sealed
    assert sealed.length >= 5
  end

  test "a copy with rot inside a frame that no seal declared serves only up to the damage" do
    # Nothing says the damaged frame is a hole to step over rather than the end, so past the damage the copy
    # answers :eof, which a broker reading a sealed segment turns into `:sealed_segment_unreadable`.
    {name, _metadata, segment_id, _log_file, _directory} = rotted_single_copy(2)

    assert {:ok, served} = ReplicationServer.read(name, segment_id, 0, 100)
    assert Enum.map(served, & &1.value) == ~w(a b)
    assert ReplicationServer.read(name, segment_id, 3, 100) == :eof
  end

  # The copy of `rotted_single_copy(2)` with its damaged frame declared lost, as a release leaves it, and the
  # segment sealed in the control plane with that stretch.
  defp released_single_copy do
    {name, metadata, segment_id, log_file, directory} = rotted_single_copy(2)
    :ok = stop_supervised(name)
    measured = SegmentBytes.declare_holes!(Path.dirname(log_file), :record)
    start_server(name, directory)

    lost = [{2, 1, :exact}]
    command = {:seal_segment, segment_id, 5, measured.logical_bytes, measured.stored_bytes, 1, lost}
    {metadata, :ok} = Metadata.apply(metadata, command)
    {name, metadata, segment_id, log_file, directory}
  end

  defp scrubber(name, metadata, directory) do
    start_supervised!(
      {Scrubber,
       metadata_source: fn -> metadata end,
       local_ref: name,
       directory: directory,
       apply_command: fn _command -> :ok end,
       on_result: fn _result -> :ok end,
       interval: 60_000}
    )
  end

  test "the scrub verifies a copy whose seal declared a hole, and rebuilds its manifest with the hole" do
    {name, metadata, segment_id, log_file, directory} = released_single_copy()
    scrubber = scrubber(name, metadata, directory)
    manifest_path = Path.rootname(log_file) <> ".manifest"
    {:ok, manifest} = Manifest.read(manifest_path)

    assert %{verified: [^segment_id], damaged: []} = Scrubber.scrub_now(scrubber)

    File.write!(manifest_path, "rotted")
    assert %{damaged: [{^segment_id, %{reason: :bad_manifest}}], repaired: [^segment_id]} = Scrubber.scrub_now(scrubber)
    assert Manifest.read(manifest_path) == {:ok, manifest}
    assert %{verified: [^segment_id], damaged: []} = Scrubber.scrub_now(scrubber)
  end

  test "the scrub still reports damage the seal did not declare" do
    {name, metadata, segment_id, log_file, directory} = released_single_copy()
    # The frame after the hole, at the position the manifest resumes at.
    {:ok, %Manifest{holes: [{2, 1, :exact, resume}]}} = Manifest.read(Path.rootname(log_file) <> ".manifest")
    flip_byte(log_file, resume + 12)

    scrubber = scrubber(name, metadata, directory)
    assert %{damaged: [{^segment_id, _verdict}], verified: []} = Scrubber.scrub_now(scrubber)
  end

  test "a cut of a copy whose seal declared a hole is refused, and the copy stays in service" do
    {name, _metadata, segment_id, _log_file, _directory} = released_single_copy()

    assert {:error, :declared_holes} = ReplicationServer.seal_at(name, segment_id, 0, 3)
    assert ReplicationServer.failed_segments(name, [segment_id]) == {:ok, MapSet.new()}
    assert {:ok, served} = ReplicationServer.read(name, segment_id, 3, 100)
    assert Enum.map(served, & &1.value) == ~w(d e)
  end

  test "a copy whose damaged frame was declared lost serves both sides of it, and nothing in it" do
    {name, _metadata, segment_id, log_file, directory} = rotted_single_copy(2)
    :ok = stop_supervised(name)
    assert [%{from: 2, count: 1, bound: :exact}] = SegmentBytes.declare_holes!(Path.dirname(log_file), :record).holes
    start_server(name, directory)

    assert {:ok, served} = ReplicationServer.read(name, segment_id, 0, 100)
    assert Enum.map(served, & &1.value) == ~w(a b)
    assert {:ok, served} = ReplicationServer.read(name, segment_id, 3, 100)
    assert Enum.map(served, & &1.value) == ~w(d e)
    assert {:ok, served} = ReplicationServer.read(name, segment_id, 2, 100)
    assert Enum.map(served, & &1.value) == ~w(d e)
    assert ReplicationServer.read(name, segment_id, 5, 100) == :eof
  end
end
