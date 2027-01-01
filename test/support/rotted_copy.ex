defmodule Malachi.Test.RottedCopy do
  @moduledoc """
  A single copy of a segment whose tail rotted, held by a `Malachi.Cluster.ReplicationServer` started under the
  calling test's supervisor: five records, one frame each in either format, and a byte flipped inside the checksum
  of one frame with the server stopped, so the restart recovers it with rot there. And the same copy released, as the heal
  pass leaves one: the damaged frame declared lost in its manifest and in its segment's seal.

  Call these from the test process: the servers are started with `ExUnit.Callbacks.start_supervised!/2`.
  """

  import ExUnit.Assertions
  import ExUnit.Callbacks

  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Storage.Layout
  alias Malachi.Test.SegmentBytes
  alias Malachi.Test.SegmentFilesHelper
  alias Malachi.Test.TmpDir

  @values ~w(a b c d e)

  # A byte inside the checksum of a frame of either format, far from every length.
  @inside_crc 20

  @typedoc "The server's name, the control plane, the segment, its log file and the server's directory."
  @type copy :: {atom(), Metadata.t(), term(), Path.t(), Path.t()}

  @doc "Records with these values, each its own key."
  @spec records([String.t()]) :: [Record.t()]
  def records(values), do: for(value <- values, do: Record.new(value, key: value))

  @doc "Starts a replication server named `name` over `directory`, under the test's supervisor."
  @spec start_server(atom(), Path.t(), keyword()) :: pid()
  def start_server(name, directory, opts \\ []),
    do:
      start_supervised!(
        Supervisor.child_spec({ReplicationServer, [name: name, directory: directory] ++ opts}, id: name)
      )

  @doc "Flips every bit of the byte at `position` of the file at `path`."
  @spec flip_byte(Path.t(), non_neg_integer()) :: :ok
  def flip_byte(path, position) do
    {:ok, fd} = :file.open(path, [:read, :write, :raw, :binary])
    {:ok, <<byte>>} = :file.pread(fd, position, 1)
    :ok = :file.pwrite(fd, position, <<Bitwise.bxor(byte, 0xFF)>>)
    :file.close(fd)
  end

  @doc """
  The rotted copy, with frame `damaged` (0 to 4) rotted, on an active segment of `format` registered on this server
  alone. `server_opts` go to every start of the server.
  """
  @spec single(non_neg_integer(), keyword(), :record | :batch) :: copy()
  def single(damaged, server_opts \\ [], format \\ :record) do
    name = :"single_#{System.unique_integer([:positive])}"
    directory = TmpDir.path("malachi_single_rot")
    on_exit(fn -> File.rm_rf!(directory) end)

    {metadata, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "events", 4})
    segment_id = {root, 0}
    {metadata, :ok} = Metadata.apply(metadata, register(root, segment_id, name, format))

    start_server(name, directory, server_opts)

    for {value, offset} <- Enum.with_index(@values) do
      assert {:ok, ^offset} = ReplicationServer.replicate(name, segment_id, [name], offset, records([value]), format)
    end

    :ok = stop_supervised(name)
    [log_file] = SegmentFilesHelper.log_files(Layout.segment_directory(directory, segment_id))
    position = log_file |> File.read!() |> SegmentBytes.frame_starts(format) |> Enum.at(damaged)
    :ok = flip_byte(log_file, position + @inside_crc)
    start_server(name, directory, server_opts)

    {name, metadata, segment_id, log_file, directory}
  end

  # A record segment is registered the way it was before segments had a format.
  defp register(root, segment_id, name, :record), do: {:register_segment, root, segment_id, [name], 0}
  defp register(root, segment_id, name, format), do: {:register_segment, root, segment_id, [name], 0, format}

  @doc """
  The copy of `single(damaged, [], format)` released: its damaged frame declared lost in its manifest, as a release
  leaves it, and its segment sealed with what the copy measured lost. Answers the copy and that measured loss.
  """
  @spec released(non_neg_integer(), :record | :batch) :: {copy(), Malachi.Log.Holes.t()}
  def released(damaged \\ 2, format \\ :record) do
    {name, metadata, segment_id, log_file, directory} = single(damaged, [], format)
    :ok = stop_supervised(name)
    measured = SegmentBytes.declare_holes!(Path.dirname(log_file), format)
    start_server(name, directory)

    lost = for %{from: from, count: count, bound: bound} <- measured.holes, do: {from, count, bound}
    command = {:seal_segment, segment_id, measured.end_offset, measured.logical_bytes, measured.stored_bytes, 1, lost}
    {metadata, :ok} = Metadata.apply(metadata, command)
    {{name, metadata, segment_id, log_file, directory}, lost}
  end
end
