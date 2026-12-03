defmodule Malachi.Cluster.ReplicationServerEmptySegmentTest do
  # A copy whose node died between creating a segment file and flushing a record into it comes back with an
  # empty active file. The fence then seals that copy, and the healing pass repairs it with `follow/4`, which
  # writes into a sealed log on purpose. The repair must land in the file that is already there instead of
  # creating it a second time.
  use ExUnit.Case, async: true

  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Log.Record
  alias Malachi.Log.SegmentFiles
  alias Malachi.Storage.Layout
  alias Malachi.Test.TmpDir

  @segment {{"events", 0}, 0}

  defp start_server(directory) do
    name = :"repl_empty_#{System.unique_integer([:positive])}"
    start_supervised!({ReplicationServer, [name: name, directory: directory]}, id: name)
    name
  end

  defp records(values), do: for(value <- values, do: Record.new(value, key: value))

  setup do
    directory = TmpDir.path("malachi_repl_empty")
    on_exit(fn -> File.rm_rf!(directory) end)
    %{directory: directory}
  end

  test "a fenced copy holding only an empty segment file takes the repair", %{directory: directory} do
    segment_directory = Layout.segment_directory(directory, @segment)
    File.mkdir_p!(segment_directory)
    File.touch!(SegmentFiles.path(segment_directory, SegmentFiles.id(0), :log))

    name = start_server(directory)

    assert {:ok, 0, _sizes} = ReplicationServer.seal(name, @segment, 0)
    assert {:ok, 1} = ReplicationServer.follow(name, @segment, 0, records(["a", "b"]))

    assert {:ok, failed} = ReplicationServer.failed_segments(name, [@segment])
    assert MapSet.size(failed) == 0
    assert {:ok, read} = ReplicationServer.read(name, @segment, 0, 10)
    assert Enum.map(read, & &1.value) == ["a", "b"]
  end
end
