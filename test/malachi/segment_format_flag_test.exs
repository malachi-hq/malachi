defmodule Malachi.SegmentFormatFlagTest do
  # The batch_format cluster flag from the broker down to the file: what a segment is written in is what the control
  # plane recorded when it was opened, through any order of switching the flag on, pausing it, producing and
  # restarting.
  #
  # async: false: the flag cache is the node's own (`Malachi.Test.ClusterFlagsPause` takes it over), and ra has one
  # data directory.
  use ExUnit.Case, async: false
  use ExUnitProperties

  import Malachi.Test.PollingHelper

  alias Malachi.BrokerServer
  alias Malachi.Cluster.ClusterFlagsCache
  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Log.Frames
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Storage.Layout
  alias Malachi.Test.ClusterFlagsPause
  alias Malachi.Test.SegmentFilesHelper
  alias Malachi.Test.TmpDir

  setup do
    :ok = ClusterFlagsPause.pause()
    ClusterFlagsCache.put([])

    cluster = :"segment_format_#{System.unique_integer([:positive])}"
    directory = TmpDir.path("malachi_segment_format")

    on_exit(fn ->
      MetadataServer.delete(cluster)
      File.rm_rf!(directory)
    end)

    replication = start_supervised!({ReplicationServer, directory: directory})
    # One record fills a segment, so every produce asks for the next one.
    size = Record.encoded_size(Record.new("value", key: "key"))
    %{directory: directory, opts: [brokers: [replication], segment_max_bytes: size, metadata_cluster: cluster]}
  end

  defp start(opts) do
    {:ok, server} = BrokerServer.start_link("unused", opts)
    server
  end

  defp produce(server, topic), do: {:ok, _} = BrokerServer.produce(server, topic, [Record.new("value", key: "key")])

  # Every segment here is full after one record, so all of them end up sealed. A stop between the fence of one and
  # its seal in the control plane leaves the range to the heal coordinator, which these tests do not run.
  defp settle!(server, root), do: wait_until!(fn -> Enum.all?(segments(server, root), &(&1.state == :sealed)) end)

  defp flag(:off), do: ClusterFlagsCache.put([])
  defp flag(:on), do: ClusterFlagsCache.put([:batch_format])
  defp flag(:paused), do: ClusterFlagsCache.put([:batch_format], [:batch_format])

  defp segments(server, root),
    do: server |> BrokerServer.metadata() |> Metadata.segments_of_range(root) |> Enum.sort_by(& &1.id)

  defp formats(server, root), do: server |> segments(root) |> Enum.map(&Metadata.segment_format/1)

  # The format of every frame of the segment, from its bytes.
  defp formats_on_disk(directory, segment) do
    directory
    |> Layout.segment_directory(segment.id)
    |> SegmentFilesHelper.log_files()
    |> Enum.flat_map(&frame_formats(File.read!(&1)))
  end

  defp frame_formats(bytes) do
    with format when format != nil <- Frames.detect(bytes),
         {:ok, _summary, _size, rest} <- Frames.summarize_one(format, bytes) do
      [format | frame_formats(rest)]
    else
      _end_of_the_written_frames -> []
    end
  end

  defp assert_disk_agrees(server, root, directory) do
    for segment <- segments(server, root), format <- formats_on_disk(directory, segment) do
      assert format == Metadata.segment_format(segment)
    end
  end

  test "each segment takes the format the flag asks for when it opens, and keeps it", %{opts: opts, directory: dir} do
    # Large enough that only an order to roll closes a segment.
    server = start(Keyword.put(opts, :segment_max_bytes, 1_000_000))
    {:ok, root} = BrokerServer.create_topic(server, "events", 4)
    produce(server, "events")
    assert formats(server, root) == [:record]

    flag(:on)
    produce(server, "events")
    assert formats(server, root) == [:record]
    [segment] = segments(server, root)
    assert formats_on_disk(dir, segment) == [:record, :record]
    :ok = BrokerServer.stop(server)
  end

  test "switching it on, pausing and resuming show in the next segments, and every record reads back",
       %{opts: opts, directory: dir} do
    server = start(opts)
    {:ok, root} = BrokerServer.create_topic(server, "events", 4)

    for state <- [:off, :on, :paused, :on] do
      flag(state)
      settle!(server, root)
      produce(server, "events")
    end

    assert formats(server, root) == [:record, :batch, :record, :batch]
    on_disk = for segment <- segments(server, root), do: formats_on_disk(dir, segment)
    assert on_disk == [[:record], [:batch], [:record], [:batch]]

    assert values(server, root) == List.duplicate("value", 4)
    :ok = BrokerServer.stop(server)
  end

  test "a restarted broker writes the open segment as it was registered, whatever its own view of the flag says",
       %{opts: opts, directory: dir} do
    # Large enough that nothing rolls: the segment open at the restart is the one the next produce writes to.
    opts = Keyword.put(opts, :segment_max_bytes, 1_000_000)

    for {opened, view, format} <- [{:on, :paused, :batch}, {:on, :off, :batch}, {:off, :on, :record}] do
      topic = "events_#{opened}_#{view}"
      flag(opened)
      server = start(opts)
      {:ok, root} = BrokerServer.create_topic(server, topic, 4)
      produce(server, topic)
      :ok = BrokerServer.stop(server)

      flag(view)
      server = start(opts)
      produce(server, topic)

      assert [%{state: :active} = segment] = segments(server, root)
      assert Metadata.segment_format(segment) == format
      assert formats_on_disk(dir, segment) == [format, format]
      assert values(server, root) == ["value", "value"]
      :ok = BrokerServer.stop(server)
    end
  end

  property "no order of flips, pauses, produces and restarts writes a frame of another format than was registered",
           %{opts: opts, directory: dir} do
    step = member_of([:off, :on, :paused, :produce, :produce, :produce, :restart])

    check all(steps <- list_of(step, min_length: 5, max_length: 30), max_runs: 25) do
      topic = "events_#{System.unique_integer([:positive])}"
      server = start(opts)
      {:ok, root} = BrokerServer.create_topic(server, topic, 4)
      flag(:off)

      server =
        Enum.reduce(steps, server, fn
          :produce, server ->
            produce(server, topic)
            server

          :restart, server ->
            settle!(server, root)
            :ok = BrokerServer.stop(server)
            start(opts)

          state, server ->
            flag(state)
            server
        end)

      assert_disk_agrees(server, root, dir)
      produced = Enum.count(steps, &(&1 == :produce))
      assert values(server, root) == List.duplicate("value", produced)
      :ok = BrokerServer.stop(server)
    end
  end

  defp values(server, root, offset \\ 0) do
    case BrokerServer.read(server, root, offset, 1000) do
      {:ok, records} -> Enum.map(records, & &1.value) ++ values(server, root, offset + length(records))
      :eof -> []
    end
  end
end
