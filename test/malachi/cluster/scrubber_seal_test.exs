defmodule Malachi.Cluster.ScrubberSealTest do
  @moduledoc """
  How the scrubber leaves the copies nobody sealed as a seal would have, so consumers can read them from the files.

  async: false because call tracing is set per function, globally for the VM (`Malachi.Test.CallTrace`).
  """
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Malachi.BrokerServer
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Cluster.Scrubber
  alias Malachi.Log
  alias Malachi.Log.Record
  alias Malachi.Log.SealedReader
  alias Malachi.Log.SegmentFiles
  alias Malachi.Metadata
  alias Malachi.Storage.Layout
  alias Malachi.Test.CallTrace
  alias Malachi.Test.SegmentFilesHelper

  @moduletag :tmp_dir

  setup %{tmp_dir: directory} do
    %{ref: start_replica(directory)}
  end

  defp start_replica(directory) do
    name = :"scrub_seal_#{System.unique_integer([:positive])}"
    start_supervised!({ReplicationServer, name: name, directory: directory}, id: :replica)
    {name, node()}
  end

  defp id(n), do: {{"events", 0}, n}

  defp records(values), do: for(value <- values, do: Record.new(value, key: "k", timestamp: 1))

  # A follower's copy of segment `n`: written, open, and never told of any seal.
  defp follow(ref, n, values, from \\ 0),
    do: {:ok, _last} = ReplicationServer.follow(ref, id(n), from, records(values))

  # Segment `n` as the control plane sealed it, three records unless `changes` says otherwise.
  defp segment(ref, n, changes \\ %{}) do
    Map.merge(
      %{
        id: id(n),
        range_id: {"events", 0},
        state: :sealed,
        start_offset: 0,
        length: 3,
        byte_size: ReplicationServer.stored_bytes(ref, id(n)),
        replica_set: [ref]
      },
      changes
    )
  end

  defp metadata(segments), do: %{Metadata.new() | segments: Map.new(segments, &{&1.id, &1})}

  defp start_scrubber(directory, ref, segments, opts \\ []) do
    test = self()

    source = fn ->
      send(test, :metadata_read)
      metadata(segments)
    end

    defaults = [
      metadata_source: source,
      local_ref: ref,
      directory: directory,
      apply_command: fn _command -> :ok end,
      on_result: fn _result -> :ok end
    ]

    start_supervised!({Scrubber, Keyword.merge(defaults, opts)}, id: :scrubber)
  end

  # Whether a consumer's connection can read the copy from its files.
  defp readable?(directory, segment) do
    with {:ok, reader} <- SealedReader.open(directory, segment),
         {{:ok, _run}, reader} <- SealedReader.read(reader, 0, 10, %{max_bytes: 262_144, max_frame: 1_048_576}) do
      _closed = SealedReader.close(reader)
      true
    else
      _unreadable -> false
    end
  end

  defp directory_of(directory, n), do: Layout.segment_directory(directory, id(n))

  defp wait_until(fun, tries \\ 200) do
    cond do
      fun.() -> :ok
      tries == 0 -> flunk("the condition never held")
      true -> Process.sleep(10) && wait_until(fun, tries - 1)
    end
  end

  describe "the light pass over the open copies" do
    test "seals a follower's copy without scanning it, and has nothing to do after", %{tmp_dir: directory, ref: ref} do
      follow(ref, 0, ~w(a b c))
      segment = segment(ref, 0)
      scrubber = start_scrubber(directory, ref, [segment])
      refute readable?(directory, segment)
      assert ReplicationServer.unsealed_segments(ref) == {:ok, [id(0)]}

      scans =
        CallTrace.calls([{Log, :verify, 2}, {Log, :recover, 2}], [pids: [scrubber, GenServer.whereis(ref)]], fn ->
          assert Scrubber.seal_open_now(scrubber) == [id(0)]
        end)

      assert scans == []
      assert readable?(directory, segment)
      assert Log.seal_state(directory_of(directory, 0)) == {:ok, :complete}
      assert ReplicationServer.unsealed_segments(ref) == {:ok, []}

      # With no copy open the metadata, which the broker's own process answers, is not asked for.
      assert_received :metadata_read
      assert Scrubber.seal_open_now(scrubber) == []
      refute_received :metadata_read
    end

    test "leaves alone what the control plane does not say ends here", %{tmp_dir: directory, ref: ref} do
      for n <- 0..5, do: follow(ref, n, ~w(a b c))

      segments = [
        segment(ref, 0, %{state: :active, length: nil, byte_size: nil}),
        segment(ref, 1, %{length: 2}),
        segment(ref, 2, %{length: 4}),
        segment(ref, 3, %{lost: [{1, 1, :exact}]}),
        segment(ref, 4, %{replica_set: [{:another, node()}]})
        # and 5, which the control plane does not know.
      ]

      scrubber = start_scrubber(directory, ref, segments)
      assert Scrubber.seal_open_now(scrubber) == []
      assert ReplicationServer.unsealed_segments(ref) == {:ok, Enum.map(0..5, &id/1)}
      for n <- 0..5, do: assert({:ok, [_, _, _]} = ReplicationServer.read(ref, id(n), 0, 10))
    end

    test "completes a copy that was fenced before it held every record", %{tmp_dir: directory, ref: ref} do
      follow(ref, 0, ~w(a b))
      assert {:ok, 2, _sizes} = ReplicationServer.seal(ref, id(0), 0)
      follow(ref, 0, ~w(c), 2)
      segment = segment(ref, 0)
      refute readable?(directory, segment)

      assert Scrubber.seal_open_now(start_scrubber(directory, ref, [segment])) == [id(0)]
      assert readable?(directory, segment)
    end

    test "runs by itself, one copy at a time, until none is left", %{tmp_dir: directory, ref: ref} do
      for n <- 0..2, do: follow(ref, n, ~w(a b c))
      segments = for n <- 0..2, do: segment(ref, n)
      known = start_supervised!({Agent, fn -> segments end})

      start_scrubber(directory, ref, [],
        metadata_source: fn -> known |> Agent.get(& &1) |> metadata() end,
        seal_interval: 20,
        seal_pace_ms: 5
      )

      wait_until(fn -> Enum.all?(segments, &readable?(directory, &1)) end)

      # And goes on: a copy opened since is sealed by a later pass.
      follow(ref, 3, ~w(a b c))
      later = segment(ref, 3)
      refute readable?(directory, later)
      Agent.update(known, &[later | &1])
      wait_until(fn -> readable?(directory, later) end)
      assert ReplicationServer.unsealed_segments(ref) == {:ok, []}
    end

    test "asks the control plane about the open copies alone", %{tmp_dir: directory, ref: ref} do
      for n <- 0..1, do: follow(ref, n, ~w(a b c))
      segment = segment(ref, 0)
      test = self()

      asked = fn ids ->
        send(test, {:asked, Enum.sort(ids)})
        [segment]
      end

      scrubber = start_scrubber(directory, ref, [], segments_source: asked)
      assert Scrubber.seal_open_now(scrubber) == [id(0)]
      assert_received {:asked, ids}
      assert ids == [id(0), id(1)]
      refute_received :metadata_read
    end

    test "is wired in the node to a question about those copies, not to the whole metadata" do
      %{segments_source: source} = :sys.get_state(Malachi.LogScrubber)
      asked = [{BrokerServer, :segments_named, 2}, {BrokerServer, :metadata, 1}]
      no_such_segment = {{"scrub_seal_no_such_topic", 0}, 0}

      assert [{BrokerServer, :segments_named, [_broker, [^no_such_segment]]}] =
               CallTrace.calls(asked, fn -> assert source.([no_such_segment]) == [] end)
    end

    test "waits its pace before each seal", %{tmp_dir: directory, ref: ref} do
      follow(ref, 0, ~w(a b c))
      segment = segment(ref, 0)
      scrubber = start_scrubber(directory, ref, [segment], seal_interval: 1, seal_pace_ms: 60_000)
      assert_receive :metadata_read, 2_000
      _handled = Scrubber.damaged(scrubber)
      refute readable?(directory, segment)
    end

    test "survives a replication server or a metadata source that does not answer", %{tmp_dir: directory, ref: ref} do
      follow(ref, 0, ~w(a b c))
      scrubber = start_scrubber(directory, {:nobody_here, node()}, [])
      assert Scrubber.seal_open_now(scrubber) == []
      stop_supervised!(:scrubber)

      scrubber = start_scrubber(directory, ref, [], metadata_source: fn -> exit(:timeout) end)
      assert Scrubber.seal_open_now(scrubber) == []
    end
  end

  describe "the copies the rotation gets to" do
    # The replication server starts again, so it has none of the copies open.
    defp reopen(directory) do
      stop_supervised!(:replica)
      start_replica(directory)
    end

    test "are sealed once verified, one a tick", %{tmp_dir: directory, ref: ref} do
      for n <- 0..1, do: follow(ref, n, ~w(a b c))
      sizes = for n <- 0..1, do: segment(ref, n).byte_size
      ref = reopen(directory)
      segments = for {size, n} <- Enum.with_index(sizes), do: segment(ref, n, %{byte_size: size})
      scrubber = start_scrubber(directory, ref, segments, segments_per_tick: 2)

      ids = [id(0), id(1)]
      assert %{verified: ^ids} = Scrubber.scrub_now(scrubber)
      assert Enum.map(segments, &readable?(directory, &1)) == [true, false]
      assert %{verified: ^ids} = Scrubber.scrub_now(scrubber)
      assert Enum.map(segments, &readable?(directory, &1)) == [true, true]
    end

    test "get a missing index or manifest without the replication server", %{tmp_dir: directory, ref: ref} do
      follow(ref, 0, ~w(a b c))
      segment = segment(ref, 0)
      {:ok, 3, _sizes} = ReplicationServer.seal(ref, id(0), 0)
      scrubber = start_scrubber(directory, ref, [segment])

      for kind <- [:manifest, :index] do
        File.rm!(SegmentFiles.path(directory_of(directory, 0), SegmentFiles.id(0), kind))
        assert Log.seal_state(directory_of(directory, 0)) == {:ok, :undescribed}
        refute readable?(directory, segment)

        seals =
          CallTrace.calls([{ReplicationServer, :seal_if, 5}], [pids: [scrubber]], fn ->
            assert %{damaged: [], repaired: []} = Scrubber.scrub_now(scrubber)
          end)

        assert seals == []
        assert readable?(directory, segment)
      end
    end

    test "that hold more than was sealed, or lost records, are left as they are", %{tmp_dir: directory, ref: ref} do
      for n <- 0..1, do: follow(ref, n, ~w(a b c))
      segments = [segment(ref, 0, %{length: 2}), segment(ref, 1, %{lost: [{1, 1, :exact}]})]
      scrubber = start_scrubber(directory, ref, segments, segments_per_tick: 2)
      _result = Scrubber.scrub_now(scrubber)
      for n <- 0..1, do: assert(Log.seal_state(directory_of(directory, n)) == {:ok, :unsealed})
    end

    test "that cannot be settled are logged, still verified, and still served", %{tmp_dir: directory, ref: ref} do
      follow(ref, 0, ~w(a b c))
      segment = segment(ref, 0)
      {:ok, 3, _sizes} = ReplicationServer.seal(ref, id(0), 0)
      copy = directory_of(directory, 0)
      File.rm!(SegmentFiles.path(copy, SegmentFiles.id(0), :manifest))
      File.chmod!(copy, 0o500)
      on_exit(fn -> File.chmod(copy, 0o700) end)

      log =
        capture_log(fn ->
          assert %{verified: [_], damaged: []} = Scrubber.scrub_now(start_scrubber(directory, ref, [segment]))
        end)

      assert log =~ "eacces"
      assert log =~ inspect(id(0))
      assert {:ok, [_, _, _]} = ReplicationServer.read(ref, id(0), 0, 10)
    end
  end

  test "an emptied file does not keep a log from being complete", %{tmp_dir: directory} do
    {:ok, log} = Log.open(directory)
    {:ok, log, _first, _last} = Log.append(log, records(~w(a)))
    {:ok, log} = Log.seal(log)
    :ok = Log.close(log)
    [_file] = SegmentFilesHelper.log_files(directory)
    File.write!(SegmentFiles.path(directory, SegmentFiles.id(1), :log), "")
    assert Log.seal_state(directory) == {:ok, :complete}
  end
end
