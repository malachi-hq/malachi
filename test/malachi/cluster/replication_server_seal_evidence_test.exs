defmodule Malachi.Cluster.ReplicationServerSealEvidenceTest do
  # What a copy says before an operator seals a blocked range by hand (`ReplicationServer.seal_evidence/4`).
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog, only: [capture_log: 1]

  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Log.Record
  alias Malachi.Storage.Layout
  alias Malachi.Test.FaultySegmentStore
  alias Malachi.Test.TmpDir

  @segment {{"events", 0}, 0}
  @base 10

  defp start_server(opts \\ []) do
    directory = opts[:directory] || TmpDir.path("malachi_evidence")

    on_exit(fn ->
      FaultySegmentStore.clear(directory)
      File.rm_rf!(directory)
    end)

    id = {:server, System.unique_integer([:positive])}
    ref = start_supervised!({ReplicationServer, [directory: directory] ++ opts}, id: id)
    %{ref: ref, directory: directory, id: id}
  end

  defp records(values), do: for(value <- values, do: Record.new(value))

  defp evidence(ref, segment \\ @segment) do
    assert {:ok, %{^segment => evidence}, []} = ReplicationServer.seal_evidence(ref, [{segment, @base}])
    evidence
  end

  test "a copy with no file is missing, and asking leaves nothing on disk" do
    %{ref: ref, directory: directory} = start_server()
    assert evidence(ref) == :missing
    refute File.exists?(Layout.segment_directory(directory, @segment))
    assert evidence(ref) == :missing
  end

  test "a server announces the identity its copies answer with, and one that restarts has another" do
    test = self()
    %{ref: ref, directory: directory, id: id} = start_server(announce: &(send(test, {:announced, &1}) && :ok))
    assert_received {:announced, first}
    {:ok, 10} = ReplicationServer.replicate(ref, @segment, [ref], @base, records(["a"]))
    assert {:ok, %{identity: ^first}} = evidence(ref)

    :ok = stop_supervised(id)
    again = start_supervised!({ReplicationServer, directory: directory}, id: id)
    assert {:ok, %{end_offset: 11, identity: second}} = evidence(again)
    assert byte_size(second) == 16 and second != first
  end

  test "a copy says where it ends and whether it is fenced" do
    %{ref: ref} = start_server()
    {:ok, 11} = ReplicationServer.replicate(ref, @segment, [ref], @base, records(["a", "b"]))

    assert {:ok, %{end_offset: 12, fenced: false}} = evidence(ref)

    # asking did not fence it
    assert {:ok, 12} = ReplicationServer.replicate(ref, @segment, [ref], @base, records(["c"]))
    {:ok, 13, _sizes} = ReplicationServer.seal(ref, @segment, @base)
    assert {:ok, %{end_offset: 13, fenced: true}} = evidence(ref)
  end

  test "the floor of a primary is past what it acknowledged, not past what its producers retried" do
    %{ref: primary} = start_server()
    %{ref: follower, id: follower_id} = start_server()
    set = [primary, follower, :gone]

    {:ok, 11} = ReplicationServer.replicate(primary, @segment, set, @base, records(["a", "b"]))
    assert {:ok, %{end_offset: 12, floor: 12}} = evidence(primary)

    stop_supervised!(follower_id)
    # Only what comes now is meant to run out of time: a wait this short would fail the write above on a busy machine.
    :sys.replace_state(primary, &%{&1 | follow_timeout: 20})

    for _retry <- 1..2 do
      assert {:error, :no_quorum} = ReplicationServer.replicate(primary, @segment, set, @base, records(["c"]))
    end

    assert {:ok, %{end_offset: 14, floor: 12}} = evidence(primary)
  end

  test "what a restarted server found on disk is under its floor, since an earlier process may have acknowledged it" do
    %{ref: ref, directory: directory, id: id} = start_server()
    set = [ref, :gone_b, :gone_c]
    assert {:error, :no_quorum} = ReplicationServer.replicate(ref, @segment, set, @base, records(["a", "b"]))
    assert {:ok, %{end_offset: 12, floor: @base}} = evidence(ref)

    stop_supervised!(id)
    %{ref: ref} = start_server(directory: directory)
    set = [ref, :gone_b, :gone_c]
    assert {:ok, %{end_offset: 12, floor: 12}} = evidence(ref)

    assert {:error, :no_quorum} = ReplicationServer.replicate(ref, @segment, set, @base, records(["c"]))
    assert {:ok, %{end_offset: 13, floor: 12}} = evidence(ref)
  end

  test "a deleted copy forgets its floor" do
    %{ref: ref} = start_server()
    {:ok, 10} = ReplicationServer.replicate(ref, @segment, [ref], @base, records(["a"]))
    :ok = ReplicationServer.delete(ref, @segment)
    assert evidence(ref) == :missing
    refute Map.has_key?(:sys.get_state(ref).opened_ends, @segment)
  end

  test "a copy that failed in storage says why" do
    %{ref: ref, directory: directory} = start_server(store: FaultySegmentStore)
    {:ok, 10} = ReplicationServer.replicate(ref, @segment, [ref], @base, records(["a"]))
    FaultySegmentStore.fail(Layout.segment_directory(directory, @segment), :sync, {:error, :enospc})

    capture_log(fn ->
      assert {:error, {:storage, :enospc}} = ReplicationServer.follow(ref, @segment, 11, records(["b"]))
    end)

    assert evidence(ref) == {:error, {:storage, :enospc}}
  end

  test "a directory that cannot be listed is an error, not a missing copy" do
    %{ref: ref, directory: directory} = start_server()
    path = Layout.segment_directory(directory, @segment)
    File.mkdir_p!(path)
    File.chmod!(path, 0o000)
    on_exit(fn -> File.chmod(path, 0o700) end)

    # mode 000 does not stop root from listing
    case File.ls(path) do
      {:error, :eacces} -> assert {:error, {:storage, _reason}} = evidence(ref)
      {:ok, []} -> assert evidence(ref) == :missing
    end
  end

  test "a budget that runs out leaves the rest unmeasured, and always measures one" do
    %{ref: ref} = start_server()
    segments = for seq <- 0..2, do: {{{"events", 0}, seq}, @base}
    [{first, _base} | rest] = segments

    assert ReplicationServer.seal_evidence(ref, segments, 5_000, 0) ==
             {:ok, %{first => :missing}, Enum.map(rest, &elem(&1, 0))}

    assert ReplicationServer.seal_evidence(ref, [], 5_000, 0) == {:ok, %{}, []}
  end

  test "a server that is gone is unreachable" do
    assert ReplicationServer.seal_evidence(:no_such_server, [{@segment, @base}]) == {:error, :unreachable}
  end
end
