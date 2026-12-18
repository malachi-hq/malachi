defmodule Malachi.Cluster.ReplicationServerDamagedTailTest do
  @moduledoc """
  A copy whose ACTIVE segment recovered with a preserved tail (rot, or a frame in a format this release
  does not know) must never be appended over, whether the write comes as a produce on the primary or
  as a replica append on a follower. The store refuses with `:damaged_tail`, and the server takes that
  as the storage failure it is: the caller gets the error, the copy is reported failed (which is what
  makes failover seal the segment on the intact copies, see `Malachi.Cluster.Failover`), and the bytes
  on disk stay exactly as they were.
  """
  use ExUnit.Case, async: true

  alias Malachi.Test.SegmentFilesHelper

  import ExUnit.CaptureLog

  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Log.Record
  alias Malachi.Storage.Layout
  alias Malachi.Test.FaultySegmentStore
  alias Malachi.Test.StorageFaults
  alias Malachi.Test.TmpDir

  @segment {{"events", 0}, 0}

  defp records(values), do: for(value <- values, do: Record.new(value, key: value))

  defp start_server(name, directory, opts \\ []),
    do: start_supervised!({ReplicationServer, [name: name, directory: directory] ++ opts}, id: name)

  # Five records, one frame each, then a byte flipped inside the third frame's payload with the server
  # stopped, so the restart recovers the segment with rot after the second record.
  defp rotted_copy(opts \\ []) do
    name = :"damaged_#{System.unique_integer([:positive])}"
    directory = TmpDir.path("malachi_damaged")
    on_exit(fn -> File.rm_rf!(directory) end)

    start_server(name, directory, opts)

    for {value, offset} <- Enum.with_index(~w(a b c d e)) do
      assert {:ok, ^offset} = ReplicationServer.replicate(name, @segment, [name], offset, records([value]))
    end

    :ok = stop_supervised(name)

    [log_file] = SegmentFilesHelper.log_files(Layout.segment_directory(directory, @segment))
    {frames, _valid_bytes} = Record.decode_all(File.read!(log_file))
    {_record, third} = Enum.at(frames, 2)
    flip_byte(log_file, third + 12)

    start_server(name, directory, opts)
    {name, directory, log_file}
  end

  # The same five records, fenced (so the file carries its seal marker) before the byte is flipped: a copy that was
  # sealed here and rotted afterwards, whatever the control plane says about the segment.
  defp rotted_sealed_copy do
    name = :"damaged_sealed_#{System.unique_integer([:positive])}"
    directory = TmpDir.path("malachi_damaged")
    on_exit(fn -> File.rm_rf!(directory) end)

    start_server(name, directory)

    for {value, offset} <- Enum.with_index(~w(a b c d e)) do
      assert {:ok, ^offset} = ReplicationServer.replicate(name, @segment, [name], offset, records([value]))
    end

    capture_log(fn -> assert {:ok, 5, _bytes} = ReplicationServer.seal(name, @segment, 0) end)
    :ok = stop_supervised(name)

    [log_file] = SegmentFilesHelper.log_files(Layout.segment_directory(directory, @segment))
    {frames, _valid_bytes} = Record.decode_all(File.read!(log_file))
    {_record, third} = Enum.at(frames, 2)
    flip_byte(log_file, third + 12)

    start_server(name, directory)
    {name, directory, log_file}
  end

  defp read_values(name, from) do
    case ReplicationServer.read(name, @segment, from, 100) do
      {:ok, records} -> Enum.map(records, & &1.value)
      other -> other
    end
  end

  defp latched_for_rot?(name),
    do: ReplicationServer.failed_segment_reasons(name, [@segment]) == {:ok, %{@segment => :damaged_tail}}

  defp flip_byte(path, position) do
    {:ok, fd} = :file.open(path, [:read, :write, :raw, :binary])
    {:ok, <<byte>>} = :file.pread(fd, position, 1)
    :ok = :file.pwrite(fd, position, <<Bitwise.bxor(byte, 0xFF)>>)
    :ok = :file.close(fd)
  end

  test "a produce on the primary is refused and the damaged bytes stay on disk" do
    {name, _directory, log_file} = rotted_copy()
    before = File.read!(log_file)

    capture_log(fn ->
      assert ReplicationServer.replicate(name, @segment, [name], 0, records(["overwrite"])) ==
               {:error, {:storage, :damaged_tail}}
    end)

    assert File.read!(log_file) == before
    assert ReplicationServer.failed_segments(name, [@segment]) == {:ok, MapSet.new([@segment])}
  end

  test "a replica append on a follower is acked with the error and the damaged bytes stay on disk" do
    {follower, _directory, log_file} = rotted_copy()
    before = File.read!(log_file)

    capture_log(fn ->
      # The follower recovered two records, so the next append it expects starts at offset 2.
      GenServer.cast(follower, {:replica_append, @segment, 0, 2, records(["overwrite"]), -1, self()})
      assert_receive {:"$gen_cast", {:replica_ack, @segment, _ref, {:error, {:storage, :damaged_tail}}}}, 2_000
    end)

    assert File.read!(log_file) == before
    assert ReplicationServer.failed_segments(follower, [@segment]) == {:ok, MapSet.new([@segment])}
  end

  test "a fence on the damaged copy is refused, so it cannot carry a seal quorum" do
    # The heal pass measures with durable_stats and then FENCES what answered, and the fence answers are
    # what the seal point is taken from. This copy reads only up to the damage, so letting it be fenced
    # would let it carry a majority to a length below records it holds and cannot read. Refusing takes
    # it out of service, and the next pass seals on the copies that can vouch for themselves.
    {name, _directory, log_file} = rotted_copy()
    before = File.read!(log_file)

    capture_log(fn ->
      assert ReplicationServer.seal(name, @segment, 0) == {:error, {:storage, :damaged_tail}}
    end)

    assert ReplicationServer.failed_segments(name, [@segment]) == {:ok, MapSet.new([@segment])}
    assert File.read!(log_file) == before
  end

  test "a restart does not clear the refusal, because the damage is still there" do
    {name, directory, log_file} = rotted_copy()
    before = File.read!(log_file)

    capture_log(fn ->
      assert {:error, {:storage, :damaged_tail}} =
               ReplicationServer.replicate(name, @segment, [name], 0, records(["overwrite"]))

      :ok = stop_supervised(name)
      start_server(name, directory)

      assert {:error, {:storage, :damaged_tail}} =
               ReplicationServer.replicate(name, @segment, [name], 0, records(["overwrite"]))
    end)

    assert File.read!(log_file) == before
  end

  describe "a damaged copy reports no end" do
    # Every call below would hand its caller an end offset, and an end taken here is the end of the readable prefix:
    # below the records past the damage, which were acknowledged. Each one refuses, and latches the copy, so the
    # heal pass finds it through `failed_segments/3` instead of the refusal going unnoticed.
    for {label, call} <- [
          {"durable_end", quote(do: ReplicationServer.durable_end(var!(name), @segment, 0))},
          {"durable_stats", quote(do: ReplicationServer.durable_stats(var!(name), @segment, 0))},
          {"seal_at", quote(do: ReplicationServer.seal_at(var!(name), @segment, 0, 2))}
        ] do
      test "#{label} refuses and latches the copy" do
        {name, _directory, log_file} = rotted_copy()
        before = File.read!(log_file)

        capture_log(fn -> assert unquote(call) == {:error, {:storage, :damaged_tail}} end)

        assert latched_for_rot?(name)
        assert File.read!(log_file) == before
      end
    end

    test "seal_async answers the refusal to the caller and latches the copy" do
      {name, _directory, log_file} = rotted_copy()
      before = File.read!(log_file)

      capture_log(fn ->
        :ok = ReplicationServer.seal_async(name, @segment, 0, self(), :tag)
        assert_receive {:seal_result, :tag, {:error, {:storage, :damaged_tail}}}, 2_000
      end)

      assert latched_for_rot?(name)
      assert File.read!(log_file) == before
    end

    test "a torn tail recovery discarded is not damage: the copy still reports its end" do
      name = :"torn_#{System.unique_integer([:positive])}"
      directory = TmpDir.path("malachi_damaged")
      on_exit(fn -> File.rm_rf!(directory) end)
      start_server(name, directory)

      for {value, offset} <- Enum.with_index(~w(a b c)) do
        assert {:ok, ^offset} = ReplicationServer.replicate(name, @segment, [name], offset, records([value]))
      end

      :ok = stop_supervised(name)
      [log_file] = SegmentFilesHelper.log_files(Layout.segment_directory(directory, @segment))
      {frames, valid_bytes} = Record.decode_all(File.read!(log_file))
      {_record, last} = List.last(frames)
      # Cut the last frame short, as a crash in the middle of its write leaves it.
      {:ok, fd} = :file.open(log_file, [:read, :write, :raw, :binary])
      {:ok, _} = :file.position(fd, last + div(valid_bytes - last, 2))
      :ok = :file.truncate(fd)
      :ok = :file.close(fd)

      start_server(name, directory)

      capture_log(fn -> assert ReplicationServer.durable_end(name, @segment, 0) == 2 end)
      assert ReplicationServer.failed_segments(name, [@segment]) == {:ok, MapSet.new()}
    end
  end

  describe "a copy sealed here that rotted afterwards" do
    # The seal marker says the file is closed, and the control plane may still call the segment active: the fence
    # that would close it there must not take the readable prefix as the copy's end.
    test "a fence refuses the prefix" do
      {name, _directory, log_file} = rotted_sealed_copy()
      before = File.read!(log_file)

      capture_log(fn -> assert ReplicationServer.seal(name, @segment, 0) == {:error, {:storage, :damaged_tail}} end)

      assert latched_for_rot?(name)
      assert File.read!(log_file) == before
    end

    test "the fence report leaves it out and latches it" do
      {name, _directory, _log_file} = rotted_sealed_copy()

      capture_log(fn -> assert ReplicationServer.fenced_segments(name, [{@segment, 0}]) == {:ok, %{}} end)

      assert latched_for_rot?(name)
    end

    test "a write is refused with the storage error, not with an end to seat the retry at" do
      {name, _directory, _log_file} = rotted_sealed_copy()

      capture_log(fn ->
        assert ReplicationServer.replicate(name, @segment, [name], 5, records(["f"])) ==
                 {:error, {:storage, :damaged_tail}}
      end)

      assert latched_for_rot?(name)
    end

    test "settling it at the recorded length refuses, and the prefix stays readable" do
      # What `Malachi.Cluster.SealedOverrun` does to a copy of a segment the control plane sealed: `seal_at` the
      # recorded length. With one copy, a refusal that also stopped reads would make the whole segment unreadable,
      # where the prefix was served before.
      {name, _directory, log_file} = rotted_sealed_copy()
      before = File.read!(log_file)

      capture_log(fn ->
        assert ReplicationServer.seal_at(name, @segment, 0, 5) == {:error, {:storage, :damaged_tail}}
      end)

      assert latched_for_rot?(name)
      assert read_values(name, 0) == ["a", "b"]
      assert File.read!(log_file) == before
    end
  end

  describe "reads of a copy latched for its damaged tail" do
    test "serve up to the damage, and nothing past it" do
      {name, _directory, _log_file} = rotted_copy()
      capture_log(fn -> {:error, _} = ReplicationServer.durable_end(name, @segment, 0) end)

      assert read_values(name, 0) == ["a", "b"]
      assert read_values(name, 1) == ["b"]
      assert read_values(name, 3) == :eof
      # A second read reuses the reader the first one opened.
      assert read_values(name, 0) == ["a", "b"]
    end

    test "a copy latched for any other reason is not read" do
      {name, _directory, _log_file} = rotted_copy()
      capture_log(fn -> :ok = ReplicationServer.fail_copy(name, @segment, :eio) end)

      assert read_values(name, 0) == {:error, {:storage, :eio}}
      assert ReplicationServer.failed_segment_reasons(name, [@segment]) == {:ok, %{@segment => :eio}}
    end

    test "a read that fails in storage replaces the reason, so the copy is no longer one to refetch onto this disk" do
      {name, directory, _log_file} = rotted_copy(store: FaultySegmentStore)
      segment_directory = Layout.segment_directory(directory, @segment)
      on_exit(fn -> FaultySegmentStore.clear(segment_directory) end)
      capture_log(fn -> {:error, _} = ReplicationServer.durable_end(name, @segment, 0) end)
      FaultySegmentStore.fail(segment_directory, :read, {:error, :eio})

      capture_log(fn -> assert read_values(name, 0) == {:error, {:storage, :eio}} end)

      assert ReplicationServer.failed_segment_reasons(name, [@segment]) == {:ok, %{@segment => :eio}}
      assert :sys.get_state(name).damaged_logs == %{}
    end

    test "a later latch for another reason closes the reader and stops the reads" do
      {name, _directory, _log_file} = rotted_copy()
      capture_log(fn -> {:error, _} = ReplicationServer.durable_end(name, @segment, 0) end)
      assert read_values(name, 0) == ["a", "b"]

      capture_log(fn -> :ok = ReplicationServer.fail_copy(name, @segment, :eio) end)

      assert read_values(name, 0) == {:error, {:storage, :eio}}
      assert :sys.get_state(name).damaged_logs == %{}
    end

    test "a delete clears the latch and closes the reader" do
      {name, _directory, _log_file} = rotted_copy()
      capture_log(fn -> {:error, _} = ReplicationServer.durable_end(name, @segment, 0) end)
      assert read_values(name, 0) == ["a", "b"]

      assert ReplicationServer.delete(name, @segment) == :ok

      assert :sys.get_state(name).damaged_logs == %{}
      assert ReplicationServer.failed_segment_reasons(name, [@segment]) == {:ok, %{}}
      assert read_values(name, 0) == :eof
    end

    test "a directory removed under the latch closes the reader" do
      {name, directory, _log_file} = rotted_copy()
      capture_log(fn -> {:error, _} = ReplicationServer.durable_end(name, @segment, 0) end)
      assert read_values(name, 0) == ["a", "b"]
      segment_directory = Layout.segment_directory(directory, @segment)

      assert ReplicationServer.delete_directory(name, Path.basename(segment_directory)) == :ok

      assert :sys.get_state(name).damaged_logs == %{}
      refute File.exists?(segment_directory)
    end

    test "a latched copy whose files are gone reads as empty, without creating any" do
      {name, directory, _log_file} = rotted_copy()
      capture_log(fn -> {:error, _} = ReplicationServer.durable_end(name, @segment, 0) end)
      segment_directory = Layout.segment_directory(directory, @segment)
      for file <- File.ls!(segment_directory), do: File.rm!(Path.join(segment_directory, file))

      assert read_values(name, 0) == :eof
      assert File.ls!(segment_directory) == []
    end

    test "a latched copy whose directory cannot be listed answers the error" do
      {name, directory, _log_file} = rotted_copy()
      capture_log(fn -> {:error, _} = ReplicationServer.durable_end(name, @segment, 0) end)
      segment_directory = Layout.segment_directory(directory, @segment)
      StorageFaults.make_inaccessible!(segment_directory)

      assert {:error, {:storage, _reason}} = read_values(name, 0)
      assert latched_for_rot?(name)
    end
  end

  describe "failed_segment_reasons/3" do
    test "answers the reason of each latched id asked, and nothing for the others" do
      {name, _directory, _log_file} = rotted_copy()
      other = {{"events", 1}, 0}
      capture_log(fn -> {:error, _} = ReplicationServer.durable_end(name, @segment, 0) end)
      capture_log(fn -> :ok = ReplicationServer.fail_copy(name, other, :enospc) end)

      assert ReplicationServer.failed_segment_reasons(name, [@segment, other, {{"events", 2}, 0}]) ==
               {:ok, %{@segment => :damaged_tail, other => :enospc}}

      assert ReplicationServer.failed_segment_reasons(name, []) == {:ok, %{}}
    end

    test "a server that does not answer is unreachable" do
      assert ReplicationServer.failed_segment_reasons(:no_such_server, [@segment]) == {:error, :unreachable}
    end
  end
end
