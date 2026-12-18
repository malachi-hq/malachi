defmodule Malachi.LogTest do
  use ExUnit.Case, async: true

  alias Malachi.Test.SegmentFilesHelper

  alias Malachi.Log
  alias Malachi.Log.{Record, Segment, SegmentFiles}
  alias Malachi.Storage.ElixirStore
  alias Malachi.Test.FaultySegmentStore
  alias Malachi.Test.StorageFaults

  @moduletag :tmp_dir

  defp rec(value, opts \\ []), do: Record.new(value, opts)

  # Small segments so a handful of records forces several rolls.
  defp open(directory), do: Log.open(directory, max_bytes: 120, index_interval: 32)

  # Read the whole log by paging across segment boundaries.
  defp read_all(log) do
    read_all(log, 0, [])
  end

  defp read_all(log, offset, acc) do
    case Log.read(log, offset, 100) do
      :eof -> acc |> Enum.reverse() |> List.flatten()
      {:ok, records} -> read_all(log, offset + length(records), [records | acc])
    end
  end

  defp append_sync(log, record) do
    {:ok, log, _, _} = Log.append(log, [record])
    {:ok, log} = Log.sync(log)
    log
  end

  describe "rolling across segments" do
    test "appending past max_bytes creates multiple segments and reads span them",
         %{tmp_dir: directory} do
      {:ok, log} = open(directory)
      log = Enum.reduce(0..9, log, fn i, acc -> append_sync(acc, rec("value-#{i}")) end)

      assert log.sealed_base_offsets != [], "expected at least one roll"
      assert length(SegmentFilesHelper.log_files(directory)) >= 2

      values = log |> read_all() |> Enum.map(& &1.value)
      assert values == for(i <- 0..9, do: "value-#{i}")

      offsets = log |> read_all() |> Enum.map(& &1.offset)
      assert offsets == Enum.to_list(0..9)

      :ok = Log.close(log)
    end

    test "delete closes the log and removes its directory and all data", %{tmp_dir: directory} do
      {:ok, log} = open(directory)
      log = Enum.reduce(0..9, log, fn i, acc -> append_sync(acc, rec("value-#{i}")) end)
      assert SegmentFilesHelper.log_files(directory) != []

      assert Log.delete(log) == :ok
      refute File.exists?(directory)
    end

    test "reads from a sealed segment use the persisted index", %{tmp_dir: directory} do
      {:ok, log} = open(directory)
      log = Enum.reduce(0..9, log, fn i, acc -> append_sync(acc, rec("v#{i}")) end)

      # offset 0 is guaranteed to live in a sealed (non-active) segment after rolls
      [first_base | _] = log.sealed_base_offsets
      assert {:ok, [record]} = Log.read(log, first_base, 1)
      assert record.offset == first_base

      :ok = Log.close(log)
    end

    test "explicit roll seals the active segment", %{tmp_dir: directory} do
      {:ok, log} = Log.open(directory)
      {:ok, log, _, _} = Log.append(log, [rec("a"), rec("b")])
      {:ok, log} = Log.sync(log)
      {:ok, log} = Log.roll(log)

      assert log.active == nil
      assert log.sealed_base_offsets == [0]

      {:ok, log, first, _} = Log.append(log, [rec("c")])
      assert first == 2
      {:ok, log} = Log.sync(log)
      assert log |> read_all() |> Enum.map(& &1.value) == ["a", "b", "c"]
    end
  end

  describe "seal/1 (the whole-log fence's durable record)" do
    test "an append after seal/1 still succeeds: enforcement is not here", %{tmp_dir: directory} do
      # Deliberate placement. The fence is enforced in `Malachi.Cluster.ReplicationServer`, because
      # repair must still be able to write into a sealed segment (`follow/4`), and because the append
      # path here is hard-matched by its callers: a refusal raised from `Log.append/2` would kill the
      # replication server and take every segment it hosts with it.
      {:ok, log} = open(directory)
      log = append_sync(log, rec("a"))

      {:ok, log} = Log.seal(log)
      assert Log.sealed?(log)
      assert File.exists?(Log.seal_marker_path(directory))

      assert {:ok, log, 1, 1} = Log.append(log, [rec("b")])
      assert log.next_offset == 2
    end

    test "seal/1 answers the same end before and after, and buffered records stay readable", %{tmp_dir: directory} do
      {:ok, log} = open(directory)
      # Appended and NOT synced: the seal's own fsync is what makes them durable, and the end it
      # reports has to count them or the seal would promise fewer records than the log holds.
      {:ok, log, _first, _last} = Log.append(log, [rec("a"), rec("b")])
      before = log.next_offset

      {:ok, log} = Log.seal(log)

      assert log.next_offset == before
      assert Enum.map(read_all(log), & &1.value) == ["a", "b"]
    end

    test "seal/1 is idempotent and the second call touches nothing", %{tmp_dir: directory} do
      {:ok, log} = open(directory)
      log = append_sync(log, rec("a"))

      {:ok, sealed} = Log.seal(log)
      marker = Log.seal_marker_path(directory)
      stat = File.stat!(marker)

      assert {:ok, ^sealed} = Log.seal(sealed)
      assert File.stat!(marker) == stat
    end

    test "seal/1 works on an empty log and on one that just rolled", %{tmp_dir: directory} do
      {:ok, empty} = open(directory)
      assert {:ok, %Log{sealed?: true, next_offset: 0}} = Log.seal(empty)

      rolled_directory = Path.join(directory, "rolled")
      {:ok, log} = open(rolled_directory)
      log = append_sync(log, rec("a"))
      {:ok, log} = Log.roll(log)
      assert log.active == nil

      assert {:ok, %Log{sealed?: true, next_offset: 1}} = Log.seal(log)
    end

    test "recover/2 brings the seal back, and its absence back as unsealed", %{tmp_dir: directory} do
      {:ok, log} = open(directory)
      log = append_sync(log, rec("a"))
      {:ok, _log} = Log.seal(log)

      assert {:ok, %Log{sealed?: true, next_offset: 1}} = Log.recover(directory, max_bytes: 120)

      File.rm!(Log.seal_marker_path(directory))
      assert {:ok, %Log{sealed?: false}} = Log.recover(directory, max_bytes: 120)
    end

    test "recover/2 of an empty directory carries the marker too", %{tmp_dir: directory} do
      File.mkdir_p!(directory)
      File.touch!(Log.seal_marker_path(directory))

      assert {:ok, %Log{sealed?: true, next_offset: 0}} = Log.recover(directory, max_bytes: 120)
    end

    test "a log whose last FILE is sealed by a roll does not come back fenced", %{tmp_dir: directory} do
      # The regression that rules out reusing `Segment.seal_marker_path/1` as the fence. Rolling seals
      # files routinely on :max_bytes, and `recover/2` then comes back with `active: nil` and happily
      # opens a new one. A per-file marker would have fenced every log whose last file happened to roll.
      {:ok, log} = open(directory)
      log = Enum.reduce(0..9, log, fn index, acc -> append_sync(acc, rec("value-#{index}")) end)
      {:ok, log} = Log.roll(log)
      assert log.active == nil

      refute File.exists?(Log.seal_marker_path(directory))

      assert {:ok, recovered} = Log.recover(directory, max_bytes: 120)
      refute Log.sealed?(recovered)
      assert {:ok, _log, _first, _last} = Log.append(recovered, [rec("after")])
    end

    test "the marker is inert to verify/2 and rebuild_index/2", %{tmp_dir: directory} do
      {:ok, log} = open(directory)
      log = Enum.reduce(0..5, log, fn index, acc -> append_sync(acc, rec("value-#{index}")) end)
      {:ok, _log} = Log.seal(log)

      assert {:ok, %{records: 6, files: files}} = Log.verify(directory, max_bytes: 120)
      assert files >= 1
      assert :ok = Log.rebuild_index(directory, max_bytes: 120)
    end
  end

  describe "damaged?/1" do
    test "a clean log and a torn tail recovery discarded are not damaged" do
      refute Log.damaged?(%Log{integrity: :ok})
      refute Log.damaged?(%Log{integrity: %{reason: :incomplete, sealed?: false}})
    end

    test "a kept tail is damaged: rot, a newer format, or a torn write in a sealed file" do
      assert Log.damaged?(%Log{integrity: %{reason: :bad_crc, sealed?: false}})
      assert Log.damaged?(%Log{integrity: %{reason: :unknown_version, sealed?: false}})
      assert Log.damaged?(%Log{integrity: %{reason: :incomplete, sealed?: true}})
    end

    test "seal/1 refuses a sealed log that recovered with rot, instead of answering the readable prefix",
         %{tmp_dir: directory} do
      {:ok, log} = Log.open(directory)
      {:ok, log, _first, _last} = Log.append(log, [rec("a"), rec("b"), rec("c")])
      {:ok, log} = Log.seal(log)
      :ok = Log.close(log)

      [log_file] = SegmentFilesHelper.log_files(directory)
      {frames, _valid_bytes} = Record.decode_all(File.read!(log_file))
      {_record, second} = Enum.at(frames, 1)
      <<head::binary-size(second + 12), byte, tail::binary>> = File.read!(log_file)
      File.write!(log_file, <<head::binary, Bitwise.bxor(byte, 0xFF), tail::binary>>)

      {:ok, recovered} = Log.recover(directory)
      assert Log.damaged?(recovered)
      assert Log.seal(recovered) == {:error, :damaged_tail}
      :ok = Log.close(recovered)
    end
  end

  describe "read bounds" do
    test "eof past the end and out_of_range below the start", %{tmp_dir: directory} do
      {:ok, log} = Log.open(directory, base_offset: 50)
      log = append_sync(log, rec("only"))

      assert {:ok, [record]} = Log.read(log, 50, 10)
      assert record.offset == 50
      assert Log.read(log, 51, 10) == :eof
      assert Log.read(log, 49, 10) == {:error, :out_of_range}
    end

    test "read on an empty log is eof", %{tmp_dir: directory} do
      {:ok, log} = Log.open(directory)
      assert Log.read(log, 0, 10) == :eof
    end

    test "appending an empty list is a no-op (not a crash)", %{tmp_dir: directory} do
      {:ok, log} = Log.open(directory)
      assert {:ok, _log, 0, -1} = Log.append(log, [])
    end
  end

  describe "truncate_to/2" do
    # `open/1` seals at 120 bytes and each record here frames to 41, so segments start at 0, 3, 6 and 9.
    defp filled(directory, range) do
      {:ok, log} = open(directory)
      Enum.reduce(range, log, fn i, acc -> append_sync(acc, rec("v#{i}")) end)
    end

    defp segment_ids(directory) do
      directory |> SegmentFilesHelper.log_files() |> Enum.map(&Path.basename(&1, ".log")) |> Enum.sort()
    end

    defp id_for(base_offset), do: base_offset |> Integer.to_string() |> String.pad_leading(20, "0")

    test "removes the segment files above the target and cuts the one that straddles it",
         %{tmp_dir: directory} do
      log = filled(directory, 0..9)
      assert segment_ids(directory) == Enum.map([0, 3, 6, 9], &id_for/1)

      assert {:ok, truncated} = Log.truncate_to(log, 7)

      assert segment_ids(directory) == Enum.map([0, 3, 6], &id_for/1)
      assert truncated.next_offset == 7
      assert truncated |> read_all() |> Enum.map(& &1.value) == for(i <- 0..6, do: "v#{i}")
      :ok = Log.close(truncated)
    end

    test "a target on a segment boundary removes whole files and cuts none", %{tmp_dir: directory} do
      log = filled(directory, 0..9)
      untouched = File.read!(Path.join(directory, id_for(3) <> ".log"))

      assert {:ok, truncated} = Log.truncate_to(log, 6)

      assert segment_ids(directory) == Enum.map([0, 3], &id_for/1)
      assert truncated.next_offset == 6
      assert File.read!(Path.join(directory, id_for(3) <> ".log")) == untouched
      :ok = Log.close(truncated)
    end

    test "the sidecar and the per-segment seal marker go with the file they describe",
         %{tmp_dir: directory} do
      log = filled(directory, 0..9)
      assert File.exists?(Path.join(directory, id_for(6) <> ".sealed"))
      assert File.exists?(Path.join(directory, id_for(6) <> ".idx"))

      assert {:ok, truncated} = Log.truncate_to(log, 5)

      refute File.exists?(Path.join(directory, id_for(6) <> ".log"))
      refute File.exists?(Path.join(directory, id_for(6) <> ".sealed"))
      refute File.exists?(Path.join(directory, id_for(6) <> ".idx"))
      :ok = Log.close(truncated)
    end

    test "a target at the log's first record drops every file and leaves the log empty",
         %{tmp_dir: directory} do
      log = filled(directory, 0..9)

      assert {:ok, truncated} = Log.truncate_to(log, 0)

      assert segment_ids(directory) == []
      assert truncated.next_offset == 0
      assert read_all(truncated) == []
      assert File.dir?(directory)

      # Still a log, not a hole: it takes writes again from where it was emptied.
      {:ok, truncated, 0, 0} = Log.append(truncated, [rec("again")])
      {:ok, truncated} = Log.sync(truncated)
      assert truncated |> read_all() |> Enum.map(& &1.value) == ["again"]
      :ok = Log.close(truncated)
    end

    test "the truncated log recovers at the target and keeps appending from there", %{tmp_dir: directory} do
      log = filled(directory, 0..9)
      {:ok, truncated} = Log.truncate_to(log, 7)
      :ok = Log.close(truncated)

      {:ok, recovered} = Log.recover(directory, max_bytes: 120, index_interval: 32)

      assert recovered.next_offset == 7
      assert {:ok, recovered, 7, 7} = Log.append(recovered, [rec("after")])
      {:ok, recovered} = Log.sync(recovered)
      assert recovered |> read_all() |> Enum.map(& &1.value) == for(i <- 0..6, do: "v#{i}") ++ ["after"]
      :ok = Log.close(recovered)
    end

    test "a log sealed as a whole is truncated and comes back sealed", %{tmp_dir: directory} do
      log = filled(directory, 0..9)
      {:ok, log} = Log.seal(log)

      assert {:ok, truncated} = Log.truncate_to(log, 7)

      assert Log.sealed?(truncated)
      assert File.exists?(Log.seal_marker_path(directory))
      assert truncated.next_offset == 7
      assert truncated |> read_all() |> Enum.map(& &1.value) == for(i <- 0..6, do: "v#{i}")
    end

    test "buffered records are flushed before the cut is measured", %{tmp_dir: directory} do
      log = filled(directory, 0..5)
      {:ok, log, _first, _last} = Log.append(log, [rec("buffered")])

      assert {:ok, truncated} = Log.truncate_to(log, 4)

      assert truncated.next_offset == 4
      assert truncated |> read_all() |> Enum.map(& &1.value) == for(i <- 0..3, do: "v#{i}")
      :ok = Log.close(truncated)
    end

    test "a target at or above the log's own end changes nothing", %{tmp_dir: directory} do
      log = filled(directory, 0..4)
      before = segment_ids(directory)

      assert {:ok, ^log} = Log.truncate_to(log, 5)
      assert {:ok, ^log} = Log.truncate_to(log, 99)
      assert segment_ids(directory) == before
      :ok = Log.close(log)
    end

    test "a target below the log's first record is refused", %{tmp_dir: directory} do
      {:ok, log} = Log.open(directory, base_offset: 100, max_bytes: 120, index_interval: 32)
      log = Enum.reduce(100..104, log, fn i, acc -> append_sync(acc, rec("v#{i}")) end)
      before = segment_ids(directory)

      assert Log.truncate_to(log, 99) == {:error, :below_base_offset}
      assert segment_ids(directory) == before
      :ok = Log.close(log)
    end

    test "an unreadable segment directory answers its reason, not a refusal", %{tmp_dir: directory} do
      {:ok, log} = Log.open(directory, base_offset: 100, max_bytes: 120, index_interval: 32)
      log = Enum.reduce(100..104, log, fn i, acc -> append_sync(acc, rec("v#{i}")) end)
      File.chmod!(directory, 0o000)
      on_exit(fn -> File.chmod(directory, 0o755) end)

      assert {:error, :eacces} = File.ls(directory),
             "#{directory} still lists after chmod 000; is the suite running as root?"

      assert {:error, {:segments_unreadable, _reason}} = Log.truncate_to(log, 101)
      File.chmod!(directory, 0o755)
      :ok = Log.close(log)
    end

    test "a log with no segment file at all refuses a target below where it is seated",
         %{tmp_dir: directory} do
      {:ok, log} = Log.open(directory, base_offset: 100)

      assert Log.truncate_to(log, 99) == {:error, :below_base_offset}
      assert {:ok, ^log} = Log.truncate_to(log, 100)
    end

    test "a cut that fails answers the store's error and leaves a log a later pass finishes",
         %{tmp_dir: directory} do
      {:ok, log} = faulty_log(directory, max_bytes: 120, index_interval: 32)
      log = Enum.reduce(0..9, log, fn i, acc -> append_sync(acc, rec("v#{i}")) end)
      FaultySegmentStore.fail(directory, :truncate_to, {:error, :eio})

      assert Log.truncate_to(log, 7) == {:error, :eio}

      # The files above the target are already gone, so the copy is closer to the target than it was
      # and still readable. Retrying is what finishes it, which is why the pass is level-triggered.
      FaultySegmentStore.clear(directory)
      {:ok, partial} = Log.recover(directory, store: FaultySegmentStore, max_bytes: 120, index_interval: 32)
      assert partial.next_offset == 9
      assert {:ok, finished} = Log.truncate_to(partial, 7)
      assert finished.next_offset == 7
      :ok = Log.close(finished)
    end

    test "a cut whose segment cannot be reopened answers that error", %{tmp_dir: directory} do
      {:ok, log} = faulty_log(directory, max_bytes: 120, index_interval: 32)
      log = Enum.reduce(0..9, log, fn i, acc -> append_sync(acc, rec("v#{i}")) end)
      FaultySegmentStore.fail(directory, :recover, {:error, :eio})

      assert Log.truncate_to(log, 7) == {:error, :eio}
    end

    test "a file that cannot be removed stops the truncation instead of half-reporting it",
         %{tmp_dir: directory} do
      log = filled(directory, 0..9)
      # A directory where the dropped segment's sidecar belongs: `File.rm/1` refuses it, and the error
      # is the platform's, so only its shape is asserted.
      blocker = Path.join(directory, id_for(9) <> ".idx")
      File.rm(blocker)
      File.mkdir_p!(Path.join(blocker, "nested"))

      assert {:error, _reason} = Log.truncate_to(log, 7)
    end

    # A drop that fails partway must leave the segment DISCOVERABLE, because `base_offsets_in/1` finds a
    # segment through its `.log` and nothing else. Remove that first and a failure on a sidecar takes the
    # segment out of every later pass's view while its leftovers stay on disk, and a leftover `.sealed`
    # makes a later segment that reuses the name come back sealed and refuse every append.
    test "a drop interrupted by a sidecar leaves the data file, so a retry finishes it",
         %{tmp_dir: directory} do
      log = filled(directory, 0..9)
      blocker = Path.join(directory, id_for(9) <> ".idx")
      File.rm(blocker)
      File.mkdir_p!(Path.join(blocker, "nested"))

      assert {:error, _reason} = Log.truncate_to(log, 7)

      # The segment the drop could not finish is still there to be found, and so are the leftovers.
      assert File.exists?(Path.join(directory, id_for(9) <> ".log"))
      assert segment_ids(directory) == Enum.map([0, 3, 6, 9], &id_for/1)

      # With the blocker gone, the next attempt sees segment 9 again and completes the drop.
      File.rm_rf!(blocker)
      {:ok, recovered} = Log.recover(directory, max_bytes: 120, index_interval: 32)

      assert {:ok, truncated} = Log.truncate_to(recovered, 7)

      assert segment_ids(directory) == Enum.map([0, 3, 6], &id_for/1)
      refute File.exists?(Path.join(directory, id_for(9) <> ".sealed"))
      assert truncated.next_offset == 7
      :ok = Log.close(truncated)
    end
  end

  describe "recovery" do
    test "recovers sealed + active segments and resumes appending", %{tmp_dir: directory} do
      {:ok, log} = open(directory)
      log = Enum.reduce(0..9, log, fn i, acc -> append_sync(acc, rec("v#{i}")) end)
      next = log.next_offset
      sealed_before = log.sealed_base_offsets
      :ok = Log.close(log)

      {:ok, log2} = Log.recover(directory, max_bytes: 120, index_interval: 32)
      assert log2.next_offset == next
      assert log2.sealed_base_offsets == sealed_before
      assert log2 |> read_all() |> Enum.map(& &1.value) == for(i <- 0..9, do: "v#{i}")

      # continue appending after recovery
      {:ok, log2, first, _} = Log.append(log2, [rec("after")])
      assert first == next
      {:ok, log2} = Log.sync(log2)
      assert {:ok, [record]} = Log.read(log2, next, 1)
      assert record.value == "after"

      :ok = Log.close(log2)
    end

    test "recovers a log whose last segment was sealed", %{tmp_dir: directory} do
      {:ok, log} = Log.open(directory)
      {:ok, log, _, _} = Log.append(log, [rec("a"), rec("b")])
      {:ok, log} = Log.sync(log)
      {:ok, log} = Log.roll(log)
      :ok = Log.close(log)

      {:ok, log2} = Log.recover(directory)
      assert log2.active == nil
      assert log2.next_offset == 2
      assert log2 |> read_all() |> Enum.map(& &1.value) == ["a", "b"]

      # next append opens a fresh active segment at the recovered offset
      {:ok, log2, first, _} = Log.append(log2, [rec("c")])
      assert first == 2
      {:ok, log2} = Log.sync(log2)
      assert log2 |> read_all() |> Enum.map(& &1.value) == ["a", "b", "c"]
    end

    test "recovers an empty directory as a fresh log", %{tmp_dir: directory} do
      {:ok, log} = Log.recover(directory, base_offset: 7)
      assert log.next_offset == 7
      assert log.sealed_base_offsets == []
      assert Log.read(log, 7, 10) == :eof
    end

    test "recovery drops a partial trailing write in the active segment", %{tmp_dir: directory} do
      {:ok, log} = open(directory)
      log = Enum.reduce(0..9, log, fn i, acc -> append_sync(acc, rec("v#{i}")) end)
      :ok = Log.close(log)

      # corrupt the tail of the active (last) segment file
      active_path =
        directory |> SegmentFilesHelper.log_files() |> Enum.sort() |> List.last()

      size = File.stat!(active_path).size
      {:ok, file_descriptor} = :file.open(active_path, [:read, :write, :raw, :binary])
      {:ok, _} = :file.position(file_descriptor, size - 3)
      :ok = :file.truncate(file_descriptor)
      :file.close(file_descriptor)

      {:ok, log2} = Log.recover(directory, max_bytes: 120, index_interval: 32)
      # exactly the last record is lost; everything before survives
      values = log2 |> read_all() |> Enum.map(& &1.value)
      assert values == for(i <- 0..8, do: "v#{i}")
      assert log2.next_offset == 9
    end
  end

  describe "verify/2" do
    test "verifies every segment file in the directory, across rolls", %{tmp_dir: directory} do
      {:ok, log} = open(directory)
      log = Enum.reduce(0..9, log, fn i, acc -> append_sync(acc, rec("value-#{i}")) end)
      :ok = Log.close(log)

      files = directory |> SegmentFilesHelper.log_files() |> length()
      assert files > 1, "this fixture is meant to roll into several segments"

      assert {:ok, %{records: 10, files: ^files, bytes: bytes}} = Log.verify(directory)
      assert bytes > 0
    end

    test "reports the first damaged file, and damage in a SEALED segment is not skipped",
         %{tmp_dir: directory} do
      # The hole this closes: recover/2 scans only the last segment and trusts every sealed one by
      # filename, so bit rot in a sealed file is invisible to the normal open path.
      {:ok, log} = open(directory)
      log = Enum.reduce(0..9, log, fn i, acc -> append_sync(acc, rec("value-#{i}")) end)
      :ok = Log.close(log)

      [first_file | _] = directory |> SegmentFilesHelper.log_files() |> Enum.sort()
      {pairs, _valid} = Record.decode_all(File.read!(first_file))
      {_record, position} = hd(pairs)
      <<head::binary-size(position + 12), byte, tail::binary>> = File.read!(first_file)
      File.write!(first_file, <<head::binary, Bitwise.bxor(byte, 0xFF), tail::binary>>)

      assert {:error, %{reason: :bad_crc, file: ^first_file}} = Log.verify(directory)

      # recover/2 still opens the log happily: the sealed file is never re-scanned
      assert {:ok, _recovered} = Log.recover(directory)
    end

    test "an empty or missing directory is :enoent, not a failure", %{tmp_dir: directory} do
      assert Log.verify(directory) == {:error, :enoent}
      assert Log.verify(Path.join(directory, "nope")) == {:error, :enoent}
    end
  end

  # A log over the fault-injecting store, with its rules removed when the test ends.
  defp faulty_log(directory, opts \\ []) do
    on_exit(fn -> FaultySegmentStore.clear(directory) end)
    Log.open(directory, [store: FaultySegmentStore] ++ opts)
  end

  defp first_segment_path(directory), do: Path.join(directory, "00000000000000000000.log")

  describe "storage failures (passed through exactly as the store reported them)" do
    test "open/2 answers the error when the directory cannot be created", %{tmp_dir: directory} do
      blocker = Path.join(directory, "a_file")
      File.write!(blocker, "")

      assert Log.open(Path.join(blocker, "log")) == {:error, :enotdir}
      # recover/2 of a directory with no segments goes through open/2, and says the same
      assert Log.recover(Path.join(blocker, "log")) == {:error, :enotdir}
    end

    test "an append whose segment fails to open answers the store's error", %{tmp_dir: directory} do
      {:ok, log} = faulty_log(directory)
      FaultySegmentStore.fail(directory, :open, {:error, :eacces})

      assert Log.append(log, [rec("a")]) == {:error, :eacces}
    end

    test "an append that fails on a segment it just opened closes that segment", %{tmp_dir: directory} do
      # Preallocated, so closing is visible from outside: `close/1` gives the tail back, and a file that was
      # never closed would still be the full 64KB.
      {:ok, log} = faulty_log(directory, prealloc_bytes: 65_536)
      FaultySegmentStore.fail(directory, :append, {:error, :enospc})

      assert Log.append(log, [rec("a")]) == {:error, :enospc}
      assert File.stat!(first_segment_path(directory)).size == 0
    end

    test "an append that fails on a segment already open leaves that segment to its owner", %{tmp_dir: directory} do
      {:ok, log} = faulty_log(directory)
      log = append_sync(log, rec("a"))
      FaultySegmentStore.fail(directory, :append, {:error, :enospc})

      assert Log.append(log, [rec("b")]) == {:error, :enospc}

      # Still open: the caller's log can be synced and read, so it can be closed by whoever holds it.
      FaultySegmentStore.clear(directory)
      assert {:ok, log} = Log.sync(log)
      assert read_all(log) |> Enum.map(& &1.value) == ["a"]
      :ok = Log.close(log)
    end

    test "a failed sync answers the store's error", %{tmp_dir: directory} do
      {:ok, log} = faulty_log(directory)
      {:ok, log, 0, 0} = Log.append(log, [rec("a")])
      FaultySegmentStore.fail(directory, :sync, {:error, :enospc})

      assert Log.sync(log) == {:error, :enospc}
    end

    test "a sync whose roll fails to seal the segment answers that error", %{tmp_dir: directory} do
      # max_bytes: 1, so the very first sync hits the seal threshold and rolls.
      {:ok, log} = faulty_log(directory, max_bytes: 1)
      {:ok, log, 0, 0} = Log.append(log, [rec("a")])
      FaultySegmentStore.fail(directory, :seal, {:error, :eio})

      assert Log.sync(log) == {:error, :eio}
      assert Log.roll(log) == {:error, :eio}
    end

    test "seal/1 answers the error from sealing the segment file", %{tmp_dir: directory} do
      {:ok, log} = faulty_log(directory)
      log = append_sync(log, rec("a"))
      FaultySegmentStore.fail(directory, :seal, {:error, :eio})

      assert Log.seal(log) == {:error, :eio}
      refute File.exists?(Log.seal_marker_path(directory))
    end

    test "seal/1 answers the error from writing the log's own marker", %{tmp_dir: directory} do
      {:ok, log} = open(directory)
      log = append_sync(log, rec("a"))
      # A directory where the marker file has to go: the only write here that belongs to the log itself.
      File.mkdir_p!(Log.seal_marker_path(directory))

      assert Log.seal(log) == {:error, :eisdir}
    end

    test "recover/2 answers the error when the store cannot recover the last segment", %{tmp_dir: directory} do
      {:ok, log} = open(directory)
      log = append_sync(log, rec("a"))
      :ok = Log.close(log)
      on_exit(fn -> FaultySegmentStore.clear(directory) end)
      FaultySegmentStore.fail(directory, :recover, {:error, :eio})

      assert Log.recover(directory, store: FaultySegmentStore) == {:error, :eio}
    end
  end

  describe "segment naming" do
    test "segment files are named by zero-padded base offset", %{tmp_dir: directory} do
      {:ok, log} = Log.open(directory)
      log = append_sync(log, rec("x"))
      assert File.exists?(Path.join(directory, "00000000000000000000.log"))
      # sanity: Segment derives the same path
      segment = Segment.new("00000000000000000000", directory, base_offset: 0)
      assert File.exists?(Segment.path(segment))
      :ok = Log.close(log)
    end
  end

  describe "a segment file already on disk where the log is about to create one" do
    # A node that dies between creating a segment file and flushing a record into it comes back with an empty
    # active file. A fence then seals the copy, and repair writes into it again (`follow/4` writes into sealed
    # logs). Sealing the empty FILE left its name taken while `next_offset` still pointed at it, so the next
    # append tried to create the same file and failed.

    defp log_path(directory, base_offset), do: SegmentFiles.path(directory, SegmentFiles.id(base_offset), :log)

    defp sidecar_path(directory, base_offset, kind),
      do: SegmentFiles.path(directory, SegmentFiles.id(base_offset), kind)

    defp touch_segment!(directory, base_offset) do
      File.mkdir_p!(directory)
      File.touch!(log_path(directory, base_offset))
    end

    # An empty file sealed straight through the store: what a binary from before this fix leaves behind.
    defp sealed_empty_segment!(directory, base_offset) do
      {:ok, handle} = ElixirStore.open(directory, SegmentFiles.id(base_offset), base_offset: base_offset)
      {:ok, sealed} = ElixirStore.seal(handle)
      :ok = ElixirStore.close(sealed)
    end

    # Two records, the FIRST one's payload flipped: a bad frame followed by a good one is rot, not a torn write,
    # and recovery keeps it, reads nothing before it, and refuses to write past it.
    defp rotted_first_frame!(directory) do
      {:ok, log} = Log.open(directory)
      log = append_sync(log, rec(String.duplicate("x", 200)))
      log = append_sync(log, rec("second"))
      :ok = Log.close(log)
      path = log_path(directory, 0)
      <<head::binary-size(12), byte, tail::binary>> = File.read!(path)
      File.write!(path, <<head::binary, Bitwise.bxor(byte, 0xFF), tail::binary>>)
    end

    # A collision at base 0 whose reopen answers `handle`, standing in for a file that changed between the size
    # check and the reopen.
    defp collision_reopening_as(directory, handle) do
      touch_segment!(directory, 0)
      {:ok, log} = faulty_log(directory)
      FaultySegmentStore.fail(directory, :recover, {:ok, handle})
      log
    end

    defp values_from(log, offset) do
      {:ok, records} = Log.read(log, offset, 100)
      Enum.map(records, & &1.value)
    end

    test "a recovered empty active file sealed by the fence takes the next append", %{tmp_dir: directory} do
      touch_segment!(directory, 7)

      {:ok, log} = Log.recover(directory)
      assert log.next_offset == 7
      {:ok, log} = Log.seal(log)

      assert {:ok, log, 7, 7} = Log.append(log, [rec("a")])
      {:ok, log} = Log.sync(log)
      assert values_from(log, 7) == ["a"]
      :ok = Log.close(log)
    end

    test "the same holds when recovery dropped a torn first frame", %{tmp_dir: directory} do
      {:ok, log} = Log.open(directory)
      log = append_sync(log, rec(String.duplicate("x", 200)))
      :ok = Log.close(log)
      path = log_path(directory, 0)
      {:ok, file_descriptor} = :file.open(path, [:read, :write, :raw, :binary])
      {:ok, _position} = :file.position(file_descriptor, File.stat!(path).size - 3)
      :ok = :file.truncate(file_descriptor)
      :ok = :file.close(file_descriptor)

      {:ok, log} = Log.recover(directory)
      assert %{reason: :incomplete} = log.integrity
      assert log.next_offset == 0
      {:ok, log} = Log.seal(log)
      # Closed unsealed by the roll, not sealed and taken over later: the file never carried a marker.
      refute File.exists?(sidecar_path(directory, 0, :seal_marker))
      assert log.sealed_base_offsets == []

      assert {:ok, log, 0, 0} = Log.append(log, [rec("a")])
      {:ok, log} = Log.sync(log)
      assert values_from(log, 0) == ["a"]
      :ok = Log.close(log)
    end

    test "rolling an active file that holds no record closes it unsealed and gives its room back",
         %{tmp_dir: directory} do
      File.mkdir_p!(directory)
      File.write!(log_path(directory, 0), :binary.copy(<<0>>, 4096))
      {:ok, log} = Log.recover(directory, prealloc_bytes: 4096)

      assert {:ok, rolled} = Log.roll(log)
      assert %Log{active: nil, active_base_offset: nil, sealed_base_offsets: [], next_offset: 0} = rolled
      refute File.exists?(sidecar_path(directory, 0, :seal_marker))
      assert File.stat!(log_path(directory, 0)).size == 0

      assert {:ok, %Log{active_base_offset: 0, next_offset: 0}} = Log.recover(directory)
    end

    test "blank room the store did not allocate is cut too, so the next append takes the file over",
         %{tmp_dir: directory} do
      # A file preallocated before a restart that turned preallocation off: the store's close leaves room it did
      # not allocate, and a file with bytes in it is not taken over.
      File.mkdir_p!(directory)
      File.write!(log_path(directory, 0), :binary.copy(<<0>>, 4096))
      {:ok, log} = Log.recover(directory)
      {:ok, log} = Log.seal(log)
      assert File.stat!(log_path(directory, 0)).size == 0

      assert {:ok, log, 0, 0} = Log.append(log, [rec("a")])
      {:ok, log} = Log.sync(log)
      assert values_from(log, 0) == ["a"]
      :ok = Log.close(log)
    end

    test "a cut that fails fails the roll, as a seal that cannot trim does", %{tmp_dir: directory} do
      File.mkdir_p!(directory)
      File.write!(log_path(directory, 0), :binary.copy(<<0>>, 4096))
      {:ok, log} = Log.recover(directory)
      StorageFaults.make_unreadable!(log_path(directory, 0))

      assert Log.roll(log) == {:error, :eacces}
    end

    test "an empty active file past its age does not seal on sync", %{tmp_dir: directory} do
      touch_segment!(directory, 0)
      {:ok, log} = Log.recover(directory, max_age_ms: 1, created_at: 0)

      assert {:ok, synced} = Log.sync(log)
      assert synced.active == nil
      refute File.exists?(sidecar_path(directory, 0, :seal_marker))

      assert {:ok, synced, 0, 0} = Log.append(synced, [rec("a")])
      :ok = Log.close(synced)
    end

    test "an empty active file whose damaged tail was kept still refuses to roll", %{tmp_dir: directory} do
      rotted_first_frame!(directory)

      {:ok, log} = Log.recover(directory)
      assert log.next_offset == 0
      assert %{reason: reason} = log.integrity
      assert reason != :incomplete

      assert Log.roll(log) == {:error, :damaged_tail}
      :ok = Log.close(log)
    end

    test "an empty file sealed by an older binary is unsealed in place and written", %{tmp_dir: directory} do
      sealed_empty_segment!(directory, 3)
      assert File.exists?(sidecar_path(directory, 3, :seal_marker))

      {:ok, log} = Log.recover(directory)
      assert %Log{active: nil, sealed_base_offsets: [3], next_offset: 3} = log

      assert {:ok, log, 3, 3} = Log.append(log, [rec("a")])
      assert log.sealed_base_offsets == []
      assert log.active_base_offset == 3
      assert File.exists?(log_path(directory, 3))

      for kind <- [:seal_marker, :manifest, :index] do
        refute File.exists?(sidecar_path(directory, 3, kind)), "#{kind} survived"
      end

      {:ok, log} = Log.sync(log)
      # One entry for the file, not two: a duplicated base would read the range twice or not at all.
      assert values_from(log, 3) == ["a"]
      assert Log.read(log, 4, 10) == :eof
      :ok = Log.close(log)

      assert {:ok, %Log{next_offset: 4}} = Log.recover(directory)
    end

    test "a stale log over an empty leftover file adopts it", %{tmp_dir: directory} do
      {:ok, log} = Log.open(directory)
      touch_segment!(directory, 0)

      assert {:ok, log, 0, 0} = Log.append(log, [rec("a")])
      {:ok, log} = Log.sync(log)
      assert values_from(log, 0) == ["a"]
      :ok = Log.close(log)
    end

    test "an append after one that failed on the segment it opened lands in that segment", %{tmp_dir: directory} do
      # Preallocated, the production default: closing the failed segment gives its room back, so the file
      # it leaves is empty and is adopted rather than refused.
      {:ok, log} = faulty_log(directory, prealloc_bytes: 65_536)
      FaultySegmentStore.fail(directory, :append, {:error, :enospc})
      assert Log.append(log, [rec("a")]) == {:error, :enospc}
      FaultySegmentStore.clear(directory)

      assert {:ok, log, 0, 0} = Log.append(log, [rec("b")])
      {:ok, log} = Log.sync(log)
      assert values_from(log, 0) == ["b"]
      :ok = Log.close(log)
    end

    test "an empty file whose manifest counts records is refused and left alone", %{tmp_dir: directory} do
      {:ok, log} = Log.open(directory)
      log = append_sync(log, rec("a"))
      {:ok, log} = Log.roll(log)
      File.write!(log_path(directory, 0), "")

      {:ok, recovered} = Log.recover(directory)
      assert recovered.next_offset == 0

      assert Log.append(recovered, [rec("b")]) ==
               {:error, {:segment_file_exists, %{base_offset: 0, bytes: 0, sealed?: true}}}

      assert File.exists?(sidecar_path(directory, 0, :manifest))
      assert File.exists?(sidecar_path(directory, 0, :seal_marker))
      :ok = Log.close(log)
    end

    test "an empty file whose manifest cannot be read is refused and left alone", %{tmp_dir: directory} do
      sealed_empty_segment!(directory, 0)
      File.write!(sidecar_path(directory, 0, :manifest), "not a manifest")
      {:ok, log} = Log.recover(directory)

      assert Log.append(log, [rec("a")]) ==
               {:error, {:segment_file_exists, %{base_offset: 0, bytes: 0, sealed?: true}}}

      assert File.exists?(sidecar_path(directory, 0, :seal_marker))
    end

    test "a seal marker that cannot be removed answers the error and keeps the file", %{tmp_dir: directory} do
      sealed_empty_segment!(directory, 0)
      {:ok, log} = Log.recover(directory)
      StorageFaults.make_unremovable!(directory)

      assert Log.append(log, [rec("a")]) == {:error, :eacces}
      assert File.exists?(log_path(directory, 0))
      assert File.exists?(sidecar_path(directory, 0, :seal_marker))
    end

    test "a reopen that fails answers the store's error", %{tmp_dir: directory} do
      touch_segment!(directory, 0)
      {:ok, log} = faulty_log(directory)
      FaultySegmentStore.fail(directory, :recover, {:error, :eio})

      assert Log.append(log, [rec("a")]) == {:error, :eio}
    end

    test "a reopened file that is not empty after all is closed and refused", %{tmp_dir: directory} do
      # The size said empty and the reopen found a record: something wrote it in between. Adopting that handle
      # would append over a record this log never accounted for.
      other = Path.join(directory, "other")
      {:ok, writer} = Log.open(other)
      writer = append_sync(writer, rec("x"))
      :ok = Log.close(writer)
      {:ok, populated} = ElixirStore.recover(other, SegmentFiles.id(0), base_offset: 0)
      log = collision_reopening_as(directory, populated)

      assert Log.append(log, [rec("a")]) ==
               {:error, {:segment_file_exists, %{base_offset: 0, bytes: 0, sealed?: false}}}
    end

    test "a reopened file the store reports damaged is closed and refused", %{tmp_dir: directory} do
      other = Path.join(directory, "other")
      rotted_first_frame!(other)
      {:ok, rotted} = ElixirStore.recover(other, SegmentFiles.id(0), base_offset: 0)
      assert ElixirStore.next_offset(rotted) == 0
      assert ElixirStore.integrity(rotted) != :ok
      log = collision_reopening_as(directory, rotted)

      assert Log.append(log, [rec("a")]) ==
               {:error, {:segment_file_exists, %{base_offset: 0, bytes: 0, sealed?: false}}}
    end

    test "a reopened file the store reports sealed is closed and refused", %{tmp_dir: directory} do
      other = Path.join(directory, "other")
      sealed_empty_segment!(other, 0)
      {:ok, sealed} = ElixirStore.recover(other, SegmentFiles.id(0), base_offset: 0)
      assert ElixirStore.sealed?(sealed)
      assert ElixirStore.integrity(sealed) == :ok
      log = collision_reopening_as(directory, sealed)

      assert Log.append(log, [rec("a")]) ==
               {:error, {:segment_file_exists, %{base_offset: 0, bytes: 0, sealed?: false}}}
    end

    test "a populated file is refused with what the disk holds", %{tmp_dir: directory} do
      {:ok, writer} = Log.open(directory)
      writer = append_sync(writer, rec("a"))
      :ok = Log.close(writer)
      {:ok, stale} = Log.open(directory)

      assert {:error, {:segment_file_exists, %{base_offset: 0, bytes: bytes, sealed?: false}}} =
               Log.append(stale, [rec("b")])

      assert bytes > 0
    end

    test "a store that says the file exists when the disk says it does not is refused", %{tmp_dir: directory} do
      {:ok, log} = faulty_log(directory)
      FaultySegmentStore.fail(directory, :open, {:error, :already_exists})

      assert Log.append(log, [rec("a")]) ==
               {:error, {:segment_file_exists, %{base_offset: 0, bytes: :unknown, sealed?: false}}}
    end
  end
end
