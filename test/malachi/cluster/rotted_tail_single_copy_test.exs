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

  alias Malachi.Broker
  alias Malachi.Broker.Skip
  alias Malachi.Cluster.HealCoordinator
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Cluster.Scrubber
  alias Malachi.Log.Manifest
  alias Malachi.Metadata
  alias Malachi.Storage.Layout
  alias Malachi.Test.FaultySegmentStore
  alias Malachi.Test.RottedCopy
  alias Malachi.Test.SegmentBytes
  alias Malachi.Test.SegmentFilesHelper
  alias Malachi.Test.TmpDir

  import Malachi.Test.RottedCopy, only: [records: 1, start_server: 2, flip_byte: 2]

  defp rotted_single_copy(damaged, server_opts \\ []), do: RottedCopy.single(damaged, server_opts)

  defp metadata_store(metadata) do
    {:ok, agent} = start_supervised({Agent, fn -> metadata end}, id: {:meta, System.unique_integer([:positive])})
    source = fn -> Agent.get(agent, & &1) end
    apply = fn command -> Agent.update(agent, fn meta -> elem(Metadata.apply(meta, command), 0) end) end
    {source, apply}
  end

  defp coordinator(name, source, apply, opts \\ []) do
    start_supervised!(
      {HealCoordinator,
       Keyword.merge(
         [
           interval: 60_000,
           replication_factor: 1,
           live_brokers: fn -> [name] end,
           metadata_source: source,
           apply_command: apply,
           probe_timeout: 500
         ],
         opts
       )}
    )
  end

  # Passes until `done?` holds of the control plane: measuring and releasing run outside the replication server's
  # loop, so a pass that finds them running asks again on the next.
  defp heal_until(coordinator, source, done?) do
    Enum.reduce_while(1..50, "", fn _pass, logged ->
      logged = logged <> capture_log(fn -> HealCoordinator.heal_now(coordinator) end)

      if done?.(source.()) do
        {:halt, {:done, logged}}
      else
        Process.sleep(20)
        {:cont, logged}
      end
    end)
    |> case do
      {:done, logged} -> logged
      _never -> flunk("the heal pass never got there")
    end
  end

  # A producer's write after the restart, refused by the damaged tail, which latches the copy: what the heal pass
  # finds through its failure probe.
  defp produce_refused(name, segment_id) do
    capture_log(fn ->
      assert {:error, {:storage, :damaged_tail}} =
               ReplicationServer.replicate(name, segment_id, [name], 5, records(["f"]))
    end)
  end

  test "the heal pass seals the segment above every acknowledged offset, so the range takes writes again" do
    {name, metadata, segment_id, _log_file, _directory} = rotted_single_copy(2)
    {source, apply} = metadata_store(metadata)
    coordinator = coordinator(name, source, apply)
    produce_refused(name, segment_id)

    test_pid = self()
    handler = "sealed-with-loss-#{inspect(segment_id)}-#{System.unique_integer()}"

    :telemetry.attach(
      handler,
      [:malachi, :storage, :sealed_with_loss],
      fn _event, measurements, %{segment: segment}, _config ->
        send(test_pid, {:sealed_with_loss, segment, measurements})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)

    log = heal_until(coordinator, source, &(Metadata.get_segment(&1, segment_id).state == :sealed))
    capture_log(fn -> HealCoordinator.heal_now(coordinator) end)

    # Counted once, from the seal the control plane recorded, however many passes follow it.
    assert_received {:sealed_with_loss, ^segment_id, %{count: 1, exact: 1, ceiling: 0}}
    refute_received {:sealed_with_loss, ^segment_id, _measurements}

    sealed = Metadata.get_segment(source.(), segment_id)
    assert sealed.length == 5
    assert Metadata.lost(sealed) == [{2, 1, :exact}]
    assert log =~ "sealing single-copy segment"
  end

  test "the heal pass releases the sealed copy, which then serves both sides of its hole and refuses nothing" do
    {name, metadata, segment_id, _log_file, _directory} = rotted_single_copy(2)
    {source, apply} = metadata_store(metadata)
    coordinator = coordinator(name, source, apply)
    produce_refused(name, segment_id)
    heal_until(coordinator, source, &(Metadata.get_segment(&1, segment_id).state == :sealed))

    heal_until(coordinator, source, fn _metadata ->
      ReplicationServer.failed_segments(name, [segment_id]) == {:ok, MapSet.new()}
    end)

    assert {:ok, before} = ReplicationServer.read(name, segment_id, 0, 100)
    assert Enum.map(before, & &1.value) == ~w(a b)
    assert {:ok, past} = ReplicationServer.read(name, segment_id, 3, 100)
    assert Enum.map(past, & &1.value) == ~w(d e)
  end

  test "a copy with rot inside a frame that no seal declared serves only up to the damage" do
    # Nothing says the damaged frame is a hole to step over rather than the end, so past the damage the copy
    # answers :eof, which a broker reading a sealed segment turns into `:sealed_segment_unreadable`.
    {name, _metadata, segment_id, _log_file, _directory} = rotted_single_copy(2)

    assert {:ok, served} = ReplicationServer.read(name, segment_id, 0, 100)
    assert Enum.map(served, & &1.value) == ~w(a b)
    assert ReplicationServer.read(name, segment_id, 3, 100) == :eof
  end

  # The copy of `rotted_single_copy(2)` released, with its segment sealed with what it lost.
  defp released_single_copy, do: elem(RottedCopy.released(), 0)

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

  # Polls `call` until it answers something other than what it answers while the work runs.
  defp settled(call, waiting) do
    Enum.reduce_while(1..200, nil, fn _try, _last ->
      case call.() do
        ^waiting ->
          Process.sleep(10)
          {:cont, nil}

        answer ->
          {:halt, answer}
      end
    end) || flunk("the work never finished")
  end

  # Waits until the server runs no measurement or release.
  defp drain(name) do
    settled(fn -> if :sys.get_state(name).damaged_work.running, do: :running, else: :idle end, :running)
  end

  describe "measuring a damaged copy" do
    test "a copy with no latch is not measured" do
      {name, _metadata, segment_id, _log_file, _directory} = rotted_single_copy(2)

      assert ReplicationServer.measure_damaged(name, segment_id) == {:error, :not_damaged}
    end

    test "runs outside the loop, then answers the measurement until the files change" do
      {name, _metadata, segment_id, log_file, _directory} = rotted_single_copy(2)
      produce_refused(name, segment_id)

      assert ReplicationServer.measure_damaged(name, segment_id) == :measuring
      assert {:ok, measured} = settled(fn -> ReplicationServer.measure_damaged(name, segment_id) end, :measuring)
      assert %{end_offset: 5, holes: [{2, 1, :exact}]} = measured
      assert ReplicationServer.measure_damaged(name, segment_id) == {:ok, measured}

      # Bytes appended behind the server's back make it another copy, measured again.
      File.write!(log_file, <<0, 0, 0>>, [:append])
      assert ReplicationServer.measure_damaged(name, segment_id) == :measuring
    end

    test "a server that stops takes the work with it" do
      {name, _metadata, segment_id, log_file, _directory} = rotted_single_copy(2, store: FaultySegmentStore)
      directory = Path.dirname(log_file)
      on_exit(fn -> FaultySegmentStore.clear(directory) end)
      produce_refused(name, segment_id)
      FaultySegmentStore.fail(directory, :measure, {:delay, 60_000, :run})

      # The link must exist when the call answers, made by the server as it spawns the worker, not by the
      # worker once it runs: a server stopped in between would leave the work running. The server's own trace
      # says which came first, whatever the schedulers do.
      server = Process.whereis(name)
      1 = :erlang.trace(server, true, [:procs, :send])
      assert ReplicationServer.measure_damaged(name, segment_id) == :measuring
      events = traced_until_answered(server)
      :erlang.trace(server, false, [:procs, :send])

      assert [worker] = for({:trace, ^server, :link, pid} <- events, do: pid)

      monitor = Process.monitor(worker)
      :ok = stop_supervised(name)
      assert_receive {:DOWN, ^monitor, :process, ^worker, _reason}, 1_000
    end

    # What the server did up to its answer, in order: one process's trace arrives in the order it happened.
    # The answer goes to the call's alias, not to the caller's pid, so it is told by what it says.
    defp traced_until_answered(server, events \\ []) do
      receive do
        {:trace, ^server, :send, {_tag, :measuring}, _alias} = event -> Enum.reverse([event | events])
        {:trace, ^server, _kind, _what} = event -> traced_until_answered(server, [event | events])
        {:trace, ^server, _kind, _what, _to} = event -> traced_until_answered(server, [event | events])
      after
        1_000 -> flunk("the server never answered: #{inspect(Enum.reverse(events))}")
      end
    end

    defp await_work_ended(_server, 0), do: flunk("the work never ended")

    defp await_work_ended(server, tries) do
      if :sys.get_state(server).damaged_work.running != nil do
        Process.sleep(10)
        await_work_ended(server, tries - 1)
      end
    end

    test "a crash in the work reaches the server as a message, never as an exit" do
      {name, _metadata, segment_id, log_file, _directory} = rotted_single_copy(2, store: FaultySegmentStore)
      directory = Path.dirname(log_file)
      on_exit(fn -> FaultySegmentStore.clear(directory) end)
      produce_refused(name, segment_id)
      FaultySegmentStore.fail(directory, :measure, :not_a_measurement)

      server = Process.whereis(name)

      capture_log(fn ->
        assert ReplicationServer.measure_damaged(name, segment_id) == :measuring
        # The crash may come before any call returns, so what is waited for is the server recording that the work
        # ended, never the worker itself.
        await_work_ended(server, 500)

        # Answered by the server that started it, which asks again on the next call.
        assert ReplicationServer.measure_damaged(name, segment_id) == :measuring
      end)

      assert Process.whereis(name) == server
    end

    test "a device that fails the measurement is logged and measured again on the next call" do
      {name, _metadata, segment_id, log_file, _directory} = rotted_single_copy(2, store: FaultySegmentStore)
      directory = Path.dirname(log_file)
      on_exit(fn -> FaultySegmentStore.clear(directory) end)
      produce_refused(name, segment_id)
      FaultySegmentStore.fail(directory, :measure, {:error, :eio})

      log =
        capture_log(fn ->
          assert ReplicationServer.measure_damaged(name, segment_id) == :measuring
          drain(name)
        end)

      assert log =~ "measuring segment"
      assert ReplicationServer.measure_damaged(name, segment_id) == :measuring
    end
  end

  describe "releasing a damaged copy" do
    # The copy of `rotted_single_copy/2`, latched by a refused write, and the seal the control plane would record.
    defp latched_copy(opts \\ []) do
      {name, metadata, segment_id, log_file, directory} = rotted_single_copy(2, opts)
      produce_refused(name, segment_id)
      {name, metadata, segment_id, log_file, directory}
    end

    defp release(name, segment_id, lost, end_offset) do
      settled(fn -> ReplicationServer.release_damaged(name, segment_id, lost, end_offset) end, :releasing)
    end

    test "clears the latch and serves both sides of the hole, also after a restart" do
      {name, _metadata, segment_id, _log_file, directory} = latched_copy()

      assert release(name, segment_id, [{2, 1, :exact}], 5) == :ok
      assert ReplicationServer.failed_segments(name, [segment_id]) == {:ok, MapSet.new()}
      assert ReplicationServer.release_damaged(name, segment_id, [{2, 1, :exact}], 5) == :ok

      :ok = stop_supervised(name)
      start_server(name, directory)

      assert ReplicationServer.release_damaged(name, segment_id, [{2, 1, :exact}], 5) == :ok
      assert ReplicationServer.failed_segments(name, [segment_id]) == {:ok, MapSet.new()}
      assert {:ok, served} = ReplicationServer.read(name, segment_id, 0, 100)
      assert Enum.map(served, & &1.value) == ~w(a b)
      assert {:ok, past} = ReplicationServer.read(name, segment_id, 2, 100)
      assert Enum.map(past, & &1.value) == ~w(d e)
    end

    test "a restart before the release forgets the latch, and the release still finds the damage" do
      {name, _metadata, segment_id, _log_file, directory} = latched_copy()
      :ok = stop_supervised(name)
      start_server(name, directory)

      assert ReplicationServer.release_damaged(name, segment_id, [{2, 1, :exact}], 5) == :releasing
      assert release(name, segment_id, [{2, 1, :exact}], 5) == :ok
      assert {:ok, past} = ReplicationServer.read(name, segment_id, 3, 100)
      assert Enum.map(past, & &1.value) == ~w(d e)
    end

    test "a crash after the file markers and before the manifest is released again after a restart" do
      {name, _metadata, segment_id, log_file, directory} = latched_copy()
      # What a release that died between its first and second step leaves: the file sealed, nothing declared.
      File.touch!(Path.rootname(log_file) <> ".sealed")
      :ok = stop_supervised(name)
      start_server(name, directory)

      assert release(name, segment_id, [{2, 1, :exact}], 5) == :ok
      assert {:ok, past} = ReplicationServer.read(name, segment_id, 3, 100)
      assert Enum.map(past, & &1.value) == ~w(d e)
    end

    test "a copy of a segment with no files here has nothing to release" do
      name = :"empty_#{System.unique_integer([:positive])}"
      directory = TmpDir.path("malachi_release_empty")
      on_exit(fn -> File.rm_rf!(directory) end)
      start_server(name, directory)

      assert ReplicationServer.release_damaged(name, {{"events", 0}, 0}, [{2, 1, :exact}], 5) == :ok
    end

    test "files that disagree with the seal are refused, said once, and not measured again" do
      {name, _metadata, segment_id, log_file, _directory} = latched_copy()

      for {lost, end_offset, refusal} <- [
            {[{3, 1, :exact}], 5, :undeclared_damage},
            {[{2, 1, :exact}], 4, :end_past_seal}
          ] do
        log = capture_log(fn -> assert release(name, segment_id, lost, end_offset) == {:error, refusal} end)
        assert log =~ "was not released"

        log =
          capture_log(fn ->
            assert ReplicationServer.release_damaged(name, segment_id, lost, end_offset) == {:error, refusal}
          end)

        refute log =~ "was not released"
      end

      refute File.exists?(Path.rootname(log_file) <> ".sealed")
      assert ReplicationServer.failed_segment_reasons(name, [segment_id]) == {:ok, %{segment_id => :damaged_tail}}

      # Deleting the copy forgets what it was answered.
      assert :ok = ReplicationServer.delete(name, segment_id)
      assert ReplicationServer.release_damaged(name, segment_id, [{3, 1, :exact}], 5) == :ok
    end

    test "a server that does not answer is unreachable" do
      name = :"gone_#{System.unique_integer([:positive])}"

      assert ReplicationServer.measure_damaged(name, {{"events", 0}, 0}) == {:error, :unreachable}
      assert ReplicationServer.release_damaged(name, {{"events", 0}, 0}, [{2, 1, :exact}], 5) == {:error, :unreachable}
    end

    test "a copy with no latch that cannot be opened answers why, and is not released" do
      {name, _metadata, segment_id, log_file, _directory} = rotted_single_copy(2, store: FaultySegmentStore)
      directory = Path.dirname(log_file)
      on_exit(fn -> FaultySegmentStore.clear(directory) end)
      FaultySegmentStore.fail(directory, :recover, {:error, :eio})

      capture_log(fn ->
        assert {:error, {:storage, :eio}} = ReplicationServer.release_damaged(name, segment_id, [{2, 1, :exact}], 5)
      end)
    end

    test "a latched copy whose directory is gone is measured as a device failure, and not kept" do
      name = :"no_dir_#{System.unique_integer([:positive])}"
      directory = TmpDir.path("malachi_measure_no_dir")
      on_exit(fn -> File.rm_rf!(directory) end)
      start_server(name, directory)
      segment_id = {{"events", 0}, 0}
      capture_log(fn -> :ok = GenServer.call(name, {:fail_copy, segment_id, :damaged_tail}) end)

      log =
        capture_log(fn ->
          assert ReplicationServer.measure_damaged(name, segment_id) == :measuring
          drain(name)
        end)

      assert log =~ "measuring segment"
      assert ReplicationServer.measure_damaged(name, segment_id) == :measuring
    end

    test "a device that fails the release latches the copy for that failure" do
      {name, _metadata, segment_id, log_file, _directory} = latched_copy(store: FaultySegmentStore)
      directory = Path.dirname(log_file)
      on_exit(fn -> FaultySegmentStore.clear(directory) end)
      FaultySegmentStore.fail(directory, :rebuild_index, {:error, :eio})

      capture_log(fn ->
        assert release(name, segment_id, [{2, 1, :exact}], 5) == {:error, {:storage, :eio}}
      end)

      assert ReplicationServer.failed_segment_reasons(name, [segment_id]) == {:ok, %{segment_id => :eio}}
    end

    test "a release that crashes keeps nothing and leaves the latch as it was" do
      {name, _metadata, segment_id, _log_file, _directory} = latched_copy()

      log =
        capture_log(fn ->
          assert ReplicationServer.release_damaged(name, segment_id, :not_a_list, 5) == :releasing
          drain(name)
        end)

      assert log =~ "crashed"
      assert ReplicationServer.failed_segment_reasons(name, [segment_id]) == {:ok, %{segment_id => :damaged_tail}}
      assert release(name, segment_id, [{2, 1, :exact}], 5) == :ok
    end

    test "a copy deleted while its release runs is not latched by what the release finds" do
      {name, _metadata, segment_id, _log_file, _directory} = latched_copy()

      assert ReplicationServer.release_damaged(name, segment_id, [{2, 1, :exact}], 5) == :releasing
      assert :ok = ReplicationServer.delete(name, segment_id)
      drain(name)

      assert ReplicationServer.failed_segments(name, [segment_id]) == {:ok, MapSet.new()}
      assert ReplicationServer.release_damaged(name, segment_id, [{2, 1, :exact}], 5) == :ok
    end

    test "a copy latched for a failing disk is not released" do
      {name, _metadata, segment_id, _log_file, _directory} = rotted_single_copy(2)
      capture_log(fn -> :ok = GenServer.call(name, {:fail_copy, segment_id, :eio}) end)

      assert ReplicationServer.release_damaged(name, segment_id, [{2, 1, :exact}], 5) == {:error, {:storage, :eio}}
      assert ReplicationServer.measure_damaged(name, segment_id) == {:error, :not_damaged}
    end
  end

  describe "the heal pass" do
    test "resumes a release a restart cut short, with the control plane already sealed" do
      {name, metadata, segment_id, _log_file, directory} = rotted_single_copy(2)
      {source, apply} = metadata_store(metadata)
      coordinator = coordinator(name, source, apply)
      produce_refused(name, segment_id)
      heal_until(coordinator, source, &(Metadata.get_segment(&1, segment_id).state == :sealed))

      :ok = stop_supervised(name)
      start_server(name, directory)

      heal_until(coordinator, source, fn _metadata ->
        match?({:ok, [_ | _]}, ReplicationServer.read(name, segment_id, 3, 100))
      end)

      assert {:ok, past} = ReplicationServer.read(name, segment_id, 3, 100)
      assert Enum.map(past, & &1.value) == ~w(d e)
    end

    test "resumes a release with the replication raised since, and the new replica gets both sides of the hole" do
      {name, metadata, segment_id, _log_file, directory} = rotted_single_copy(2)
      {source, apply} = metadata_store(metadata)
      coordinator = coordinator(name, source, apply)
      produce_refused(name, segment_id)
      heal_until(coordinator, source, &(Metadata.get_segment(&1, segment_id).state == :sealed))
      :ok = stop_supervised(HealCoordinator)

      # The release a restart cut short is resumed by a pass that now wants a second replica too.
      :ok = stop_supervised(name)
      start_server(name, directory)
      target = :"raised_#{System.unique_integer([:positive])}"
      target_directory = TmpDir.path("malachi_raised")
      on_exit(fn -> File.rm_rf!(target_directory) end)
      start_server(target, target_directory)
      raised = coordinator(name, source, apply, replication_factor: 2, live_brokers: fn -> [name, target] end)

      heal_until(raised, source, &(Metadata.get_segment(&1, segment_id).replica_set == [name, target]))

      for replica <- [name, target] do
        assert {:ok, before} = ReplicationServer.read(replica, segment_id, 0, 100)
        assert Enum.map(before, & &1.value) == ~w(a b)
        assert {:ok, past} = ReplicationServer.read(replica, segment_id, 3, 100)
        assert Enum.map(past, & &1.value) == ~w(d e)
      end
    end

    test "never measures a copy latched for a failing disk" do
      {name, metadata, segment_id, _log_file, _directory} = rotted_single_copy(2)
      capture_log(fn -> :ok = GenServer.call(name, {:fail_copy, segment_id, :eio}) end)
      {source, apply} = metadata_store(metadata)
      coordinator = coordinator(name, source, apply)

      for _pass <- 1..3, do: capture_log(fn -> HealCoordinator.heal_now(coordinator) end)

      assert Metadata.get_segment(source.(), segment_id).state == :active
    end

    test "a measurement it cannot seal on is logged once, and the segment stays active" do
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
           failed_state: fn _replica, segment_ids -> MapSet.new(segment_ids) end,
           damaged_reasons: fn _replica, segment_ids -> Map.new(segment_ids, &{&1, :damaged_tail}) end,
           measure_damaged: fn _replica, _segment_id ->
             {:ok, %{end_offset: 5, holes: [], files: [%{base_offset: 0, logical_bytes: 1, stored_bytes: 1}]}}
           end}
        )

      first = capture_log(fn -> HealCoordinator.heal_now(coordinator) end)
      second = capture_log(fn -> HealCoordinator.heal_now(coordinator) end)

      assert first =~ "was not sealed (:nothing_lost)"
      refute second =~ "was not sealed"
      assert Metadata.get_segment(source.(), segment_id).state == :active
    end
  end

  describe "end to end on a single node" do
    # The broker over a real replication server: what a producer and a consumer see, not only the control plane.
    defp replicate(ref, segment_id, replica_set, base, records, format),
      do: ReplicationServer.replicate(ref, segment_id, replica_set, base, records, format)

    defp read(ref, segment_id, offset, max), do: ReplicationServer.read(ref, segment_id, offset, max)

    defp produce(broker, value), do: Broker.produce(Agent.get(broker, & &1), "events", records([value]), &replicate/6)

    defp produce!(broker, value) do
      Agent.update(broker, fn state ->
        {state, {:ok, _placements}} = Broker.produce(state, "events", records([value]), &replicate/6)
        state
      end)
    end

    # Pages from the start until a page comes back empty, as a consumer does.
    defp consume(broker, range_id), do: consume(Agent.get(broker, & &1), range_id, :start, {[], []})

    defp consume(state, range_id, cursor, {values, skips}) do
      case Broker.read_consume(state, range_id, cursor, 100, &read/4) do
        {:ok, [], _next, page_skips} ->
          {Enum.reverse(values), skips ++ page_skips}

        {:ok, page, next, page_skips} ->
          consume(state, range_id, next, {Enum.reverse(Enum.map(page, & &1.value)) ++ values, skips ++ page_skips})
      end
    end

    test "a rotted tail is sealed past every acknowledged offset, writes move on, and reads cross the hole" do
      name = :"e2e_#{System.unique_integer([:positive])}"
      directory = TmpDir.path("malachi_rot_e2e")
      on_exit(fn -> File.rm_rf!(directory) end)
      start_server(name, directory)

      {:ok, opened} = Broker.open(brokers: [name])
      {opened, {:ok, range_id}} = Broker.create_topic(opened, "events", 4)
      broker = start_supervised!({Agent, fn -> opened end}, id: :e2e_broker)
      Enum.each(~w(a b c d e), &produce!(broker, &1))

      [segment] = Metadata.segments_of_range(Broker.metadata(Agent.get(broker, & &1)), range_id)
      :ok = stop_supervised(name)
      [log_file] = SegmentFilesHelper.log_files(Layout.segment_directory(directory, segment.id))
      position = log_file |> File.read!() |> SegmentBytes.frame_starts(:record) |> Enum.at(2)
      :ok = flip_byte(log_file, position + 20)
      start_server(name, directory)

      # The producer's next write is refused by the damaged tail, which is what latches the copy.
      capture_log(fn -> assert {_state, {:error, {:storage, :damaged_tail}}} = produce(broker, "f") end)

      source = fn -> Broker.metadata(Agent.get(broker, & &1)) end
      apply = fn command -> Agent.update(broker, &Broker.apply_heal(&1, [command])) end
      coordinator = coordinator(name, source, apply)

      heal_until(coordinator, source, fn metadata ->
        Metadata.get_segment(metadata, segment.id).state == :sealed and
          match?({:ok, [_ | _]}, read(name, segment.id, 3, 10))
      end)

      assert Metadata.lost(Metadata.get_segment(source.(), segment.id)) == [{2, 1, :exact}]
      produce!(broker, "g")

      assert [_sealed, %{start_offset: 5, state: :active}] =
               source.() |> Metadata.segments_of_range(range_id) |> Enum.sort_by(& &1.start_offset)

      assert {~w(a b d e g) = values, [%Skip{from: 2, offsets: 1, cause: :lost}]} = consume(broker, range_id)

      # Restarted, the copy reads the same: the hole it declared is believed on open, with nothing latched.
      :ok = stop_supervised(name)
      start_server(name, directory)
      assert ReplicationServer.failed_segments(name, [segment.id]) == {:ok, MapSet.new()}
      assert {^values, _skips} = consume(broker, range_id)
    end
  end
end
