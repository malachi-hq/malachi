defmodule Malachi.Cluster.ReplicationServerSealIfTest do
  # The fence that closes a copy only while it still holds what an operator was shown (`ReplicationServer.seal_if/5`).
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Log.Record
  alias Malachi.Storage.Layout
  alias Malachi.Test.TmpDir

  @segment {{"events", 0}, 0}
  @base 10

  defp start_server(opts \\ []) do
    directory = opts[:directory] || TmpDir.path("malachi_seal_if")
    on_exit(fn -> File.rm_rf!(directory) end)
    id = {:server, System.unique_integer([:positive])}
    opts = Keyword.merge([follow_timeout: 10_000], Keyword.put(opts, :directory, directory))
    ref = start_supervised!({ReplicationServer, opts}, id: id)
    %{ref: ref, directory: directory, id: id}
  end

  defp records(values), do: for(value <- values, do: Record.new(value))
  defp seal_if(ref, condition), do: ReplicationServer.seal_if(ref, @segment, @base, condition)
  defp fenced(ref), do: ReplicationServer.fenced_segments(ref, [{@segment, @base}])

  # A primary that acknowledged "a" and "b" with its follower, then took `retries` the lost quorum never acknowledged.
  defp blocked_primary(retries) do
    %{ref: primary, id: id, directory: directory} = start_server()
    %{ref: follower, id: follower_id} = start_server()
    set = [primary, follower, :gone]
    {:ok, 11} = ReplicationServer.replicate(primary, @segment, set, @base, records(["a", "b"]))
    stop_supervised!(follower_id)
    # Only what comes now is meant to run out of time: a wait this short would fail the write above on a busy machine.
    :sys.replace_state(primary, &%{&1 | follow_timeout: 20})

    for value <- retries do
      {:error, :no_quorum} = ReplicationServer.replicate(primary, @segment, set, @base, records([value]))
    end

    %{primary: primary, set: set, id: id, directory: directory}
  end

  describe "{:exactly, end_offset}" do
    test "fences a copy that ends there, and answers the same again" do
      %{ref: ref} = start_server()
      {:ok, 11} = ReplicationServer.follow(ref, @segment, @base, records(["a", "b"]))

      assert {:ok, 12, sizes, 0} = seal_if(ref, {:exactly, 12})
      assert {:ok, 12, ^sizes, 0} = seal_if(ref, {:exactly, 12})
      assert {:ok, %{@segment => {12, ^sizes}}} = fenced(ref)
      assert {:error, {:sealed, 12}} = ReplicationServer.replicate(ref, @segment, [ref], @base, records(["c"]))
    end

    test "refuses a copy that ends elsewhere, on either side, and leaves it writable" do
      %{ref: ref} = start_server()
      {:ok, 11} = ReplicationServer.replicate(ref, @segment, [ref], @base, records(["a", "b"]))

      for seen <- [@base, 11, 13], do: assert({:error, {:moved, 12}} = seal_if(ref, {:exactly, seen}))
      assert {:ok, %{}} == fenced(ref)
      assert {:ok, 12} = ReplicationServer.replicate(ref, @segment, [ref], @base, records(["c"]))
    end

    test "refuses a copy with no file, and leaves none behind" do
      %{ref: ref, directory: directory} = start_server()
      assert seal_if(ref, {:exactly, @base}) == {:error, :missing}
      refute File.exists?(Layout.segment_directory(directory, @segment))
    end

    test "refuses a copy that failed in storage" do
      %{ref: ref} = start_server()
      {:ok, 11} = ReplicationServer.follow(ref, @segment, @base, records(["a", "b"]))
      :ok = ReplicationServer.fail_copy(ref, @segment, :eio)
      assert {:error, {:storage, _reason}} = seal_if(ref, {:exactly, 12})
    end

    test "a server that is gone answers unreachable" do
      assert seal_if(:nobody_here, {:exactly, @base}) == {:error, :unreachable}
    end
  end

  describe "{:down_to, end_offset}" do
    test "cuts what no quorum acknowledged, and fences there" do
      %{primary: primary} = blocked_primary(["c", "d"])
      assert {:ok, 12, _sizes, 2} = seal_if(primary, {:down_to, 12})
      assert {:ok, read} = ReplicationServer.read(primary, @segment, @base, 10)
      assert Enum.map(read, & &1.value) == ["a", "b"]
      assert {:ok, 12, _sizes, 0} = seal_if(primary, {:down_to, 12})
    end

    test "takes an end between what was acknowledged and what the copy holds" do
      %{primary: primary} = blocked_primary(["c", "d"])
      assert {:ok, 13, _sizes, 1} = seal_if(primary, {:down_to, 13})
    end

    test "never cuts into what it acknowledged, and refuses an end it does not reach" do
      %{primary: primary} = blocked_primary(["c"])
      assert {:error, {:moved, 13}} = seal_if(primary, {:down_to, 11})
      assert {:error, {:moved, 13}} = seal_if(primary, {:down_to, 14})
      assert {:ok, %{}} == fenced(primary)
    end

    test "never cuts what a restarted server found on disk" do
      %{id: id, directory: directory} = blocked_primary(["c"])
      stop_supervised!(id)
      %{ref: primary} = start_server(directory: directory)
      assert {:error, {:moved, 13}} = seal_if(primary, {:down_to, 12})
      assert {:ok, 13, _sizes, 0} = seal_if(primary, {:down_to, 13})
    end

    test "a batch still waiting for its quorum is refused before it is cut, and a late ack cannot confirm it" do
      %{ref: primary} = start_server(follow_timeout: 60_000)
      # the follower is this test: the push reaches it, and it answers when it wants to
      set = [primary, self(), :gone]
      test_pid = self()

      for tag <- [:first, :second] do
        :ok = ReplicationServer.replicate_async(primary, @segment, set, @base, records(["x"]), test_pid, tag)
      end

      assert {:ok, %{@segment => {:ok, %{end_offset: 12, floor: @base}}}, []} =
               ReplicationServer.seal_evidence(primary, [{@segment, @base}])

      assert {:ok, 11, _sizes, 1} = seal_if(primary, {:down_to, 11})
      assert_receive {:replicate_result, :second, {:error, {:sealed, 11}}}

      GenServer.cast(primary, {:replica_ack, @segment, self(), {:ok, 11}})
      # the batch below the cut is still there to be acknowledged, and only that one
      assert_receive {:replicate_result, :first, {:ok, 10}}
      refute_receive {:replicate_result, :second, _twice}, 50
    end

    test "batches queued behind a full window are refused too" do
      %{ref: primary} = start_server(follow_timeout: 60_000, replication_window: 1)
      set = [primary, self(), :gone]

      for tag <- 1..3,
          do: :ok = ReplicationServer.replicate_async(primary, @segment, set, @base, records(["x"]), self(), tag)

      assert {:ok, @base, _sizes, 3} = seal_if(primary, {:down_to, @base})
      for tag <- 1..3, do: assert_receive({:replicate_result, ^tag, {:error, {:sealed, @base}}})
    end

    test "with group commit the unflushed records are cut as well" do
      %{ref: primary} = start_server(follow_timeout: 60_000, group_commit: true, group_commit_interval_ms: 60_000)
      set = [primary, self(), :gone]
      :ok = ReplicationServer.replicate_async(primary, @segment, set, @base, records(["x", "y"]), self(), :only)
      assert {:ok, @base, _sizes, 2} = seal_if(primary, {:down_to, @base})
      assert_receive {:replicate_result, :only, {:error, {:sealed, @base}}}
    end
  end

  property "a cut is taken exactly when it keeps every acknowledged record and the copy reaches it" do
    check all(retries <- integer(0..3), target <- integer(9..16), max_runs: 25) do
      %{primary: primary} = blocked_primary(List.duplicate("r", retries))
      held = 12 + retries

      case seal_if(primary, {:down_to, target}) do
        {:ok, ^target, _sizes, dropped} ->
          assert target in 12..held
          assert dropped == held - target

        {:error, {:moved, ^held}} ->
          refute target in 12..held
          assert {:ok, %{}} == fenced(primary)
      end
    end
  end
end
