defmodule Mix.Tasks.Malachi.FlagTest do
  # Not async: the live-node tests swap `Mix.shell/1`, which is VM-wide, and the other two task suites
  # that do the same (`malachi.docs.results`, `malachi.loadtest.ceiling`) are synchronous for that reason.
  # An async module here could have its shell restored by one of them between the call and the assertion.
  use ExUnit.Case, async: false

  alias Mix.Tasks.Malachi.Flag

  @floor "0.30.0"
  @plan %{action: :enable, flag: :batch_format, from: :off, to: :on, floor: @floor, warning: "What it means."}
  @plain %{action: :enable, flag: :producer_streams, from: :off, to: :on, floor: nil, warning: nil}
  @pause %{action: :pause, flag: :batch_format, from: :on, to: :paused, floor: nil, warning: nil}

  # A `call` seam that reports each call to the test process and answers what `answers` holds for the function.
  defp call(answers) do
    parent = self()

    fn Malachi.Flags, fun, args ->
      send(parent, {:called, fun, args})
      Keyword.fetch!(answers, fun)
    end
  end

  defp changed(adoption \\ :adopted), do: {:ok, {:ok, %{flag: :batch_format, state: :on, adoption: adoption}}}

  describe "enable" do
    test "without the acceptance it prints the warning and the command, and changes nothing" do
      assert {:ok, msg} = Flag.execute(["enable", "batch_format"], [], call(plan: {:ok, {:ok, @plan}}))
      assert msg =~ "What it means."
      assert msg =~ "batch_format is off; nothing was done"
      assert msg =~ "mix malachi.flag enable batch_format --accept-floor #{@floor}"
      refute msg =~ "cluster flag enabled"

      assert_received {:called, :plan, [:enable, "batch_format"]}
      refute_received {:called, :change, _args}
    end

    test "with it the plan is applied for this operator, and the line the drills wait for is printed" do
      call = call(plan: {:ok, {:ok, @plan}}, change: changed())
      actor = "cli@#{node()}"

      assert Flag.execute(["enable", "batch_format"], [accept_floor: @floor], call) ==
               {:ok, "cluster flag enabled: batch_format"}

      assert_received {:called, :change, [@plan, @floor, ^actor]}
    end

    test "a flag with no floor is switched on without one" do
      call = call(plan: {:ok, {:ok, @plain}}, change: changed())

      assert Flag.execute(["enable", "producer_streams"], [], call) ==
               {:ok, "cluster flag enabled: producer_streams"}

      assert_received {:called, :change, [@plain, nil, _actor]}
    end

    test "a node that has not acted on it yet is said, and is not a failure" do
      call = call(plan: {:ok, {:ok, @plain}}, change: changed(:pending))

      assert {:ok, "cluster flag enabled: producer_streams\n" <> rest} =
               Flag.execute(["enable", "producer_streams"], [], call)

      assert rest =~ "adoption pending"
    end

    test "a refusal of the plan or of the change is explained" do
      refused = {:ok, {:error, {:unsupported, [:old@a, :old@b]}}}
      assert {:error, msg} = Flag.execute(["enable", "batch_format"], [], call(plan: refused))
      assert msg =~ "old@a, old@b"
      assert msg =~ "MALACHI_LOG_NODES"

      call = call(plan: {:ok, {:ok, @plan}}, change: {:ok, {:error, {:floor_not_accepted, @floor}}})
      assert {:error, msg} = Flag.execute(["enable", "batch_format"], [accept_floor: "0.1.0"], call)
      assert msg =~ @floor
    end

    test "an RPC transport failure is reported, not crashed" do
      assert {:error, msg} = Flag.execute(["enable", "batch_format"], [], call(plan: {:error, :nodedown}))
      assert msg =~ "rpc failed"
      assert msg =~ "nodedown"
    end
  end

  test "pause applies the plan and says so" do
    call = call(plan: {:ok, {:ok, @pause}}, change: changed())
    assert Flag.execute(["pause", "batch_format"], [], call) == {:ok, "cluster flag paused: batch_format"}
    assert_received {:called, :plan, [:pause, "batch_format"]}
    assert_received {:called, :change, [@pause, nil, _actor]}
  end

  describe "--list" do
    @segments %{record: %{active: 1, sealed: 2}, batch: %{active: 3, sealed: 4}}

    defp overview(flags, floor, segments),
      do: {:ok, {:ok, %{flags: flags, rollback_floor: floor, segments: segments, fanout: %{}}}}

    test "prints each flag's state, the floor and the segments, read through consensus" do
      flags = [%{name: :batch_format, state: :paused}, %{name: :producer_streams, state: :on}]

      assert Flag.execute([], [list: true], call(overview: overview(flags, @floor, @segments))) ==
               {:ok,
                "batch_format\tpaused\nproducer_streams\ton\n\nrollback floor\t0.30.0\n" <>
                  "(set by the on-disk format and the machine version; a flag that is on also rules out older " <>
                  "releases that do not support it)\n" <>
                  "record segments\t1 active, 2 sealed\nbatch segments\t3 active, 4 sealed"}

      assert_received {:called, :overview, [[fresh: true]]}
    end

    test "what the node could not read is unknown, never zero" do
      flags = [%{name: :batch_format, state: :off}]
      assert {:ok, msg} = Flag.execute([], [list: true], call(overview: overview(flags, nil, nil)))
      assert msg =~ "rollback floor\tunknown"
      assert msg =~ "segments\tunknown"
    end

    test "says so plainly when the build knows no flags" do
      assert Flag.execute([], [list: true], call(overview: overview([], nil, nil))) ==
               {:ok, "this build knows no cluster flags yet"}
    end

    test "a store that cannot answer, or an RPC failure, is an error and not an empty list" do
      unavailable = {:ok, {:error, {:control_plane_unavailable, :no_answer}}}
      assert {:error, msg} = Flag.execute([], [list: true], call(overview: unavailable))
      assert msg =~ "quorum"
      assert {:error, msg} = Flag.execute([], [list: true], call(overview: {:error, :nodedown}))
      assert msg =~ "rpc failed"
    end
  end

  describe "run/1 against a live node" do
    # The suite's own VM is a named, running Malachi node, so pointing the task at it exercises the whole
    # path the seam tests skip: resolve the node, connect, RPC, and print. Nothing else covers it.
    setup do
      shell = Mix.shell()
      Mix.shell(Mix.Shell.Process)
      on_exit(fn -> Mix.shell(shell) end)
      %{target: to_string(node())}
    end

    test "--list reaches the node and prints its answer", %{target: target} do
      Flag.run(["--list", "--node", target])

      assert_received {:mix_shell, :info, [message]}
      assert message =~ ~r/^producer_streams\t(on|off)$/m
    end

    test "a refusal is printed on the error channel and exits non-zero", %{target: target} do
      assert catch_exit(Flag.run(["enable", "no_such_flag", "--node", target])) == {:shutdown, 1}

      assert_received {:mix_shell, :error, [message]}
      assert message =~ "no flag by that name"
    end
  end

  describe "argument handling" do
    test "anything but one whole command returns usage without calling the seam" do
      for {args, opts} <- [
            {[], []},
            {["disable", "batch_format"], []},
            {["enable"], []},
            {["pause"], []},
            # A read and a change in one invocation, or a floor where none is accepted: neither is resolved in favour
            # of the change.
            {["enable", "batch_format"], [list: true]},
            {["pause", "batch_format"], [list: true]},
            {["pause", "batch_format"], [accept_floor: @floor]},
            {[], [list: true, accept_floor: @floor]}
          ] do
        assert {:error, msg} = Flag.execute(args, opts, call([]))
        assert msg =~ "usage:"
        assert msg =~ "never switched back off"
      end

      refute_received {:called, _fun, _args}
    end

    test "an unknown option aborts with usage and never resolves or connects to a node" do
      # `--nod` lands in OptionParser's invalid list and is absent from opts, so falling through would
      # target $MALACHI_NODE (or the default) as though it had been asked for, and switch a flag on in
      # a different cluster.
      assert_raise Mix.Error, ~r/unknown option\(s\): --nod.*usage:/s, fn ->
        Flag.run(["--nod", "malachi@somewhere", "enable", "batch_format"])
      end
    end
  end
end
