defmodule Malachi.Cluster.ClusterFlagsTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.Cluster.ClusterFlags
  alias Malachi.Cluster.MachineVersion

  describe "new/0" do
    test "a fresh cluster has no flag on" do
      assert ClusterFlags.enabled(ClusterFlags.new()) == []
      refute ClusterFlags.enabled?(ClusterFlags.new(), :batch_format)
    end
  end

  describe "apply/2" do
    test "switching a flag on" do
      assert {state, :ok} = ClusterFlags.apply(ClusterFlags.new(), {:enable_flag, :batch_format})
      assert ClusterFlags.enabled?(state, :batch_format)
      assert ClusterFlags.enabled(state) == [:batch_format]
    end

    test "switching the same flag on again is idempotent and answers the same thing" do
      {once, :ok} = ClusterFlags.apply(ClusterFlags.new(), {:enable_flag, :batch_format})
      {twice, reply} = ClusterFlags.apply(once, {:enable_flag, :batch_format})

      assert reply == :ok
      assert twice == once
    end

    test "flags are independent of one another" do
      {state, :ok} = ClusterFlags.apply(ClusterFlags.new(), {:enable_flag, :batch_format})
      {state, :ok} = ClusterFlags.apply(state, {:enable_flag, :compaction})

      assert ClusterFlags.enabled(state) == [:batch_format, :compaction]
    end

    test "enabled/1 is sorted, so two reads of the same state compare equal" do
      {a, :ok} = ClusterFlags.apply(ClusterFlags.new(), {:enable_flag, :zeta})
      {a, :ok} = ClusterFlags.apply(a, {:enable_flag, :alpha})
      {b, :ok} = ClusterFlags.apply(ClusterFlags.new(), {:enable_flag, :alpha})
      {b, :ok} = ClusterFlags.apply(b, {:enable_flag, :zeta})

      assert ClusterFlags.enabled(a) == ClusterFlags.enabled(b)
      assert ClusterFlags.enabled(a) == [:alpha, :zeta]
    end

    test "a flag that is not an atom is refused, not raised on" do
      # The version table is keyed by a command's shape, its tag and arity, so it cannot tell this apart
      # from a well-formed one and admits it. Raising here would crash every replica, and the log is
      # replayed on every restart, so it would crash them again for good.
      for bad <- ["batch_format", 42, %{}, a_charlist()] do
        assert ClusterFlags.apply(ClusterFlags.new(), {:enable_flag, bad}) ==
                 {ClusterFlags.new(), {:error, :invalid_flag}}
      end
    end

    test "a refused flag leaves an already-enabled one alone" do
      {state, :ok} = ClusterFlags.apply(ClusterFlags.new(), {:enable_flag, :batch_format})

      assert ClusterFlags.apply(state, {:enable_flag, "compaction"}) == {state, {:error, :invalid_flag}}
      assert ClusterFlags.enabled(state) == [:batch_format]
    end

    test "there is no command that takes a flag out of the set" do
      # That the set only grows is what makes the local cache safe to lag and the startup refusal safe to rely on.
      # A pause does not break it: the flag stays enabled. A command that removed one would, and this is where a
      # new command is noticed.
      assert Enum.sort(Map.keys(ClusterFlags.command_versions())) ==
               [{:enable_flag, 2}, {:enable_flag, 3}, {:pause_flag, 3}]
    end
  end

  describe "apply/2, pausing and resuming" do
    test "a flag goes off, on, paused and on again, each step from the state its caller saw" do
      state = ClusterFlags.new()
      assert ClusterFlags.state(state, :batch_format) == :off

      assert {state, :ok} = ClusterFlags.apply(state, {:enable_flag, :batch_format, :off})
      assert ClusterFlags.state(state, :batch_format) == :on

      assert {state, :ok} = ClusterFlags.apply(state, {:pause_flag, :batch_format, :on})
      assert ClusterFlags.state(state, :batch_format) == :paused

      assert {state, :ok} = ClusterFlags.apply(state, {:enable_flag, :batch_format, :paused})
      assert ClusterFlags.state(state, :batch_format) == :on
    end

    test "a paused flag is still enabled, so a build that lacks it is still refused" do
      state = applied([{:enable_flag, :batch_format, :off}, {:pause_flag, :batch_format, :on}])

      assert ClusterFlags.enabled?(state, :batch_format)
      assert ClusterFlags.enabled(state) == [:batch_format]
      assert ClusterFlags.paused(state) == [:batch_format]
    end

    test "a command whose caller saw another state is refused with the state unchanged" do
      off = ClusterFlags.new()
      on = applied([{:enable_flag, :batch_format, :off}])
      paused = applied([{:enable_flag, :batch_format, :off}, {:pause_flag, :batch_format, :on}])

      for {state, actual} <- [{off, :off}, {on, :on}, {paused, :paused}],
          expected <- [:off, :on, :paused, :nonsense, "on"],
          expected != actual,
          tag <- [:enable_flag, :pause_flag] do
        assert ClusterFlags.apply(state, {tag, :batch_format, expected}) == {state, {:error, :flag_changed}}
      end
    end

    test "an operator resuming does not undo a pause ordered after they looked" do
      # Both saw the flag paused. One resumes it, a third pauses it again, and the second resume is late.
      state = applied([{:enable_flag, :f, :off}, {:pause_flag, :f, :on}, {:enable_flag, :f, :paused}])
      assert {^state, {:error, :flag_changed}} = ClusterFlags.apply(state, {:enable_flag, :f, :paused})
    end

    test "a flag that is not on cannot be paused" do
      assert ClusterFlags.apply(ClusterFlags.new(), {:pause_flag, :batch_format, :off}) ==
               {ClusterFlags.new(), {:error, :flag_not_enabled}}
    end

    test "pausing a paused flag from that state answers ok and changes nothing" do
      state = applied([{:enable_flag, :f, :off}, {:pause_flag, :f, :on}])
      assert ClusterFlags.apply(state, {:pause_flag, :f, :paused}) == {state, :ok}
    end

    test "the unconditional command never resumes a paused flag" do
      state = applied([{:enable_flag, :f, :off}, {:pause_flag, :f, :on}])
      assert ClusterFlags.apply(state, {:enable_flag, :f}) == {state, :ok}
    end

    test "a flag that is not an atom is refused, not raised on" do
      for tag <- [:enable_flag, :pause_flag] do
        assert ClusterFlags.apply(ClusterFlags.new(), {tag, "f", :off}) == {ClusterFlags.new(), {:error, :invalid_flag}}
      end
    end

    test "the state a release before the pause wrote is the state it is now" do
      # A member restored from an older snapshot and one that replayed the log must hold the same term.
      assert applied([{:enable_flag, :f}]) == applied([{:enable_flag, :f, :off}])
      assert Map.from_struct(applied([{:enable_flag, :f}])) == %{enabled: %{f: true}}
    end
  end

  describe "command_versions/0" do
    test "enable_flag was introduced at machine version 2, not 0" do
      # At 0 a member on a pre-bridge build would skip the command instead of refusing it, which is the
      # exact divergence the machine version exists to close. Registering it at 2 is what makes the
      # refusal below happen.
      assert ClusterFlags.command_versions()[{:enable_flag, 2}] == 2
    end

    test "a member below machine version 19 refuses the conditional commands with the state unchanged" do
      refused = fn _meta, _command, _state -> flunk("the gate let a command through") end

      for command <- [{:enable_flag, :f, :off}, {:pause_flag, :f, :on}] do
        key = {elem(command, 0), 3}
        assert gate(18, command, refused) == {ClusterFlags.new(), {:error, {:unsupported_command, key, 19, 18}}}
      end

      assert {state, :ok} = gate(19, {:enable_flag, :f, :off}, &apply_pure/3)
      assert ClusterFlags.state(state, :f) == :on
    end

    test "a member still at machine version 1 refuses the command rather than applying it" do
      refused = fn _meta, _command, _state ->
        flunk("the gate let a command through below the version that introduced it")
      end

      assert gate(1, {:enable_flag, :batch_format}, refused) ==
               {ClusterFlags.new(), {:error, {:unsupported_command, {:enable_flag, 2}, 2, 1}}}
    end

    test "a member at machine version 2 applies it" do
      assert {state, :ok} = gate(2, {:enable_flag, :batch_format}, &apply_pure/3)
      assert ClusterFlags.enabled?(state, :batch_format)
    end
  end

  test "a malformed flag goes through admission and is refused there, not raised on" do
    # The whole path, because the defect lives in the interaction: the version table admits the command
    # by its shape, and only the pure module can tell that the flag is not a flag.
    assert gate(2, {:enable_flag, "batch_format"}, &apply_pure/3) ==
             {ClusterFlags.new(), {:error, :invalid_flag}}
  end

  property "the log applies in any order to the same state, because the set only grows" do
    check all(commands <- list_of(member_of([:a, :b, :c, :d]), max_length: 8)) do
      folded = Enum.reduce(commands, ClusterFlags.new(), &enable/2)
      shuffled = commands |> Enum.shuffle() |> Enum.reduce(ClusterFlags.new(), &enable/2)
      replayed = Enum.reduce(commands, folded, &enable/2)

      assert ClusterFlags.enabled(folded) == ClusterFlags.enabled(shuffled)
      # Replaying the same log on top of the state it produced changes nothing: a restart that replays
      # from the beginning reaches the same place.
      assert ClusterFlags.enabled(replayed) == ClusterFlags.enabled(folded)
      assert ClusterFlags.enabled(folded) == commands |> Enum.uniq() |> Enum.sort()
    end
  end

  property "no sequence of commands takes a flag out of the enabled set" do
    commands =
      StreamData.bind(member_of([:a, :b]), fn flag ->
        StreamData.bind(member_of([:off, :on, :paused]), fn expected ->
          member_of([{:enable_flag, flag}, {:enable_flag, flag, expected}, {:pause_flag, flag, expected}])
        end)
      end)

    check all(log <- list_of(commands, max_length: 30)) do
      Enum.reduce(log, ClusterFlags.new(), fn command, state ->
        {next, _reply} = ClusterFlags.apply(state, command)

        assert ClusterFlags.enabled(state) -- ClusterFlags.enabled(next) == []
        assert ClusterFlags.paused(next) -- ClusterFlags.enabled(next) == []
        next
      end)
    end
  end

  defp applied(commands) do
    Enum.reduce(commands, ClusterFlags.new(), fn command, state ->
      assert {state, :ok} = ClusterFlags.apply(state, command)
      state
    end)
  end

  defp enable(flag, state), do: state |> ClusterFlags.apply({:enable_flag, flag}) |> elem(0)

  # The command through the real gate, at a given effective machine version, on a fresh store.
  defp gate(effective, command, apply_fun) do
    meta = %{machine_version: effective, index: 1, term: 1, system_time: 0}
    MachineVersion.apply(meta, command, ClusterFlags.new(), ClusterFlags.command_versions(), apply_fun)
  end

  defp apply_pure(_meta, command, state), do: ClusterFlags.apply(state, command)

  # A charlist, which is a list of integers and so neither an atom nor a binary: the shape the version
  # table admits is indifferent to all of them.
  defp a_charlist, do: ~c"batch_format"
end
