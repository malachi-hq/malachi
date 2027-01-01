defmodule Malachi.Cluster.PolicyRegistryTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.Cluster.MachineVersion
  alias Malachi.Cluster.Policy
  alias Malachi.Cluster.PolicyMachine
  alias Malachi.Cluster.PolicyRegistry

  @version MachineVersion.code_version()

  describe "define_policy" do
    test "stores a definition under its name, last write wins" do
      {state, :ok} =
        PolicyRegistry.apply(PolicyRegistry.new(), {:define_policy, "durable", %{spread_by: "rack"}}, @version)

      assert PolicyRegistry.get(state, "durable") == %{spread_by: "rack"}

      {state, :ok} = PolicyRegistry.apply(state, {:define_policy, "durable", %{spread_by: "dc"}}, @version)
      assert PolicyRegistry.get(state, "durable") == %{spread_by: "dc"}
    end

    test "refuses a name or a definition the cluster could not act on" do
      state = PolicyRegistry.new()

      assert {^state, {:error, :invalid_policy}} = PolicyRegistry.apply(state, {:define_policy, "", %{}}, @version)
      assert {^state, {:error, :invalid_policy}} = PolicyRegistry.apply(state, {:define_policy, :p, %{}}, @version)

      assert {^state, {:error, :invalid_policy}} =
               PolicyRegistry.apply(state, {:define_policy, "p", %{retention: %{max_bytes: "10GB"}}}, @version)

      assert {^state, {:error, :invalid_policy}} =
               PolicyRegistry.apply(state, {:define_policy, "p", %{oops: 1}}, @version)
    end
  end

  describe "delete_policy" do
    test "removes a definition and is idempotent" do
      {state, :ok} = PolicyRegistry.apply(PolicyRegistry.new(), {:define_policy, "p", %{}}, @version)

      {state, :ok} = PolicyRegistry.apply(state, {:delete_policy, "p"}, @version)
      assert PolicyRegistry.get(state, "p") == nil

      assert {^state, :ok} = PolicyRegistry.apply(state, {:delete_policy, "p"}, @version)
    end
  end

  describe "compare-and-set forms (version 17)" do
    setup do
      {state, :ok} = PolicyRegistry.apply(PolicyRegistry.new(), {:define_policy, "p", %{spread_by: "rack"}}, @version)
      %{state: state}
    end

    test "define applies while the stored definition is the expected one", %{state: state} do
      assert {state, :ok} =
               PolicyRegistry.apply(state, {:define_policy, "p", %{spread_by: "dc"}, %{spread_by: "rack"}}, @version)

      assert PolicyRegistry.get(state, "p") == %{spread_by: "dc"}
    end

    test "define of a new name expects nil, and is refused once someone else defined it", %{state: state} do
      assert {state, :ok} = PolicyRegistry.apply(state, {:define_policy, "q", %{}, nil}, @version)
      assert PolicyRegistry.get(state, "q") == %{}

      assert {^state, {:error, :policy_changed}} =
               PolicyRegistry.apply(state, {:define_policy, "q", %{spread_by: "dc"}, nil}, @version)
    end

    test "define against a definition that moved is refused, state untouched", %{state: state} do
      assert {^state, {:error, :policy_changed}} =
               PolicyRegistry.apply(state, {:define_policy, "p", %{spread_by: "dc"}, %{spread_by: "az"}}, @version)

      assert {^state, {:error, :policy_changed}} =
               PolicyRegistry.apply(state, {:define_policy, "p", %{spread_by: "dc"}, nil}, @version)
    end

    test "define that matches still validates the new definition", %{state: state} do
      assert {^state, {:error, :invalid_policy}} =
               PolicyRegistry.apply(state, {:define_policy, "p", %{oops: 1}, %{spread_by: "rack"}}, @version)
    end

    test "delete applies while the stored definition is the expected one", %{state: state} do
      assert {state, :ok} = PolicyRegistry.apply(state, {:delete_policy, "p", %{spread_by: "rack"}}, @version)
      assert PolicyRegistry.get(state, "p") == nil
    end

    test "delete of a name already gone expects nil, and a moved one is refused", %{state: state} do
      assert {^state, :ok} = PolicyRegistry.apply(state, {:delete_policy, "gone", nil}, @version)

      assert {^state, {:error, :policy_changed}} =
               PolicyRegistry.apply(state, {:delete_policy, "p", %{spread_by: "az"}}, @version)

      assert {^state, {:error, :policy_changed}} = PolicyRegistry.apply(state, {:delete_policy, "p", nil}, @version)
    end

    test "the wider shapes are version 17 commands, and the old ones keep their version" do
      versions = PolicyRegistry.command_versions()
      assert versions[{:define_policy, 4}] == 17
      assert versions[{:delete_policy, 3}] == 17
      assert versions[{:define_policy, 3}] == 3
      assert versions[{:delete_policy, 2}] == 3
    end

    test "a group below 17 refuses the wider shapes, state untouched", %{state: state} do
      meta = %{machine_version: 16, index: 1, term: 1, system_time: 0}

      assert {^state, {:error, {:unsupported_command, {:define_policy, 4}, 17, 16}}} =
               PolicyMachine.apply(meta, {:define_policy, "p", %{}, %{spread_by: "rack"}}, state)

      assert {^state, {:error, {:unsupported_command, {:delete_policy, 3}, 17, 16}}} =
               PolicyMachine.apply(meta, {:delete_policy, "p", %{spread_by: "rack"}}, state)
    end
  end

  describe "compare-and-set properties" do
    property "any expected other than the stored definition is refused and changes nothing" do
      check all(
              stored <- definition(),
              expected <- definition(),
              expected != stored,
              new <- definition(),
              command <- member_of([:define, :delete])
            ) do
        state = registry_with(stored)
        command = cas(command, new, expected)
        assert {^state, {:error, :policy_changed}} = PolicyRegistry.apply(state, command, @version)
      end
    end

    property "with the stored definition expected, the command does what its plain form does" do
      check all(stored <- definition(), new <- definition(), command <- member_of([:define, :delete])) do
        state = registry_with(stored)

        assert PolicyRegistry.apply(state, cas(command, new, stored), @version) ==
                 PolicyRegistry.apply(state, plain(command, new), @version)
      end
    end

    defp definition do
      one_of([
        constant(nil),
        map(member_of(["rack", "dc", "az"]), &%{spread_by: &1}),
        map(integer(1..1_000_000), &%{retention: %{max_bytes: &1}})
      ])
    end

    defp registry_with(nil), do: PolicyRegistry.new()

    defp registry_with(policy) do
      {state, :ok} = PolicyRegistry.apply(PolicyRegistry.new(), {:define_policy, "p", policy}, @version)
      state
    end

    defp cas(:define, new, expected), do: {:define_policy, "p", new || %{}, expected}
    defp cas(:delete, _new, expected), do: {:delete_policy, "p", expected}
    defp plain(:define, new), do: {:define_policy, "p", new || %{}}
    defp plain(:delete, _new), do: {:delete_policy, "p"}
  end

  describe "reads" do
    test "an undefined name, and a name that is not a name, answer nil" do
      state = PolicyRegistry.new()
      assert PolicyRegistry.get(state, "ghost") == nil
      assert PolicyRegistry.get(state, nil) == nil
    end

    test "all/1 is what a retention sweep resolves against, in one read" do
      {state, :ok} = PolicyRegistry.apply(PolicyRegistry.new(), {:define_policy, "a", %{spread_by: "rack"}}, @version)
      {state, :ok} = PolicyRegistry.apply(state, {:define_policy, "b", %{retention: %{max_bytes: 10}}}, @version)

      assert PolicyRegistry.all(state) == %{"a" => %{spread_by: "rack"}, "b" => %{retention: %{max_bytes: 10}}}
    end
  end

  test "an unknown command leaves the state alone rather than raising" do
    state = PolicyRegistry.new()
    assert {^state, {:error, :unknown_command}} = PolicyRegistry.apply(state, {:rename_policy, "a", "b"}, @version)
  end

  test "its commands are introduced at the version that ships the store, so older members refuse them" do
    table = PolicyRegistry.command_versions()

    # Version 3 shipped the store. Its commands stay there forever: every entry ever written replays. Version
    # 17 added their compare-and-set forms as new shapes, which a member below it refuses.
    assert table == %{
             {:define_policy, 3} => 3,
             {:delete_policy, 2} => 3,
             {:define_policy, 4} => 17,
             {:delete_policy, 3} => 17
           }

    assert Enum.all?(Map.values(table), &(&1 <= MachineVersion.code_version()))
  end

  describe "the effective machine version decides which fields a definition may set" do
    test "a field introduced above the effective version is refused by name, with both versions" do
      state = PolicyRegistry.new()

      assert {^state, {:error, {:unsupported_policy_field, "spread_by", 3, 2}}} =
               PolicyRegistry.apply(state, {:define_policy, "p", %{spread_by: "rack"}}, 2)

      assert {_state, :ok} = PolicyRegistry.apply(state, {:define_policy, "p", %{spread_by: "rack"}}, 3)
    end

    test "the ra machine gates the store's commands on the effective version of the log entry" do
      state = PolicyRegistry.new()
      command = {:define_policy, "p", %{spread_by: "rack"}}

      assert {_state, :ok} = PolicyMachine.apply(%{machine_version: 3}, command, state)

      assert {^state, {:error, {:unsupported_command, {:define_policy, 3}, 3, 2}}} =
               PolicyMachine.apply(%{machine_version: 2}, command, state)
    end

    # Every field added after the store (`retention.segment_max_age_ms` at 6, `retention.max_records` at 12):
    # at the version just below the one that introduced it, the machine must refuse it by name. That only
    # holds while the machine hands the registry the effective version of the entry rather than this
    # build's own.
    test "every field newer than the store is refused by the machine one version below its own" do
      for %{name: name, path: path, since: since} <- Policy.fields(), since > 3 do
        policy = put_in(%{}, Enum.map(path, &Access.key(&1, %{})), 1)
        refused = {:error, {:unsupported_policy_field, name, since, since - 1}}

        assert {_state, ^refused} =
                 PolicyMachine.apply(%{machine_version: since - 1}, {:define_policy, "p", policy}, PolicyRegistry.new())
      end
    end

    test "a field without one it requires is refused by name, with the store unchanged" do
      state = PolicyRegistry.new()
      command = {:define_policy, "pinned", %{retention: %{max_pin_age_ms: 60_000, max_pin_bytes: 1}}}

      assert PolicyMachine.apply(%{machine_version: 14}, command, state) ==
               {state, {:error, {:missing_policy_field, "retention.max_pin_age_ms", "consumer_groups"}}}
    end

    test "a record count bound is refused at 11 with the store unchanged, and stored at 12" do
      state = PolicyRegistry.new()

      for value <- [1_000, 0, nil] do
        command = {:define_policy, "lastn", %{retention: %{max_records: value}}}

        assert {^state, {:error, {:unsupported_policy_field, "retention.max_records", 12, 11}}} =
                 PolicyMachine.apply(%{machine_version: 11}, command, state)

        assert {stored, :ok} = PolicyMachine.apply(%{machine_version: 12}, command, state)
        assert PolicyRegistry.get(stored, "lastn") == %{retention: %{max_records: value}}
      end
    end
  end
end
