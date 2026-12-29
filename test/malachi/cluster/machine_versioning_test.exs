defmodule Malachi.Cluster.MachineVersioningTest do
  @moduledoc """
  The seven control-plane `ra` machines, checked against one contract: each declares the shared machine
  version, maps every version to itself, accepts `ra`'s `{:machine_version, from, to}` without touching
  its state, refuses a command it does not know with the versioned reply instead of skipping it or
  raising, and keeps its command table in step with its `@type command`.

  The property checks the wiring, the part a unit test of `Malachi.Cluster.MachineVersion` cannot see:
  for any sequence of real and unknown commands at any effective version, the machine answers exactly
  what its pure module answers for a known command (so the gate passes the right arguments, including
  the leader's `system_time`) and refuses an unknown one with the state unchanged.
  """
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.Auth.AclMachine
  alias Malachi.Auth.AclRegistry
  alias Malachi.Auth.LockoutMachine
  alias Malachi.Auth.LockoutRegistry
  alias Malachi.Auth.UserMachine
  alias Malachi.Auth.UserRegistry
  alias Malachi.Cluster.ClusterFlags
  alias Malachi.Cluster.ClusterFlagsMachine
  alias Malachi.Cluster.HashRing
  alias Malachi.Cluster.Lease
  alias Malachi.Cluster.LeaseMachine
  alias Malachi.Cluster.MachineVersion
  alias Malachi.Cluster.MetadataMachine
  alias Malachi.Cluster.PolicyMachine
  alias Malachi.Cluster.PolicyRegistry
  alias Malachi.Cluster.Ring
  alias Malachi.Cluster.RingMachine
  alias Malachi.Cluster.RingTopology
  alias Malachi.Metadata

  # {machine, pure module, how the pure module is applied without ra}. Metadata takes the clock since the legal
  # hold (#349) stamps a hold with it: applied without one, the pure module refuses every hold the machine
  # places, which the property below found only when it generated a hold on a topic it had created (#390).
  @machines [
    {MetadataMachine, Metadata, :clock},
    {LeaseMachine, Lease, :clock},
    {RingMachine, Ring, :no_clock},
    {UserMachine, UserRegistry, :clock},
    {LockoutMachine, LockoutRegistry, :clock},
    {AclMachine, AclRegistry, :no_clock},
    {ClusterFlagsMachine, ClusterFlags, :no_clock},
    {PolicyMachine, PolicyRegistry, :version}
  ]

  defp meta(effective, now \\ 1_700_000_000_000),
    do: %{machine_version: effective, index: 1, term: 1, system_time: now}

  defp pure_apply(pure, :clock, state, command, now, _effective), do: pure.apply(state, command, now)
  defp pure_apply(pure, :no_clock, state, command, _now, _effective), do: pure.apply(state, command)
  # The policy store validates a definition against the group's effective version (`Malachi.Cluster.Policy`).
  defp pure_apply(pure, :version, state, command, _now, effective), do: pure.apply(state, command, effective)

  for {machine, pure, _clock} <- @machines do
    describe "#{inspect(machine)}" do
      test "declares the shared machine version and maps every version to itself" do
        assert unquote(machine).version() == MachineVersion.version()
        # Version 2 is where `Malachi.Cluster.ClusterFlags` introduced `{:enable_flag, flag}` and version
        # 3 where `Malachi.Cluster.PolicyRegistry` introduced `{:define_policy, name, policy}`, 4 where
        # `Malachi.Metadata` introduced `{:bind_topic_policy, topic, name}`, 5 where
        # `Malachi.Auth.UserRegistry` introduced the console roles, 6 where `Malachi.Cluster.Policy`
        # introduced `retention.segment_max_age_ms`, 7 where `Malachi.Metadata` made `{:set_segment_replicas, ...}`
        # a compare-and-swap on the expected replica set, 8 where `Malachi.Metadata` introduced the group
        # fence, 9 where `Malachi.Metadata` introduced the manual purge, 10 where `Malachi.Metadata`
        # introduced the batch storage format, 11 where `Malachi.Metadata` introduced the legal hold, 12
        # where `Malachi.Cluster.Policy` introduced `retention.max_records`, 13 where `Malachi.Metadata`
        # introduced the arc a vnode cedes in a split, 14 where `Malachi.Cluster.Policy` introduced the
        # consumer group fields, 15 where `Malachi.Metadata` introduced the seal that declares lost offsets,
        # 16 where `Malachi.Auth.UserRegistry` introduced the API tokens, 17 where the policy store and
        # `Malachi.Metadata` introduced the compare-and-set forms of their policy commands, 18 where
        # `Malachi.Metadata` introduced the seal of a blocked segment, 19 where `Malachi.Cluster.ClusterFlags`
        # introduced the pause and the compare-and-set form of its enable command, 20 where `Malachi.Metadata`
        # introduced the delete that names the topic's root range, and 21 where `Malachi.Cluster.Policy` introduced
        # `default_ttl_ms` and `Malachi.Metadata` the seals and the delete of the per-message TTL; each time the
        # others moved with it, paying nothing but a no-op `{:machine_version, n - 1, n}`.
        assert unquote(machine).version() == 21

        for version <- 0..unquote(machine).version(),
            do: assert(unquote(machine).which_module(version) == unquote(machine))
      end

      test "accepts ra's machine version no-op with the state unchanged" do
        state = unquote(machine).init(%{})
        current = MachineVersion.code_version()

        for from <- 0..(current - 1) do
          assert {^state, :ok} = unquote(machine).apply(meta(current), {:machine_version, from, current}, state)
        end
      end

      test "refuses an unknown command with the versioned reply and the state unchanged" do
        state = unquote(machine).init(%{})

        assert {^state, {:error, {:unknown_command, {:bogus, 2}, 1}}} =
                 unquote(machine).apply(meta(1), {:bogus, "x"}, state)
      end

      test "refuses a known tag in a shape it does not implement, instead of raising or skipping it" do
        # What a later release does to an existing command: another field. Dispatching that on this code
        # raises where the pure module has no clause (lease, ring) and is skipped where it has a
        # catch-all (metadata, the auth registries), which is the divergence the gate exists to stop.
        state = unquote(machine).init(%{})
        # Taken from @type command rather than from the table, so this reads the same before and after. The
        # widest shape of the tag, so the wider one is unknown even where a later version widened it already.
        keys = command_keys(unquote(pure))
        {tag, _arity} = keys |> Enum.sort() |> hd()
        arity = keys |> Enum.filter(&(elem(&1, 0) == tag)) |> Enum.map(&elem(&1, 1)) |> Enum.max()
        wider = List.to_tuple([tag | List.duplicate(:filler, arity)])

        assert {^state, {:error, {:unknown_command, {^tag, _wider_arity}, 1}}} =
                 unquote(machine).apply(meta(1), wider, state)
      end

      test "its command table lists exactly the shapes of its @type command, none above the code version" do
        table = unquote(pure).command_versions()

        assert MapSet.new(Map.keys(table)) == command_keys(unquote(pure))
        assert Enum.all?(Map.values(table), &(&1 in 0..MachineVersion.code_version()))
      end
    end
  end

  property "each machine answers what its pure module answers, and refuses what it does not know" do
    check all(
            {machine, pure, clock} <- StreamData.member_of(@machines),
            commands <- StreamData.list_of(command(pure), max_length: 25),
            effective <- StreamData.integer(0..MachineVersion.code_version()),
            now <- StreamData.integer(1_700_000_000_000..1_700_000_100_000),
            max_runs: 300
          ) do
      Enum.reduce(commands, machine.init(%{}), fn command, state ->
        {next, reply} = machine.apply(meta(effective, now), command, state)

        case Map.fetch(pure.command_versions(), MachineVersion.command_key(command)) do
          {:ok, introduced} when introduced <= effective ->
            assert {next, reply} == pure_apply(pure, clock, state, command, now, effective)

          # Reached since `{:enable_flag, 2}` was introduced at version 2: a command introduced above the
          # group's effective version is refused, not applied, and identically on every member.
          {:ok, introduced} ->
            assert next == state

            assert reply ==
                     {:error, {:unsupported_command, MachineVersion.command_key(command), introduced, effective}}

          :error ->
            assert next == state
            assert reply == {:error, {:unknown_command, MachineVersion.command_key(command), effective}}
        end

        next
      end)
    end
  end

  test "a topic export carries the format its contents need, and an old export without it still inserts" do
    {state, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "events", 2})
    # a topic with neither a group fence nor a purged range exports as format 0
    assert Metadata.export_topic(state, "events").export_format == 0
    # a group fence is what format 8 adds
    {state, {:ok, 1}} = Metadata.apply(state, {:open_group, "g", "events"})
    assert Metadata.export_topic(state, "events").export_format == 8
    # a purged range is what format 9 adds
    {state, {:ok, _moves}} = Metadata.apply(state, {:set_range_starts, "events", %{{"events", 0} => 0}})
    assert Metadata.export_topic(state, "events").export_format == 8
    {state, {:ok, _moves}} = Metadata.apply(state, {:set_range_starts, "events", %{{"events", 0} => 1}})

    export = Metadata.export_topic(state, "events")
    assert export.export_format == 9

    # the process a segment was opened with stays behind: an older member would keep what this one forgets
    named = Metadata.register_command(root, {root, 0}, [:a], 1, :record, <<1::128>>)
    {named_state, :ok} = Metadata.apply(state, named, 1)
    named_export = Metadata.export_topic(named_state, "events")
    assert named_export.export_format == 9
    assert %{state: :active} = segment = named_export.segments[{root, 0}]
    refute Map.has_key?(segment, :opened_by)

    # a batch segment is what format 10 adds
    {batch_state, :ok} = Metadata.apply(state, Metadata.register_command(root, {root, 0}, [:a], 1, :batch), 1)
    assert Metadata.export_topic(batch_state, "events").export_format == 10

    # a legal hold is what format 11 adds
    {held_state, :ok} = Metadata.apply(state, {:set_topic_hold, "events", %{reason: "r", actor: "admin"}}, 1)
    assert Metadata.export_topic(held_state, "events").export_format == 11

    # a segment sealed with lost offsets is what format 15 adds
    assert Metadata.export_topic(sealed_with_losses(held_state, root), "events").export_format == 15

    # the mark of a segment an operator sealed while it was blocked is what format 18 adds
    {blocked, :ok} = Metadata.apply(state, {:register_segment, root, {root, 0}, [:a, :b, :c], 1}, 1)
    seal = {:seal_blocked_segment, {root, 0}, [:a, :b, :c], :b, 5, 9, 1, 1}
    {blocked, :ok} = Metadata.apply(blocked, seal, 1)
    assert Metadata.export_topic(blocked, "events").export_format == 18

    # what a seal says of its messages' TTL is what the current format, 21, adds
    {sealed, :ok} = Metadata.apply(batch_state, {:seal_segment, {root, 0}, 1, 9, 9, 1, [], :none}, 1)
    assert Metadata.export_topic(sealed, "events").export_format == Metadata.export_format()
    assert Metadata.export_format() == 21

    assert {_without, ^export} = Metadata.extract_topic(state, "events")

    legacy = Map.delete(export, :export_format)
    {inserted, :ok} = MetadataMachine.apply(meta(1), {:insert_topic, legacy}, Metadata.new())
    assert Metadata.get_topic(inserted, "events") == Metadata.get_topic(state, "events")
  end

  test "a purged topic's export is refused by a vnode below version 9, and kept whole at 9" do
    {state, {:ok, _root}} = Metadata.apply(Metadata.new(), {:create_topic, "events", 2})
    {state, {:ok, _moves}} = Metadata.apply(state, {:set_range_starts, "events", %{{"events", 0} => 1}})
    export = Metadata.export_topic(state, "events")
    empty = Metadata.new()

    assert {^empty, {:error, {:unsupported_export_format, 9, 8}}} =
             MetadataMachine.apply(meta(8), {:insert_topic, export}, empty)

    {inserted, :ok} = MetadataMachine.apply(meta(9), {:insert_topic, export}, empty)
    assert inserted.ranges[{"events", 0}] |> Metadata.logical_start() == 1
  end

  test "a held topic's export is refused by a vnode below version 11, and keeps its hold at 11" do
    {state, {:ok, _root}} = Metadata.apply(Metadata.new(), {:create_topic, "events", 2})
    {state, :ok} = Metadata.apply(state, {:set_topic_hold, "events", %{reason: "case 7", actor: "admin"}}, 42)
    export = Metadata.export_topic(state, "events")
    empty = Metadata.new()

    assert {^empty, {:error, {:unsupported_export_format, 11, 10}}} =
             MetadataMachine.apply(meta(10), {:insert_topic, export}, empty)

    {inserted, :ok} = MetadataMachine.apply(meta(11), {:insert_topic, export}, empty)
    assert Metadata.legal_hold(inserted, "events") == %{reason: "case 7", actor: "admin", since_ms: 42}
    assert {_inserted, {:error, :legal_hold}} = MetadataMachine.apply(meta(11), {:delete_topic, "events"}, inserted)
  end

  test "an export with lost offsets is refused by a vnode below version 15, and keeps them at 15" do
    {state, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "events", 2})
    export = state |> sealed_with_losses(root) |> Metadata.export_topic("events")
    empty = Metadata.new()

    assert {^empty, {:error, {:unsupported_export_format, 15, 14}}} =
             MetadataMachine.apply(meta(14), {:insert_topic, export}, empty)

    {inserted, :ok} = MetadataMachine.apply(meta(15), {:insert_topic, export}, empty)
    assert inserted |> Metadata.get_segment({root, 0}) |> Metadata.lost() == [{3, 2, :exact}]
  end

  # One single-copy segment of `root`, from 0 to 10, sealed with offsets 3 and 4 lost.
  defp sealed_with_losses(state, root) do
    {state, :ok} = Metadata.apply(state, {:register_segment, root, {root, 0}, [:a], 0}, 1)
    {state, :ok} = Metadata.apply(state, {:seal_segment, {root, 0}, 10, 800, 800, 2, [{3, 2, :exact}]})
    state
  end

  test "an export above the group's effective version is refused by the metadata machine" do
    {state, {:ok, _root}} = Metadata.apply(Metadata.new(), {:create_topic, "events", 2})
    newer = %{Metadata.export_topic(state, "events") | export_format: 2}
    empty = Metadata.new()

    assert {^empty, {:error, {:unsupported_export_format, 2, 1}}} =
             MetadataMachine.apply(meta(1), {:insert_topic, newer}, empty)
  end

  # --- command generators: plausible commands for each pure module, plus unknown ones ---

  defp command(pure), do: StreamData.one_of([known_command(pure), unknown_command()])

  defp hold_request do
    StreamData.one_of([
      StreamData.constant(nil),
      StreamData.fixed_map(%{reason: StreamData.member_of(["case 1", "", "a\nb"]), actor: StreamData.constant("admin")})
    ])
  end

  defp unknown_command do
    StreamData.one_of([
      StreamData.tuple({StreamData.constant(:bogus), StreamData.integer()}),
      StreamData.constant(:not_a_command),
      StreamData.constant("garbage")
    ])
  end

  defp known_command(Metadata) do
    topic = StreamData.member_of(["a", "b"])

    StreamData.one_of([
      StreamData.tuple({StreamData.constant(:create_topic), topic, StreamData.integer(1..3)}),
      StreamData.tuple({StreamData.constant(:seal_topic), topic}),
      StreamData.tuple({StreamData.constant(:delete_topic), topic}),
      # Introduced at version 14.
      StreamData.tuple({StreamData.constant(:retire_topic), topic}),
      # Introduced at version 20.
      StreamData.tuple({StreamData.constant(:retire_topic), topic, StreamData.integer(0..3)}),
      StreamData.tuple({StreamData.constant(:raise_floors), StreamData.integer(-1..3), StreamData.integer(0..3)}),
      StreamData.tuple({StreamData.constant(:set_topic_hold), topic, hold_request()}),
      StreamData.tuple({StreamData.constant(:begin_migration), topic}),
      StreamData.tuple({StreamData.constant(:end_migration), topic}),
      StreamData.tuple({StreamData.constant(:extract_topic), topic}),
      # Introduced at version 13: arcs that hold one topic, both, or neither, and one that is no arc.
      StreamData.tuple(
        {StreamData.member_of([:cede_arc, :reclaim_arc]),
         StreamData.member_of([{0, 7, 8}, {3, 1, 8}, {1, 3, 8}, {2, 2, 8}, {0, 9, 8}, :not_an_arc])}
      ),
      StreamData.tuple(
        {StreamData.constant(:commit_offset), StreamData.constant("g"), topic, StreamData.constant(%{})}
      ),
      # Introduced at version 4, so the property sees it refused below that and applied at it.
      StreamData.tuple({StreamData.constant(:bind_topic_policy), topic, StreamData.member_of(["p", nil])}),
      # The shape version 21 introduced, with an expiry that is one and one that is not.
      StreamData.map(
        StreamData.tuple({topic, StreamData.integer(0..3), StreamData.member_of([:none, {:all, 5}, :soon])}),
        fn {topic, length, expiry} -> {:seal_segment, {{topic, 0}, 0}, length, 9, 9, 1, [], expiry} end
      ),
      # Introduced at version 9 (#198).
      StreamData.tuple(
        {StreamData.constant(:set_range_starts), topic,
         StreamData.map_of(StreamData.tuple({topic, StreamData.integer(0..1)}), StreamData.integer(0..3), max_length: 2)}
      )
    ])
  end

  defp known_command(PolicyRegistry) do
    name = StreamData.member_of(["durable", "cheap"])

    policy =
      StreamData.member_of([
        %{},
        %{retention: %{max_age_ms: 1_000}},
        %{retention: %{max_bytes: 10}, spread_by: "rack"},
        # Refused by the registry, which is part of the contract: a refusal leaves the state unchanged.
        %{retention: %{max_bytes: "10GB"}}
      ])

    StreamData.one_of([
      StreamData.tuple({StreamData.constant(:define_policy), name, policy}),
      StreamData.tuple({StreamData.constant(:delete_policy), name})
    ])
  end

  defp known_command(Lease) do
    holder = StreamData.member_of([:n1, :n2])

    StreamData.one_of([
      StreamData.tuple({StreamData.constant(:acquire_or_renew), holder, StreamData.integer(1..50_000)}),
      StreamData.tuple({StreamData.constant(:release), holder, StreamData.integer(0..3)})
    ])
  end

  defp known_command(Ring) do
    topology = StreamData.map(StreamData.integer(0..3), &%{RingTopology.new(HashRing.new(), %{}) | version: &1})

    StreamData.one_of([
      StreamData.map(topology, &{:init, &1}),
      StreamData.map(
        StreamData.tuple({StreamData.integer(0..3), StreamData.integer(0..3), topology}),
        fn {expected, fence, topology} -> {:advance, expected, fence, topology} end
      )
    ])
  end

  defp known_command(UserRegistry) do
    user = StreamData.member_of(["alice", "bob"])

    StreamData.one_of([
      StreamData.tuple(
        {StreamData.constant(:put_user), user, StreamData.constant("hash"), StreamData.constant([:produce])}
      ),
      StreamData.tuple({StreamData.constant(:delete_user), user}),
      StreamData.tuple({StreamData.constant(:update_password), user, StreamData.constant("hash2")}),
      StreamData.map(user, &{:import_users, [{&1, "hash", [:consume]}]}),
      StreamData.map(
        StreamData.tuple({user, StreamData.integer(0..3), StreamData.member_of([nil, 1_000])}),
        fn {owner, seed, ttl} -> {:put_api_token, owner, "token", <<seed::256>>, ttl} end
      ),
      StreamData.map(user, &{:revoke_api_token, &1, "token"})
    ])
  end

  defp known_command(LockoutRegistry) do
    key = StreamData.tuple({StreamData.member_of(["alice", "bob"]), StreamData.constant({127, 0, 0, 1})})
    config = %{max_attempts: 2, base_duration_ms: 1_000, progressive: true}

    StreamData.one_of([
      StreamData.map(key, &{:failed_attempt, &1, config}),
      StreamData.map(key, &{:successful_auth, &1}),
      StreamData.map(StreamData.member_of(["alice", "bob"]), &{:unlock_user, &1}),
      StreamData.map(key, &{:unlock_key, &1}),
      StreamData.map(StreamData.integer(0..100_000), &{:cleanup, &1})
    ])
  end

  defp known_command(ClusterFlags) do
    StreamData.map(StreamData.member_of([:batch_format, :compaction]), &{:enable_flag, &1})
  end

  defp known_command(AclRegistry) do
    user = StreamData.member_of(["alice", "bob"])
    operation = StreamData.member_of([:produce, :consume])
    resource = StreamData.member_of([{:literal, "t"}, {:prefix, "t."}])

    StreamData.one_of([
      StreamData.tuple({StreamData.constant(:grant), user, operation, resource}),
      StreamData.tuple({StreamData.constant(:revoke), user, operation, resource}),
      StreamData.tuple({StreamData.constant(:revoke_user), user})
    ])
  end

  # --- the shapes of a module's @type command, read from its compiled typespecs ---

  defp command_keys(module) do
    {:ok, types} = Code.Typespec.fetch_types(module)
    {:type, {:command, ast, []}} = Enum.find(types, &match?({:type, {:command, _ast, []}}, &1))
    ast |> tuple_keys() |> MapSet.new()
  end

  defp tuple_keys({:type, _line, :union, members}), do: Enum.flat_map(members, &tuple_keys/1)

  defp tuple_keys({:type, _line, :tuple, [{:atom, _atom_line, tag} | rest]}), do: [{tag, length(rest) + 1}]
end
