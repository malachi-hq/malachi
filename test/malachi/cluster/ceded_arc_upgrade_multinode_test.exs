defmodule Malachi.Cluster.CededArcUpgradeMultinodeTest do
  @moduledoc """
  The rolling upgrade of the arc a vnode cedes in a split, over real `ra` on peer nodes running the production
  metadata machine.

  `{:cede_arc, arc}` is introduced at machine version 13 so that a group whose members run different code never
  refuses a topic's commands on some replicas while the others apply them. A member pinned to 12 plays the
  previous release: while it is in the group every member refuses the ceding the same way and keeps taking the
  commands. Lifting the pin finalizes the upgrade, and a full restart replays the log to the same state.
  """
  use ExUnit.Case, async: false

  @moduletag :multinode
  @moduletag timeout: 180_000

  import Malachi.Test.UpgradeGroup

  alias Malachi.Cluster.MachineVersion
  alias Malachi.Cluster.MetadataMachine
  alias Malachi.Metadata
  alias Malachi.Test.RaPeers
  alias Malachi.Test.UpgradeGroup

  @introduced 13
  @older @introduced - 1
  @size 4_294_967_296

  setup_all do
    RaPeers.ensure_distribution()
  end

  test "this build implements the version the ceding needs" do
    assert MachineVersion.code_version() >= @introduced
  end

  test "a member on the previous release holds the ceding back on every member, and finalizing applies it" do
    at = :erlang.phash2("events", @size)
    cede = {:cede_arc, {at - 1, at, @size}}

    group = UpgradeGroup.start(MetadataMachine, [nil, nil, @older], "cede_upgrade")
    barrier(group)
    await_effective(group, @older)

    refused = command(group, cede)
    assert refused == {:ok, {:error, {:unsupported_command, {:cede_arc, 2}, @introduced, @older}}}
    assert {:ok, {:ok, 1}} = command(group, {:open_group, "before", "events"})
    barrier(group)
    for state <- states(group), do: assert(Metadata.group_fence(state, "before", "events").epoch == 1)
    assert_identical(group)

    restart(group, 2, nil)
    barrier(group)
    await_effective(group, MachineVersion.code_version())

    assert command(group, cede) == {:ok, :ok}
    assert command(group, {:open_group, "after", "events"}) == {:ok, {:error, :migrating}}
    assert command(group, {:create_topic, "events", 4}) == {:ok, {:error, :migrating}}
    barrier(group)
    for state <- states(group), do: assert(Metadata.group_fence(state, "after", "events").epoch == 0)
    assert_identical(group)

    # The whole log replays: the refusal at 12, the group opened before the ceding, and the refusals after it.
    before = hd(states(group))
    restart_all(group)
    barrier(group)

    assert_identical(group)
    replayed = hd(states(group))
    assert replayed.ceded_arcs == before.ceded_arcs
    assert replayed.group_fences == before.group_fences
    assert command(group, {:create_topic, "events", 4}) == {:ok, {:error, :migrating}}
  end
end
