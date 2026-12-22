defmodule Malachi.Cluster.SealBlockedUpgradeMultinodeTest do
  @moduledoc """
  The rolling upgrade of the seal an operator orders for a blocked segment, `:seal_blocked_segment`, over real
  `ra` on peer nodes running the production metadata machine.

  It is introduced at machine version 18. A member pinned to 17 plays the previous release: while it is in the
  group, every member refuses the command the same way and the segment stays active everywhere, while the seals of
  that release go on applying. Lifting the pin finalizes the upgrade, the seal applies everywhere, and a full
  restart replays a log that holds both to the same state on every member.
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

  @introduced 18
  @older @introduced - 1
  @set [:a, :b, :c]

  setup_all do
    RaPeers.ensure_distribution()
  end

  test "a member on the previous release holds the seal back on every member, and finalizing applies it" do
    group = UpgradeGroup.start(MetadataMachine, [nil, nil, @older], "seal_blocked_upgrade")
    assert {:ok, {:ok, root}} = command(group, {:create_topic, "events", 4})
    first = {root, 0}
    blocked = {root, 1}
    assert {:ok, :ok} = command(group, {:register_segment, root, first, @set, 0})
    assert {:ok, :ok} = command(group, {:seal_segment, first, 10, 100, 1})
    assert {:ok, :ok} = command(group, {:register_segment, root, blocked, @set, 10})
    barrier(group)
    await_effective(group, @older)

    seal = {:seal_blocked_segment, blocked, @set, :b, 15, 900, 50, 2}

    assert command(group, seal) ==
             {:ok, {:error, {:unsupported_command, {:seal_blocked_segment, 8}, @introduced, @older}}}

    # so is a registration that names the primary's process, which the frontend then sends without it
    named = Metadata.register_command(root, {root, 2}, @set, 900, :record, <<1::128>>)

    assert command(group, named) ==
             {:ok, {:error, {:unsupported_command, {:register_segment, 7}, @introduced, @older}}}

    barrier(group)
    for state <- states(group), do: assert(Metadata.get_segment(state, blocked).state == :active)
    assert_identical(group)

    restart(group, 2, nil)
    barrier(group)
    await_effective(group, MachineVersion.code_version())

    assert {:ok, :ok} = command(group, seal)
    assert {:ok, :ok} = command(group, named)
    barrier(group)

    for state <- states(group) do
      assert %{state: :sealed, replica_set: [:b, :a, :c]} = segment = Metadata.get_segment(state, blocked)
      assert Metadata.readable_end(segment) == 15
      refute Metadata.sealed_blocked?(Metadata.get_segment(state, first))
      assert Metadata.get_segment(state, {root, 2}).opened_by == <<1::128>>
    end

    assert_identical(group)

    before = hd(states(group))
    restart_all(group)
    barrier(group)

    assert_identical(group)
    assert hd(states(group)).segments == before.segments
  end
end
