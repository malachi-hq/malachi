defmodule Malachi.Cluster.PolicyCasUpgradeMultinodeTest do
  @moduledoc """
  The rolling upgrade of the compare-and-set forms of the policy commands, over real `ra` on peer nodes
  running the production policy machine.

  `{:define_policy, name, policy, expected}` and `{:delete_policy, name, expected}` are introduced at
  machine version 17 so that a group whose members run different code never applies them on some
  replicas and refuses them on others. A member pinned to 16 plays the previous release: while it is in the
  group, the effective version stays at 16 and every member refuses the new shapes the same way, while the
  plain forms go on applying. Lifting the pin finalizes the upgrade, the compare-and-set forms apply and
  refuse a stale expectation everywhere, and a full restart replays the log to the same state on every
  member.
  """
  use ExUnit.Case, async: false

  @moduletag :multinode
  @moduletag timeout: 180_000

  import Malachi.Test.UpgradeGroup

  alias Malachi.Cluster.MachineVersion
  alias Malachi.Cluster.PolicyMachine
  alias Malachi.Cluster.PolicyRegistry
  alias Malachi.Test.RaPeers
  alias Malachi.Test.UpgradeGroup

  @introduced 17
  @older @introduced - 1

  setup_all do
    RaPeers.ensure_distribution()
  end

  test "this build implements the version the compare-and-set forms need" do
    assert MachineVersion.code_version() >= @introduced
  end

  test "a member on the previous release holds the forms back on every member, and finalizing applies them" do
    group = UpgradeGroup.start(PolicyMachine, [nil, nil, @older], "policy_cas_upgrade")
    # The policy commands need a version above 0, so the group settles before the first one.
    await_effective(group, @older)
    assert {:ok, :ok} = command(group, {:define_policy, "durable", %{spread_by: "rack"}})
    barrier(group)

    assert command(group, {:define_policy, "durable", %{spread_by: "dc"}, %{spread_by: "rack"}}) ==
             {:ok, {:error, {:unsupported_command, {:define_policy, 4}, @introduced, @older}}}

    assert command(group, {:delete_policy, "durable", %{spread_by: "rack"}}) ==
             {:ok, {:error, {:unsupported_command, {:delete_policy, 3}, @introduced, @older}}}

    barrier(group)
    for state <- states(group), do: assert(PolicyRegistry.get(state, "durable") == %{spread_by: "rack"})
    assert_identical(group)

    restart(group, 2, nil)
    barrier(group)
    await_effective(group, MachineVersion.code_version())

    # A stale expectation is refused on every member, the current one applies.
    assert {:ok, {:error, :policy_changed}} =
             command(group, {:define_policy, "durable", %{spread_by: "dc"}, %{spread_by: "az"}})

    assert {:ok, :ok} = command(group, {:define_policy, "durable", %{spread_by: "dc"}, %{spread_by: "rack"}})
    assert {:ok, :ok} = command(group, {:define_policy, "other", %{}, nil})
    assert {:ok, :ok} = command(group, {:delete_policy, "other", %{}})
    barrier(group)

    for state <- states(group) do
      assert PolicyRegistry.get(state, "durable") == %{spread_by: "dc"}
      assert PolicyRegistry.get(state, "other") == nil
    end

    assert_identical(group)

    # Every member goes down before any comes back: the whole log, refusals and changes, replays.
    before = hd(states(group))
    restart_all(group)
    marker = barrier(group)

    assert_identical(group)
    assert Map.delete(PolicyRegistry.all(hd(states(group))), marker) == PolicyRegistry.all(before)
  end
end
