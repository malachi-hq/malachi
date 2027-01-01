defmodule Malachi.Cluster.BindTopicPolicyCasUpgradeMultinodeTest do
  @moduledoc """
  The rolling upgrade of the compare-and-set binding, `{:bind_topic_policy, topic, name, expected}`, over
  real `ra` on peer nodes running the production metadata machine.

  It is introduced at machine version 17. A member pinned to 16 plays the previous release: while it is in
  the group, every member refuses the new shape the same way and the plain binding goes on applying.
  Lifting the pin finalizes the upgrade, the compare-and-set binding applies and refuses a stale
  expectation everywhere, and a full restart replays the log to the same state on every member.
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

  @introduced 17
  @older @introduced - 1

  setup_all do
    RaPeers.ensure_distribution()
  end

  test "a member on the previous release holds the binding back on every member, and finalizing applies it" do
    group = UpgradeGroup.start(MetadataMachine, [nil, nil, @older], "bind_cas_upgrade")
    assert {:ok, {:ok, _root}} = command(group, {:create_topic, "events", 4})
    barrier(group)
    await_effective(group, @older)

    expected = Metadata.binding(hd(states(group)), "events")

    assert command(group, {:bind_topic_policy, "events", "durable", expected}) ==
             {:ok, {:error, {:unsupported_command, {:bind_topic_policy, 4}, @introduced, @older}}}

    barrier(group)
    for state <- states(group), do: assert(Metadata.topic_policy_name(state, "events") == nil)
    assert_identical(group)

    restart(group, 2, nil)
    barrier(group)
    await_effective(group, MachineVersion.code_version())

    assert {:ok, {:error, :binding_changed}} =
             command(group, {:bind_topic_policy, "events", "durable", %{expected | policy: "other"}})

    assert {:ok, :ok} = command(group, {:bind_topic_policy, "events", "durable", expected})
    barrier(group)
    for state <- states(group), do: assert(Metadata.topic_policy_name(state, "events") == "durable")
    assert_identical(group)

    before = hd(states(group))
    restart_all(group)
    marker = barrier(group)

    assert_identical(group)
    assert Map.delete(hd(states(group)).topics, marker) == before.topics
  end
end
