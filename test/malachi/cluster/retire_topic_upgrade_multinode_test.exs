defmodule Malachi.Cluster.RetireTopicUpgradeMultinodeTest do
  @moduledoc """
  The rolling upgrade of the delete that names the topic's root range, `{:retire_topic, topic, root_seq}`, over real
  `ra` on peer nodes running the production metadata machine.

  It is introduced at machine version 20. A member pinned to 19 plays the previous release: while it is in the group,
  every member refuses the delete the same way and the topic stays. Lifting the pin finalizes the upgrade: the delete
  of another topic of the name is refused, the right one applies everywhere, and a full restart replays the log to the
  same state on every member.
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

  @introduced 20
  @older @introduced - 1

  setup_all do
    RaPeers.ensure_distribution()
  end

  test "a member on the previous release holds the delete back on every member, and finalizing applies it" do
    group = UpgradeGroup.start(MetadataMachine, [nil, nil, @older], "retire_topic_upgrade")
    assert {:ok, {:ok, {"events", root}}} = command(group, {:create_topic, "events", 4})
    barrier(group)
    await_effective(group, @older)

    assert command(group, {:retire_topic, "events", root}) ==
             {:ok, {:error, {:unsupported_command, {:retire_topic, 3}, @introduced, @older}}}

    barrier(group)
    for state <- states(group), do: assert(Metadata.get_topic(state, "events"))
    assert_identical(group)

    restart(group, 2, nil)
    barrier(group)
    await_effective(group, MachineVersion.code_version())

    assert command(group, {:retire_topic, "events", root + 1}) == {:ok, {:error, :topic_changed}}
    assert command(group, {:retire_topic, "events", root}) == {:ok, :ok}
    barrier(group)
    for state <- states(group), do: assert(Metadata.get_topic(state, "events") == nil)
    assert_identical(group)

    before = hd(states(group))
    restart_all(group)
    marker = barrier(group)

    assert_identical(group)
    assert Map.delete(hd(states(group)).topics, marker) == before.topics
  end
end
