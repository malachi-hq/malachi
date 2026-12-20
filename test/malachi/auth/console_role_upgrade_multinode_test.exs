defmodule Malachi.Auth.ConsoleRoleUpgradeMultinodeTest do
  @moduledoc """
  The rolling upgrade of the console roles (#228), over real `ra` on peer nodes running the production user
  machine.

  `{:set_role, username, role}`, the five element `put_user` and `{:import_users_with_roles, entries}` are
  introduced at machine version 5 so that a group whose members run different code never applies them on
  some replicas and refuses them on others. A member pinned to 4 plays the previous release: while it is in
  the group, the effective version stays at 4 and every member refuses the three the same way, while the
  older shapes (a user created without a role) keep applying. Lifting the pin finalizes the upgrade, the
  roles apply everywhere, and a full restart replays the log to the same state on every member.
  """
  use ExUnit.Case, async: false

  @moduletag :multinode
  @moduletag timeout: 180_000

  import Malachi.Test.UpgradeGroup

  alias Malachi.Auth.UserMachine
  alias Malachi.Auth.UserRegistry
  alias Malachi.Auth.UserStore
  alias Malachi.Cluster.MachineVersion
  alias Malachi.Test.RaPeers
  alias Malachi.Test.UpgradeGroup

  @introduced 5
  @older @introduced - 1

  setup_all do
    RaPeers.ensure_distribution()
  end

  test "this build implements the version the roles need" do
    assert MachineVersion.code_version() >= @introduced
  end

  test "a member on the previous release holds the roles back on every member, and finalizing applies them" do
    group = UpgradeGroup.start(UserMachine, [nil, nil, @older], "role_upgrade")
    assert {:ok, :ok} = command(group, {:put_user, "alice", "h", [:produce]})
    barrier(group)
    await_effective(group, @older)

    refusals = [
      {{:set_role, "alice", :viewer}, {:set_role, 3}},
      {{:put_user, "bob", "h", [], :editor}, {:put_user, 5}},
      {{:import_users_with_roles, [{"carol", "h", [], :admin}]}, {:import_users_with_roles, 2}}
    ]

    for {command, key} <- refusals do
      assert command(group, command) == {:ok, {:error, {:unsupported_command, key, @introduced, @older}}}
    end

    # The older shape still applies: creating a user without a role does not wait for the upgrade.
    assert {:ok, :ok} = command(group, {:put_user, "dave", "h", [:consume]})

    # An import whose only role is unknown is sent in the older shape, so it applies instead of being
    # refused whole: the bad entry is skipped before the command is chosen (UserStore.import_command/1).
    {import, 1} =
      UserStore.import_command([
        %{"username" => "erin", "password_hash" => "h", "permissions" => ["produce"]},
        %{"username" => "frank", "password_hash" => "h", "permissions" => [], "role" => "root"}
      ])

    assert {:ok, {:ok, %{imported: 1, skipped: 0}}} = command(group, import)
    barrier(group)

    for state <- states(group) do
      assert {:ok, %{role: nil}} = UserRegistry.get_principal(state, "alice")
      assert {:error, :user_not_found} = UserRegistry.get_principal(state, "bob")
      assert {:error, :user_not_found} = UserRegistry.get_principal(state, "carol")
      assert {:ok, %{role: nil}} = UserRegistry.get_principal(state, "dave")
      assert {:ok, %{role: nil, permissions: [:produce]}} = UserRegistry.get_principal(state, "erin")
      assert {:error, :user_not_found} = UserRegistry.get_principal(state, "frank")
    end

    assert_identical(group)

    # With no pin left the group reaches this build's version, which is the introducing one or a later
    # release's: the command applies either way.
    restart(group, 2, nil)
    barrier(group)
    await_effective(group, MachineVersion.code_version())

    assert {:ok, :ok} = command(group, {:set_role, "alice", :viewer})
    assert {:ok, :ok} = command(group, {:put_user, "bob", "h", [], :editor})

    assert {:ok, {:ok, %{imported: 1, skipped: 0}}} =
             command(group, {:import_users_with_roles, [{"carol", "h", [], :admin}]})

    barrier(group)

    for state <- states(group) do
      assert {:ok, %{role: :viewer}} = UserRegistry.get_principal(state, "alice")
      assert {:ok, %{role: :editor}} = UserRegistry.get_principal(state, "bob")
      assert {:ok, %{role: :admin}} = UserRegistry.get_principal(state, "carol")
    end

    assert_identical(group)

    # Every member goes down before any comes back: the whole log, refusals and roles, replays.
    before = hd(states(group))
    restart_all(group)
    marker = barrier(group)

    assert_identical(group)
    assert Map.delete(hd(states(group)).users, marker) == before.users
  end
end
