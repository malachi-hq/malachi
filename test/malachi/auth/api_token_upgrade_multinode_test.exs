defmodule Malachi.Auth.ApiTokenUpgradeMultinodeTest do
  @moduledoc """
  The rolling upgrade of the API tokens, over real `ra` on peer nodes running the production user machine.

  `{:put_api_token, owner, name, hash, ttl_ms}` and `{:revoke_api_token, owner, name}` are introduced at
  machine version 16 so that a group whose members run different code never admits a token on some nodes
  and refuses it on others. A member pinned to 15 plays the previous release: while it is in the group every
  member refuses both, and deleting a user, whose effect grew to cover tokens without a new shape, still
  leaves every member with the same state. Lifting the pin applies the tokens everywhere with one leader
  stamp, and a full restart replays the log to the same state.
  """
  use ExUnit.Case, async: false

  @moduletag :multinode
  @moduletag timeout: 180_000

  import Malachi.Test.UpgradeGroup

  alias Malachi.Auth.UserMachine
  alias Malachi.Auth.UserRegistry
  alias Malachi.Cluster.MachineVersion
  alias Malachi.Test.RaPeers
  alias Malachi.Test.UpgradeGroup

  @introduced 16
  @older @introduced - 1
  @hash <<1::256>>
  @other <<2::256>>

  setup_all do
    RaPeers.ensure_distribution()
  end

  test "this build implements the version the tokens need" do
    assert MachineVersion.code_version() >= @introduced
  end

  test "a member on the previous release holds the tokens back on every member, and finalizing applies them" do
    group = UpgradeGroup.start(UserMachine, [nil, nil, @older], "token_upgrade")
    # A new group starts at version 0, which refuses a user with a role: the marker, in the oldest shape, goes first.
    barrier(group)
    await_effective(group, @older)
    for user <- ["ops", "gone"], do: assert({:ok, :ok} = command(group, {:put_user, user, "h", [], :viewer}))
    barrier(group)

    for {command, key} <- [
          {{:put_api_token, "ops", "scraper", @hash, nil}, {:put_api_token, 5}},
          {{:revoke_api_token, "ops", "scraper"}, {:revoke_api_token, 3}}
        ] do
      assert command(group, command) == {:ok, {:error, {:unsupported_command, key, @introduced, @older}}}
    end

    assert {:ok, :ok} = command(group, {:delete_user, "gone"})
    barrier(group)
    for state <- states(group), do: assert(UserRegistry.list_api_tokens(state) == [])
    assert_identical(group)

    restart(group, 2, nil)
    barrier(group)
    await_effective(group, MachineVersion.code_version())

    assert {:ok, :ok} = command(group, {:put_user, "ci", "h", [], :viewer})
    assert {:ok, :ok} = command(group, {:put_api_token, "ops", "scraper", @hash, 60_000})
    assert {:ok, :ok} = command(group, {:put_api_token, "ci", "build", @other, nil})
    barrier(group)

    # A token created through one member is known to all of them, with the expiry the leader stamped.
    tokens = for state <- states(group), do: UserRegistry.get_api_token(state, @hash)
    assert [{:ok, {%{expires_at: expires_at}, %{role: :viewer}}}] = Enum.uniq(tokens)
    assert is_integer(expires_at)

    # Deleting the owner drops the token in the same command, on every member.
    assert {:ok, :ok} = command(group, {:delete_user, "ci"})
    barrier(group)

    for state <- states(group),
        do: assert(UserRegistry.get_api_token(state, @other) == {:error, :token_not_found})

    assert_identical(group)

    before = hd(states(group))
    restart_all(group)
    marker = barrier(group)

    assert_identical(group)
    replayed = hd(states(group))
    assert replayed.api_tokens == before.api_tokens
    assert Map.delete(replayed.users, marker) == before.users
  end
end
