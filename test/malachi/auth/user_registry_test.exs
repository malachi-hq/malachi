defmodule Malachi.Auth.UserRegistryTest do
  use ExUnit.Case, async: true

  alias Malachi.Auth.ApiToken
  alias Malachi.Auth.UserRegistry, as: Reg

  defp put(state, username, hash, perms, now \\ 1000) do
    {state, reply} = Reg.apply(state, {:put_user, username, hash, perms}, now)
    {state, reply}
  end

  describe "put_user" do
    test "inserts a new user and stamps created_at/updated_at with `now`" do
      {state, reply} = put(Reg.new(), "admin", "h1", [:admin], 1000)
      assert reply == :ok
      assert Reg.get_user(state, "admin") == {:ok, {"admin", "h1", [:admin]}}
      assert [%{created_at: 1000, updated_at: 1000}] = Reg.export_users(state)
    end

    test "rejects a duplicate username, leaving the existing record untouched" do
      {state, :ok} = put(Reg.new(), "admin", "h1", [:admin], 1000)
      {state, reply} = put(state, "admin", "h2", [:produce], 2000)

      assert reply == {:error, :user_exists}
      # the original hash/permissions survive
      assert Reg.get_user(state, "admin") == {:ok, {"admin", "h1", [:admin]}}
    end
  end

  describe "delete_user" do
    test "removes a user and is idempotent on an absent one" do
      {state, :ok} = put(Reg.new(), "admin", "h1", [:admin])
      {state, reply} = Reg.apply(state, {:delete_user, "admin"}, 1)
      assert reply == :ok
      assert Reg.get_user(state, "admin") == {:error, :user_not_found}

      {state2, reply2} = Reg.apply(state, {:delete_user, "ghost"}, 1)
      assert reply2 == :ok
      assert state2 == state
    end
  end

  describe "update_password" do
    test "updates the hash and updated_at, keeping created_at and permissions" do
      {state, :ok} = put(Reg.new(), "admin", "h1", [:admin], 1000)
      {state, reply} = Reg.apply(state, {:update_password, "admin", "h2"}, 2000)

      assert reply == :ok
      assert Reg.get_user(state, "admin") == {:ok, {"admin", "h2", [:admin]}}
      assert [%{created_at: 1000, updated_at: 2000}] = Reg.export_users(state)
    end

    test "returns :user_not_found for a missing user" do
      {state, reply} = Reg.apply(Reg.new(), {:update_password, "ghost", "h"}, 1)
      assert reply == {:error, :user_not_found}
      assert state == Reg.new()
    end
  end

  describe "import_users" do
    test "imports new users, skips existing ones, and counts both" do
      {state, :ok} = put(Reg.new(), "admin", "h1", [:admin])

      to_import = [
        {"admin", "other", [:admin]},
        {"producer", "hp", [:produce]},
        {"consumer", "hc", [:consume]}
      ]

      {state, reply} = Reg.apply(state, {:import_users, to_import}, 5000)

      assert reply == {:ok, %{imported: 2, skipped: 1}}
      # existing user not overwritten
      assert Reg.get_user(state, "admin") == {:ok, {"admin", "h1", [:admin]}}
      assert Reg.get_user(state, "producer") == {:ok, {"producer", "hp", [:produce]}}
    end

    test "skips malformed entries (non-binary username or hash) without crashing" do
      {state, reply} = Reg.apply(Reg.new(), {:import_users, [{nil, "h", [:admin]}, {"ok", "h", [:consume]}]}, 1)
      assert reply == {:ok, %{imported: 1, skipped: 1}}
      assert Reg.get_user(state, "ok") == {:ok, {"ok", "h", [:consume]}}
    end
  end

  describe "queries" do
    test "list_users returns usernames and permissions but never hashes" do
      {state, :ok} = put(Reg.new(), "admin", "secret", [:admin])
      {state, :ok} = put(state, "app", "secret2", [:produce, :consume])

      users = Reg.list_users(state) |> Enum.sort_by(& &1.username)

      assert users == [
               %{username: "admin", permissions: [:admin], role: nil},
               %{username: "app", permissions: [:produce, :consume], role: nil}
             ]

      refute Enum.any?(users, &Map.has_key?(&1, :hash))
    end

    test "export_users renders permissions as strings with timestamps, no hashes" do
      {state, :ok} = put(Reg.new(), "app", "secret", [:produce, :consume], 1000)

      assert [
               %{
                 username: "app",
                 permissions: ["produce", "consume"],
                 role: nil,
                 created_at: 1000,
                 updated_at: 1000
               }
             ] = Reg.export_users(state)
    end

    test "get_principal returns permissions and role, never the hash" do
      {state, :ok} = Reg.apply(Reg.new(), {:put_user, "ops", "secret", [], :viewer}, 1)

      assert Reg.get_principal(state, "ops") == {:ok, %{username: "ops", permissions: [], role: :viewer}}
      assert Reg.get_principal(state, "ghost") == {:error, :user_not_found}
    end

    test "created_at tells users from strangers, and one created again from the one before" do
      {state, :ok} = Reg.apply(Reg.new(), {:put_user, "ops", "h", []}, 1)
      {state, :ok} = Reg.apply(state, {:update_password, "ops", "h2"}, 2)
      assert Reg.created_at(state, ["ops", "ghost"]) == %{"ops" => 1}

      {state, :ok} = Reg.apply(state, {:delete_user, "ops"}, 3)
      assert Reg.created_at(state, ["ops"]) == %{}
      {state, :ok} = Reg.apply(state, {:put_user, "ops", "h", []}, 4)
      assert Reg.created_at(state, ["ops"]) == %{"ops" => 4}
    end
  end

  describe "console roles (machine version 5)" do
    test "the three shapes are introduced at version 5, the older ones stay at 0" do
      versions = Reg.command_versions()

      assert versions[{:set_role, 3}] == 5
      assert versions[{:put_user, 5}] == 5
      assert versions[{:import_users_with_roles, 2}] == 5
      assert versions[{:put_user, 4}] == 0
      assert versions[{:import_users, 2}] == 0
    end

    test "put_user/5 stores the role; put_user/4 stores none" do
      {state, :ok} = Reg.apply(Reg.new(), {:put_user, "ed", "h", [:produce], :editor}, 1)
      {state, :ok} = put(state, "app", "h", [:produce])

      assert {:ok, %{role: :editor}} = Reg.get_principal(state, "ed")
      assert {:ok, %{role: nil}} = Reg.get_principal(state, "app")
      assert Reg.get_user(state, "ed") == {:ok, {"ed", "h", [:produce]}}
    end

    test "put_user/5 refuses a duplicate and an unknown role, changing nothing" do
      {state, :ok} = put(Reg.new(), "app", "h", [:produce])

      assert {^state, {:error, :user_exists}} = Reg.apply(state, {:put_user, "app", "h2", [], :viewer}, 2)
      assert {^state, {:error, :invalid_role}} = Reg.apply(state, {:put_user, "new", "h", [], :root}, 2)
      assert {^state, {:error, :invalid_role}} = Reg.apply(state, {:put_user, "new", "h", [], "viewer"}, 2)
    end

    test "set_role changes the role and updated_at, and nil removes it" do
      {state, :ok} = put(Reg.new(), "app", "h", [:produce], 1000)

      {state, :ok} = Reg.apply(state, {:set_role, "app", :viewer}, 2000)
      assert {:ok, %{role: :viewer, permissions: [:produce]}} = Reg.get_principal(state, "app")
      assert [%{created_at: 1000, updated_at: 2000, role: "viewer"}] = Reg.export_users(state)

      {state, :ok} = Reg.apply(state, {:set_role, "app", nil}, 3000)
      assert {:ok, %{role: nil}} = Reg.get_principal(state, "app")
    end

    test "set_role refuses an unknown user and an unknown role, changing nothing" do
      {state, :ok} = put(Reg.new(), "app", "h", [:produce])

      assert {^state, {:error, :user_not_found}} = Reg.apply(state, {:set_role, "ghost", :viewer}, 2)
      assert {^state, {:error, :invalid_role}} = Reg.apply(state, {:set_role, "app", :superuser}, 2)
    end

    test "import_users_with_roles imports roles, skips existing and malformed entries" do
      {state, :ok} = put(Reg.new(), "admin", "h1", [:admin])

      entries = [
        {"admin", "other", [:admin], :viewer},
        {"ops", "ho", [], :viewer},
        {"app", "ha", [:produce], nil},
        {"bad", "hb", [], :root},
        {nil, "hn", [], :viewer},
        {"short", "hs", []}
      ]

      {state, reply} = Reg.apply(state, {:import_users_with_roles, entries}, 5)

      assert reply == {:ok, %{imported: 2, skipped: 4}}
      assert {:ok, %{role: nil}} = Reg.get_principal(state, "admin")
      assert {:ok, %{role: :viewer, permissions: []}} = Reg.get_principal(state, "ops")
      assert {:ok, %{role: nil, permissions: [:produce]}} = Reg.get_principal(state, "app")
      assert Reg.get_principal(state, "bad") == {:error, :user_not_found}
    end

    test "a record written before version 5 reads as having no role" do
      # The state an older release left behind: a user map with no :role key at all.
      legacy = %Reg{users: %{"old" => %{hash: "h", permissions: [:consume], created_at: 1, updated_at: 1}}}

      assert Reg.get_principal(legacy, "old") == {:ok, %{username: "old", permissions: [:consume], role: nil}}
      assert [%{role: nil}] = Reg.list_users(legacy)
      assert [%{role: nil}] = Reg.export_users(legacy)

      {state, :ok} = Reg.apply(legacy, {:set_role, "old", :admin}, 2)
      assert {:ok, %{role: :admin}} = Reg.get_principal(state, "old")
    end
  end

  describe "API tokens (machine version 16)" do
    @hash <<1::256>>
    @other <<2::256>>

    defp with_owner(username \\ "ops", role \\ :viewer) do
      {state, :ok} = Reg.apply(Reg.new(), {:put_user, username, "secret", [:admin], role}, 1)
      state
    end

    defp with_token(state \\ with_owner(), owner \\ "ops", name \\ "scraper", hash \\ @hash, ttl \\ nil) do
      {state, :ok} = Reg.apply(state, {:put_api_token, owner, name, hash, ttl}, 1_000)
      state
    end

    test "both shapes are introduced at version 16" do
      assert %{{:put_api_token, 5} => 16, {:revoke_api_token, 3} => 16} = Reg.command_versions()
    end

    test "a token is stored by its hash, stamped with `now`, and read with its owner's principal" do
      state = with_token()

      assert Reg.get_api_token(state, @hash) ==
               {:ok,
                {%{owner: "ops", name: "scraper", created_at: 1_000, expires_at: nil},
                 %{username: "ops", permissions: [:admin], role: :viewer}}}

      assert Reg.get_api_token(state, @other) == {:error, :token_not_found}
    end

    test "a lifetime counts from the leader's stamp" do
      state = with_token(with_owner(), "ops", "scraper", @hash, 500)
      assert {:ok, {%{expires_at: 1_500}, _owner}} = Reg.get_api_token(state, @hash)
    end

    test "a refused token changes nothing: no owner, name or hash taken, anything malformed" do
      state = with_token()

      for {command, reason} <- [
            {{:put_api_token, "ghost", "x", @other, nil}, :user_not_found},
            {{:put_api_token, "ops", "scraper", @other, nil}, :token_exists},
            {{:put_api_token, "ops", "x", @hash, nil}, :token_exists},
            {{:put_api_token, "ops", "bad name", @other, nil}, :invalid_token},
            {{:put_api_token, "ops", "x", "short", nil}, :invalid_token},
            {{:put_api_token, "ops", "x", @other, 0}, :invalid_token},
            {{:put_api_token, "ops", "x", @other, 3651 * 86_400_000}, :invalid_token}
          ] do
        assert Reg.apply(state, command, 2_000) == {state, {:error, reason}}
      end
    end

    test "the same name is free for another owner" do
      {state, :ok} = Reg.apply(with_token(), {:put_user, "ci", "h", []}, 1)
      state = with_token(state, "ci", "scraper", @other)
      assert [%{owner: "ci"}, %{owner: "ops"}] = Reg.list_api_tokens(state)
    end

    test "revoking removes exactly that token, and frees its name" do
      state = with_token(with_token(), "ops", "ci", @other)

      {revoked, :ok} = Reg.apply(state, {:revoke_api_token, "ops", "scraper"}, 2)
      assert Reg.get_api_token(revoked, @hash) == {:error, :token_not_found}
      assert {:ok, _token} = Reg.get_api_token(revoked, @other)

      assert Reg.apply(revoked, {:revoke_api_token, "ops", "scraper"}, 3) == {revoked, {:error, :token_not_found}}
      assert {_state, :ok} = Reg.apply(revoked, {:put_api_token, "ops", "scraper", <<3::256>>, nil}, 4)
    end

    test "deleting a user deletes their tokens and no one else's, and a recreated user inherits none" do
      {state, :ok} = Reg.apply(with_token(), {:put_user, "ci", "h", []}, 1)
      state = with_token(state, "ci", "scraper", @other)

      {state, :ok} = Reg.apply(state, {:delete_user, "ops"}, 2)
      {state, :ok} = Reg.apply(state, {:put_user, "ops", "h2", [], :admin}, 3)

      assert Reg.get_api_token(state, @hash) == {:error, :token_not_found}
      assert [%{owner: "ci"}] = Reg.list_api_tokens(state)
    end

    test "the owner's role is read as it is now, not as it was when the token was created" do
      {state, :ok} = Reg.apply(with_token(), {:set_role, "ops", nil}, 2)
      assert {:ok, {_token, %{role: nil}}} = Reg.get_api_token(state, @hash)
    end

    test "the list and the export show metadata and digest, never the hash" do
      state = with_token()
      entry = %{name: "scraper", created_at: 1_000, expires_at: nil, digest: ApiToken.digest(@hash)}

      assert Reg.list_api_tokens(state) == [Map.put(entry, :owner, "ops")]
      assert [%{username: "ops", api_tokens: [^entry]} = exported] = Reg.export_users(state)
      assert {:ok, _json} = Jason.encode(exported)
      refute inspect(exported, limit: :infinity) =~ inspect(@hash)
    end

    test "a state from before version 16, without the key, reads, deletes, creates and revokes" do
      legacy = Map.delete(with_owner(), :api_tokens)

      assert Reg.get_api_token(legacy, @hash) == {:error, :token_not_found}
      assert Reg.list_api_tokens(legacy) == []
      assert [%{api_tokens: []}] = Reg.export_users(legacy)
      assert Reg.apply(legacy, {:revoke_api_token, "ops", "x"}, 2) == {legacy, {:error, :token_not_found}}

      {deleted, :ok} = Reg.apply(legacy, {:delete_user, "ops"}, 2)
      refute Map.has_key?(deleted, :api_tokens)

      {created, :ok} = Reg.apply(legacy, {:put_api_token, "ops", "x", @hash, nil}, 2)
      assert {:ok, _token} = Reg.get_api_token(created, @hash)
    end
  end

  describe "replication safety" do
    test "the same command log at the same `now` yields the same state (deterministic)" do
      log = [
        {{:put_user, "a", "ha", [:admin]}, 1000},
        {{:put_user, "b", "hb", [:produce]}, 1001},
        {{:update_password, "a", "ha2"}, 1002},
        {{:delete_user, "b"}, 1003},
        {{:import_users, [{"c", "hc", [:consume]}]}, 1004},
        {{:put_user, "d", "hd", [], :viewer}, 1005},
        {{:set_role, "c", :editor}, 1006},
        {{:import_users_with_roles, [{"e", "he", [:produce], :admin}]}, 1007},
        {{:put_api_token, "d", "scraper", <<1::256>>, 5_000}, 1008},
        {{:put_api_token, "e", "ci", <<2::256>>, nil}, 1009},
        {{:revoke_api_token, "e", "ci"}, 1010}
      ]

      replay = fn -> Enum.reduce(log, Reg.new(), fn {cmd, now}, st -> elem(Reg.apply(st, cmd, now), 0) end) end
      assert replay.() == replay.()
    end

    test "an unknown command is a no-op error, never a crash" do
      state = Reg.new()
      assert {^state, {:error, :unknown_command}} = Reg.apply(state, {:bogus, "x"}, 1)
    end
  end
end
