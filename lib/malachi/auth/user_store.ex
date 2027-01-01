defmodule Malachi.Auth.UserStore do
  @moduledoc """
  The cluster's user store: a thin **facade** over the ra-replicated user cluster
  (`Malachi.Auth.UserServer`). Replaces the old node-local Mnesia store: users now replicate across the
  cluster, so a user created on one node exists on every node.

  Stateless: the cluster name is fixed and the local server id is `{name, node()}`. `Malachi.Application`
  starts the ra cluster and a reconciler at boot; this module just routes CRUD to it: **writes** go through
  the log (consensus); **reads** come from the local replica (`:ra.local_query`, fast and eventually
  consistent). The public API (`insert_user`/`set_role`/`delete_user`/`update_password`/`get_user`/
  `get_principal`/`list_users`/`export_users`/`import_users`, and `put_api_token`/`revoke_api_token`/
  `get_api_token`/`list_api_tokens`) keeps `Malachi.Auth` and its callers agnostic
  to the backend.

  The console role arrived at machine version 5 (`Malachi.Auth.UserRegistry`). A write that carries no role
  uses the older command shape, so creating or importing a user without a role keeps working on a cluster
  still mid upgrade; only a write that carries a role can meet the version refusal.
  """

  alias Malachi.Auth.ApiToken
  alias Malachi.Auth.ConsoleRole
  alias Malachi.Auth.Isolation
  alias Malachi.Auth.UserRegistry
  alias Malachi.Auth.UserServer

  # The dedicated ra cluster's name (see Malachi.Application). Reads/writes address the local member.
  @cluster Malachi.LogUsers

  @doc "The user cluster's ra cluster name."
  @spec cluster_name() :: atom()
  def cluster_name, do: @cluster

  @doc """
  Inserts a new user, holding console `role` when it is not `nil`. Returns `:ok`, `{:error, :user_exists}`,
  `{:error, :invalid_role}`, a version refusal (see `Malachi.Cluster.MachineVersion.refusal?/1`) for a role
  on a cluster below version 5, or `{:error, reason}` when the store is unreachable.
  """
  @spec insert_user(String.t(), String.t(), [atom()], ConsoleRole.t() | nil) :: :ok | {:error, term()}
  def insert_user(username, password_hash, permissions, role \\ nil)

  def insert_user(username, password_hash, permissions, nil) do
    unwrap(UserServer.put_user(server_id(), username, password_hash, permissions))
  end

  def insert_user(username, password_hash, permissions, role) do
    unwrap(UserServer.put_user(server_id(), username, password_hash, permissions, role))
  end

  @doc """
  Sets a user's console role, or removes it with `nil`. Returns `:ok`, `{:error, :user_not_found}`,
  `{:error, :invalid_role}`, a version refusal, or `{:error, reason}` when the store is unreachable.
  """
  @spec set_role(String.t(), ConsoleRole.t() | nil) :: :ok | {:error, term()}
  def set_role(username, role), do: unwrap(UserServer.set_role(server_id(), username, role))

  @doc "Deletes a user (idempotent). Returns `:ok`."
  @spec delete_user(String.t()) :: :ok | {:error, atom()}
  def delete_user(username), do: unwrap(UserServer.delete_user(server_id(), username))

  @doc "Updates a user's password hash. Returns `:ok` or `{:error, :user_not_found}`."
  @spec update_password(String.t(), String.t()) :: :ok | {:error, atom()}
  def update_password(username, new_password_hash) do
    unwrap(UserServer.update_password(server_id(), username, new_password_hash))
  end

  @doc """
  Stores an API token by its hash, living `ttl_ms` from the commit, or forever with `nil`. Returns `:ok`,
  `{:error, :user_not_found | :token_exists | :invalid_token}`, a version refusal on a cluster below
  machine version 16, or `{:error, reason}` when the store is unreachable.
  """
  @spec put_api_token(String.t(), String.t(), ApiToken.hash(), pos_integer() | nil) :: :ok | {:error, term()}
  def put_api_token(owner, name, hash, ttl_ms),
    do: unwrap(UserServer.put_api_token(server_id(), owner, name, hash, ttl_ms))

  @doc "Deletes an API token. Returns `:ok`, `{:error, :token_not_found}`, or as `put_api_token/4`."
  @spec revoke_api_token(String.t(), String.t()) :: :ok | {:error, term()}
  def revoke_api_token(owner, name), do: unwrap(UserServer.revoke_api_token(server_id(), owner, name))

  @doc """
  Reads the API token stored under `hash` and its owner's principal from the local replica, in one query.
  `{:error, :token_not_found}` when there is none; the caller checks expiry.
  """
  @spec get_api_token(ApiToken.hash()) ::
          {:ok, {UserRegistry.api_token(), UserRegistry.principal()}} | {:error, term()}
  def get_api_token(hash), do: admitting(fn -> UserServer.get_api_token(server_id(), hash) end)

  @doc """
  Lists every API token, without hashes. Unlike `list_users/0` it reports an unreachable replica: an
  operator reading an empty list would conclude that nothing is left to revoke.
  """
  @spec list_api_tokens() :: {:ok, [UserRegistry.api_token_entry()]} | {:error, term()}
  def list_api_tokens, do: UserServer.list_api_tokens(server_id())

  @doc "Reads a user as `{username, hash, permissions}` from the local replica, or `{:error, :user_not_found}`."
  @spec get_user(String.t()) :: {:ok, {String.t(), String.t(), [atom()]}} | {:error, atom()}
  def get_user(username), do: admitting(fn -> UserServer.get_user(server_id(), username) end)

  @doc """
  Reads a user's permissions and console role (no hash) from the local replica as
  `%{username, permissions, role}`, or `{:error, :user_not_found}`.
  """
  @spec get_principal(String.t()) :: {:ok, map()} | {:error, term()}
  def get_principal(username), do: admitting(fn -> UserServer.get_principal(server_id(), username) end)

  @doc """
  When each of `usernames` was created, by name, from the local replica: one that is left out is not a user there.
  An unreachable replica is `{:error, reason}`, which says nothing about any of them.
  """
  @spec created_at([String.t()]) :: {:ok, %{String.t() => integer()}} | {:error, term()}
  def created_at(usernames), do: UserServer.created_at(server_id(), usernames)

  @doc "Lists all users (no hashes) as `%{username, permissions, role}` maps."
  @spec list_users() :: [map()]
  def list_users do
    case fetch_users() do
      {:ok, users} -> users
      {:error, _reason} -> []
    end
  end

  @doc """
  `list_users/0` for a caller that must not show an empty list nobody read: an unreachable replica is
  `{:error, reason}`.
  """
  @spec fetch_users() :: {:ok, [map()]} | {:error, term()}
  def fetch_users, do: UserServer.list_users(server_id())

  @doc "Exports all users (no hashes) as JSON-serializable maps. Returns `{:ok, list}`."
  @spec export_users() :: {:ok, [map()]} | {:error, atom()}
  def export_users do
    case UserServer.export_users(server_id()) do
      {:ok, users} -> {:ok, users}
      {:error, reason} -> {:error, reason}
    end
  end

  @doc """
  Imports users from a list of maps (each `:username`, `:password_hash`, `:permissions` and an optional
  `:role`; string keys also accepted, so an `export_users/0` round trips). Existing and malformed entries,
  including an unknown role, are skipped. When no entry carries a role the older command shape is used, so
  an import without roles works on a cluster still below version 5. Returns
  `{:ok, %{imported: n, skipped: n}}`, a version refusal, or `{:error, reason}`.
  """
  @spec import_users([map()]) :: {:ok, map()} | {:error, term()}
  def import_users(users) when is_list(users) do
    {command, skipped_here} = import_command(users)

    reply =
      case command do
        {:import_users, entries} -> UserServer.import_users(server_id(), entries)
        {:import_users_with_roles, entries} -> UserServer.import_users_with_roles(server_id(), entries)
      end

    case reply do
      {:ok, {:ok, counts}} -> {:ok, %{counts | skipped: counts.skipped + skipped_here}}
      {:ok, other} -> other
      {:error, reason} -> {:error, reason}
    end
  end

  @doc """
  The registry command an import of `users` (the maps `import_users/1` takes) is sent as, and how many
  entries were skipped before it for an unknown role. An entry with an unknown role is dropped here, before
  the command is chosen, so it cannot push an import that is otherwise free of roles onto the version 5
  command, which a cluster still below 5 refuses whole. With no role left, the command is the version 0
  `{:import_users, entries}`.
  """
  @spec import_command([map()]) ::
          {{:import_users, [tuple()]} | {:import_users_with_roles, [tuple()]}, non_neg_integer()}
  def import_command(users) when is_list(users) do
    {entries, bad_roles} = users |> Enum.map(&to_entry/1) |> Enum.split_with(&ConsoleRole.valid?(elem(&1, 3)))

    command =
      if Enum.all?(entries, &match?({_username, _hash, _permissions, nil}, &1)),
        do: {:import_users, Enum.map(entries, fn {u, h, p, nil} -> {u, h, p} end)},
        else: {:import_users_with_roles, entries}

    {command, length(bad_roles)}
  end

  @doc "Whether the majority of the store's members answers within `timeout` ms."
  @spec majority_reached?(pos_integer()) :: boolean()
  def majority_reached?(timeout), do: UserServer.majority_reached?(server_id(), timeout)

  # -- Private --

  # The three reads that admit someone. On a node cut off for longer than it may be (`Malachi.Auth.Isolation`) the
  # replica is as good as unreadable for them.
  defp admitting(read), do: if(Isolation.isolated?(), do: {:error, :node_isolated}, else: read.())

  defp server_id, do: {@cluster, node()}

  # Unwraps a UserServer command result: the machine reply (`:ok`, `{:error, :user_exists | :user_not_found |
  # :invalid_role}` or a version refusal), or a transport error passed through.
  defp unwrap({:ok, machine_reply}), do: machine_reply
  defp unwrap({:error, reason}), do: {:error, reason}

  # Normalizes an import map to a `{username, hash, permissions, role}` entry. A non-binary username or hash
  # is left for the registry to skip; an unknown role becomes `:invalid`, which `import_command/1` drops and
  # counts as skipped before the command is chosen.
  defp to_entry(user) do
    username = Map.get(user, :username) || Map.get(user, "username")
    hash = Map.get(user, :password_hash) || Map.get(user, "password_hash")

    permissions =
      (Map.get(user, :permissions) || Map.get(user, "permissions") || []) |> Enum.map(&normalize_permission/1)

    {username, hash, permissions, normalize_role(Map.get(user, :role) || Map.get(user, "role"))}
  end

  # An unknown role, or a value that is not a role at all, becomes `:invalid`, which the import skips; never
  # a new atom.
  defp normalize_role(role) when is_binary(role) or is_nil(role) do
    case ConsoleRole.parse(role) do
      {:ok, parsed} -> parsed
      :error -> :invalid
    end
  end

  defp normalize_role(role), do: if(ConsoleRole.valid?(role), do: role, else: :invalid)

  defp normalize_permission(perm) when is_atom(perm), do: perm
  defp normalize_permission(perm) when is_binary(perm), do: String.to_existing_atom(perm)
end
