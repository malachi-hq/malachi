defmodule Malachi.Auth.UserServer do
  @moduledoc """
  A thin named facade over `Malachi.Cluster.RaCluster` for the cluster's user store (`Malachi.Auth.UserMachine`): start the dedicated
  Raft cluster, submit user commands through the log, and read the replicated user set. Mirrors
  `Malachi.Cluster.LeaseServer`; `ra` must already be running (`:ra.start_in/1`). This module owns only the
  user cluster, not ra's lifecycle.

  **Writes** (`put_user`/`set_role`/`delete_user`/`update_password`/`import_users`/`put_api_token`/
  `revoke_api_token`) go through the log, replicated by consensus, so every node converges on the same users (unlike the old node-local Mnesia store). They return
  `{:ok, machine_reply}` (e.g. `{:ok, :ok}` or `{:ok, {:error, :user_exists}}`) or `{:error, reason}` when
  the cluster is unreachable, `{:error, :timeout}` after two seconds without a commit.

  **Reads** (`get_user`/`get_principal`/`get_api_token`/`list_users`/`list_api_tokens`/`export_users`) use `:ra.local_query` against the **local** replica:
  fast (no consensus round-trip) and adequate for the auth hot paths: credentials once per connection, and
  `get_principal` on every dashboard and console request (`Malachi.Console.Access`). They are eventually
  consistent: a just-written user propagates within replication lag, which is acceptable for auth; a
  caller needing linearizable reads can query the leader instead.
  """

  alias Malachi.Auth.ApiToken
  alias Malachi.Auth.UserMachine
  alias Malachi.Auth.UserRegistry
  alias Malachi.Cluster.RaCluster

  @type cluster_name :: atom()
  @type server_id :: {cluster_name(), node()}
  @type user_entry :: {UserRegistry.username(), UserRegistry.password_hash(), UserRegistry.permissions()}

  @doc """
  Starts the user store's Raft cluster named `cluster_name` across `nodes` (default the local node) and
  returns a `server_id` addressing a real member (the local node when it is one, else the first).

  `verdict` is what the boot's registration probe said of the store (`Malachi.Cluster.RaCluster.start/4`):
  a node joining a running cluster waits to be added rather than forming it.
  """
  @spec start(cluster_name(), [node()], RaCluster.verdict() | nil) ::
          {:ok, server_id()} | {:awaiting, server_id() | :silent} | {:error, term()}
  def start(cluster_name, nodes \\ [node()], verdict \\ nil) do
    RaCluster.start(UserMachine, cluster_name, nodes, verdict)
  end

  @doc """
  Keeps this node in the user cluster and the cluster at the configured `nodes`
  (`Malachi.Cluster.RaCluster.reconcile/3`): resumes the local member, forms the cluster only when no
  configured node registers it, and on the leader adds the configured nodes it lacks. Idempotent and
  best-effort, meant to be called periodically. Mirrors `LeaseServer.reconcile/2`.
  """
  @spec reconcile(cluster_name(), [node()]) :: :ok
  def reconcile(cluster_name, nodes), do: RaCluster.reconcile(UserMachine, cluster_name, nodes)

  @doc "Inserts a user. Machine reply is `:ok` or `{:error, :user_exists}`."
  @spec put_user(server_id(), UserRegistry.username(), UserRegistry.password_hash(), UserRegistry.permissions()) ::
          {:ok, UserRegistry.reply()} | {:error, term()}
  def put_user(server_id, username, hash, permissions) do
    command(server_id, {:put_user, username, hash, permissions})
  end

  @doc """
  Inserts a user holding a console `role` (machine version 5). Machine reply is `:ok`,
  `{:error, :user_exists}`, `{:error, :invalid_role}`, or a version refusal on a cluster still below 5.
  """
  @spec put_user(
          server_id(),
          UserRegistry.username(),
          UserRegistry.password_hash(),
          UserRegistry.permissions(),
          UserRegistry.role() | nil
        ) :: {:ok, UserRegistry.reply()} | {:error, term()}
  def put_user(server_id, username, hash, permissions, role) do
    command(server_id, {:put_user, username, hash, permissions, role})
  end

  @doc """
  Sets (or with `nil` removes) a user's console role (machine version 5). Machine reply is `:ok`,
  `{:error, :user_not_found}`, `{:error, :invalid_role}`, or a version refusal.
  """
  @spec set_role(server_id(), UserRegistry.username(), UserRegistry.role() | nil) ::
          {:ok, UserRegistry.reply()} | {:error, term()}
  def set_role(server_id, username, role), do: command(server_id, {:set_role, username, role})

  @doc "Deletes a user (idempotent). Machine reply is `:ok`."
  @spec delete_user(server_id(), UserRegistry.username()) :: {:ok, UserRegistry.reply()} | {:error, term()}
  def delete_user(server_id, username), do: command(server_id, {:delete_user, username})

  @doc "Updates a user's password hash. Machine reply is `:ok` or `{:error, :user_not_found}`."
  @spec update_password(server_id(), UserRegistry.username(), UserRegistry.password_hash()) ::
          {:ok, UserRegistry.reply()} | {:error, term()}
  def update_password(server_id, username, new_hash) do
    command(server_id, {:update_password, username, new_hash})
  end

  @doc "Bulk-imports users (skips existing). Machine reply is `{:ok, %{imported: n, skipped: n}}`."
  @spec import_users(server_id(), [user_entry()]) :: {:ok, UserRegistry.reply()} | {:error, term()}
  def import_users(server_id, users), do: command(server_id, {:import_users, users})

  @doc "Bulk-imports users with their console roles (machine version 5); otherwise as `import_users/2`."
  @spec import_users_with_roles(server_id(), [UserRegistry.role_entry()]) ::
          {:ok, UserRegistry.reply()} | {:error, term()}
  def import_users_with_roles(server_id, users), do: command(server_id, {:import_users_with_roles, users})

  @doc """
  Stores an API token by its hash (machine version 16), living `ttl_ms` from the commit, or forever with
  `nil`. Machine reply is `:ok`, `{:error, :user_not_found | :token_exists | :invalid_token}`, or a version
  refusal.
  """
  @spec put_api_token(server_id(), UserRegistry.username(), String.t(), ApiToken.hash(), pos_integer() | nil) ::
          {:ok, UserRegistry.reply()} | {:error, term()}
  def put_api_token(server_id, owner, name, hash, ttl_ms),
    do: command(server_id, {:put_api_token, owner, name, hash, ttl_ms})

  @doc "Deletes an API token. Machine reply is `:ok`, `{:error, :token_not_found}`, or a version refusal."
  @spec revoke_api_token(server_id(), UserRegistry.username(), String.t()) ::
          {:ok, UserRegistry.reply()} | {:error, term()}
  def revoke_api_token(server_id, owner, name), do: command(server_id, {:revoke_api_token, owner, name})

  @doc "Reads a user as `{username, hash, permissions}` from the local replica, or `{:error, :user_not_found}`."
  @spec get_user(server_id(), UserRegistry.username()) ::
          {:ok, {UserRegistry.username(), UserRegistry.password_hash(), UserRegistry.permissions()}}
          | {:error, term()}
  def get_user(server_id, username) do
    case local_query(server_id, &UserRegistry.get_user(&1, username)) do
      {:ok, {:ok, user}} -> {:ok, user}
      {:ok, {:error, :user_not_found}} -> {:error, :user_not_found}
      {:error, reason} -> {:error, reason}
    end
  end

  @doc "Reads a user's permissions and console role (no hash) from the local replica."
  @spec get_principal(server_id(), UserRegistry.username()) :: {:ok, UserRegistry.principal()} | {:error, term()}
  def get_principal(server_id, username) do
    case local_query(server_id, &UserRegistry.get_principal(&1, username)) do
      {:ok, {:ok, principal}} -> {:ok, principal}
      {:ok, {:error, :user_not_found}} -> {:error, :user_not_found}
      {:error, reason} -> {:error, reason}
    end
  end

  @doc "When each of `usernames` was created, from the local replica. One that is not a user is left out."
  @spec created_at(server_id(), [UserRegistry.username()]) ::
          {:ok, %{UserRegistry.username() => integer()}} | {:error, term()}
  def created_at(server_id, usernames), do: local_query(server_id, &UserRegistry.created_at(&1, usernames))

  @doc """
  Whether the majority of the members answers within `timeout` ms: a linearizable read, which a leader left with a
  minority cannot serve, of a function every node has and that copies nothing.
  """
  @spec majority_reached?(server_id(), pos_integer()) :: boolean()
  def majority_reached?(server_id, timeout),
    do: match?({:ok, true}, RaCluster.project(server_id, {:erlang, :is_map, []}, timeout))

  @doc "Reads the API token stored under `hash`, with its owner's principal, from the local replica."
  @spec get_api_token(server_id(), ApiToken.hash()) ::
          {:ok, {UserRegistry.api_token(), UserRegistry.principal()}} | {:error, term()}
  def get_api_token(server_id, hash) do
    case local_query(server_id, &UserRegistry.get_api_token(&1, hash)) do
      {:ok, reply} -> reply
      {:error, reason} -> {:error, reason}
    end
  end

  @doc "Lists all API tokens (no hashes) from the local replica."
  @spec list_api_tokens(server_id()) :: {:ok, [UserRegistry.api_token_entry()]} | {:error, term()}
  def list_api_tokens(server_id), do: local_query(server_id, &UserRegistry.list_api_tokens/1)

  @doc "Lists all users (no hashes) from the local replica."
  @spec list_users(server_id()) :: {:ok, [map()]} | {:error, term()}
  def list_users(server_id), do: local_query(server_id, &UserRegistry.list_users/1)

  @doc "Exports all users (no hashes) from the local replica."
  @spec export_users(server_id()) :: {:ok, [map()]} | {:error, term()}
  def export_users(server_id), do: local_query(server_id, &UserRegistry.export_users/1)

  @doc "Stops and deletes the user store's Raft cluster (removing its on-disk state)."
  @spec delete(cluster_name()) :: :ok
  def delete(cluster_name) do
    _ = RaCluster.delete(cluster_name)
    :ok
  end

  # Every write is issued from inside `Malachi.Auth`'s server loop, whose own callers wait the default five
  # seconds. Bounding the commit well below that lets the loop answer a lone write (with `{:error, :timeout}`,
  # which is ambiguous: the write may still commit) before its caller gives up, and shortens the stall every
  # other user write sees behind a cluster with no leader. Writes still queue one at a time, so a caller with
  # two or more writes ahead of it can still pass its five seconds.
  @command_timeout 2_000

  defp command(server_id, command), do: RaCluster.command(server_id, command, @command_timeout)

  # Reads the local replica's state (no consensus round-trip). Eventually consistent; fine for auth.
  defp local_query(server_id, query_fun), do: RaCluster.local_query(server_id, query_fun)
end
