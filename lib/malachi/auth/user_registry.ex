defmodule Malachi.Auth.UserRegistry do
  @moduledoc """
  The pure state of the cluster's **user registry**: the credentials and permissions of every principal
  (admins, producers, consumers, service accounts). It is the deterministic core replicated by
  `Malachi.Auth.UserMachine` over a dedicated `ra` cluster (exactly as `Malachi.Cluster.Lease` sits behind
  `LeaseMachine`), so every node reaches the same user set from the same command log, replacing the old
  node-local Mnesia store, which never replicated.

  Users are **global, small, rarely-written metadata**: a single replicated Raft group is the right home
  (as Kafka KRaft / Redpanda keep credentials + ACLs in one controller quorum), while the data plane scales
  by sharding vnodes. Auth reads come from the local `ra` replica (fast, local); writes go through the log.

  Each user may also hold a **console role** (`:viewer`, `:editor` or `:admin`, see
  `Malachi.Console.Access`), orthogonal to its wire permissions. The role arrived at machine version 5 as
  three new command shapes (`set_role`, a five element `put_user`, `import_users_with_roles`); the older
  shapes stay, so a log written before version 5 replays unchanged. A record written before then has no
  `:role` key at all, and every read treats that as no role.

  A user may also own **API tokens** (`Malachi.Auth.ApiToken`), kept beside the users and keyed by the
  SHA-256 of the secret, which is all the registry ever sees of it. They arrived at machine version 16 as
  two new shapes (`put_api_token`, `revoke_api_token`). Deleting a user deletes their tokens in the same
  command, so a user created again under the same name inherits none; that needed no new shape, because a
  token can only exist once every member runs version 16. A state built before then may lack the
  `:api_tokens` key, so it is always read and written as optional.

  `apply/3` takes the current time from the caller: `UserMachine` passes the ra leader's `system_time`:
  and never reads a clock itself: reading a wall clock inside `apply` would be non-deterministic and break
  Raft. `created_at`/`updated_at` are therefore the leader's stamp, replicated in the log.
  """

  alias Malachi.Auth.ApiToken
  alias Malachi.Auth.ConsoleRole

  defstruct users: %{}, api_tokens: %{}

  @type username :: String.t()
  @type password_hash :: String.t()
  @type permissions :: [atom()]
  @type role :: Malachi.Auth.ConsoleRole.t()
  @type user :: %{
          required(:hash) => password_hash(),
          required(:permissions) => permissions(),
          optional(:role) => role() | nil,
          required(:created_at) => integer(),
          required(:updated_at) => integer()
        }
  @type role_entry :: {username(), password_hash(), permissions(), role() | nil}
  @type principal :: %{username: username(), permissions: permissions(), role: role() | nil}
  @type api_token :: %{
          owner: username(),
          name: String.t(),
          created_at: integer(),
          expires_at: integer() | nil
        }
  @typedoc "A token as it is listed: its record plus `Malachi.Auth.ApiToken.digest/1`, never the hash."
  @type api_token_entry :: %{
          owner: username(),
          name: String.t(),
          created_at: integer(),
          expires_at: integer() | nil,
          digest: String.t()
        }
  @type t :: %__MODULE__{users: %{username() => user()}, api_tokens: %{ApiToken.hash() => api_token()}}

  @type command ::
          {:put_user, username(), password_hash(), permissions()}
          | {:delete_user, username()}
          | {:update_password, username(), password_hash()}
          | {:import_users, [{username(), password_hash(), permissions()}]}
          | {:put_user, username(), password_hash(), permissions(), role() | nil}
          | {:set_role, username(), role() | nil}
          | {:import_users_with_roles, [role_entry()]}
          | {:put_api_token, username(), name :: String.t(), ApiToken.hash(), ttl_ms :: pos_integer() | nil}
          | {:revoke_api_token, username(), name :: String.t()}

  @type reply ::
          :ok
          | {:error, :user_exists | :user_not_found | :invalid_role | :unknown_command}
          | {:error, :invalid_token | :token_exists | :token_not_found}
          | {:ok, %{imported: non_neg_integer(), skipped: non_neg_integer()}}

  @behaviour Malachi.Cluster.MachineVersion

  @doc "An empty registry."
  @spec new() :: t()
  def new, do: %__MODULE__{}

  @doc "Every command shape, mapped to the machine version that introduced it (see `Malachi.Cluster.MachineVersion`)."
  @impl Malachi.Cluster.MachineVersion
  def command_versions do
    %{
      {:put_user, 4} => 0,
      {:delete_user, 2} => 0,
      {:update_password, 3} => 0,
      {:import_users, 2} => 0,
      {:put_user, 5} => 5,
      {:set_role, 3} => 5,
      {:import_users_with_roles, 2} => 5,
      {:put_api_token, 5} => 16,
      {:revoke_api_token, 3} => 16
    }
  end

  @doc """
  Applies a `command` at time `now` (the ra leader's `system_time`). Returns `{new_state, reply}`.
  Deterministic given `now`.
  """
  @spec apply(t(), command(), integer()) :: {t(), reply()}
  def apply(%__MODULE__{} = state, {:put_user, username, hash, permissions}, now) do
    __MODULE__.apply(state, {:put_user, username, hash, permissions, nil}, now)
  end

  def apply(%__MODULE__{} = state, {:put_user, username, hash, permissions, role}, now) do
    cond do
      not valid_role?(role) -> {state, {:error, :invalid_role}}
      Map.has_key?(state.users, username) -> {state, {:error, :user_exists}}
      true -> {put(state, username, hash, permissions, role, now), :ok}
    end
  end

  def apply(%__MODULE__{} = state, {:set_role, username, role}, now) do
    case {valid_role?(role), Map.fetch(state.users, username)} do
      {false, _user} ->
        {state, {:error, :invalid_role}}

      {true, {:ok, user}} ->
        updated = Map.merge(user, %{role: role, updated_at: now})
        {%{state | users: Map.put(state.users, username, updated)}, :ok}

      {true, :error} ->
        {state, {:error, :user_not_found}}
    end
  end

  def apply(%__MODULE__{} = state, {:delete_user, username}, _now) do
    # idempotent: deleting an absent user is a no-op
    {drop_api_tokens(%{state | users: Map.delete(state.users, username)}, username), :ok}
  end

  def apply(%__MODULE__{} = state, {:update_password, username, new_hash}, now) do
    case Map.fetch(state.users, username) do
      {:ok, user} ->
        updated = %{user | hash: new_hash, updated_at: now}
        {%{state | users: Map.put(state.users, username, updated)}, :ok}

      :error ->
        {state, {:error, :user_not_found}}
    end
  end

  def apply(%__MODULE__{} = state, {:import_users, users}, now) do
    import_entries(state, users, now, fn
      {username, hash, permissions} -> {username, hash, permissions, nil}
      _invalid -> :invalid
    end)
  end

  def apply(%__MODULE__{} = state, {:import_users_with_roles, users}, now) do
    import_entries(state, users, now, fn
      {_username, _hash, _permissions, _role} = entry -> entry
      _invalid -> :invalid
    end)
  end

  # Everything is validated here as well as at the surface, so a forged command cannot write a token that
  # no surface would have accepted.
  def apply(%__MODULE__{} = state, {:put_api_token, owner, name, hash, ttl_ms}, now) do
    tokens = api_tokens(state)

    cond do
      not (ApiToken.valid_name?(name) and ApiToken.valid_hash?(hash) and ApiToken.valid_ttl?(ttl_ms)) ->
        {state, {:error, :invalid_token}}

      not Map.has_key?(state.users, owner) ->
        {state, {:error, :user_not_found}}

      Map.has_key?(tokens, hash) or find_api_token(tokens, owner, name) != nil ->
        {state, {:error, :token_exists}}

      true ->
        token = %{owner: owner, name: name, created_at: now, expires_at: ttl_ms && now + ttl_ms}
        {put_api_tokens(state, Map.put(tokens, hash, token)), :ok}
    end
  end

  def apply(%__MODULE__{} = state, {:revoke_api_token, owner, name}, _now) do
    tokens = api_tokens(state)

    case find_api_token(tokens, owner, name) do
      nil -> {state, {:error, :token_not_found}}
      {hash, _token} -> {put_api_tokens(state, Map.delete(tokens, hash)), :ok}
    end
  end

  # Defensive catch-all for callers outside ra (tests, direct use): an unknown command must not raise. Inside
  # ra, `Malachi.Cluster.MachineVersion` refuses an unknown or not-yet-effective command before it gets here,
  # so an older replica never skips a newer command while a newer one applies it.
  def apply(%__MODULE__{} = state, _unknown_command, _now), do: {state, {:error, :unknown_command}}

  @doc "The user record as `{username, hash, permissions}`, or `{:error, :user_not_found}`."
  @spec get_user(t(), username()) :: {:ok, {username(), password_hash(), permissions()}} | {:error, :user_not_found}
  def get_user(%__MODULE__{users: users}, username) do
    case Map.fetch(users, username) do
      {:ok, user} -> {:ok, {username, user.hash, user.permissions}}
      :error -> {:error, :user_not_found}
    end
  end

  @doc """
  The user's permissions and console role, without the hash, or `{:error, :user_not_found}`. The read the
  console access rules make on every HTTP request (`Malachi.Console.Access`).
  """
  @spec get_principal(t(), username()) :: {:ok, principal()} | {:error, :user_not_found}
  def get_principal(%__MODULE__{users: users}, username) do
    case Map.fetch(users, username) do
      {:ok, user} -> {:ok, principal(username, user)}
      :error -> {:error, :user_not_found}
    end
  end

  @doc "When each of `usernames` was created, by name. One that is not a user is left out."
  @spec created_at(t(), [username()]) :: %{username() => integer()}
  def created_at(%__MODULE__{users: users}, usernames),
    do: users |> Map.take(usernames) |> Map.new(fn {username, user} -> {username, user.created_at} end)

  @doc "Every user as `%{username, permissions, role}` (no hashes)."
  @spec list_users(t()) :: [principal()]
  def list_users(%__MODULE__{users: users}) do
    for {username, user} <- users, do: principal(username, user)
  end

  @doc """
  The token stored under `hash` with its owner's current principal, in one read, so the two can never come
  from different states. Expiry is the caller's to check: it depends on a clock, and this is pure.
  """
  @spec get_api_token(t(), ApiToken.hash()) :: {:ok, {api_token(), principal()}} | {:error, :token_not_found}
  def get_api_token(%__MODULE__{} = state, hash) do
    with {:ok, token} <- Map.fetch(api_tokens(state), hash),
         {:ok, principal} <- get_principal(state, token.owner) do
      {:ok, {token, principal}}
    else
      _absent -> {:error, :token_not_found}
    end
  end

  @doc "Every API token, by owner and name. Carries the digest, never the hash it is looked up by."
  @spec list_api_tokens(t()) :: [api_token_entry()]
  def list_api_tokens(%__MODULE__{} = state) do
    state
    |> api_tokens()
    |> Enum.map(fn {hash, token} -> Map.put(token, :digest, ApiToken.digest(hash)) end)
    |> Enum.sort_by(&{&1.owner, &1.name})
  end

  @doc """
  Every user as a JSON-serializable map (no hashes): `%{username, permissions (as strings), role (a string
  or nil), api_tokens, created_at, updated_at}`: the export shape consumed by
  `Malachi.Auth.UserStore.import_users/1`. The tokens are there to be read: they carry no secret and no
  hash, so an import cannot bring them back and ignores them.
  """
  @spec export_users(t()) :: [
          %{
            username: username(),
            permissions: [String.t()],
            role: String.t() | nil,
            api_tokens: [map()],
            created_at: integer(),
            updated_at: integer()
          }
        ]
  def export_users(%__MODULE__{users: users} = state) do
    tokens = state |> list_api_tokens() |> Enum.group_by(& &1.owner, &Map.delete(&1, :owner))

    for {username, user} <- users do
      %{
        username: username,
        permissions: Enum.map(user.permissions, &to_string/1),
        role: user |> role_of() |> role_string(),
        api_tokens: Map.get(tokens, username, []),
        created_at: user.created_at,
        updated_at: user.updated_at
      }
    end
  end

  # Imports normalized entries, skipping existing users and anything malformed (a non-binary username or
  # hash, an unknown role, an entry of the wrong shape). `normalize` turns one raw entry into
  # `{username, hash, permissions, role}` or `:invalid`.
  defp import_entries(state, users, now, normalize) do
    {new_state, counts} =
      Enum.reduce(users, {state, %{imported: 0, skipped: 0}}, fn raw, {st, acc} ->
        case normalize.(raw) do
          {username, hash, permissions, role}
          when is_binary(username) and is_binary(hash) and is_list(permissions) ->
            if Map.has_key?(st.users, username) or not valid_role?(role) do
              {st, %{acc | skipped: acc.skipped + 1}}
            else
              {put(st, username, hash, permissions, role, now), %{acc | imported: acc.imported + 1}}
            end

          _invalid ->
            {st, %{acc | skipped: acc.skipped + 1}}
        end
      end)

    {new_state, {:ok, counts}}
  end

  defp put(state, username, hash, permissions, role, now) do
    user = %{hash: hash, permissions: permissions, role: role, created_at: now, updated_at: now}
    %{state | users: Map.put(state.users, username, user)}
  end

  # A state built before machine version 16 has no :api_tokens key: `%{state | api_tokens: _}` would raise.
  defp api_tokens(state), do: Map.get(state, :api_tokens, %{})
  defp put_api_tokens(state, tokens), do: Map.put(state, :api_tokens, tokens)

  defp find_api_token(tokens, owner, name),
    do: Enum.find(tokens, fn {_hash, token} -> token.owner == owner and token.name == name end)

  defp drop_api_tokens(state, owner) do
    tokens = api_tokens(state)
    kept = Map.reject(tokens, fn {_hash, token} -> token.owner == owner end)
    if map_size(kept) == map_size(tokens), do: state, else: put_api_tokens(state, kept)
  end

  # Validated inside `apply/3` as well as at every surface, so a forged command cannot write anything but
  # a role into the replicated state.
  defp valid_role?(role), do: ConsoleRole.valid?(role)

  # A record written before machine version 5 carries no :role key.
  defp role_of(user), do: Map.get(user, :role)

  defp role_string(nil), do: nil
  defp role_string(role), do: Atom.to_string(role)

  defp principal(username, user), do: %{username: username, permissions: user.permissions, role: role_of(user)}
end
