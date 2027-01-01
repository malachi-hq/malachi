defmodule Malachi.Auth do
  @moduledoc """
  Simple authentication system for Malachi.
  Manages users with username/password credentials.
  """
  use GenServer
  require Logger
  alias Malachi.AdminCall
  alias Malachi.Auth.AclRegistry
  alias Malachi.Auth.AclStore
  alias Malachi.Auth.ApiToken
  alias Malachi.Auth.Authorization
  alias Malachi.Auth.ConsoleRole
  alias Malachi.Auth.RemovedUsers
  alias Malachi.Auth.SessionManager
  alias Malachi.Auth.UserStore
  alias Malachi.Cluster.MachineVersion
  alias Malachi.ConnectionRegistry
  alias Malachi.Console.Access
  alias Malachi.I18n
  alias Malachi.Telemetry

  @sessions_table :malachi_sessions
  # Who a change is recorded as made by when the caller does not say.
  @local_actor "local call"

  @typedoc """
  Who makes a change, for its audit entry: a name, or a name with what else the entry says of whoever it is, as the
  session a request of the console came with (`Malachi.Console.Access.caller/1`).
  """
  @type actor :: String.t() | {String.t(), map()}

  @doc "Starts the auth server, which owns the in-memory user and session ETS tables."
  def start_link(_) do
    GenServer.start_link(__MODULE__, :ok, name: __MODULE__)
  end

  @doc """
  Authenticates a user with username and password.
  Returns {:ok, session_token} or {:error, reason}

  ## Parameters

  - `username` - Username to authenticate
  - `password` - Password to verify
  - `client_ip` - Client IP address (tuple) for session binding and audit logging
  """
  def authenticate(username, password, client_ip, user_agent \\ "") do
    result = do_authenticate(username, password, client_ip, user_agent)
    Telemetry.auth(if match?({:ok, _}, result), do: :ok, else: :error)
    result
  end

  defp do_authenticate(username, password, client_ip, user_agent) do
    # Before the password is checked, which takes a while: a user replaced meanwhile by another of the same name must
    # not lend their session that one's identity.
    user_created_at = user_created_at(username)

    case verify_credentials(username, password) do
      {:ok, permissions} ->
        {:ok, token} = SessionManager.create_session(username, permissions, client_ip, user_agent, user_created_at)

        Logger.info(I18n.t(:auth_success, username: username))
        Malachi.AuditLog.log_event(:auth_success, %{username: username, ip: client_ip}, "authenticate", :success, %{})

        {:ok, token}

      {:error, reason} ->
        # A wrong password and an unknown user are both reported to the client as :invalid_credentials (never
        # revealing which); the specific reason is preserved only in the audit trail.
        log_auth_failure(username, client_ip, reason)
        {:error, :invalid_credentials}
    end
  end

  @doc """
  Opens a session for a user whose identity was proven by something other than a password, a client certificate or an
  OIDC token: either names the user, so the session is the one of whoever has the name now, with their permissions.
  """
  @spec open_session(String.t(), String.t() | :inet.ip_address()) :: {:ok, String.t()} | {:error, atom()}
  def open_session(username, client_ip) do
    # In this order, so permissions read from a user are never kept under the identity of the one after them.
    user_created_at = user_created_at(username)

    case UserStore.get_user(username) do
      {:ok, {^username, _hash, permissions}} ->
        SessionManager.create_session(username, permissions, client_ip, "", user_created_at)

      # removed since the credential was resolved, which says it this way too
      {:error, :user_not_found} ->
        {:error, :unknown_identity}

      {:error, _unreadable} = error ->
        error
    end
  end

  defp user_created_at(username) do
    case UserStore.created_at([username]) do
      {:ok, created} -> created[username]
      {:error, _unreadable} -> nil
    end
  end

  @doc """
  Verifies a username/password against the user store **without** creating a session: the session-less core
  of authentication, used by `Malachi.Auth.PasswordProvider`. Returns `{:ok, permissions}` or
  `{:error, :invalid_password | :user_not_found}`.

  Runs a dummy hash (`Argon2.no_user_verify/0`) for an unknown user so the response time does not reveal
  whether the username exists (timing-attack mitigation). A password that is absent or not text, which a
  request can carry, is a wrong one at the same cost. The caller mints the session and maps both error
  reasons to a single client-facing `:invalid_credentials`.
  """
  @spec verify_credentials(String.t(), term()) ::
          {:ok, [atom()]} | {:error, :invalid_password | :user_not_found}
  def verify_credentials(username, password) do
    case UserStore.get_user(username) do
      {:ok, {^username, stored_hash, permissions}} ->
        if verify_password(password, stored_hash), do: {:ok, permissions}, else: {:error, :invalid_password}

      {:error, _reason} ->
        Argon2.no_user_verify()
        {:error, :user_not_found}
    end
  end

  # Structured log + audit for a failed login; the reason distinguishes a wrong password from an unknown user
  # for the audit trail only (the client always sees :invalid_credentials).
  defp log_auth_failure(username, client_ip, :invalid_password) do
    Logger.warning(I18n.t(:auth_failed, username: username))

    Malachi.AuditLog.log_event(
      :auth_failure,
      %{username: username, ip: client_ip},
      "authenticate",
      :failure,
      %{reason: :invalid_password}
    )
  end

  defp log_auth_failure(username, client_ip, :user_not_found) do
    Logger.warning(I18n.t(:auth_user_not_found, username: username))

    Malachi.AuditLog.log_event(
      :auth_failure,
      %{username: username, ip: client_ip},
      "authenticate",
      :failure,
      %{reason: :user_not_found}
    )
  end

  @doc """
  Authenticates a user with username and password (legacy compatibility).
  Uses a dummy IP address. For production use, prefer authenticate/3 with actual client IP.
  Returns {:ok, session_token} or {:error, reason}
  """
  def authenticate(username, password) when is_binary(username) and is_binary(password) do
    # Use dummy IP that matches validate_token/1 for backward compatibility
    authenticate(username, password, {0, 0, 0, 0})
  end

  @doc """
  Validates a session token with IP binding.
  Returns {:ok, %{username: username, permissions: permissions}} or {:error, reason}

  ## Parameters

  - `token` - Session token to validate
  - `client_ip` - Current client IP address for binding verification
  """
  def validate_token(token, client_ip, user_agent \\ "") do
    case SessionManager.validate_session(token, client_ip, user_agent) do
      {:ok, session_data} ->
        {:ok, %{username: session_data.username, permissions: session_data.permissions, via: session_data.via}}

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc """
  Whether `validate_token/3` would accept `token` from this client, answered without any of its effects
  (no audit event, no hijack warning, no expired session deleted, no activity recorded). A caller uses it
  to decide what a validation will cost before paying for it.
  """
  @spec session_valid?(String.t(), term(), String.t()) :: boolean()
  def session_valid?(token, client_ip, user_agent) do
    match?({:valid, _session_data}, SessionManager.classify_session(token, client_ip, user_agent))
  end

  @doc """
  Validates a session token without IP binding (legacy compatibility).
  """
  def validate_token(token) when is_binary(token) do
    # Legacy path - use dummy IP
    validate_token(token, {0, 0, 0, 0})
  end

  @doc """
  Invalidates a session token (logout).
  """
  def logout(token) do
    SessionManager.revoke_session(token)
    :ok
  end

  @doc """
  Adds a new user with wire `permissions` (`:admin`, `:produce`, `:consume`) and an optional console
  `role` (`Malachi.Auth.ConsoleRole`). Returns `:ok`, `{:error, :user_exists}`, `{:error, :invalid_role}`,
  a version refusal (`Malachi.Cluster.MachineVersion.refusal?/1`) when a role is given on a cluster still
  below machine version 5, or `{:error, :persist_failed}`. A username `Malachi.AdminCall.name?/1` does not
  take, or a password that is not a string, is `{:error, :invalid_request}`: checked here, in the caller, so
  no surface that takes them from a client has to. Any other outcome is audited as `user_created` under `actor`,
  never with the password.
  """
  @spec add_user(String.t(), String.t(), [atom()], ConsoleRole.t() | nil, actor()) :: :ok | {:error, term()}
  def add_user(username, password, permissions \\ [:produce, :consume], role \\ nil, actor \\ @local_actor) do
    if AdminCall.name?(username) and is_binary(password),
      do: GenServer.call(__MODULE__, {:add_user, username, password, permissions, role, actor}),
      else: {:error, :invalid_request}
  end

  @doc """
  Sets `username`'s console role, or removes it with `nil`, on behalf of `actor` (who the audit event
  names, `:user_role_changed`, whatever the outcome). Takes effect on the user's next HTTP request on
  each node once that node's replica has applied it, since the console access rules read the role from the
  local replica on each request rather than from the session (`Malachi.Console.Access`); a node cut off
  from the leader keeps the old role until it rejoins, or until its cutoff when one is set
  (`Malachi.Auth.Isolation`, off by default). Returns `:ok`, `{:error, :user_not_found}`,
  `{:error, :invalid_role}`, a version refusal on a cluster below machine version 5, or
  `{:error, :persist_failed}`.
  """
  @spec set_role(String.t(), ConsoleRole.t() | nil, actor()) :: :ok | {:error, term()}
  def set_role(username, role, actor) do
    GenServer.call(__MODULE__, {:set_role, username, role, actor})
  end

  @typedoc "A created API token: the secret, which exists only here, and the digest it is listed under."
  @type created_api_token :: %{secret: ApiToken.secret(), digest: String.t()}

  @doc """
  Creates a read-only API token named `name` for `owner`, living `ttl_ms` (`nil` for a token that never
  expires), on behalf of `actor`. Returns `{:ok, %{secret: secret, digest: digest}}`: the secret is made
  here, in the caller's process, and only its hash goes any further, so this is the one time it can be read.

  The token reads what a `:viewer` reads, and no more than `owner` may (`Malachi.Console.Access`), so an owner
  without a console role is refused with `{:error, :no_console_role}`: it would be admitted nowhere. Also
  `{:error, :user_not_found | :token_exists | :invalid_token}`, a version refusal on a cluster below machine
  version 16, or `{:error, :persist_failed}`. `{:error, :timeout}` is ambiguous: the token may exist, with a
  secret nobody has, so revoke the name before using it again.
  """
  @spec create_api_token(String.t(), String.t(), pos_integer() | nil, String.t()) ::
          {:ok, created_api_token()} | {:error, term()}
  def create_api_token(owner, name, ttl_ms, actor) do
    {secret, hash} = ApiToken.generate()

    with true <- AdminCall.name?(owner) and ApiToken.valid_name?(name) and ApiToken.valid_ttl?(ttl_ms),
         {:role, :ok} <- {:role, console_role?(owner)},
         :ok <- token_call({:create_api_token, owner, name, hash, ttl_ms, actor}) do
      {:ok, %{secret: secret, digest: ApiToken.digest(hash)}}
    else
      false -> {:error, :invalid_token}
      {:role, refusal} -> token_outcome(:api_token_created, refusal, owner, name, actor, token_metadata(hash, ttl_ms))
      error -> error
    end
  end

  # Read here, in the caller, and never in the server's loop: a replica that is alive but not answering holds
  # its reader for ra's five seconds, which is as long as every caller queued behind the loop waits. A read
  # that fails sent no command, so it is a plain failure and not the ambiguous `:timeout`.
  defp console_role?(username) do
    case UserStore.get_principal(username) do
      {:ok, %{permissions: permissions, role: role}} ->
        if Access.effective_role(permissions, role), do: :ok, else: {:error, :no_console_role}

      {:error, :user_not_found} = error ->
        error

      {:error, _unreadable} ->
        {:error, :persist_failed}
    end
  end

  defp token_metadata(hash, ttl_ms), do: %{digest: ApiToken.digest(hash), ttl_ms: ttl_ms}

  @doc """
  Revokes `owner`'s API token `name` on behalf of `actor`. Each node stops admitting it once its replica has
  applied the change. Returns `:ok`, `{:error, :token_not_found}`, or fails as `create_api_token/4` does.
  """
  @spec revoke_api_token(String.t(), String.t(), String.t()) :: :ok | {:error, term()}
  def revoke_api_token(owner, name, actor), do: token_call({:revoke_api_token, owner, name, actor})

  @doc "Lists the API tokens of every user, without secrets or hashes, from the local replica."
  @spec list_api_tokens() :: {:ok, [map()]} | {:error, term()}
  def list_api_tokens, do: UserStore.list_api_tokens()

  # A caller queued behind other writes can give up before its own is answered. The write still happens, so
  # that is the same ambiguous answer as a commit that timed out, and never an exit the operator has to read.
  defp token_call(request) do
    GenServer.call(__MODULE__, request)
  catch
    # The exit carries the request, and so the token's hash: only what it says about the write goes on.
    :exit, {:noproc, _call} -> {:error, :persist_failed}
    :exit, _reason -> {:error, :timeout}
  end

  @doc """
  Removes a user, with their ACL grants, API tokens, sessions and wire connections, on every node: those of this
  node before it returns, and the others' as `Malachi.Auth.RemovedUsers` says. Audited as `user_removed` under
  `actor`, whatever the outcome.
  """
  @spec remove_user(String.t(), actor()) :: :ok | {:error, :persist_failed}
  def remove_user(username, actor \\ @local_actor) do
    GenServer.call(__MODULE__, {:remove_user, username, actor})
  end

  @doc """
  Changes user password. A username or a password that is not a string is `{:error, :invalid_request}`. Any other
  outcome is audited as `password_changed` under `actor`, never with the password.
  """
  @spec change_password(String.t(), String.t(), actor()) :: :ok | {:error, term()}
  def change_password(username, new_password, actor \\ @local_actor)

  def change_password(username, new_password, actor) when is_binary(username) and is_binary(new_password),
    do: GenServer.call(__MODULE__, {:change_password, username, new_password, actor})

  def change_password(_username, _new_password, _actor), do: {:error, :invalid_request}

  @doc """
  Lists all users (without passwords).
  """
  def list_users, do: UserStore.list_users()

  @acl_operations [:produce, :consume]

  @doc """
  Grants `username` a per-topic ACL: `operation` (`:produce`/`:consume`) on `pattern` (an exact topic, or a
  `*`-suffixed prefix like `\"orders.*\"`). Returns `:ok`, or `{:error, :invalid_acl}` for a bad
  operation, or a pattern that is not text (`Malachi.AdminCall.name?/1`). Any other outcome is audited as
  `acl_granted` under `actor`.
  """
  @spec grant_acl(String.t(), atom(), String.t(), actor()) :: :ok | {:error, term()}
  def grant_acl(username, operation, pattern, actor \\ @local_actor)

  def grant_acl(username, operation, pattern, actor) when operation in @acl_operations and is_binary(pattern) do
    if AdminCall.name?(pattern),
      do:
        username
        |> AclStore.grant(operation, AclRegistry.parse_resource(pattern))
        |> acl_outcome(:acl_granted, "grant_acl", username, operation, pattern, actor),
      else: {:error, :invalid_acl}
  end

  def grant_acl(_username, _operation, _pattern, _actor), do: {:error, :invalid_acl}

  @doc """
  Revokes a per-topic ACL grant (idempotent). Returns `:ok` or `{:error, reason}`. Audited as `acl_revoked` under
  `actor`, but for a bad operation or pattern.
  """
  @spec revoke_acl(String.t(), atom(), String.t(), actor()) :: :ok | {:error, term()}
  def revoke_acl(username, operation, pattern, actor \\ @local_actor)

  def revoke_acl(username, operation, pattern, actor) when operation in @acl_operations and is_binary(pattern) do
    username
    |> AclStore.revoke(operation, AclRegistry.parse_resource(pattern))
    |> acl_outcome(:acl_revoked, "revoke_acl", username, operation, pattern, actor)
  end

  def revoke_acl(_username, _operation, _pattern, _actor), do: {:error, :invalid_acl}

  defp acl_outcome(result, event, action, username, operation, pattern, actor),
    do: audited(result, event, action, actor, %{target: username, operation: operation, resource: pattern})

  # Audits a change of an account by its outcome, and answers with it. For what runs in the loop it is called there,
  # rather than by the caller: the write is bounded below the caller's timeout (`Malachi.Auth.UserServer`), so the
  # event is written for every outcome, a timeout included.
  defp audited(result, event, action, actor, metadata) do
    status = if result == :ok, do: :success, else: :failure
    {name, credential} = named(actor)
    entry = metadata |> Map.merge(credential) |> Map.put(:result, inspect(result))
    Malachi.AuditLog.log_event(event, %{username: name}, action, status, entry)
    result
  end

  defp named({name, credential}), do: {name, credential}
  defp named(name), do: {name, %{}}

  @doc "Lists `username`'s ACL grants as `%{operation, resource}` maps (resource rendered as its pattern string)."
  @spec list_acls(String.t()) :: [%{operation: atom(), resource: String.t()}]
  def list_acls(username) do
    Enum.map(AclStore.list_grants(username), fn {operation, resource} ->
      %{operation: operation, resource: AclRegistry.render_resource(resource)}
    end)
  end

  @doc """
  Whether the subject has `permission` (or is `:admin`). Accepts either a `username`, looked up in
  the user table, where an unknown user has no permissions, or a permission list directly.
  """
  def has_permission?(username, permission) when is_binary(username) do
    case UserStore.get_user(username) do
      {:ok, {^username, _hash, permissions}} ->
        has_permission?(permissions, permission)

      {:error, _reason} ->
        false
    end
  end

  def has_permission?(permissions, permission) when is_list(permissions) do
    Authorization.superuser?(permissions) or permission in permissions
  end

  @doc """
  Parses a list of permission **strings** into the allowed permission atoms, or `:error` if any is unknown
  (or the input is not a list). The allowed permissions are `:admin`, `:produce`, `:consume`. Mapping
  explicitly (rather than `String.to_atom/1`) keeps an untrusted client from exhausting the atom table.
  """
  @spec parse_permissions([String.t()]) :: {:ok, [atom()]} | :error
  def parse_permissions(strings) when is_list(strings) do
    mapped =
      Enum.map(strings, fn
        "admin" -> :admin
        "produce" -> :produce
        "consume" -> :consume
        _other -> :invalid
      end)

    if :invalid in mapped, do: :error, else: {:ok, mapped}
  end

  def parse_permissions(_not_a_list), do: :error

  @doc """
  Parses an ACL operation **string** into `:produce`/`:consume`, or `:error`. Mapping explicitly (rather than
  `String.to_atom/1`) keeps an untrusted client from exhausting the atom table. Shared by the ACL management
  surfaces (wire ops, dashboard).
  """
  @spec parse_acl_operation(String.t()) :: {:ok, :produce | :consume} | :error
  def parse_acl_operation("produce"), do: {:ok, :produce}
  def parse_acl_operation("consume"), do: {:ok, :consume}
  def parse_acl_operation(_other), do: :error

  @impl true
  def init(:ok) do
    :ets.new(@sessions_table, [
      :set,
      :public,
      :named_table,
      read_concurrency: true,
      write_concurrency: true
    ])

    # Seed default users from config into the replicated user store (idempotent, skips existing). The
    # ra user cluster is started by Malachi.Application before this child, so writes have a leader.
    seed_default_users()

    # When configured (no explicit admin password), generate a random admin on first boot and log it once.
    generate_admin_if_absent()

    Logger.info(I18n.t(:auth_started))
    {:ok, %{}}
  end

  @impl true
  # A crash report prints the last message, and these carry passwords and token hashes: it keeps the request's
  # name only.
  def format_status(status) do
    Map.replace_lazy(status, :message, fn
      {:"$gen_call", from, request} when is_tuple(request) -> {:"$gen_call", from, elem(request, 0)}
      request when is_tuple(request) -> elem(request, 0)
      request -> request
    end)
  end

  @impl true
  def handle_call({:add_user, username, password, permissions, role, actor}, _from, state) do
    hash = hash_password(password)
    granted = %{target: username, permissions: permissions, role: role}

    case username
         |> UserStore.insert_user(hash, permissions, role)
         |> audited(:user_created, "add_user", actor, granted) do
      :ok ->
        Logger.info(I18n.t(:user_created, username: username))
        {:reply, :ok, state}

      {:error, reason} = error when reason in [:user_exists, :invalid_role] ->
        {:reply, error, state}

      error ->
        {:reply, store_failure(error), state}
    end
  end

  @impl true
  def handle_call({:set_role, username, role, actor}, _from, state) do
    result =
      case UserStore.set_role(username, role) do
        :ok ->
          Logger.info(I18n.t(:user_role_changed, username: username, role: inspect(role)))
          :ok

        {:error, reason} = error when reason in [:user_not_found, :invalid_role] ->
          error

        error ->
          store_failure(error)
      end

    {:reply, audited(result, :user_role_changed, "set_role", actor, %{target: username, role: role}), state}
  end

  @impl true
  def handle_call({:create_api_token, owner, name, hash, ttl_ms, actor}, _from, state) do
    result = UserStore.put_api_token(owner, name, hash, ttl_ms)
    {:reply, token_outcome(:api_token_created, result, owner, name, actor, token_metadata(hash, ttl_ms)), state}
  end

  @impl true
  def handle_call({:revoke_api_token, owner, name, actor}, _from, state) do
    result = UserStore.revoke_api_token(owner, name)
    {:reply, token_outcome(:api_token_revoked, result, owner, name, actor, %{}), state}
  end

  @impl true
  def handle_call({:remove_user, username, actor}, {caller, _tag}, state) do
    result = UserStore.delete_user(username)

    # Before the sessions end, so the entries read in the order of what happened.
    case audited(result, :user_removed, "remove_user", actor, %{target: username}) do
      :ok ->
        RemovedUsers.removed(username, actor |> named() |> elem(0), caller)
        # Drop the user's per-topic ACL grants too, so a deleted username leaves no dangling authorization
        # (best-effort: a store hiccup leaves grants that only matter if the username is later recreated).
        _ = AclStore.revoke_user(username)
        ConnectionRegistry.close_answered({:user, username}, caller)
        Logger.info(I18n.t(:user_removed, username: username))
        {:reply, :ok, state}

      {:error, _reason} ->
        {:reply, {:error, :persist_failed}, state}
    end
  end

  @impl true
  def handle_call({:change_password, username, new_password, actor}, _from, state) do
    new_hash = hash_password(new_password)

    case username
         |> UserStore.update_password(new_hash)
         |> audited(:password_changed, "change_password", actor, %{target: username}) do
      :ok ->
        Logger.info(I18n.t(:password_changed, username: username))
        {:reply, :ok, state}

      {:error, :user_not_found} ->
        {:reply, {:error, :user_not_found}, state}

      {:error, _reason} ->
        {:reply, {:error, :persist_failed}, state}
    end
  end

  # Logs, audits and normalizes one API token write, whatever its outcome: in the loop, as set_role is, but for
  # a creation `console_role?/1` refuses (no such owner, no role, or a replica that cannot say), which is audited
  # in the caller because it never gets there.
  defp token_outcome(event, result, owner, name, actor, metadata) do
    result = token_failure(result)
    if result == :ok, do: Logger.info(I18n.t(event, username: owner, name: name))

    audited(result, event, Atom.to_string(event), actor, Map.merge(metadata, %{target: owner, name: name}))
  end

  @doc false
  # What a token write answers with: its own refusals as they are, since each one tells the operator something
  # different to do; a replica that is not running, where nothing was sent, as `store_failure/1`; and any other
  # failure as `:timeout`, because a leader that went away after taking the command leaves it to the next one,
  # which may still commit it. Public for the same reason.
  @spec token_failure(:ok | {:error, term()}) :: :ok | {:error, term()}
  def token_failure(:ok), do: :ok

  def token_failure({:error, reason} = error)
      when reason in [
             :user_not_found,
             :no_console_role,
             :token_exists,
             :token_not_found,
             :invalid_token,
             :persist_failed,
             :timeout
           ],
      do: error

  def token_failure({:error, reason} = error) when reason in [:noproc, :system_not_started], do: store_failure(error)
  def token_failure(error), do: if(MachineVersion.refusal?(error), do: error, else: {:error, :timeout})

  @doc false
  # A machine version refusal is returned as it is, so a surface can tell the operator the cluster is mid
  # upgrade rather than that the write failed; any other store error is a persistence failure. Public only
  # so both branches are tested: the application's own user store always runs at the code version, so no
  # test node can make it refuse.
  @spec store_failure({:error, term()}) :: {:error, term()}
  def store_failure(reply) do
    if MachineVersion.refusal?(reply), do: reply, else: {:error, :persist_failed}
  end

  @doc false
  # Seeds one configured default user (`{username, password, permissions, role}`) and returns 1 when it was
  # created, 0 otherwise. Public, with `seed_outcome/2`, only so a user with a console role and the version
  # refusal are tested: the suite's own default users carry no role.
  @spec seed_user({String.t(), String.t(), [atom()], ConsoleRole.t() | nil}, integer()) :: 0 | 1
  def seed_user({username, password, permissions, role}, deadline) do
    username |> seed_insert(hash_password(password), permissions, role, deadline) |> seed_outcome(username)
  end

  @doc false
  @spec seed_outcome(:ok | {:error, term()}, String.t()) :: 0 | 1
  def seed_outcome(:ok, _username), do: 1
  def seed_outcome({:error, :user_exists}, _username), do: 0

  # A role on a cluster still below the version that introduced roles: the user is not created at all
  # rather than created without the role the operator asked for.
  def seed_outcome({:error, {:unsupported_command, _key, introduced, effective}}, username) do
    Logger.error(
      I18n.t(:default_user_role_pending,
        username: username,
        reason: MachineVersion.upgrade_pending_message(introduced, effective)
      )
    )

    0
  end

  def seed_outcome({:error, reason}, _username) do
    Logger.error(I18n.t(:user_store_persist_error, reason: inspect(reason)))
    0
  end

  defp seed_default_users do
    # Users to seed come entirely from config (config/dev.exs, config/test.exs, or env via
    # config/runtime.exs). No hard-coded fallback: an empty list seeds nothing.
    default_users = Application.get_env(:malachi, :default_users, [])

    # A shared deadline across all users: at cold boot a multi-node cluster may not have elected a leader
    # yet, so a transport error is transient (single-node forms instantly and never waits).
    deadline = System.monotonic_time(:millisecond) + 5_000

    seeded = Enum.reduce(default_users, 0, fn user, count -> count + seed_user(user, deadline) end)

    if seeded > 0 do
      Logger.info(I18n.t(:default_users_loaded, count: seeded))
    end
  end

  @doc """
  Generates a random password for `username` (an admin) and seeds it, but only when generation is enabled
  (`:generate_admin` config, set when no admin password is configured) and no such user exists yet. The
  password is **logged once**; the replicated store dedups, so on a multi-node boot exactly one node's seed
  succeeds and announces its password (the others get `:user_exists` and discard theirs). A no-op when
  generation is disabled or the admin already exists. Called at boot after `seed_default_users/0`.
  """
  @spec generate_admin_if_absent(String.t()) :: :ok
  def generate_admin_if_absent(username \\ "admin") do
    if Application.get_env(:malachi, :generate_admin, false) do
      password = generate_password()
      deadline = System.monotonic_time(:millisecond) + 5_000

      case seed_insert(username, hash_password(password), [:admin], nil, deadline) do
        :ok -> announce_generated_admin(username, password)
        # already seeded (an explicit config or another node) or unreachable: no password to announce
        _other -> :ok
      end
    else
      :ok
    end
  end

  # A strong, URL-safe random password (192 bits of entropy).
  defp generate_password do
    24 |> :crypto.strong_rand_bytes() |> Base.url_encode64(padding: false)
  end

  defp announce_generated_admin(username, password) do
    Logger.warning(I18n.t(:admin_password_generated, username: username, password: password))
    :ok
  end

  # Inserts a seed user, retrying a transient transport error until `deadline` (the cluster reaching quorum).
  # `:ok`, `{:error, :user_exists}`, `{:error, :invalid_role}` and a version refusal are terminal: none of
  # them changes by waiting a few seconds.
  defp seed_insert(username, hash, permissions, role, deadline) do
    case UserStore.insert_user(username, hash, permissions, role) do
      {:error, reason} = err when reason not in [:user_exists, :invalid_role] ->
        if not MachineVersion.refusal?(err) and System.monotonic_time(:millisecond) < deadline do
          Process.sleep(100)
          seed_insert(username, hash, permissions, role, deadline)
        else
          err
        end

      reply ->
        reply
    end
  end

  defp hash_password(password) do
    Argon2.hash_pwd_salt(password)
  end

  defp verify_password(password, stored_hash) when is_binary(password), do: Argon2.verify_pass(password, stored_hash)
  defp verify_password(_not_a_password, _stored_hash), do: Argon2.no_user_verify()

  # Session management moved to Malachi.Auth.SessionManager
  # Sessions table kept for backward compatibility but SessionManager is primary
end
