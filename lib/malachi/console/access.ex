defmodule Malachi.Console.Access do
  @moduledoc """
  Who may reach which route of the HTTP endpoint (`Malachi.Console.Router`), decided in one place: no route
  decides access on its own.

  ## Console roles, not wire permissions

  A route requires a **console role** (`Malachi.Auth.ConsoleRole`): `:viewer` reads, `:editor` adds the
  mutations that are not security (storage policies), `:admin` adds users, ACLs and diagnostics. The wire
  permissions `:produce` and `:consume` grant no console role: an account that publishes records cannot
  read the cluster's operational state over HTTP. The one bridge is the superuser
  (`Malachi.Auth.Authorization.superuser?/1`): a wire `:admin` is a console `:admin` as well, so an
  existing admin keeps everything (`effective_role/2`).

  ## The route table

  `routes/0` lists every route with the level it requires: `:public` (no credentials), `:authenticated`
  (any valid session or API token, with or without a role), or a role. `required_role/2` reads it; a route missing
  from it requires `:admin`, so forgetting a row denies rather than leaks. The read API (#230) adds its
  `/api/v1` rows here.

  ## Mutations

  Every route that changes state is a **mutation** (`mutations/0`), served by `Malachi.Console.Mutation`
  under one contract: a dry run that previews it, an apply that sends back what the preview expected, and
  an audit entry for each. A mutation is declared once, with the module that implements it, and that one
  declaration adds both of its routes to the table: `POST <path>/dry_run` and `POST <path>`. So no
  mutation can exist without its dry run, and no other row of `/api/v1` takes a method other than `GET`
  (a test holds the table to that).

  ## Resolving a request

  `resolve/3` turns the credentials of a request into a subject. The session only proves identity: the
  role and the permissions are read from the user registry on every request
  (`Malachi.Auth.UserStore.get_principal/1`, a query against the replica on the node that received the
  request), so a role change or a removed account takes effect on the next request each node serves once
  its replica has applied the change, not on the next login. That read is eventually consistent: a
  follower lagging the leader answers with the old role for the replication lag, and a node cut off from
  the leader keeps answering with it until it rejoins, or until its cutoff when one is set
  (`Malachi.Auth.Isolation`, off by default). A Server-Sent Events stream is
  checked again while it runs, so a role taken away, or a session or API token that ends, ends the stream
  within 10 seconds (`Malachi.Console.StreamAccess`).

  The read needs only the local replica, not a leader or a quorum. When that replica is not running (a
  member restarting, or not yet joined at boot), or the node is past that cutoff, the request is answered 503 (`:principal_unavailable`)
  rather than served from the session, which is the price of the registry being the authority.

  ## API tokens are read-only

  A credential shaped like an API token (`Malachi.Auth.ApiToken`) is looked up by its hash in the same
  registry, with its owner, in one local query. It admits as its owner, but never above `:viewer` and
  never above the role the owner holds now: an owner who loses their role takes their tokens down with
  them. The subject carries **no wire permissions**, so no check on `permissions` can find the owner's
  `:admin`, and `read_only?/1` is true for it. `admit/3` refuses it every mutation as
  `{:error, :read_only_token}` before the role is looked at, so the refusal says what the credential is
  rather than which role it lacks; the HTTP method does not answer it, since a read may be a `POST`.

  A token is not bound to an address, unlike a session: the machine holding it may move. It ends when it
  expires (by this node's clock), when it is revoked, or with its owner, each as soon as the local replica
  has applied it; a node cut off from the leader goes on admitting a revoked token until it rejoins, and
  only an expiry, or that cutoff when one is set, bounds that.

  ## Terminal sessions

  A session a terminal got through the browser (`Malachi.Console.CliLogin`) does what the user who approved it may
  do, with one exception: it does not approve another terminal, which is what `POST /cli/authorize` does, and is
  refused there as `{:error, :terminal_cannot_approve}`. So whoever holds one that leaked cannot renew it by itself.
  That bounds a session and not an administrator, who can create an account and sign in as it.

  What a request is recorded with says which session made it, by its digest, and `via` whether it was a terminal's,
  on every route. So does the entry of a change it made to an account or a permission, of a record it sent, and of
  records it read. The entry of any other change holds the `audit_id` of the request.

  ## Rate limits

  Three rate limit buckets are spent, split by what the request has proven. A session that validates spends
  its own `:dashboard_api` budget and an API token its own `:api_token` budget, each keyed by a digest of
  the credential. One that does not validate is charged to the address's `:dashboard_auth` bucket, the one
  logins use, before its refusal is audited. A session is charged **before** it is validated, since
  validation is what writes the expiry and hijack audit events. An API token has to be looked up first to
  tell which bucket it spends, so an invented one costs a read of the local replica even from an address
  that is out of budget: one map lookup, with nothing written. While the replica cannot be read no token can be
  told from an invented one, so each spends its own `:api_token` budget and the address's is left alone. The
  price, for as long as that lasts: a caller who invents a new token for every request is never limited, and
  each one leaves the limiter an entry for an hour.

  With authentication disabled (`MALACHI_DASHBOARD_AUTH_ENABLED=false`) every request is the anonymous
  subject from `anonymous/0`, which holds `:admin`: the switch exists for local work, and it lets every
  route through as it always has. `GET /api/v1/me` reports it with `authenticated: false`.
  """

  alias Malachi.AuditLog
  alias Malachi.Auth
  alias Malachi.Auth.ApiToken
  alias Malachi.Auth.Authorization
  alias Malachi.Auth.ConsoleRole
  alias Malachi.Auth.SessionManager
  alias Malachi.Auth.UserStore
  alias Malachi.Metrics
  alias Malachi.RateLimiter

  @typedoc "What a route requires."
  @type level :: :public | :authenticated | ConsoleRole.t()

  @typedoc "A path pattern: literal segments, `:param` for any one non-empty segment, or `:any` for any path."
  @type pattern :: [String.t() | :param] | :any

  @typedoc """
  Who is asking. `session` is the digest of the credential (`session_digest/1`), a session's or an API
  token's; `api_token` is set only for the latter. `via` is how a session was opened, and `nil` without one.
  An API token makes the subject read-only (`read_only?/1`).
  """
  @type subject :: %{
          username: String.t() | nil,
          role: ConsoleRole.t() | nil,
          permissions: [atom()],
          authenticated: boolean(),
          session: String.t() | nil,
          api_token: %{name: String.t(), hash: ApiToken.hash()} | nil,
          via: SessionManager.via() | nil
        }

  @typedoc "The credential a request came with and where from, for a check repeated after it was admitted."
  @type origin :: %{token: String.t() | nil, ip: term(), user_agent: String.t()}

  @typedoc "The request an `admit/3` decision is about, for its audit event."
  @type request :: %{ip: String.t(), user_agent: String.t(), method: String.t() | atom(), path: String.t()}

  @typedoc "Why a request was not resolved to a subject."
  @type resolve_error ::
          {:error, :authentication_required}
          | {:error, :session_expired | :session_hijack_attempt | :invalid_session | :principal_unavailable}
          | {:error, :invalid_api_token | :api_token_expired}
          | {:error, :rate_limit_exceeded, non_neg_integer()}
          | {:error, :api_rate_limit_exceeded, non_neg_integer(), String.t(), String.t() | nil,
             SessionManager.via() | nil}

  @capabilities %{
    viewer: [:read_cluster],
    editor: [:manage_policies, :inspect_records],
    admin: [:manage_users, :manage_acls, :diagnostics]
  }

  # Every mutation, `{path, level, module}`: `module` implements `Malachi.Console.Mutation`, and the path is the
  # apply's; its dry run is the same path with `dry_run` appended. Mutations that are not security: `:editor`.
  @mutations [
    {["api", "v1", "policies", :param, "define"], :editor, Malachi.Console.Mutations.DefinePolicy},
    {["api", "v1", "policies", :param, "delete"], :editor, Malachi.Console.Mutations.DeletePolicy},
    {["api", "v1", "topics", :param, "policy", "bind"], :editor, Malachi.Console.Mutations.BindTopicPolicy},
    # Writes the producers' data: an editor or above, and the topic's produce permission on top, which the mutation
    # checks itself.
    {["api", "v1", "topics", :param, "records", "send"], :editor, Malachi.Console.Mutations.SendRecord},
    # Gives up data for good, so it is an administrator's.
    {["api", "v1", "topics", :param, "ranges", :param, "seal"], :admin, Malachi.Console.Mutations.SealRange},
    # As irreversible, for a whole topic.
    {["api", "v1", "topics", :param, "delete"], :admin, Malachi.Console.Mutations.DeleteTopic},
    # Ends rollback for the whole cluster, so both are an administrator's.
    {["api", "v1", "flags", :param, "enable"], :admin, Malachi.Console.Mutations.EnableFlag},
    {["api", "v1", "flags", :param, "pause"], :admin, Malachi.Console.Mutations.PauseFlag},
    # Acts on credentials, as the users' own routes do.
    {["api", "v1", "sessions", :param, "revoke"], :admin, Malachi.Console.Mutations.RevokeSession},
    {["api", "v1", "users", :param, "sessions", "revoke"], :admin, Malachi.Console.Mutations.RevokeUserSessions},
    {["api", "v1", "lockouts", :param, "clear"], :admin, Malachi.Console.Mutations.ClearLockout}
  ]

  @mutation_routes for {path, level, _module} <- @mutations,
                       route <- [{"POST", path ++ ["dry_run"], level}, {"POST", path, level}],
                       do: route

  @routes [
            # Public: the login flow (the browser's /login and the scripts' /token) and the probes send no
            # credentials. The application shell is not a row: it is static files with no data in them.
            {"POST", ["login"], :public},
            {"POST", ["token"], :public},
            {"GET", ["csrf"], :public},
            {"POST", ["logout"], :public},
            {"POST", ["cli", "token"], :public},
            {"GET", ["health"], :public},
            {"GET", ["ready"], :public},
            {"OPTIONS", :any, :public},
            # Any valid credential: the shell needs to know who it is talking to before it knows what it may show.
            {"GET", ["api", "v1", "me"], :authenticated},
            # Approves a terminal's login, with the role of whoever approves it.
            {"POST", ["cli", "authorize"], :authenticated},
            {"GET", ["api", "v1", "producers"], :viewer},
            {"GET", ["api", "v1", "cluster"], :viewer},
            {"GET", ["api", "v1", "flags"], :viewer},
            {"GET", ["api", "v1", "ring", "vnodes"], :viewer},
            {"GET", ["api", "v1", "topics"], :viewer},
            {"GET", ["api", "v1", "topics", :param, "ranges"], :viewer},
            {"GET", ["api", "v1", "topics", :param, "segments"], :viewer},
            {"GET", ["api", "v1", "groups"], :viewer},
            {"GET", ["api", "v1", "groups", :param], :viewer},
            {"GET", ["api", "v1", "metrics", "history"], :viewer},
            {"GET", ["api", "v1", "stream"], :viewer},
            {"GET", ["api", "v1", "signals"], :viewer},
            {"GET", ["api", "v1", "policies"], :viewer},
            {"GET", ["api", "v1", "topics", :param, "policy"], :viewer},
            # Where a blocked range's copies end: a viewer reads the evidence, only an admin seals.
            {"GET", ["api", "v1", "ranges", "blocked"], :viewer},
            # Reading records shows the producers' data: an editor or above, and the topic's consume permission on
            # top, which the route checks itself (`Malachi.Console.Records`).
            {"GET", ["api", "v1", "records"], :editor},
            {"GET", ["api", "v1", "topics", :param, "records", :param], :editor},
            {"GET", ["api", "v1", "topics", :param, "records", :param, "value"], :editor},
            # Who is signed in and who is locked out name users and their addresses.
            {"GET", ["api", "v1", "sessions"], :admin},
            {"GET", ["api", "v1", "users"], :admin},
            {"GET", ["api", "v1", "lockouts"], :admin},
            # The audit trail of console changes names who changed what, from where.
            {"GET", ["api", "v1", "audit"], :admin},
            {"GET", ["api", "v1", "audit", :param], :admin},
            # Reads of the cluster's operational state.
            {"GET", ["metrics"], :viewer},
            {"GET", ["topic"], :viewer},
            {"GET", ["rate_limits"], :viewer},
            {"GET", ["policies"], :viewer},
            {"GET", ["topics", :param, "policy"], :viewer},
            # Users and ACLs, read and written.
            {"GET", ["users"], :admin},
            {"POST", ["users"], :admin},
            {"DELETE", ["users", :param], :admin},
            {"PUT", ["users", :param, "password"], :admin},
            {"PUT", ["users", :param, "role"], :admin},
            {"GET", ["users", :param, "acls"], :admin},
            {"POST", ["users", :param, "acls"], :admin},
            {"DELETE", ["users", :param, "acls"], :admin}
          ] ++ @mutation_routes

  @doc "Every route as `{method, pattern, level}`, in the order `required_role/2` matches them."
  @spec routes() :: [{String.t(), pattern(), level()}]
  def routes, do: @routes

  @doc """
  The level `method` on `path` requires. `path` is the request path without its query, and `method` the
  upper case method name (an atom is accepted too). A path no row matches requires `:admin`.

  ## Examples

      iex> Malachi.Console.Access.required_role("GET", "/metrics")
      :viewer

      iex> Malachi.Console.Access.required_role(:POST, "/api/v1/topics/orders/policy/bind/dry_run")
      :editor

      iex> Malachi.Console.Access.required_role("GET", "/not-a-route")
      :admin

  """
  @spec required_role(String.t() | atom(), String.t()) :: level()
  def required_role(method, path) when is_atom(method), do: required_role(Atom.to_string(method), path)

  def required_role(method, path) when is_binary(method) and is_binary(path) do
    segments = String.split(path, "/", trim: true)

    Enum.find_value(@routes, :admin, fn {route_method, pattern, level} ->
      if route_method == method and matches?(pattern, segments), do: level
    end)
  end

  @doc """
  Every mutation as `{path, level, module}`, with the apply's path: its dry run is the path with
  `dry_run` appended, and `module` implements `Malachi.Console.Mutation`.
  """
  @spec mutations() :: [{[String.t() | :param], level(), module()}]
  def mutations, do: @mutations

  @doc """
  The mutation `method` on `path` reaches, as `{module, params, mode}` with the path's `:param` segments in
  order and `mode` `:dry_run` or `:apply`, or `nil` when it reaches none. `path` is split as `required_role/2`
  splits it.

  ## Examples

      iex> Malachi.Console.Access.mutation("POST", "/api/v1/policies/short/define/dry_run")
      {Malachi.Console.Mutations.DefinePolicy, ["short"], :dry_run}

      iex> Malachi.Console.Access.mutation("POST", "/api/v1/topics/orders/policy/bind")
      {Malachi.Console.Mutations.BindTopicPolicy, ["orders"], :apply}

      iex> Malachi.Console.Access.mutation("GET", "/api/v1/policies/short/define")
      nil

  """
  @spec mutation(String.t() | atom(), String.t()) :: {module(), [String.t()], :dry_run | :apply} | nil
  def mutation(method, path) when is_atom(method), do: mutation(Atom.to_string(method), path)
  def mutation("POST", path) when is_binary(path), do: path |> String.split("/", trim: true) |> find_mutation()
  def mutation(_method, _path), do: nil

  defp find_mutation(segments) do
    Enum.find_value(@mutations, fn {pattern, _level, module} ->
      cond do
        matches?(pattern ++ ["dry_run"], segments) -> {module, params(pattern, segments), :dry_run}
        matches?(pattern, segments) -> {module, params(pattern, segments), :apply}
        true -> nil
      end
    end)
  end

  defp params(pattern, segments), do: for({:param, segment} <- Enum.zip(pattern, segments), do: segment)

  @doc """
  Whether `segments`, a request path split on `/`, fit `pattern`.

      iex> Malachi.Console.Access.matches?(["users", :param], ["users", "alice"])
      true

      iex> Malachi.Console.Access.matches?(["users", :param], ["users"])
      false

  """
  @spec matches?(pattern(), [String.t()]) :: boolean()
  def matches?(:any, _segments), do: true
  def matches?(pattern, segments) when length(pattern) != length(segments), do: false

  def matches?(pattern, segments) do
    pattern
    |> Enum.zip(segments)
    |> Enum.all?(fn
      {:param, segment} -> segment != ""
      {literal, segment} -> literal == segment
    end)
  end

  @doc """
  The console role `permissions` and a stored `role` add up to: the stored role, raised to `:admin` for a
  superuser. The wire permissions `:produce` and `:consume` add nothing.

  ## Examples

      iex> Malachi.Console.Access.effective_role([:produce], nil)
      nil

      iex> Malachi.Console.Access.effective_role([:admin], :viewer)
      :admin

      iex> Malachi.Console.Access.effective_role([], :editor)
      :editor

  """
  @spec effective_role([atom()], ConsoleRole.t() | nil) :: ConsoleRole.t() | nil
  def effective_role(permissions, role) do
    ConsoleRole.max(role, if(Authorization.superuser?(permissions), do: :admin))
  end

  @doc """
  What `role` lets an operator do, as the console renders it: the capabilities of the role and of every
  role below it. No role has none.

  ## Examples

      iex> Malachi.Console.Access.capabilities(:editor)
      [:read_cluster, :manage_policies, :inspect_records]

      iex> Malachi.Console.Access.capabilities(nil)
      []

  """
  @spec capabilities(ConsoleRole.t() | nil) :: [atom()]
  def capabilities(role) do
    for granted <- ConsoleRole.all(), ConsoleRole.includes?(role, granted), capability <- @capabilities[granted] do
      capability
    end
  end

  @doc """
  Whether `subject` may reach a route that requires `level`: `:ok`, `{:error, :authentication_required}`
  for no subject, or `{:error, {:missing_role, level, role}}` naming what is missing.
  """
  @spec authorize(subject() | nil, level()) ::
          :ok | {:error, :authentication_required} | {:error, {:missing_role, ConsoleRole.t(), ConsoleRole.t() | nil}}
  def authorize(_subject, :public), do: :ok
  def authorize(nil, _level), do: {:error, :authentication_required}
  def authorize(%{}, :authenticated), do: :ok

  def authorize(%{role: role}, required) do
    if ConsoleRole.includes?(role, required), do: :ok, else: {:error, {:missing_role, required, role}}
  end

  @doc "The subject of every request while authentication is disabled: no user, and every role."
  @spec anonymous() :: subject()
  def anonymous do
    %{username: nil, role: :admin, permissions: [], authenticated: false, session: nil, api_token: nil, via: nil}
  end

  @doc """
  Whether `subject` came in with an API token, and so may change nothing, whoever owns it. `admit/3` refuses it before the role is looked at, and a surface that changes something on a path
  `admit/3` lets an API token reach asks here too.
  """
  @spec read_only?(subject()) :: boolean()
  def read_only?(%{api_token: api_token}), do: api_token != nil

  @doc """
  Who a change is recorded as made by: the subject's username, or `"dashboard"` for the anonymous subject
  of a node with authentication disabled, as the dashboard has always recorded it.

      iex> Malachi.Console.Access.actor(%{username: "alice"})
      "alice"

      iex> Malachi.Console.Access.actor(Malachi.Console.Access.anonymous())
      "dashboard"

  """
  @spec actor(subject() | map()) :: String.t()
  def actor(%{username: username}) when is_binary(username), do: username
  def actor(_anonymous), do: "dashboard"

  @doc "Who makes a change to an account, for its audit entry: `actor/1`, and `credential/1` of the same subject."
  @spec caller(subject()) :: Auth.actor()
  def caller(subject), do: {actor(subject), credential(subject)}

  @doc """
  The subject as it is now, if one admitted at `level` still would be, for work that outlives its request
  (`Malachi.Console.StreamAccess`, `Malachi.Console.Records`). The credential is resolved again, a session with the
  `origin` it was presented from, and the role read again from the registry, spending no rate limit budget
  and auditing nothing. An unreadable replica is an error too, so access that cannot be confirmed ends. The
  subject of a node with authentication disabled has nothing to check.
  """
  @spec recheck(subject(), level(), origin()) :: {:ok, subject()} | {:error, term()}
  def recheck(%{authenticated: false} = subject, _level, _origin), do: {:ok, subject}

  def recheck(subject, level, origin) do
    with {:ok, current} <- current(subject, origin),
         :ok <- authorize(current, level),
         do: {:ok, current}
  end

  defp current(%{api_token: %{hash: hash}}, _origin), do: api_token_subject(hash)

  defp current(%{username: username, session: digest, via: via}, origin) do
    if Auth.session_valid?(origin.token, origin.ip, origin.user_agent),
      do: principal(username, digest, via),
      else: {:error, :invalid_session}
  end

  @doc "Whether authentication is enabled (`MALACHI_DASHBOARD_AUTH_ENABLED`, on unless set to false)."
  @spec auth_enabled?() :: boolean()
  def auth_enabled?, do: Application.get_env(:malachi, :dashboard_auth_enabled, true)

  @doc """
  The credential in a request, a session token or an API token: the `Authorization: Bearer` header first, the primary mechanism for
  every client, then the `malachi_token` cookie, which a browser login sets as a convenience. `nil` when
  neither is present. `authorization` and `cookie` are the raw header values, or `nil`.
  """
  @spec token(String.t() | nil, String.t() | nil) :: String.t() | nil
  def token(authorization, cookie), do: bearer_token(authorization) || cookie_token(cookie)

  defp bearer_token("Bearer " <> token) when token != "", do: token
  defp bearer_token(_other), do: nil

  defp cookie_token(nil), do: nil

  defp cookie_token(cookie) do
    cookie
    |> String.split(";")
    |> Enum.find_value(fn pair ->
      case pair |> String.trim() |> String.split("=", parts: 2) do
        ["malachi_token", value] when value != "" -> String.trim(value)
        _other -> nil
      end
    end)
  end

  @doc """
  The whole decision for one request to a route that requires `level` (not `:public`): resolves `token`,
  authorizes the subject, and records the outcome, so every route audits and counts alike. Returns
  `{:ok, subject}`, or the refusal `resolve/3` or `authorize/2` gave. With authentication disabled the
  subject is `anonymous/0` and nothing is spent or recorded.

  What is recorded: `:dashboard_access` on success; `:dashboard_auth_failure` and the failure counter for
  an invalid credential or a missing role; `:dashboard_api_rate_limited` for a session or an API token over
  its budget and `:dashboard_auth_failure` for an address over the login budget, each with its blocked
  counter. A request made with an API token is recorded with the token's digest, and its name once it is
  known, so what a machine did can be told from what its owner did. A
  request with no credentials at all records nothing, as a page load before login is not an attack.
  """
  @spec admit(String.t() | nil, level(), request()) ::
          {:ok, subject()}
          | resolve_error()
          | {:error, {:missing_role, ConsoleRole.t(), ConsoleRole.t() | nil}}
          | {:error, :read_only_token | :terminal_cannot_approve}
  def admit(token, level, request) do
    if auth_enabled?() do
      outcome =
        with {:ok, subject} <- resolve(token, request.ip, request.user_agent),
             :ok <- refused_by(writable(subject, request), subject, request),
             :ok <- refused_by(authorize(subject, level), subject, request) do
          {:ok, subject}
        end

      record(outcome, request, token)
    else
      {:ok, anonymous()}
    end
  end

  # Refused before the role is read, so the answer names the credential, not a role it would lack anyway. The other
  # writes an API token could name need a role above its ceiling.
  defp writable(%{via: :terminal}, request),
    do: if(approves_terminal?(request.path), do: {:error, :terminal_cannot_approve}, else: :ok)

  defp writable(%{api_token: nil}, _request), do: :ok

  defp writable(_api_token, request) do
    if mutation(request.method, request.path) != nil or approves_terminal?(request.path),
      do: {:error, :read_only_token},
      else: :ok
  end

  defp approves_terminal?(path), do: String.split(path, "/", trim: true) == ["cli", "authorize"]

  defp refused_by(:ok, _subject, _request), do: :ok

  defp refused_by({:error, missing} = refusal, subject, request) do
    Metrics.increment_dashboard_auth_failed()
    metadata = Map.merge(%{reason: missing}, credential(subject))
    audit(:dashboard_auth_failure, subject.username, request, :failure, metadata)
    refusal
  end

  @doc """
  What an audit entry says of the credential `subject` came with: an API token's name and digest, or a session's
  digest and `via`, how it was opened. Never the credential. Nothing with authentication disabled.
  """
  @spec credential(subject() | map()) :: map()
  def credential(%{api_token: %{name: name}, session: digest}), do: %{token_name: name, token_digest: digest}
  def credential(%{session: digest, via: via}) when is_binary(digest), do: %{session: digest, via: via}
  def credential(_anonymous), do: %{}

  # The same of a credential that named nobody: only an API token's digest is worth following.
  defp token_metadata(credential) when is_binary(credential),
    do: if(ApiToken.api_token?(credential), do: %{token_digest: session_digest(credential)}, else: %{})

  defp record({:ok, subject} = admitted, request, _token) do
    metadata = Map.merge(%{method: request.method}, credential(subject))
    audit(:dashboard_access, subject.username, request, :success, metadata)
    admitted
  end

  # A role refusal, and one that names the credential, were recorded where they happened, with the user
  # they belong to.
  defp record({:error, {:missing_role, _required, _role}} = refusal, _request, _token), do: refusal
  defp record({:error, :read_only_token} = refusal, _request, _token), do: refusal
  defp record({:error, :terminal_cannot_approve} = refusal, _request, _token), do: refusal
  defp record({:error, :authentication_required} = refusal, _request, _token), do: refusal

  defp record({:error, :api_rate_limit_exceeded, retry_after_ms, digest, username, via} = refusal, request, token) do
    # Counted and audited apart from login throttling, so a busy console never reads as a brute force
    # attempt, and recorded under the credential's digest (never the credential) with the user it belongs to,
    # when the registry could be read to tell.
    action = api_bucket(token)
    Metrics.increment_rate_limit_blocked(action)
    credential = if action == :api_token, do: %{token_digest: digest}, else: %{session: digest, via: via}
    metadata = Map.put(credential, :retry_after_ms, retry_after_ms)
    audit(:dashboard_api_rate_limited, username, request, :rate_limited, metadata)

    refusal
  end

  defp record({:error, :rate_limit_exceeded, retry_after_ms} = refusal, request, token) do
    Metrics.increment_dashboard_auth_blocked()
    metadata = Map.merge(%{retry_after_ms: retry_after_ms}, token_metadata(token))
    audit(:dashboard_auth_failure, nil, request, :rate_limited, metadata)
    refusal
  end

  defp record({:error, reason} = refusal, request, token) do
    Metrics.increment_dashboard_auth_failed()
    audit(:dashboard_auth_failure, nil, request, :failure, Map.merge(%{reason: reason}, token_metadata(token)))
    refusal
  end

  defp audit(event, username, request, status, metadata) do
    context = if username, do: %{username: username, ip: request.ip}, else: %{ip: request.ip}

    AuditLog.log_event(
      event,
      context,
      "http_#{request.method}_#{request.path}",
      status,
      Map.put(metadata, :path, request.path)
    )
  end

  @doc """
  Resolves `token` (from `token/2`) to the subject behind it, from `client_ip` and `user_agent`, spending
  the rate limit buckets described in the module documentation. The role and permissions come from the
  registry, not the session. Every error says what happened; `Malachi.HTTP.Problem.from_error/1` names its
  response. A request refused for lack of a role still spent its credential's budget: it is authenticated work.
  """
  @spec resolve(String.t() | nil, term(), String.t()) :: {:ok, subject()} | resolve_error()
  def resolve(nil, _client_ip, _user_agent), do: {:error, :authentication_required}

  def resolve(token, client_ip, user_agent) do
    if ApiToken.api_token?(token),
      do: resolve_api_token(token, client_ip),
      else: resolve_session(token, client_ip, user_agent)
  end

  # A token known not to be live spends the address's login bucket before it is answered. An unreadable replica
  # says nothing about the token, so that spends the token's own: a live one polling through the outage must not
  # lock its address out of logging in, nor stop hearing the 503 that says what is wrong.
  defp resolve_api_token(token, client_ip) do
    case token |> ApiToken.hash() |> api_token_subject() do
      {:ok, subject} -> within_budget(token, subject.username, nil, fn -> {:ok, subject} end)
      {:error, :principal_unavailable} = error -> within_budget(token, nil, nil, fn -> error end)
      {:error, reason} -> with :ok <- check_login_bucket(client_ip), do: {:error, reason}
    end
  end

  defp api_token_subject(hash) do
    case UserStore.get_api_token(hash) do
      {:ok, {token, owner}} ->
        if ApiToken.expired?(token.expires_at, System.system_time(:millisecond)),
          do: {:error, :api_token_expired},
          else: {:ok, read_only_subject(token, owner, hash)}

      {:error, :token_not_found} ->
        {:error, :invalid_api_token}

      {:error, _unreachable} ->
        {:error, :principal_unavailable}
    end
  end

  defp read_only_subject(token, owner, hash) do
    %{
      username: owner.username,
      role: if(ConsoleRole.includes?(effective_role(owner.permissions, owner.role), :viewer), do: :viewer),
      permissions: [],
      authenticated: true,
      session: ApiToken.digest(hash),
      api_token: %{name: token.name, hash: hash},
      via: nil
    }
  end

  defp resolve_session(token, client_ip, user_agent) do
    if Auth.session_valid?(token, client_ip, user_agent) do
      token |> Auth.validate_token(client_ip, user_agent) |> admit(token)
    else
      case check_login_bucket(client_ip) do
        :ok -> token |> Auth.validate_token(client_ip, user_agent) |> admit(token)
        {:error, :rate_limit_exceeded, retry_after_ms} -> {:error, :rate_limit_exceeded, retry_after_ms}
      end
    end
  end

  # A session that stopped validating between the check above and the validation (it expired in the gap)
  # is answered with the reason, once.
  defp admit({:error, reason}, _token), do: {:error, reason}

  defp admit({:ok, %{username: username, via: via}}, token),
    do: within_budget(token, username, via, fn -> principal(username, session_digest(token), via) end)

  # Spends one unit of the credential's own bucket, then answers with `admitted`.
  defp within_budget(token, username, via, admitted) do
    case check_api_bucket(token) do
      :ok ->
        admitted.()

      {:error, :rate_limit_exceeded, retry_after_ms} ->
        {:error, :api_rate_limit_exceeded, retry_after_ms, session_digest(token), username, via}
    end
  end

  # The registry is the authority, not the session: a user removed on another node still holds a session
  # here (sessions are per node), and reads as an invalid session.
  defp principal(username, digest, via) do
    case UserStore.get_principal(username) do
      {:ok, %{permissions: permissions, role: role}} ->
        {:ok,
         %{
           username: username,
           role: effective_role(permissions, role),
           permissions: permissions,
           authenticated: true,
           session: digest,
           api_token: nil,
           via: via
         }}

      {:error, :user_not_found} ->
        {:error, :invalid_session}

      {:error, _unreachable} ->
        {:error, :principal_unavailable}
    end
  end

  @doc """
  The login bucket's limit, read in one place for the two checks that spend it and for `/rate_limits`.
  Unlike `:dashboard_api` it has no off switch: a limit of 0 does not disable brute force protection.
  """
  @spec login_bucket_config() :: %{limit: non_neg_integer(), window_ms: pos_integer()}
  def login_bucket_config do
    %{
      limit: Application.get_env(:malachi, :dashboard_auth_rate_limit, 10),
      window_ms: Application.get_env(:malachi, :dashboard_auth_rate_window_ms, 60_000)
    }
  end

  @doc "Spends one unit of `client_ip`'s login bucket: `:ok` or `{:error, :rate_limit_exceeded, retry_after_ms}`."
  @spec check_login_bucket(term()) :: :ok | {:error, :rate_limit_exceeded, non_neg_integer()}
  def check_login_bucket(client_ip), do: RateLimiter.check_limit(client_ip, :dashboard_auth, login_bucket_config())

  defp check_api_bucket(token) do
    action = api_bucket(token)

    case RateLimiter.action_config(action) do
      nil -> :ok
      config -> RateLimiter.check_limit(session_digest(token), action, config)
    end
  end

  defp api_bucket(token), do: if(ApiToken.api_token?(token), do: :api_token, else: :dashboard_api)

  @doc """
  What the API buckets are keyed by: a digest of the session or API token, never the token. The limiter's table is
  public, and its blocked identifiers are printed by `/rate_limits`, so a raw token there would hand a live
  session to whoever reads it. 128 bits of SHA-256 cannot be reversed or collide in practice, and it is
  what the `:dashboard_api_rate_limited` audit event records, so the two can be matched.
  """
  @spec session_digest(String.t()) :: String.t()
  def session_digest(token), do: token |> ApiToken.hash() |> ApiToken.digest()
end
