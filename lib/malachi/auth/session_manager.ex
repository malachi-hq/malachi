defmodule Malachi.Auth.SessionManager do
  @moduledoc """
  Advanced session management with IP binding and trusted proxy support.

  Extends the basic session system with:

  - **IP Binding**: Binds sessions to source IP address to prevent hijacking
  - **Trusted Proxies**: Supports CIDR ranges of trusted proxies (NAT, load balancers)
  - **Activity Tracking**: Tracks last activity for dynamic timeout
  - **Session Revocation**: Allows manual revocation of specific sessions or all sessions for a user

  What is audited, logged or listed names a session by `:session`, its digest
  (`Malachi.Console.Access.session_digest/1`), which is not a credential, and never by any part of its token.

  ## Configuration

  - `session_timeout_seconds` - Session expiration time (default: 3600 = 1 hour)
  - `session_ip_binding` - Enables IP binding (default: true)
  - `session_ua_binding` - Enables User-Agent binding (default: false)
  - `trusted_proxy_ranges` - List of CIDR ranges for trusted proxies (default: `[]`, nothing is trusted)

  ## Trusted Proxies

  The default is an empty list, so **no range is trusted and no session is exempted** from the binding
  check (which itself runs unless `session_ip_binding` is false). The ranges below are an example to
  copy, not a default: without this setting a client whose public address changes (mobile, a NAT pool
  that rotates) fails the check on its next request.

  For environments with NAT or corporate proxies, configure trusted ranges:

      config :malachi, trusted_proxy_ranges: [
        "10.0.0.0/8",        # RFC1918 - Class A private network
        "172.16.0.0/12",     # RFC1918 - Class B private network
        "192.168.0.0/16"     # RFC1918 - Class C private network
      ]

  Sessions created from IPs in these ranges will have IP binding disabled.
  """
  require Logger
  alias Malachi.ConnectionRegistry
  alias Malachi.Console.Access
  alias Malachi.I18n
  alias Malachi.IPAddress

  @table_sessions :malachi_sessions

  @typedoc "How a session was opened."
  @type via :: :login | :terminal

  ## Client API

  @doc """
  Creates a new session with optional IP binding.

  ## Parameters

  - `username` - Username
  - `permissions` - List of permissions (`:admin`, `:produce`, `:consume`)
  - `client_ip` - Client IP address (tuple)
  - `user_agent` - User-Agent string stored on the session (compared on validation when session_ua_binding is on)

  - `user_created_at` - When the user who logged in was created, read before their credentials were checked. It tells
    them from another user given the same name later (`Malachi.Auth.RemovedUsers`), which ends a session without it
  - `via` - How it was opened: `:login`, or `:terminal` for one a terminal got through the browser
    (`Malachi.Console.CliLogin`), which approves no other terminal (`Malachi.Console.Access`)

  ## Returns

  - `{:ok, token}` - Token of the created session

  ## Examples

      iex> SessionManager.create_session("admin", [:admin], {192, 168, 1, 1}, "")
      {:ok, "abc123..."}
  """
  @spec create_session(String.t(), [atom()], term(), String.t(), integer() | nil, via()) :: {:ok, String.t()}
  def create_session(username, permissions, client_ip, user_agent \\ "", user_created_at \\ nil, via \\ :login) do
    token = generate_token()
    now = System.system_time(:second)
    timeout = Application.get_env(:malachi, :session_timeout_seconds, 3600)
    bind_ip = Application.get_env(:malachi, :session_ip_binding, true)

    # Checks if IP is in trusted proxy range
    ip_binding_disabled = bind_ip && trusted_proxy?(client_ip)

    session_data = %{
      username: username,
      user_created_at: user_created_at,
      via: via,
      permissions: permissions,
      ip: client_ip,
      user_agent: user_agent,
      created_at: now,
      expires_at: now + timeout,
      last_activity: now,
      ip_binding_disabled: ip_binding_disabled
    }

    :ets.insert(@table_sessions, {token, session_data})

    # Audit log
    Malachi.AuditLog.log_event(
      :session_created,
      %{username: username, ip: client_ip},
      "create_session",
      :success,
      %{
        session: Access.session_digest(token),
        via: via,
        ip_binding_disabled: ip_binding_disabled
      }
    )

    {:ok, token}
  end

  @doc """
  Validates an existing session.

  Checks:
  - Token exists
  - Session has not expired
  - IP binding (if enabled and not behind a trusted proxy)
  - User-Agent binding (if session_ua_binding is enabled; applies even behind a trusted proxy)

  ## Parameters

  - `token` - Session token
  - `client_ip` - Current client IP
  - `user_agent` - Current request User-Agent (compared when session_ua_binding is on)

  ## Returns

  - `{:ok, session_data}` - Valid session, returns data
  - `{:error, :session_expired}` - Session expired
  - `{:error, :session_hijack_attempt}` - IP or UA do not match
  - `{:error, :invalid_session}` - Token does not exist

  ## Audit effects

  Expiry is reported ahead of a binding mismatch, because expiry is the accurate reason and a legitimate
  client whose IP moved (NAT, mobile) should not be told it looks like an attacker. The mismatch is still
  recorded, so **one call can emit two audit events**: a token that is both expired and presented from a
  new IP logs `:session_expired` and `:session_hijack_attempt` together, and returns `:session_expired`.

  Two consequences for anyone reading `Malachi.Metrics`, which exposes these as separate counters:

  - The audit counters are **not disjoint**. Summing them does not give a count of failed validations.
  - `:session_hijack_attempt` counts *a token presented with a binding that does not match* (an unexpected
    IP, or a different User-Agent when session_ua_binding is on), not *a live session stolen*. The event
    metadata's `mismatch` field lists which dimension(s) differed. Ordinary timeouts behind a changing NAT
    reach it, so alert thresholds should be set against that broader meaning.
  """
  def validate_session(token, client_ip, user_agent \\ "") do
    case classify_session(token, client_ip, user_agent) do
      {:expired, session_data, mismatches} ->
        :ets.delete(@table_sessions, token)

        # Expiry is reported ahead of the binding, so a stolen token replayed from a foreign IP after it
        # expired would otherwise leave no theft signal at all. Record the mismatch, but still answer
        # :session_expired: that is the accurate reason, and it keeps a legitimate client whose IP moved
        # (NAT, mobile) from being told it looks like an attacker.
        maybe_log_hijack_attempt(mismatches, session_data, token, client_ip)

        Malachi.AuditLog.log_event(
          :session_expired,
          %{username: session_data.username},
          "validate_session",
          :expired,
          %{session: Access.session_digest(token)}
        )

        {:error, :session_expired}

      {:mismatch, session_data, mismatches} ->
        maybe_log_hijack_attempt(mismatches, session_data, token, client_ip)
        {:error, :session_hijack_attempt}

      {:valid, session_data} ->
        touch(token, session_data)

      :unknown ->
        {:error, :invalid_session}
    end
  end

  @doc false
  # Records activity on a session read as valid, and answers what its validation does. It updates the row and
  # never inserts one: an insert would bring back a session revoked since the caller read `session_data`. That
  # one is answered as the next request would be.
  @spec touch(String.t(), map()) :: {:ok, map()} | {:error, :invalid_session}
  def touch(token, session_data) do
    touched = %{session_data | last_activity: System.system_time(:second)}

    if :ets.update_element(@table_sessions, token, {2, touched}),
      do: {:ok, session_data},
      else: {:error, :invalid_session}
  end

  @doc """
  What `validate_session/3` would decide about `token`, without any of its effects: nothing is deleted,
  logged, audited or touched.

  This exists so a caller can decide whether a validation is worth paying for before it happens. The
  dashboard charges a token that does not validate to the client address first, so a replayed stolen
  token cannot write more hijack events than the address's login budget allows.

  ## Returns

  - `{:valid, session_data}` - `validate_session/3` would accept it
  - `{:expired, session_data, mismatches}` - expired; `mismatches` is the binding verdict, possibly `[]`
  - `{:mismatch, session_data, mismatches}` - live, but presented with a binding that does not match
  - `:unknown` - no such session
  """
  @spec classify_session(String.t(), term(), String.t()) ::
          {:valid, map()} | {:expired, map(), [:ip | :user_agent]} | {:mismatch, map(), [:ip | :user_agent]} | :unknown
  def classify_session(token, client_ip, user_agent \\ "") do
    case :ets.lookup(@table_sessions, token) do
      [{^token, session_data}] ->
        mismatches = binding_mismatches(session_data, client_ip, user_agent)

        cond do
          session_data.expires_at < System.system_time(:second) -> {:expired, session_data, mismatches}
          mismatches != [] -> {:mismatch, session_data, mismatches}
          true -> {:valid, session_data}
        end

      [] ->
        :unknown
    end
  end

  @doc """
  Revokes a specific session.

  ## Parameters

  - `token` - Token of the session to revoke

  ## Returns

  - `:ok` - Session successfully revoked
  - `{:error, :session_not_found}` - Token does not exist
  """
  def revoke_session(token) do
    case :ets.lookup(@table_sessions, token) do
      [{^token, session_data}] ->
        :ets.delete(@table_sessions, token)

        Malachi.AuditLog.log_event(
          :session_revoked,
          %{username: session_data.username},
          "revoke_session",
          :success,
          %{session: Access.session_digest(token)}
        )

        :ok

      [] ->
        {:error, :session_not_found}
    end
  end

  @typedoc "Who opened a session: the username, and when the user who had it then was created."
  @type opener :: {String.t(), integer() | nil}

  @doc "Everyone with something open on this node: a live session, or a wire connection one opened."
  @spec openers() :: [opener()]
  def openers do
    row = {:_, %{username: :"$1", user_created_at: :"$2", expires_at: :"$3"}}
    live = [{row, [{:>, :"$3", System.system_time(:second)}], [{{:"$1", :"$2"}}]}]
    Enum.uniq(:ets.select(@table_sessions, live) ++ ConnectionRegistry.openers())
  end

  @doc """
  The active sessions of this node, of `username` or of everyone (`:all`), each named by
  `Malachi.Console.Access.session_digest/1` and never by any part of its token:

      [
        %{
          session: "40FsQ0Kwn03nptcatOCLiQ",
          username: "admin",
          ip: "192.168.1.1",
          created_at: 1234567890,
          expires_at: 1234571490,
          last_activity: 1234570000,
          ip_binding_disabled: false,
          time_until_expiry: 1490
        }
      ]
  """
  @spec list_sessions(String.t() | :all) :: [map()]
  def list_sessions(username \\ :all) do
    now = System.system_time(:second)

    for {token, session_data} <- active_sessions(username, now),
        do: session_data |> describe(now) |> Map.put(:session, Access.session_digest(token))
  end

  @doc "How many active sessions this node has, counted where they are: no session is copied and none is named."
  @spec count_active() :: non_neg_integer()
  def count_active do
    active = [{{:_, %{expires_at: :"$1"}}, [{:>, :"$1", System.system_time(:second)}], [true]}]
    :ets.select_count(@table_sessions, active)
  end

  @typedoc "What identifies a session to an operator: whose it is and when it was created."
  @type identity :: %{username: String.t(), created_at: integer()}

  @doc """
  The session of this node that `identify` names `name`, or `nil`: a live one, or one that is gone (logged out or
  expired) while a wire connection it opened still works.
  """
  @spec find_identified((String.t() -> String.t()), String.t()) :: identity() | nil
  def find_identified(identify, name) when is_function(identify, 1), do: identify |> find_live(name) |> identity(name)

  defp identity({_token, session}, _name), do: Map.take(session, [:username, :created_at])

  defp identity(nil, name) do
    case ConnectionRegistry.sessions_of({:session, name}) do
      [link | _same_session] -> Map.take(link, [:username, :created_at])
      [] -> nil
    end
  end

  @doc """
  The live session of this node that `identify` names `name`, as `%{username, user_created_at}`, or `nil`. Unlike
  `find_identified/2`, one that has ended is not found, even while a wire connection it opened still works.
  """
  @spec live_session((String.t() -> String.t()), String.t()) ::
          %{username: String.t(), user_created_at: integer() | nil} | nil
  def live_session(identify, name) when is_function(identify, 1) do
    with {_token, session} <- find_live(identify, name), do: Map.take(session, [:username, :user_created_at])
  end

  @doc """
  The sessions `username` has on this node, oldest first, each `%{session: name, created_at: seconds}` with
  `name` from `identify`: the live ones, and those gone while a wire connection they opened still works.
  """
  @spec user_sessions((String.t() -> String.t()), String.t()) :: [%{session: String.t(), created_at: integer()}]
  def user_sessions(identify, username) when is_function(identify, 1) do
    live =
      for {token, session} <- active_sessions(username, System.system_time(:second)),
          do: %{session: identify.(token), created_at: session.created_at}

    connected =
      for link <- ConnectionRegistry.sessions_of({:user, username}), do: Map.take(link, [:session, :created_at])

    (live ++ connected) |> Enum.uniq_by(& &1.session) |> Enum.sort_by(&{&1.created_at, &1.session})
  end

  @doc """
  Revokes the session of this node that `identify` names `name`, if it is still the one `expected` describes, and
  ends the wire connections it opened. Returns how many connections that was, or `{:error, :session_changed}`
  when there is no such session any more. Audits nothing: the caller knows who asked.
  """
  @spec revoke_identified((String.t() -> String.t()), String.t(), identity()) ::
          {:ok, %{connections_closed: non_neg_integer()}} | {:error, :session_changed}
  def revoke_identified(identify, name, expected) when is_function(identify, 1) do
    live = find_live(identify, name)

    if identity(live, name) == expected do
      taken = if live, do: :ets.take(@table_sessions, elem(live, 0)), else: []
      # After the row is gone, so no login can validate against it once its connections were looked up.
      closed = ConnectionRegistry.close({:session, name})
      if taken == [] and closed == 0, do: {:error, :session_changed}, else: {:ok, %{connections_closed: closed}}
    else
      {:error, :session_changed}
    end
  end

  @doc """
  Revokes every session `username` has on this node and ends every wire connection they opened, those whose
  session was already gone included. `sessions_revoked` counts the sessions that were live. Audits nothing:
  the caller knows who asked. `answering` as in `Malachi.ConnectionRegistry.close/2`.
  """
  @spec revoke_user_sessions(String.t(), pid() | nil) :: %{
          sessions_revoked: non_neg_integer(),
          connections_closed: non_neg_integer()
        }
  def revoke_user_sessions(username, answering \\ nil),
    do: revoke_matching(%{username: username}, {:user, username}, answering)

  @doc "As `revoke_user_sessions/2`, only for what `opener` opened: another user of the same name keeps theirs."
  @spec revoke_opened_by(opener()) :: %{
          sessions_revoked: non_neg_integer(),
          connections_closed: non_neg_integer()
        }
  def revoke_opened_by({username, user_created_at}) do
    revoke_matching(
      %{username: username, user_created_at: user_created_at},
      {:opener, username, user_created_at},
      nil
    )
  end

  defp revoke_matching(session, owner, answering) do
    now = System.system_time(:second)
    tokens = :ets.select(@table_sessions, [{{:"$1", session}, [], [:"$1"]}])
    revoked = for token <- tokens, {_token, session} <- :ets.take(@table_sessions, token), do: session

    %{
      sessions_revoked: Enum.count(revoked, &(&1.expires_at > now)),
      connections_closed: ConnectionRegistry.close(owner, answering)
    }
  end

  @scan_batch 500

  # The table is keyed by the token, which nobody but its holder has, so finding a session by its name means
  # naming each. Expired ones are left out inside ETS, and the rest are copied a batch at a time. The table is
  # fixed for the scan: unfixed, a login that grows it between two batches could make the scan skip a session.
  defp find_live(identify, name) do
    live = [{{:"$1", %{expires_at: :"$2"}}, [{:>, :"$2", System.system_time(:second)}], [:"$_"]}]
    :ets.safe_fixtable(@table_sessions, true)

    try do
      scan(:ets.select(@table_sessions, live, @scan_batch), identify, name)
    after
      :ets.safe_fixtable(@table_sessions, false)
    end
  end

  defp scan(:"$end_of_table", _identify, _name), do: nil

  defp scan({rows, continuation}, identify, name) do
    Enum.find(rows, fn {token, _session} -> identify.(token) == name end) ||
      scan(:ets.select(continuation), identify, name)
  end

  defp active_sessions(username, now) do
    sessions =
      if username == :all do
        :ets.tab2list(@table_sessions)
      else
        :ets.select(@table_sessions, [
          {{:"$1", %{username: :"$2"}}, [{:==, :"$2", username}], [{{:"$1", :"$2"}}]}
        ])
        |> Enum.map(fn {token, _} ->
          case :ets.lookup(@table_sessions, token) do
            [{^token, session_data}] -> {token, session_data}
            [] -> nil
          end
        end)
        |> Enum.reject(&is_nil/1)
      end

    # Filtra sessões expiradas
    Enum.filter(sessions, fn {_token, session_data} -> session_data.expires_at > now end)
  end

  defp describe(session_data, now) do
    %{
      username: session_data.username,
      ip: IPAddress.format(session_data.ip),
      created_at: session_data.created_at,
      expires_at: session_data.expires_at,
      last_activity: session_data.last_activity,
      via: session_data.via,
      ip_binding_disabled: Map.get(session_data, :ip_binding_disabled, false),
      time_until_expiry: session_data.expires_at - now
    }
  end

  ## Private Functions

  defp generate_token do
    :crypto.strong_rand_bytes(32)
    |> Base.url_encode64(padding: false)
  end

  # Records a client-binding mismatch, as an operator-facing warning and as an audit event. Takes the
  # already-computed verdict so both the expiry and the binding branch of `validate_session/3` can call it
  # without evaluating the binding twice, and so an expired-and-moved token still raises the theft signal.
  defp maybe_log_hijack_attempt([], _session_data, _token, _client_ip), do: :ok

  defp maybe_log_hijack_attempt(mismatches, session_data, token, client_ip) when is_list(mismatches) do
    session = Access.session_digest(token)

    Logger.warning(
      I18n.t(:session_hijack_attempt, username: session_data.username, ip: IPAddress.format(client_ip)),
      username: session_data.username,
      session_ip: IPAddress.format(session_data.ip),
      request_ip: IPAddress.format(client_ip),
      mismatch: mismatches,
      session: session
    )

    Malachi.AuditLog.log_event(
      :session_hijack_attempt,
      %{username: session_data.username, ip: client_ip},
      "validate_session",
      :failure,
      %{
        session_ip: IPAddress.format(session_data.ip),
        request_ip: IPAddress.format(client_ip),
        # Which binding(s) differed: [:ip], [:user_agent], or both. A UA-only mismatch has request_ip ==
        # session_ip, so alerting must key off this rather than assuming the IP changed.
        mismatch: mismatches,
        session: session
      }
    )
  end

  # The binding dimensions that do not match: a subset of [:ip, :user_agent] (empty means the request is
  # consistent with the session). The IP is checked only when session_ip_binding is on and the session was
  # not created behind a trusted proxy (a shared proxy egress IP is not a useful binding). The User-Agent is
  # checked only when session_ua_binding is on (opt-in), independent of the trusted-proxy exemption: a proxy
  # rewrites the source IP, not the User-Agent, so UA binding is precisely the signal left for sessions
  # behind a shared proxy. UA binding is off by default: a UA is spoofable and changes on a browser update,
  # so it is a weaker signal than the IP.
  defp binding_mismatches(session_data, client_ip, user_agent) do
    ip_binding = Application.get_env(:malachi, :session_ip_binding, true)
    ua_binding = Application.get_env(:malachi, :session_ua_binding, false)
    ip_exempt = Map.get(session_data, :ip_binding_disabled, false)

    # Both sides are canonicalized before comparison rather than compared raw. The two listeners used to
    # hand this function different representations of the same address (the TCP acceptor a formatted
    # binary, the dashboard the tuple straight from :inet.peername/1), so a token minted on one listener
    # and presented on the other from the same address could never satisfy the binding and was reported
    # as a hijack attempt. That was a type accident, not a defence, and it polluted the very metric the
    # moduledoc asks operators to alert on. Canonicalizing here keeps the invariant local instead of
    # resting on every distant caller agreeing on a type.
    ip_mismatch? =
      ip_binding and not ip_exempt and
        IPAddress.format(session_data.ip) != IPAddress.format(client_ip)

    ua_mismatch? = ua_binding and session_data.user_agent != user_agent

    [{:ip, ip_mismatch?}, {:user_agent, ua_mismatch?}]
    |> Enum.filter(fn {_dim, mismatch?} -> mismatch? end)
    |> Enum.map(fn {dim, _mismatch?} -> dim end)
  end

  defp trusted_proxy?(ip) do
    trusted_ranges = Application.get_env(:malachi, :trusted_proxy_ranges, [])

    if Enum.empty?(trusted_ranges) do
      false
    else
      # The caller may hand either representation (a binary from the TCP acceptor, a tuple from the
      # dashboard), so parse once here rather than formatting to a string only to read it back.
      case IPAddress.parse(ip) do
        {:ok, parsed_ip} -> Enum.any?(trusted_ranges, &in_range?(&1, parsed_ip))
        :error -> false
      end
    end
  end

  defp in_range?(range, parsed_ip) do
    InetCidr.contains?(InetCidr.parse_cidr!(range, true), parsed_ip)
  rescue
    _error ->
      Logger.warning(I18n.t(:invalid_cidr_range, range: range), range: range)
      false
  end
end
