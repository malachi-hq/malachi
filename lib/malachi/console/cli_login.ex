defmodule Malachi.Console.CliLogin do
  @moduledoc """
  Signing a terminal in through the browser, the way OAuth's authorization code with PKCE does (RFC 7636): the
  terminal never sees a password.

    1. The terminal invents a **verifier** and shows the browser only its SHA-256, the **challenge**.
    2. A person signed in to the console approves it (`approve/3`) and gets a **code**, which reaches the terminal
       through a loopback address or by being pasted.
    3. The terminal gives back the code with the verifier (`redeem/4`) and gets a session of its own.

  A code alone is worth nothing to whoever sees it go by, since only the terminal that asked holds the verifier. It
  is 32 random bytes, kept here only as its SHA-256, lives two minutes and is spent by the first attempt to use
  it, right or wrong.

  The session it buys does what whoever approved it may do, but approve another terminal (`Malachi.Console.Access`).
  So a person talked into approving someone else's terminal gives away all of it, and what stands against that is the
  page that asks them, the audit log, and an administrator who can end the session. It is refused if the session that
  approved it has ended since, or if the user has been removed.

  What is pending lives in this node's memory, like the sessions, so a code is redeemed on the node that issued it. A
  restart forgets the pending ones.

  Every refusal of a code is the same `:cli_code_invalid`; the audit log says which one it was.
  """

  use GenServer

  alias Malachi.AuditLog
  alias Malachi.Auth.Isolation
  alias Malachi.Auth.SessionManager
  alias Malachi.Auth.UserStore
  alias Malachi.Console.Access
  alias Malachi.Metrics

  @ttl_ms 120_000
  @max_per_user 5
  @max_per_node 1_000

  # A SHA-256 in unpadded base64url, and the characters RFC 7636 gives a verifier.
  @challenge ~r/\A[A-Za-z0-9_-]{43}\z/
  @verifier ~r/\A[A-Za-z0-9._~-]{43,128}\z/

  @typedoc "Who approves: the subject of the request, and the address it came from."
  @type approver :: %{username: String.t(), session: String.t(), ip: String.t()}

  @typedoc "What a pending code stands for."
  @type pending :: %{
          challenge: String.t(),
          username: String.t(),
          session: String.t(),
          ip: String.t(),
          expires_at: integer()
        }

  @doc "Starts the holder of the pending codes. `:ttl_ms` is how long one lives."
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    GenServer.start_link(__MODULE__, Keyword.get(opts, :ttl_ms, @ttl_ms), name: Keyword.get(opts, :name, __MODULE__))
  end

  @doc """
  Issues a code for the terminal that holds the verifier of `challenge`, on behalf of `approver`. Refused as
  `:invalid_request` when `challenge` is not one, and as `{:rate_limited, retry_after_ms}` while the user has
  #{@max_per_user} codes pending or the node #{@max_per_node}.
  """
  @spec approve(term(), approver(), GenServer.server()) ::
          {:ok, %{code: String.t(), expires_in_ms: pos_integer()}}
          | {:error, :invalid_request | {:rate_limited, non_neg_integer()}}
  def approve(challenge, approver, server \\ __MODULE__) do
    if is_binary(challenge) and challenge =~ @challenge do
      code = random()
      pending = Map.merge(%{challenge: challenge}, Map.take(approver, [:username, :session, :ip]))
      server |> GenServer.call({:put, hash(code), pending}) |> approved(code, approver)
    else
      {:error, :invalid_request}
    end
  end

  defp approved({:ok, ttl_ms}, code, approver) do
    audit(:cli_login_approved, approver, "cli_authorize", :success, %{session: approver.session})
    {:ok, %{code: code, expires_in_ms: ttl_ms}}
  end

  defp approved({:error, {:rate_limited, _retry_after_ms}} = refusal, _code, approver) do
    audit(:cli_login_failure, approver, "cli_authorize", :failure, %{
      session: approver.session,
      reason: :too_many_pending
    })

    refusal
  end

  @doc """
  Exchanges `code` for a session of the user who approved it, bound to `client_ip` and `user_agent`: the terminal's
  own. `:principal_unavailable` when this node cannot answer for its accounts; found before the code is looked at, it
  leaves the code to be used again.
  """
  @spec redeem(term(), term(), %{ip: String.t(), user_agent: String.t()}, GenServer.server()) ::
          {:ok, String.t()} | {:error, :cli_code_invalid | :principal_unavailable}
  def redeem(code, verifier, client, server \\ __MODULE__) do
    if Isolation.isolated?() do
      {:error, :principal_unavailable}
    else
      pending = if is_binary(code), do: GenServer.call(server, {:take, hash(code)}), else: {:error, :unknown_code}

      with {:ok, approval} <- pending,
           {:ok, user_created_at} <- check(approval, verifier) do
        open(approval, user_created_at, client)
      else
        {:error, reason} -> refuse(reason, pending, client)
      end
    end
  end

  defp check(approval, verifier) do
    with :ok <- if(approval.expires_at > now(), do: :ok, else: {:error, :expired_code}),
         :ok <- check_verifier(approval.challenge, verifier),
         {:ok, created_at} <- created_at(approval.username),
         # the last thing read: a logout or a revocation while the accounts were being read is not missed
         {:ok, session} <- approving_session(approval),
         :ok <- same_user(created_at, session.user_created_at),
         do: {:ok, session.user_created_at}
  end

  defp check_verifier(challenge, verifier) do
    if is_binary(verifier) and verifier =~ @verifier and :crypto.hash_equals(encoded_hash(verifier), challenge),
      do: :ok,
      else: {:error, :wrong_verifier}
  end

  defp approving_session(%{session: digest}) do
    case SessionManager.live_session(&Access.session_digest/1, digest) do
      nil -> {:error, :approval_ended}
      session -> {:ok, session}
    end
  end

  # `nil` for a user that is gone.
  defp created_at(username) do
    case UserStore.created_at([username]) do
      {:ok, created_at} -> {:ok, created_at[username]}
      {:error, _unreadable} -> {:error, :principal_unavailable}
    end
  end

  # The user may be gone, or be another of the same name, before the node has ended the sessions of the first.
  defp same_user(created_at, created_at) when created_at != nil, do: :ok
  defp same_user(_gone_or_another, _of_the_session), do: {:error, :user_changed}

  defp open(approval, user_created_at, client) do
    {:ok, token} =
      SessionManager.create_session(approval.username, [], client.ip, client.user_agent, user_created_at, :terminal)

    Metrics.increment_dashboard_auth_success()

    audit(:cli_login_success, %{username: approval.username, ip: client.ip}, "cli_token", :success, %{
      session: Access.session_digest(token),
      approved_by: approval.session,
      approved_from: approval.ip
    })

    {:ok, token}
  end

  defp refuse(reason, pending, client) do
    Metrics.increment_dashboard_auth_failed()
    {who, metadata} = approved_by(pending)
    audit(:cli_login_failure, Map.put(who, :ip, client.ip), "cli_token", :failure, Map.put(metadata, :reason, reason))
    {:error, if(reason == :principal_unavailable, do: reason, else: :cli_code_invalid)}
  end

  defp approved_by({:ok, approval}),
    do: {%{username: approval.username}, %{approved_by: approval.session, approved_from: approval.ip}}

  defp approved_by({:error, _reason}), do: {%{}, %{}}

  defp audit(event, who, action, status, metadata),
    do: AuditLog.log_event(event, Map.take(who, [:username, :ip]), action, status, metadata)

  defp random, do: 32 |> :crypto.strong_rand_bytes() |> Base.url_encode64(padding: false)
  defp hash(value), do: :crypto.hash(:sha256, value)
  defp encoded_hash(value), do: value |> hash() |> Base.url_encode64(padding: false)

  @impl true
  def init(ttl_ms), do: {:ok, %{ttl_ms: ttl_ms, pending: %{}}}

  # What has expired is dropped when a code is asked for, which is the only time there gets to be more of them.
  @impl true
  def handle_call({:put, hash, approval}, _from, state) do
    now = now()
    pending = Map.reject(state.pending, fn {_hash, %{expires_at: expires_at}} -> expires_at <= now end)
    theirs = for {_hash, %{username: username} = held} <- pending, username == approval.username, do: held

    cond do
      length(theirs) >= @max_per_user -> {:reply, full(theirs, now), %{state | pending: pending}}
      map_size(pending) >= @max_per_node -> {:reply, full(Map.values(pending), now), %{state | pending: pending}}
      true -> {:reply, {:ok, state.ttl_ms}, hold(%{state | pending: pending}, hash, approval, now)}
    end
  end

  def handle_call({:take, hash}, _from, state) do
    {approval, pending} = Map.pop(state.pending, hash)
    {:reply, if(approval, do: {:ok, approval}, else: {:error, :unknown_code}), %{state | pending: pending}}
  end

  defp hold(state, hash, approval, now),
    do: put_in(state.pending[hash], Map.put(approval, :expires_at, now + state.ttl_ms))

  defp full(held, now), do: {:error, {:rate_limited, (held |> Enum.map(& &1.expires_at) |> Enum.min()) - now}}

  defp now, do: System.monotonic_time(:millisecond)
end
