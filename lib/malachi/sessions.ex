defmodule Malachi.Sessions do
  @moduledoc """
  An operator's view of the login sessions of the whole cluster, and their revocation. The one path behind
  `POST /api/v1/sessions/:digest/revoke`, `POST /api/v1/users/:username/sessions/revoke`
  (`Malachi.Console.Mutations.RevokeSession`, `Malachi.Console.Mutations.RevokeUserSessions`) and
  `mix malachi.session`.

  A session lives on the node that created it and nowhere else, so finding one asks every node
  (`Malachi.Console.Fanout`) and revoking it runs on the node that holds it. A session is named by its digest
  (`Malachi.Console.Access.session_digest/1`). Only the digest crosses the network, in both directions: it is
  compared with the digests of the sessions a node holds, and is never accepted where a token is.

  Revoking a session ends what it opened as well: its wire connection at once, and its event streams at their next
  check (`Malachi.Console.StreamAccess`). A connection whose session is already gone, logged out or expired,
  still counts as that session here, since it goes on working until it is closed
  (`Malachi.ConnectionRegistry`).

  ## Nodes that do not answer

  "No such session" is only said when every node was asked and answered. A member that is suspect or dead in the
  membership view is not asked, and counts as one that did not answer: across a partition it may be serving
  the very session asked for. A node decommissioned without leaving the view keeps counting too.

    * `locate/2` of a session nobody who answered has is refused while a node is missing, naming it. Found, it
      does not matter who is missing: a session is on one node only.
    * `locate_user/2` answers with the nodes that did not, and `revoke_user/4` acts on the ones that did.

  A node that goes away while it revokes may have done it or not. That is said, never guessed.
  """

  alias Malachi.AdminCall
  alias Malachi.Auth.SessionManager
  alias Malachi.Cluster.BoundedFanout
  alias Malachi.Cluster.Membership
  alias Malachi.Console.Access
  alias Malachi.Console.Fanout
  alias Malachi.Console.Samples

  # The bound on a revocation at the node that holds the session: a scan of its sessions, all in memory.
  @revoke_timeout_ms 5_000

  @typedoc "A session as located: whose it is, since when (Unix seconds), where, and its open wire connections."
  @type located :: %{username: String.t(), created_at: integer(), connections: non_neg_integer(), node: node()}

  @typedoc """
  The sessions of a user: each with its digest and node, how many wire connections they hold, the nodes that
  answered and the ones that did not.
  """
  @type user_view :: %{
          sessions: [%{session: String.t(), created_at: integer(), node: node()}],
          connections: non_neg_integer(),
          nodes: [node()],
          unreached: [node()]
        }

  @type revoked :: %{
          sessions_revoked: non_neg_integer(),
          connections_closed: non_neg_integer(),
          unreached: [node()]
        }

  @doc """
  Whether `digest` has the form of a session's digest: 128 bits in unpadded URL-safe base 64.

      iex> Malachi.Sessions.digest?("k3X9vQm2T0aBcDeFgHiJkA")
      true

      iex> Malachi.Sessions.digest?("not a digest")
      false
  """
  @spec digest?(String.t()) :: boolean()
  def digest?(digest) when is_binary(digest), do: digest =~ ~r/\A[A-Za-z0-9_-]{22}\z/

  @doc "The active sessions of every node that answers, and the fan-out that says which did not."
  @spec list(keyword()) :: {[map()], Fanout.result()}
  def list(opts \\ []) do
    fanout = ask(:sessions, [], opts)
    {Enum.flat_map(fanout.answers, fn {_node, sessions} -> sessions end), fanout}
  end

  @doc """
  Finds the session named `digest`: `{:ok, nil}` when no node has it, `{:error, {:unavailable, members}}` when
  none that answered does and some node did not, with the members that name it (`Malachi.Console.Fanout.members/1`).

  Options, for this and the functions below: those of `Malachi.Console.Fanout.call/3`, and `:membership`, a
  function in place of `Malachi.Console.Samples.membership/0`. The `:console_fanout` env gives their defaults.
  """
  @spec locate(String.t(), keyword()) :: {:ok, located() | nil} | {:error, {:unavailable, map()}}
  def locate(digest, opts \\ []) do
    fanout = ask(:session, [digest], opts)

    case Enum.find(fanout.answers, fn {_node, session} -> session != nil end) do
      {node, session} -> {:ok, Map.put(session, :node, node)}
      nil -> if Fanout.partial?(fanout), do: {:error, {:unavailable, Fanout.members(fanout)}}, else: {:ok, nil}
    end
  end

  @doc """
  The sessions of `username` on every node that answers, oldest first. Refused only when the membership cannot be
  read, since the nodes left out could then not be named.
  """
  @spec locate_user(String.t(), keyword()) :: {:ok, user_view()} | {:error, {:unavailable, map()}}
  def locate_user(username, opts \\ []) do
    case ask(:user_sessions, [username], opts) do
      %{membership_unavailable: true} = fanout ->
        {:error, {:unavailable, Fanout.members(fanout)}}

      fanout ->
        sessions = for {node, held} <- fanout.answers, session <- held.sessions, do: Map.put(session, :node, node)

        {:ok,
         %{
           sessions: Enum.sort_by(sessions, &{&1.created_at, &1.session}),
           connections: fanout.answers |> Enum.map(fn {_node, held} -> held.connections end) |> Enum.sum(),
           nodes: Enum.map(fanout.answers, &elem(&1, 0)),
           unreached: Enum.sort(fanout.unanswered ++ fanout.unsupported)
         }}
    end
  end

  @doc """
  Revokes the session `digest` as `located` (from `locate/2`) showed it, for `actor`, on the node that holds it.
  Answers how many wire connections were closed, `{:error, :session_changed}` when it is gone since, or
  `{:error, {:session_node_unavailable, node}}` when that node did not say what became of it.

  `:audit_id` is the id of the request's own audit entry, which the entry written on that node repeats.
  """
  @spec revoke(String.t(), located(), AdminCall.actor(), keyword()) ::
          {:ok, %{connections_closed: non_neg_integer()}}
          | {:error, :session_changed | {:session_node_unavailable, node()}}
  def revoke(digest, %{node: node} = located, actor, opts \\ []) do
    order = order(actor, opts)

    with :no_answer <- on_node(node, :revoke_here, [digest, Map.take(located, [:username, :created_at]), order], opts) do
      refusal = {:error, {:session_node_unavailable, node}}
      metadata = entry(order, node, %{target: audited(located.username), session: digest})
      AdminCall.audit(:session_revoked, actor, "revoke_session", refusal, metadata, &reason_string/1)
      refusal
    end
  end

  @doc """
  Revokes every session of `username` on the nodes `view` (from `locate_user/2`) heard from, for `actor`: the
  ones it showed, and any created since. `:unreached` in the answer is every node whose sessions may be left, the
  ones `view` already named and any that went away meanwhile. Takes `:audit_id`, as `revoke/4`.
  """
  @spec revoke_user(String.t(), user_view(), AdminCall.actor(), keyword()) :: {:ok, revoked()}
  def revoke_user(username, view, actor, opts \\ []) do
    order = order(actor, opts)

    results =
      BoundedFanout.map(
        view.nodes,
        @revoke_timeout_ms,
        fn node -> {node, on_node(node, :revoke_user_here, [username, order], opts)} end,
        fn node -> {node, :no_answer} end
      )

    done = for {_node, %{} = revoked} <- results, do: revoked
    lost = for {node, :no_answer} <- results, do: node

    for node <- lost do
      metadata = entry(order, node, %{target: audited(username)})
      refusal = {:error, {:session_node_unavailable, node}}
      AdminCall.audit(:session_revoked, actor, "revoke_user_sessions", refusal, metadata, &reason_string/1)
    end

    {:ok,
     %{
       sessions_revoked: done |> Enum.map(& &1.sessions_revoked) |> Enum.sum(),
       connections_closed: done |> Enum.map(& &1.connections_closed) |> Enum.sum(),
       unreached: Enum.sort(view.unreached ++ lost)
     }}
  end

  @doc "A refusal as text that starts with its name, for the CLI and the audit log."
  @spec reason_string(term()) :: String.t()
  def reason_string({:session_node_unavailable, node}),
    do: "session_node_unavailable: #{node} did not say whether it revoked; look at the sessions again"

  def reason_string({:unavailable, members}) do
    named = Enum.join(members["unanswered_nodes"] ++ members["unsupported_nodes"], ", ")
    silent = if named == "", do: "the cluster's nodes could not be listed", else: "no answer from #{named}"
    "unavailable: #{silent}, so the session may be there"
  end

  def reason_string(:session_changed), do: "session_changed: the session ended, or is no longer the one shown"
  def reason_string(reason), do: AdminCall.reason_string(reason)

  # ---- on the node that holds the session -----------------------------------------------------------------

  @doc false
  @spec revoke_here(String.t(), SessionManager.identity(), map()) ::
          {:ok, %{connections_closed: non_neg_integer()}} | {:error, :session_changed}
  def revoke_here(digest, identity, order) do
    result = SessionManager.revoke_identified(&Access.session_digest/1, digest, identity)
    username = audited(identity.username)
    counts = if match?({:ok, _counts}, result), do: elem(result, 1), else: %{}
    metadata = entry(order, node(), Map.merge(%{target: username, session: digest}, counts))
    AdminCall.audit(:session_revoked, order.actor, "revoke_session", result, metadata, &reason_string/1)

    AdminCall.log(result, :session_revoked_by_operator,
      session: digest,
      username: username,
      actor: order.actor,
      connections: Map.get(counts, :connections_closed)
    )

    result
  end

  @doc false
  @spec revoke_user_here(String.t(), map()) :: %{
          sessions_revoked: non_neg_integer(),
          connections_closed: non_neg_integer()
        }
  def revoke_user_here(username, order) do
    revoked = SessionManager.revoke_user_sessions(username)

    # A node that held none did nothing: the request's own entry says it was asked for.
    if revoked != %{sessions_revoked: 0, connections_closed: 0} do
      metadata = entry(order, node(), Map.merge(%{target: audited(username)}, revoked))
      AdminCall.audit(:session_revoked, order.actor, "revoke_user_sessions", :ok, metadata)

      AdminCall.log(:ok, :user_sessions_revoked_by_operator,
        username: audited(username),
        actor: order.actor,
        sessions: revoked.sessions_revoked,
        connections: revoked.connections_closed
      )
    end

    revoked
  end

  defp entry(order, node, metadata), do: Map.merge(metadata, %{node: Atom.to_string(node), audit_id: order.audit_id})

  defp audited(username), do: AdminCall.describe_text(username, AdminCall.max_name_bytes())

  # ---- the nodes --------------------------------------------------------------------------------------------

  defp order(actor, opts), do: %{actor: actor, audit_id: Keyword.get(opts, :audit_id)}

  defp options(opts), do: Keyword.merge(Application.get_env(:malachi, :console_fanout, []), opts)

  defp on_node(node, function, args, opts) do
    rpc = Keyword.get(options(opts), :rpc, &:erpc.call/5)
    rpc.(node, __MODULE__, function, args, @revoke_timeout_ms)
  catch
    # Timed out, disconnected or raised there: whether it revoked before that is not known.
    _kind, _reason -> :no_answer
  end

  # `Fanout.call/3` over the alive members, with every other member of the view named as unanswered.
  defp ask(read, args, opts) do
    opts = options(opts)

    case Keyword.fetch(opts, :nodes) do
      {:ok, _nodes} ->
        Fanout.call(read, args, opts)

      :error ->
        {alive, others, unavailable} = opts |> Keyword.get(:membership, &Samples.membership/0) |> members()

        read
        |> Fanout.call(args, Keyword.put(opts, :nodes, alive))
        |> Fanout.add_missing(%{unanswered: others, unsupported: []})
        |> Map.put(:membership_unavailable, unavailable)
    end
  end

  # A stale view is one the membership no longer confirms, so the nodes it leaves out could not be named.
  defp members(membership) do
    case membership.() do
      :none ->
        {[node()], [], false}

      {:ok, %{value: view, stale: false}} ->
        alive = Enum.uniq([node() | for({_name, node} <- Membership.alive_members(view), do: node)])
        others = for {{_name, node}, _status, _incarnation, _attributes} <- Membership.updates(view), do: node
        {alive, Enum.uniq(others) -- alive, false}

      _stale_or_unavailable ->
        {[node()], [], true}
    end
  end
end
