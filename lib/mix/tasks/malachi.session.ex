defmodule Mix.Tasks.Malachi.Session do
  @shortdoc "List and revoke login sessions on a running cluster"

  # The commands, listed once for the moduledoc and for the usage text.
  @commands """
  mix malachi.session list
  mix malachi.session revoke <digest>
  mix malachi.session revoke-user <username>
  """

  @moduledoc """
  Lists and revokes the login sessions of a **running** Malachi cluster from the box, over Erlang distribution (RPC).

  #{String.replace(@commands, ~r/^/m, "    ")}
  `list` shows the active sessions of every node that answers, each named by its digest, which is not a credential.

  `revoke` ends one, wherever it is: its token stops working, its wire connection is closed, and its event
  streams end within ten seconds. `revoke-user` does it to every session of a user, those `list` no longer shows
  included: a wire connection outlives the logout or the expiry of its session.

  **Revoking does not stop anyone from logging in again.** After a leaked password, change it first
  (`mix malachi.user passwd`), then `revoke-user`, and run it again until it finds nothing. API tokens are not
  sessions: `mix malachi.user token revoke`.

  A node that does not answer is named, and may still hold sessions: run the command again once it is back.

  Options:

    * `--node`: the target node (default `$MALACHI_NODE` or `malachi@127.0.0.1`); any node of the cluster will do
    * `--cookie`: the Erlang cookie (default `$RELEASE_COOKIE` or the file `$RELEASE_COOKIE_FILE` names, else
      `~/.erlang.cookie`)

  The target node must be **named** (a release, or `iex --name ... -S mix`).
  """
  use Mix.Task

  alias Malachi.AdminCall
  alias Malachi.CLI.Options
  alias Malachi.CLI.Rpc
  alias Malachi.Console.Fanout
  alias Malachi.Sessions

  @switches [node: :string, cookie: :string]

  # Above what the node itself takes to ask the others and give up on them, so the answer is its own.
  @rpc_timeout_ms 60_000

  @impl Mix.Task
  def run(argv) do
    # A digest may start with a hyphen, which the option parser would take for an option.
    {digests, argv} = Enum.split_with(argv, &(String.starts_with?(&1, "-") and Sessions.digest?(&1)))

    case Options.parse(argv, @switches) do
      {:ok, {opts, args}} -> connect_and_run(args ++ digests, opts)
      {:error, message} -> Mix.raise(message <> "\n\n" <> usage())
    end
  end

  defp connect_and_run(args, opts) do
    node = Rpc.target_node(opts)

    case Rpc.connect(node, opts[:cookie]) do
      :ok -> report(execute(args, opts, Rpc.rpc(node, @rpc_timeout_ms)))
      {:error, message} -> Mix.raise(message)
    end
  end

  defp report({:ok, message}), do: Mix.shell().info(message)

  defp report({:error, message}) do
    Mix.shell().error(message)
    exit({:shutdown, 1})
  end

  @doc """
  The testable core: maps a parsed command to its calls through `call` (a `(module, fun, args -> {:ok, value} |
  {:error, reason})` seam that in production is an RPC to the target node). Returns `{:ok, message}` /
  `{:error, message}` for the caller to print.
  """
  @spec execute([String.t()], keyword(), (module(), atom(), list() -> {:ok, term()} | {:error, term()})) ::
          {:ok, String.t()} | {:error, String.t()}
  def execute(["list"], _opts, call) do
    case call.(Sessions, :list, []) do
      {:ok, {sessions, fanout}} -> {:ok, format_sessions(sessions) <> missing(fanout)}
      {:error, reason} -> {:error, Rpc.rpc_error(reason)}
    end
  end

  def execute(["revoke", digest], _opts, call) do
    if Sessions.digest?(digest),
      do: revoke(digest, call),
      else: {:error, "not a session digest (22 letters, digits, hyphens or underscores, as `list` shows it): #{digest}"}
  end

  def execute(["revoke-user", username], _opts, call) do
    with :ok <- check_name(username),
         {:ok, view} <- ask(call, :locate_user, [username]) do
      case call.(Sessions, :revoke_user, [username, view, actor()]) do
        {:ok, {:ok, %{unreached: []} = revoked}} -> {:ok, revoked_user(username, revoked)}
        {:ok, {:ok, revoked}} -> {:error, revoked_user(username, revoked) <> "\n" <> unreached(revoked.unreached)}
        {:error, reason} -> {:error, uncertain(reason)}
      end
    end
  end

  def execute(_args, _opts, _call), do: {:error, usage()}

  defp revoke(digest, call) do
    with {:ok, located} <- ask(call, :locate, [digest]) do
      if located do
        case call.(Sessions, :revoke, [digest, located, actor()]) do
          {:ok, {:ok, %{connections_closed: closed}}} ->
            {:ok,
             "revoked session #{digest} of #{name(located.username)} on #{located.node} (#{closed} connections closed)"}

          {:ok, {:error, reason}} ->
            {:error, Sessions.reason_string(reason)}

          {:error, reason} ->
            {:error, uncertain(reason)}
        end
      else
        {:error, "no node has a session #{digest}: it ended already, or the digest is another's"}
      end
    end
  end

  defp check_name(username), do: if(AdminCall.name?(username), do: :ok, else: {:error, "not a username"})

  defp ask(call, function, args) do
    case call.(Sessions, function, args) do
      {:ok, {:ok, found}} -> {:ok, found}
      {:ok, {:error, reason}} -> {:error, Sessions.reason_string(reason)}
      {:error, reason} -> {:error, Rpc.rpc_error(reason)}
    end
  end

  defp actor, do: "cli@#{node()}"

  defp name(username), do: AdminCall.describe_text(username, AdminCall.max_name_bytes())

  # The call itself was lost, after the node may have acted on it.
  defp uncertain(reason),
    do: "#{Rpc.rpc_error(reason)}; the sessions may have been revoked all the same: look at `list` and run it again"

  defp revoked_user(username, revoked),
    do: "revoked #{revoked.sessions_revoked} sessions of #{username} (#{revoked.connections_closed} connections closed)"

  defp unreached(nodes),
    do: "incomplete: no answer from #{Enum.join(nodes, ", ")}, which may still hold sessions; run it again once back"

  defp format_sessions([]), do: "(no active sessions)"

  defp format_sessions(sessions) do
    sessions
    |> Enum.sort_by(&{&1.username, &1.created_at, &1.session})
    |> Enum.map_join("\n", fn session ->
      "#{session.session}\t#{name(session.username)}\t#{session.ip}\t#{session.node}\t" <>
        "created: #{time(session.created_at)}\texpires: #{time(session.expires_at)}"
    end)
  end

  defp time(seconds), do: seconds |> DateTime.from_unix!() |> DateTime.to_iso8601()

  defp missing(fanout) do
    cond do
      fanout.membership_unavailable -> "\n(incomplete: the cluster's nodes could not be listed)"
      Fanout.partial?(fanout) -> "\n(#{unreached(Enum.sort(fanout.unanswered ++ fanout.unsupported))})"
      true -> ""
    end
  end

  defp usage do
    """
    usage:
    #{String.replace(@commands, ~r/^/m, "  ")}
    #{Rpc.connection_usage()}
    """
  end
end
