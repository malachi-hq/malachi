defmodule Mix.Tasks.Malachi.Lockout do
  @shortdoc "List and clear account lockouts on a running cluster"

  # The commands, listed once for the moduledoc and for the usage text.
  @commands """
  mix malachi.lockout list
  mix malachi.lockout clear <username> [--ip <ip>]
  """

  @moduledoc """
  Lists and clears the lockouts failed logins earned an account on a **running** Malachi cluster, from the box, over
  Erlang distribution (RPC).

  #{String.replace(@commands, ~r/^/m, "    ")}
  A lockout is of an account **from an address**. `clear` lifts it from every address, or with `--ip` from that one, on
  the whole cluster, and forgets the failed attempts behind it, so the next lockout starts again from the shortest.

  Only the wire login is locked out. The limit on login attempts per address is another control, which clearing a
  lockout does not reset.

  Options:

    * `--ip`: the one address to clear, as `list` shows it
    * `--node`: the target node (default `$MALACHI_NODE` or `malachi@127.0.0.1`); any node of the cluster will do
    * `--cookie`: the Erlang cookie (default `$RELEASE_COOKIE` or the file `$RELEASE_COOKIE_FILE` names, else
      `~/.erlang.cookie`)

  The target node must be **named** (a release, or `iex --name ... -S mix`).
  """
  use Mix.Task

  alias Malachi.AdminCall
  alias Malachi.Auth.LockoutManager
  alias Malachi.CLI.Options
  alias Malachi.CLI.Rpc

  @switches [node: :string, cookie: :string, ip: :string]

  # Above what the lockout store takes to give up, so the answer is its own.
  @rpc_timeout_ms 60_000

  @impl Mix.Task
  def run(argv) do
    case Options.parse(argv, @switches) do
      {:ok, {opts, args}} -> connect_and_run(args, opts)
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
    case call.(LockoutManager, :locked_accounts, []) do
      {:ok, {:ok, locked}} -> {:ok, format_lockouts(locked)}
      {:ok, {:error, reason}} -> {:error, unavailable(reason)}
      {:error, reason} -> {:error, Rpc.rpc_error(reason)}
    end
  end

  def execute(["clear", username], opts, call) do
    with :ok <- check_name(username),
         {:ok, ip} <- parse_ip(opts[:ip]) do
      case call.(LockoutManager, :account_lockouts, [username, ip]) do
        {:ok, {:ok, %{locked: []}}} -> {:error, "#{username} is not locked out#{from(ip)}"}
        {:ok, {:ok, %{locked: locked}}} -> clear(username, ip, locked, call)
        {:ok, {:error, reason}} -> {:error, unavailable(reason)}
        {:error, reason} -> {:error, Rpc.rpc_error(reason)}
      end
    end
  end

  def execute(_args, _opts, _call), do: {:error, usage()}

  defp check_name(username), do: if(AdminCall.name?(username), do: :ok, else: {:error, "not a username"})

  defp parse_ip(nil), do: {:ok, :all}

  defp parse_ip(ip) do
    with :error <- LockoutManager.parse_address(ip), do: {:error, "--ip is not an address: #{ip}"}
  end

  defp clear(username, ip, locked, call) do
    case call.(LockoutManager, :unlock_account, [username, ip, [actor: "cli@#{node()}"]]) do
      {:ok, {:error, reason}} -> {:error, uncertain(unavailable(reason))}
      {:ok, _cleared} -> {:ok, "cleared the lockout of #{username}#{from(ip)}:\n" <> format_lockouts(locked)}
      {:error, reason} -> {:error, uncertain(Rpc.rpc_error(reason))}
    end
  end

  defp from(:all), do: ""
  defp from(ip), do: " from #{ip}"

  defp unavailable(reason), do: "the lockout store did not answer (#{AdminCall.reason_string(reason)})"

  # A command that got no answer may still have been committed.
  defp uncertain(message), do: message <> "; the lockout may have been cleared all the same: look at `list`"

  defp format_lockouts([]), do: "(no account is locked out)"

  defp format_lockouts(locked) do
    locked
    |> Enum.sort_by(&{&1.username, &1.ip})
    |> Enum.map_join("\n", fn lockout ->
      # the name is whatever a failed login sent, and a node of an older release does not say when a lockout began
      name = AdminCall.describe_text(lockout.username, AdminCall.max_name_bytes())

      "#{name}\t#{lockout.ip}\tattempts: #{lockout.attempt_count}\tsince: #{time(lockout[:locked_at])}\t" <>
        "until: #{time(lockout.locked_until)}"
    end)
  end

  defp time(nil), do: "unknown"
  defp time(ms), do: ms |> DateTime.from_unix!(:millisecond) |> DateTime.truncate(:second) |> DateTime.to_iso8601()

  defp usage do
    """
    usage:
    #{String.replace(@commands, ~r/^/m, "  ")}
    #{Rpc.connection_usage()}
    """
  end
end
