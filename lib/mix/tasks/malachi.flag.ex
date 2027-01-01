defmodule Mix.Tasks.Malachi.Flag do
  @shortdoc "List the cluster's feature flags, or switch one on or pause it, on a running node"

  @moduledoc """
  Reads and changes the cluster's **feature flags** on a **running** Malachi node, over Erlang distribution (RPC). See
  "Cluster flags" in the operations guide.

      mix malachi.flag --list
      mix malachi.flag enable <flag>
      mix malachi.flag enable <flag> --accept-floor <release>
      mix malachi.flag pause <flag>

  A flag is the moment an operator commits to a feature that changes a format or a protocol. It is separate from
  finishing a rolling upgrade on purpose: finishing one changes nothing about how the cluster works by itself.

  `--list` prints each flag this build knows as `off`, `on` or `paused`, the rollback floor, and how many segments each
  storage format has. The floor is the oldest release the data directories and the finalized machine version allow. It
  does not count the flags: a release that does not support one that is on refuses to run, even at or above the floor.

  `enable` is **refused** unless every node in `MALACHI_LOG_NODES` is alive and advertises the capability the flag
  names, and the refusal says which nodes do not. Upgrade them, or take them out of the configured set, and run the
  command again. A flag that is on is never switched back off: peers and stored data may already be in the new shape.

  A flag that changes what is written to disk also ends rollback below a release. For one of those, `enable` without
  `--accept-floor` prints what that means and **changes nothing**; run it again with the release it names.

  `pause` stops new work from using a flag that is on. It does not move the rollback floor, and `enable` resumes it.

  Options:

    * `--list`: print the flags (no positional argument)
    * `--accept-floor`: the release to accept as the cluster's rollback floor, for `enable`
    * `--node`: the target node (default `$MALACHI_NODE` or `malachi@127.0.0.1`)
    * `--cookie`: the Erlang cookie (default `$RELEASE_COOKIE` or the file `$RELEASE_COOKIE_FILE` names, else
      `~/.erlang.cookie`)
  """
  use Mix.Task

  alias Malachi.CLI.Options
  alias Malachi.CLI.Rpc
  alias Malachi.Flags

  @switches [node: :string, cookie: :string, list: :boolean, accept_floor: :string]

  @floor_note "(set by the on-disk format and the machine version; a flag that is on also rules out older releases " <>
                "that do not support it)"

  # Above what a change takes at most: the read, the survey of every node, the command and the adoption.
  @rpc_timeout_ms 60_000

  @impl Mix.Task
  def run(argv) do
    case Options.parse(argv, @switches) do
      # refuse before resolving or connecting: an unknown option is absent from `opts`, so falling
      # through would target $MALACHI_NODE (or the default) as though it had been asked for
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
  The testable core: lists or changes through `call` (a `(module, fun, args -> {:ok, value} |
  {:error, reason})` seam that in production is an RPC to the target node). Returns `{:ok, message}` /
  `{:error, message}` for the caller to print.
  """
  @spec execute([String.t()], keyword(), (module(), atom(), list() -> {:ok, term()} | {:error, term()})) ::
          {:ok, String.t()} | {:error, String.t()}
  def execute([], opts, call) do
    if opts[:list] && !opts[:accept_floor], do: list(call), else: {:error, usage()}
  end

  def execute([command, name], opts, call) when command in ["enable", "pause"] do
    # `--list` with a change is two different commands, and `pause` accepts no floor. Resolving either in favour of the
    # change would make one the operator may not have meant, so it is refused before the RPC instead.
    if opts[:list] || (command == "pause" && opts[:accept_floor]),
      do: {:error, usage()},
      else: change(command, name, opts[:accept_floor], call)
  end

  def execute(_args, _opts, _call), do: {:error, usage()}

  defp change(command, name, accept_floor, call) do
    action = if command == "enable", do: :enable, else: :pause

    with {:ok, plan} <- ask(call, :plan, [action, name]) do
      if plan.floor && accept_floor == nil do
        {:ok, unaccepted(plan)}
      else
        with {:ok, changed} <- ask(call, :change, [plan, accept_floor, "cli@#{node()}"]),
             do: {:ok, changed_message(action, name, changed)}
      end
    end
  end

  defp unaccepted(plan) do
    "#{plan.warning}\n\n#{plan.flag} is #{plan.from}; nothing was done. To switch it on:\n" <>
      "  mix malachi.flag enable #{plan.flag} --accept-floor #{plan.floor}"
  end

  # The first line is what the drills wait for.
  defp changed_message(action, name, %{adoption: adoption}) do
    verb = if action == :enable, do: "enabled", else: "paused"
    line = "cluster flag #{verb}: #{name}"

    if adoption == :pending,
      do: line <> "\nadoption pending: the node has not acted on it yet, and tries again within about 30 seconds",
      else: line
  end

  defp ask(call, function, args) do
    case call.(Flags, function, args) do
      {:ok, {:ok, value}} -> {:ok, value}
      {:ok, {:error, reason}} -> {:error, Flags.reason_string(reason)}
      {:error, reason} -> {:error, Rpc.rpc_error(reason)}
    end
  end

  defp list(call) do
    with {:ok, overview} <- ask(call, :overview, [[fresh: true]]), do: {:ok, render(overview)}
  end

  # A build with no flag in its registry: saying so beats printing an empty list.
  defp render(%{flags: []}), do: "this build knows no cluster flags yet"

  defp render(%{flags: flags, rollback_floor: floor, segments: segments}) do
    Enum.map_join(flags, "\n", &"#{&1.name}\t#{&1.state}") <>
      "\n\nrollback floor\t#{floor || "unknown"}\n#{@floor_note}\n" <> render_segments(segments)
  end

  defp render_segments(nil), do: "segments\tunknown"

  defp render_segments(segments) do
    Enum.map_join([:record, :batch], "\n", fn format ->
      %{active: active, sealed: sealed} = Map.fetch!(segments, format)
      "#{format} segments\t#{active} active, #{sealed} sealed"
    end)
  end

  defp usage do
    """
    usage:
      mix malachi.flag --list
      mix malachi.flag enable <flag> [--accept-floor <release>]
      mix malachi.flag pause <flag>

    lists the cluster's feature flags, switches one on once every configured node advertises the
    capability it names, or pauses one that is on. a flag is never switched back off.

    #{Rpc.connection_usage()}
    """
  end
end
