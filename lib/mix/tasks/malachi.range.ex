defmodule Mix.Tasks.Malachi.Range do
  @shortdoc "List the ranges that refuse writes and seal one on a running node"

  @moduledoc """
  Finds and recovers the **blocked ranges** of a **running** Malachi cluster from the box, over Erlang distribution
  (RPC): ranges that refuse writes because too few replicas of their active segment are left. See "Sealing a blocked
  range" in the operations guide before using `seal`.

      mix malachi.range blocked
      mix malachi.range seal <topic> <range> --offset <N>
      mix malachi.range seal <topic> <range> --offset <N> --discard <M> --plan <code>
                                             [--accept-unknown-loss] [--accept-group-beyond <group>]...

  `blocked` lists them, with where each surviving copy ends and the offset each may be sealed at.

  `seal` without `--discard` and `--plan` only shows what the seal would do. **With them, the range is sealed and what only the
  missing replicas held is given up for good.** `--discard` takes the number of records the plan reports as known to
  be lost, and `--plan` the code the plan ends with, which stands for everything the seal depends on: where every copy
  ends, which replicas are silent, the offset. A plan that changed since it was read is refused, and shown again:

    * `--accept-unknown-loss`: needed when the plan says the acknowledged loss is unknown, in which case the number is
      a floor and nobody left can say the real one;
    * `--accept-group-beyond <group>`: needed for each consumer group the plan lists as past everything declared lost.

  A replica that does not answer is not proof of a dead node. Stop the ones the plan lists as silent first.

  Sealing needs control-plane machine version 18: during a rolling upgrade it is refused until every node runs a
  release that implements it and the version pin is lifted.

  Options:

    * `--node`: the target node (default `$MALACHI_NODE` or `malachi@127.0.0.1`)
    * `--cookie`: the Erlang cookie (default `$RELEASE_COOKIE` or the file `$RELEASE_COOKIE_FILE` names, else
      `~/.erlang.cookie`)

  The target node must be **named** (a release, or `iex --name ... -S mix`).
  """
  use Mix.Task

  alias Malachi.BlockedRanges
  alias Malachi.CLI.Options
  alias Malachi.CLI.Rpc
  alias Malachi.Console.BlockedListing
  alias Malachi.Metadata

  @switches [
    node: :string,
    cookie: :string,
    offset: :integer,
    discard: :integer,
    plan: :string,
    accept_unknown_loss: :boolean,
    accept_group_beyond: :keep
  ]

  # Above the longest the seal itself takes to give up (`Malachi.BlockedRanges`), so the answer is its own.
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
  def execute(["blocked"], _opts, call) do
    case call.(BlockedListing, :first, []) do
      {:ok, {:ok, listing}} -> {:ok, format_listing(listing)}
      {:ok, {:error, :unavailable}} -> {:error, "unavailable: the node could not read the cluster; try again shortly"}
      {:error, reason} -> {:error, Rpc.rpc_error(reason)}
    end
  end

  def execute(["seal", topic, range], opts, call) do
    with {:ok, range} <- parse_range(range),
         {:ok, offset} <- fetch_offset(opts),
         {:ok, view} <- ask(call, :inspect_range, [topic, range, offset]) do
      case {opts[:discard], opts[:plan]} do
        {nil, nil} -> {:ok, format_plan(view) <> "\n\nnothing was done; to seal:\n  " <> seal_command(view)}
        {discard, plan} when discard == nil or plan == nil -> {:error, half_confirmed(view)}
        {discard, plan} -> seal(view, discard, plan, opts, call)
      end
    end
  end

  def execute(_args, _opts, _call), do: {:error, usage()}

  defp parse_range(range) do
    case Integer.parse(range) do
      {seq, ""} when seq >= 0 -> {:ok, seq}
      _not_a_range -> {:error, "<range> is the range's number, such as 0, got: #{range}"}
    end
  end

  defp fetch_offset(opts) do
    case opts[:offset] do
      offset when is_integer(offset) and offset >= 0 -> {:ok, offset}
      _missing -> {:error, "seal needs --offset <N>, the accept offset `mix malachi.range blocked` shows"}
    end
  end

  defp ask(call, function, args) do
    case call.(BlockedRanges, function, args) do
      {:ok, {:ok, view}} -> {:ok, view}
      {:ok, {:error, reason}} -> {:error, BlockedRanges.reason_string(reason)}
      {:error, reason} -> {:error, Rpc.rpc_error(reason)}
    end
  end

  defp half_confirmed(view),
    do: "--discard and --plan go together, as the plan shows them; nothing was done\n\n" <> format_plan(view)

  defp seal(%{assessment: %{records: {count, _relation}}} = view, discard, plan, opts, call) do
    cond do
      count != discard ->
        {:error,
         "the plan reports #{records(view)} records lost, not #{discard}; nothing was done\n\n" <> format_plan(view)}

      BlockedRanges.plan_code(view) != plan ->
        {:error, "the range is no longer as plan #{plan} showed it; nothing was done\n\n" <> format_plan(view)}

      true ->
        acceptance = %{
          unknown_loss: Keyword.get(opts, :accept_unknown_loss, false),
          groups_beyond: Keyword.get_values(opts, :accept_group_beyond)
        }

        with {:ok, sealed} <- ask(call, :seal, [view, acceptance, "cli@#{node()}"]),
             do: {:ok, "sealed\n" <> format_plan(sealed)}
    end
  end

  defp records(%{assessment: %{records: {count, :eq}}}), do: "#{count}"
  defp records(%{assessment: %{records: {count, :gte}}}), do: "at least #{count}"

  defp format_plan(%{assessment: assessment, segment: segment} = view) do
    replicas =
      for replica <- segment.replica_set,
          do: {"replica", "#{Metadata.broker_ref_string(replica)} #{evidence(view.evidence[replica])}"}

    beyond =
      for {group, offset} <- assessment.groups_beyond,
          do: {"group past the ceiling", "#{BlockedRanges.group_label(group)} #{offset}"}

    rows =
      [
        {"range", "#{view.topic}/#{view.range} segment #{Metadata.segment_seq(segment.id)}"},
        {"seal at", view.offset},
        {"next offset", assessment.lost_end},
        {"acknowledged loss", assessment.acknowledged_loss},
        {"records lost", records(view)},
        {"offsets declared lost", assessment.lost_end - view.offset}
      ] ++ replicas ++ beyond ++ [{"plan", BlockedRanges.plan_code(view)}]

    Enum.map_join(rows, "\n", fn {name, value} -> "#{name}\t#{value}" end)
  end

  defp evidence({:ok, copy}), do: "ends at #{copy.end_offset}#{if copy.fenced, do: " (fenced)"}"
  defp evidence(reason), do: "silent (#{reason})"

  defp seal_command(%{assessment: assessment} = view) do
    {count, _relation} = assessment.records
    unknown = if assessment.acknowledged_loss == :unknown, do: " --accept-unknown-loss", else: ""

    groups =
      Enum.map_join(assessment.groups_beyond, fn {group, _offset} ->
        " --accept-group-beyond #{quoted(BlockedRanges.group_label(group))}"
      end)

    "mix malachi.range seal #{view.topic} #{view.range} --offset #{view.offset} --discard #{count} " <>
      "--plan #{BlockedRanges.plan_code(view)}#{unknown}#{groups}"
  end

  # A consumer chooses its group's name, and this line is made to be pasted into a shell.
  defp quoted(name), do: "'" <> String.replace(name, "'", "'\\''") <> "'"

  defp format_listing(%{ranges: [], partial: partial}), do: "(no blocked ranges)" <> warning(partial)

  defp format_listing(%{ranges: ranges, total: total, partial: partial}) do
    more = if total > length(ranges), do: "\n(#{total - length(ranges)} more)", else: ""
    Enum.map_join(ranges, "\n", &format_range/1) <> more <> warning(partial)
  end

  defp warning(true), do: "\n(some nodes did not answer: ranges may be missing here)"
  defp warning(false), do: ""

  defp format_range(range) do
    replicas = Enum.map_join(range["replicas"], " ", &"#{&1["node"]}=#{&1["end_offset"] || &1["state"]}")

    "#{range["topic"]}/#{range["range"]}\t#{range["state"]}\t#{range["reason"]}\t" <>
      "accept_offset=#{range["accept_offset"] || "none"}\tloss=#{range["acknowledged_loss"] || "n/a"}\t#{replicas}"
  end

  defp usage do
    """
    usage:
      mix malachi.range blocked
      mix malachi.range seal <topic> <range> --offset <N> [--discard <M> --plan <code>]
                                             [--accept-unknown-loss] [--accept-group-beyond <group>]...

    seal without --discard and --plan shows what would be given up and changes nothing
    #{Rpc.connection_usage()}
    """
  end
end
