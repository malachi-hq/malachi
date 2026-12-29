defmodule Malachi.Console.Signals do
  @moduledoc """
  What needs an operator's attention, for `GET /api/v1/signals` (section 6.9 of
  `docs/design/operator-interfaces.md`). Pure: it classifies what each node reported
  (`Malachi.Console.Reads.signals/0`) and what the answering node read of the control plane, so every state is
  tested without a cluster.

  ## States

  Every signal is always listed, in one of three states:

    * `firing`, with how many times (`count`) and on what (`resources`, at most #{20} of them);
    * `ok`, only when everything the check needs was read and nothing was found;
    * `not_measured`, when some node did not answer, a read it depends on failed, or nothing on the cluster
      measures it. It is never folded into `ok`: a check that nobody ran says nothing.

  A signal that fires on what did answer is `firing` even when something else did not.

  ## Two kinds of evidence

  A condition that holds now (a blocked range, a damaged copy, a machine stuck on an older version) fires for
  as long as it lasts. A counter fires when it grew within the window each node keeps its history for
  (`Malachi.Metrics.history_edges/1`), and goes back to `ok` once it stops: a total since boot would fire
  for ever after one event. A counter that went down belongs to metrics that restarted, and counts as no growth.

  A scrub that found nothing unrepairable is `ok` only when segments were verified in the same window, since
  that counter also reads zero when nothing is looking. The retention sweep is only judged when the window
  covers two of its intervals.

  ## What one report cannot say for the cluster

  On a sharded control plane each vnode's leader heals and sweeps for its own vnode, and a report does not say which
  vnodes it speaks for. A blocked range or a sweep that ran nowhere still fires, but nothing found is `not_measured`
  there: the vnode with no leader is the one nobody would hear from.

  What is read from this node's metadata is `ok` only once every vnode has been read at least once. A vnode that
  stopped answering after that is judged by the last copy read of it, against the nodes alive now.
  """

  @max_resources 20

  @typedoc "What one node reported (`Malachi.Console.Reads.signals/0`)."
  @type report :: %{
          version: String.t(),
          window_seconds: non_neg_integer(),
          growth: %{atom() => non_neg_integer()} | nil,
          blocked: [term()] | nil,
          damaged: [term()] | :unknown | :not_scrubbed,
          failed: [term()] | :unknown,
          machine_versions: [map()],
          rollback_floor: String.t() | nil,
          retention_interval_ms: pos_integer()
        }

  @typedoc """
  What the answering node read: segments under replicated, topics with too few failure domains, whether its metadata
  has every vnode, and whether the control plane is sharded (true as well when that is not known).
  """
  @type cluster :: %{
          under_replicated: [term()] | :unknown,
          domain_violations: %{String.t() => pos_integer()} | :off | :unknown,
          metadata_complete?: boolean(),
          sharded?: boolean()
        }

  # In the order they are listed: the severe first. `actions` name the next steps a client words and links.
  @catalogue [
    {"range_blocked", "error", ["open_blocked_ranges", "check_nodes"]},
    {"segment_under_replicated", "error", ["check_nodes", "open_segments"]},
    {"orphaned_fence", "error", ["open_segments", "read_logs"]},
    {"copy_damaged", "error", ["open_segments", "check_disk"]},
    {"scrub_unrepairable", "error", ["open_segments", "check_disk"]},
    {"storage_failure", "error", ["check_disk", "open_segments"]},
    {"single_failure_domain", "warning", ["open_topics", "check_nodes"]},
    {"consumer_lost_records", "warning", ["open_consumers", "open_policies"]},
    {"retention_not_running", "warning", ["check_nodes", "read_logs"]},
    {"machine_version_stuck", "warning", ["open_cluster", "finish_upgrade"]},
    {"rollback_floor_above_release", "warning", ["open_cluster", "finish_upgrade"]},
    {"vnode_without_coordinators", "warning", ["open_cluster"]},
    {"unexpected_messages", "info", ["read_logs"]},
    {"split_behind", "info", ["open_ranges"]}
  ]

  @doc "The key, severity and next steps of every signal, in the order they are listed."
  @spec catalogue() :: [{String.t(), String.t(), [String.t()]}]
  def catalogue, do: @catalogue

  @doc """
  The body's `signals`, from each node's report as `{node, report}`, whether some node is missing from them,
  and the `cluster` reads.
  """
  @spec classify([{node(), report()}], boolean(), cluster()) :: [map()]
  def classify(reports, partial?, cluster) do
    for {key, severity, actions} <- @catalogue do
      {state, count, resources} = check(key, reports, partial?, cluster)

      %{
        "key" => key,
        "severity" => severity,
        "state" => Atom.to_string(state),
        "count" => count,
        "resources" => Enum.take(resources, @max_resources),
        "actions" => actions
      }
    end
  end

  # ---- conditions that hold now ---------------------------------------------------------------------------

  # Only the nodes that heal a vnode report, so one with nothing to say is ordinary and none at all means that
  # nobody looked.
  defp check("range_blocked", reports, partial?, %{sharded?: sharded?}) do
    measured = for {_node, %{blocked: blocked}} <- reports, blocked != nil, do: blocked

    measured
    |> Enum.concat()
    |> Enum.uniq()
    |> Enum.map(&segment/1)
    |> verdict(partial? or sharded? or measured == [])
  end

  defp check("segment_under_replicated", _reports, _partial?, %{under_replicated: :unknown}), do: not_measured()

  defp check("segment_under_replicated", _reports, _partial?, %{under_replicated: segments} = cluster),
    do: segments |> Enum.map(&segment/1) |> verdict(not cluster.metadata_complete?)

  defp check("copy_damaged", reports, partial?, _cluster), do: copies(reports, :damaged, partial?)

  defp check("storage_failure", reports, partial?, _cluster) do
    case copies(reports, :failed, partial?) do
      {:firing, _count, _resources} = firing -> firing
      state -> state |> or_growth(grew(reports, [:storage_failures], partial?))
    end
  end

  defp check("single_failure_domain", _reports, _partial?, %{domain_violations: violations})
       when violations in [:off, :unknown],
       do: not_measured()

  defp check("single_failure_domain", _reports, _partial?, %{domain_violations: violations} = cluster) do
    resources = for {topic, count} <- Enum.sort(violations), do: %{"topic" => topic, "count" => count}
    verdict(resources, not cluster.metadata_complete?)
  end

  defp check("machine_version_stuck", reports, partial?, _cluster) do
    resources =
      for {node, %{machine_versions: versions}} <- reports, %{stuck: true} = version <- versions do
        %{"node" => Atom.to_string(node), "machine" => version.machine, "member" => version.member}
      end

    verdict(resources, partial?)
  end

  # The floor is the cluster's, the highest any node reached; the nodes below it are the ones named.
  defp check("rollback_floor_above_release", reports, partial?, _cluster) do
    floor =
      for({_node, %{rollback_floor: floor}} when floor != nil <- reports, do: floor)
      |> Enum.max(Version, fn -> nil end)

    below =
      for {node, %{version: version}} <- reports, floor != nil and older?(version, floor) do
        %{"node" => Atom.to_string(node), "release" => version, "rollback_floor" => floor}
      end

    verdict(below, partial?)
  end

  # ---- counters over the window ---------------------------------------------------------------------------

  # Every fence left behind in the window, reconciled since or not: the reconciliations say nothing of which fence they
  # settled, so taking them off could hide a new one behind the repair of an old one.
  defp check("orphaned_fence", reports, partial?, _cluster), do: grew(reports, [:orphaned_fences], partial?)

  defp check("scrub_unrepairable", reports, partial?, _cluster) do
    nobody_looked? =
      Enum.any?(reports, fn {_node, %{growth: growth}} -> growth == nil or growth.scrub_verified == 0 end)

    grew(reports, [:scrub_unrepairable], partial? or nobody_looked?)
  end

  defp check("consumer_lost_records", reports, partial?, _cluster),
    do: grew(reports, [:consumer_records_expired], partial?)

  defp check("unexpected_messages", reports, partial?, _cluster), do: grew(reports, [:unexpected_messages], partial?)

  defp check("retention_not_running", reports, partial?, %{sharded?: sharded?}) do
    judged? = Enum.all?(reports, fn {_node, report} -> covers_two_sweeps?(report) end)
    {sweeps, unknown?} = total(reports, :retention_sweeps)

    cond do
      sweeps > 0 -> verdict([], sharded?)
      partial? or unknown? or not judged? or reports == [] -> not_measured()
      true -> {:firing, length(reports), for({node, _report} <- reports, do: %{"node" => Atom.to_string(node)})}
    end
  end

  # ---- nothing measures these yet -------------------------------------------------------------------------

  defp check(key, _reports, _partial?, _cluster) when key in ["vnode_without_coordinators", "split_behind"],
    do: not_measured()

  defp not_measured, do: {:not_measured, 0, []}

  defp verdict([], true), do: not_measured()
  defp verdict([], false), do: {:ok, 0, []}
  defp verdict(resources, _unknown?), do: {:firing, length(resources), resources}

  defp copies(reports, field, partial?) do
    resources =
      for {node, report} <- reports, is_list(report[field]), id <- report[field] do
        Map.put(segment(id), "node", Atom.to_string(node))
      end

    verdict(resources, partial? or Enum.any?(reports, fn {_node, report} -> not is_list(report[field]) end))
  end

  defp or_growth(_state, {:firing, _count, _resources} = firing), do: firing
  defp or_growth({:ok, _count, _resources}, state), do: state
  defp or_growth(state, _grew), do: state

  defp grew(reports, counters, unknown?) do
    resources = by_node(reports, counters)
    missing? = Enum.any?(reports, fn {_node, %{growth: growth}} -> growth == nil end)
    resources |> Enum.map(& &1["count"]) |> Enum.sum() |> grown(resources, unknown? or missing?)
  end

  defp grown(0, _resources, true), do: not_measured()
  defp grown(0, _resources, false), do: {:ok, 0, []}
  defp grown(count, resources, _unknown?), do: {:firing, count, resources}

  defp by_node(reports, counters) do
    for {node, %{growth: %{} = growth}} <- reports,
        count = growth |> Map.take(counters) |> Map.values() |> Enum.sum(),
        count > 0,
        do: %{"node" => Atom.to_string(node), "count" => count}
  end

  defp total(reports, counter) do
    counts = for {_node, %{growth: growth}} <- reports, do: growth && Map.fetch!(growth, counter)
    {counts |> Enum.reject(&is_nil/1) |> Enum.sum(), Enum.any?(counts, &is_nil/1)}
  end

  defp covers_two_sweeps?(%{window_seconds: seconds, retention_interval_ms: interval}),
    do: seconds * 1_000 >= 2 * interval

  defp older?(version, floor) do
    case Version.parse(version) do
      {:ok, _version} -> Version.compare(version, floor) == :lt
      :error -> false
    end
  end

  defp segment({{topic, range}, seq}), do: %{"topic" => topic, "range" => range, "segment" => seq}
end
