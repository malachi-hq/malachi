defmodule Malachi.Cluster.VnodeRegistrations do
  @moduledoc """
  Asks nodes which vnodes they have a member **registered** for (`Malachi.Cluster.VnodeMember.registered_uids/2`,
  a local read of `ra`'s directory there), once per node for a whole list of vnodes, all nodes at once and
  bounded.

  A registration is what tells a vnode that exists apart from one that does not. Forming a cluster over a
  node that registers a member would create a fresh empty uid next to that member's log, the amnesia
  `Malachi.Cluster.RaResume` describes; forming a vnode that a rebalance moved away from its seed would
  start an empty group in front of the one holding the data. So the paths that may form a vnode (the boot
  path for a vnode never marked as formed, and a split's reconcile) ask every node that could hold it
  first, and form only when **every** one answered and **none** registers it (`verdicts/3`). A node that
  does not answer (down, cut off, or still on a release without the probe) is silence, and silence never
  forms.

  The repair of counted members (`Malachi.Application.repair_plan_now/2`) asks the same question about the
  members a group counts.

  Warnings about nodes that could not be probed are deduplicated by the caller's own state
  (`warn_failures/3`), which goes in and comes back out, so a pass run in a fresh process each time keeps
  it where it outlives the pass.
  """

  require Logger

  alias Malachi.Cluster.VnodeMember
  alias Malachi.I18n

  @typedoc "What a node registers for each vnode asked: its uid, or `:undefined`."
  @type uids :: %{atom() => binary() | :undefined}

  @typedoc "A probe of one node: `(node, [vnode_id]) -> {:ok, uids} | {:error, reason}`."
  @type probe :: (node(), [atom()] -> {:ok, uids()} | {:error, term()})

  @typedoc """
  The verdict on one vnode, over every node asked about it:

    * `:none` - every node answered, none registers it: the only verdict on which it may be formed;
    * `{:registered, nodes}` - these nodes register a member of it, whatever the others said;
    * `{:silent, nodes}` - none registers it, but these did not answer.
  """
  @type verdict :: :none | {:registered, [node(), ...]} | {:silent, [node(), ...]}

  @doc """
  Probes every node of `by_node` (`%{node => [vnode_id]}`) at once, `timeout` bounding each. Answers the
  uids each node registers and, apart, the nodes that failed with why. `probe` defaults to an `:erpc` of
  `Malachi.Cluster.VnodeMember.registered_uids/2` bounded by `timeout`.
  """
  @spec probe(%{node() => [atom()]}, timeout(), probe() | nil) :: {%{node() => uids()}, %{node() => term()}}
  def probe(by_node, timeout, probe \\ nil) do
    probe = probe || fn node, vnode_ids -> registered_uids(node, vnode_ids, timeout) end
    nodes = Map.keys(by_node)

    nodes
    |> Task.async_stream(fn node -> probe.(node, Map.fetch!(by_node, node)) end,
      timeout: timeout + 1_000,
      on_timeout: :kill_task,
      max_concurrency: max(length(nodes), 1),
      ordered: true
    )
    |> Enum.zip(nodes)
    |> Enum.reduce({%{}, %{}}, fn
      {{:ok, {:ok, uids}}, node}, {registered, failed} when is_map(uids) -> {Map.put(registered, node, uids), failed}
      {answer, node}, {registered, failed} -> {registered, Map.put(failed, node, failure(answer))}
    end)
  end

  @doc """
  The `t:verdict/0` on each of `vnode_ids` over `universe`, the nodes that could hold them, probed at once.
  A node `probe` could not reach counts as silent for every vnode.
  """
  @spec verdicts([node()], [atom()], timeout(), probe() | nil) ::
          {%{atom() => verdict()}, %{node() => term()}}
  def verdicts(universe, vnode_ids, timeout, probe \\ nil),
    do: verdicts_by(Map.new(vnode_ids, &{&1, universe}), timeout, probe)

  @doc """
  `verdicts/4` with a universe per vnode (`%{vnode_id => [node]}`): each node is still probed once, for
  every vnode whose universe holds it, and each vnode is judged over its own universe only.
  """
  @spec verdicts_by(%{atom() => [node()]}, timeout(), probe() | nil) :: {%{atom() => verdict()}, %{node() => term()}}
  def verdicts_by(universes, timeout, probe \\ nil) do
    universes = Map.new(universes, fn {vnode_id, nodes} -> {vnode_id, Enum.uniq(nodes)} end)

    by_node =
      for {vnode_id, nodes} <- universes, node <- nodes, reduce: %{} do
        acc -> Map.update(acc, node, [vnode_id], &[vnode_id | &1])
      end

    {registered, failed} = probe(Map.new(by_node, fn {node, ids} -> {node, Enum.reverse(ids)} end), timeout, probe)
    {Map.new(universes, fn {vnode_id, nodes} -> {vnode_id, verdict(vnode_id, nodes, registered)} end), failed}
  end

  defp verdict(vnode_id, universe, registered) do
    holders = for node <- universe, registers?(registered, node, vnode_id), do: node
    silent = for node <- universe, not Map.has_key?(registered, node), do: node

    cond do
      holders != [] -> {:registered, holders}
      silent != [] -> {:silent, silent}
      true -> :none
    end
  end

  defp registers?(registered, node, vnode_id) do
    case registered do
      %{^node => %{^vnode_id => uid}} -> uid != :undefined
      %{^node => _answered_without_it} -> false
      _silent -> false
    end
  end

  @doc """
  Logs `message` (an `Malachi.I18n` key taking `node` and `reason`) for each node of `failed` whose failure
  is not the one `previous` remembers for it, and answers `failed`: the state to hand in next time.
  """
  @spec warn_failures(%{node() => term()}, %{node() => term()}, atom()) :: %{node() => term()}
  def warn_failures(failed, previous, message) do
    for {node, reason} <- failed, Map.get(previous, node) != reason do
      Logger.warning(I18n.t(message, node: inspect(node), reason: inspect(reason)))
    end

    failed
  end

  @doc "Asks `node` for the uids it registers for `vnode_ids`, over `:erpc` bounded by `timeout`."
  @spec registered_uids(node(), [atom()], timeout()) :: {:ok, uids()} | {:error, term()}
  def registered_uids(node, vnode_ids, timeout) do
    {:ok, :erpc.call(node, VnodeMember, :registered_uids, [vnode_ids], timeout)}
  catch
    kind, reason -> {:error, {kind, reason}}
  end

  # What a probe failed with, without what changes from one failure to the next (a stack trace).
  defp failure({:ok, {:error, {:error, {:exception, reason, _stack}}}}), do: reason
  defp failure({:ok, {:error, reason}}), do: reason
  defp failure({:exit, reason}), do: {:exit, reason}
  defp failure(other), do: other
end
