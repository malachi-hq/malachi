defmodule Malachi.Flags do
  @moduledoc """
  Reads the cluster's feature flags and changes them on an operator's order. The one path behind
  `GET /api/v1/flags`, `POST /api/v1/flags/:flag/enable` and `pause`, and `mix malachi.flag`.

  A flag is what `Malachi.Cluster.ClusterFlags` replicates, named after the capability it needs
  (`Malachi.Cluster.Capabilities`). This module knows what each one means to an operator: whether it can be paused,
  and whether switching it on ends a rollback.

  ## Switching one on

  Every configured node (`MALACHI_LOG_NODES`) has to be alive and advertise the capability. A flag that can be paused
  also needs machine version 19 finalized in the group that holds the flags and in every metadata group: below it a
  group would refuse the pause, or a segment in the new format, and a pinned version is what still allows a rollback to
  the release before. A node that does not answer counts as one that is not ready.

  `batch_format` changes what is written to disk, so switching it on names a **rollback floor**: the oldest release that
  may ever run on these data directories again. The operator has to state that release back (`accept_floor`).

  ## Pausing

  Stops new work from using the feature: after a pause of `batch_format` the next segments are record segments. The flag
  stays enabled and the floor stays where it is, and switching the flag on again resumes it.

  ## The order of a change

    1. The change is planned again and refused when the flag is no longer in the state the plan showed.
    2. The intent is written to the audit log. A change that cannot be audited does not happen.
    3. The flag store records it, only from that state (`{:error, :flag_changed}`).
    4. This node adopts it at once (`Malachi.Application.adopt_cluster_flags_now/2`). The others do on their own next
       pass, at most about 30 seconds later. Whether this one did is in the answer, and never fails the change, which
       is already recorded.
    5. The outcome is audited, a failure included.
  """

  alias Malachi.AdminCall
  alias Malachi.Cluster.Capabilities
  alias Malachi.Cluster.ClusterFlags
  alias Malachi.Cluster.ClusterFlagsServer
  alias Malachi.Cluster.MachineVersion
  alias Malachi.Console.ClusterView
  alias Malachi.Console.Fanout
  alias Malachi.Console.Samples
  alias Malachi.I18n
  alias Malachi.Metadata
  alias Malachi.Storage.FormatMarker

  @machine_version 19

  # What a flag means beyond its name. One that is not here is only ever switched on, and changes nothing on disk.
  @flags %{
    batch_format: %{
      pausable: true,
      floor: FormatMarker.first_release(FormatMarker.batch_activated_format()),
      warning: :cluster_flag_batch_format_warning
    }
  }
  @plain %{pausable: false, floor: nil, warning: nil}

  # The machines whose version decides whether the flag can be switched on (`Malachi.Console.Reads.machine_versions/1`).
  @store_machine "cluster_flags"
  @gated_machines [@store_machine, "metadata"]

  @type action :: :enable | :pause

  @typedoc "What a change would do. `from` is the state it is checked against when it is applied."
  @type plan :: %{
          action: action(),
          flag: ClusterFlags.flag(),
          from: ClusterFlags.state(),
          to: ClusterFlags.state(),
          floor: String.t() | nil,
          warning: String.t() | nil
        }

  @typedoc "A change that was recorded, and whether this node acts on it already."
  @type changed :: %{flag: ClusterFlags.flag(), state: ClusterFlags.state(), adoption: :adopted | :pending}

  @type reason ::
          :unknown_flag
          | :flag_not_pausable
          | :flag_not_enabled
          | :flag_changed
          | {:unsupported, [node()]}
          | {:unsupported_command, MachineVersion.command_key(), pos_integer(), non_neg_integer()}
          | {:floor_not_accepted, String.t()}
          | {:control_plane_unavailable, :no_answer | :outcome_unknown}
          | {:mutations, :audit_unavailable}

  @typedoc "One flag as an operator sees it. `unsupported` is `:unknown` when the membership could not be read."
  @type flag_view :: %{
          name: ClusterFlags.flag(),
          state: ClusterFlags.state(),
          pausable: boolean(),
          floor: String.t() | nil,
          unsupported: [node()] | :unknown
        }

  @type overview :: %{
          flags: [flag_view()],
          fanout: Fanout.result(),
          rollback_floor: String.t() | nil,
          segments: Metadata.format_counts() | nil
        }

  @doc """
  Every flag this build knows and where it stands, what each configured node says of itself, the oldest release the
  data directories and the control plane still allow (`rollback_floor/1`), and how many segments each storage format has.

  With `fresh: true` the flags are read through consensus. Otherwise they and the membership come from this node's
  samples (`Malachi.Console.Samples`), which cost the control plane one read per interval however many ask.
  """
  @spec overview(keyword()) :: {:ok, overview()} | {:error, {:control_plane_unavailable, :no_answer}}
  def overview(opts \\ []) do
    seams = seams(opts)

    with {:ok, flags} <- read_for_overview(seams, Keyword.get(opts, :fresh, false)) do
      reads = seams.sampled_reads.()
      fanout = seams.survey.(seams.nodes)

      {:ok,
       %{
         flags: Enum.map(seams.known, &view(&1, flags, seams.nodes, reads)),
         fanout: fanout,
         rollback_floor: rollback_floor(Keyword.values(fanout.answers)),
         segments: segments(seams.metadata.())
       }}
    end
  end

  @doc "What the change would do, or why it would be refused. Changes nothing."
  @spec plan(action(), String.t(), keyword()) :: {:ok, plan()} | {:error, reason()}
  def plan(action, name, opts \\ []) do
    seams = seams(opts)

    with {:ok, flag} <- Capabilities.resolve(name, seams.known),
         :ok <- check_pausable(action, flag),
         {:ok, flags} <- read(seams),
         from = ClusterFlags.state(flags, flag),
         :ok <- check(action, flag, from, seams) do
      {:ok, build_plan(action, flag, from)}
    end
  end

  @doc """
  Applies `plan` (from `plan/3`) for `actor`, who accepts `accept_floor` as the rollback floor when the plan has one.

  Options: `:audit_id`, the id of the request's own audit entry, already written, which the outcome repeats. Without
  one the intent is audited here.
  """
  @spec change(plan(), String.t() | nil, AdminCall.actor(), keyword()) :: {:ok, changed()} | {:error, reason()}
  def change(%{action: action, flag: flag} = plan, accept_floor, actor, opts \\ []) do
    metadata = %{flag: flag, from: plan.from, to: plan.to, rollback_floor: plan.floor}

    {audit_id, result} =
      with {:ok, fresh} <- plan(action, Atom.to_string(flag), opts),
           :ok <- if(fresh.from == plan.from, do: :ok, else: {:error, :flag_changed}),
           :ok <- check_floor(fresh, accept_floor),
           {:ok, audit_id} <- audit_intent(opts[:audit_id], actor, action, metadata) do
        {audit_id, submit(fresh, seams(opts))}
      else
        {:error, reason} -> {opts[:audit_id], {:error, reason}}
      end

    AdminCall.audit(
      :cluster_flag_changed,
      actor,
      Atom.to_string(action),
      result,
      Map.put(metadata, :audit_id, audit_id),
      &reason_string/1
    )

    result
  end

  @doc """
  The oldest release every one of `answers` (`Malachi.Console.Reads.flag_adoption/0`) still allows: what the format
  markers on disk require, and what the machine versions the control plane has reached do. `nil` when nothing says. A
  node missing from `answers` can only raise it.

  It does not count the flags that are on. A release that does not support one of them refuses to run in the cluster,
  whatever this says, so the release to go back to has to support every enabled flag too.
  """
  @spec rollback_floor([map()]) :: String.t() | nil
  def rollback_floor(answers) do
    markers = for %{format: %{requires: requires}} <- answers, do: requires

    reached =
      for %{machine_versions: versions} <- answers, %{effective: v} <- versions, do: MachineVersion.first_release(v)

    (markers ++ reached)
    |> Enum.filter(&(&1 != nil and match?({:ok, _version}, Version.parse(&1))))
    |> Enum.max(Version, fn -> nil end)
  end

  @doc "A refusal as text for the CLI and the audit log."
  @spec reason_string(reason() | term()) :: String.t()
  def reason_string(:unknown_flag), do: "this build knows no flag by that name (run `mix malachi.flag --list`)"
  def reason_string(:flag_not_pausable), do: "that flag cannot be paused: there is no older behaviour to go back to"
  def reason_string(:flag_not_enabled), do: "that flag is off, so there is nothing to pause"
  def reason_string(:flag_changed), do: "the flag changed since it was read; nothing was done, look at it again"

  def reason_string({:unsupported, nodes}) do
    "these nodes are not alive or do not support that flag: #{Enum.map_join(nodes, ", ", &to_string/1)}. " <>
      "Upgrade them, or take them out of MALACHI_LOG_NODES, then run this again"
  end

  def reason_string({:floor_not_accepted, floor}),
    do: "the rollback floor was not accepted: state it as #{floor}; nothing was done"

  def reason_string({:control_plane_unavailable, :no_answer}),
    do: "the flag store did not answer in time (is a quorum of nodes up?); nothing was done"

  def reason_string({:control_plane_unavailable, :outcome_unknown}),
    do: "the flag store did not confirm the change, which may have been recorded: look at the flag again"

  def reason_string({:mutations, :audit_unavailable}), do: "the change could not be audited, so nothing was done"
  def reason_string(reason), do: AdminCall.reason_string(reason)

  # ---- planning ------------------------------------------------------------------------------------------

  defp meaning(flag), do: Map.get(@flags, flag, @plain)

  defp build_plan(:enable, flag, from) do
    %{floor: floor, warning: warning} = meaning(flag)
    %{action: :enable, flag: flag, from: from, to: :on, floor: floor, warning: warning && I18n.t(warning, floor: floor)}
  end

  defp build_plan(:pause, flag, from),
    do: %{action: :pause, flag: flag, from: from, to: :paused, floor: nil, warning: nil}

  defp check_pausable(:pause, flag), do: if(meaning(flag).pausable, do: :ok, else: {:error, :flag_not_pausable})
  defp check_pausable(:enable, _flag), do: :ok

  defp check(:pause, _flag, :off, _seams), do: {:error, :flag_not_enabled}
  defp check(:pause, _flag, _on_or_paused, _seams), do: :ok

  defp check(:enable, flag, _from, seams) do
    with :ok <- Capabilities.supported_by_all(seams.nodes, flag, seams.reads.()) do
      if meaning(flag).pausable, do: check_versions(seams), else: :ok
    end
  end

  # Every gated group has to have reached the version on every node that holds a member of it.
  defp check_versions(seams) do
    fanout = seams.survey.(seams.nodes)
    groups = for {node, %{machine_versions: versions}} <- fanout.answers, version <- versions, do: {node, version}
    gated = for {_node, %{machine: machine} = version} <- groups, machine in @gated_machines, do: version
    stores = for {node, %{machine: @store_machine}} <- groups, uniq: true, do: node
    silent = Enum.uniq(fanout.unanswered ++ fanout.unsupported ++ (Keyword.keys(fanout.answers) -- stores))
    lowest = gated |> Enum.map(& &1.effective) |> Enum.min(fn -> 0 end)

    cond do
      silent != [] -> {:error, {:unsupported, Enum.sort(silent)}}
      not complete?(seams.vnodes.(), gated) -> {:error, {:control_plane_unavailable, :no_answer}}
      lowest < @machine_version -> {:error, {:unsupported_command, {:enable_flag, 3}, @machine_version, lowest}}
      true -> :ok
    end
  end

  # A vnode with no running member anywhere reports nothing, which must not read as a vnode that is ready.
  defp complete?({:error, :unavailable}, _gated), do: false
  defp complete?({:ok, vnodes}, gated), do: vnodes -- Enum.map(gated, & &1.member) == []

  defp check_floor(%{floor: floor}, floor), do: :ok
  defp check_floor(%{floor: nil}, _accepted), do: :ok
  defp check_floor(%{floor: floor}, _other), do: {:error, {:floor_not_accepted, floor}}

  # ---- applying ------------------------------------------------------------------------------------------

  defp audit_intent(nil, actor, action, metadata) do
    case AdminCall.audit_durably(:cluster_flag_change_requested, actor, Atom.to_string(action), :ok, metadata) do
      {:ok, audit_id} -> {:ok, audit_id}
      {:error, :audit_unavailable} -> {:error, {:mutations, :audit_unavailable}}
    end
  end

  defp audit_intent(audit_id, _actor, _action, _metadata), do: {:ok, audit_id}

  defp submit(%{flag: flag, to: to} = plan, seams) do
    case record(plan, seams) do
      :ok ->
        {:ok, %{flag: flag, state: to, adoption: seams.adopt.(flag, to)}}

      {:error, reason} when reason in [:flag_changed, :flag_not_enabled] ->
        {:error, reason}

      {:error, {:unsupported, _nodes}} = refused ->
        refused

      {:error, reason} = failed ->
        if MachineVersion.refusal?(failed),
          do: {:error, reason},
          else: {:error, {:control_plane_unavailable, :outcome_unknown}}
    end
  end

  defp record(%{action: :pause, flag: flag, from: from}, seams),
    do: ClusterFlagsServer.pause(seams.server_id, Atom.to_string(flag), from, seams.known)

  # A flag with no pause keeps the command every release that has the store applies, so it can be switched on before
  # the version that brought the pause is finalized.
  defp record(%{action: :enable, flag: flag, from: from}, seams) do
    name = Atom.to_string(flag)

    if meaning(flag).pausable,
      do: ClusterFlagsServer.enable_from(seams.server_id, name, from, seams.nodes, seams.reads.(), seams.known),
      else: ClusterFlagsServer.enable(seams.server_id, name, seams.nodes, seams.reads.(), seams.known)
  end

  # ---- reading -------------------------------------------------------------------------------------------

  defp read(seams) do
    case ClusterFlagsServer.read(seams.server_id, :consistent) do
      {:ok, flags} -> {:ok, flags}
      {:error, _reason} -> {:error, {:control_plane_unavailable, :no_answer}}
    end
  end

  defp read_for_overview(seams, true), do: read(seams)

  defp read_for_overview(seams, false) do
    case seams.sampled_flags.() do
      {:ok, %{value: %ClusterFlags{} = flags}} -> {:ok, flags}
      _none_or_unavailable -> {:error, {:control_plane_unavailable, :no_answer}}
    end
  end

  defp view(flag, flags, nodes, reads) do
    %{pausable: pausable, floor: floor} = meaning(flag)

    %{
      name: flag,
      state: ClusterFlags.state(flags, flag),
      pausable: pausable,
      floor: floor,
      unsupported: unsupported(flag, nodes, reads)
    }
  end

  defp unsupported(_flag, _nodes, :unknown), do: :unknown

  defp unsupported(flag, nodes, reads) do
    case Capabilities.supported_by_all(nodes, flag, reads) do
      :ok -> []
      {:error, {:unsupported, missing}} -> missing
    end
  end

  defp segments({:ok, %{value: metadata}}), do: metadata |> Metadata.overview() |> Metadata.sum_segment_formats()
  defp segments(_none_or_unavailable), do: nil

  # ---- what a test replaces ------------------------------------------------------------------------------

  defp seams(opts) do
    defaults = %{
      server_id: Malachi.Application.cluster_flags_server(),
      nodes: Malachi.Application.configured_nodes(),
      known: Capabilities.known(),
      reads: &Malachi.Application.membership_reads/0,
      sampled_reads: &sampled_reads/0,
      sampled_flags: fn -> Samples.replicated(Malachi.LogClusterFlags) end,
      survey: &Fanout.call(:flag_adoption, [], nodes: &1),
      vnodes: &metadata_groups/0,
      metadata: &Samples.metadata/0,
      adopt: &Malachi.Application.adopt_cluster_flags_now/2
    }

    defaults
    |> Map.merge(Map.new(Application.get_env(:malachi, :flags, [])))
    |> Map.merge(Map.new(Keyword.take(opts, Map.keys(defaults))))
  end

  defp sampled_reads do
    case Samples.membership() do
      {:ok, %{value: view}} -> Malachi.Application.membership_reads(view)
      :none -> Malachi.Application.membership_reads(nil)
      {:error, :unavailable} -> :unknown
    end
  end

  # The metadata groups there have to be, named as `Malachi.Console.Reads.machine_versions/1` names their members.
  defp metadata_groups do
    case ClusterView.gather_ring() do
      {:error, :unavailable} -> {:error, :unavailable}
      ring -> {:ok, ring |> ClusterView.vnodes_of() |> Enum.map(& &1.vnode)}
    end
  end
end
