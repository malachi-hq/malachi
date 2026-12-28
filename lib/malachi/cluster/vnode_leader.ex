defmodule Malachi.Cluster.VnodeLeader do
  @moduledoc """
  An operator's question about one topic, answered on the node that leads the topic's vnode, whichever node was asked.

  The leader reads its own vnode without copying the state across the network, and only there is the machine version
  the vnode runs known (`Malachi.Cluster.MachineVersion.effective_version/1`), so a plan can say that its command would
  be refused before anyone is told it would work. Used by `Malachi.BlockedRanges` and `Malachi.Topics`.

  What stands in the way of an answer is returned, as one of the refusals of `t:error/0`: a leader that cannot be found,
  does not answer or goes down is `{:control_plane_unavailable, reason}`. An exception inside the function itself is a
  defect, and is raised here again.
  """

  alias Malachi.AdminCall
  alias Malachi.Cluster.MachineVersion
  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.RaCluster
  alias Malachi.Metadata

  # The bound on each question to the vnode or the leader election.
  @step_ms 2_000

  @type error ::
          :invalid_topic
          | {:unsupported_command, MachineVersion.command_key(), non_neg_integer(), non_neg_integer() | nil}
          | {:control_plane_unavailable, atom()}

  @doc """
  Calls `module.function(vnode, ...args)` on the leader of the vnode that owns `topic`. Options, all required:

    * `:locate` - `(topic -> {:ok, {vnode, location}} | {:error, term()})`;
    * `:command` - the command shape the caller is about, which a leader too old to have the function cannot apply;
    * `:timeout` - how long the call may take, in milliseconds;
    * `:silence` - the reason given when no answer came: whether nothing was done or nobody knows is the caller's to say.
  """
  @spec call(Metadata.topic_name(), {module(), atom(), [term()]}, keyword()) :: term() | {:error, error()}
  def call(topic, {module, function, args}, opts) do
    with :ok <- AdminCall.check_topic(topic),
         {:ok, {vnode, location}} <- opts[:locate].(topic),
         {:ok, {_vnode, leader}} <- RaCluster.leader(location, @step_ms) do
      ask(leader, {module, function, [vnode | args]}, opts)
    else
      {:error, :invalid_topic} = refused -> refused
      {:error, reason} when is_atom(reason) -> {:error, {:control_plane_unavailable, reason}}
      {:error, _reason} -> {:error, {:control_plane_unavailable, :no_topology}}
    end
  end

  defp ask(leader, {module, function, args}, opts) do
    :erpc.call(leader, module, function, args, opts[:timeout])
  catch
    # A leader of a release from before the function. Its vnode cannot apply the command either.
    :error, {:exception, :undef, [{^module, ^function, _args, _location} | _stack]} ->
      {:error, unsupported(opts[:command], nil)}

    :error, {:erpc, _timeout_or_noconnection} ->
      {:error, {:control_plane_unavailable, opts[:silence]}}

    # A broker or a membership that died under the call.
    :exit, _reason ->
      {:error, {:control_plane_unavailable, opts[:silence]}}
  end

  @doc "The state of the vnode, read linearizably. For the leader's node: the whole state is copied to the caller."
  @spec read(RaCluster.server_id()) :: {:ok, Metadata.t()} | {:error, {:control_plane_unavailable, :no_quorum}}
  def read(server_id) do
    case MetadataServer.query(server_id, & &1, @step_ms) do
      {:ok, metadata} -> {:ok, metadata}
      {:error, _reason} -> {:error, {:control_plane_unavailable, :no_quorum}}
    end
  end

  @doc """
  Whether the vnode applies `command` at the machine version it runs now. For the leader's node, and after `read/1`: a
  group that has applied nothing yet still counts as version 0, and the read waits for what it has to apply.
  """
  @spec check_command(RaCluster.server_id(), MachineVersion.command_key()) :: :ok | {:error, error()}
  def check_command(server_id, command) do
    {:unsupported_command, _command, introduced, effective} = refusal = unsupported(command, effective(server_id))

    cond do
      effective == nil -> {:error, {:control_plane_unavailable, :no_quorum}}
      effective >= introduced -> :ok
      true -> {:error, refusal}
    end
  end

  defp effective(server_id), do: MachineVersion.effective_version(server_id)

  defp unsupported(command, effective),
    do: {:unsupported_command, command, Map.fetch!(Metadata.command_versions(), command), effective}
end
