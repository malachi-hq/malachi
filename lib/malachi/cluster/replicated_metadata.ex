defmodule Malachi.Cluster.ReplicatedMetadata do
  @moduledoc """
  The control plane's metadata made **authoritative via Raft**, with a local read cache.

  It pairs a `Malachi.Cluster.MetadataServer` (one `ra` cluster running `Malachi.Metadata.apply/3`)
  with a local `Malachi.Metadata` materialized view. Mutations go through the Raft log (durable and
  replicated); on commit, the very same command is applied to the local cache. Because
  `Malachi.Metadata.apply/3` is deterministic, the cache equals the replicated state, so reads are
  served locally from the cache (no Raft round-trip on the hot path) with read-your-writes
  consistency. One field is the exception: a registered segment's `opened_at` comes from the
  timestamp the leader wrote into the log entry, which the reply does not carry, so the cache stamps
  its own clock instead. The two differ by the commit latency, and the next `refresh/1` (or the
  broker's re-seed) installs the replicated value.

  The cache is correct without refreshing as long as this process is the only writer (the
  single-control-node topology). `refresh/1` re-reads the replicated state for the multi-writer case
  or after recovery.

  `ra` must already be running (e.g. `:ra.start_in/1`), as with `Malachi.Cluster.MetadataServer`.
  """

  alias Malachi.Cluster.MachineVersion
  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.RaCluster
  alias Malachi.Metadata

  @type t :: %__MODULE__{server_id: MetadataServer.server_id(), cache: Metadata.t()}

  defstruct server_id: nil, cache: nil

  @doc "Starts (or joins) the Raft cluster `cluster_name` and seeds the local cache from it."
  @spec start(MetadataServer.cluster_name()) :: {:ok, t()} | {:error, term()}
  def start(cluster_name) do
    with {:ok, server_id} <- MetadataServer.start(cluster_name),
         {:ok, cache} <- MetadataServer.query(server_id, &Metadata.as_cache/1) do
      {:ok, %__MODULE__{server_id: server_id, cache: cache}}
    end
  end

  @doc """
  Submits `command` through the Raft log and, on commit, applies it to the local cache too.
  Returns `{reply, replicated_metadata}`. `reply` is the machine reply (e.g. `{:ok, root_id}` or
  `{:error, :already_exists}`), or `{:error, reason}` on a transport failure (cache unchanged).
  """
  @spec command(t(), Metadata.command()) :: {term(), t()}
  def command(%__MODULE__{server_id: server_id, cache: cache} = replicated, command) do
    {cache, reply} = apply_command(server_id, cache, command)
    {reply, %{replicated | cache: cache}}
  end

  # A compare-and-swap the log refused: its check runs against the log's view, which this cache may not hold.
  defp cas_refused?({:set_segment_replicas, _segment_id, _replica_set, _expected}, {:error, reason})
       when reason in [:replica_set_changed, :no_such_segment],
       do: true

  # The compare-and-set binding likewise: the log may have seen the topic deleted, created again or bound
  # through another node, and a cache still holding the topic it previewed would apply what the log refused.
  defp cas_refused?({:bind_topic_policy, _topic, _name, _expected}, {:error, reason})
       when reason in [:binding_changed, :no_such_topic],
       do: true

  # An operator's seal of a blocked segment is decided by the log alone: a cache that still holds the segment active
  # would take, from the same command, the seal the log refused.
  defp cas_refused?({:seal_blocked_segment, _id, _set, _head, _accept, _next, _sizes, _at}, {:error, _reason}), do: true

  defp cas_refused?(_command, _reply), do: false

  # A registration the log refused. A cache that lags would take it, and hold a segment the control plane never placed
  # there: this frontend would write to a primary of its own, beside the real one. The cache takes the segments the
  # refusal says it missed instead, when it says so.
  defp refused_registration({:error, {:range_ahead, _reason, segments}}, metadata),
    do: Metadata.learn_segments(metadata, segments)

  defp refused_registration({:error, _reason}, metadata), do: metadata

  @doc """
  Stateless form: submit `command` to the Raft cluster at `server_id` (a server id, or a location listing
  several to try in order) and apply it to the **caller's**
  `metadata` cache, returning `{metadata, reply}` (the same shape as `Malachi.Metadata.apply/3`, so
  it is a drop-in metadata command function). The caller threads the cache, which lets a single
  operation perform several mutations with read-your-writes between them (e.g. a produce that opens
  and seals a segment). On a transport failure the cache is left unchanged.
  """
  @spec apply_command(RaCluster.location(), Metadata.t(), Metadata.command()) ::
          {Metadata.t(), term()}
  def apply_command(server_id, metadata, command) do
    case submit(server_id, command) do
      {:ok, reply} ->
        # A compare-and-swap the log refused was decided against a view this cache may not hold (the set moved, or the
        # segment is gone from the log), and so was a group member's fenced commit; the cache must not apply either.
        # So was a legal hold's refusal (#307): the hold may have committed through another node, and a cache that
        # has not seen it would delete, purge or drop what the log kept. And so was a command on a topic a vnode
        # split is moving or has moved: the fence, or the arc the vnode ceded, may not be in this cache, which
        # would hold a topic or a position the log does not. A refused registration is followed as the log holds the
        # range (`refused_registration/2`). Other refusals from the metadata are deterministic and still applied, so
        # a stale cache converges on them.
        if MachineVersion.refusal?(reply) or cas_refused?(command, reply) or refused_commit?(command, reply) or
             reply in [{:error, :legal_hold}, {:error, :migrating}],
           do: {metadata, reply},
           else: {follow(metadata, command, reply, System.system_time(:millisecond)), reply}

      {:error, reason} ->
        {metadata, {:error, reason}}
    end
  end

  defp follow(metadata, {:create_topic, _name, _bits} = command, {:ok, root_id}, now_ms),
    do: Metadata.follow_create(metadata, command, root_id, now_ms)

  # A compare-and-set binding the log accepted was checked against the log's view, which this cache may lag:
  # judged again here it could be refused and leave the cache on the binding the log just replaced. The log
  # decided, so the cache takes the binding as it is.
  defp follow(metadata, {:bind_topic_policy, topic, policy_name, _expected}, :ok, now_ms),
    do: elem(Metadata.apply(metadata, {:bind_topic_policy, topic, policy_name}, now_ms), 0)

  # Likewise a delete the log accepted: this cache may hold the topic that had the name before, or a hold since
  # released.
  defp follow(metadata, {:retire_topic, topic, root_seq}, :ok, _now_ms),
    do: Metadata.follow_retire(metadata, topic, root_seq)

  # Likewise a seal the log accepted for the replica set it holds, which this cache may lag.
  defp follow(
         metadata,
         {:seal_blocked_segment, id, expected, _head, _accept, _next, _sizes, _at} = command,
         :ok,
         now_ms
       ) do
    {metadata, _reply} = Metadata.apply(metadata, {:set_segment_replicas, id, expected}, now_ms)
    elem(Metadata.apply(metadata, command, now_ms), 0)
  end

  defp follow(metadata, command, {:error, _reason} = refused, _now_ms) when elem(command, 0) == :register_segment,
    do: refused_registration(refused, metadata)

  defp follow(metadata, command, _reply, now_ms), do: elem(Metadata.apply(metadata, command, now_ms), 0)

  # A group member's commit the log refused: applied to the cache instead, it would meet the cache's own
  # fence, which may lag the log's and take what the log refused, putting a position the group never
  # committed in front of a reader that starts from the checkpoint. Other refusals still reach the cache,
  # where the deterministic apply refuses them again, or does what a lagging cache needs (a seal that lost
  # to an earlier one still seals a segment the cache holds active).
  defp refused_commit?({:commit_offset, _group, _topic, _offsets, _generation}, {:error, _reason}), do: true
  defp refused_commit?(_command, _reply), do: false

  # How long a command may wait for its commit. The broker runs these inside its own loop, so every
  # produce and fetch of the shard waits behind the call. The data path's commands keep ra's default,
  # which the produce path's own timeouts are sized around. An operator's binding has nobody waiting on
  # it but the operator, and must not hold the loop when the topic's vnode has lost quorum or is
  # electing; `Malachi.Policies.bind/3` turns the timeout into an answer. The same holds for every operator
  # command: the purge, the legal hold (`Malachi.LegalHold`) and the topic delete (`Malachi.Topics`).
  #
  # For the binding it is a deadline on the whole command, not ra's timeout: ra follows a redirect with a
  # fresh full timeout (`ra_server_proc:statem_call/3`), so a member that queues the call through an
  # election and then redirects would hold the loop for one timeout per hop.
  @admin_command_deadline_ms 2_000

  # A group's commands (`Malachi.Wire` 32 to 34) are no data path either: a member retries a commit or a
  # join that timed out, and the group coordinator gives up on an opening after 2 s, so the broker must have
  # answered before then, or each retry would queue another command behind the one still waiting.
  @group_command_deadline_ms 1_500

  defp submit(server_id, command) do
    case deadline(command) do
      nil ->
        MetadataServer.command(server_id, command)

      deadline_ms ->
        run_within(fn -> MetadataServer.command(server_id, command, deadline_ms) end, deadline_ms)
    end
  end

  defp deadline({:bind_topic_policy, _topic, _name}), do: @admin_command_deadline_ms
  defp deadline({:bind_topic_policy, _topic, _name, _expected}), do: @admin_command_deadline_ms
  defp deadline({:set_range_starts, _topic, _starts}), do: @admin_command_deadline_ms
  defp deadline({:set_topic_hold, _topic, _request}), do: @admin_command_deadline_ms
  defp deadline({:retire_topic, _topic, _root_seq}), do: @admin_command_deadline_ms

  defp deadline({:seal_blocked_segment, _id, _set, _head, _accept, _next, _sizes, _at}),
    do: @admin_command_deadline_ms

  defp deadline({:open_group, _group, _topic}), do: @group_command_deadline_ms
  defp deadline({:commit_offset, _group, _topic, _offsets, _generation}), do: @group_command_deadline_ms
  defp deadline(_data_path), do: nil

  @doc false
  # Runs `fun` in a monitored, unlinked process and answers what it returned, or `{:error, :timeout}` when
  # it has not returned within `deadline_ms`, or `{:error, {:command_crashed, reason}}`. Public only so the
  # deadline can be tested with a function other than a Raft command.
  #
  # A process still running at the deadline is killed, and the answer is given only after its DOWN
  # arrives. The kill is asynchronous, so the process may still send its result after `Process.exit/2`
  # returns; signals between two processes arrive in the order they were sent, so once the DOWN is here
  # any result it sent is already in this mailbox and is dropped, and nothing reaches the caller's
  # message handlers afterwards. A timed out command is ambiguous the way any Raft timeout is: it may
  # still commit.
  @spec run_within((-> result), pos_integer()) :: result | {:error, :timeout | {:command_crashed, term()}}
        when result: term()
  def run_within(fun, deadline_ms) do
    caller = self()
    tag = make_ref()
    {pid, monitor} = spawn_monitor(fn -> send(caller, {tag, fun.()}) end)

    receive do
      {^tag, result} ->
        Process.demonitor(monitor, [:flush])
        result

      {:DOWN, ^monitor, :process, ^pid, reason} ->
        {:error, {:command_crashed, reason}}
    after
      deadline_ms ->
        Process.exit(pid, :kill)

        receive do
          {:DOWN, ^monitor, :process, ^pid, _reason} -> :ok
        end

        receive do
          {^tag, _late} -> :ok
        after
          0 -> :ok
        end

        {:error, :timeout}
    end
  end

  # Why a refusal is not re-applied here. The cache tracks the replicated state because both apply the
  # same deterministic `Malachi.Metadata.apply/3`, so a command the metadata refuses (an existing topic,
  # an unknown range) leaves both unchanged. The machine version gate is the exception: it runs inside
  # the ra machine only (`Malachi.Cluster.MachineVersion.apply/5`), in front of `Metadata.apply/3`. A
  # command introduced above the group's effective version is refused there while `Metadata.apply/3`
  # would accept it, so re-applying it would put into the cache what the log refused, and a caller
  # that journals the cache change would replay it after the next refresh.

  @doc "The local metadata view, for reads (routing, segment lookup)."
  @spec metadata(t()) :: Metadata.t()
  def metadata(%__MODULE__{cache: cache}), do: cache

  @doc "Re-reads the replicated state into the cache (multi-writer or post-recovery)."
  @spec refresh(t()) :: {:ok, t()} | {:error, term()}
  def refresh(%__MODULE__{} = replicated) do
    case MetadataServer.query(replicated.server_id, &Metadata.as_cache/1) do
      {:ok, cache} -> {:ok, %{replicated | cache: cache}}
      {:error, _reason} = error -> error
    end
  end

  @doc "Stops and deletes the underlying Raft cluster (removing its on-disk state)."
  @spec delete(t()) :: :ok | {:error, term()}
  def delete(%__MODULE__{server_id: server_id}), do: MetadataServer.delete(server_id)
end
