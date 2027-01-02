# What scripts/docker-retention-chaos.sh loads into the running nodes of its own cluster, over Erlang distribution
# (`:code.load_binary/3`, from ChaosChecker.Retention), so that no production code exists for a drill only.
#
# It does two things there: it stops one expiry at a chosen point, so the drill can act inside a window that is
# otherwise microseconds wide, and it answers small questions about the node (the segments of a topic as the vnode it
# leads lists them, its segment directories, its retention counters, its clocks).

defmodule ChaosRetentionSeam do
  @moduledoc """
  The part of the retention drill that runs inside a node.

  `arm/3` replaces the `:expire_segment` function of every `Malachi.Cluster.RetentionCoordinator` the node runs. The
  next expiry of a segment of `topic` then stops at one of two points until `release/1`:

    * `:before_control_plane`: the sweep decided to expire the segment and has asked nobody yet;
    * `:before_replicas`: the control plane no longer lists the segment and every replica still holds its bytes. It is
      the first call of the `:delete_replica` seam `Malachi.Retention.Expirer.expire/3` already takes.

  One expiry stops per arming. A node that gains a vnode starts a coordinator with the production function, so the
  drill arms again until an expiry has stopped; an arming already in place is kept. A stop nobody releases ends by
  itself after two minutes, so a drill that died cannot hold a coordinator.
  """

  alias Malachi.BrokerServer
  alias Malachi.Cluster.HashRing
  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Cluster.ReshardPlan
  alias Malachi.Metadata
  alias Malachi.Retention.Expirer

  @points [:before_control_plane, :before_replicas]
  @pause_cap_ms 120_000
  @poll_ms 25

  @type point :: :before_control_plane | :before_replicas
  @type status :: %{
          state: :idle | :armed | :claimed | :paused | :released | :done,
          segment: Metadata.segment_id() | nil,
          replicas: [node()],
          reply: term()
        }

  # --- the stop ---

  @doc """
  Stops the next expiry of a segment of `topic` at `point`. Options, for the tests: `:coordinators`, the coordinators
  to arm (default every one of this node), and `:expire`, `(segment, cause, delete_replica -> reply)`, the expiry with
  that replica seam (default `Malachi.Retention.Expirer.expire/3`, as the node's own).
  """
  @spec arm(String.t(), point(), keyword()) :: {:ok, non_neg_integer()} | {:error, :armed_otherwise}
  def arm(topic, point, opts \\ []) when point in @points do
    ensure_started()

    case Agent.get_and_update(__MODULE__, &arming(&1, topic, point)) do
      :ok ->
        expire = Keyword.get(opts, :expire, &expire_on_node/3)
        pids = Keyword.get_lazy(opts, :coordinators, &coordinators/0)
        {:ok, Enum.count(pids, &install(&1, expire))}

      {:error, _armed_otherwise} = error ->
        error
    end
  end

  defp arming(%{state: :idle} = state, topic, point),
    do: {:ok, %{state | state: :armed, topic: topic, point: point, segment: nil, replicas: [], reply: nil}}

  defp arming(%{topic: topic, point: point} = state, topic, point), do: {:ok, state}
  defp arming(state, _topic, _point), do: {{:error, :armed_otherwise}, state}

  @doc "Where the arming is, with the segment that stopped and what the control plane answered once it went on."
  @spec status() :: status()
  def status do
    case Process.whereis(__MODULE__) do
      nil -> Map.take(new(), [:state, :segment, :replicas, :reply])
      _pid -> Agent.get(__MODULE__, &Map.take(&1, [:state, :segment, :replicas, :reply]))
    end
  end

  @doc """
  Lets the stopped expiry go on, waits up to `timeout_ms` for it to end, and puts every coordinator's own function
  back. Answers the status as it was at the end.
  """
  @spec release(non_neg_integer()) :: status()
  def release(timeout_ms \\ 15_000) do
    if Process.whereis(__MODULE__) do
      Agent.update(__MODULE__, fn state -> if state.state == :paused, do: %{state | state: :released}, else: state end)
      await_done(System.monotonic_time(:millisecond) + timeout_ms)
      ended = status()
      for {pid, original} <- Agent.get(__MODULE__, & &1.originals), do: restore(pid, original)
      Agent.stop(__MODULE__)
      ended
    else
      status()
    end
  end

  defp await_done(deadline) do
    if status().state == :released and System.monotonic_time(:millisecond) < deadline do
      Process.sleep(@poll_ms)
      await_done(deadline)
    end
  end

  # Started without a link: what arms the node is an RPC, and its process ends with the call.
  defp ensure_started do
    case Agent.start(&new/0, name: __MODULE__) do
      {:ok, _pid} -> :ok
      {:error, {:already_started, _pid}} -> :ok
    end
  end

  defp new, do: %{state: :idle, topic: nil, point: nil, segment: nil, replicas: [], reply: nil, originals: %{}}

  # Whether `pid` runs the seam after this call. A coordinator that is stopped, or that ended meanwhile, does not answer.
  # Its own function is kept before it is replaced, and arming twice never takes the seam for it.
  defp install(pid, expire) do
    original = :sys.get_state(pid).expire_segment

    unless seam?(original) do
      Agent.update(__MODULE__, &put_in(&1.originals[pid], original))
      :sys.replace_state(pid, &%{&1 | expire_segment: seam(original, expire)})
    end

    true
  catch
    :exit, _stopped_or_gone -> false
  end

  defp seam(original, expire), do: fn segment, cause -> expire(segment, cause, original, expire) end
  defp seam?(function), do: Function.info(function, :module) == {:module, __MODULE__}

  defp restore(pid, original) do
    :sys.replace_state(pid, fn state -> %{state | expire_segment: original} end)
    :ok
  catch
    :exit, _gone -> :ok
  end

  defp expire(%{id: id, range_id: {topic, _range}} = segment, cause, original, expire) do
    case call_agent(&claim(&1, topic, id, segment.replica_set)) do
      :before_control_plane ->
        pause()
        finish(original.(segment, cause))

      :before_replicas ->
        finish(expire.(segment, cause, &delete_once_released/2))

      :pass ->
        original.(segment, cause)
    end
  end

  defp claim(%{state: :armed, topic: topic, point: point} = state, topic, id, replica_set),
    do: {point, %{state | state: :claimed, segment: id, replicas: Enum.map(replica_set, &replica_node/1)}}

  defp claim(state, _topic, _id, _replica_set), do: {:pass, state}

  # A replica is named with its node, or is a process of it.
  defp replica_node({_name, node}), do: node
  defp replica_node(pid) when is_pid(pid), do: node(pid)
  defp replica_node(other), do: other

  defp delete_once_released(replica, id) do
    if call_agent(&{&1.state, &1}) == :claimed, do: pause()
    ReplicationServer.delete(replica, id)
  end

  # An expiry the control plane refused never reached the replicas: it did not stop, and the next one may.
  defp finish(reply) do
    call_agent(fn
      %{state: :claimed} = state -> {:ok, %{state | state: :armed, segment: nil, replicas: []}}
      state -> {:ok, %{state | state: :done, reply: reply}}
    end)

    reply
  end

  defp pause do
    call_agent(&{:ok, %{&1 | state: :paused}})
    wait_released(System.monotonic_time(:millisecond) + @pause_cap_ms)
  end

  defp wait_released(deadline) do
    if call_agent(&{&1.state, &1}) == :paused and System.monotonic_time(:millisecond) < deadline do
      Process.sleep(@poll_ms)
      wait_released(deadline)
    end
  end

  # The coordinator must go on whatever became of the arming: with nobody to ask, nothing is stopped.
  defp call_agent(fun) do
    Agent.get_and_update(__MODULE__, fun)
  catch
    :exit, _gone -> :pass
  end

  defp expire_on_node(segment, cause, delete_replica),
    do: Expirer.expire(segment, Malachi.LogBroker, cause: cause, delete_replica: delete_replica)

  # The node-wide coordinator of an unsharded control plane, or one per vnode this node leads.
  defp coordinators do
    case Process.whereis(Malachi.LogRetention) do
      nil -> for(pid <- children(Malachi.LogVnodeCoordinatorSupervisor), child <- retention_of(pid), do: child)
      pid -> [pid]
    end
  end

  defp children(supervisor), do: for({_id, pid, _type, _modules} <- which(supervisor), is_pid(pid), do: pid)

  defp retention_of(supervisor),
    do: for({Malachi.LogRetention, pid, _type, _modules} <- which(supervisor), is_pid(pid), do: pid)

  defp which(supervisor) do
    Supervisor.which_children(supervisor)
  catch
    :exit, _gone -> []
  end

  # --- what the node says ---

  @doc """
  The segments of each of `topics` held by a vnode this node leads, as that vnode lists them now: only what the drill
  judges by, with the vnode. A topic no vnode led here holds is left out, so the nodes' answers together name each
  topic once, twice while it moves between vnodes, or not at all while its vnode elects a leader. `vnodes` is for the
  tests.
  """
  @spec snapshot([String.t()], [atom()] | nil) :: [map()]
  def snapshot(topics, vnodes \\ nil) do
    for vnode <- vnodes || led_vnodes(),
        {:ok, found} <- [MetadataServer.query({vnode, node()}, &project(&1, topics))],
        topic <- found,
        do: Map.put(topic, :vnode, vnode)
  end

  @doc "The topics among `topics` that `metadata` holds, each with its segments and its ranges' logical starts."
  @spec project(Metadata.t(), [String.t()]) :: [map()]
  def project(%Metadata{} = metadata, topics) do
    for topic <- topics, is_map_key(metadata.topics, topic) do
      ranges = Metadata.ranges_of_topic(metadata, topic)

      segments =
        for range <- ranges, segment <- Metadata.segments_of_range(metadata, range.id) do
          {{^topic, range_seq}, seq} = segment.id

          %{
            range: range_seq,
            seq: seq,
            state: segment.state,
            start: segment.start_offset,
            length: segment.length,
            sealed_at: segment.sealed_at
          }
        end

      starts = Map.new(ranges, fn %{id: {_topic, seq}} = range -> {seq, Metadata.logical_start(range)} end)
      %{topic: topic, starts: starts, segments: Enum.sort_by(segments, &{&1.range, &1.start, &1.seq})}
    end
  end

  defp led_vnodes do
    case Malachi.Application.current_vnodes() do
      {:ok, [_ | _] = vnodes} -> Malachi.Application.leading_vnodes(vnodes)
      _unsharded_or_unreadable -> Enum.filter([Application.get_env(:malachi, :log_cluster)], &leads?/1)
    end
  end

  defp leads?(nil), do: false
  defp leads?(cluster), do: MetadataServer.leader?({cluster, node()})

  @doc """
  The topics among `topics` that growing the ring to `count` vnodes gives to another vnode, by the plan the reshard
  itself follows, so the drill can load one the reshard is sure to move.
  """
  @spec moved_by([String.t()], pos_integer(), HashRing.t() | nil) :: [String.t()]
  def moved_by(topics, count, ring \\ nil) do
    ring = ring || Malachi.Application.current_ring()
    {:ok, steps} = ReshardPlan.plan(ring, count)

    grown =
      Enum.reduce(steps, ring, fn step, ring ->
        {:ok, ring} = HashRing.add_vnode(ring, step.new_vnode_id, step.token)
        ring
      end)

    Enum.filter(topics, &(HashRing.route(ring, &1) != HashRing.route(grown, &1)))
  end

  @doc "The names under this node's data directory."
  @spec directories() :: [String.t()]
  def directories do
    case File.ls(Malachi.Application.log_data_dir()) do
      {:ok, names} -> Enum.sort(names)
      {:error, _reason} -> []
    end
  end

  @doc "This node's retention counters since it started, over every topic."
  @spec counters() :: %{atom() => non_neg_integer()}
  def counters do
    snapshot = Malachi.Metrics.retention_snapshot()

    %{
      expired: sum(snapshot.expired, :segments),
      orphans_left: sum(snapshot.orphans_left, :directories),
      orphans_removed: snapshot.orphans_removed,
      skips: sum(snapshot.skips, :events),
      offsets_skipped: sum(snapshot.skips, :offsets),
      refused: snapshot.failures |> Map.values() |> Enum.sum()
    }
  end

  defp sum(rows, key), do: rows |> Enum.map(&Map.fetch!(&1, key)) |> Enum.sum()

  @doc "This node's clocks, in ms, and the change time the file system gives a file it writes now."
  @spec clocks() :: %{system: integer(), os: integer(), monotonic: integer(), file: integer()}
  def clocks do
    path = Path.join(System.tmp_dir!(), "chaos-clock-#{System.unique_integer([:positive])}")
    File.write!(path, "")
    %File.Stat{ctime: ctime} = File.stat!(path, time: :posix)
    File.rm!(path)

    %{
      system: System.system_time(:millisecond),
      os: :os.system_time(:millisecond),
      monotonic: System.monotonic_time(:millisecond),
      file: ctime * 1_000
    }
  end

  @doc """
  Registers the first segment of `topic` without writing to it, as a producer stream does when it opens: the stream
  ends with this call, and the segment stays the range's write head until something seals it.
  """
  @spec open_head(String.t(), GenServer.server()) :: :ok | {:error, term()}
  def open_head(topic, broker \\ Malachi.LogBroker) do
    case BrokerServer.open_stream(broker, {topic, 0}) do
      {:ok, _token, _segment, _broker} -> :ok
      # placed on another node, which is where it was registered
      {:moved, :elsewhere, _targets} -> :ok
      {:moved, reason, _targets} -> {:error, reason}
      {:error, _reason} = error -> error
    end
  end
end
