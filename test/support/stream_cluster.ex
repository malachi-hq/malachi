defmodule Malachi.Test.StreamCluster do
  @moduledoc """
  The cluster the producer stream multinode tests run on (`start/0`), and what a peer node of it needs, as
  named functions a peer can call (`test/support` is on every peer's code path, a closure defined in a
  test module is not): the brokers it counts as live, which a test narrows to fail one or to steer where
  a segment is placed, and the processes a `Malachi.BrokerServer` and a `Malachi.Cluster.HealCoordinator`
  expect beside them.
  """

  alias Malachi.BrokerServer
  alias Malachi.Cluster.HashRing
  alias Malachi.Cluster.HealCoordinator
  alias Malachi.Cluster.LeaseReconciler
  alias Malachi.Cluster.PeriodicWorker
  alias Malachi.Cluster.ReplicatedDSRSM
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Cluster.RingTopology
  alias Malachi.Log.Record
  alias Malachi.Retention.BacklogQuota
  alias Malachi.Retention.Orphans
  alias Malachi.Retention.OrphanSweeper
  alias Malachi.Storage.FormatMarker
  alias Malachi.Test.RaPeers

  @key {__MODULE__, :live}
  @broker_key {__MODULE__, :broker}
  @broker :stream_mn_broker
  @repl :stream_mn_repl

  @doc "The name of the broker on every node of the cluster."
  @spec broker() :: atom()
  def broker, do: @broker

  @doc "The name of the replication server on every node of the cluster."
  @spec repl() :: atom()
  def repl, do: @repl

  @doc """
  Starts three peers (`:nodes` says how many), each running a replication server and a broker over one replicated
  control plane (replication factor 2 unless `:replication_factor` says otherwise, every peer counting all of them as
  live), with segments that ask to roll once they hold three records like `Record.new("r00", key: "k")`
  (`:segment_max_bytes` for another size), and creates the topic `"events"` with a 4-bit keyspace. `:broker` names the brokers as a node of the application does (`Malachi.LogBroker`), for a test of what
  reads them by that name; the functions below use `broker/0`. Must run in the test process: the peers are stopped and their directories removed when the
  test exits. Returns the nodes, their peers for `Malachi.Test.RaPeers.restart/3`, the replication servers'
  references (both in the nodes' order), the topic's root range and the name of the control plane's Raft group.
  """
  @spec start(keyword()) :: %{
          nodes: [node()],
          peers: [RaPeers.t()],
          refs: [{atom(), node()}],
          root: Malachi.Metadata.range_id(),
          control_plane: atom()
        }
  def start(opts \\ []) do
    peers = Enum.map(1..Keyword.get(opts, :nodes, 3), fn _ -> RaPeers.start(nil) end)
    nodes = Enum.map(peers, & &1.node)

    # One callback, in this order: a peer still running writes into the directory being removed.
    ExUnit.Callbacks.on_exit(fn ->
      Enum.each(peers, &RaPeers.stop/1)
      Enum.each(nodes, &File.rm_rf!(directory(&1)))
    end)

    refs = Enum.map(nodes, &{@repl, &1})
    broker = Keyword.get(opts, :broker, @broker)
    cluster = :"stream_mn_#{System.unique_integer([:positive])}"

    for node <- nodes do
      {:ok, _apps} = :erpc.call(node, :application, :ensure_all_started, [:telemetry])
      :ok = :erpc.call(node, Logger, :configure, [[level: :none]])
      # what each node answers the one that forms the control plane (`Malachi.Cluster.ControlPlaneGrowth.agreement/2`)
      :ok = :erpc.call(node, Application, :put_env, [:malachi, :log_nodes, nodes])
      :ok = :erpc.call(node, __MODULE__, :put_live, [refs])
      :ok = :erpc.call(node, :persistent_term, :put, [@broker_key, broker])
      :ok = :erpc.call(node, __MODULE__, :start_task_supervisor, [])
      :ok = start_replication(node)
    end

    # Together, as the nodes of a cluster start: one of them forms the control plane and the others wait for it.
    start_broker = fn node ->
      broker_opts = [
        brokers: refs,
        replication_factor: Keyword.get(opts, :replication_factor, 2),
        metadata_cluster: cluster,
        metadata_nodes: nodes,
        live_brokers: &__MODULE__.live_brokers/0,
        policy_fun: &__MODULE__.no_policy/1,
        policy_reader: &__MODULE__.read_no_policy/1,
        segment_max_bytes: Keyword.get(opts, :segment_max_bytes, 3 * Record.encoded_size(Record.new("r00", key: "k")))
      ]

      {:ok, _broker} =
        :erpc.call(
          node,
          GenServer,
          :start,
          [BrokerServer, {Path.join(directory(node), "broker"), broker_opts}, [name: broker]],
          30_000
        )
    end

    nodes |> Enum.map(&Task.async(fn -> start_broker.(&1) end)) |> Task.await_many(60_000)

    {:ok, root} = BrokerServer.create_topic({broker, hd(nodes)}, "events", 4)
    %{nodes: nodes, peers: peers, refs: refs, root: root, control_plane: cluster}
  end

  @doc "Starts, unlinked, the replication server of `node` over its directory, which may hold what an earlier one stored."
  @spec start_replication(node()) :: :ok
  def start_replication(node) do
    opts = [name: @repl, directory: replication_directory(node)]
    {:ok, _pid} = :erpc.call(node, GenServer, :start, [ReplicationServer, opts, [name: @repl]])
    :ok
  end

  @doc "Where the replication server of `node` keeps its copies. Every node of the cluster is on this host."
  @spec replication_directory(node()) :: Path.t()
  def replication_directory(node), do: Path.join(directory(node), "repl")

  @doc "Starts, unlinked, the audit log on this node, which an administrative act does not go without."
  @spec start_audit_log() :: :ok
  def start_audit_log do
    {:ok, _pid} = GenServer.start(Malachi.AuditLog, [], name: Malachi.AuditLog)
    :ok
  end

  @doc """
  Starts, unlinked, what answers the console's reads on this node (`Malachi.Application.console_read_children/0`),
  as every node of the application runs it.
  """
  @spec start_console_reads() :: :ok
  def start_console_reads do
    {:ok, pid} = Supervisor.start_link(Malachi.Application.console_read_children(), strategy: :one_for_one)
    Process.unlink(pid)
    :ok
  end

  @doc """
  Whether the consumer group lag worker of this node would measure now, and the metadata it would measure by, as
  the application wires it over the unsharded control plane `cluster`.
  """
  @spec lag_source(atom()) :: {boolean(), {:ok, [Malachi.Metadata.lag_view()]} | {:error, term()}}
  def lag_source(cluster) do
    %{start: {_module, :start_link, [opts]}} =
      cluster |> Malachi.Application.coordinator_children(nil) |> Enum.find(&match?(%{id: Malachi.LogGroupLag}, &1))

    {opts[:leader?].(), PeriodicWorker.ask(opts[:views])}
  end

  defp directory(node), do: Path.join(System.tmp_dir!(), "stream_mn_#{node}")

  @doc "Sets the brokers this node counts as live."
  @spec put_live([term()]) :: :ok
  def put_live(brokers), do: :persistent_term.put(@key, brokers)

  @doc "The brokers this node counts as live."
  @spec live_brokers() :: [term()]
  def live_brokers, do: :persistent_term.get(@key, [])

  @doc "Starts, unlinked, the task supervisor a broker's reconcile runs under."
  @spec start_task_supervisor() :: :ok
  def start_task_supervisor do
    {:ok, pid} = Task.Supervisor.start_link(name: Malachi.TaskSupervisor)
    Process.unlink(pid)
    :ok
  end

  @doc """
  Gives this node what the cluster's flags need: a data directory with its format marker, as every boot has, and the
  reconciler the application runs (`Malachi.Application.cluster_flags_child/1`), which adopts the flags `nodes`
  replicate and joins the store if it has to. Unlinked, and passing every half second.
  """
  @spec start_flag_reconciler([node()]) :: :ok
  def start_flag_reconciler(nodes) do
    directory = data_directory(node())
    Application.put_env(:malachi, :log_data_dir, directory)
    :ok = FormatMarker.enforce(directory)
    %{start: {LeaseReconciler, :start_link, [opts]}} = Malachi.Application.cluster_flags_child(nodes)
    {name, opts} = Keyword.pop!(opts, :name)
    {:ok, _pid} = GenServer.start(LeaseReconciler, Keyword.put(opts, :interval, 500), name: name)
    :ok
  end

  @doc "Where `node` keeps its format marker."
  @spec data_directory(node()) :: Path.t()
  def data_directory(node), do: Path.join(directory(node), "data")

  @doc "No storage policy: every topic keeps the global defaults."
  @spec no_policy(term()) :: {:ok, nil}
  def no_policy(_name), do: {:ok, nil}

  @doc "The same, as the broker reads a topic's default TTL: these nodes run no policy store to ask."
  @spec read_no_policy(term()) :: {:ok, nil}
  def read_no_policy(_name), do: {:ok, nil}

  @doc "Applies a heal command through the broker on this node, as the application wires it."
  @spec apply_heal(term()) :: :ok
  def apply_heal(command), do: BrokerServer.apply_heal(broker_here(), [command])

  @doc """
  Kills the replication server leading `segment` of the cluster `start/1` returned, takes it out of what every node
  counts as live, and runs a heal pass on a survivor: `{failed_node, healer}`. The survivor goes on healing every
  second, as a node of the application does every five: a broker counts the failed node as live until its next refresh,
  and a segment it places there meanwhile is one only a later pass can close.
  """
  @spec fail_primary(%{nodes: [node()], refs: [{atom(), node()}]}, Malachi.Metadata.segment_meta()) :: {node(), node()}
  def fail_primary(%{nodes: nodes, refs: refs}, segment) do
    {@repl, primary_node} = hd(segment.replica_set)
    survivors = Enum.reject(refs, &(&1 == {@repl, primary_node}))

    :erpc.call(primary_node, Process, :exit, [:erpc.call(primary_node, Process, :whereis, [@repl]), :kill])
    for node <- nodes, do: :ok = :erpc.call(node, __MODULE__, :put_live, [survivors])

    {@repl, healer} = hd(survivors)

    coordinator_opts = [
      live_brokers: &__MODULE__.live_brokers/0,
      metadata_source: &__MODULE__.metadata/0,
      apply_command: &__MODULE__.apply_heal/1,
      replication_factor: 2,
      interval: 1_000,
      probe_timeout: 2_000
    ]

    {:ok, coordinator} = :erpc.call(healer, GenServer, :start, [HealCoordinator, coordinator_opts])
    _report = HealCoordinator.heal_now(coordinator)
    {primary_node, healer}
  end

  # The name the cluster was started with (`:broker`).
  defp broker_here, do: :persistent_term.get(@broker_key, @broker)

  @doc """
  Starts, unlinked, a backlog quota worker on this node, as the application runs one on each, measuring the
  topics bound to the policy `policy_name` through this node's own broker. It passes only when asked to.
  """
  @spec start_backlog_quota(String.t(), Malachi.Cluster.Policy.t()) :: :ok
  def start_backlog_quota(policy_name, policy) do
    {:ok, _pid} =
      GenServer.start(
        BacklogQuota,
        [
          interval: 3_600_000,
          policies: fn -> {:ok, %{policy_name => policy}} end,
          views: &BrokerServer.backlog_views(@broker, &1)
        ],
        name: BacklogQuota
      )

    :ok
  end

  @doc """
  Starts, unlinked, the orphan sweeper of this node over its replication server's copies, asking the vnode
  `control_plane` of `nodes` which segments exist, as the application wires it. It sweeps only when asked to, by a clock
  that makes every directory old enough.
  """
  @spec start_orphan_sweeper(atom(), [node()]) :: :ok
  def start_orphan_sweeper(control_plane, nodes) do
    {:ok, ring} = HashRing.add_vnode(HashRing.new(), control_plane, 0)
    topology = RingTopology.new(ring, %{control_plane => nodes})

    opts = [
      authority: &Orphans.explain(&1, fn ids -> ReplicatedDSRSM.known_segments(topology, ids, 5_000) end),
      local_ref: {@repl, node()},
      directory: replication_directory(node()),
      interval: 3_600_000,
      clock: fn -> System.system_time(:millisecond) + 700_000 end,
      on_result: fn _result -> :ok end
    ]

    {:ok, _pid} = GenServer.start(OrphanSweeper, opts, name: OrphanSweeper)
    :ok
  end

  @doc "The broker on this node's view of the metadata."
  @spec metadata() :: Malachi.Metadata.t()
  def metadata, do: BrokerServer.metadata(broker_here())

  @doc "The broker on `node`'s view of the metadata."
  @spec metadata_on(node()) :: Malachi.Metadata.t()
  def metadata_on(node), do: BrokerServer.metadata({@broker, node})

  @doc """
  Sets the replication factor the broker on this node places new segments with, as a node of a release with
  another rule would. Run on the node (`:erpc`), since a closure defined in a test module is not on a peer's
  code path.
  """
  @spec set_replication_factor(pos_integer()) :: :ok
  def set_replication_factor(replication_factor) do
    _state = :sys.replace_state(@broker, &put_in(&1.broker.replication_factor, replication_factor))
    :ok
  end
end
