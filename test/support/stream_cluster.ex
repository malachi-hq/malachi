defmodule Malachi.Test.StreamCluster do
  @moduledoc """
  The cluster the producer stream multinode tests run on (`start/0`), and what a peer node of it needs, as
  named functions a peer can call (`test/support` is on every peer's code path, a closure defined in a
  test module is not): the brokers it counts as live, which a test narrows to fail one or to steer where
  a segment is placed, and the processes a `Malachi.BrokerServer` and a `Malachi.Cluster.HealCoordinator`
  expect beside them.
  """

  alias Malachi.BrokerServer
  alias Malachi.Cluster.PeriodicWorker
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Log.Record
  alias Malachi.Retention.BacklogQuota
  alias Malachi.Test.RaPeers

  @key {__MODULE__, :live}
  @broker :stream_mn_broker
  @repl :stream_mn_repl

  @doc "The name of the broker on every node of the cluster."
  @spec broker() :: atom()
  def broker, do: @broker

  @doc "The name of the replication server on every node of the cluster."
  @spec repl() :: atom()
  def repl, do: @repl

  @doc """
  Starts three peers, each running a replication server and a broker over one replicated control plane
  (replication factor 2 unless `:replication_factor` says otherwise, every peer counting all three as live),
  with segments that ask to roll once they hold three records like `Record.new("r00", key: "k")`, and creates the topic `"events"` with a 4-bit
  keyspace. `:broker` names the brokers as a node of the application does (`Malachi.LogBroker`), for a test of what
  reads them by that name; the functions below use `broker/0`. Must run in the test process: the peers are stopped and their directories removed when the
  test exits. Returns the nodes, the replication servers' references (in the nodes' order), the topic's root
  range and the name of the control plane's Raft group.
  """
  @spec start(keyword()) :: %{
          nodes: [node()],
          refs: [{atom(), node()}],
          root: Malachi.Metadata.range_id(),
          control_plane: atom()
        }
  def start(opts \\ []) do
    peers = Enum.map(1..3, fn _ -> RaPeers.start(nil) end)
    ExUnit.Callbacks.on_exit(fn -> Enum.each(peers, &RaPeers.stop/1) end)
    nodes = Enum.map(peers, & &1.node)
    refs = Enum.map(nodes, &{@repl, &1})
    broker = Keyword.get(opts, :broker, @broker)
    cluster = :"stream_mn_#{System.unique_integer([:positive])}"

    for node <- nodes do
      {:ok, _apps} = :erpc.call(node, :application, :ensure_all_started, [:telemetry])
      :ok = :erpc.call(node, Logger, :configure, [[level: :none]])
      :ok = :erpc.call(node, __MODULE__, :put_live, [refs])
      :ok = :erpc.call(node, __MODULE__, :start_task_supervisor, [])
      ExUnit.Callbacks.on_exit(fn -> File.rm_rf!(directory(node)) end)

      {:ok, _repl} =
        :erpc.call(node, GenServer, :start, [
          ReplicationServer,
          [name: @repl, directory: Path.join(directory(node), "repl")],
          [name: @repl]
        ])
    end

    for node <- nodes do
      broker_opts = [
        brokers: refs,
        replication_factor: Keyword.get(opts, :replication_factor, 2),
        metadata_cluster: cluster,
        metadata_nodes: nodes,
        live_brokers: &__MODULE__.live_brokers/0,
        policy_fun: &__MODULE__.no_policy/1,
        segment_max_bytes: 3 * Record.encoded_size(Record.new("r00", key: "k"))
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

    {:ok, root} = BrokerServer.create_topic({broker, hd(nodes)}, "events", 4)
    %{nodes: nodes, refs: refs, root: root, control_plane: cluster}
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

  @doc "No storage policy: every topic keeps the global defaults."
  @spec no_policy(term()) :: nil
  def no_policy(_name), do: nil

  @doc "Applies a heal command through the broker on this node, as the application wires it."
  @spec apply_heal(term()) :: :ok
  def apply_heal(command), do: BrokerServer.apply_heal(@broker, [command])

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

  @doc "The broker on this node's view of the metadata."
  @spec metadata() :: Malachi.Metadata.t()
  def metadata, do: BrokerServer.metadata(@broker)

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
