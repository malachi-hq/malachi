defmodule Malachi.Console.Serving do
  @moduledoc """
  Whether this node takes reads and writes now, for the live indicator of both interfaces: named checks, and what each
  one that fails stops.

  | Check | Fails when | Stops |
  |---|---|---|
  | `broker` | the broker did not answer two reads in a row | reads and writes |
  | `metadata_read` | a metadata vnode was never read since the node started, so its topics cannot be served | reads and writes |
  | `control_plane` | the vnode read longest ago was read over 10 seconds ago: its group has no leader, so nothing that needs it can change | writes |
  | `replica_floor` | the nodes alive are too few for a new segment (`Malachi.Broker.below_replica_floor?/2`) | writes |
  | `active_segments` | an active segment this node leads failed in storage here, or most of its replicas are not alive | writes |

  A check whose source did not answer fails: what cannot be found out is not reported as working. The names say nothing
  of any topic, since every role that sees the overview sees them.

  This is not readiness. `GET /ready` answers a load balancer, which must not empty itself when the control plane is out
  and every node still serves; this answers an operator, who wants to know that writes stopped.

  ## What it does not see

  A disk that broke and that nothing has written to yet looks well: a storage failure is found by the write that meets
  it. And with several data plane shards, only the active segments of the first are looked at, as everywhere in the
  console (`Malachi.DataPlaneRouter`).
  """

  alias Malachi.Cluster.ReplicaTracker
  alias Malachi.Metadata

  # The broker reads every vnode once a second. This leaves room for a leader election, and for a pass that waited out
  # its deadline.
  @oldest_read_ms 10_000

  @stop_reads ["broker", "metadata_read"]
  # In the order the interfaces name them: the one that explains the most first.
  @checks @stop_reads ++ ["control_plane", "replica_floor", "active_segments"]

  @typedoc "The name of a check."
  @type check :: String.t()

  @typedoc "What a broker says of itself (`Malachi.BrokerServer.standing/2`), or that it did not answer."
  @type standing :: Malachi.BrokerServer.standing() | :unanswered

  @doc "Every check, in the order they are reported."
  @spec checks() :: [check()]
  def checks, do: @checks

  @doc "The checks that read more than the broker's answer to the overview, which all fail when they cannot be made."
  @spec unread() :: [check()]
  def unread, do: @checks -- ["broker"]

  @doc """
  What the interfaces are told, given the checks that fail.

      iex> Malachi.Console.Serving.judge([])
      %{"reads" => true, "writes" => true, "failing" => []}

      iex> Malachi.Console.Serving.judge(["replica_floor"])
      %{"reads" => true, "writes" => false, "failing" => ["replica_floor"]}

      iex> Malachi.Console.Serving.judge(["control_plane", "broker"])
      %{"reads" => false, "writes" => false, "failing" => ["broker", "control_plane"]}
  """
  @spec judge([check()]) :: %{String.t() => boolean() | [check()]}
  def judge(failing) do
    %{
      "reads" => not Enum.any?(@stop_reads, &(&1 in failing)),
      "writes" => failing == [],
      "failing" => Enum.filter(@checks, &(&1 in failing))
    }
  end

  @doc "The checks the brokers of this node fail, one standing for each data plane shard."
  @spec of_brokers([standing()]) :: [check()]
  def of_brokers(standings), do: standings |> Enum.flat_map(&of_broker/1) |> Enum.uniq()

  defp of_broker(:unanswered), do: ["metadata_read", "control_plane", "replica_floor"]

  defp of_broker(%{metadata: metadata, below_replica_floor: below_floor}),
    do: of_metadata(metadata) ++ if(below_floor, do: ["replica_floor"], else: [])

  defp of_metadata(:local), do: []
  # A vnode that never answered has no leader this node can reach either.
  defp of_metadata(:unread), do: ["metadata_read", "control_plane"]
  defp of_metadata({:read, age_ms}) when age_ms > @oldest_read_ms, do: ["control_plane"]
  defp of_metadata({:read, _age_ms}), do: []

  @doc "The active segments that `local?` says the primary of is on this node: `{primary, segment id, replica set}`."
  @spec led(Metadata.t(), (term() -> boolean())) :: [{term(), term(), [term()]}]
  def led(%Metadata{segments: segments}, local?) do
    for {id, %{state: :active, replica_set: [primary | _] = replicas}} <- segments,
        local?.(primary),
        do: {primary, id, replicas}
  end

  @doc """
  Whether each of the segments `led/2` found can take a write: its copy here is not in `failed`, and most of its
  replicas are on nodes that `alive?` says are alive, which is what acknowledges a write.
  """
  @spec all_writable?([{term(), term(), [term()]}], MapSet.t(), (term() -> boolean())) :: boolean()
  def all_writable?(led, failed, alive?) do
    Enum.all?(led, fn {_primary, id, replicas} ->
      not MapSet.member?(failed, id) and
        Enum.count(replicas, alive?) >= ReplicaTracker.quorum_size(length(replicas))
    end)
  end
end
