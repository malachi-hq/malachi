defmodule Malachi.Cluster.ServingRole do
  @moduledoc """
  What a node joining a running cluster advertises, in its membership attributes, while it waits at the serving
  gate (`Malachi.Cluster.ServingGate`), so the other brokers use it as soon as it is safe to, and route clients to
  it only once it serves.

  Two attributes, each `false` only on such a node, and only until the gate moves it on:

    * `replica_target`: whether other brokers may place a replica on it, and the heal backfill a copy to it. Set
      once the node registers the ring and the metadata (or, sharded, the lease) stores: from then on a restart
      finds the stores that own the segment directories it holds, and the data directory check passes
      (`Malachi.Storage.DataDirGuard`). Before that, a replica would be a directory no store of this node knows,
      and a restart would refuse to start over it.
    * `serving`: whether it takes clients. A new segment's primary, the head of its replica set, is where
      producers are routed (`Malachi.Routing.topic_routes/2`), so it is chosen among serving brokers only
      (`Malachi.Cluster.Placement.lead_with/3`), and the cluster state clients route by lists serving brokers
      only (`Malachi.Routing.cluster_state/2`).

  An attribute that is absent counts as `true`: a node that never waited, or one on an older build, advertises
  neither, and serves as it always did. So the stages are `:waiting` (neither), `:target` (a replica target that
  does not serve yet) and `:serving` (both).

  The stage is kept in a `:persistent_term`, read by `Malachi.Application.membership_attributes/0` each time the
  membership server starts, so a restart of that server advertises the stage the node is at. It changes at most
  twice per boot.
  """

  alias Malachi.Cluster.MembershipServer

  @serving :serving
  @target :replica_target
  @key {__MODULE__, :attributes}

  @type stage :: :waiting | :target | :serving

  @doc """
  Whether a member with `attributes` takes clients (absent counts as yes).

  ## Examples

      iex> Malachi.Cluster.ServingRole.serving?(%{})
      true
      iex> Malachi.Cluster.ServingRole.serving?(Malachi.Cluster.ServingRole.attributes(:target))
      false
  """
  @spec serving?(map()) :: boolean()
  def serving?(attributes), do: Map.get(attributes, @serving) != false

  @doc """
  Whether other brokers may place a replica on a member with `attributes` (absent counts as yes).

  ## Examples

      iex> Malachi.Cluster.ServingRole.replica_target?(%{})
      true
      iex> Malachi.Cluster.ServingRole.replica_target?(Malachi.Cluster.ServingRole.attributes(:waiting))
      false
      iex> Malachi.Cluster.ServingRole.replica_target?(Malachi.Cluster.ServingRole.attributes(:target))
      true
  """
  @spec replica_target?(map()) :: boolean()
  def replica_target?(attributes), do: Map.get(attributes, @target) != false

  @doc "The attributes a node at `stage` advertises."
  @spec attributes(stage()) :: map()
  def attributes(:waiting), do: %{@serving => false, @target => false}
  def attributes(:target), do: %{@serving => false, @target => true}
  def attributes(:serving), do: %{@serving => true, @target => true}

  @doc "The attributes this node advertises now: `%{}` on a node that never waited at the gate."
  @spec current() :: map()
  def current, do: :persistent_term.get(@key, %{})

  @doc "Keeps `stage` as this node's, for the next start of its membership server, and changes nothing else."
  @spec put(stage()) :: :ok
  def put(stage) do
    attributes = attributes(stage)
    if current() != attributes, do: :persistent_term.put(@key, attributes)
    :ok
  end

  @doc """
  Moves this node to `stage`: kept for the next start of the membership server (`put/1`), and merged into what
  the running one gossips (`Malachi.Cluster.MembershipServer.merge_attributes/2`, a cast: a server that is not
  running reads the stage when it starts).
  """
  @spec advertise(stage(), GenServer.server()) :: :ok
  def advertise(stage, membership \\ Malachi.LogMembership) do
    :ok = put(stage)
    MembershipServer.merge_attributes(membership, attributes(stage))
  end
end
