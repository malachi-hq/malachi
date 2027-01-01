defmodule Malachi.Cluster.ReplicaIdentity do
  @moduledoc """
  Which process a node's replication server is: a random value it draws when it starts, so a server that restarted
  is told apart from the one before it without comparing clocks.

  A segment's registration carries the identity of its primary (`:opened_by`, `Malachi.Metadata`). While the primary
  still answers with that same identity, it has served the segment since before it existed, and its copy holds every
  acknowledged record (`Malachi.Cluster.BlockedRange`). A server that came back, on the same disk or on an empty one,
  has another identity and proves nothing, whatever its clock says.

  ## How it reaches the registration

  It travels in the SWIM attributes under the reserved atom key `:replica_identity`, beside
  `Malachi.Cluster.Capabilities` and `Malachi.Cluster.Advertised`, and the frontend that opens a segment reads it from
  the attributes it already keeps for placement, so opening one asks nobody anything. A frontend that still holds the
  identity of an earlier process stamps that one, which no running server answers with: the segment is then without
  proof, and a stale view can never make one up.

  The replication server and the membership server start and restart apart, so the identity is announced both ways:
  `announce/3` keeps it on this node, where a membership server that starts later reads it (`announced/1`), and hands
  it to the one that is running.
  """

  alias Malachi.Cluster.MembershipServer

  @key :replica_identity

  @typedoc "A replication server process, by a value no other one has."
  @type t :: <<_::128>>

  @doc "The attribute key the identity travels under."
  @spec key() :: :replica_identity
  def key, do: @key

  @doc "A new identity."
  @spec new() :: t()
  def new, do: :crypto.strong_rand_bytes(16)

  @doc """
  Makes `identity` the one this node announces for its replication server `name`, through the membership server
  `membership` when it is running.
  """
  @spec announce(atom(), t(), GenServer.server()) :: :ok
  def announce(name, identity, membership) do
    :persistent_term.put({__MODULE__, name}, identity)
    MembershipServer.merge_attributes(membership, %{@key => identity})
  end

  @doc "The attributes a membership server starts with for the replication server `name`: `%{}` before it announced."
  @spec announced(atom()) :: map()
  def announced(name) do
    case :persistent_term.get({__MODULE__, name}, nil) do
      nil -> %{}
      identity -> %{@key => identity}
    end
  end

  @doc """
  Keeps the identity `current` carries when `attributes` states none, as `Malachi.Cluster.Advertised.ensure/2` keeps
  the address: replacing a node's attributes at runtime would otherwise erase it.
  """
  @spec ensure(map(), map()) :: map()
  def ensure(attributes, current), do: current |> Map.take([@key]) |> Map.merge(attributes)

  @doc """
  The identity in a member's attributes, or `nil` when it announces none (a node on an older release).

      iex> Malachi.Cluster.ReplicaIdentity.of(%{"rack" => "a"})
      nil
  """
  @spec of(map()) :: t() | nil
  def of(%{@key => <<_::128>> = identity}), do: identity
  def of(_attributes), do: nil
end
