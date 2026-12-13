defmodule Malachi.Test.RingFixtures do
  @moduledoc """
  Rings and ring topologies for tests, built from a list of vnodes, so each test states only what it
  varies: the vnodes and their tokens, the seed nodes, the version and the marks.
  """

  alias Malachi.Cluster.HashRing
  alias Malachi.Cluster.RingTopology

  @typedoc "A vnode at a token, with its seed nodes when it names them."
  @type vnode ::
          {HashRing.vnode_id(), non_neg_integer()} | {HashRing.vnode_id(), non_neg_integer(), [node()]}

  @doc """
  A `Malachi.Cluster.HashRing` holding `vnodes` (`{vnode_id, token}` or `{vnode_id, token, nodes}`).
  `ring_opts` go to `Malachi.Cluster.HashRing.new/1`.
  """
  @spec ring([vnode()], keyword()) :: HashRing.t()
  def ring(vnodes, ring_opts \\ []) do
    Enum.reduce(vnodes, HashRing.new(ring_opts), fn vnode, ring ->
      {:ok, ring} = HashRing.add_vnode(ring, elem(vnode, 0), elem(vnode, 1))
      ring
    end)
  end

  @doc """
  A `Malachi.Cluster.RingTopology` over `ring(vnodes)`. A vnode given as `{vnode_id, token, nodes}` is
  seeded on `nodes`; one given as `{vnode_id, token}` on `:nodes` (default `[node()]`).

  Options: `:version` (default 0), `:nodes`, `:placements` (replaces the derived ones as a whole),
  `:formed` (the vnodes the ring marks as formed, default none) and `:ring_opts`.
  """
  @spec topology([vnode()], keyword()) :: RingTopology.t()
  def topology(vnodes, opts \\ []) do
    nodes = Keyword.get(opts, :nodes, [node()])

    placements =
      Keyword.get_lazy(opts, :placements, fn ->
        Map.new(vnodes, fn
          {vnode_id, _token, seed} -> {vnode_id, seed}
          {vnode_id, _token} -> {vnode_id, nodes}
        end)
      end)

    topology = RingTopology.new(ring(vnodes, Keyword.get(opts, :ring_opts, [])), placements)

    topology =
      case Keyword.get(opts, :formed, []) do
        [] -> topology
        formed -> RingTopology.mark_formed(topology, formed)
      end

    %{topology | version: Keyword.get(opts, :version, 0)}
  end
end
