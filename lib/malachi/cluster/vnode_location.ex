defmodule Malachi.Cluster.VnodeLocation do
  @moduledoc """
  How this node reaches a vnode's `ra` cluster, resolved on every call from what is live, never read from
  the ring alone.

  A vnode's ring placement is its **seed**: the nodes it was first formed on (see
  `Malachi.Cluster.RingTopology`). A rebalance, the repair of counted members and the orphan sweeper all
  change the vnode's membership in `ra` without republishing the ring, so after the first of them the
  seed can name nodes that host nothing and miss the ones that do. Addressing a vnode by its seed alone
  is what left a vnode unreachable once every seed node had left its group.

  `resolve/3` orders the nodes to try, each one once:

    1. the members `ra` itself lists for the vnode on this node (`:ra_leaderboard`, a local ETS read),
       which is the authority whenever this node hosts a member;
    2. the seed nodes that are alive in the membership view;
    3. every other alive node, so a vnode moved entirely off its seed is still found from a node that
       hosts nothing of it;
    4. last, the seed nodes the view does not count alive, so a view that has not converged yet (a cold
       restart) still tries them.

  The local node comes first within the first group that holds it, since it answers whenever this node
  does. A member `ra` lists but that was removed while its node was down can come back in pre_vote and
  answer no leader; the next node is then asked, and a node that hosts nothing finds it once the orphan
  sweeper removed that member. The seed only orders the attempts: it never decides who is a member.

  Pure given its two seams, `:members_fn` (the leaderboard lookup) and `:alive_fn` (the alive nodes, from
  `Malachi.Cluster.MembershipServer.alive_nodes_local/1`), so the order is testable without `ra`.
  """

  alias Malachi.Cluster.MembershipServer
  alias Malachi.Cluster.RaCluster

  @membership Malachi.LogMembership

  @doc """
  The `t:Malachi.Cluster.RaCluster.location/0` to try for `vnode_id`, whose seed is `seed_nodes`.

  ## Options
    * `:members_fn` - `(vnode_id -> [server_id] | :undefined)`, default `:ra_leaderboard.lookup_members/1`.
    * `:alive_fn` - `(-> [node()])`, default the alive nodes of the local membership view.
    * `:self` - this node, default `node()`.
  """
  @spec resolve(atom(), [node()], keyword()) :: RaCluster.location()
  def resolve(vnode_id, seed_nodes, opts \\ []) do
    members_fn = Keyword.get(opts, :members_fn, &:ra_leaderboard.lookup_members/1)
    alive_fn = Keyword.get(opts, :alive_fn, fn -> MembershipServer.alive_nodes_local(@membership) end)
    self = Keyword.get(opts, :self, node())

    members = member_nodes(members_fn.(vnode_id))
    alive = alive_fn.()
    alive_set = MapSet.new(alive)
    {live_seed, dead_seed} = Enum.split_with(seed_nodes, &MapSet.member?(alive_set, &1))

    [members, live_seed, Enum.sort(alive), dead_seed]
    |> Enum.map(&local_first(&1, self))
    |> Enum.concat()
    |> Enum.uniq()
    |> case do
      [] -> [{vnode_id, self}]
      nodes -> Enum.map(nodes, &{vnode_id, &1})
    end
  end

  # `ra` writes the leaderboard with the members' server ids; anything else (no entry, a table that does
  # not exist yet) lists nothing.
  defp member_nodes(members) when is_list(members), do: for({_name, node} <- members, is_atom(node), do: node)
  defp member_nodes(_undefined), do: []

  defp local_first(nodes, self) do
    if self in nodes, do: [self | List.delete(nodes, self)], else: nodes
  end
end
