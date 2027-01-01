defmodule Malachi.Auth.IsolationMultinodeTest do
  # Whether a member of the user store can tell that it lost the majority, the leader included: cut off with a
  # minority, it goes on taking itself for the leader.
  use ExUnit.Case, async: false

  @moduletag :multinode
  @moduletag timeout: 120_000

  alias Malachi.Auth.UserServer
  alias Malachi.Auth.UserStore
  alias Malachi.Test.RaPeers

  setup do
    RaPeers.ensure_distribution()
    peers = for _ <- 1..3, do: RaPeers.start(nil)

    on_exit(fn ->
      Enum.each(peers, &RaPeers.stop/1)
      Enum.each(peers, &File.rm_rf!(&1.data_dir))
    end)

    nodes = Enum.map(peers, & &1.node)
    for node <- nodes, do: {:ok, _} = :erpc.call(node, :application, :ensure_all_started, [:logger])
    {:ok, _server} = :erpc.call(hd(nodes), UserServer, :start, [UserStore.cluster_name(), nodes])
    {:ok, _members, {_name, leader}} = RaPeers.eventually(fn -> leader(hd(nodes)) end)
    %{leader: leader, followers: nodes -- [leader], peers: peers}
  end

  defp leader(node) do
    case :ra.members({UserStore.cluster_name(), node}) do
      {:ok, _members, {_name, _node}} = found -> found
      _no_leader_yet -> nil
    end
  end

  defp reached?(node), do: :erpc.call(node, UserStore, :majority_reached?, [1_000], 10_000)
  defp stop(ctx, nodes), do: for(peer <- ctx.peers, peer.node in nodes, do: RaPeers.stop(peer))

  test "every member reaches it, one down included, and the leader left alone knows it does not", ctx do
    [follower, other] = ctx.followers
    for node <- [ctx.leader, follower, other], do: assert(RaPeers.eventually(fn -> reached?(node) end))

    stop(ctx, [other])
    for node <- [ctx.leader, follower], do: assert(RaPeers.eventually(fn -> reached?(node) end))

    stop(ctx, [follower])
    refute reached?(ctx.leader)
  end

  test "a follower left alone knows it does not", ctx do
    [follower, other] = ctx.followers
    stop(ctx, [ctx.leader, other])
    refute reached?(follower)
  end
end
