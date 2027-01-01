defmodule Malachi.Auth.ClearLockoutMultinodeTest do
  # Clearing a lockout asked of a node that does not lead the replicated store: it plans against the leader's state,
  # not its own replica's, and the account is free on every node.
  use ExUnit.Case, async: false

  @moduletag :multinode
  @moduletag timeout: 120_000

  alias Malachi.Auth.LockoutManager
  alias Malachi.Auth.LockoutServer
  alias Malachi.Console.Mutations.ClearLockout
  alias Malachi.Test.RaPeers

  # The store's name in the application, which `LockoutManager` addresses on its own node.
  @cluster Malachi.LogLockouts
  @config %{max_attempts: 5, base_duration_ms: 300_000, progressive: true}

  setup do
    RaPeers.ensure_distribution()
    peers = for _ <- 1..3, do: RaPeers.start(nil)

    on_exit(fn ->
      Enum.each(peers, &RaPeers.stop/1)
      Enum.each(peers, &File.rm_rf!(&1.data_dir))
    end)

    nodes = Enum.map(peers, & &1.node)
    for node <- nodes, do: {:ok, _} = :erpc.call(node, :application, :ensure_all_started, [:logger])
    {:ok, _server} = :erpc.call(hd(nodes), LockoutServer, :start, [@cluster, nodes])
    {:ok, _members, {_name, leader}} = RaPeers.eventually(fn -> leader(hd(nodes)) end)
    %{leader: leader, followers: nodes -- [leader], peers: peers}
  end

  defp leader(node) do
    case :ra.members({@cluster, node}) do
      {:ok, _members, {_name, _node}} = found -> found
      _no_leader_yet -> nil
    end
  end

  defp locked?(node, username, ip), do: :erpc.call(node, LockoutManager, :locked?, [username, ip]) != :not_locked

  test "asked of a follower, it reads what the leader has and frees the account everywhere", ctx do
    [follower, other] = ctx.followers

    for ip <- ["10.0.0.1", "10.0.0.2"], _ <- 1..5 do
      {:ok, _} = LockoutServer.record_failed_attempt({@cluster, ctx.leader}, {"alice", ip}, @config)
    end

    # Right after the commit: the follower's own replica may not have applied it yet, the plan has it all the same.
    {:ok, request} = ClearLockout.parse(["alice"], %{})
    assert {:ok, plan} = :erpc.call(follower, ClearLockout, :plan, [request])
    assert %{"count" => 2} = plan.expected

    # The same state gives the same `expected` whichever node computes it.
    assert {:ok, %{expected: expected}} = :erpc.call(other, ClearLockout, :plan, [request])
    assert expected == plan.expected

    for node <- [ctx.leader | ctx.followers],
        do: assert(RaPeers.eventually(fn -> locked?(node, "alice", "10.0.0.1") end))

    assert {:ok, %{"cleared" => true, "lockouts_cleared" => 2}} =
             :erpc.call(follower, ClearLockout, :apply, [request, plan, "ops", "id"])

    for node <- [ctx.leader | ctx.followers], ip <- ["10.0.0.1", "10.0.0.2"] do
      assert RaPeers.eventually(fn -> not locked?(node, "alice", ip) end), "#{node} still locks alice out from #{ip}"
    end
  end

  test "without a quorum it is refused, never answered from the replica left", ctx do
    for _ <- 1..5, do: LockoutServer.record_failed_attempt({@cluster, ctx.leader}, {"bob", "10.0.0.1"}, @config)
    [survivor, other] = ctx.followers
    assert RaPeers.eventually(fn -> locked?(survivor, "bob", "10.0.0.1") end)
    for peer <- ctx.peers, peer.node in [ctx.leader, other], do: RaPeers.stop(peer)

    {:ok, request} = ClearLockout.parse(["bob"], %{})

    assert :erpc.call(survivor, ClearLockout, :plan, [request], 30_000) ==
             {:error, {:control_plane_unavailable, :no_quorum}}
  end
end
