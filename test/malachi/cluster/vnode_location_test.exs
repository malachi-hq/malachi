defmodule Malachi.Cluster.VnodeLocationTest do
  use ExUnit.Case, async: true

  alias Malachi.Cluster.VnodeLocation

  defp resolve(seed, members, alive, self \\ :me@h, leader \\ :undefined) do
    VnodeLocation.resolve(:v0, seed,
      members_fn: fn :v0 -> members end,
      leader_fn: fn :v0 -> leader end,
      alive_fn: fn -> alive end,
      self: self
    )
  end

  defp nodes(location), do: Enum.map(location, fn {:v0, node} -> node end)

  test "ra's members first, then the live seed, then every other live node, then the seed nobody counts alive" do
    location = resolve([:s1@h, :s2@h], [{:v0, :m1@h}], [:s2@h, :x@h, :m1@h])
    assert nodes(location) == [:m1@h, :s2@h, :m1@h, :x@h, :s1@h] |> Enum.uniq()
  end

  test "each node once, every entry addressing the vnode" do
    location = resolve([:a@h, :b@h], [{:v0, :a@h}, {:v0, :b@h}], [:a@h, :b@h])
    assert nodes(location) == [:a@h, :b@h]
    assert Enum.all?(location, &match?({:v0, _}, &1))
  end

  test "the local node comes first in every group after the members" do
    assert nodes(resolve([:a@h, :me@h], [], [:a@h, :me@h])) == [:me@h, :a@h]
    assert nodes(resolve([:gone@h], [], [:a@h, :me@h])) == [:me@h, :a@h, :gone@h]
  end

  test "the leader the leaderboard records comes first among the members" do
    members = [{:v0, :a@h}, {:v0, :me@h}, {:v0, :b@h}]
    assert nodes(resolve([], members, [], :me@h, {:v0, :b@h})) == [:b@h, :a@h, :me@h]
    assert nodes(resolve([], members, [], :me@h, {:v0, :me@h})) == [:me@h, :a@h, :b@h]
  end

  test "with no leader recorded, a local member that may be stranded in pre_vote is asked after the others" do
    members = [{:v0, :me@h}, {:v0, :a@h}, {:v0, :b@h}]
    assert nodes(resolve([:me@h], members, [:me@h, :a@h, :b@h])) == [:a@h, :b@h, :me@h]
  end

  test "a recorded leader that is not among the members leaves ra's order as it is" do
    members = [{:v0, :a@h}, {:v0, :me@h}]
    assert nodes(resolve([], members, [], :me@h, {:v0, :gone@h})) == [:a@h, :me@h]
  end

  test "a vnode the seed does not mention is found through what ra lists and what is alive" do
    assert nodes(resolve([:gone@h], [{:v0, :new@h}], [:new@h, :other@h])) == [:new@h, :other@h, :gone@h]
  end

  test "no leaderboard entry: the live seed, then the other live nodes" do
    assert nodes(resolve([:a@h, :b@h], :undefined, [:b@h, :c@h])) == [:b@h, :c@h, :a@h]
  end

  test "nothing alive and nothing in ra: the seed as it is" do
    assert nodes(resolve([:a@h, :b@h], :undefined, [])) == [:a@h, :b@h]
  end

  test "nothing known at all still answers a location, through this node" do
    assert resolve([], :undefined, []) == [{:v0, :me@h}]
  end

  test "the defaults read ra's leaderboard and the membership table without raising" do
    vnode = :"vl_none_#{System.unique_integer([:positive])}"
    assert [{^vnode, _} | _] = VnodeLocation.resolve(vnode, [:nowhere@h])
  end
end
