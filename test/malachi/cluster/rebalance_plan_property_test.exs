defmodule Malachi.Cluster.RebalancePlanPropertyTest do
  @moduledoc """
  Property tests for `Malachi.Application.rebalance_plan/2` over random roles: the plan counts only voters
  as placed, never both adds and removes one member, removes every member that is not desired, voter or
  promotable, and applied in full leaves exactly the desired members, every one a voter.
  """
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.Application, as: App

  @node_pool [:a@h, :b@h, :c@h, :d@h, :e@h, :f@h]

  property "add and remove never share a member, and follow the voters and the desired members" do
    check all({current, desired} <- placements(), max_runs: 300) do
      roles_by_id = Map.new(current, fn {vnode_id, _token, roles} -> {vnode_id, roles} end)
      desired_by_id = Map.new(desired, fn {vnode_id, _token, nodes} -> {vnode_id, nodes} end)

      for %{vnode_id: vnode_id, add: add, remove: remove} <- App.rebalance_plan(current, desired) do
        roles = Map.fetch!(roles_by_id, vnode_id)
        wanted = Map.fetch!(desired_by_id, vnode_id)
        voters = for {node, %{membership: :voter}} <- roles, do: node

        assert MapSet.disjoint?(MapSet.new(add), MapSet.new(remove))
        assert MapSet.new(add) == MapSet.difference(MapSet.new(wanted), MapSet.new(voters))
        assert MapSet.new(remove) == MapSet.difference(MapSet.new(Map.keys(roles)), MapSet.new(wanted))
      end
    end
  end

  property "a vnode is left out of the plan exactly when its desired members are already its voters and nothing else" do
    check all({current, desired} <- placements(), max_runs: 300) do
      planned = MapSet.new(App.rebalance_plan(current, desired), & &1.vnode_id)
      desired_by_id = Map.new(desired, fn {vnode_id, _token, nodes} -> {vnode_id, nodes} end)

      for {vnode_id, _token, roles} <- current do
        voters = for {node, %{membership: :voter}} <- roles, do: node

        settled? =
          Enum.sort(voters) == Enum.sort(Map.keys(roles)) and Enum.sort(voters) == Enum.sort(desired_by_id[vnode_id])

        assert MapSet.member?(planned, vnode_id) == not settled?
      end
    end
  end

  property "a plan applied in full, each add promoted, leaves exactly the desired members as voters" do
    check all({current, desired} <- placements(), max_runs: 300) do
      before_plan = Map.new(current, fn {vnode_id, _token, roles} -> {vnode_id, roles} end)

      after_plan =
        current
        |> App.rebalance_plan(desired)
        |> Enum.reduce(before_plan, fn change, acc -> Map.update!(acc, change.vnode_id, &apply_change(&1, change)) end)

      for {vnode_id, _token, wanted} <- desired do
        roles = Map.fetch!(after_plan, vnode_id)
        assert Enum.sort(Map.keys(roles)) == Enum.sort(wanted)
        assert Enum.all?(roles, fn {_node, role} -> role.membership == :voter end)
      end

      assert App.rebalance_plan(Enum.map(desired, fn {id, t, _} -> {id, t, after_plan[id]} end), desired) == []
    end
  end

  # An add promoted, the removes gone.
  defp apply_change(roles, change) do
    roles
    |> Map.merge(Map.new(change.add, &{&1, %{membership: :voter, uid: "U"}}))
    |> Map.drop(change.remove)
  end

  # Up to five vnodes, each with random members (voters or promotable) and a random desired set.
  defp placements do
    gen all(vnodes <- list_of(vnode(), max_length: 5)) do
      vnodes = Enum.with_index(vnodes, fn {roles, wanted}, i -> {:"vn_#{i}", i, roles, wanted} end)

      {Enum.map(vnodes, fn {id, t, roles, _} -> {id, t, roles} end),
       Enum.map(vnodes, fn {id, t, _, w} -> {id, t, w} end)}
    end
  end

  defp vnode do
    gen all(
          members <- nodes(4),
          memberships <- list_of(member_of([:voter, :promotable]), length: length(members)),
          wanted <- nodes(3)
        ) do
      roles =
        members
        |> Enum.zip(memberships)
        |> Map.new(fn {node, membership} -> {node, %{membership: membership, uid: "U"}} end)

      {roles, wanted}
    end
  end

  # A non-empty set of up to `max` distinct nodes. Drawn as a list and deduplicated: a unique list drawn
  # from a pool this small gives up after ten duplicates in a row.
  defp nodes(max), do: map(list_of(member_of(@node_pool), min_length: 1, max_length: max), &Enum.uniq/1)
end
