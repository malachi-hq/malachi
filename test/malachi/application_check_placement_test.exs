defmodule Malachi.ApplicationCheckPlacementTest do
  # Whether the live brokers can take a new segment under the configured failure domains, which the seal of a blocked
  # range asks before it fences anything.
  #
  # async: false. The placement settings are the node's.
  use ExUnit.Case, async: false

  alias Malachi.Application, as: App
  alias Malachi.Cluster.PolicyStore

  setup do
    keys = [:log_min_domains, :log_placement_policy, :log_spread_by, :log_replication_factor]
    previous = for key <- keys, do: {key, Application.fetch_env(:malachi, key)}

    on_exit(fn ->
      for {key, was} <- previous do
        case was do
          {:ok, value} -> Application.put_env(:malachi, key, value)
          :error -> Application.delete_env(:malachi, key)
        end
      end
    end)

    Application.put_env(:malachi, :log_replication_factor, 3)
    %{live: for(name <- [:a, :b], do: {Malachi.LogReplication, :"#{name}@placement.test"})}
  end

  defp placed_by(min_domains, policy, spread_by) do
    Application.put_env(:malachi, :log_min_domains, min_domains)
    Application.put_env(:malachi, :log_placement_policy, policy)
    Application.put_env(:malachi, :log_spread_by, spread_by)
  end

  test "refuses only under a hard policy the live brokers do not satisfy", %{live: live} do
    placed_by(3, :hard, nil)
    assert App.check_placement(live, nil) == {:error, {:insufficient_domains, 2, 3}}
    placed_by(2, :hard, nil)
    assert App.check_placement(live, nil) == :ok
    placed_by(3, :soft, nil)
    assert App.check_placement(live, nil) == :ok
    placed_by(nil, :hard, nil)
    assert App.check_placement(live, nil) == :ok
  end

  test "counts the domains by the attribute the topic's policy spreads over", %{live: live} do
    # no broker here gossips a rack, so together they are one
    placed_by(2, :hard, "rack")
    assert App.check_placement(live, nil) == {:error, {:insufficient_domains, 1, 2}}

    name = "no-spread-#{System.unique_integer([:positive])}"
    :ok = PolicyStore.define(name, %{spread_by: nil})
    on_exit(fn -> PolicyStore.delete(name) end)
    assert App.check_placement(live, name) == :ok
  end
end
