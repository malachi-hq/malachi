defmodule Malachi.ApplicationHealTest do
  @moduledoc """
  The placement settings the application hands the heal coordinators. Healing places a replacement under
  the same settings the broker places a new segment with, so these must come from the same configuration.
  """
  # Changes the application environment, which every test reads.
  use ExUnit.Case, async: false

  alias Malachi.Cluster.ReplicaTracker
  alias Malachi.Metadata

  setup do
    previous =
      Map.new(
        [
          :log_spread_by,
          :log_min_domains,
          :log_nodes,
          :log_replication_factor,
          :heal_max_segments_per_pass,
          :heal_pass_budget_ms
        ],
        &{&1, Application.get_env(:malachi, &1)}
      )

    on_exit(fn ->
      Enum.each(previous, fn
        {key, nil} -> Application.delete_env(:malachi, key)
        {key, value} -> Application.put_env(:malachi, key, value)
      end)
    end)
  end

  defp heal_opts, do: Malachi.Application.heal_opts(fn -> Metadata.new() end, fn -> true end)[:heal_opts]

  test "healing spreads over the configured attribute and reports sets below the configured domains" do
    Application.put_env(:malachi, :log_spread_by, "zone")
    Application.put_env(:malachi, :log_min_domains, 2)

    opts = heal_opts()

    assert opts[:spread_by] == "zone"
    assert opts[:min_domains] == 2
    # The attributes are a function, read by a pass only when it has a segment to heal under a spread.
    assert is_function(opts[:broker_attributes], 0)
  end

  test "with nothing configured, healing has no cluster-wide spread and no domain target" do
    Application.delete_env(:malachi, :log_spread_by)
    Application.delete_env(:malachi, :log_min_domains)

    opts = heal_opts()

    assert opts[:spread_by] == nil
    assert opts[:min_domains] == nil
    assert is_function(opts[:broker_attributes], 0)
  end

  test "a pass is paced by the configured cap and budget, and unpaced when none is configured" do
    Application.put_env(:malachi, :heal_max_segments_per_pass, 32)
    Application.put_env(:malachi, :heal_pass_budget_ms, 1_500)

    assert Keyword.take(heal_opts(), [:max_segments_per_pass, :pass_budget_ms]) == [
             max_segments_per_pass: 32,
             pass_budget_ms: 1_500
           ]

    Application.delete_env(:malachi, :heal_max_segments_per_pass)
    Application.delete_env(:malachi, :heal_pass_budget_ms)

    assert Keyword.take(heal_opts(), [:max_segments_per_pass, :pass_budget_ms]) == [
             max_segments_per_pass: :infinity,
             pass_budget_ms: :infinity
           ]
  end

  describe "the replica floor a pass seals an active segment below" do
    defp floor_for(nodes, replication_factor) do
      Application.put_env(:malachi, :log_nodes, nodes)
      Application.put_env(:malachi, :log_replication_factor, replication_factor)
      Malachi.Application.heal_opts(fn -> Metadata.new() end, fn -> true end)[:replica_floor]
    end

    test "is the ack quorum of the replication factor over the configured brokers, from a factor of three" do
      assert floor_for([:n1@h, :n2@h, :n3@h], 3) == 2
      assert floor_for([:n1@h, :n2@h, :n3@h, :n4@h, :n5@h], 5) == 3
      # capped by the brokers the cluster is configured with, a broker named twice counting once
      assert floor_for([:n1@h, :n2@h, :n2@h], 3) == nil
      assert floor_for([:n1@h, :n2@h, :n3@h], 2) == nil
    end

    test "is the floor the broker refuses below" do
      for {nodes, rf} <- [{[:n1@h, :n2@h, :n3@h], 3}, {[:n1@h, :n2@h, :n3@h, :n4@h], 5}, {[:n1@h], 3}] do
        assert floor_for(nodes, rf) == ReplicaTracker.replica_floor(rf, length(nodes))
      end
    end
  end
end
