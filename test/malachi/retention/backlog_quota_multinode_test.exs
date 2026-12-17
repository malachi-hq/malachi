defmodule Malachi.Retention.BacklogQuotaMultinodeTest do
  # The backlog quota across real BEAM nodes: each node judges a topic from its own view of the replicated
  # control plane, so a group that commits through one node is what closes and opens the topic on the others.
  #
  # async: false and tagged, like every test that starts peer nodes.
  use ExUnit.Case, async: false

  @moduletag :multinode
  @moduletag timeout: 120_000

  alias Malachi.BrokerServer
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Retention.BacklogQuota
  alias Malachi.Test.PollingHelper
  alias Malachi.Test.RaPeers
  alias Malachi.Test.StreamCluster

  @broker StreamCluster.broker()

  setup_all do
    RaPeers.ensure_distribution()
  end

  setup do
    StreamCluster.start()
  end

  # What `node` answers an append to the topic, after a pass of its own worker.
  defp judged(node) do
    _backlogs = BacklogQuota.run_now({BacklogQuota, node})
    :erpc.call(node, BacklogQuota, :check, ["events"])
  end

  defp sealed(node, root) do
    for %{state: :sealed} = segment <- Metadata.segments_of_range(StreamCluster.metadata_on(node), root), do: segment
  end

  test "a commit through one node opens the topic on every node that refused it", %{nodes: nodes, root: root} do
    [first, second, third] = nodes

    policy = %{
      consumer_groups: ["billing"],
      backlog_max_bytes: 1,
      retention: %{max_pin_age_ms: 3_600_000, max_pin_bytes: 1_000_000}
    }

    for node <- nodes, do: :ok = :erpc.call(node, StreamCluster, :start_backlog_quota, ["slow-readers", policy])
    :ok = BrokerServer.bind_topic_policy({@broker, first}, "events", "slow-readers")
    {:ok, generation} = BrokerServer.open_group({@broker, first}, "billing", "events")

    for index <- 1..8 do
      record = Record.new("r0#{index}", key: "k")
      {:ok, _placements} = BrokerServer.produce({@broker, first}, "events", [record])
    end

    for node <- nodes do
      PollingHelper.wait_until!(fn -> sealed(node, root) != [] and judged(node) == {:error, :backlog_full} end)
    end

    ends = for segment <- sealed(first, root), do: segment.start_offset + segment.length
    generation = Bitwise.bsl(generation, 32)
    :ok = BrokerServer.commit_offset({@broker, second}, "billing", "events", %{root => {0, Enum.max(ends)}}, generation)

    for node <- [first, third], do: PollingHelper.wait_until!(fn -> judged(node) == :ok end)
  end
end
