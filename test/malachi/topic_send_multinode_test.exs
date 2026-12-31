defmodule Malachi.TopicSendMultinodeTest do
  @moduledoc """
  A record sent by hand from any node of a cluster: it is appended by the broker that leads its range, whichever node
  was asked, so it is there to be read at once; a range that has just split, rolled or changed its leader takes it once;
  and a leader lost with the append in hand leaves the outcome unknown, and nobody sends it again.
  """
  use ExUnit.Case, async: false

  @moduletag :multinode
  @moduletag timeout: 180_000

  alias Malachi.BrokerServer
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.RecordScan.Nodes
  alias Malachi.Test.PollingHelper
  alias Malachi.Test.RaPeers
  alias Malachi.Test.ReadBack
  alias Malachi.Test.StreamCluster
  alias Malachi.TopicSend

  @broker Malachi.LogBroker

  setup_all do
    RaPeers.ensure_distribution()
  end

  setup do
    ctx = StreamCluster.start(broker: @broker)
    # What the application sets, so a node reads the routes from the control plane as it does in production.
    for node <- ctx.nodes,
        do: :ok = :erpc.call(node, Application, :put_env, [:malachi, :log_cluster, ctx.control_plane])

    ctx
  end

  defp send_from(node, value, key \\ "k"),
    do: :erpc.call(node, TopicSend, :send, ["ana", "events", 0, Record.new(value, key: key)], 30_000)

  defp values(node), do: ReadBack.values({@broker, node}, "events")

  # The node that leads the range `key` is in, as the control plane has it.
  defp leader(ctx, key \\ "k") do
    {:ok, route} = :erpc.call(hd(ctx.nodes), TopicSend, :inspect, ["events", Record.new("", key: key)])
    route.node
  end

  test "every node stores through the leader, and the record is there to read at once", ctx do
    {:ok, %{range: %{id: root}}} = send_from(hd(ctx.nodes), "first")
    assert root == ctx.root

    for {node, index} <- Enum.with_index(ctx.nodes ++ ctx.nodes ++ ctx.nodes) do
      assert {:ok, %{range: %{id: ^root}, offset: offset}} = send_from(node, "r#{index}")
      assert {:ok, [%{value: value} | _]} = BrokerServer.read({@broker, leader(ctx)}, root, offset, 1)
      assert value == "r#{index}"
    end

    # rolled every few records on the way, and still each once and in order
    # (a node that does not lead the range hears of a roll with its next read of the metadata)
    rolled? = fn -> ctx.nodes |> hd() |> metadata() |> Metadata.segments_of_range(root) |> length() > 1 end
    :ok = PollingHelper.wait_until!(rolled?, timeout: 10_000)
    assert values(leader(ctx)) == ["first" | for(index <- 0..8, do: "r#{index}")]
  end

  test "a record sent right after another node split the range goes to the child that owns its key", ctx do
    [one, two, three] = ctx.nodes
    {:ok, _stored} = send_from(one, "before")
    {:ok, left, right} = split(ctx, [two, one, three])

    ranges =
      for index <- 1..12 do
        assert {:ok, %{range: range}} = send_from(three, "r#{index}", "k#{index}")
        range.id
      end

    assert ranges |> Enum.uniq() |> Enum.sort() == Enum.sort([left, right])
    :ok = PollingHelper.wait_until!(fn -> length(List.wrap(values(three))) == 13 end, timeout: 10_000)
    assert Enum.sort(values(three)) == Enum.sort(["before" | for(index <- 1..12, do: "r#{index}")])
  end

  test "a range whose leader was replaced takes the record once, from the new one", ctx do
    {:ok, _stored} = send_from(hd(ctx.nodes), "before")
    segment = active_segment(ctx)
    {failed, healer} = StreamCluster.fail_primary(ctx, segment)

    # A record sent while the lost segment is still active, or while a survivor's broker may still place the next one
    # on the failed node, is not known to be stored, and sending it again could store it twice. So the failover comes
    # first.
    survivors = Enum.reject(ctx.refs, fn {_name, node} -> node == failed end)

    for {_name, node} <- survivors do
      :ok =
        PollingHelper.wait_until!(
          fn -> Enum.sort(:sys.get_state({@broker, node}).broker.brokers) == Enum.sort(survivors) end,
          timeout: 10_000
        )
    end

    :ok = PollingHelper.wait_until!(fn -> leader(%{nodes: [healer]}) != failed end, timeout: 20_000)

    # What is left is a refusal, with nothing stored, by a broker that has yet to read of it.
    assert {:ok, _stored} = until_stored(healer, "after", 20)
    assert leader(%{nodes: [healer]}) != failed
    :ok = PollingHelper.wait_until!(fn -> is_list(values(healer)) and "after" in values(healer) end, timeout: 20_000)
    assert Enum.count(values(healer), &(&1 == "after")) == 1
  end

  test "a leader lost with the append in hand leaves it unknown, and it is not sent again", ctx do
    {:ok, _stored} = send_from(hd(ctx.nodes), "before")
    node = Nodes.node_of(hd(active_segment(ctx).replica_set))
    other = Enum.find(ctx.nodes, &(&1 != node))
    peer = Enum.find(ctx.peers, &(&1.node == node))

    :ok = :erpc.call(node, :sys, :suspend, [@broker])
    sent = Task.async(fn -> send_from(other, "in flight") end)
    :ok = PollingHelper.wait_until!(fn -> waiting?(node) end, timeout: 5_000)
    RaPeers.stop(peer)

    assert {:unknown, :nodedown} = Task.await(sent, 30_000)
  end

  defp waiting?(node) do
    broker = :erpc.call(node, Process, :whereis, [@broker])
    {:messages, messages} = :erpc.call(node, Process, :info, [broker, :messages])
    Enum.any?(messages, &match?({:"$gen_call", _from, {:stream_produce, _range, _records, _ctx}}, &1))
  end

  defp until_stored(node, value, attempts) do
    case send_from(node, value) do
      {:ok, _stored} = stored -> stored
      {:error, _refused} when attempts > 0 -> Process.sleep(250) && until_stored(node, value, attempts - 1)
      other -> other
    end
  end

  defp split(ctx, nodes) do
    case Enum.find_value(nodes, &with({:error, _reason} <- BrokerServer.split_range({@broker, &1}, ctx.root), do: nil)) do
      nil -> Process.sleep(200) && split(ctx, nodes)
      split -> split
    end
  end

  defp metadata(node), do: BrokerServer.metadata({@broker, node})

  defp active_segment(ctx) do
    find = fn ->
      ctx.nodes |> hd() |> metadata() |> Metadata.segments_of_range(ctx.root) |> Enum.find(&(&1.state == :active))
    end

    :ok = PollingHelper.wait_until!(fn -> find.() != nil end, timeout: 10_000)
    find.()
  end
end
