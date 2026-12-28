defmodule Malachi.Cluster.MessageTtlMultinodeTest do
  @moduledoc """
  The per-message TTL across real BEAM nodes: what a failover makes of it, and a cluster in the middle of the
  rolling upgrade that brings it.
  """
  use ExUnit.Case, async: false

  @moduletag :multinode
  @moduletag timeout: 180_000

  import Malachi.Test.UpgradeGroup, except: [start: 3]

  alias Malachi.BrokerServer
  alias Malachi.Cluster.MachineVersion
  alias Malachi.Cluster.MetadataMachine
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Log.Expiry
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Test.PollingHelper
  alias Malachi.Test.RaPeers
  alias Malachi.Test.StreamCluster
  alias Malachi.Test.UpgradeGroup

  @broker StreamCluster.broker()
  @introduced 21
  @older @introduced - 1
  @hour 3_600_000

  setup_all do
    RaPeers.ensure_distribution()
  end

  describe "a failover" do
    setup do
      StreamCluster.start(segment_max_bytes: 1_000_000)
    end

    test "seals with the expiry every replica counted, and the new leader hides what had expired", ctx do
      produce(ctx, [{"gone", 1}, {"good", @hour}])
      [segment] = segments(ctx, hd(ctx.nodes))
      assert segment.state == :active

      # the survivor that heals works from its own view of the control plane, which trails the producing node's
      for node <- ctx.nodes,
          do: :ok = PollingHelper.wait_until!(fn -> segments(ctx, node) != [] end, timeout: 10_000)

      # each copy counted the same stamps, whichever node took them
      [expiry] = segment.replica_set |> Enum.map(&copy_expiry(&1, segment)) |> Enum.uniq()
      assert {:all, at} = expiry
      assert_in_delta at, Expiry.now_ms() + @hour, 60_000

      {failed, healer} = StreamCluster.fail_primary(ctx, segment)
      survivors = ctx.nodes -- [failed]

      for node <- survivors do
        :ok =
          PollingHelper.wait_until!(
            fn -> match?([%{state: :sealed}], Enum.filter(segments(ctx, node), &(&1.id == segment.id))) end,
            timeout: 10_000
          )

        assert ctx |> segments(node) |> Enum.find(&(&1.id == segment.id)) |> Metadata.expiry() == expiry
      end

      assert values(healer, ctx.root, :start) == ["good"]
    end
  end

  describe "a rolling upgrade" do
    test "seals go on without the expiry, and record it once every member runs this release" do
      group = UpgradeGroup.start(MetadataMachine, [nil, nil, @older], "message_ttl_upgrade")
      assert {:ok, {:ok, root}} = command(group, {:create_topic, "events", 4})
      [first, second, third] = for seq <- 0..2, do: {root, seq}
      register(group, root, first, 0)
      barrier(group)
      await_effective(group, @older)

      with_expiry = {:seal_segment, first, 10, 100, 100, 1, [], {:all, 5_000}}

      assert command(group, with_expiry) ==
               {:ok, {:error, {:unsupported_command, {:seal_segment, 8}, @introduced, @older}}}

      # what the frontend and the heal pass send in its place
      without = Metadata.without_expiry(with_expiry)
      assert {:ok, :ok} = command(group, without)

      assert {:ok, {:error, {:unsupported_command, {:delete_segment, 3}, @introduced, @older}}} =
               command(group, {:delete_segment, first, :ttl})

      register(group, root, second, 10)
      barrier(group)
      assert_identical(group)

      restart(group, 2, nil)
      barrier(group)
      await_effective(group, MachineVersion.code_version())

      assert {:ok, :ok} = command(group, {:seal_segment, second, 5, 50, 50, 2, [], {:all, 6_000}})
      register(group, root, third, 15)
      # nothing says when the messages of the first one expire
      assert {:ok, {:error, :not_all_expire}} = command(group, {:delete_segment, first, :ttl})
      assert {:ok, :ok} = command(group, {:delete_segment, second, :ttl})
      barrier(group)

      for state <- states(group) do
        assert state |> Metadata.get_segment(first) |> Metadata.expiry() == :some
        assert Metadata.get_segment(state, second) == nil
      end

      assert_identical(group)

      before = hd(states(group))
      restart_all(group)
      barrier(group)
      assert_identical(group)
      # the barrier adds topics of its own
      replayed = hd(states(group))
      assert replayed.segments == before.segments
      assert Metadata.get_range(replayed, root) == Metadata.get_range(before, root)
    end
  end

  defp register(group, root, segment, start),
    do: assert({:ok, :ok} = command(group, {:register_segment, root, segment, [:a, :b, :c], start}))

  defp produce(ctx, records) do
    records =
      for {value, ttl} <- records, do: Record.new(value, key: "k", headers: [{Expiry.ttl_header(), "#{ttl}"}])

    assert {:ok, _placements} = BrokerServer.produce({@broker, hd(ctx.nodes)}, "events", records)
  end

  defp segments(ctx, node), do: node |> StreamCluster.metadata_on() |> Metadata.segments_of_range(ctx.root)

  defp copy_expiry(ref, segment) do
    {:ok, 2, sizes} = ReplicationServer.durable_stats(ref, segment.id, segment.start_offset)
    sizes.expiry
  end

  # Everything `node` delivers of the range: a page may be empty and still have moved.
  defp values(node, root, cursor) do
    case BrokerServer.read_consume({@broker, node}, root, cursor, 10) do
      {:ok, [], ^cursor, _skips} -> []
      {:ok, records, next, _skips} -> Enum.map(records, & &1.value) ++ values(node, root, next)
    end
  end
end
