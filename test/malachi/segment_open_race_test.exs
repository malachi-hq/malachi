defmodule Malachi.SegmentOpenRaceTest do
  # Two frontends open the same segment of a range, over a real vnode and real replication servers. The second one's
  # cache was read before the first one opened it, and its view of the live brokers differs, so the replica set it asks
  # for is not the one the control plane holds.
  #
  # async: false. ra is the node's.
  use ExUnit.Case, async: false

  alias Malachi.Broker
  alias Malachi.Cluster.DSRSM
  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.ReplicatedMetadata
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Test.TmpDir

  @moduletag :capture_log
  @topic "events"
  @root {@topic, 0}
  @segment {@root, 0}

  setup do
    {:ok, server_id} = MetadataServer.start(:"open_race_#{System.unique_integer([:positive])}")
    on_exit(fn -> MetadataServer.delete(server_id) end)
    [a, b, c, d] = Enum.map(~w(a b c d), &server!/1)
    {creator, {:ok, @root}} = Broker.create_topic(frontend(server_id, [a, b, c]), @topic, 1)
    %{server_id: server_id, winner: creator, seed: creator.dsrsm, late: [b, c, d], servers: [a, b, c, d]}
  end

  defp server!(label) do
    directory = TmpDir.path("malachi_open_race")
    on_exit(fn -> File.rm_rf!(directory) end)
    name = :"open_race_#{label}_#{System.unique_integer([:positive])}"
    start_supervised!({ReplicationServer, [name: name, directory: directory]}, id: name)
    {name, node()}
  end

  # `older` answers for a control plane that is not finalized on the version of the wider registration.
  defp frontend(server_id, live, older \\ false) do
    command = fn dsrsm, topic, command ->
      if older and tuple_size(command) == 7,
        do: {dsrsm, {:error, {:unsupported_command, {:register_segment, 7}, 18, 17}}},
        else: DSRSM.update_vnode(dsrsm, topic, &ReplicatedMetadata.apply_command(server_id, &1, command))
    end

    {:ok, broker} = Broker.open(brokers: live, replication_factor: 3, command_fun: command)
    Broker.journal(broker)
  end

  defp produce(broker, value),
    do: Broker.produce(broker, @topic, [Record.new(value, key: "k")], &ReplicationServer.replicate/6)

  defp cached(broker), do: Metadata.get_segment(Broker.metadata(broker), @segment)

  defp logged(ctx) do
    {:ok, segment} = MetadataServer.query(ctx.server_id, &Metadata.get_segment(&1, @segment))
    segment
  end

  defp values(server) do
    case ReplicationServer.read(server, @segment, 0, 10) do
      {:ok, records} -> Enum.map(records, & &1.value)
      :eof -> []
    end
  end

  test "the frontend that lost writes to the segment the control plane holds", ctx do
    {_winner, {:ok, %{@root => {0, 0}}}} = produce(ctx.winner, "first")
    segment = logged(ctx)

    loser = ctx.server_id |> frontend(ctx.late) |> Broker.put_cache(ctx.seed)
    assert {loser, {:ok, %{@root => {1, 1}}}} = produce(loser, "second")

    assert cached(loser).replica_set == segment.replica_set
    for server <- segment.replica_set, do: assert(values(server) == ["first", "second"])
    [outsider] = ctx.servers -- segment.replica_set
    assert values(outsider) == []

    # what it journaled is that segment too: replayed over a view read before the race, it brings back no other
    {journal, loser} = Broker.take_journal(loser)
    replayed = loser |> Broker.put_cache(ctx.seed) |> Broker.replay_journal(journal)
    assert cached(replayed).replica_set == segment.replica_set
  end

  test "before the version is finalized the loser writes nowhere, until its view catches up", ctx do
    {winner, {:ok, _ranges}} = produce(ctx.winner, "first")

    loser = ctx.server_id |> frontend(ctx.late, true) |> Broker.put_cache(ctx.seed)
    assert {loser, {:error, :segment_exists}} = produce(loser, "second")
    assert cached(loser) == nil
    for server <- logged(ctx).replica_set, do: assert(values(server) == ["first"])

    assert {_loser, {:ok, %{@root => {1, 1}}}} = loser |> Broker.put_cache(winner.dsrsm) |> produce("second")
  end
end
