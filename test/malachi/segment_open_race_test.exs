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

  describe "a range that moved on by more than one opening" do
    # What another frontend did to the range, straight in the log: segments of five records, all sealed but the last
    # when `open?`. `seed` is a cache that knows the first `known` of them.
    defp moved_on(ctx, count, open?, known) do
      for seq <- 0..(count - 1) do
        register = Metadata.register_command(@root, {@root, seq}, ctx.late, seq * 5, :record)
        {:ok, :ok} = MetadataServer.command(ctx.server_id, register)

        if not open? or seq < count - 1,
          do: {:ok, :ok} = MetadataServer.command(ctx.server_id, {:seal_segment, {@root, seq}, 5, 50, 1})
      end

      {:ok, segments} = MetadataServer.query(ctx.server_id, &Metadata.segments_of_range(&1, @root))
      segments = segments |> Enum.sort_by(& &1.start_offset) |> Enum.take(known)
      {seed, _} = DSRSM.update_vnode(ctx.seed, @topic, &{Metadata.learn_segments(&1, segments), :ok})
      ctx.server_id |> frontend(ctx.late) |> Broker.put_cache(seed) |> Broker.seed_range_state(@root, known * 5, known)
    end

    test "with its last segment sealed and none after it, the late frontend opens the next one", ctx do
      loser = moved_on(ctx, 1, false, 0)
      assert {loser, {:ok, %{@root => {5, 5}}}} = produce(loser, "late")
      assert %{state: :sealed, length: 5} = cached(loser)
      assert %{state: :active, start_offset: 5} = Metadata.get_segment(Broker.metadata(loser), {@root, 1})
    end

    test "with several segments missed, the late frontend learns them all and writes to the open one", ctx do
      loser = moved_on(ctx, 4, true, 1)
      assert {loser, {:ok, %{@root => {15, 15}}}} = produce(loser, "late")
      starts = loser |> Broker.metadata() |> Metadata.segments_of_range(@root) |> Enum.map(& &1.start_offset)
      assert Enum.sort(starts) == [0, 5, 10, 15]
    end

    test "a race lost every time ends in the refusal, after a bounded number of tries", ctx do
      test = self()

      always_late = fn
        dsrsm, _topic, command when elem(command, 0) == :register_segment ->
          send(test, {:tried, elem(command, 2)})
          {_range, seq} = elem(command, 2)

          sealed = %{
            id: {@root, seq},
            range_id: @root,
            state: :sealed,
            start_offset: seq * 5,
            length: 5,
            replica_set: []
          }

          {dsrsm, {:error, {:range_ahead, :segment_exists, [sealed]}}}

        dsrsm, topic, command ->
          DSRSM.command(dsrsm, topic, command)
      end

      {:ok, broker} = Broker.open(brokers: ctx.late, replication_factor: 3, command_fun: always_late)
      {broker, {:ok, @root}} = Broker.create_topic(broker, @topic, 1)
      assert {_broker, {:error, :segment_exists}} = produce(broker, "late")
      for seq <- 0..2, do: assert_received({:tried, {@root, ^seq}})
      refute_received {:tried, _id}
    end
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
