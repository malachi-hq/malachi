defmodule Malachi.BacklogQuotaTCPTest do
  # Consumer-aware retention end to end over the real TCP server: a group that joined and stopped reading
  # holds its sealed segments past the topic's age rule and loses them at the pin's, and a topic over its
  # backlog quota refuses appends with `backlog_full` until the group commits.
  #
  # async: false. The policy store, the broker and the quota worker are the ones the application started.
  use ExUnit.Case, async: false

  import Malachi.Test.StreamTCP

  alias Malachi.BrokerServer
  alias Malachi.Cluster.PolicyStore
  alias Malachi.Cluster.RetentionCoordinator
  alias Malachi.DataPlaneRouter
  alias Malachi.Metadata
  alias Malachi.Metrics
  alias Malachi.Policies
  alias Malachi.Retention.BacklogQuota
  alias Malachi.Test.PollingHelper
  alias Malachi.Test.RouterTopology
  alias Malachi.Test.TCPHelper
  alias Malachi.Wire

  @minute 60_000

  setup do
    :ok = RouterTopology.clear()
    {:ok, socket} = TCPHelper.connect()
    {:ok, _token} = TCPHelper.authenticate_wire(socket, "app", "app123")

    suffix = System.unique_integer([:positive])
    ctx = %{socket: socket, topic: "backlog_#{suffix}", policy: "backlog_policy_#{suffix}", group: "billing_#{suffix}"}
    {code, _} = TCPHelper.request(socket, Wire.create_topic_key(), 2, Wire.encode_create_topic_req(ctx.topic, 4))
    assert code == Wire.ok_code()

    on_exit(fn ->
      :gen_tcp.close(socket)
      PolicyStore.delete(ctx.policy)
      # leaves no verdict behind for the topic of another test
      BacklogQuota.run_now(BacklogQuota)
    end)

    Map.put(ctx, :broker, DataPlaneRouter.shard_for(ctx.topic))
  end

  defp define(ctx, fields) do
    retention = %{max_age_ms: 1, max_pin_age_ms: 10 * @minute, max_pin_bytes: 1_000_000}
    policy = Map.merge(%{consumer_groups: [ctx.group], retention: retention}, fields)
    :ok = Policies.define(ctx.policy, policy, "tester")
    :ok = Policies.bind(ctx.topic, ctx.policy, "tester")
  end

  defp join(ctx) do
    req = %{topic: ctx.topic, group: ctx.group, member: "m1"}
    {0, payload} = TCPHelper.request(ctx.socket, Wire.join_group_key(), 3, Wire.encode_join_group_req(req))
    Wire.decode_assignment_resp(payload).generation
  end

  defp commit(ctx, generation, at) do
    req = %{
      topic: ctx.topic,
      group: ctx.group,
      member: "m1",
      generation: generation,
      positions: [%{range: 0, position: token(ctx.topic, 0, at)}]
    }

    assert {0, <<>>} =
             TCPHelper.request(ctx.socket, Wire.commit_offsets_key(), 5, Wire.encode_commit_offsets_req(req))
  end

  defp segments(ctx), do: ctx.broker |> BrokerServer.metadata() |> Metadata.segments_of_range({ctx.topic, 0})
  defp sealed(ctx), do: Enum.filter(segments(ctx), &(&1.state == :sealed))

  # Seals the range's active segment and waits for it to be recorded.
  defp seal(ctx) do
    before = length(sealed(ctx))
    :ok = BrokerServer.request_rolls(ctx.broker, Enum.filter(segments(ctx), &(&1.state == :active)))
    PollingHelper.wait_until!(fn -> length(sealed(ctx)) > before end)
  end

  defp append(ctx, id, sequence, values) do
    send_append(ctx.socket, id, sequence, batch(values))
    acked_through(ctx.socket, sequence)
  end

  test "a topic over its quota refuses appends on an open stream, and takes them once the group commits", ctx do
    define(ctx, %{backlog_max_bytes: 1})
    generation = join(ctx)

    {:ok, %{stream_id: first}} = open(ctx.socket, ctx.topic)
    assert {_ack, []} = append(ctx, first, 0, ["a", "b"])
    seal(ctx)
    assert {:moved, _moved} = push(ctx.socket)

    {:ok, %{stream_id: id}} = open(ctx.socket, ctx.topic)
    assert {_ack, []} = append(ctx, id, 0, ["c"])

    assert %{bytes: bytes, group: group} = BacklogQuota.run_now(BacklogQuota)[ctx.topic]
    assert bytes > 1 and group == ctx.group

    assert {ack, [%{sequence: 1, reason: "backlog_full"}]} = append(ctx, id, 1, ["refused"])
    # the stream is open, with room for the append that tries again
    assert ack.window_appends == 1

    snapshot = Metrics.retention_snapshot()
    assert %{topic: ctx.topic, bytes: bytes, limit: 1} in snapshot.backlogs
    assert %{topic: ctx.topic, appends: 1} in snapshot.backlog_refused

    commit(ctx, generation, {0, 2})
    assert %{bytes: 0} = BacklogQuota.run_now(BacklogQuota)[ctx.topic]
    assert {ack, []} = append(ctx, id, 2, ["d"])
    assert ack.window_appends > 1
    assert values(ctx.socket, ctx.topic) == ["a", "b", "c", "d"]
  end

  test "an idle group's unread segment outlives the age rule, and goes at the pin's", ctx do
    define(ctx, %{})
    join(ctx)
    {:ok, %{stream_id: id}} = open(ctx.socket, ctx.topic)
    assert {_ack, []} = append(ctx, id, 0, ["a", "b"])
    seal(ctx)
    assert {:moved, _moved} = push(ctx.socket)
    [segment] = sealed(ctx)

    {:ok, clock} = Agent.start_link(fn -> System.system_time(:millisecond) + @minute end)

    sweeper =
      start_supervised!(
        {RetentionCoordinator,
         metadata_source: fn -> only(BrokerServer.metadata(ctx.broker), ctx.topic) end,
         expire_segment: &Malachi.Application.expire_segment(&1, ctx.broker, &2),
         policy: %{},
         policies: &PolicyStore.fetch_all/0,
         clock: fn -> Agent.get(clock, & &1) end,
         interval: 3_600_000}
      )

    # a minute old under a rule of a millisecond: only the group holds it
    refute segment.id in RetentionCoordinator.run_now(sweeper)
    assert values(ctx.socket, ctx.topic) == ["a", "b"]

    Agent.update(clock, &(&1 + 10 * @minute))
    assert segment.id in RetentionCoordinator.run_now(sweeper)
    assert sealed(ctx) == []
  end

  # The broker holds every other test's topics too; this sweep is of this one's.
  defp only(metadata, topic), do: %{metadata | topics: Map.take(metadata.topics, [topic])}
end
