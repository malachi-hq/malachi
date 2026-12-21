defmodule Malachi.Consumer.FirstUnreadTest do
  # async: false. It reads through the application's broker, which other tests also produce to.
  use ExUnit.Case, async: false

  alias Malachi.BrokerServer
  alias Malachi.Consumer.FirstUnread
  alias Malachi.DataPlaneRouter
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Position
  alias Malachi.RecordScan.Governor
  alias Malachi.RecordScan.Limits
  alias Malachi.Test.PollingHelper

  # A governor with no pause to wait out between reads, so a test takes as long as its reads do.
  setup do
    {:ok, clock} = Agent.start_link(fn -> 0 end)
    governor = :"first_unread_governor_#{System.unique_integer([:positive])}"
    tick = fn -> Agent.get_and_update(clock, &{&1, &1 + 10_000}) end
    start_supervised!({Governor, name: governor, limits: Limits.new(lag_reads: 1), clock: tick})

    topic = "first_unread_#{System.unique_integer([:positive])}"
    shard = DataPlaneRouter.shard_for(topic)
    {:ok, root} = BrokerServer.create_topic(shard, topic, 4)
    records = for i <- 0..5, do: %{Record.new("v#{i}", key: "k#{i}") | timestamp: 1_000 + i}
    {:ok, _placements} = BrokerServer.produce(shard, topic, records)
    %{governor: governor, topic: topic, shard: shard, root: root}
  end

  defp times(ctx, positions, timeout_ms \\ 2_000),
    do: FirstUnread.times(ctx.topic, positions, timeout_ms, governor: ctx.governor)

  # The governor has one lag slot, and a reader asked to close gives it back only once it has ended and the
  # governor has seen it go: until then another call finds no slot and nothing. Waits for the slot to be free.
  defp slot_free!(ctx) do
    PollingHelper.wait_until!(fn ->
      Governor.admit(ctx.governor, :lag, "", :probe) == :ok and Governor.release(ctx.governor) == :ok
    end)
  end

  test "is the timestamp of the record at each position, and nothing for one past the end", ctx do
    %{root: root} = ctx
    assert times(ctx, [{root, 0}, {root, 4}, {root, 6}]) == %{{root, 0} => 1_000, {root, 4} => 1_004}
    assert times(ctx, []) == %{}
  end

  test "goes on past a stretch that was purged to the first record after it", ctx do
    %{root: root} = ctx
    {:ok, _plan} = BrokerServer.purge(ctx.shard, ctx.topic, {:position, Position.encode(root, {0, 3})})
    assert times(ctx, [{root, 1}]) == %{{root, 1} => 1_003}
  end

  test "goes on past a stretch a seal declared lost, which takes a read of its own", ctx do
    %{root: root} = ctx
    [segment] = ctx.shard |> BrokerServer.metadata() |> Metadata.segments_of_range(root)
    lost = [{2, 2, :exact}]
    BrokerServer.apply_heal(ctx.shard, [{:seal_segment, segment.id, 6, 600, 600, 1_000, lost}])

    sealed? = fn ->
      [segment] = ctx.shard |> BrokerServer.metadata() |> Metadata.segments_of_range(root)
      segment.state == :sealed and segment.lost == lost
    end

    PollingHelper.wait_until!(sealed?)
    assert times(ctx, [{root, 2}]) == %{{root, 2} => 1_004}

    # the fourth read is spent on the stretch, so what comes after it is not reached
    slot_free!(ctx)

    assert times(ctx, [{root, 0}, {root, 1}, {root, 4}, {root, 2}]) ==
             %{{root, 0} => 1_000, {root, 1} => 1_001, {root, 4} => 1_004}
  end

  test "makes a few reads at most, and the first positions are the ones read", ctx do
    %{root: root} = ctx
    max = FirstUnread.max_reads()
    read = times(ctx, for(offset <- 0..5, do: {root, offset}))
    assert Enum.sort(Map.keys(read)) == for(offset <- 0..(max - 1), do: {root, offset})
  end

  test "finds nothing without a slot, and gives its own back", ctx do
    %{root: root} = ctx
    :ok = Governor.admit(ctx.governor, :lag, "", :other)
    assert times(ctx, [{root, 0}]) == %{}
    :ok = Governor.release(ctx.governor)

    assert times(ctx, [{root, 0}]) == %{{root, 0} => 1_000}
    PollingHelper.wait_until!(fn -> Governor.in_use(ctx.governor).lag == 0 end)
  end

  test "stops at its time when the turn does not come", ctx do
    %{root: root, governor: governor} = ctx
    # somebody else's read holds the node's turn
    :ok = Governor.admit(governor, :record, "u", :other)
    :ok = Governor.await_turn(governor, 1_000)
    {us, found} = :timer.tc(fn -> times(ctx, [{root, 0}], 100) end)
    assert found == %{}
    assert us < 1_500_000
  end

  test "a reader that ends in the middle leaves out what it had not read", ctx do
    %{root: root, governor: governor} = ctx
    :ok = Governor.admit(governor, :record, "u", :other)
    :ok = Governor.await_turn(governor, 1_000)
    asking = Task.async(fn -> times(ctx, [{root, 0}], 5_000) end)

    reader = fn ->
      Enum.find_value(DynamicSupervisor.which_children(Malachi.RecordScan.Reader.Supervisor), fn {_, pid, _, _} ->
        if asking.pid in (pid |> Process.info(:monitors) |> elem(1) |> Keyword.values()), do: pid
      end)
    end

    PollingHelper.wait_until!(fn -> reader.() != nil end)
    Process.exit(reader.(), :kill)
    assert Task.await(asking, 1_000) == %{}
  end
end
