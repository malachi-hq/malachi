defmodule Malachi.ConsumeLargeBatchesTest do
  # Consumers of batches above 1 MiB take their memory from the node's quota (`Malachi.ConsumeLimits`).
  # Not async: the quota these tests fill is the node's own.
  use ExUnit.Case, async: false

  import Malachi.Test.TeardownHelper

  alias Malachi.Broker.ConsumePage
  alias Malachi.BrokerServer
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.ConsumeLimits
  alias Malachi.ConsumeStreams
  alias Malachi.Log.Record
  alias Malachi.Test.CompressedCopy
  alias Malachi.Test.Pages

  @moduletag :tmp_dir
  @large 1_500_000

  setup %{tmp_dir: directory} do
    {:ok, server} = BrokerServer.start_link(directory)
    on_exit(fn -> stop_quietly(server) end)
    {:ok, root} = BrokerServer.create_topic(server, "events", 4)
    %{server: server, root: root}
  end

  defp produce(server, values) do
    for value <- values, do: {:ok, _} = BrokerServer.produce(server, "events", [Record.new(value, key: "k")])
  end

  defp page(server, root, offset, max_bytes) do
    {:ok, view} = BrokerServer.scan_view(server, "events")
    ConsumeStreams.read_page(view, root, {0, offset}, 100, max_bytes, nil)
  end

  defp fill_quota do
    {:ok, hold} = ConsumeLimits.reserve(1_000_000_000_000)
    hold
  end

  test "a large batch ends the page before it, and is read alone with its memory given back", ctx do
    produce(ctx.server, ["a", "b", String.duplicate("x", @large), "c"])

    assert {:ok, %{next: {0, 2}, more?: true}, 2} = page(ctx.server, ctx.root, 0, 16_777_216)
    assert {:ok, %{next: {0, 3}, more?: true}, 1} = page(ctx.server, ctx.root, 2, 16_777_216)
    assert {:ok, %{next: {0, 4}}, 1} = page(ctx.server, ctx.root, 3, 16_777_216)
    assert ConsumeLimits.in_use().large_frame_bytes == 0
  end

  test "it is read by a reader that asked for fewer bytes than it holds", ctx do
    produce(ctx.server, [String.duplicate("x", @large)])
    assert {:ok, %{next: {0, 1}}, 1} = page(ctx.server, ctx.root, 0, 10)
  end

  test "one that inflates past its stored size is asked for again with the room its records need", %{tmp_dir: directory} do
    # The first answer names the 1.2 MB stored, and only a frame that was read says it holds 2 MB.
    {:ok, server} = BrokerServer.start_link(Path.join(directory, "batches"), segment_format: fn -> :batch end)
    on_exit(fn -> stop_quietly(server) end)
    {:ok, root} = BrokerServer.create_topic(server, "events", 4)
    value = :crypto.strong_rand_bytes(1_200_000) <> String.duplicate("x", 800_000)
    stored = CompressedCopy.produce(server, "events", [value])
    assert stored > ConsumeLimits.large_frame_bytes() and stored < byte_size(value)

    # Opened by the node, for a reader that takes no zstd.
    assert {:ok, %{layout: :positioned, next: {0, 1}} = page, 1} = page(server, root, 0, 16_777_216)
    assert Pages.values(page) == [{{0, 0}, value}]
    assert ConsumeLimits.in_use().large_frame_bytes == 0
  end

  test "ordinary batches are read without the quota, and a large one is refused while it is full", ctx do
    produce(ctx.server, ["a", String.duplicate("x", @large)])
    hold = fill_quota()

    assert {:ok, %{next: {0, 1}}, 1} = page(ctx.server, ctx.root, 0, 16_777_216)
    assert page(ctx.server, ctx.root, 1, 16_777_216) == {:error, :overloaded}
    ConsumeLimits.give_back(hold)
    assert {:ok, %{next: {0, 2}}, 1} = page(ctx.server, ctx.root, 1, 16_777_216)
  end

  test "a page stops asking for records once it has the bytes it may carry", ctx do
    produce(ctx.server, for(_ <- 1..8, do: String.duplicate("x", 200_000)))
    {:ok, view} = BrokerServer.scan_view(ctx.server, "events")
    test = self()

    read = fn copy, segment, offset, _count ->
      send(test, {:read, offset})
      ReplicationServer.read(copy, segment, offset, 1)
    end

    assert {:ok, %{records: [_, _, _], next: {0, 3}, more?: true}} =
             ConsumePage.read(view, ctx.root, {0, 0}, 100, read, max_bytes: 500_000)

    for offset <- 0..2, do: assert_received({:read, ^offset})
    refute_received {:read, _offset}
  end

  test "a stream waits for room with its view kept, and goes on when there is some", ctx do
    produce(ctx.server, [String.duplicate("x", @large)])
    hold = fill_quota()
    {:ok, token, position, pid} = BrokerServer.open_consume(ctx.server, ctx.root, :earliest)

    streams =
      ConsumeStreams.open(ConsumeStreams.new(), %{
        id: 1,
        corr: 20,
        broker: ctx.server,
        broker_pid: pid,
        topic: "events",
        range_id: ctx.root,
        token: token,
        position: position,
        window: 10,
        max: 10,
        max_bytes: 1_048_576,
        accept: [:none],
        allowed: fn -> :ok end
      })

    assert_receive {:consume_wake, ^token, _view, _reporter} = wake, 3_000
    assert {streams, []} = ConsumeStreams.handle_message(streams, wake)
    # Nothing but the next attempt reads: a message that would is let go by.
    assert {streams, []} = ConsumeStreams.handle_message(streams, {:consume_continue, 1})
    assert_receive {:consume_room, 1}, 1_000
    refute_receive {:consume_room, 1}, 300

    assert {streams, []} = ConsumeStreams.handle_message(streams, {:consume_room, 1})
    ConsumeLimits.give_back(hold)
    assert_receive {:consume_room, 1}, 1_000
    assert {streams, [_pushed]} = ConsumeStreams.handle_message(streams, {:consume_room, 1})
    refute_received {:consume_retry, 1}

    assert {:ok, streams} = ConsumeStreams.close(streams, 1)
    assert {^streams, []} = ConsumeStreams.handle_message(streams, {:consume_room, 1})
  end
end
