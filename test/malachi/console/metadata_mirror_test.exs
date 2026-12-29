defmodule Malachi.Console.MetadataMirrorTest do
  use ExUnit.Case, async: true

  alias Malachi.Broker
  alias Malachi.BrokerServer
  alias Malachi.Console.MetadataMirror
  alias Malachi.Log.Record

  @moduletag :tmp_dir

  # Passes calls on to the broker behind it, telling the test what each one asked and was answered.
  defmodule Tap do
    use GenServer

    def init(state), do: {:ok, state}

    def handle_call(request, _from, %{test: test, broker: broker} = state) do
      answer = GenServer.call(broker, request)
      send(test, {:answered, answer})
      {:reply, answer, state}
    end

    def handle_info({:broker, broker}, state), do: {:noreply, %{state | broker: broker}}
  end

  setup %{tmp_dir: directory} do
    broker = start_supervised!({BrokerServer, Path.join(directory, "a")}, id: :broker)
    {:ok, root} = BrokerServer.create_topic(broker, "events", 4)
    {:ok, tap} = GenServer.start_link(Tap, %{test: self(), broker: broker})
    mirror = start_supervised!({MetadataMirror, name: nil, broker: tap})
    %{broker: broker, tap: tap, mirror: mirror, root: root}
  end

  defp read(mirror, known \\ nil), do: MetadataMirror.read(known, 1_000, mirror)

  test "the first read is whole, and one of the same state says so without copying it", ctx do
    assert {:ok, metadata, version} = read(ctx.mirror)
    assert metadata == BrokerServer.metadata(ctx.broker)
    assert_receive {:answered, {^version, {:from_nothing, _all}}}

    assert read(ctx.mirror, version) == :unchanged
    assert_receive {:answered, {^version, {:from_last, nil}}}
    # whoever has another version, or none, still gets the value
    assert {:ok, ^metadata, ^version} = read(ctx.mirror, make_ref())
  end

  test "after a change the broker sends what changed alone", ctx do
    {:ok, _placements} = BrokerServer.produce(ctx.broker, "events", [Record.new("v", key: "k")])
    {:ok, _metadata, version} = read(ctx.mirror)
    assert_receive {:answered, _whole}

    :ok = BrokerServer.commit_offset(ctx.broker, "group", "events", %{ctx.root => {0, 1}}, 0)
    assert {:ok, metadata, changed} = read(ctx.mirror, version)
    assert changed != version
    assert metadata == BrokerServer.metadata(ctx.broker)
    assert_receive {:answered, {^changed, {:from_last, %{changed: vnodes, dropped: []}}}}
    # no segment and no range travelled for a commit
    for {_vnode, fields} <- vnodes, field <- [:segments, :ranges, :topics], do: refute(is_map_key(fields, field))
  end

  test "a broker that restarted, or answered somebody else since, is read whole again", ctx do
    {:ok, _metadata, version} = read(ctx.mirror)
    {_other, {:from_nothing, _all}} = BrokerServer.metadata_changes(ctx.broker, nil, 1_000)
    assert {:ok, metadata, again} = read(ctx.mirror, version)
    assert again != version and metadata == BrokerServer.metadata(ctx.broker)

    other = start_supervised!({BrokerServer, Path.join(ctx.tmp_dir, "b")}, id: :other)
    send(ctx.tap, {:broker, other})
    assert {:ok, metadata, _version} = read(ctx.mirror, again)
    assert metadata == BrokerServer.metadata(other)
    refute is_map_key(metadata.topics, "events")
  end

  test "a broker that does not answer is unavailable, and the next read recovers", ctx do
    {:ok, metadata, _version} = read(ctx.mirror)
    :sys.suspend(ctx.broker)
    assert MetadataMirror.read(nil, 50, ctx.mirror) == {:error, :unavailable}
    :sys.resume(ctx.broker)
    assert {:ok, ^metadata, _version} = read(ctx.mirror)
    assert MetadataMirror.read(nil, 50, :no_such_mirror) == {:error, :unavailable}
  end

  test "Broker.vnodes/1 is what the merged metadata is made of" do
    {:ok, broker} = Broker.open(brokers: [node()])
    assert broker |> Broker.vnodes() |> Map.values() == [Broker.metadata(broker)]
  end
end
