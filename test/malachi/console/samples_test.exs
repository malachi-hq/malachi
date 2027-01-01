defmodule Malachi.Console.SamplesTest do
  # async: false. The sampler and its samples are the node's.
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Malachi.Cluster.Membership
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Console.Sampler
  alias Malachi.Console.Samples
  alias Malachi.Console.Serving
  alias Malachi.Console.StreamHub
  alias Malachi.Console.TopicsView
  alias Malachi.Metadata
  alias Malachi.Test.SamplerHelper
  alias Malachi.Test.TmpDir

  setup do
    # one sample for the whole test: only a seed replaces it
    Application.put_env(:malachi, :console_sample_ms, 600_000)

    on_exit(fn ->
      Application.delete_env(:malachi, :console_sample_ms)
      Sampler.clear()
    end)

    Sampler.clear()
    orders = with_topic(Metadata.new(), "orders")
    SamplerHelper.seed!(:metadata, with_topic(orders, "audit"))
    %{orders: orders}
  end

  defp with_topic(metadata, name, replicas \\ [node()]) do
    {metadata, {:ok, root}} = Metadata.apply(metadata, {:create_topic, name, 16})
    {metadata, _reply} = Metadata.apply(metadata, {:register_segment, root, {root, 0}, replicas, 0})
    metadata
  end

  defp version({:ok, %{version: version}}), do: version

  test "what is worked out of the metadata is worked out once, and again when the metadata is another", ctx do
    {:ok, %{value: metadata}} = Samples.metadata()
    assert {:ok, %{value: topics, stale: false}} = Samples.topics()
    assert topics == TopicsView.topics(metadata) and length(topics) == 2

    # the derived sample itself is not taken again: its row is the one written before
    [row] = :ets.lookup(:malachi_console_samples, {:derived, :topics})
    assert version(Samples.topics()) == version(Samples.metadata())
    assert [^row] = :ets.lookup(:malachi_console_samples, {:derived, :topics})

    SamplerHelper.seed!(:metadata, ctx.orders)
    assert {:ok, %{value: [%{name: "orders"}]}} = Samples.topics()
  end

  test "the structure is the metadata without its segments" do
    {:ok, %{value: metadata, sampled_at: at}} = Samples.metadata()
    assert map_size(metadata.segments) == 2
    assert {:ok, %{value: structure, sampled_at: ^at}} = Samples.structure()
    assert structure == %{metadata | segments: %{}, range_segments: %{}}
  end

  test "a topic's segments are its own alone, and answer what the whole metadata does" do
    {:ok, %{value: metadata}} = Samples.metadata()
    {:ok, %{value: only}} = Samples.topic_segments("orders")
    assert Map.keys(only.topics) == ["orders"]
    assert map_size(only.segments) == 1
    assert TopicsView.segments(only, "orders", [node()], 1) == TopicsView.segments(metadata, "orders", [node()], 1)
    assert TopicsView.ranges(only, "orders") == TopicsView.ranges(metadata, "orders")
    assert {:ok, %{value: %Metadata{segments: none}}} = Samples.topic_segments("gone")
    assert none == %{}
  end

  describe "serving/0" do
    defp failing do
      Sampler.clear()
      {:ok, %{value: failing, stale: false}} = Samples.serving()
      failing
    end

    test "a node with nothing in it that failed serves" do
      assert failing() == []
    end

    test "a copy that failed in storage stops writes until its segment is another's" do
      # A server of its own: a topic deleted from the shared broker would move the sequence other tests start from.
      name = :"serving_replication_#{System.unique_integer([:positive])}"
      directory = TmpDir.path("malachi_serving")
      on_exit(fn -> File.rm_rf!(directory) end)
      start_supervised!({ReplicationServer, directory: directory, name: name})
      ref = {name, node()}
      metadata = with_topic(Metadata.new(), "orders", [ref])
      [id] = Map.keys(metadata.segments)
      assert failing_with(metadata) == []

      capture_log(fn -> :ok = ReplicationServer.fail_copy(ref, id, :eio) end)
      assert failing_with(metadata) == ["active_segments"]

      {sealed, _reply} = Metadata.apply(metadata, {:seal_segment, id, 0, 0, 0})
      assert failing_with(sealed) == []
    end

    defp failing_with(metadata) do
      Sampler.clear()
      SamplerHelper.seed!(:metadata, metadata)
      {:ok, %{value: failing, stale: false}} = Samples.serving()
      failing
    end

    test "with most replicas of a segment it leads not alive it takes no writes" do
      here = {Malachi.LogReplication, node()}
      others = for n <- 1..2, do: {Malachi.LogReplication, :"serving#{n}@127.0.0.1"}
      {_name, other} = hd(others)
      metadata = with_topic(Metadata.new(), "orders", [here | others])
      alone = Membership.new({Malachi.LogMembership, node()})
      two = Membership.new({Malachi.LogMembership, node()}, peers: [{Malachi.LogMembership, other}])

      for {membership, expected} <- [{alone, ["active_segments"]}, {two, []}] do
        Sampler.clear()
        SamplerHelper.seed!(:metadata, metadata)
        SamplerHelper.seed!(:membership, membership)
        assert {:ok, %{value: ^expected}} = Samples.serving()
      end
    end

    test "a membership that stopped answering says nothing of who is alive, whatever it said before" do
      here = {Malachi.LogReplication, node()}
      other = {Malachi.LogReplication, :"serving1@127.0.0.1"}
      metadata = with_topic(Metadata.new(), "orders", [here, other])
      two = Membership.new({Malachi.LogMembership, node()}, peers: [{Malachi.LogMembership, elem(other, 1)}])
      SamplerHelper.seed!(:membership, two)

      # the view is old by the time the metadata is read, and cannot be read again
      Application.put_env(:malachi, :console_sample_ms, 1_000)
      Process.sleep(1_100)
      :ok = :sys.suspend(Malachi.LogMembership)

      try do
        SamplerHelper.seed!(:metadata, metadata)
        # the broker asks the membership too, so it may be late with what it says of itself
        assert {:ok, %{value: failing}} = Samples.serving()
        assert "active_segments" in failing
        assert {:ok, %{value: ^two, stale: true}} = Samples.membership()
      after
        :sys.resume(Malachi.LogMembership)
      end
    end

    test "the live stream is told the checks that fail, and that all do when they could not be made in time" do
      Sampler.clear()
      assert StreamHub.read_serving() == []
      Sampler.clear()
      assert {:error, _reason} = Sampler.fetch(:serving, fn -> {:error, :late} end)
      assert StreamHub.read_serving() == Serving.unread()
    end

    test "a broker that does not answer fails what only it can tell, and is found well again" do
      :ok = :sys.suspend(Malachi.LogBroker)

      try do
        assert failing() == ["metadata_read", "control_plane", "replica_floor", "active_segments"]
      after
        :sys.resume(Malachi.LogBroker)
      end

      assert failing() == []
    end
  end

  test "the overview is an error, and not a node without topics, when the broker is not there" do
    Sampler.clear()
    broker = Process.whereis(Malachi.LogBroker)
    Process.unregister(Malachi.LogBroker)

    try do
      assert {:error, :metadata_unavailable} = StreamHub.read_overview()
    after
      Process.register(broker, Malachi.LogBroker)
    end
  end

  test "metadata that cannot be read again leaves what was worked out of it, stale" do
    {:ok, %{value: topics}} = Samples.topics()
    Application.put_env(:malachi, :console_sample_ms, 1)
    Process.sleep(5)
    :ok = :sys.suspend(Malachi.LogBroker)

    try do
      assert {:ok, %{value: ^topics, stale: true}} = Samples.topics()
    after
      :sys.resume(Malachi.LogBroker)
    end
  end
end
