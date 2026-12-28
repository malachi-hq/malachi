defmodule Malachi.Console.SamplesTest do
  # async: false. The sampler and its samples are the node's.
  use ExUnit.Case, async: false

  alias Malachi.Console.Sampler
  alias Malachi.Console.Samples
  alias Malachi.Console.TopicsView
  alias Malachi.Metadata
  alias Malachi.Test.SamplerHelper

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

  defp with_topic(metadata, name) do
    {metadata, {:ok, root}} = Metadata.apply(metadata, {:create_topic, name, 16})
    {metadata, _reply} = Metadata.apply(metadata, {:register_segment, root, {root, 0}, [node()], 0})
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
