defmodule Malachi.Console.ApiSignalsTest do
  # async: false. The sampler, the metrics history and the rate limiter are the node's.
  use ExUnit.Case, async: false

  alias Malachi.Console.Reads
  alias Malachi.Console.Sampler
  alias Malachi.Console.Samples
  alias Malachi.Console.Signals
  alias Malachi.Metadata
  alias Malachi.Metrics
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.AppChildren
  alias Malachi.Test.RingFixtures
  alias Malachi.Test.SamplerHelper

  setup do
    Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)
    Application.put_env(:malachi, :console_fanout, nodes: [node()])
    Sampler.clear()

    on_exit(fn ->
      Application.delete_env(:malachi, :console_fanout)
      Sampler.clear()
    end)

    %{token: AccessHelper.account!("signals_viewer", [], :viewer)}
  end

  defp get(token), do: AccessHelper.call("GET", "/api/v1/signals", token, [])
  defp signal(body, key), do: Enum.find(body["signals"], &(&1["key"] == key))

  test "a viewer reads every signal of this node", %{token: token} do
    assert %{status: 200, json: body} = get(token)
    assert %{"unanswered_nodes" => [], "unsupported_nodes" => [], "window_seconds" => window} = body
    assert is_integer(window)
    assert length(body["signals"]) == length(Signals.catalogue())
    assert Enum.all?(body["signals"], &(&1["state"] in ["ok", "firing", "not_measured"]))
  end

  test "a node that does not answer is named, and what it could contradict is not measured", %{token: token} do
    Application.put_env(:malachi, :console_fanout, nodes: [node(), :absent@nowhere])
    assert %{status: 200, json: body} = get(token)
    assert body["unanswered_nodes"] == ["absent@nowhere"]
    refute signal(body, "machine_version_stuck")["state"] == "ok"
  end

  test "what is read from this node's metadata is ok only once it has every vnode", %{token: token} do
    SamplerHelper.seed!(:metadata, Metadata.new())
    states = fn -> signal(get(token).json, "segment_under_replicated")["state"] end

    SamplerHelper.seed!(:ready, true)
    assert states.() == "ok"
    SamplerHelper.seed!(:ready, false)
    assert states.() == "not_measured"
  end

  test "what a vnode with no leader would hide is ok only where the control plane is not sharded", %{token: token} do
    Application.put_env(:malachi, :console_sample_ms, 600_000)
    on_exit(fn -> Application.delete_env(:malachi, :console_sample_ms) end)
    AppChildren.borrow_ring()

    # nothing blocked, and swept: what is left to say is whether every vnode was heard
    grown = for counter <- ~w(retention_sweeps scrub_verified scrub_unrepairable storage_failures orphaned_fences
                 consumer_records_expired unexpected_messages)a, into: %{}, do: {counter, 1}

    report = %{Reads.signals() | blocked: [], window_seconds: 300, growth: grown}
    rpc = fn _node, _module, :signals, [], _timeout -> report end

    states = fn ->
      Sampler.clear()
      Application.put_env(:malachi, :console_fanout, nodes: [:far@nowhere], rpc: rpc)
      body = get(token).json
      for key <- ["range_blocked", "retention_not_running"], do: signal(body, key)["state"]
    end

    assert states.() == ["ok", "ok"]
    AppChildren.start_ring!(RingFixtures.topology([{:vn_a, 100, [node()]}], formed: [:vn_a]))
    assert states.() == ["not_measured", "not_measured"]
  end

  test "with the nodes alive unknown, nobody can say which copies are missing", %{token: token} do
    Application.delete_env(:malachi, :console_fanout)
    Application.put_env(:malachi, :console_sample_ms, 600_000)
    on_exit(fn -> Application.delete_env(:malachi, :console_sample_ms) end)
    SamplerHelper.seed!(:metadata, Metadata.new())
    SamplerHelper.seed!(:ready, true)
    assert Sampler.fetch(:membership, fn -> {:error, :down} end, interval_ms: 0) == {:error, :unavailable}

    assert %{status: 200, json: %{"membership" => %{"state" => "unavailable"}} = body} = get(token)
    assert signal(body, "segment_under_replicated")["state"] == "not_measured"
  end

  test "a failure another node reports shows on the node that is asked", %{token: token} do
    # this node finds none: its scrubber may have reached a file another test damaged on purpose
    Application.put_env(:malachi, :console_sample_ms, 600_000)
    on_exit(fn -> Application.delete_env(:malachi, :console_sample_ms) end)
    SamplerHelper.seed!(:damaged, [])
    report = %{Reads.signals() | damaged: [{{"orders", 0}, 3}]}

    rpc = fn
      :far@nowhere, _module, :signals, [], _timeout -> report
      _here, module, function, args, _timeout -> apply(module, function, args)
    end

    Application.put_env(:malachi, :console_fanout, nodes: [node(), :far@nowhere], rpc: rpc)
    assert %{status: 200, json: body} = get(token)

    assert %{"state" => "firing", "resources" => [%{"node" => "far@nowhere", "topic" => "orders", "segment" => 3}]} =
             signal(body, "copy_damaged")
  end

  test "the counters are judged by what they grew in the history the node keeps" do
    now = System.system_time(:second)
    before = Metrics.get_system_metrics()
    grown = put_in(before.operations.storage_failure_eio, before.operations.storage_failure_eio + 4)
    table = :malachi_metrics_history
    saved = :ets.tab2list(table)

    on_exit(fn ->
      :ets.delete_all_objects(table)
      :ets.insert(table, saved)
    end)

    :ets.delete_all_objects(table)
    assert Metrics.history_edges(300) == nil
    :ets.insert(table, {now - 120, %{timestamp: now - 120, system: before}})
    assert Metrics.history_edges(300) == nil
    :ets.insert(table, {now + 600, %{timestamp: now + 600, system: grown}})

    assert %{growth: %{storage_failures: 4, orphaned_fences: 0}, window_seconds: 720} = Reads.signals()

    # A counter that went down restarted: no growth.
    Sampler.clear()
    :ets.insert(table, {now - 120, %{timestamp: now - 120, system: grown}})
    :ets.insert(table, {now + 600, %{timestamp: now + 600, system: before}})
    assert %{growth: %{storage_failures: 0}} = Reads.signals()
  end

  test "a report that could not be taken now is not offered as current" do
    assert %{} = Reads.signals()
    assert {:ok, %{stale: false}} = Samples.signals(fn -> raise "not asked again within the interval" end)
    Sampler.clear()
    assert {:error, :unavailable} = Samples.signals(fn -> {:error, :down} end)
    assert catch_exit(Reads.signals()) == :signals_unavailable
  end

  test "the retention counters reach the history" do
    before = Metrics.get_system_metrics().operations
    Metrics.record_retention_sweep(10)
    Metrics.record_retention_skip("signals_topic", "g", :cursor, :interior, :expired, 7)
    Metrics.record_retention_skip("signals_topic", "g", :reset, :interior, :expired, 7)
    now = Metrics.get_system_metrics().operations
    assert now.retention_sweeps - before.retention_sweeps >= 1
    assert now.consumer_records_expired - before.consumer_records_expired == 7
  end

  test "segments under replicated are counted against the nodes alive, once for a set of nodes" do
    replicas = [{Malachi.LogReplication, :a@h}, {Malachi.LogReplication, :b@h}]
    {metadata, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "signals_under", 4})
    {metadata, reply} = Metadata.apply(metadata, {:register_segment, root, {root, 0}, replicas, 0})
    assert reply == :ok or elem(reply, 0) == :ok
    SamplerHelper.seed!(:metadata, metadata)

    assert {:ok, %{value: []}} = Samples.under_replicated([:a@h, :b@h], 2)
    SamplerHelper.seed!(:metadata, metadata)
    assert {:ok, %{value: [{^root, 0}], stale: false}} = Samples.under_replicated([:a@h, :c@h], 2)
  end
end
