defmodule Malachi.Consumer.LagReporterTest do
  # async: false. The events of the node's own reporter share their name with the ones asserted here.
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Malachi.BrokerServer
  alias Malachi.Cluster.PeriodicWorker
  alias Malachi.Console.Sampler
  alias Malachi.Consumer.LagReporter
  alias Malachi.Log.Record
  alias Malachi.Metrics
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.PollingHelper
  alias Malachi.Test.UnknownMessages

  @event [:malachi, :consumer, :group_lag]

  setup do
    test = self()
    id = "lag-reporter-test-#{inspect(test)}"

    :telemetry.attach(
      id,
      @event,
      fn _event, counts, report, _config -> send(test, {:lag, self(), counts, report}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(id) end)
  end

  # Topic `topic` with one range whose active segment starts at 0, led by `leader`, and a group at offset 4.
  defp view(topic, leader) do
    root = {topic, 0}

    %{
      topic: topic,
      ranges: [%{id: root, parents: [], logical_start: 0, state: :active}],
      sealed: %{},
      active: %{root => {0, {:repl, leader}}},
      groups: [{"g", %{root => {0, 4}}}]
    }
  end

  defp start(opts) do
    rpc = fn
      :up@h, _module, :range_ends, [topics], _timeout -> Map.new(topics, &{{&1, 0}, 10})
      :down@h, _module, _function, _args, _timeout -> exit({:erpc, :noconnection})
    end

    defaults = [views: fn -> [view("a", :up@h), view("b", :down@h)] end, interval: 3_600_000, fanout: [rpc: rpc]]
    start_supervised!({LagReporter, Keyword.merge(defaults, opts)})
  end

  test "a pass reports what each group is behind, and the ones it could not measure apart" do
    server = start([])
    assert LagReporter.run_now(server) == :ok
    assert_receive {:lag, ^server, counts, report}
    assert counts == %{groups: 1, unmeasured: 1}
    assert report == %{lags: %{{"g", "a"} => 6}, unmeasured: [{"g", "b"}]}
  end

  test "a pass runs on the tick, and one that does not lead reports nothing until it is asked" do
    {:ok, leads} = Agent.start_link(fn -> true end)
    server = start(interval: 20, leader?: fn -> Agent.get(leads, & &1) end)
    assert_receive {:lag, ^server, %{groups: 1, unmeasured: 1}, _report}, 1_000

    Agent.update(leads, fn true -> false end)
    assert_receive {:lag, ^server, %{groups: 0, unmeasured: 0}, report}, 1_000
    assert report == %{lags: %{}, unmeasured: []}

    :ok = LagReporter.run_now(server)
    assert_receive {:lag, ^server, %{groups: 1, unmeasured: 1}, _report}
  end

  test "metadata that was last read too long ago counts nobody, and the groups in it are unmeasured" do
    {:ok, age_ms} = Agent.start_link(fn -> 59_999 end)
    aged = fn topic -> topic |> view(:up@h) |> Map.put(:age_ms, Agent.get(age_ms, & &1)) end
    # three passes of 30 s are more than the least it lasts, a minute
    short = start(interval: 1_000, views: fn -> [aged.("a"), view("c", :up@h)] end)
    :ok = LagReporter.run_now(short)
    assert_receive {:lag, ^short, %{groups: 2, unmeasured: 0}, _report}

    Agent.update(age_ms, fn _young -> 60_000 end)

    log =
      capture_log(fn ->
        for _pass <- 1..2 do
          :ok = LagReporter.run_now(short)
          assert_receive {:lag, ^short, %{groups: 1, unmeasured: 1}, report}
          assert report == %{lags: %{{"g", "c"} => 6}, unmeasured: [{"g", "a"}]}
        end
      end)

    assert log =~ "last_read_ms_ago, 60000"
    assert length(String.split(log, "consumer group lag not measured")) == 2

    stop_supervised!(LagReporter)
    long = start(interval: 30_000, views: fn -> [aged.("a")] end)
    :ok = LagReporter.run_now(long)
    assert_receive {:lag, ^long, %{groups: 1, unmeasured: 0}, _report}
    Agent.update(age_ms, fn _age -> 90_000 end)
    capture_log(fn -> :ok = LagReporter.run_now(long) end)
    assert_receive {:lag, ^long, %{groups: 0, unmeasured: 1}, _report}
  end

  test "a pass whose metadata cannot be read keeps no count, names the groups it knew, and says so once" do
    {:ok, answer} = Agent.start_link(fn -> :up end)

    views = fn ->
      if Agent.get(answer, & &1) == :up, do: [view("a", :up@h)], else: exit({:timeout, :broker})
    end

    server = start(views: views)
    :ok = LagReporter.run_now(server)
    assert_receive {:lag, ^server, %{groups: 1, unmeasured: 0}, _report}
    Agent.update(answer, fn _up -> :down end)

    log =
      capture_log(fn ->
        for _pass <- 1..2 do
          :ok = LagReporter.run_now(server)
          assert_receive {:lag, ^server, %{groups: 0, unmeasured: 1}, %{lags: lags, unmeasured: [{"g", "a"}]}}
          assert lags == %{}
        end
      end)

    assert log =~ "consumer group lag not measured"
    assert length(String.split(log, "consumer group lag not measured")) == 2

    Agent.update(answer, fn _down -> :up end)
    :ok = LagReporter.run_now(server)
    assert_receive {:lag, ^server, %{groups: 1, unmeasured: 0}, _report}
  end

  test "the node's own reporter puts a group in the metrics, whatever any policy lists" do
    topic = "lag_gauge_#{System.unique_integer([:positive])}"
    {:ok, root} = BrokerServer.create_topic(Malachi.LogBroker, topic, 4)

    {:ok, _placements} =
      BrokerServer.produce(Malachi.LogBroker, topic, for(i <- 1..100, do: Record.new("v#{i}", key: "k")))

    :ok = BrokerServer.commit_offset(Malachi.LogBroker, "nightly", topic, %{root => {0, 40}}, 0)
    Sampler.clear()

    behind = fn ->
      :ok = LagReporter.run_now(Malachi.LogGroupLag)
      Enum.filter(Metrics.group_lag_snapshot().records, &(&1.topic == topic))
    end

    # the broker's view of the control plane trails the commit by its refresh
    PollingHelper.wait_until!(fn -> behind.() != [] end)
    assert behind.() == [%{topic: topic, reader: :group, group: "nightly", records: 60}]

    token = AccessHelper.account!("lag_gauge_admin", [:admin], :admin)
    page = AccessHelper.call(:dashboard, "GET", "/metrics", token, headers: [{"Accept", "text/plain"}])
    assert page.body =~ ~s(malachi_group_records_behind{topic="#{topic}",reader="group",group="nightly"} 60\n)
  end

  test "survives a message it has no clause for, and goes on measuring" do
    server = start([])
    UnknownMessages.assert_survives_unknown(server, :group_lag, fn -> :ok = LagReporter.run_now(server) end)
  end

  test "each vnode this node leads runs one, and so does a control plane that is not sharded" do
    ids = fn children -> for %{id: id} <- children, id == Malachi.LogGroupLag, do: id end
    assert [_one] = ids.(Malachi.Application.vnode_coordinator_children(:v0))
    assert [_one] = ids.(Malachi.Application.coordinator_children(nil, nil))

    %{start: {LagReporter, :start_link, [opts]}} =
      Enum.find(Malachi.Application.vnode_coordinator_children(:no_such_vnode), &(&1.id == Malachi.LogGroupLag))

    # a vnode that cannot be read is a pass without a count, not one with nobody behind
    assert {:error, {:vnode_metadata_unavailable, :no_such_vnode, _reason}} =
             PeriodicWorker.ask(opts[:views])

    refute opts[:leader?].()
  end
end
