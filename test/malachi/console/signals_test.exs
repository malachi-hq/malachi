defmodule Malachi.Console.SignalsTest do
  use ExUnit.Case, async: true

  alias Malachi.Console.Signals

  @growth %{
    orphaned_fences: 0,
    scrub_verified: 5,
    scrub_unrepairable: 0,
    storage_failures: 0,
    retention_sweeps: 4,
    consumer_records_expired: 0,
    unexpected_messages: 0
  }

  @healthy %{
    version: "0.30.0",
    window_seconds: 300,
    growth: @growth,
    blocked: [],
    damaged: [],
    failed: [],
    machine_versions: [%{machine: "ring", member: "ring", effective: 20, supported: 20, stuck: false}],
    rollback_floor: "0.30.0",
    retention_interval_ms: 60_000
  }

  @cluster %{under_replicated: [], domain_violations: %{}, metadata_complete?: true, sharded?: false}
  @unmeasured ["vnode_without_coordinators", "split_behind"]
  @segment {{"orders", 2}, 7}
  @named %{"topic" => "orders", "range" => 2, "segment" => 7}

  defp report(changes), do: Map.merge(@healthy, Map.new(changes))
  defp grew(counters), do: report(growth: Map.merge(@growth, Map.new(counters)))

  defp signals(reports, partial? \\ false, cluster \\ %{}) do
    reports = Enum.zip([:a@h, :b@h, :c@h], reports)
    reports |> Signals.classify(partial?, Map.merge(@cluster, cluster)) |> Map.new(&{&1["key"], &1})
  end

  defp states(signals), do: Map.new(signals, fn {key, signal} -> {key, signal["state"]} end)

  test "every signal is listed, the severe first, and a healthy cluster is ok on all that is measured" do
    keys = for {key, _severity, _actions} <- Signals.catalogue(), do: key
    listed = Signals.classify([a@h: @healthy], false, @cluster)
    assert Enum.map(listed, & &1["key"]) == keys

    assert Enum.sort_by(listed, &Enum.find_index(["error", "warning", "info"], fn s -> s == &1["severity"] end)) ==
             listed

    assert Enum.all?(listed, &(&1["actions"] != []))

    for signal <- listed do
      assert signal["state"] == if(signal["key"] in @unmeasured, do: "not_measured", else: "ok"), signal["key"]
      assert signal["count"] == 0 and signal["resources"] == []
    end
  end

  test "a node that did not answer turns every ok it could contradict into not_measured" do
    states = [@healthy] |> signals(true) |> states()
    # read by the answering node alone, or already proven by one node
    known = ["segment_under_replicated", "single_failure_domain", "retention_not_running"]
    for {key, state} <- states, do: assert(state == if(key in known, do: "ok", else: "not_measured"), key)
  end

  test "what fires on one node fires whichever node answers, even when another did not" do
    cases = [
      {"range_blocked", report(blocked: [@segment]), 1, [@named]},
      {"copy_damaged", report(damaged: [@segment]), 1, [Map.put(@named, "node", "b@h")]},
      {"storage_failure", report(failed: [@segment]), 1, [Map.put(@named, "node", "b@h")]},
      {"storage_failure", grew(storage_failures: 3), 3, [%{"node" => "b@h", "count" => 3}]},
      {"scrub_unrepairable", grew(scrub_unrepairable: 2), 2, [%{"node" => "b@h", "count" => 2}]},
      {"orphaned_fence", grew(orphaned_fences: 2), 2, [%{"node" => "b@h", "count" => 2}]},
      {"consumer_lost_records", grew(consumer_records_expired: 9), 9, [%{"node" => "b@h", "count" => 9}]},
      {"unexpected_messages", grew(unexpected_messages: 1), 1, [%{"node" => "b@h", "count" => 1}]},
      {"machine_version_stuck",
       report(machine_versions: [%{machine: "user", member: "user", effective: 21, supported: 20, stuck: true}]), 1,
       [%{"node" => "b@h", "machine" => "user", "member" => "user"}]}
    ]

    for {key, report, count, resources} <- cases, partial? <- [false, true] do
      assert %{"state" => "firing", "count" => ^count, "resources" => ^resources} =
               signals([@healthy, report], partial?)[key]
    end
  end

  test "a blocked range reported by two healers is one, and one that nobody looked for is not measured" do
    assert %{"count" => 1} = signals([report(blocked: [@segment]), report(blocked: [@segment])])["range_blocked"]
    assert %{"state" => "ok"} = signals([report(blocked: nil), @healthy])["range_blocked"]
    assert %{"state" => "not_measured"} = signals([report(blocked: nil), report(blocked: nil)])["range_blocked"]
  end

  test "a copy read that failed or never ran is not measured" do
    for damaged <- [:unknown, :not_scrubbed],
        do: assert(%{"state" => "not_measured"} = signals([@healthy, report(damaged: damaged)])["copy_damaged"])

    assert %{"state" => "not_measured"} = signals([@healthy, report(failed: :unknown)])["storage_failure"]
    # the counter still tells what the latch could not
    unread = Map.put(grew(storage_failures: 1), :failed, :unknown)
    assert %{"state" => "firing"} = signals([unread])["storage_failure"]
  end

  test "a node with no history yet leaves the counters unmeasured, not ok" do
    states = [@healthy, report(growth: nil, window_seconds: 0)] |> signals() |> states()

    for key <- [
          "orphaned_fence",
          "scrub_unrepairable",
          "storage_failure",
          "consumer_lost_records",
          "unexpected_messages"
        ],
        do: assert(states[key] == "not_measured", key)
  end

  test "a scrub that verified nothing says nothing" do
    assert %{"state" => "not_measured"} = signals([@healthy, grew(scrub_verified: 0)])["scrub_unrepairable"]
  end

  test "a fence reconciled in the same window does not hide the ones left behind in it" do
    reports = [grew(orphaned_fences: 1), Map.update!(@healthy, :growth, &Map.put(&1, :fences_reconciled, 1))]
    assert %{"state" => "firing", "count" => 1} = signals(reports)["orphaned_fence"]
  end

  test "on a sharded control plane one vnode's healer or sweep does not speak for the others" do
    sharded = %{sharded?: true}
    silent = report(blocked: nil)

    for key <- ["range_blocked", "retention_not_running"],
        do: assert(%{"state" => "not_measured"} = signals([silent, @healthy], false, sharded)[key], key)

    # what one of them found still fires, and so does a sweep that ran for no vnode at all
    assert %{"state" => "firing"} = signals([silent, report(blocked: [@segment])], false, sharded)["range_blocked"]
    assert %{"state" => "firing"} = signals([grew(retention_sweeps: 0)], false, sharded)["retention_not_running"]
  end

  test "with a vnode of the metadata never read, nothing found is not measured, and what was found fires" do
    for {key, field, found} <- [
          {"segment_under_replicated", :under_replicated, [@segment]},
          {"single_failure_domain", :domain_violations, %{"orders" => 1}}
        ] do
      assert %{"state" => "not_measured"} = signals([@healthy], false, %{metadata_complete?: false})[key]
      incomplete = %{field => found, metadata_complete?: false}
      assert %{"state" => "firing"} = signals([@healthy], false, incomplete)[key]
    end
  end

  test "the retention sweep fires only when it ran nowhere over two of its intervals" do
    still = grew(retention_sweeps: 0)
    assert %{"state" => "ok"} = signals([still, @healthy])["retention_not_running"]

    assert %{"state" => "firing", "count" => 2, "resources" => [%{"node" => "a@h"}, %{"node" => "b@h"}]} =
             signals([still, still])["retention_not_running"]

    assert %{"state" => "not_measured"} = signals([still], true)["retention_not_running"]
    assert %{"state" => "not_measured"} = signals([%{still | window_seconds: 100}])["retention_not_running"]
    assert %{"state" => "not_measured"} = signals([])["retention_not_running"]
  end

  test "the floor is the highest any node reached, and names the nodes below it" do
    old = report(version: "0.29.3", rollback_floor: nil)

    assert %{"state" => "firing", "resources" => [resource]} = signals([@healthy, old])["rollback_floor_above_release"]
    assert resource == %{"node" => "b@h", "release" => "0.29.3", "rollback_floor" => "0.30.0"}
    assert %{"state" => "ok"} = signals([old])["rollback_floor_above_release"]
    assert %{"state" => "ok"} = signals([report(version: "unknown")])["rollback_floor_above_release"]
  end

  test "the cluster reads fire, are ok, or are not measured" do
    for {key, field, found, resources} <- [
          {"segment_under_replicated", :under_replicated, [@segment], [@named]},
          {"single_failure_domain", :domain_violations, %{"orders" => 3}, [%{"topic" => "orders", "count" => 3}]}
        ] do
      assert %{"state" => "firing", "count" => 1, "resources" => ^resources} =
               signals([@healthy], false, %{field => found})[key]

      assert %{"state" => "not_measured"} = signals([@healthy], false, %{field => :unknown})[key]
    end

    assert %{"state" => "not_measured"} =
             signals([@healthy], false, %{domain_violations: :off})["single_failure_domain"]
  end

  test "the resources are capped and the count is not" do
    blocked = for seq <- 1..30, do: {{"orders", 0}, seq}
    assert %{"count" => 30, "resources" => resources} = signals([report(blocked: blocked)])["range_blocked"]
    assert length(resources) == 20
  end
end
