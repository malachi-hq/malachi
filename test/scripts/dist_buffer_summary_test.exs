defmodule DistBufferSummaryTest do
  # benchmark/dist-buffer-summary.jq holds the rule that turns the benchmark into the default busy limit, and
  # benchmark/dist-buffer-stalled.jq the table of what a frozen peer costs. Only jq is needed to check them.
  use ExUnit.Case, async: true

  @moduletag :tmp_dir

  @benchmark Path.expand("../../benchmark", __DIR__)
  @arms ~w(A A2 8m 32m 128m base)
  @limits %{"A" => 1024, "A2" => 1024, "8m" => 8192, "32m" => 32_768, "128m" => 131_072, "base" => 1024}

  setup_all do
    %{jq: System.find_executable("jq") || flunk("jq is required to test the distribution buffer summaries")}
  end

  # Rates in thousands of records per second and p99 in ms, two runs per arm; the arms not named are like A.
  defp round_of(arms \\ %{}) do
    for arm <- @arms, {rate, p99} <- Map.get(arms, arm, [{70, 20}, {80, 25}]), do: kase(arm, rate, p99)
  end

  defp kase(arm, rate, p99) do
    reading = %{
      "suspended" => 2,
      "dist_busy_total" => 2,
      "pushes_skipped" => 5,
      "pushes_held" => 1,
      "limit_gauge_bytes" => @limits[arm] * 1024,
      "rss_open_kb" => 204_800,
      "rss_peak_kb" => 307_200
    }

    reading =
      if arm == "base",
        do: Map.merge(reading, Map.new(~w(pushes_skipped pushes_held limit_gauge_bytes dist_busy_total), &{&1, nil})),
        else: reading

    %{
      "arm" => arm,
      "outcome" => "ok",
      "host" => "Linux 6.8.0 x86_64",
      "docker_root_backing" => "ext4 on /dev/sda1",
      "stall_seconds" => nil,
      "loadtest" => %{
        "records_per_s" => rate * 1000,
        "errors" => 0,
        "target_reached" => true,
        "latency_ms" => %{"p50" => 5, "p99" => p99}
      },
      "dist_buffer" => %{
        "limit_bytes" => @limits[arm] * 1024,
        "nodes" => Map.new(~w(malachi1 malachi2 malachi3), &{&1, reading})
      }
    }
  end

  defp run!(ctx, program, cases) do
    input = Path.join(ctx.tmp_dir, "cases.jsonl")
    File.write!(input, Enum.map_join(cases, "\n", &Jason.encode!/1) <> "\n")
    {output, 0} = System.cmd(ctx.jq, ["-rs", "-f", Path.join(@benchmark, program), input], stderr_to_stdout: true)
    String.split(output, "\n", trim: true)
  end

  defp verdict(ctx, cases) do
    [line] = ctx |> run!("dist-buffer-summary.jq", cases) |> Enum.filter(&String.starts_with?(&1, "**Verdict"))
    line
  end

  test "the smallest size whose range clears both 1 MB arms wins, in throughput or in p99", ctx do
    faster = [{90, 20}, {95, 25}]
    assert verdict(ctx, round_of(%{"8m" => faster, "32m" => faster, "128m" => faster})) =~ "8192 KB** (8m)"
    assert verdict(ctx, round_of(%{"32m" => faster})) =~ "32768 KB** (32m)"
    assert verdict(ctx, round_of(%{"128m" => [{70, 10}, {80, 15}]})) =~ "131072 KB** (128m)"
  end

  test "a larger size that beats it the same way takes its place", ctx do
    sizes = %{"8m" => [{90, 20}, {95, 25}], "32m" => [{100, 20}, {110, 25}]}
    assert verdict(ctx, round_of(sizes)) =~ "32768 KB** (32m)"
  end

  test "a larger size that beats it but not the 1 MB arms leaves it the winner", ctx do
    # 32m has a better p99 than 8m at an overlapping rate, but its rate is clear of A and A2 for the worse
    a = [{70, 40}, {80, 45}]

    sizes = %{
      "A" => a,
      "A2" => a,
      "base" => a,
      "128m" => a,
      "8m" => [{65, 30}, {72, 35}],
      "32m" => [{60, 20}, {66, 25}]
    }

    assert verdict(ctx, round_of(sizes)) =~ "8192 KB** (8m)"
  end

  test "faster but with a p99 clear of theirs for the worse is no win, nor is clearing only one of the two", ctx do
    assert verdict(ctx, round_of(%{"8m" => [{90, 40}, {95, 50}]})) =~ "1024 KB**, no size beat it"
    assert verdict(ctx, round_of(%{"8m" => [{50, 10}, {60, 15}]})) =~ "1024 KB**, no size beat it"
    cases = round_of(%{"A2" => [{75, 20}, {92, 25}], "8m" => [{85, 20}, {95, 25}]})
    assert verdict(ctx, cases) =~ "1024 KB**, no size beat it"
  end

  test "without a winner, says whether the load reached the limit at all", ctx do
    # two arms of two runs, three nodes each: two suspended, five skipped and one held on every node
    assert verdict(ctx, round_of()) =~ "suspended 24 sender(s) and refused 72 push(es), so the limit was reached"

    quiet = fn keep ->
      for kase <- round_of(), do: update_in(kase["dist_buffer"]["nodes"], &Map.new(&1, fn {n, r} -> {n, keep.(r)} end))
    end

    zero = quiet.(&%{&1 | "suspended" => 0, "pushes_skipped" => 0, "pushes_held" => 0})
    assert verdict(ctx, zero) =~ "suspended no sender and refused no push: **this load did not reach the limit**"

    # a server that does not count refused pushes still answers from its suspended senders, either way
    no_refusals = &%{&1 | "pushes_skipped" => nil, "pushes_held" => nil}
    assert verdict(ctx, quiet.(no_refusals)) =~ "The 1 MB arms suspended 24 sender(s), so the limit was reached"

    assert verdict(ctx, quiet.(&(&1 |> no_refusals.() |> Map.put("suspended", 0)))) =~
             "this load did not reach the limit"

    # and refused pushes alone answer it when no sender was counted
    assert verdict(ctx, quiet.(&%{&1 | "suspended" => nil})) =~ "The 1 MB arms refused 72 push(es), so the limit"

    absent = quiet.(&(&1 |> no_refusals.() |> Map.put("suspended", nil)))
    assert verdict(ctx, absent) =~ "counted neither suspended senders nor refused pushes"
  end

  test "two 1 MB arms clear of each other make the round invalid, whatever the rest says", ctx do
    cases = round_of(%{"A2" => [{50, 20}, {60, 25}], "8m" => [{200, 5}, {210, 6}]})
    assert verdict(ctx, cases) =~ "invalid: the two 1 MB arms are clear of each other"
    assert verdict(ctx, round_of(%{"A2" => [{70, 40}, {80, 50}]})) =~ "invalid: the two 1 MB arms"
  end

  test "a base server that beats both 1 MB arms is a regression, and nothing is chosen", ctx do
    cases = round_of(%{"base" => [{90, 20}, {95, 25}], "8m" => [{200, 5}, {210, 6}]})
    assert verdict(ctx, cases) =~ "regression"
  end

  test "every arm needs the same number of runs, two at least", ctx do
    assert verdict(ctx, tl(round_of())) =~ "invalid: every arm needs the same number of runs"
    assert verdict(ctx, Enum.uniq_by(round_of(), & &1["arm"])) =~ "invalid: every arm needs the same number of runs"
  end

  test "a case that did not end clean invalidates the round and is listed with why", ctx do
    [first | rest] = round_of()

    for {bad, why} <- [
          {%{first | "outcome" => "ok with errors"}, "- A: ok with errors"},
          {%{first | "outcome" => "timeout after 300s", "loadtest" => nil, "dist_buffer" => nil},
           "- A: timeout after 300s"},
          {put_in(first["loadtest"]["target_reached"], false), "- A: no record count met"},
          {put_in(first["dist_buffer"]["nodes"]["malachi2"]["limit_gauge_bytes"], 5),
           "- A: the limit a node exports is not the one the case asked for"}
        ] do
      lines = run!(ctx, "dist-buffer-summary.jq", [bad | rest])
      assert Enum.any?(lines, &(&1 =~ "invalid: 1 case(s) did not count"))
      assert why in lines
    end

    based = List.update_at(round_of(), -1, &put_in(&1["dist_buffer"]["nodes"]["malachi1"]["limit_gauge_bytes"], 5))

    assert "- base: the base server exports this branch's metrics, so it is not the base" in run!(
             ctx,
             "dist-buffer-summary.jq",
             based
           )
  end

  test "the table holds every arm, with n/a for what the base does not export", ctx do
    lines = run!(ctx, "dist-buffer-summary.jq", round_of())

    assert "| 8m | 8 MB | 2 | 75000 (70000 to 80000) | 5 (5 to 5) | 22.5 (20 to 25) | 2 | 30 | 6 | 300 MB |" in lines

    assert "| base | 1 MB | 2 | 75000 (70000 to 80000) | 5 (5 to 5) | 22.5 (20 to 25) | 2 | n/a | n/a | 300 MB |" in lines

    assert Enum.any?(lines, &(&1 =~ "widest spread of one arm: 13% of its median"))
    assert "Host: Linux 6.8.0 x86_64" in lines
  end

  test "a median that is not exact in binary reads to the hundredth", ctx do
    lines = run!(ctx, "dist-buffer-summary.jq", round_of(%{"8m" => [{70, 142.94}, {80, 162.77}]}))
    assert Enum.any?(lines, &(&1 =~ "| 152.86 (142.94 to 162.77) |"))
  end

  test "nothing measured at all is a summary too", ctx do
    case = %{kase("A", 1, 1) | "outcome" => "unhealthy", "loadtest" => nil, "dist_buffer" => nil}
    assert "- A: unhealthy" in run!(ctx, "dist-buffer-summary.jq", [case])
  end

  test "a frozen peer's cost is the memory growth of the two nodes left, beside the healthy runs", ctx do
    stalled = %{kase("A", 60, 90) | "arm" => "stalled", "stall_seconds" => 40, "outcome" => "ok with errors"}
    stalled = put_in(stalled["dist_buffer"]["nodes"]["malachi3"]["rss_peak_kb"], 9_000_000)
    failed = %{kase("A", 1, 1) | "arm" => "stalled", "outcome" => "no json", "loadtest" => nil}
    lines = run!(ctx, "dist-buffer-stalled.jq", [%{kase("A", 70, 20) | "arm" => "healthy"}, stalled, failed])

    assert "Busy limit: 1024 KB. Node 3 frozen for 40s of the window." in lines
    assert "| healthy | 1 | 70000 (70000 to 70000) | 0 | 100 (100 to 100) | 4 | 10 | 2 |" in lines
    assert "| stalled | 1 | 60000 (60000 to 60000) | 0 | 100 (100 to 100) | 4 | 10 | 2 |" in lines
    assert "- stalled: no json" in lines
  end
end
