# What does one heal pass cost over the active segments of a healthy cluster, and how long does it keep a produce
# waiting? Every pass asks the replicas which of their active segments are already fenced
# (`ReplicationServer.fenced_segments/3`), which the replication server answers from the loop that also takes produces.
# Asking the followers as well as the primaries asks each replica about replication-factor times as many segments, in
# as many calls as the tree under measure splits them into, and this measures what that is worth, the branch tree against a
# baseline tree, at a fixed number of active segments over three replicas in one VM:
#
#   * pass: the wall clock of one `HealCoordinator.heal_now/2` that finds nothing to do;
#   * wait: the longest a call queued at a replica waited during one pass, which is what a produce queued there waits.
#
# Two states of the replicas, because the answer comes from memory in one and from the disk in the other:
#
#   * open: every segment's log is open, as on a node that has served them;
#   * cold: no log is open, as on a node that has just restarted, so each segment costs a `File.stat`.
#
# A pass runs every five seconds (`HealCoordinator`'s default `:interval`), which is the scale to read these against.
# Every replica runs in the same VM, so a call crosses no network. Linux only, on a real filesystem.
#
# The tolerance was fixed before any run: the work asked for is three times the baseline's, so up to 250% slower
# (3.5 times) is that work, and anything past it is a cost nobody accounted for.
#
# Modes (AB_MODE), normally driven by heal_pass_ab.sh:
#   fixture  writes AB_N active segments on three replicas under AB_DIR/fixture-AB_N, once, with their metadata
#   sample   one A/B sample over that fixture, with the replicas in AB_STATE (open or cold)
#   analyze  judges the samples under AB_RESULTS (see support/ab_run.exs)

Code.require_file("support/ab_run.exs", __DIR__)

defmodule HealPassAB do
  alias Malachi.Bench.ABRun
  alias Malachi.Bench.PairedStats
  alias Malachi.Cluster.HealCoordinator
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Log.Record
  alias Malachi.Metadata

  # Registered names, so the metadata written by the fixture names the same replicas in every sample.
  @replicas [:heal_pass_ab_r1, :heal_pass_ab_r2, :heal_pass_ab_r3]
  @passes 20
  @tolerance_pct 250
  @timeout 120_000

  def fixture(base, count) do
    directory = fixture_dir(base, count)
    File.rm_rf!(directory)
    start_replicas(directory)
    records = [Record.new("x", key: "x")]

    metadata =
      Enum.reduce(1..count, Metadata.new(), fn i, metadata ->
        {metadata, {:ok, root}} = Metadata.apply(metadata, {:create_topic, "heal-#{i}", 1})
        segment_id = {root, 0}
        {metadata, :ok} = Metadata.apply(metadata, {:register_segment, root, segment_id, replica_set(i), 0})
        for replica <- @replicas, do: {:ok, 0} = ReplicationServer.follow(replica, segment_id, 0, records)
        metadata
      end)

    File.write!(Path.join(directory, "metadata.bin"), :erlang.term_to_binary(metadata))
    IO.puts("fixture #{directory}: #{count} active segments on #{length(@replicas)} replicas")
  end

  def sample(base, count, state) do
    directory = fixture_dir(base, count)
    metadata = directory |> Path.join("metadata.bin") |> File.read!() |> :erlang.binary_to_term()
    start_replicas(directory)
    if state == "open", do: open_logs(metadata)

    {:ok, healer} =
      HealCoordinator.start_link(
        interval: 3_600_000,
        # a question cut short reads as nothing fenced, and the pass would look faster than it is
        probe_timeout: @timeout,
        replication_factor: length(@replicas),
        live_brokers: fn -> @replicas end,
        metadata_source: fn -> metadata end,
        apply_command: fn command -> raise "a healthy pass applied #{inspect(command)}" end
      )

    {_warm_us, result} = pass(healer)
    unless result.applied == [] and result.failed == [], do: raise("the fixture is not healthy: #{inspect(result)}")

    walls = for _pass <- 1..@passes, do: healer |> pass() |> elem(0)
    waits = for _pass <- 1..@passes, do: longest_wait(healer)

    ABRun.emit(%{pass: PairedStats.summarize(walls), wait: PairedStats.summarize(waits), segments: count})
  end

  def analyze(results, out, dirs) do
    cases = for dir <- dirs, stat <- ["pass", "wait"], do: {"#{dir} #{stat}", dir, &parse(&1, stat), @tolerance_pct}
    ABRun.analyze(results, out, Enum.map(cases, &elem(&1, 0)), cases, %{passes: @passes})
  end

  defp parse(output, stat) do
    %{"p50" => p50, "p99" => p99} = output |> ABRun.marked() |> Map.fetch!(stat)
    %{p50: p50, p99: p99}
  end

  defp pass(healer) do
    started = System.monotonic_time(:microsecond)
    result = HealCoordinator.heal_now(healer, @timeout)
    {System.monotonic_time(:microsecond) - started, result}
  end

  # One caller per replica asks it for nothing, over and over, while a pass runs: a call that finds the server free
  # answers in microseconds, and the longest one waited out whatever the pass had it doing.
  defp longest_wait(healer) do
    parent = self()
    callers = for replica <- @replicas, do: spawn_link(fn -> call_until_stopped(parent, replica, 0) end)
    for caller <- callers, do: receive(do: ({:calling, ^caller} -> :ok))
    _pass = pass(healer)
    for caller <- callers, do: send(caller, :stop)
    callers |> Enum.map(fn caller -> receive(do: ({:longest, ^caller, us} -> us)) end) |> Enum.max()
  end

  defp call_until_stopped(parent, replica, longest) do
    started = System.monotonic_time(:microsecond)
    {:ok, _none} = ReplicationServer.failed_segments(replica, [], @timeout)
    waited = System.monotonic_time(:microsecond) - started
    if longest == 0, do: send(parent, {:calling, self()})

    receive do
      :stop -> send(parent, {:longest, self(), max(longest, waited)})
    after
      # yields the server between calls, so the callers wait for the pass and not for each other
      1 -> call_until_stopped(parent, replica, max(longest, waited))
    end
  end

  defp open_logs(metadata) do
    for {segment_id, segment} <- metadata.segments, replica <- @replicas do
      {:ok, _end, _sizes} = ReplicationServer.durable_stats(replica, segment_id, segment.start_offset, @timeout)
    end
  end

  # The primary, first in the set, rotates, so each replica leads a third of the segments and follows the rest.
  defp replica_set(i) do
    {behind, ahead} = Enum.split(@replicas, rem(i, length(@replicas)))
    ahead ++ behind
  end

  defp fixture_dir(base, count), do: Path.join(base, "fixture-#{count}")

  defp start_replicas(directory) do
    {:ok, _apps} = Application.ensure_all_started(:telemetry)

    for replica <- @replicas do
      {:ok, _pid} = ReplicationServer.start_link(name: replica, directory: Path.join(directory, "#{replica}"))
    end
  end
end

base = System.get_env("AB_DIR") || Path.join(System.tmp_dir!(), "heal_pass_ab")
count = String.to_integer(System.get_env("AB_N", "1000"))

case System.get_env("AB_MODE") do
  "fixture" ->
    HealPassAB.fixture(base, count)

  "sample" ->
    HealPassAB.sample(base, count, System.fetch_env!("AB_STATE"))

  "analyze" ->
    dirs = "AB_EXPECTED" |> System.fetch_env!() |> String.split()
    HealPassAB.analyze(System.fetch_env!("AB_RESULTS"), System.get_env("AB_OUT"), dirs)

  other ->
    raise ArgumentError, "AB_MODE must be fixture, sample or analyze, got: #{inspect(other)}"
end
