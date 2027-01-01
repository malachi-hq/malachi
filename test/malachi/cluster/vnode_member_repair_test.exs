defmodule Malachi.Cluster.VnodeMemberRepairTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias Malachi.Cluster.VnodeMemberRepair
  alias Malachi.Test.UnknownMessages

  # A long interval keeps the timer out of the way; each test drives the passes itself.
  defp start(opts) do
    test_pid = self()

    defaults = [
      repair_fun: fn ->
        send(test_pid, :repaired)
        {:ok, %{repaired: [], failed: []}}
      end,
      leader?: fn -> true end,
      interval: 3_600_000
    ]

    start_supervised!({VnodeMemberRepair, Keyword.merge(defaults, opts)})
  end

  # A repair_fun whose successive calls answer `results` in order, then keep answering the last one.
  defp answering(results) do
    {:ok, agent} = Agent.start_link(fn -> results end)

    fn ->
      Agent.get_and_update(agent, fn
        [last] -> {last, [last]}
        [next | rest] -> {next, rest}
      end)
    end
  end

  # `capture_log` holds every process's lines and the module is async, so an assertion only ever matches text that
  # names this test's own vnode, node or reason: a line from another test can never satisfy it, or break a refute.
  defp unique(prefix), do: :"#{prefix}_#{System.unique_integer([:positive])}"

  defp tick(worker) do
    send(worker, :tick)
    :sys.get_state(worker)
  end

  test "a tick repairs only while this node holds the lease" do
    {:ok, held?} = Agent.start_link(fn -> false end)
    worker = start(leader?: fn -> Agent.get(held?, & &1) end)

    tick(worker)
    refute_received :repaired

    Agent.update(held?, fn _ -> true end)
    tick(worker)
    assert_received :repaired
  end

  test "repair_now runs one pass and answers its result" do
    worker = start([])
    assert VnodeMemberRepair.repair_now(worker) == {:ok, %{repaired: [], failed: []}}
    assert_received :repaired
  end

  test "each repaired member is logged, every time" do
    {vnode, node} = {unique(:vn), unique(:c)}
    worker = start(repair_fun: answering([{:ok, %{repaired: [{vnode, node}], failed: []}}]))
    line = "repaired the member of vnode #{inspect(vnode)} on node #{inspect(node)}"

    assert capture_log(fn -> VnodeMemberRepair.repair_now(worker) end) =~ line
    assert capture_log(fn -> VnodeMemberRepair.repair_now(worker) end) =~ line
  end

  test "a failure is warned about once per member and reason, again when its reason changes" do
    {vnode, node} = {unique(:vn), unique(:c)}
    failing = fn reason -> {:ok, %{repaired: [], failed: [{vnode, node, reason}]}} end
    member = "could not repair the member of vnode #{inspect(vnode)} on node #{inspect(node)}"

    worker =
      start(
        repair_fun:
          answering([
            failing.(:no_quorum),
            failing.(:no_quorum),
            failing.(:timeout),
            {:ok, %{repaired: [], failed: []}},
            failing.(:timeout)
          ])
      )

    warn = fn -> capture_log(fn -> VnodeMemberRepair.repair_now(worker) end) end
    assert warn.() =~ "#{member}: :no_quorum"
    refute warn.() =~ member
    assert warn.() =~ "#{member}: :timeout"
    refute warn.() =~ member
    # cleared by the pass that had no failure, so it is news again
    assert warn.() =~ "#{member}: :timeout"
  end

  test "a pass cut short by the lease logs what it did; not holding the lease logs nothing" do
    {vnode, node} = {unique(:vn), unique(:d)}
    lost = {:error, {:lost_lease, %{repaired: [{vnode, node}], failed: []}}}
    worker = start(repair_fun: answering([lost, {:error, :not_leader}]))

    assert capture_log(fn -> VnodeMemberRepair.repair_now(worker) end) =~ "vnode #{inspect(vnode)}"
    refute capture_log(fn -> VnodeMemberRepair.repair_now(worker) end) =~ inspect(vnode)
  end

  test "a coordinator that is down skips the pass, warned about once, and the worker stays up" do
    reason = {:noproc, unique(:coordinator)}
    worker = start(repair_fun: fn -> exit(reason) end)
    skipped = "skipped repairing the vnodes' members"

    log = capture_log(fn -> VnodeMemberRepair.repair_now(worker) end)
    assert log =~ skipped and log =~ inspect(reason)
    assert VnodeMemberRepair.repair_now(worker) == {:error, {:coordinator_unavailable, reason}}
    refute capture_log(fn -> VnodeMemberRepair.repair_now(worker) end) =~ inspect(reason)
    assert Process.alive?(worker)
  end

  test "unexpected messages are survived" do
    worker = start([])

    UnknownMessages.assert_survives_unknown(worker, :vnode_member_repair, fn ->
      assert VnodeMemberRepair.repair_now(worker) == {:ok, %{repaired: [], failed: []}}
    end)
  end
end
