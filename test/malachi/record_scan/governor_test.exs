defmodule Malachi.RecordScan.GovernorTest do
  use ExUnit.Case, async: true

  alias Malachi.RecordScan.Governor
  alias Malachi.RecordScan.Limits

  # A governor of its own, on a clock the test moves.
  defp start(overrides \\ []) do
    {:ok, clock} = Agent.start_link(fn -> 0 end)
    name = :"governor_#{System.unique_integer([:positive])}"
    limits = Limits.new(overrides)
    start_supervised!({Governor, name: name, limits: limits, clock: fn -> Agent.get(clock, & &1) end})
    %{gov: name, clock: clock}
  end

  defp advance(clock, ms), do: Agent.update(clock, &(&1 + ms))

  # A process that takes a slot and then does what it is told, answering to the test.
  defp holder(gov, kind, user, search_id) do
    test = self()

    pid =
      spawn_link(fn ->
        send(test, {:admitted, self(), Governor.admit(gov, kind, user, search_id)})
        holder_loop(gov, test)
      end)

    assert_receive {:admitted, ^pid, reply}
    {pid, reply}
  end

  defp holder_loop(gov, test) do
    receive do
      {:run, fun} ->
        send(test, {:ran, self(), fun.(gov)})
        holder_loop(gov, test)

      {:record_scan_turn, _ticket} = turn ->
        send(test, {:turn, self(), turn})
        holder_loop(gov, test)

      :stop ->
        :ok
    end
  end

  defp run(pid, fun) do
    send(pid, {:run, fun})
    assert_receive {:ran, ^pid, reply}
    reply
  end

  test "admits up to the node's limit and gives a slot back on release or exit" do
    %{gov: gov} = start(searches: 1)

    {first, :ok} = holder(gov, :search, "u", :a)
    {_second, {:error, :busy}} = holder(gov, :search, "v", :b)
    assert Governor.in_use(gov).search == 1

    :ok = run(first, &Governor.release/1)
    {third, :ok} = holder(gov, :search, "v", :b)

    Process.unlink(third)
    Process.exit(third, :kill)
    eventually(fn -> assert {_fourth, :ok} = holder(gov, :search, "w", :c) end)
  end

  test "hands out one read turn at a time, in order, and the next after the pause" do
    %{gov: gov, clock: clock} = start()
    {r1, :ok} = holder(gov, :reader, "u", :a)
    {r2, :ok} = holder(gov, :reader, "v", :b)

    {:ok, t1} = run(r1, &Governor.request_turn/1)
    {:ok, t2} = run(r2, &Governor.request_turn/1)
    assert_receive {:turn, ^r1, {:record_scan_turn, ^t1}}
    refute_received {:turn, ^r2, _turn}

    advance(clock, 10)
    assert {:ok, 524_288} = run(r1, &Governor.finish_turn(&1, 0, false, 10))
    assert {:error, :no_turn} = run(r1, &Governor.finish_turn(&1, 0, false, 10))

    # 4 x 10 ms of pause, timed by a real timer on the governor
    refute_receive {:turn, ^r2, _turn}, 20
    advance(clock, 40)
    assert_receive {:turn, ^r2, {:record_scan_turn, ^t2}}, 500
  end

  test "a holder that exits holding the turn frees it after the longest pause" do
    %{gov: gov, clock: clock} = start()
    {r1, :ok} = holder(gov, :reader, "u", :a)
    {r2, :ok} = holder(gov, :reader, "v", :b)
    {:ok, _t1} = run(r1, &Governor.request_turn/1)
    {:ok, t2} = run(r2, &Governor.request_turn/1)

    Process.unlink(r1)
    Process.exit(r1, :kill)
    eventually(fn -> assert Governor.in_use(gov).reader == 1 end)
    refute_received {:turn, ^r2, _turn}

    advance(clock, 5_000)
    send(gov, :grant)
    assert_receive {:turn, ^r2, {:record_scan_turn, ^t2}}
  end

  test "a request without a slot is refused" do
    %{gov: gov} = start()
    assert Governor.request_turn(gov) == {:error, :not_admitted}
    assert Governor.await_turn(gov, 10) == {:error, :not_admitted}
  end

  test "await_turn waits for the turn, and gives up its place when the wait runs out" do
    %{gov: gov, clock: clock} = start()
    {r1, :ok} = holder(gov, :reader, "u", :a)
    {:ok, _t1} = run(r1, &Governor.request_turn/1)
    assert_receive {:turn, ^r1, _turn}

    {r2, :ok} = holder(gov, :record, "v", :x)
    assert run(r2, &Governor.await_turn(&1, 20)) == {:error, :timeout}

    # the wait gave up its place: when r1 is done the turn goes to nobody
    :ok = run(r1, fn gov -> elem(Governor.finish_turn(gov, 0, false, 0), 0) end)
    advance(clock, 1)
    send(gov, :grant)
    refute_receive {:turn, ^r2, _turn}, 20

    assert run(r2, &Governor.await_turn(&1, 500)) == :ok
  end

  test "a wait that runs out holding the turn hands it back" do
    %{gov: gov} = start()
    {r1, :ok} = holder(gov, :reader, "u", :a)

    # the turn is granted at once, so the wait finds it already in the mailbox
    assert run(r1, &Governor.await_turn(&1, 0)) == :ok

    # cancelling a turn that was granted but not yet seen frees it for the next
    {r2, :ok} = holder(gov, :reader, "v", :b)
    :ok = run(r1, fn gov -> elem(Governor.finish_turn(gov, 0, false, 0), 0) end)
    {:ok, _ticket} = run(r2, &Governor.request_turn/1)
    assert_receive {:turn, ^r2, _turn}
    assert run(r2, &GenServer.call(&1, :cancel_turn)) == :ok
    assert run(r1, &Governor.await_turn(&1, 500)) == :ok
  end

  test "the status shows counts, never the users" do
    %{gov: gov} = start()
    {_r1, :ok} = holder(gov, :reader, "secret-user", :a)

    {:status, _pid, _module, [_pdict, _sys, _parent, _debug, misc]} = :sys.get_status(gov)
    refute inspect(misc) =~ "secret-user"
    assert inspect(misc) =~ "in_use"
  end

  test "the node's governor is started with the application, and is the one every call goes to by default" do
    assert is_pid(Process.whereis(Governor))
    assert :ok = Governor.admit(:record, "default-#{System.unique_integer()}", :x)
    assert %{record: taken} = Governor.in_use()
    assert taken >= 1
    assert :ok = Governor.await_turn(5_000)
    assert {:ok, _charged} = Governor.finish_turn(0, false, 0)
    assert :ok = Governor.release()
  end

  # A governor that grants the turn just as the caller cancels it: the reply to the cancel arrives after
  # the grant, which is the order a real governor can deliver them in.
  defmodule LateGrant do
    use GenServer

    def init(:ok), do: {:ok, nil}

    def handle_call(:request_turn, _from, _state) do
      ticket = make_ref()
      {:reply, {:ok, ticket}, ticket}
    end

    def handle_call(:cancel_turn, {pid, _tag}, ticket) do
      send(pid, {:record_scan_turn, ticket})
      {:reply, :ok, ticket}
    end
  end

  test "a turn granted while the wait is being cancelled is taken out of the mailbox" do
    {:ok, gov} = GenServer.start_link(LateGrant, :ok)
    assert Governor.await_turn(gov, 0) == {:error, :timeout}
    refute_received {:record_scan_turn, _ticket}
  end

  defp eventually(fun, tries \\ 50) do
    fun.()
  rescue
    error in [ExUnit.AssertionError, MatchError] ->
      if tries == 0, do: reraise(error, __STACKTRACE__)
      Process.sleep(10)
      eventually(fun, tries - 1)
  end
end
