defmodule Malachi.Cluster.LeaseHolderTest do
  use ExUnit.Case, async: true

  alias Malachi.Cluster.LeaseHolder

  # How long a test waits for what another process does on its own schedule: a holder that stops writes its
  # termination report before it exits, and under the load of the whole suite that alone can take longer
  # than assert_receive's default 100 ms. A wait this long costs time only when the test is failing.
  @await_ms 5_000

  # Drives the holder deterministically: `renew` returns whatever the renew_agent currently holds, the
  # clock reads the clock_agent, and the callbacks report to the test. retry_period is long so the timer
  # never fires mid-test; tick_now/1 drives each election tick. Answers the holder's registered name,
  # which is also the table its lease is read from.
  defp start_holder(renew_agent, clock_agent, opts \\ []) do
    test_pid = self()

    base = [
      renew: fn -> Agent.get(renew_agent, & &1) end,
      release: fn fence -> send(test_pid, {:released, fence}) end,
      on_acquired: fn fence -> send(test_pid, {:acquired, fence}) end,
      on_lost: fn -> send(test_pid, :lost) end,
      clock: fn -> Agent.get(clock_agent, & &1) end,
      retry_period_ms: 60_000,
      renew_deadline_ms: 10_000
    ]

    name = Keyword.get_lazy(opts, :name, fn -> :"lease_holder_#{System.unique_integer([:positive])}" end)
    {:ok, _pid} = LeaseHolder.start_link(Keyword.merge([name: name] ++ base, opts))
    name
  end

  test "refuses to start without its two timings, which have no default of their own" do
    Process.flag(:trap_exit, true)
    base = [renew: fn -> {:error, :held} end, retry_period_ms: 60_000, renew_deadline_ms: 10_000]

    for missing <- [:retry_period_ms, :renew_deadline_ms] do
      name = :"lease_holder_#{System.unique_integer([:positive])}"
      opts = Keyword.delete([name: name] ++ base, missing)

      assert {:error, {%KeyError{key: ^missing}, _stack}} = LeaseHolder.start_link(opts)
    end
  end

  test "a follower that acquires the lease becomes leader and calls on_acquired with the fence" do
    {:ok, renew} = Agent.start_link(fn -> {:ok, 1} end)
    {:ok, clock} = Agent.start_link(fn -> 0 end)
    holder = start_holder(renew, clock)

    assert LeaseHolder.tick_now(holder) == {:leader, 1}
    assert_received {:acquired, 1}
  end

  test "the lease is published before on_acquired runs, so work it starts finds the lease held" do
    {:ok, renew} = Agent.start_link(fn -> {:ok, 6} end)
    {:ok, clock} = Agent.start_link(fn -> 0 end)
    test_pid = self()
    name = :"lease_holder_#{System.unique_integer([:positive])}"

    # in production on_acquired casts the split coordinator, which reads the lease to reconcile a split
    on_acquired = fn fence -> send(test_pid, {:acquired_sees, fence, LeaseHolder.lease(name)}) end
    holder = start_holder(renew, clock, name: name, on_acquired: on_acquired)

    assert LeaseHolder.tick_now(holder) == {:leader, 6}
    assert_received {:acquired_sees, 6, {:ok, 6}}
  end

  test "a follower that cannot acquire the lease stays a follower" do
    {:ok, renew} = Agent.start_link(fn -> {:error, :held} end)
    {:ok, clock} = Agent.start_link(fn -> 0 end)
    holder = start_holder(renew, clock)

    assert LeaseHolder.tick_now(holder) == {:follower, nil}
    refute_received {:acquired, _}
  end

  test "lease/1 answers with the fencing token while this node leads, and :error otherwise" do
    {:ok, renew} = Agent.start_link(fn -> {:ok, 7} end)
    {:ok, clock} = Agent.start_link(fn -> 0 end)
    holder = start_holder(renew, clock)

    # before any tick this node is a follower and holds no token
    assert LeaseHolder.lease(holder) == :error

    assert LeaseHolder.tick_now(holder) == {:leader, 7}

    # work that writes through a fenced store needs the token, not just the boolean
    assert LeaseHolder.lease(holder) == {:ok, 7}
    assert LeaseHolder.leader?(holder)
  end

  test "lease/1 stops answering with a token the moment leadership is lost" do
    {:ok, renew} = Agent.start_link(fn -> {:ok, 3} end)
    {:ok, clock} = Agent.start_link(fn -> 0 end)
    holder = start_holder(renew, clock)

    assert LeaseHolder.tick_now(holder) == {:leader, 3}
    assert LeaseHolder.lease(holder) == {:ok, 3}

    # the lease is taken by someone else; the next tick demotes us
    Agent.update(renew, fn _ -> {:error, :held} end)
    assert LeaseHolder.tick_now(holder) == {:follower, nil}

    assert LeaseHolder.lease(holder) == :error,
           "a demoted holder must not hand out a token that the store would now refuse"
  end

  test "leader?/1 reports the current role without forcing a tick" do
    {:ok, renew} = Agent.start_link(fn -> {:error, :held} end)
    {:ok, clock} = Agent.start_link(fn -> 0 end)
    holder = start_holder(renew, clock)

    # a plain read: still a follower (no tick has run), and it did not try to acquire
    refute LeaseHolder.leader?(holder)
    refute_received {:acquired, _}

    Agent.update(renew, fn _ -> {:ok, 1} end)
    assert LeaseHolder.tick_now(holder) == {:leader, 1}
    assert LeaseHolder.leader?(holder)
  end

  test "a leader that renews stays leader without calling on_acquired again" do
    {:ok, renew} = Agent.start_link(fn -> {:ok, 1} end)
    {:ok, clock} = Agent.start_link(fn -> 0 end)
    holder = start_holder(renew, clock)
    assert LeaseHolder.tick_now(holder) == {:leader, 1}
    assert_received {:acquired, 1}

    Agent.update(clock, fn _ -> 3_000 end)
    assert LeaseHolder.tick_now(holder) == {:leader, 1}
    refute_received {:acquired, _}
  end

  test "a leader that cannot reach the lease keeps leadership until the renew deadline, then drops" do
    {:ok, renew} = Agent.start_link(fn -> {:ok, 1} end)
    {:ok, clock} = Agent.start_link(fn -> 0 end)
    holder = start_holder(renew, clock)
    assert LeaseHolder.tick_now(holder) == {:leader, 1}
    assert_received {:acquired, 1}

    # the lease becomes unreachable; last successful renewal was at t=0, deadline is 10_000
    Agent.update(renew, fn _ -> {:error, :unavailable} end)

    Agent.update(clock, fn _ -> 9_999 end)
    assert LeaseHolder.tick_now(holder) == {:leader, 1}
    refute_received :lost

    Agent.update(clock, fn _ -> 10_000 end)
    assert LeaseHolder.tick_now(holder) == {:follower, nil}
    assert_received :lost
  end

  test "a non-held renew error (e.g. a timeout) is treated as unreachable, not a crash" do
    {:ok, renew} = Agent.start_link(fn -> {:ok, 1} end)
    {:ok, clock} = Agent.start_link(fn -> 0 end)
    holder = start_holder(renew, clock)
    assert LeaseHolder.tick_now(holder) == {:leader, 1}

    Agent.update(renew, fn _ -> {:error, :timeout} end)

    # within the deadline it keeps trying (not a CaseClauseError crash)
    Agent.update(clock, fn _ -> 5_000 end)
    assert LeaseHolder.tick_now(holder) == {:leader, 1}
    # past the deadline it drops, like any unreachable lease
    Agent.update(clock, fn _ -> 10_000 end)
    assert LeaseHolder.tick_now(holder) == {:follower, nil}
    assert_received :lost
  end

  test "a leader told the lease is held by another drops leadership immediately" do
    {:ok, renew} = Agent.start_link(fn -> {:ok, 1} end)
    {:ok, clock} = Agent.start_link(fn -> 0 end)
    holder = start_holder(renew, clock)
    assert LeaseHolder.tick_now(holder) == {:leader, 1}

    Agent.update(renew, fn _ -> {:error, :held} end)
    assert LeaseHolder.tick_now(holder) == {:follower, nil}
    assert_received :lost
  end

  test "a fence change while leader signals lost then re-acquired under the new token" do
    {:ok, renew} = Agent.start_link(fn -> {:ok, 1} end)
    {:ok, clock} = Agent.start_link(fn -> 0 end)
    holder = start_holder(renew, clock)
    assert LeaseHolder.tick_now(holder) == {:leader, 1}
    assert_received {:acquired, 1}

    # a leadership gap: the lease came back to us with a higher fence
    Agent.update(renew, fn _ -> {:ok, 3} end)
    assert LeaseHolder.tick_now(holder) == {:leader, 3}
    assert_received :lost
    assert_received {:acquired, 3}
  end

  test "a renewal at the same fence that lands after the renew deadline is a loss and an acquisition" do
    {:ok, renew} = Agent.start_link(fn -> {:ok, 4} end)
    {:ok, clock} = Agent.start_link(fn -> 0 end)

    # `{:slow, reply, at}` answers `reply` after moving the clock to `at`, as a renewal whose reply comes
    # back late would
    slow_renew = fn ->
      case Agent.get(renew, & &1) do
        {:slow, reply, at} ->
          Agent.update(clock, fn _ -> at end)
          reply

        reply ->
          reply
      end
    end

    holder = start_holder(renew, clock, renew: slow_renew)
    assert LeaseHolder.tick_now(holder) == {:leader, 4}
    assert_received {:acquired, 4}

    # sent at t=9_000, inside the deadline, and answered at t=12_000, past it: readers saw the lease lost
    # from t=10_000 on, so work bounded by it has stopped
    Agent.update(clock, fn _ -> 10_000 end)
    assert LeaseHolder.lease_deadline(holder) == :error

    Agent.update(clock, fn _ -> 9_000 end)
    Agent.update(renew, fn _ -> {:slow, {:ok, 4}, 12_000} end)

    assert LeaseHolder.tick_now(holder) == {:leader, 4}
    assert_received :lost
    assert_received {:acquired, 4}

    # the renewed lease is dated from when the renewal was sent
    assert LeaseHolder.lease_deadline(holder) == {:ok, 4, 9_000 + 10_000 - 12_000}
  end

  test "a renewal at the same fence inside the renew deadline signals nothing" do
    {:ok, renew} = Agent.start_link(fn -> {:ok, 4} end)
    {:ok, clock} = Agent.start_link(fn -> 0 end)
    holder = start_holder(renew, clock)
    assert LeaseHolder.tick_now(holder) == {:leader, 4}
    assert_received {:acquired, 4}

    Agent.update(clock, fn _ -> 9_999 end)
    assert LeaseHolder.tick_now(holder) == {:leader, 4}
    refute_received :lost
    refute_received {:acquired, _}
  end

  test "on normal shutdown a leader releases the lease at its fence" do
    {:ok, renew} = Agent.start_link(fn -> {:ok, 1} end)
    {:ok, clock} = Agent.start_link(fn -> 0 end)
    holder = start_holder(renew, clock)
    assert LeaseHolder.tick_now(holder) == {:leader, 1}

    :ok = GenServer.stop(holder)
    assert_received {:released, 1}
  end

  test "on shutdown a leader stops answering as leader before it releases the lease" do
    {:ok, renew} = Agent.start_link(fn -> {:ok, 1} end)
    {:ok, clock} = Agent.start_link(fn -> 0 end)
    test_pid = self()
    name = :"lease_holder_#{System.unique_integer([:positive])}"

    # once released, another node may acquire at once: by then no reader may still see this lease
    release = fn fence -> send(test_pid, {:released, fence, LeaseHolder.lease(name)}) end
    holder = start_holder(renew, clock, name: name, release: release)
    assert LeaseHolder.tick_now(holder) == {:leader, 1}

    :ok = GenServer.stop(holder)
    assert_received {:released, 1, :error}
  end

  test "a follower does not release anything on shutdown" do
    {:ok, renew} = Agent.start_link(fn -> {:error, :held} end)
    {:ok, clock} = Agent.start_link(fn -> 0 end)
    holder = start_holder(renew, clock)
    assert LeaseHolder.tick_now(holder) == {:follower, nil}

    :ok = GenServer.stop(holder)
    refute_received {:released, _}
  end

  describe "stopped by its supervisor" do
    # The holder as production runs it: under a supervisor, which stops it with a :shutdown exit signal
    # rather than GenServer.stop/1. Answers the holder's name.
    defp supervised_holder(renew, opts \\ []) do
      test_pid = self()
      name = :"lease_holder_#{System.unique_integer([:positive])}"

      base = [
        name: name,
        renew: renew,
        release: fn fence -> send(test_pid, {:released, fence, LeaseHolder.lease(name)}) end,
        retry_period_ms: 60_000,
        renew_deadline_ms: 10_000
      ]

      start_supervised!(%{
        id: name,
        start: {LeaseHolder, :start_link, [Keyword.merge(base, opts)]},
        restart: :temporary
      })

      name
    end

    test "a leader stops answering as leader, then releases the lease at its fence" do
      holder = supervised_holder(fn -> {:ok, 3} end)
      assert LeaseHolder.tick_now(holder) == {:leader, 3}

      :ok = stop_supervised!(holder)
      assert_received {:released, 3, :error}
    end

    test "a follower releases nothing" do
      holder = supervised_holder(fn -> {:error, :held} end)
      assert LeaseHolder.tick_now(holder) == {:follower, nil}

      :ok = stop_supervised!(holder)
      refute_received {:released, _fence, _lease}
    end

    test "a shutdown that arrives during a renewal waits for it, then releases" do
      test_pid = self()

      renew = fn ->
        send(test_pid, {:renewing, self()})

        receive do
          :answer -> {:ok, 5}
        end
      end

      # a supervisor of the test's own, so another process can ask it to stop the holder while the test
      # holds the renewal
      name = :"lease_holder_#{System.unique_integer([:positive])}"

      opts = [
        name: name,
        renew: renew,
        release: fn fence -> send(test_pid, {:released, fence, LeaseHolder.lease(name)}) end,
        retry_period_ms: 60_000,
        renew_deadline_ms: 10_000
      ]

      sup =
        start_supervised!(%{
          id: :holder_supervisor,
          start: {Supervisor, :start_link, [[{LeaseHolder, opts}], [strategy: :one_for_one]]},
          type: :supervisor
        })

      # the holder's own tick, in the holder: the renewal blocks until the test answers it
      send(name, :tick)
      assert_receive {:renewing, pid}, @await_ms

      stopper = Task.async(fn -> Supervisor.terminate_child(sup, LeaseHolder) end)
      # answer only once the shutdown sits in the holder's mailbox, queued behind the renewal
      await_message(pid, &match?({:EXIT, ^sup, :shutdown}, &1))
      send(pid, :answer)

      assert Task.await(stopper) == :ok
      assert_received {:released, 5, :error}
    end

    # Waits, without a fixed sleep, until `pid`'s mailbox holds a message `matches?` accepts.
    defp await_message(pid, matches?) do
      {:messages, messages} = Process.info(pid, :messages)

      unless Enum.any?(messages, matches?) do
        Process.sleep(1)
        await_message(pid, matches?)
      end
    end

    test "a linked process that exits normally leaves the holder running and leading" do
      test_pid = self()

      on_acquired = fn _fence ->
        child =
          spawn_link(fn ->
            receive do
              :done -> :ok
            end
          end)

        send(test_pid, {:linked, child})
      end

      holder = supervised_holder(fn -> {:ok, 2} end, on_acquired: on_acquired)
      pid = Process.whereis(holder)
      assert LeaseHolder.tick_now(holder) == {:leader, 2}
      assert_received {:linked, child}

      ref = Process.monitor(child)
      send(child, :done)
      assert_receive {:DOWN, ^ref, :process, ^child, :normal}, @await_ms
      # a call after the :EXIT was delivered proves the holder handled it and kept going
      assert LeaseHolder.tick_now(holder) == {:leader, 2}
      assert Process.alive?(pid)
    end

    test "a linked process that fails stops the holder with its reason, and the leader releases" do
      test_pid = self()

      on_acquired = fn _fence ->
        spawn_link(fn ->
          receive do
            :fail -> exit(:boom)
          end
        end)
        |> then(&send(test_pid, {:linked, &1}))
      end

      holder = supervised_holder(fn -> {:ok, 4} end, on_acquired: on_acquired)
      pid = Process.whereis(holder)
      ref = Process.monitor(pid)
      assert LeaseHolder.tick_now(holder) == {:leader, 4}
      assert_received {:linked, child}

      send(child, :fail)
      assert_receive {:DOWN, ^ref, :process, ^pid, :boom}, @await_ms
      assert_received {:released, 4, :error}
    end
  end

  describe "lease_deadline/1" do
    test "answers the fence and the time left before the renew deadline, on the holder's clock" do
      {:ok, renew} = Agent.start_link(fn -> {:ok, 4} end)
      {:ok, clock} = Agent.start_link(fn -> 1_000 end)
      holder = start_holder(renew, clock)

      assert LeaseHolder.lease_deadline(holder) == :error
      assert LeaseHolder.tick_now(holder) == {:leader, 4}
      assert LeaseHolder.lease_deadline(holder) == {:ok, 4, 10_000}

      Agent.update(clock, fn _ -> 7_500 end)
      assert LeaseHolder.lease_deadline(holder) == {:ok, 4, 3_500}
    end

    test "a lease is dated from when its renewal was sent, not from when the reply came back" do
      {:ok, clock} = Agent.start_link(fn -> 0 end)

      # a renewal that takes four seconds to answer: the store dated it somewhere in between
      slow_renew = fn ->
        Agent.update(clock, &(&1 + 4_000))
        {:ok, 2}
      end

      holder = start_holder(nil, clock, renew: slow_renew)

      # acquired: sent at 0, answered at 4_000
      assert LeaseHolder.tick_now(holder) == {:leader, 2}
      assert LeaseHolder.lease_deadline(holder) == {:ok, 2, 6_000}

      # renewed: sent at 4_000, answered at 8_000
      assert LeaseHolder.tick_now(holder) == {:leader, 2}
      assert LeaseHolder.lease_deadline(holder) == {:ok, 2, 6_000}
    end

    test "stops answering at the renew deadline even when no tick has run to notice it" do
      {:ok, renew} = Agent.start_link(fn -> {:ok, 1} end)
      {:ok, clock} = Agent.start_link(fn -> 0 end)
      holder = start_holder(renew, clock)
      assert LeaseHolder.tick_now(holder) == {:leader, 1}

      Agent.update(clock, fn _ -> 9_999 end)
      assert LeaseHolder.lease_deadline(holder) == {:ok, 1, 1}
      assert LeaseHolder.leader?(holder)

      Agent.update(clock, fn _ -> 10_000 end)
      assert LeaseHolder.lease_deadline(holder) == :error
      assert LeaseHolder.lease(holder) == :error
      refute LeaseHolder.leader?(holder)
    end

    test "answers at once while a renewal is in flight" do
      {:ok, clock} = Agent.start_link(fn -> 0 end)
      {:ok, renew} = Agent.start_link(fn -> {:ok, 1} end)
      test_pid = self()

      # the first renewal answers; the second hangs until the test lets it go
      hanging_renew = fn ->
        case Agent.get_and_update(renew, &{&1, :hang}) do
          :hang ->
            send(test_pid, {:renewing, self()})

            receive do
              :answer -> {:ok, 1}
            end

          answer ->
            answer
        end
      end

      holder = start_holder(nil, clock, renew: hanging_renew)
      assert LeaseHolder.tick_now(holder) == {:leader, 1}

      tick = Task.async(fn -> LeaseHolder.tick_now(holder) end)
      assert_receive {:renewing, holder_pid}, @await_ms

      assert LeaseHolder.lease_deadline(holder) == {:ok, 1, 10_000}
      assert LeaseHolder.leader?(holder)

      send(holder_pid, :answer)
      assert Task.await(tick) == {:leader, 1}
    end

    test "a new fence replaces the lease, dated from the renewal that brought it" do
      {:ok, renew} = Agent.start_link(fn -> {:ok, 1} end)
      {:ok, clock} = Agent.start_link(fn -> 0 end)
      holder = start_holder(renew, clock)
      assert LeaseHolder.tick_now(holder) == {:leader, 1}

      Agent.update(renew, fn _ -> {:ok, 5} end)
      Agent.update(clock, fn _ -> 2_000 end)
      assert LeaseHolder.tick_now(holder) == {:leader, 5}
      assert LeaseHolder.lease_deadline(holder) == {:ok, 5, 10_000}
    end

    test "a lost lease is gone at once, whether taken by another or given up at the deadline" do
      {:ok, renew} = Agent.start_link(fn -> {:ok, 1} end)
      {:ok, clock} = Agent.start_link(fn -> 0 end)
      holder = start_holder(renew, clock)
      assert LeaseHolder.tick_now(holder) == {:leader, 1}

      Agent.update(renew, fn _ -> {:error, :held} end)
      assert LeaseHolder.tick_now(holder) == {:follower, nil}
      assert LeaseHolder.lease_deadline(holder) == :error

      Agent.update(renew, fn _ -> {:ok, 2} end)
      assert LeaseHolder.tick_now(holder) == {:leader, 2}
      Agent.update(renew, fn _ -> {:error, :unavailable} end)
      Agent.update(clock, fn _ -> 10_000 end)
      assert LeaseHolder.tick_now(holder) == {:follower, nil}

      # back inside what would be the deadline: the lease was dropped, not merely expired
      Agent.update(clock, fn _ -> 0 end)
      assert LeaseHolder.lease_deadline(holder) == :error
    end

    test "a holder that is not running, or that was killed while leading, answers no lease" do
      assert LeaseHolder.lease_deadline(:"lease_holder_never_started_#{System.unique_integer([:positive])}") == :error

      {:ok, renew} = Agent.start_link(fn -> {:ok, 1} end)
      {:ok, clock} = Agent.start_link(fn -> 0 end)
      holder = start_holder(renew, clock)
      assert LeaseHolder.tick_now(holder) == {:leader, 1}

      pid = Process.whereis(holder)
      Process.unlink(pid)
      ref = Process.monitor(pid)
      Process.exit(pid, :kill)
      assert_receive {:DOWN, ^ref, :process, ^pid, :killed}, @await_ms

      assert LeaseHolder.lease_deadline(holder) == :error
      refute LeaseHolder.leader?(holder)
    end
  end

  test "the holder ticks on its own every retry period" do
    test_pid = self()

    renew = fn ->
      send(test_pid, :renewing)
      {:ok, 1}
    end

    name = :"lease_holder_#{System.unique_integer([:positive])}"
    {:ok, _pid} = LeaseHolder.start_link(name: name, renew: renew, retry_period_ms: 10, renew_deadline_ms: 10_000)

    assert_receive :renewing, @await_ms
    assert_receive :renewing, @await_ms
    assert {:ok, 1, _remaining_ms} = LeaseHolder.lease_deadline(name)
  end

  test "with only its required seams it leads, loses and shuts down on the real clock" do
    {:ok, renew} = Agent.start_link(fn -> {:ok, 9} end)
    name = :"lease_holder_#{System.unique_integer([:positive])}"

    {:ok, pid} =
      LeaseHolder.start_link(
        name: name,
        renew: fn -> Agent.get(renew, & &1) end,
        retry_period_ms: 600_000,
        renew_deadline_ms: 10_000
      )

    assert LeaseHolder.tick_now(name) == {:leader, 9}
    assert {:ok, 9, remaining_ms} = LeaseHolder.lease_deadline(name)
    assert remaining_ms in 1..10_000

    Agent.update(renew, fn _ -> {:error, :held} end)
    assert LeaseHolder.tick_now(name) == {:follower, nil}

    Agent.update(renew, fn _ -> {:ok, 10} end)
    assert LeaseHolder.tick_now(name) == {:leader, 10}
    :ok = GenServer.stop(pid)
    assert LeaseHolder.lease_deadline(name) == :error
  end
end
