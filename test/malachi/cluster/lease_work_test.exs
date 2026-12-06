defmodule Malachi.Cluster.LeaseWorkTest do
  # Every test uses its own marker (`:ref`) or key (`:key`), never the node's, so they run side by side.
  use ExUnit.Case, async: true

  alias Malachi.Cluster.LeaseWork
  alias Malachi.Cluster.Rebalance

  doctest LeaseWork

  @tail Rebalance.request_tail_ms()

  defp fresh do
    key = {__MODULE__, make_ref()}
    on_exit(fn -> :persistent_term.erase(key) end)
    {key, LeaseWork.init(key: key)}
  end

  defp in_flight(ref), do: :atomics.get(ref, 1)
  defp ended_at(ref), do: :atomics.get(ref, 2)

  describe "release_allowed?/4" do
    test "nothing in flight and the tail exactly over allows the release" do
      assert LeaseWork.release_allowed?(0, 0, @tail, @tail)
    end

    test "one millisecond short of the tail does not" do
      refute LeaseWork.release_allowed?(0, 1, @tail, @tail)
    end

    test "any count that is not zero is busy, a negative one included" do
      refute LeaseWork.release_allowed?(1, 0, 10 * @tail, @tail)
      refute LeaseWork.release_allowed?(-1, 0, 10 * @tail, @tail)
    end
  end

  describe "init/1" do
    test "a new marker allows the release at once on the real clock, whatever sign the clock has" do
      {key, ref} = fresh()
      assert in_flight(ref) == 0
      assert LeaseWork.release_allowed?(key: key)
    end

    test "a marker found again keeps its reference, clears a count left behind and dates the end now" do
      {key, ref} = fresh()
      :atomics.put(ref, 1, 1)
      before = System.monotonic_time(:millisecond)

      assert LeaseWork.init(key: key) == ref
      assert in_flight(ref) == 0
      assert ended_at(ref) >= before
      refute LeaseWork.release_allowed?(key: key)
    end
  end

  describe "run/2" do
    test "without a marker it only runs the function, and a release is never allowed" do
      assert LeaseWork.run(fn -> :done end, key: {__MODULE__, :absent}) == :done
      refute LeaseWork.release_allowed?(key: {__MODULE__, :absent})
    end

    test "counts the run while it runs, then dates its end and blocks the release for a tail" do
      {_key, ref} = fresh()
      test = self()

      assert LeaseWork.run(fn -> send(test, {:during, in_flight(ref)}) && :done end, ref: ref) == :done

      assert_received {:during, 1}
      assert in_flight(ref) == 0
      refute LeaseWork.release_allowed?(ref: ref)
    end

    test "a raise, a throw or an exit dates the end, clears the count and comes through unchanged" do
      {_key, ref} = fresh()

      for {kind, fun} <- [error: fn -> raise "boom" end, throw: fn -> throw(:boom) end, exit: fn -> exit(:boom) end] do
        before = System.monotonic_time(:millisecond)

        assert {^kind, _reason} =
                 (try do
                    LeaseWork.run(fun, ref: ref)
                  catch
                    caught, reason -> {caught, reason}
                  end)

        assert in_flight(ref) == 0
        assert ended_at(ref) >= before
      end
    end

    test "a run killed from outside leaves its count up, so the release stays blocked" do
      {_key, ref} = fresh()
      test = self()

      pid =
        spawn(fn ->
          LeaseWork.run(
            fn ->
              send(test, :running)
              Process.sleep(:infinity)
            end,
            ref: ref
          )
        end)

      assert_receive :running
      ref_down = Process.monitor(pid)
      Process.exit(pid, :kill)
      assert_receive {:DOWN, ^ref_down, :process, ^pid, :killed}

      assert in_flight(ref) == 1
      :atomics.put(ref, 2, System.monotonic_time(:millisecond) - 10 * @tail)
      refute LeaseWork.release_allowed?(ref: ref)
    end

    test "of two overlapping runs, the one that ends first does not clear the other's count" do
      {_key, ref} = fresh()
      test = self()

      pid =
        spawn(fn ->
          LeaseWork.run(
            fn ->
              send(test, :running)
              Process.sleep(:infinity)
            end,
            ref: ref
          )
        end)

      assert_receive :running
      assert LeaseWork.run(fn -> :short end, ref: ref) == :short
      assert in_flight(ref) == 1

      Process.exit(pid, :kill)
      :atomics.put(ref, 2, System.monotonic_time(:millisecond) - 10 * @tail)
      refute LeaseWork.release_allowed?(ref: ref)
    end
  end
end
