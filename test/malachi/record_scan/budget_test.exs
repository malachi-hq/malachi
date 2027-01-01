defmodule Malachi.RecordScan.BudgetTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.RecordScan.Budget
  alias Malachi.RecordScan.Limits

  @kib 1024
  @mib 1024 * 1024

  defp budget(overrides \\ [], now \\ 0), do: Budget.new(Limits.new(overrides), now)

  defp admit!(budget, holder, kind, user, search_id) do
    {:ok, budget} = Budget.admit(budget, holder, kind, user, search_id)
    budget
  end

  defp turn!(budget, holder, now) do
    {:ok, budget} = Budget.request_turn(budget, holder, {:ticket, holder})
    {{^holder, {:ticket, ^holder}}, budget, nil} = Budget.grant(budget, now)
    budget
  end

  describe "charge/2" do
    test "charges at least a window for what the store returned, the window read ahead, and a sealed index" do
      assert Budget.window() == 256 * @kib
      assert Budget.charge(0, false) == 512 * @kib
      assert Budget.charge(100 * @kib, false) == 512 * @kib
      assert Budget.charge(1 * @mib, false) == 1 * @mib + 256 * @kib
      assert Budget.charge(1 * @mib, true) == 1 * @mib + 512 * @kib
      assert Budget.charge(0, true) == 768 * @kib
    end
  end

  describe "admit/5" do
    test "searches received, readers and record reads each have their own node limit" do
      b = budget(searches: 1, readers: 1, record_reads: 1, searches_per_user: 9)

      b = admit!(b, :s1, :search, "u", 1)
      assert Budget.admit(b, :s2, :search, "u", 2) == {:error, :busy}

      b = admit!(b, :r1, :reader, "u", 5)
      assert Budget.admit(b, :r2, :reader, "u", 6) == {:error, :busy}

      b = admit!(b, :c1, :record, "u", 7)
      assert Budget.admit(b, :c2, :record, "u", 8) == {:error, :busy}

      assert Budget.in_use(b) == %{search: 1, reader: 1, record: 1, lag: 0}
      assert Budget.slot(b, :r1) == {:reader, "u", 5}
      assert Budget.slot(b, :nobody) == nil
    end

    test "a user's searches count once per search on the node, whatever their kind" do
      b = budget(searches_per_user: 2)
      b = b |> admit!(:s1, :search, "u", :a) |> admit!(:r1, :reader, "u", :a) |> admit!(:t1, :record, "u", :b)

      # the same two searches take more slots, a third search does not
      b = admit!(b, :r2, :reader, "u", :b)
      assert Budget.admit(b, :s3, :search, "u", :c) == {:error, :user_busy}

      # another user is not held back, and a search leaving frees its user
      b = admit!(b, :s4, :search, "v", :c)
      b = b |> Budget.drop(:t1, 0) |> Budget.drop(:r2, 0)
      assert {:ok, _budget} = Budget.admit(b, :s3, :search, "u", :c)
    end

    test "record reads have their own user limit, apart from searches" do
      b = budget(searches_per_user: 1, record_reads_per_user: 1) |> admit!(:s1, :search, "u", :a)
      b = admit!(b, :c1, :record, "u", :x)
      assert Budget.admit(b, :c2, :record, "u", :y) == {:error, :user_busy}
      assert {:ok, _budget} = Budget.admit(b, :c2, :record, "v", :y)
    end

    test "a lag read has its own node limit, and is no user's search" do
      b = budget(lag_reads: 2, searches_per_user: 2)
      b = b |> admit!(:s1, :search, "u", :a) |> admit!(:s2, :search, "u", :b)

      # a user with every search open does not keep one out, nor does it keep the user's searches out
      b = b |> admit!(:l1, :lag, "u", :x) |> admit!(:l2, :lag, "u", :y)
      assert Budget.admit(b, :l3, :lag, "v", :z) == {:error, :busy}
      assert Budget.in_use(b) == %{search: 2, reader: 0, record: 0, lag: 2}
      assert {:ok, _budget} = b |> Budget.drop(:s1, 0) |> Budget.admit(:s3, :search, "u", :c)
    end

    test "a holder takes one slot" do
      b = budget() |> admit!(:s1, :search, "u", :a)
      assert Budget.admit(b, :s1, :reader, "u", :a) == {:error, :already_admitted}
    end
  end

  describe "read turns" do
    test "a lag read waits for as long as anybody else does, and goes in order among its own" do
      b =
        budget()
        |> admit!(:l1, :lag, "", 1)
        |> admit!(:l2, :lag, "", 2)
        |> admit!(:r1, :reader, "u", 3)
        |> admit!(:c1, :record, "u", 4)

      b =
        Enum.reduce([:l1, :l2, :r1, :c1], b, fn holder, b ->
          {:ok, b} = Budget.request_turn(b, holder, holder)
          b
        end)

      {order, b} =
        Enum.map_reduce(1..4, b, fn _turn, b ->
          {{holder, holder}, b, nil} = Budget.grant(b, 0)
          {:ok, b} = Budget.finish_turn(b, holder, 0, 0, 0)
          {holder, b}
        end)

      assert order == [:r1, :c1, :l1, :l2]
      assert Budget.grant(b, 0) == {nil, b, nil}
    end

    test "a node started at a negative time grants at once" do
      b = budget([], -1_000_000) |> admit!(:r1, :reader, "u", :a)
      {:ok, b} = Budget.request_turn(b, :r1, :t)
      assert {{:r1, :t}, _b, nil} = Budget.grant(b, -1_000_000)
    end

    test "only a holder with a slot may ask, once at a time" do
      b = budget() |> admit!(:r1, :reader, "u", :a)

      assert Budget.request_turn(b, :nobody, :t) == {:error, :not_admitted}
      {:ok, b} = Budget.request_turn(b, :r1, :t)
      assert Budget.request_turn(b, :r1, :t) == {:error, :already_queued}
      {{:r1, :t}, b, nil} = Budget.grant(b, 0)
      assert Budget.request_turn(b, :r1, :t) == {:error, :already_queued}
    end

    test "one read at a time, in the order asked, and nothing to do with nobody waiting" do
      b = budget() |> admit!(:r1, :reader, "u", :a) |> admit!(:r2, :reader, "v", :b)
      assert {nil, b, nil} = Budget.grant(b, 0)

      {:ok, b} = Budget.request_turn(b, :r1, :t1)
      {:ok, b} = Budget.request_turn(b, :r2, :t2)
      {{:r1, :t1}, b, nil} = Budget.grant(b, 0)
      assert {nil, b, nil} = Budget.grant(b, 0)

      assert Budget.finish_turn(b, :r2, 0, 0, 0) == {:error, :no_turn}
      {:ok, b} = Budget.finish_turn(b, :r1, 0, 0, 0)
      assert {{:r2, :t2}, _b, nil} = Budget.grant(b, 0)
    end

    test "a read buys a pause of four times its duration, at most five seconds" do
      b = budget() |> admit!(:r1, :reader, "u", :a) |> turn!(:r1, 0)
      {:ok, b} = Budget.finish_turn(b, :r1, 0, 100, 50)
      {:ok, b} = Budget.request_turn(b, :r1, :t)

      assert {nil, b, 200} = Budget.grant(b, 100)
      assert {nil, b, 1} = Budget.grant(b, 299)
      assert {{:r1, :t}, b, nil} = Budget.grant(b, 300)

      {:ok, b} = Budget.finish_turn(b, :r1, 0, 1_000, 10_000)
      {:ok, b} = Budget.request_turn(b, :r1, :t)
      assert {nil, _b, 5_000} = Budget.grant(b, 1_000)
    end

    test "a charge above the balance makes the next read wait until the rate pays it back" do
      b = budget(read_bytes_per_sec: 1_000) |> admit!(:r1, :reader, "u", :a) |> turn!(:r1, 0)

      # a full second's balance (1000) less a 3000 charge leaves a debt of 2000: two seconds
      {:ok, b} = Budget.finish_turn(b, :r1, 3_000, 0, 0)
      {:ok, b} = Budget.request_turn(b, :r1, :t)
      assert {nil, b, 2_000} = Budget.grant(b, 0)
      assert {nil, b, 500} = Budget.grant(b, 1_500)
      assert {{:r1, :t}, _b, nil} = Budget.grant(b, 2_000)
    end

    test "the balance refills to one second's worth, no more" do
      b = budget(read_bytes_per_sec: 1_000) |> admit!(:r1, :reader, "u", :a) |> turn!(:r1, 0)

      # an hour idle earns no more than one second: a 1500 charge after it still waits
      {:ok, b} = Budget.finish_turn(b, :r1, 0, 0, 0)
      b = turn!(b, :r1, 3_600_000)
      {:ok, b} = Budget.finish_turn(b, :r1, 1_500, 3_600_000, 0)
      {:ok, b} = Budget.request_turn(b, :r1, :t)
      assert {nil, _b, 500} = Budget.grant(b, 3_600_000)
    end

    test "a holder that goes away frees its slot and place, and its turn after the longest pause" do
      b = budget() |> admit!(:r1, :reader, "u", :a) |> admit!(:r2, :reader, "v", :b) |> admit!(:r3, :reader, "w", :c)
      b = turn!(b, :r1, 0)
      {:ok, b} = Budget.request_turn(b, :r2, :t2)
      {:ok, b} = Budget.request_turn(b, :r3, :t3)

      b = Budget.drop(b, :r2, 0)
      assert Budget.slot(b, :r2) == nil
      b = Budget.drop(b, :r1, 10)
      assert {nil, b, 5_000} = Budget.grant(b, 10)
      assert {{:r3, :t3}, b, nil} = Budget.grant(b, 5_010)

      # dropping one that holds nothing changes nothing else
      assert Budget.drop(b, :nobody, 5_010).turn == :r3
    end

    test "leave_queue takes a holder out of the queue and keeps its slot" do
      b = budget() |> admit!(:r1, :reader, "u", :a)
      {:ok, b} = Budget.request_turn(b, :r1, :t)
      b = Budget.leave_queue(b, :r1)
      assert {nil, b, nil} = Budget.grant(b, 0)
      assert Budget.slot(b, :r1) == {:reader, "u", :a}
    end
  end

  property "over any run of reads, a node reads at most one second's worth more than its rate and never two at once" do
    check all(
            reads <-
              list_of(tuple({integer(0..(4 * @mib)), integer(0..200), integer(0..3_000)}),
                min_length: 1,
                max_length: 40
              ),
            max_runs: 100
          ) do
      rate = 8 * @mib
      b = budget([read_bytes_per_sec: rate], 0) |> admit!(:r, :reader, "u", :a)

      {_b, now, charged} =
        Enum.reduce(reads, {b, 0, 0}, fn {bytes, duration, idle}, {b, now, charged} ->
          {:ok, b} = Budget.request_turn(b, :r, :t)
          {b, now} = wait_for_turn(b, now + idle)
          assert b.turn == :r
          {:ok, b} = Budget.finish_turn(b, :r, bytes, now + duration, duration)
          {b, now + duration, charged + bytes}
        end)

      # the last charge is paid after the run, so the bound is on what came before it
      {last, _duration, _idle} = List.last(reads)
      assert charged - last <= rate + div(now * rate, 1000)
    end
  end

  defp wait_for_turn(b, now) do
    case Budget.grant(b, now) do
      {{:r, :t}, b, nil} -> {b, now}
      {nil, b, wait} when wait > 0 -> wait_for_turn(b, now + wait)
    end
  end
end
