defmodule Malachi.ConsumeLimitsTest do
  # async: false: two tests read the application environment, and one the process the application started.
  use ExUnit.Case, async: false

  import Malachi.Test.PollingHelper

  alias Malachi.ConsumeLimits

  @mib 1024 * 1024

  defp start_limits(settings) do
    name = :"consume_limits_#{System.unique_integer([:positive])}"
    settings = Map.merge(%{sealed_files: 2, large_frame_bytes: 100}, Map.new(settings))
    start_supervised!({ConsumeLimits, name: name, settings: settings}, id: name)
    name
  end

  # A process that takes something and holds it until it is told to stop.
  defp holder(take) do
    test = self()

    pid =
      spawn(fn ->
        send(test, {:took, self(), take.()})
        Process.sleep(:infinity)
      end)

    assert_receive {:took, ^pid, taken}
    {pid, taken}
  end

  defp kill(pid) do
    monitor = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^monitor, :process, ^pid, :killed}
  end

  # The limits are told of a death by a message of their own, in no order with the one `kill/1` waits for.
  defp comes_to_hold(limits, held), do: wait_until!(fn -> ConsumeLimits.in_use(limits) == held end)

  describe "settings/3" do
    test "the defaults, whose quota follows the largest batch" do
      assert ConsumeLimits.settings([], 16 * @mib, 1_048_576) == %{sealed_files: 1024, large_frame_bytes: 256 * @mib}
      assert %{large_frame_bytes: quota} = ConsumeLimits.settings([], 256 * @mib, 1_048_576)
      assert quota == 1024 * @mib
    end

    test "slots never take more than a quarter of the descriptors, at two each" do
      assert %{sealed_files: 128} = ConsumeLimits.settings([], @mib, 1024)
      assert %{sealed_files: 128} = ConsumeLimits.settings([sealed_files: 5000], @mib, 1024)
      assert %{sealed_files: 7} = ConsumeLimits.settings([sealed_files: 7], @mib, 1024)
      assert %{sealed_files: 1} = ConsumeLimits.settings([], @mib, 4)
    end

    test "a quota somebody set must hold four of the largest batches" do
      assert %{large_frame_bytes: 4000} = ConsumeLimits.settings([large_frame_bytes: 4000], 1000, 1024)

      assert_raise ArgumentError, ~r/MALACHI_CONSUME_LARGE_FRAME_BYTES 3999 is below 4000/, fn ->
        ConsumeLimits.settings([large_frame_bytes: 3999], 1000, 1024)
      end
    end

    test "a wrong override is refused naming its variable" do
      for value <- [0, -1, "8", nil] do
        assert_raise ArgumentError, ~r/MALACHI_CONSUME_SEALED_FILES must be a positive whole number/, fn ->
          ConsumeLimits.settings([sealed_files: value], @mib, 1024)
        end
      end

      assert_raise ArgumentError, ~r/unknown consume limit :speed/, fn ->
        ConsumeLimits.settings([speed: 1], @mib, 1024)
      end
    end
  end

  test "from_env reads both variables, keeps the default for one absent or blank, and stops on a bad one" do
    env = %{"MALACHI_CONSUME_SEALED_FILES" => "9", "MALACHI_CONSUME_LARGE_FRAME_BYTES" => " "}
    assert ConsumeLimits.from_env(&Map.get(env, &1), @mib) == [sealed_files: 9]
    assert ConsumeLimits.from_env(fn _var -> nil end, @mib) == []

    assert_raise ArgumentError, fn ->
      ConsumeLimits.from_env(&Map.get(%{"MALACHI_CONSUME_SEALED_FILES" => "0"}, &1), @mib)
    end

    assert_raise RuntimeError, fn ->
      ConsumeLimits.from_env(&Map.get(%{"MALACHI_CONSUME_SEALED_FILES" => "9x"}, &1), @mib)
    end
  end

  test "the VM says how many descriptors it may open" do
    {limit, 0} = System.cmd("sh", ["-c", "ulimit -n"])

    case Integer.parse(limit) do
      {limit, _rest} -> assert ConsumeLimits.max_fds() in 1..max(limit, 1_048_576)
      :error -> assert ConsumeLimits.max_fds() > 0
    end
  end

  test "the node runs one with the settings in force, and a contradiction stops it" do
    assert %{sealed_files: 0, large_frame_bytes: 0} = ConsumeLimits.in_use()
    assert {:ok, hold} = ConsumeLimits.open_file()
    assert %{sealed_files: 1} = ConsumeLimits.in_use()
    assert :ok = ConsumeLimits.give_back(hold)
    assert {:ok, hold} = ConsumeLimits.reserve(5)
    assert %{sealed_files: 0, large_frame_bytes: 5} = ConsumeLimits.in_use()
    assert :ok = ConsumeLimits.give_back(hold)

    prior = Application.get_env(:malachi, :consume_limits, [])
    on_exit(fn -> Application.put_env(:malachi, :consume_limits, prior) end)
    Application.put_env(:malachi, :consume_limits, large_frame_bytes: 1)
    Process.flag(:trap_exit, true)
    assert {:error, {%ArgumentError{}, _stack}} = ConsumeLimits.start_link(name: :contradicted_consume_limits)
  end

  describe "handing out" do
    test "refuses at once when it would pass the limit, and grants again once something is given back" do
      limits = start_limits([])
      assert {:ok, first} = ConsumeLimits.open_file(limits)
      assert {:ok, _second} = ConsumeLimits.open_file(limits)
      assert ConsumeLimits.open_file(limits) == :refused

      ConsumeLimits.give_back(limits, first)
      ConsumeLimits.give_back(limits, first)
      assert ConsumeLimits.in_use(limits) == %{sealed_files: 1, large_frame_bytes: 0}
      assert {:ok, _third} = ConsumeLimits.open_file(limits)
    end

    test "counts bytes apart from files" do
      limits = start_limits([])
      assert {:ok, _file} = ConsumeLimits.open_file(limits)
      assert {:ok, _most} = ConsumeLimits.reserve(limits, 60)
      assert ConsumeLimits.reserve(limits, 41) == :refused
      assert {:ok, _rest} = ConsumeLimits.reserve(limits, 40)
      assert ConsumeLimits.in_use(limits) == %{sealed_files: 1, large_frame_bytes: 100}
    end

    test "lets a frame above the whole quota in alone" do
      limits = start_limits([])
      assert {:ok, small} = ConsumeLimits.reserve(limits, 1)
      assert ConsumeLimits.reserve(limits, 101) == :refused
      ConsumeLimits.give_back(limits, small)

      assert {:ok, large} = ConsumeLimits.reserve(limits, 101)
      assert ConsumeLimits.reserve(limits, 1) == :refused
      ConsumeLimits.give_back(limits, large)
      assert {:ok, _small} = ConsumeLimits.reserve(limits, 1)
    end

    test "a holder that dies gives back everything it held, and nobody else's" do
      limits = start_limits([])

      {pid, _taken} =
        holder(fn -> {ConsumeLimits.open_file(limits), ConsumeLimits.reserve(limits, 30)} end)

      assert {:ok, _mine} = ConsumeLimits.reserve(limits, 20)
      assert ConsumeLimits.in_use(limits) == %{sealed_files: 1, large_frame_bytes: 50}

      kill(pid)
      comes_to_hold(limits, %{sealed_files: 0, large_frame_bytes: 20})
    end

    test "giving back does not leave the holder's death to give it back again" do
      limits = start_limits([])

      {pid, {:ok, _hold}} =
        holder(fn ->
          {:ok, hold} = ConsumeLimits.reserve(limits, 30)
          ConsumeLimits.give_back(limits, hold)
          ConsumeLimits.reserve(limits, 10)
        end)

      assert ConsumeLimits.in_use(limits).large_frame_bytes == 10
      kill(pid)
      comes_to_hold(limits, %{sealed_files: 0, large_frame_bytes: 0})
    end

    test "a process that is gone or does not answer refuses, and what it grants too late is given back" do
      assert ConsumeLimits.open_file(:no_consume_limits_here) == :refused

      limits = start_limits([])
      :sys.suspend(limits)
      assert ConsumeLimits.reserve(limits, 30) == :refused
      :sys.resume(limits)
      assert ConsumeLimits.in_use(limits) == %{sealed_files: 0, large_frame_bytes: 0}
    end
  end
end
