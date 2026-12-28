defmodule Malachi.Console.SlotsTest do
  # async: false for the connection cap, whose counts are the node's.
  use ExUnit.Case, async: false

  alias Malachi.Console.ConnectionCap
  alias Malachi.Console.Slots

  doctest ConnectionCap

  setup do
    name = :"slots_#{System.unique_integer([:positive])}"
    start_supervised!({Slots, name: name})
    %{slots: name}
  end

  # Holds what `take` takes until told to stop.
  defp holder(take) do
    test = self()

    pid =
      spawn(fn ->
        send(test, {self(), take.()})
        receive do: (:stop -> :ok)
      end)

    assert_receive {^pid, taken}
    {pid, taken}
  end

  defp stop({pid, _taken}, reason) do
    monitor = Process.monitor(pid)
    if reason == :kill, do: Process.exit(pid, :kill), else: send(pid, :stop)
    assert_receive {:DOWN, ^monitor, :process, ^pid, _reason}
  end

  test "a key and the node are bounded apart, and a holder that ends, killed or not, frees its slot", %{slots: slots} do
    take = fn key -> holder(fn -> Slots.take(:streams, key, %{key: 2, node: 3}, slots) end) end
    assert {_first, :ok} = first = take.("a")
    assert {_second, :ok} = second = take.("a")
    assert {_refused, {:error, :key}} = take.("a")
    assert {_third, :ok} = take.("b")
    assert {_refused, {:error, :node}} = take.("c")
    assert Slots.in_use(:streams, slots) == %{"a" => 2, "b" => 1}

    stop(first, :kill)
    stop(second, :normal)
    assert Slots.in_use(:streams, slots) == %{"b" => 1}
    assert {_again, :ok} = take.("a")
  end

  test "a process holds one slot of a pool, and gives each back once", %{slots: slots} do
    assert Slots.give_back(:streams, slots) == :ok
    for _again <- 1..2, do: assert(Slots.take(:streams, "a", %{key: 1}, slots) == :ok)
    assert Slots.take(:connections, "x", %{key: 1}, slots) == :ok

    for _again <- 1..2 do
      assert Slots.give_back(:streams, slots) == :ok
      assert Slots.in_use(:streams, slots) == %{}
      assert Slots.in_use(:connections, slots) == %{"x" => 1}
    end

    assert Slots.give_back(:connections, slots) == :ok
    assert %{holders: holders} = :sys.get_state(slots)
    assert holders == %{}
  end

  test "with nobody counting, a slot is unavailable and giving one back is nothing" do
    assert Slots.take(:streams, "a", %{key: 1}, :no_such_counter) == {:error, :unavailable}
    assert Slots.give_back(:streams, :no_such_counter) == :ok
  end

  test "a proxy may hold all the listener takes but one address's share, however its address is written" do
    settings = [
      console_max_connections: 5,
      console_max_connections_per_ip: 2,
      console_proxy_addresses: [{10, 1, 1, 1}]
    ]

    for {key, value} <- settings, do: Application.put_env(:malachi, key, value)
    on_exit(fn -> for {key, _value} <- settings, do: Application.delete_env(:malachi, key) end)

    admit = fn address -> fn -> ConnectionCap.admit(address) end |> holder() |> elem(1) end
    mapped = {0, 0, 0, 0, 0, 0xFFFF, 0x0A01, 0x0101}
    assert Enum.map([{10, 1, 1, 1}, mapped, {10, 1, 1, 1}, mapped], admit) == [:ok, :ok, :ok, :refused]
    assert for(_client <- 1..3, do: admit.({10, 2, 2, 2})) == [:ok, :ok, :refused]

    # a host's whole /64 is one client
    block = for host <- 1..3, do: {0x2001, 0xDB8, 0, 1, 0, 0, 0, host}
    assert Enum.map(block, admit) == [:ok, :ok, :refused]
  end
end
