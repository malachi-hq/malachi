defmodule Malachi.Auth.IsolationTest do
  # What a node past its cutoff refuses and closes, and that it admits again. The majority is a stand-in here; the
  # question put to a real cluster is in the multinode test.
  #
  # async: false. The flag, the connections and the environment are the node's.
  use ExUnit.Case, async: false

  import Malachi.Test.PollingHelper, only: [wait_until!: 1]

  alias Malachi.Auth.Isolation
  alias Malachi.Auth.LockoutManager
  alias Malachi.Auth.UserStore
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.TCPHelper

  setup do
    {:ok, reached} = Agent.start_link(fn -> true end)
    on_exit(fn -> :persistent_term.erase({Isolation, :isolated}) end)
    %{reached: reached}
  end

  defp watch!(ctx, cutoff_ms),
    do: start_supervised!({Isolation, cutoff_ms: cutoff_ms, reached?: fn -> Agent.get(ctx.reached, & &1) end})

  defp majority(ctx, reached?), do: Agent.update(ctx.reached, fn _ -> reached? end)

  defp login do
    {:ok, socket} = TCPHelper.connect()
    on_exit(fn -> :gen_tcp.close(socket) end)
    {socket, TCPHelper.authenticate_wire(socket, "app", "app123")}
  end

  test "past the cutoff everyone is closed and refused, and back with the majority admitted", ctx do
    viewer = AccessHelper.account!("isolation_viewer", [], :viewer)
    api_token = AccessHelper.api_token!("isolation_viewer", "isolated")
    topics = fn token -> AccessHelper.call(:console, "GET", "/api/v1/topics", token).status end
    for token <- [viewer, api_token], do: assert(topics.(token) == 200)

    {socket, {:ok, _token}} = login()
    watch!(ctx, 60)
    majority(ctx, false)

    assert {:error, :closed} = :gen_tcp.recv(socket, 0, 5_000)
    assert Isolation.isolated?()
    assert {_socket, {:error, "node_isolated"}} = login()
    assert LockoutManager.locked?("app", "127.0.0.1") == :not_locked
    for token <- [viewer, api_token], do: assert(topics.(token) == 503)
    assert UserStore.get_user("app") == {:error, :node_isolated}

    majority(ctx, true)
    wait_until!(fn -> not Isolation.isolated?() end)
    assert {_socket, {:ok, _token}} = login()
    for token <- [viewer, api_token], do: assert(topics.(token) == 200)
  end

  test "a silence shorter than the cutoff cuts nobody off", ctx do
    {socket, {:ok, _token}} = login()
    watcher = watch!(ctx, 60_000)
    majority(ctx, false)
    send(watcher, :look)
    send(watcher, :not_for_it)
    _ = :sys.get_state(watcher)

    refute Isolation.isolated?()
    assert {:error, :timeout} = :gen_tcp.recv(socket, 0, 100)
  end

  test "an isolation outlives a restart of the watch, until the majority is reached", ctx do
    # under way when the node was cut off, and let in just after
    {socket, {:ok, _token}} = login()
    :persistent_term.put({Isolation, :isolated}, true)
    majority(ctx, false)
    watcher = watch!(ctx, 60_000)
    send(watcher, :look)
    _ = :sys.get_state(watcher)
    assert Isolation.isolated?()
    assert {:error, :closed} = :gen_tcp.recv(socket, 0, 2_000)

    majority(ctx, true)
    send(watcher, :look)
    _ = :sys.get_state(watcher)
    refute Isolation.isolated?()
  end

  test "without a cutoff, the default, nothing is watched", _ctx do
    assert Isolation.start_link() == :ignore
    assert Process.whereis(Isolation) == nil
  end

  test "this node's own store answers for its majority" do
    assert UserStore.majority_reached?(2_000)
  end
end
