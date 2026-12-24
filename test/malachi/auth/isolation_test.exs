defmodule Malachi.Auth.IsolationTest do
  # What a node past its cutoff refuses and closes, and that it admits again. The majority is a stand-in here; the
  # question put to a real cluster is in the multinode test.
  #
  # async: false. The flag, the connections and the environment are the node's.
  use ExUnit.Case, async: false

  import Malachi.Test.PollingHelper, only: [wait_until!: 1]

  alias Malachi.AuditLog
  alias Malachi.Auth
  alias Malachi.Auth.Isolation
  alias Malachi.Auth.LockoutManager
  alias Malachi.Auth.UserStore
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.BackgroundWrites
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
    BackgroundWrites.await()
    assert LockoutManager.get_failed_attempts("app", "127.0.0.1") == 0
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

  test "the cutoff counts from the last time the majority was reached, not from the start", ctx do
    watcher = watch!(ctx, 1_000)
    Process.sleep(1_100)

    # reached now, and missed right after: the node has been up for longer than the cutoff, but not cut off for it
    send(watcher, :look)
    _ = :sys.get_state(watcher)
    majority(ctx, false)
    send(watcher, :look)
    _ = :sys.get_state(watcher)
    refute Isolation.isolated?()
  end

  test "an http login says the node is unavailable, and counts as no failure" do
    :persistent_term.put({Isolation, :isolated}, true)

    login = fn password ->
      AccessHelper.call(:dashboard, "POST", "/token", nil, body: %{username: "app", password: password})
    end

    failures = fn ->
      _ = :sys.get_state(AuditLog)
      Enum.count(AuditLog.get_events_by_user("app"), &(&1.event_type in [:auth_failure, :dashboard_auth_failure]))
    end

    before = failures.()

    for password <- ["app123", "wrong"],
        do: assert(%{status: 503, json: %{"type" => "errors.auth.unavailable"}} = login.(password))

    assert failures.() == before
  end

  test "no session opens for an identity proven by a certificate or a token either" do
    :persistent_term.put({Isolation, :isolated}, true)
    assert Auth.open_session("app", "127.0.0.1") == {:error, :node_isolated}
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

  test "the application starts the watch, which the setting turns on" do
    assert List.keymember?(Supervisor.which_children(Malachi.Supervisor), Isolation, 0)

    Application.put_env(:malachi, :isolated_node_cutoff_ms, 60_000)
    on_exit(fn -> Application.delete_env(:malachi, :isolated_node_cutoff_ms) end)
    watcher = start_supervised!(Isolation)
    :persistent_term.put({Isolation, :isolated}, true)
    send(watcher, :look)
    _ = :sys.get_state(watcher)
    # it asked the real store, which has its majority
    refute Isolation.isolated?()
  end

  test "this node's own store answers for its majority" do
    assert UserStore.majority_reached?(2_000)
  end
end
