defmodule Malachi.Cluster.LeaseHolderReleaseTest do
  @moduledoc """
  A holder over a real lease (`Malachi.Cluster.LeaseServer` on ra), stopped by its supervisor: whether
  another candidate can take the lease at once, or has to wait for it to expire.

  `async: false`: ra is global (one data directory, on-disk Raft logs), as in `LeaseServerTest`.
  """
  use ExUnit.Case, async: false

  alias Malachi.Application, as: App
  alias Malachi.Cluster.LeaseHolder
  alias Malachi.Cluster.LeaseServer
  alias Malachi.Cluster.LeaseWork

  # long enough that the lease never expires during a test: taking it is then only possible if released
  @duration 60_000
  # generous, so a slow runner does not turn a release into an expiry
  @release_timeout 10_000

  defp start_lease do
    name = :"lease_#{System.unique_integer([:positive])}"
    {:ok, server_id} = LeaseServer.start(name)
    on_exit(fn -> LeaseServer.delete(name) end)
    server_id
  end

  # The holder as Malachi.Application wires it, over `server` and a marker of the test's own.
  defp start_holder(server, lease_work) do
    name = :"lease_holder_#{System.unique_integer([:positive])}"
    candidate = node()

    opts = [
      name: name,
      renew: fn ->
        case LeaseServer.acquire_or_renew(server, candidate, @duration) do
          {:ok, {:ok, fence}} -> {:ok, fence}
          {:ok, {:error, {:held, _holder}}} -> {:error, :held}
          {:error, _reason} -> {:error, :unavailable}
        end
      end,
      release: fn fence ->
        App.release_lease(fence, &LeaseServer.release(server, candidate, &1, @release_timeout), lease_work)
      end,
      retry_period_ms: 600_000,
      renew_deadline_ms: 10_000
    ]

    # the supervisor waits for the release, however slow, rather than killing the holder mid-release
    start_supervised!(%{
      id: name,
      start: {LeaseHolder, :start_link, [opts]},
      restart: :temporary,
      shutdown: @release_timeout + 1_000
    })

    name
  end

  defp fresh_marker do
    key = {__MODULE__, make_ref()}
    on_exit(fn -> :persistent_term.erase(key) end)
    LeaseWork.init(key: key)
    [key: key]
  end

  test "a leader stopped by its supervisor hands the lease back, and the next candidate takes it at once" do
    server = start_lease()
    holder = start_holder(server, fresh_marker())
    assert {:leader, fence} = LeaseHolder.tick_now(holder)

    :ok = stop_supervised!(holder)

    assert {:ok, {:ok, next}} = LeaseServer.acquire_or_renew(server, :other_node, @duration)
    assert next == fence + 1
  end

  test "a leader stopped while its node's lease work may still land keeps the lease until it expires" do
    server = start_lease()
    lease_work = fresh_marker()
    holder = start_holder(server, lease_work)
    assert {:leader, _fence} = LeaseHolder.tick_now(holder)

    # work under the lease that ended just now: its tail may still land
    LeaseWork.run(fn -> :ok end, lease_work)
    :ok = stop_supervised!(holder)

    assert {:ok, {:error, {:held, holder_node}}} = LeaseServer.acquire_or_renew(server, :other_node, @duration)
    assert holder_node == node()
  end
end
