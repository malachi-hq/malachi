defmodule Malachi.Cluster.HealWiringTest do
  # Where the heal pass runs, which is where a single-copy segment whose tail rotted gets sealed: on a single
  # node, on every vnode this node leads, and in a cluster at any replication factor, one included. Only the
  # in-memory measurement mode runs without one.
  #
  # Not async: the replication factor is application environment, read when the children are built.
  use ExUnit.Case, async: false

  alias Malachi.Application, as: App
  alias Malachi.Cluster.HealCoordinator

  setup do
    previous = Application.fetch_env(:malachi, :log_replication_factor)
    Application.put_env(:malachi, :log_replication_factor, 1)

    on_exit(fn ->
      case previous do
        {:ok, value} -> Application.put_env(:malachi, :log_replication_factor, value)
        :error -> Application.delete_env(:malachi, :log_replication_factor)
      end
    end)
  end

  defp healer(children) do
    Enum.find_value(children, fn
      %{id: Malachi.LogHealer, start: {HealCoordinator, :start_link, [opts]}} -> opts
      _other -> nil
    end)
  end

  test "a single node is a cluster of one member, and runs the heal pass at RF 1" do
    cluster = Malachi.Config.log_cluster(nil, 1)
    assert cluster

    assert opts = healer(App.coordinator_children(cluster, nil))
    assert opts[:replication_factor] == 1
    assert opts[:name] == Malachi.LogHealer
  end

  test "a cluster named by the operator runs it at RF 1 too" do
    assert healer(App.coordinator_children(:orders_meta, nil))[:replication_factor] == 1
  end

  test "each vnode this node leads runs one, at RF 1" do
    assert [%{id: Malachi.LogVnodeCoordinatorTree}] = App.coordinator_children(:malachi_log, [:v0, :v1])

    assert opts = healer(App.vnode_coordinator_children(:v0))
    assert opts[:replication_factor] == 1
    assert opts[:label] == inspect(:v0)
  end

  test "only the in-memory measurement mode runs without one" do
    assert Malachi.Config.log_cluster(nil, 4) == nil
    refute healer(App.coordinator_children(nil, nil))
  end
end
