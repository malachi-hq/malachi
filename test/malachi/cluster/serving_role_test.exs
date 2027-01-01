defmodule Malachi.Cluster.ServingRoleTest do
  # async: false: the stage is one :persistent_term per node, which the boot reads.
  use ExUnit.Case, async: false

  alias Malachi.Cluster.MembershipServer
  alias Malachi.Cluster.ServingRole

  doctest ServingRole

  setup do
    previous = ServingRole.current()
    on_exit(fn -> :persistent_term.put({ServingRole, :attributes}, previous) end)
    :ok
  end

  test "the stages, from waiting to serving: each one names both attributes" do
    for stage <- [:waiting, :target, :serving] do
      assert ServingRole.attributes(stage) |> Map.keys() |> Enum.sort() == [:replica_target, :serving]
    end

    refute ServingRole.serving?(ServingRole.attributes(:waiting))
    refute ServingRole.replica_target?(ServingRole.attributes(:waiting))
    refute ServingRole.serving?(ServingRole.attributes(:target))
    assert ServingRole.replica_target?(ServingRole.attributes(:target))
    assert ServingRole.serving?(ServingRole.attributes(:serving))
    assert ServingRole.replica_target?(ServingRole.attributes(:serving))
  end

  test "a member that advertises neither, as an older build or a node that never waited, serves and takes replicas" do
    assert ServingRole.serving?(%{"rack" => "a"})
    assert ServingRole.replica_target?(%{"rack" => "a"})
  end

  test "put/1 keeps the stage for the next start of the membership server" do
    :ok = ServingRole.put(:waiting)
    assert ServingRole.current() == ServingRole.attributes(:waiting)
    :ok = ServingRole.put(:serving)
    assert ServingRole.current() == ServingRole.attributes(:serving)
  end

  test "advertise/2 merges the stage into what the running membership gossips, keeping the rest" do
    name = :"serving_role_#{System.unique_integer([:positive])}"
    self_ref = {:serving_role, name}

    start_supervised!(
      {MembershipServer, [name: name, self_ref: self_ref, peers: [], attributes: %{"rack" => "a"}]},
      id: name
    )

    :ok = ServingRole.advertise(:target, name)

    attributes = MembershipServer.attributes(name, self_ref)
    assert attributes["rack"] == "a"
    refute ServingRole.serving?(attributes)
    assert ServingRole.replica_target?(attributes)
    assert ServingRole.current() == ServingRole.attributes(:target)
  end

  test "advertise/2 with no membership running only keeps the stage" do
    assert ServingRole.advertise(:serving, :"absent_#{System.unique_integer([:positive])}") == :ok
    assert ServingRole.current() == ServingRole.attributes(:serving)
  end
end
