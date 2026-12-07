defmodule Malachi.Cluster.VnodeMemberMultinodeTest do
  # The repair of counted members and the removal of stray servers, over real ra on peer nodes.
  use ExUnit.Case, async: false

  @moduletag :multinode

  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.Rebalance
  alias Malachi.Cluster.VnodeMember
  alias Malachi.Metadata
  alias Malachi.Test.Distribution
  alias Malachi.Test.TmpDir

  @machine {:module, Malachi.Cluster.MetadataMachine, %{}}

  setup_all do
    :ok = Distribution.ensure_started()
    {:ok, _} = Application.ensure_all_started(:ra)
    :ok
  end

  defp start_peer do
    {peer, node, name} = Distribution.start_peer("repair")
    {:ok, _} = :erpc.call(node, :application, :ensure_all_started, [:ra])
    data_dir = String.to_charlist(TmpDir.path("malachi_ra_repair_#{name}"))
    {:ok, _} = :erpc.call(node, :ra, :start_in, [data_dir])
    {peer, node}
  end

  defp retry(fun, remaining_ms \\ 10_000) do
    case fun.() do
      {:ok, _value} = ok -> ok
      _other when remaining_ms > 0 -> Process.sleep(100) && retry(fun, remaining_ms - 100)
      other -> other
    end
  end

  defp command(vnode, node, name), do: retry(fn -> MetadataServer.command({vnode, node}, {:create_topic, name, 4}) end)

  defp roles(vnode, nodes) do
    {:ok, roles} =
      retry(fn ->
        case Rebalance.member_roles(Enum.map(nodes, &{vnode, &1}), &Rebalance.no_budget/0) do
          {:ok, roles, _leader} -> {:ok, roles}
          other -> other
        end
      end)

    roles
  end

  defp local_topic(vnode, node, name) do
    case RaCluster.local_query({vnode, node}, &Function.identity/1) do
      {:ok, state} ->
        case Metadata.get_topic(Metadata.normalize(state), name) do
          nil -> {:error, :not_applied_yet}
          topic -> {:ok, topic}
        end

      error ->
        error
    end
  end

  defp uid_on(node, vnode), do: :erpc.call(node, :ra_directory, :uid_of, [:default, vnode])

  # A vnode on node_a and node_b with a topic, that also counts node_d as a voter with no server on it:
  # the member whose data was lost after it had acknowledged entries.
  defp vnode_with_counted_unregistered do
    {peer_a, node_a} = start_peer()
    {peer_b, node_b} = start_peer()
    {peer_d, node_d} = start_peer()
    vnode = :"vn_#{System.unique_integer([:positive])}"

    {:ok, _server} = :erpc.call(node_a, MetadataServer, :start, [vnode, [node_a, node_b]])
    {:ok, {:ok, _root}} = command(vnode, node_a, "t")
    {:ok, _reply, _leader} = :ra.add_member([{vnode, node_a}, {vnode, node_b}], {vnode, node_d})
    {:ok, {:ok, _root}} = command(vnode, node_a, "u")

    %{vnode: vnode, a: {peer_a, node_a}, b: {peer_b, node_b}, d: {peer_d, node_d}}
  end

  test "a counted voter with no server is demoted, recreated, caught up and promoted, and then holds a quorum" do
    %{vnode: vnode, a: {peer_a, node_a}, b: {_peer_b, node_b}, d: {_peer_d, node_d}} = vnode_with_counted_unregistered()
    assert uid_on(node_d, vnode) == :undefined

    assert VnodeMember.repair_member(vnode, node_d, [node_a, node_b, node_d]) == :ok

    assert %{membership: :voter, uid: uid} = roles(vnode, [node_a, node_b])[node_d]
    assert is_binary(uid)
    assert uid_on(node_d, vnode) == uid
    assert {:ok, %{name: "u"}} = retry(fn -> local_topic(vnode, node_d, "u") end)

    # with node_a gone, node_b and the repaired node_d are a quorum of three
    :peer.stop(peer_a)
    assert {:ok, {:ok, _root}} = command(vnode, node_b, "after")
    assert {:ok, %{name: "after"}} = retry(fn -> local_topic(vnode, node_d, "after") end)
  end

  test "with no quorum without the member, nothing is sent nor created until there is one" do
    %{vnode: vnode, a: {_peer_a, node_a}, b: {_peer_b, node_b}, d: {_peer_d, node_d}} =
      vnode_with_counted_unregistered()

    # node_b stops answering: with node_d's server gone the group has no quorum, so no read settles
    :ok = :erpc.call(node_b, :sys, :suspend, [vnode])
    budget = Rebalance.capped_budget(&Rebalance.no_budget/0, System.monotonic_time(:millisecond) + 3_000)

    assert {:error, _unsettled} = VnodeMember.repair_member(vnode, node_d, [node_a, node_b, node_d], budget: budget)
    assert uid_on(node_d, vnode) == :undefined
    assert %{membership: :voter, uid: nil} = roles_from_leader(vnode, node_a)[node_d]

    :ok = :erpc.call(node_b, :sys, :resume, [vnode])

    assert {:ok, :ok} =
             retry(fn -> {VnodeMember.repair_member(vnode, node_d, [node_a, node_b, node_d]), :ok} |> ok_or_error() end)

    assert %{membership: :voter, uid: uid} = roles(vnode, [node_a, node_b])[node_d]
    assert uid_on(node_d, vnode) == uid
  end

  defp ok_or_error({:ok, :ok}), do: {:ok, :ok}
  defp ok_or_error({other, :ok}), do: {:error, other}

  # The leader's view, read without retrying through a member that may be suspended.
  defp roles_from_leader(vnode, node) do
    case Rebalance.member_roles([{vnode, node}], &Rebalance.no_budget/0) do
      {:ok, roles, _leader} -> roles
      _unread -> %{}
    end
  end

  test "a counted voter whose server runs under another uid is announced under that uid, promoted, and votes" do
    {_peer_a, node_a} = start_peer()
    {_peer_b, node_b} = start_peer()
    {_peer_d, node_d} = start_peer()
    vnode = :"vn_#{System.unique_integer([:positive])}"

    {:ok, _server} = :erpc.call(node_a, MetadataServer, :start, [vnode, [node_a, node_b]])
    {:ok, {:ok, _root}} = command(vnode, node_a, "t")

    ids = [{vnode, node_a}, {vnode, node_b}]
    {:ok, _reply, _leader} = :ra.add_member(ids, %{id: {vnode, node_d}, uid: "COUNTED", membership: :voter})
    conf = %{id: {vnode, node_d}, uid: "RUNNING", membership: :promotable}
    :ok = :erpc.call(node_d, :ra, :start_server, [:default, vnode, conf, @machine, ids])

    assert VnodeMember.repair_member(vnode, node_d, [node_a, node_b, node_d]) == :ok
    assert %{membership: :voter, uid: "RUNNING"} = roles(vnode, [node_a, node_b])[node_d]
    # its own view now matches the group's: it believes itself a voter, so it votes
    assert {:ok, :voter} = retry(fn -> {:ok, :erpc.call(node_d, :ra, :key_metrics, [{vnode, node_d}]).membership} end)
  end

  test "a member a rebalance removed before the repair reads it is never joined back" do
    %{vnode: vnode, a: {_peer_a, node_a}, b: {_peer_b, node_b}, d: {_peer_d, node_d}} =
      vnode_with_counted_unregistered()

    assert Rebalance.ra_remove_member(vnode, node_d, [node_a, node_b, node_d]) == :ok
    assert VnodeMember.repair_member(vnode, node_d, [node_a, node_b, node_d]) == {:error, {:not_counted, node_d}}
    refute Map.has_key?(roles(vnode, [node_a, node_b]), node_d)
    assert uid_on(node_d, vnode) == :undefined
  end

  test "metadata commands sent while a member is repaired all commit" do
    %{vnode: vnode, a: {_peer_a, node_a}, b: {_peer_b, node_b}, d: {_peer_d, node_d}} =
      vnode_with_counted_unregistered()

    writer =
      Task.async(fn ->
        for i <- 1..20, do: {i, command(vnode, node_a, "during-#{i}")}
      end)

    assert VnodeMember.repair_member(vnode, node_d, [node_a, node_b, node_d]) == :ok
    results = Task.await(writer, 60_000)
    assert Enum.all?(results, &match?({_i, {:ok, {:ok, _root}}}, &1))

    for i <- 1..20, do: assert({:ok, _topic} = retry(fn -> local_topic(vnode, node_d, "during-#{i}") end))
  end

  test "a server running outside its group is removed; a counted member is left alone" do
    {_peer_a, node_a} = start_peer()
    {_peer_b, node_b} = start_peer()
    {_peer_c, node_c} = start_peer()
    vnode = :"vn_#{System.unique_integer([:positive])}"

    {:ok, _server} = :erpc.call(node_a, MetadataServer, :start, [vnode, [node_a, node_b]])
    {:ok, {:ok, _root}} = command(vnode, node_a, "t")

    # a server on node_c that believes itself a voter of a group that never counted it
    ids = [{vnode, node_a}, {vnode, node_b}, {vnode, node_c}]
    :ok = :erpc.call(node_c, :ra, :start_server, [:default, vnode, %{id: {vnode, node_c}, uid: "STRAY"}, @machine, ids])

    assert :erpc.call(node_c, VnodeMember, :remove_uncounted, [vnode, "STRAY", [node_a, node_b]]) == :ok
    assert uid_on(node_c, vnode) == :undefined

    counted_uid = uid_on(node_b, vnode)

    assert :erpc.call(node_b, VnodeMember, :remove_uncounted, [vnode, counted_uid, [node_a]]) ==
             {:error, {:stale_server, node_b}}

    assert uid_on(node_b, vnode) == counted_uid
    assert is_pid(:erpc.call(node_b, Process, :whereis, [vnode]))
  end

  test "a replaced uid's directory the group still counts with no uid is kept: it may be the only copy" do
    {_peer_d, node_d} = start_peer()
    vnode = :"vn_#{System.unique_integer([:positive])}"
    ids = [{vnode, node_d}]

    :ok =
      :erpc.call(node_d, :ra, :start_server, [:default, vnode, %{id: {vnode, node_d}, uid: "OLDUID"}, @machine, ids])

    :ok = :erpc.call(node_d, :ra, :stop_server, [:default, {vnode, node_d}])

    # a start over the stopped member, as a restart that formed the group before resuming it: ra replaces the
    # name with an empty server under a new uid, which the group counts as it did, an initial member
    :ok =
      :erpc.call(node_d, :ra, :start_server, [:default, vnode, %{id: {vnode, node_d}, uid: "NEWUID"}, @machine, ids])

    :ok = :ra.trigger_election({vnode, node_d})
    {:ok, _members} = retry(fn -> with {:ok, members, _leader} <- :ra.members({vnode, node_d}), do: {:ok, members} end)
    data_dir = :erpc.call(node_d, :ra_env, :server_data_dir, [:default, "OLDUID"]) |> to_string()

    assert :erpc.call(node_d, VnodeMember, :remove_replaced_dir, [vnode, "OLDUID", data_dir, [node_d]]) ==
             {:error, {:still_counted, node_d}}

    assert :erpc.call(node_d, File, :dir?, [data_dir])
  end

  test "the directory of a uid a repair replaced is removed, and ra starts again cleanly" do
    {_peer_a, node_a} = start_peer()
    {peer_d, node_d} = start_peer()
    vnode = :"vn_#{System.unique_integer([:positive])}"

    {:ok, _server} = :erpc.call(node_a, MetadataServer, :start, [vnode, [node_a, node_d]])
    {:ok, {:ok, _root}} = command(vnode, node_a, "t")
    old_uid = uid_on(node_d, vnode)
    :ok = :erpc.call(node_d, :ra, :stop_server, [:default, {vnode, node_d}])

    # what a repair does: demote d under a new uid, which node_a alone commits, then start its server
    # there as promotable under that uid, which ra registers over the stopped one
    {:ok, _reply, _leader} =
      :ra.add_member([{vnode, node_a}], %{id: {vnode, node_d}, uid: "NEWUID", membership: :promotable})

    conf = %{id: {vnode, node_d}, uid: "NEWUID", membership: :promotable}
    :ok = :erpc.call(node_d, :ra, :start_server, [:default, vnode, conf, @machine, [{vnode, node_a}, {vnode, node_d}]])

    assert {:ok, :voter} =
             retry(fn ->
               case roles(vnode, [node_a])[node_d] do
                 %{membership: :voter, uid: "NEWUID"} -> {:ok, :voter}
                 other -> {:error, other}
               end
             end)

    data_dir = :erpc.call(node_d, :ra_env, :server_data_dir, [:default, old_uid]) |> to_string()
    assert :erpc.call(node_d, File, :dir?, [data_dir])

    assert :erpc.call(node_d, VnodeMember, :remove_replaced_dir, [vnode, old_uid, data_dir, [node_a, node_d]]) ==
             :ok

    refute :erpc.call(node_d, File, :dir?, [data_dir])

    # ra comes back with only the new uid, and its server resumes and catches up
    :ok = :erpc.call(node_d, :application, :stop, [:ra])
    {:ok, _} = :erpc.call(node_d, :application, :ensure_all_started, [:ra])
    ra_root = data_dir |> Path.dirname() |> Path.dirname() |> String.to_charlist()
    {:ok, _} = :erpc.call(node_d, :ra, :start_in, [ra_root])
    assert uid_on(node_d, vnode) == "NEWUID"
    assert :ok = :erpc.call(node_d, :ra, :restart_server, [:default, {vnode, node_d}])
    {:ok, {:ok, _root}} = command(vnode, node_a, "after")
    assert {:ok, %{name: "after"}} = retry(fn -> local_topic(vnode, node_d, "after") end)
    :peer.stop(peer_d)
  end
end
