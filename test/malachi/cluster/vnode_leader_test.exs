defmodule Malachi.Cluster.VnodeLeaderTest do
  # async: false. ra is the node's.
  use ExUnit.Case, async: false

  alias Malachi.Cluster.MachineVersion
  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.VnodeLeader
  alias Malachi.Metadata

  @moduletag :capture_log
  @command {:retire_topic, 2}

  setup do
    vnode = :"vnode_leader_#{System.unique_integer([:positive])}"
    {:ok, server_id} = MetadataServer.start(vnode)
    on_exit(fn -> MetadataServer.delete(server_id) end)
    %{vnode: vnode, server_id: server_id}
  end

  # What the calls below reach on the leader.
  def echo(vnode, word), do: {vnode, node(), word}
  def hang(_vnode), do: Process.sleep(:infinity)
  def die(_vnode), do: exit(:broker_down)

  defp call(ctx, function, args, overrides \\ []) do
    opts = [
      locate: fn _topic -> {:ok, {ctx.vnode, ctx.server_id}} end,
      command: @command,
      timeout: 5_000,
      silence: :no_answer
    ]

    VnodeLeader.call("events", {__MODULE__, function, args}, Keyword.merge(opts, overrides))
  end

  test "the function runs on the leader, with the vnode before its arguments", ctx do
    assert call(ctx, :echo, ["hi"]) == {ctx.vnode, node(), "hi"}
  end

  test "a malformed topic is refused before the vnode is looked for" do
    opts = [locate: fn _topic -> flunk("located") end, command: @command, timeout: 1, silence: :no_answer]
    assert VnodeLeader.call("a\nb", {__MODULE__, :echo, ["hi"]}, opts) == {:error, :invalid_topic}
  end

  test "a topology that names no vnode is a control plane that is unavailable, by its reason", ctx do
    for {answer, reason} <- [
          {:split_in_progress, :split_in_progress},
          {:no_topology, :no_topology},
          {{:topology_unreachable, :timeout}, :no_topology}
        ] do
      assert call(ctx, :echo, ["hi"], locate: fn _topic -> {:error, answer} end) ==
               {:error, {:control_plane_unavailable, reason}}
    end
  end

  test "a vnode nobody leads is unavailable", ctx do
    nobody = {:ok, {ctx.vnode, {:vnode_leader_nobody, node()}}}

    assert call(ctx, :echo, ["hi"], locate: fn _topic -> nobody end) ==
             {:error, {:control_plane_unavailable, :no_leader}}
  end

  test "an answer that does not come is given the caller's reason", ctx do
    assert call(ctx, :hang, [], timeout: 50) == {:error, {:control_plane_unavailable, :no_answer}}
    assert call(ctx, :die, [], silence: :outcome_unknown) == {:error, {:control_plane_unavailable, :outcome_unknown}}
  end

  test "a leader without the function is one whose vnode cannot apply the command", ctx do
    assert call(ctx, :from_a_later_release, []) == {:error, {:unsupported_command, @command, 14, nil}}
  end

  test "the state is read from the vnode, and a vnode that does not answer has no quorum", ctx do
    {:ok, {:ok, root}} = MetadataServer.command(ctx.server_id, {:create_topic, "events", 4})
    assert {:ok, metadata} = VnodeLeader.read(ctx.server_id)
    assert Metadata.ranges_of_topic(metadata, "events") |> Enum.map(& &1.id) == [root]

    assert VnodeLeader.read({:vnode_leader_nobody, node()}) == {:error, {:control_plane_unavailable, :no_quorum}}
  end

  test "a command is judged by the version the vnode runs", ctx do
    {:ok, _metadata} = VnodeLeader.read(ctx.server_id)
    assert VnodeLeader.check_command(ctx.server_id, @command) == :ok

    assert VnodeLeader.check_command({:vnode_leader_nobody, node()}, @command) ==
             {:error, {:control_plane_unavailable, :no_quorum}}

    Application.put_env(:malachi, :ra_machine_version_pin, 13)
    on_exit(fn -> Application.delete_env(:malachi, :ra_machine_version_pin) end)
    pinned = :"vnode_leader_pinned_#{System.unique_integer([:positive])}"
    {:ok, server_id} = MetadataServer.start(pinned)
    on_exit(fn -> MetadataServer.delete(server_id) end)

    {:ok, _metadata} = VnodeLeader.read(server_id)
    assert MachineVersion.effective_version(server_id) == 13
    assert VnodeLeader.check_command(server_id, @command) == {:error, {:unsupported_command, @command, 14, 13}}
  end
end
