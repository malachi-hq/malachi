defmodule Malachi.Cluster.VerbatimMultinodeTest do
  # Verbatim replication over real BEAM nodes, behind its real gate: three peers that gossip what they support
  # and replicate the flag store. What a follower encodes is counted on its own node.
  #
  # async: false and tagged, like every test that starts peer nodes.
  use ExUnit.Case, async: false

  @moduletag :multinode
  @moduletag timeout: 180_000

  alias Malachi.BatchCodec
  alias Malachi.Cluster.Capabilities
  alias Malachi.Cluster.Catchup
  alias Malachi.Cluster.ClusterFlagsCache
  alias Malachi.Cluster.ClusterFlagsMachine
  alias Malachi.Cluster.ClusterFlagsServer
  alias Malachi.Cluster.MachineVersion
  alias Malachi.Cluster.Membership
  alias Malachi.Cluster.MembershipServer
  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Log.FrameRun
  alias Malachi.Log.Record
  alias Malachi.Test.RaPeers

  @membership :verbatim_mn_membership
  @replication :verbatim_mn_repl
  @timings [protocol_period: 50, ack_timeout: 50, indirect_timeout: 50, suspicion_timeout: 1_000]
  @encoders [{Record, :encode, 1}, {BatchCodec, :build, 2}]
  @check {FrameRun, :check, 1}

  setup_all do
    RaPeers.ensure_distribution()
  end

  # Three peers, each advertising its entry of `capabilities`, with a replication server each and one flag store.
  defp start_cluster(capabilities) do
    peers = for _ <- capabilities, do: RaPeers.start(nil)
    on_exit(fn -> Enum.each(peers, &RaPeers.stop/1) end)
    nodes = Enum.map(peers, & &1.node)

    for {node, advertised} <- Enum.zip(nodes, capabilities) do
      for app <- [:logger, :telemetry], do: {:ok, _} = :erpc.call(node, :application, :ensure_all_started, [app])
      :ok = :erpc.call(node, Logger, :configure, [[level: :none]])

      membership =
        [
          name: @membership,
          self_ref: {@membership, node},
          peers: for(peer <- nodes, peer != node, do: {@membership, peer}),
          attributes: Capabilities.attributes(%{}, advertised)
        ] ++ @timings

      {:ok, _pid} = :erpc.call(node, MembershipServer, :start, [membership])

      directory = Path.join(System.tmp_dir!(), "verbatim_mn_#{node}")
      on_exit(fn -> File.rm_rf!(directory) end)
      # Unlinked, or it would die with the short-lived worker that started it. No `:verbatim` option: the server
      # asks its own node's cluster flag.
      opts = [name: @replication, directory: directory]
      {:ok, _pid} = :erpc.call(node, GenServer, :start, [ReplicationServer, opts, [name: @replication]])

      for {module, _function, _arity} = mfa <- [@check | @encoders] do
        {:module, ^module} = :erpc.call(node, :code, :ensure_loaded, [module])
        1 = :erpc.call(node, :erlang, :trace_pattern, [mfa, true, [:call_count]])
      end
    end

    cluster = :"verbatim_mn_#{System.unique_integer([:positive])}"
    {:ok, _member} = RaCluster.start(ClusterFlagsMachine, cluster, nodes)

    assert RaPeers.eventually(fn ->
             Enum.all?(nodes, &(RaPeers.effective(&1, cluster) == MachineVersion.code_version()))
           end)

    assert RaPeers.eventually(fn ->
             view = :erpc.call(hd(nodes), MembershipServer, :view, [@membership])
             Enum.all?(nodes, &(Membership.status(view, {@membership, &1}) == :alive))
           end)

    %{nodes: nodes, cluster: cluster, refs: Enum.map(nodes, &{@replication, &1})}
  end

  defp enable(%{nodes: [first | _] = nodes, cluster: cluster}) do
    view = :erpc.call(first, MembershipServer, :view, [@membership])

    reads = fn node ->
      {Membership.status(view, {@membership, node}), Membership.attributes(view, {@membership, node})}
    end

    ClusterFlagsServer.enable({cluster, first}, "verbatim_replication", nodes, reads)
  end

  # What each node's periodic refresh does with what its own replica of the store holds.
  defp refresh(%{nodes: nodes, cluster: cluster}) do
    for node <- nodes, do: :ok = :erpc.call(node, ClusterFlagsCache, :adopt, [RaPeers.local_state(node, cluster)])
    for node <- nodes, do: :erpc.call(node, Catchup, :verbatim?, [:record])
  end

  defp count(node, mfas) do
    for mfa <- mfas, reduce: 0 do
      total ->
        {:call_count, calls} = :erpc.call(node, :erlang, :trace_info, [mfa, :call_count])
        total + calls
    end
  end

  defp reset(nodes) do
    for node <- nodes,
        mfa <- [@check | @encoders],
        do: :erpc.call(node, :erlang, :trace_pattern, [mfa, :restart, [:call_count]])
  end

  # 5 batches of 7, then one of 1: nothing a copy of records would cut the same way.
  defp produce([primary | _] = replica_set, segment, format) do
    sizes = [7, 7, 7, 7, 7, 1]

    Enum.reduce(sizes, 0, fn size, offset ->
      batch = for i <- 1..size, do: Record.new("v#{offset + i}", key: "k#{i}", timestamp: i)
      last = offset + size - 1
      assert {:ok, ^last} = ReplicationServer.replicate(primary, segment, replica_set, 0, batch, format)
      offset + size
    end)
  end

  defp digest(ref, segment, total) do
    0
    |> Stream.unfold(fn offset ->
      case ReplicationServer.read_frames(ref, segment, offset, total) do
        {:ok, run} -> {run.bytes, run.last + 1}
        :eof -> nil
      end
    end)
    |> Enum.join()
    |> then(&:crypto.hash(:sha256, &1))
  end

  defp holds?(ref, segment, total),
    do: RaPeers.eventually(fn -> ReplicationServer.end_offset(ref, segment) == total end)

  test "with the flag on, followers and later copies hold the primary's frames and encode nothing" do
    full = Capabilities.advertised()
    %{nodes: nodes, refs: refs} = context = start_cluster([full, full, full])
    [primary, follower, late] = refs
    followers = tl(nodes)

    # The control: with the flag off the same counters see every follower encode.
    reset(nodes)
    total = produce(refs, {{"off", 0}, 0}, :record)
    for ref <- refs, do: assert(holds?(ref, {{"off", 0}, 0}, total))
    for node <- followers, do: assert(count(node, @encoders) >= total)
    for node <- followers, do: assert(count(node, [@check]) == 0)

    assert enable(context) == :ok
    assert RaPeers.eventually(fn -> refresh(context) == [true, true, true] end)

    for {format, n} <- [record: 1, batch: 2] do
      pushed = {{"on", n}, 0}
      reset(nodes)
      total = produce(refs, pushed, format)
      for ref <- refs, do: assert(holds?(ref, pushed, total))
      for node <- followers, do: assert(count(node, @encoders) == 0)
      for node <- followers, do: assert(count(node, [@check]) == 6)
      assert [same] = refs |> Enum.map(&digest(&1, pushed, total)) |> Enum.uniq()
      assert is_binary(same)

      # A replica that was not in the set copies the segment, asking its own node's flag.
      copied = {{"copied", n}, 0}
      total = produce([primary, follower], copied, format)
      reset(nodes)
      args = [late, primary, copied, 0, total, [format: format]]
      assert {:ok, ^total} = :erpc.call(elem(late, 1), Catchup, :run, args)
      assert Enum.map(nodes, &count(&1, @encoders)) == [0, 0, 0]
      assert digest(late, copied, total) == digest(primary, copied, total)
    end
  end

  test "a node that does not advertise it blocks the flag and is never sent frames, until it does" do
    full = Capabilities.advertised()
    %{nodes: nodes, refs: refs} = context = start_cluster([full, full, full -- [:verbatim_replication]])
    [primary, follower, older] = refs
    laggard = List.last(nodes)

    # Gossip first has to bring the laggard's own list, or it would be refused as a node not heard of yet.
    assert RaPeers.eventually(fn -> enable(context) == {:error, {:unsupported, [laggard]}} end)
    assert refresh(context) == [false, false, false]

    segment = {{"mixed", 0}, 0}
    total = produce(refs, segment, :record)
    for ref <- refs, do: assert(holds?(ref, segment, total))

    copied = {{"mixed_copy", 0}, 0}
    copied_total = produce([primary, follower], copied, :record)
    args = [older, primary, copied, 0, copied_total, [format: :record]]
    assert {:ok, ^copied_total} = :erpc.call(hd(nodes), Catchup, :run, args)
    assert Enum.map(nodes, &count(&1, [@check])) == [0, 0, 0]

    :ok = :erpc.call(laggard, MembershipServer, :set_attributes, [@membership, Capabilities.attributes(%{}, full)])
    assert RaPeers.eventually(fn -> enable(context) == :ok end)

    # The primary has seen the flag and the others have not yet: they already apply what it sends.
    :ok =
      :erpc.call(hd(nodes), ClusterFlagsCache, :adopt, [RaPeers.local_state(hd(nodes), context.cluster)])

    reset(nodes)
    segment = {{"upgraded", 0}, 0}
    total = produce(refs, segment, :batch)
    for ref <- refs, do: assert(holds?(ref, segment, total))
    assert Enum.map(nodes, &count(&1, [@check])) == [0, 6, 6]
    assert digest(older, segment, total) == digest(primary, segment, total)
  end
end
