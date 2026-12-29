defmodule Malachi.BlockedRangesTest do
  # The seal of a blocked range, over a real vnode and real replication servers on this node, one of which may be a
  # stand-in for a node that is gone. What lies between the steps of a seal is reached through the service's seams:
  # `live_brokers` runs before the replicas are asked, and `apply_command` between the fence and the command.
  #
  # async: false. ra, the audit log and the application env are the node's.
  use ExUnit.Case, async: false
  doctest Malachi.BlockedRanges

  alias Malachi.AuditLog
  alias Malachi.BlockedRanges
  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Log.Expiry
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Test.PollingHelper
  alias Malachi.Test.SilentRaMember
  alias Malachi.Test.TmpDir
  alias Malachi.Text

  defmodule OlderReplica do
    # A replication server of a release from before the seal: any request it does not know gets this answer.
    use GenServer

    def init(nil), do: {:ok, nil}
    def handle_call(_request, _from, state), do: {:reply, {:error, :unknown_call}, state}
  end

  @moduletag :capture_log
  @topic "events"
  @id {{@topic, 0}, 0}
  @accept %{unknown_loss: true, groups_beyond: []}
  @refuse %{unknown_loss: false, groups_beyond: []}

  setup do
    vnode = :"blocked_ranges_#{System.unique_integer([:positive])}"
    {:ok, server_id} = MetadataServer.start(vnode)
    on_exit(fn -> MetadataServer.delete(server_id) end)
    {:ok, {:ok, _root}} = MetadataServer.command(server_id, {:create_topic, @topic, 4})
    %{vnode: vnode, server_id: server_id}
  end

  defp server!(opts \\ []) do
    directory = opts[:directory] || TmpDir.path("malachi_blocked_ranges")
    on_exit(fn -> File.rm_rf!(directory) end)
    name = opts[:name] || :"blocked_repl_#{System.unique_integer([:positive])}"
    child = {ReplicationServer, [name: name, directory: directory] ++ Keyword.take(opts, [:follow_timeout])}
    start_supervised!(child, id: name)
    %{ref: {name, node()}, name: name, directory: directory}
  end

  defp gone(name), do: {name, :"#{name}@gone.test"}
  defp records(values), do: Enum.map(values, &Record.new/1)

  # `opened_by` names the process of the primary, as a frontend that knows it does.
  defp register!(ctx, set, opened_by \\ nil) do
    command =
      if opened_by,
        do: Metadata.register_command({@topic, 0}, @id, set, 0, :record, opened_by),
        else: Metadata.register_command({@topic, 0}, @id, set, 0, :record)

    {:ok, :ok} = MetadataServer.command(ctx.server_id, command)
    :ok
  end

  defp identity(%{name: name}), do: :sys.get_state(name).identity

  # Primary and one follower gone: the follower left holds "a" and "b".
  defp primary_lost(ctx) do
    follower = server!()
    set = [gone(:primary), follower.ref, gone(:other)]
    register!(ctx, set)
    {:ok, 1} = ReplicationServer.follow(follower.ref, @id, 0, records(["a", "b"]))
    Map.merge(ctx, %{follower: follower, set: set, live: [follower.ref]})
  end

  # The primary is left, with "a" and "b" acknowledged by a follower that then went away, and `retries` past them.
  defp primary_left(ctx, retries) do
    primary = server!()
    follower = server!()
    set = [primary.ref, follower.ref, gone(:other)]
    register!(ctx, set)
    {:ok, 1} = ReplicationServer.replicate(primary.ref, @id, set, 0, records(["a", "b"]))
    stop_supervised!(follower.name)
    # Only the retries are meant to run out of time: a wait this short would fail the write above on a busy machine.
    :sys.replace_state(primary.name, &%{&1 | follow_timeout: 20})
    ctx = Map.merge(ctx, %{primary: primary, follower: follower, set: set, live: [primary.ref]})
    Enum.each(retries, &retry(ctx, &1))
    ctx
  end

  defp retry(ctx, value) do
    {:error, _no_quorum} = ReplicationServer.replicate(ctx.primary.ref, @id, ctx.set, 0, records([value]))
    :ok
  end

  defp seams(ctx, overrides \\ []) do
    Keyword.merge(
      [
        locate: fn _topic -> {:ok, {ctx.vnode, ctx.server_id}} end,
        live_brokers: fn -> ctx.live end,
        replica_floor: fn -> nil end,
        check_placement: fn _live, _policy -> :ok end,
        apply_command: fn command -> submit(ctx, command) end
      ],
      overrides
    )
  end

  defp submit(ctx, command) do
    with {:ok, reply} <- MetadataServer.command(ctx.server_id, command), do: reply
  end

  defp inspect_range(ctx, offset \\ nil, overrides \\ []),
    do: BlockedRanges.inspect_range(@topic, 0, offset, seams(ctx, overrides))

  defp view!(ctx, offset \\ nil) do
    {:ok, view} = inspect_range(ctx, offset)
    view
  end

  defp seal(ctx, view, acceptance \\ @accept, overrides \\ []),
    do: BlockedRanges.seal(view, acceptance, "ops", seams(ctx, overrides))

  defp segment(ctx) do
    {:ok, segment} = MetadataServer.query(ctx.server_id, &Metadata.get_segment(&1, @id))
    segment
  end

  defp fenced?(%{ref: ref}) do
    {:ok, fenced} = ReplicationServer.fenced_segments(ref, [{@id, 0}])
    Map.has_key?(fenced, @id)
  end

  defp untouched(ctx, copy) do
    assert segment(ctx).state == :active
    refute fenced?(copy)
  end

  defp commit!(ctx, group, offset),
    do:
      {:ok, :ok} = MetadataServer.command(ctx.server_id, {:commit_offset, group, @topic, %{{@topic, 0} => {0, offset}}})

  defp events(type) do
    _ = :sys.get_state(AuditLog)
    Enum.filter(AuditLog.get_events_by_user("ops"), &(&1.event_type == type))
  end

  describe "with the primary gone" do
    test "the range is sealed at the furthest surviving end, and what may be lost is declared", ctx do
      ctx = primary_lost(ctx)
      commit!(ctx, "billing", 7)
      view = view!(ctx)

      assert %{offset: 2, assessment: %{acknowledged_loss: :unknown, records: {5, :gte}, lost_end: next}} = view
      assert next > 2
      assert view.evidence[gone(:primary)] == :down

      assert {:ok, %{offset: 2}} = seal(ctx, view)

      count = next - 2
      assert %{state: :sealed, length: ^next, lost: [{2, ^count, :upper_bound}]} = segment(ctx)
      assert hd(segment(ctx).replica_set) == ctx.follower.ref
      assert Metadata.sealed_blocked?(segment(ctx))
      assert fenced?(ctx.follower)
    end

    test "the intent and the outcome are audited, with what was given up", ctx do
      ctx = primary_lost(ctx)
      before = length(events(:range_sealed))
      view = view!(ctx)
      assert {:ok, _view} = BlockedRanges.seal(view, @accept, "ops", [audit_id: "req-1"] ++ seams(ctx))

      assert %{status: :success, metadata: metadata} =
               Enum.find(events(:range_sealed), &(&1.metadata[:audit_id] == "req-1"))

      assert %{offset: 2, segment: 0, range: 0, acknowledged_loss: :unknown, records_lost: %{relation: :gte}} = metadata
      assert metadata.offsets_declared_lost == metadata.next_offset - 2
      assert Map.values(metadata.replicas) |> Enum.sort() == [2, :down, :down]
      assert Enum.any?(events(:range_seal_started), &(&1.metadata[:audit_id] == "req-1"))
      assert length(events(:range_sealed)) == before + 1
    end

    test "a copy the membership lost sight of, but that still answers, is asked and sealed on", ctx do
      ctx = primary_lost(ctx)
      set = [gone(:primary), ctx.follower.name, gone(:other)]
      {:ok, :ok} = MetadataServer.command(ctx.server_id, {:set_segment_replicas, @id, set})
      ctx = %{ctx | live: [gone(:spare)]}

      assert {:ok, %{offset: 2}} = seal(ctx, view!(ctx))
      assert hd(segment(ctx).replica_set) == ctx.follower.name
    end

    test "only the furthest surviving end is taken", ctx do
      ctx = primary_lost(ctx)
      for offset <- [0, 1, 3], do: assert(inspect_range(ctx, offset) == {:error, {:offset_not_accepted, 2}})
      assert {:ok, %{offset: 2}} = inspect_range(ctx, 2)
    end

    test "an unknown loss has to be accepted, before anything is fenced", ctx do
      ctx = primary_lost(ctx)

      assert seal(ctx, view!(ctx), @refuse) == {:error, {:loss_not_accepted, %{unknown: true, groups_beyond: 0}}}
      untouched(ctx, ctx.follower)
    end

    test "a group past everything declared lost has to be accepted by name", ctx do
      ctx = primary_lost(ctx)
      far = view!(ctx).assessment.lost_end + 1
      commit!(ctx, "far", far)
      commit!(ctx, <<0xFF, "x">>, far)
      view = view!(ctx)

      assert [{"far", ^far}, {<<0xFF, "x">>, ^far}] = view.assessment.groups_beyond
      assert seal(ctx, view) == {:error, {:loss_not_accepted, %{unknown: false, groups_beyond: 2}}}
      untouched(ctx, ctx.follower)

      # a name no request can carry is accepted as it is shown
      names = ["far", Text.printable(<<0xFF, "x">>)]
      assert {:ok, _view} = seal(ctx, view, %{@accept | groups_beyond: names})
    end

    test "a follower that took a record since is left alone, and the seal is refused", ctx do
      ctx = primary_lost(ctx)
      view = view!(ctx)
      {:ok, 2} = ReplicationServer.follow(ctx.follower.ref, @id, 2, records(["c"]))

      assert seal(ctx, view) == {:error, {:offset_not_accepted, 3}}
      untouched(ctx, ctx.follower)
      assert Enum.any?(events(:range_sealed), &(&1.status == :failure and &1.metadata.reason =~ "offset_not_accepted"))
    end

    test "a follower that takes a record while the seal decides is not fenced", ctx do
      ctx = primary_lost(ctx)
      view = view!(ctx)

      # runs once the copies have answered, before the first fence
      late = fn ->
        {:ok, 2} = ReplicationServer.follow(ctx.follower.ref, @id, 2, records(["c"]))
        nil
      end

      assert seal(ctx, view, @accept, replica_floor: late) == {:error, :seal_state_changed}
      untouched(ctx, ctx.follower)
    end

    test "a copy that is gone by its fence is refused as nothing done, since nothing was fenced", ctx do
      ctx = primary_lost(ctx)
      view = view!(ctx)

      # runs once the copies have answered, before the first fence
      gone = fn ->
        :ok = ReplicationServer.delete(ctx.follower.ref, @id)
        nil
      end

      assert seal(ctx, view, @accept, replica_floor: gone) == {:error, :seal_state_changed}
      untouched(ctx, ctx.follower)
    end

    test "a view that nothing changed keeps its plan code, and one that moved does not", ctx do
      ctx = primary_lost(ctx)
      code = BlockedRanges.plan_code(view!(ctx))
      assert code =~ ~r/^[0-9a-f]{12}$/
      assert BlockedRanges.plan_code(view!(ctx)) == code

      {:ok, 2, _sizes} = ReplicationServer.seal(ctx.follower.ref, @id, 0)
      refute BlockedRanges.plan_code(view!(ctx)) == code
    end

    test "a copy somebody else fenced since is not the one that was shown", ctx do
      ctx = primary_lost(ctx)
      view = view!(ctx)
      {:ok, 2, _sizes} = ReplicationServer.seal(ctx.follower.ref, @id, 0)
      assert seal(ctx, view) == {:error, :seal_state_changed}
      assert segment(ctx).state == :active
    end
  end

  describe "with the primary left" do
    test "a producer that keeps retrying does not stale the view, and what it left is cut", ctx do
      ctx = primary_left(ctx, ["c"])
      view = view!(ctx, 2)
      retry(ctx, "d")

      assert view!(ctx, 2).fingerprint == view.fingerprint
      assert {:ok, %{evidence: evidence}} = seal(ctx, view)
      assert {:ok, %{end_offset: 4}} = evidence[ctx.primary.ref]
      assert {:ok, read} = ReplicationServer.read(ctx.primary.ref, @id, 0, 10)
      assert Enum.map(read, & &1.value) == ["a", "b"]
      assert Metadata.readable_end(segment(ctx)) == 2
    end

    test "with proof that nothing acknowledged is lost, no loss is declared or asked about", ctx do
      # its only write is one that no quorum answers
      primary = server!(follow_timeout: 20)
      set = [primary.ref, gone(:one), gone(:two)]
      register!(ctx, set, identity(primary))
      {:error, _no_quorum} = ReplicationServer.replicate(primary.ref, @id, set, 0, records(["a"]))
      ctx = Map.merge(ctx, %{primary: primary, set: set, live: [primary.ref]})

      view = view!(ctx)
      assert %{acknowledged_loss: :none, records: {0, :eq}, lost_end: 1} = view.assessment
      assert {:ok, _view} = seal(ctx, view, @refuse)
      assert %{state: :sealed, length: 1, lost: []} = segment(ctx)
    end

    test "a seal that loses nothing says when its messages expire", ctx do
      at = 1_800_000_000_000
      primary = server!()
      follower = server!()
      set = [primary.ref, follower.ref, gone(:other)]
      register!(ctx, set, identity(primary))
      stamped = for value <- ["a", "b"], do: Record.new(value, headers: [{Expiry.stamp_header(), "#{at}"}])
      {:ok, 1} = ReplicationServer.replicate(primary.ref, @id, set, 0, stamped)
      stop_supervised!(follower.name)
      ctx = Map.merge(ctx, %{primary: primary, set: set, live: [primary.ref]})

      assert {:ok, _view} = seal(ctx, view!(ctx), @refuse)
      assert %{state: :sealed, length: 2, lost: []} = segment(ctx)
      assert Metadata.expiry(segment(ctx)) == {:all, at}
    end

    test "a primary restarted since cannot vouch for its tail, so the lower offset is refused", ctx do
      ctx = primary_left(ctx, ["c"])
      view = view!(ctx, 2)
      stop_supervised!(ctx.primary.name)
      _ = server!(name: ctx.primary.name, directory: ctx.primary.directory)

      assert seal(ctx, view) == {:error, {:offset_not_accepted, 3}}
      untouched(ctx, ctx.primary)
    end
  end

  describe "with several copies left of five" do
    # The primary and one follower answer; a seal without an operator needs three.
    defp five(ctx, opened_by) do
      # its only write is one that no quorum answers
      primary = server!(follow_timeout: 20)
      follower = server!()
      set = [primary.ref, follower.ref, gone(:a), gone(:b), gone(:c)]
      register!(ctx, set, if(opened_by == :this_process, do: identity(primary)))
      {:error, _no_quorum} = ReplicationServer.replicate(primary.ref, @id, set, 0, records(["a", "b"]))
      ctx = Map.merge(ctx, %{primary: primary, follower: follower, set: set, live: [primary.ref, follower.ref]})
      await_end(follower.ref, 2)
      ctx
    end

    defp await_end(ref, expected) do
      PollingHelper.wait_until!(fn ->
        match?({:ok, %{@id => {:ok, %{end_offset: ^expected}}}, []}, ReplicationServer.seal_evidence(ref, [{@id, 0}]))
      end)
    end

    defp ends_at(%{ref: ref}) do
      {:ok, %{@id => {:ok, copy}}, []} = ReplicationServer.seal_evidence(ref, [{@id, 0}])
      copy.end_offset
    end

    test "with proof, the followers are cut to the seal, though they hold more", ctx do
      ctx = five(ctx, :this_process)
      view = view!(ctx, 1)
      assert view.assessment.acknowledged_loss == :none
      assert {:ok, _view} = seal(ctx, view, @refuse)
      assert fenced?(ctx.primary) and fenced?(ctx.follower)
      assert {ends_at(ctx.primary), ends_at(ctx.follower)} == {1, 1}
      assert %{length: 1, lost: []} = segment(ctx)
    end

    test "a follower that holds more than the primary is where the range is sealed, also after a seal that stopped",
         ctx do
      ctx = five(ctx, :unknown)
      {:ok, 2} = ReplicationServer.follow(ctx.follower.ref, @id, 2, records(["c"]))
      view = view!(ctx)
      assert view.offset == 3

      stopped = [apply_command: fn _command -> {:error, :timeout} end]
      assert {:error, {:control_plane_unavailable, :outcome_unknown}} = seal(ctx, view, @accept, stopped)
      assert fenced?(ctx.primary) and fenced?(ctx.follower)
      assert {ends_at(ctx.primary), ends_at(ctx.follower)} == {2, 3}

      assert {:ok, _view} = seal(ctx, view!(ctx))
      assert Metadata.readable_end(segment(ctx)) == 3
      assert hd(segment(ctx).replica_set) == ctx.follower.ref
    end

    test "a primary that refuses its fence leaves the followers writable, and nothing done", ctx do
      ctx = five(ctx, :unknown)
      view = view!(ctx)

      # runs once the copies have answered, before the first fence: an earlier process's record reaches the primary
      moved = fn ->
        {:ok, 2} = ReplicationServer.follow(ctx.primary.ref, @id, 2, records(["c"]))
        :sys.replace_state(ctx.primary.name, &put_in(&1.opened_ends[@id], 3))
        nil
      end

      assert seal(ctx, view, @accept, replica_floor: moved) == {:error, :seal_state_changed}
      untouched(ctx, ctx.primary)
      untouched(ctx, ctx.follower)
    end

    test "a follower that moves once the primary is fenced is not a refusal that did nothing", ctx do
      ctx = five(ctx, :unknown)
      view = view!(ctx)

      moved = fn ->
        {:ok, 2} = ReplicationServer.follow(ctx.follower.ref, @id, 2, records(["c"]))
        nil
      end

      assert seal(ctx, view, @accept, replica_floor: moved) == {:error, {:seal_interrupted, :copy_changed}}
      assert fenced?(ctx.primary)
      untouched(ctx, ctx.follower)
    end

    test "a primary that goes silent at its fence may close later, so it is not said that nothing was done", ctx do
      ctx = five(ctx, :unknown)
      view = view!(ctx)

      gone = fn ->
        Process.unregister(ctx.primary.name)
        nil
      end

      assert seal(ctx, view, @accept, replica_floor: gone) == {:error, {:seal_interrupted, :copy_changed}}
      untouched(ctx, ctx.follower)
    end

    test "without it, each is closed exactly where it was seen", ctx do
      ctx = five(ctx, :unknown)
      view = view!(ctx)
      assert view.assessment.acknowledged_loss == :unknown
      assert {:ok, _view} = seal(ctx, view)
      assert fenced?(ctx.primary) and fenced?(ctx.follower)
    end

    test "a follower lost after it was seen stales the seal before anything is fenced", ctx do
      ctx = five(ctx, :unknown)
      view = view!(ctx)
      stop_supervised!(ctx.follower.name)
      assert seal(ctx, view) == {:error, :seal_state_changed}
      untouched(ctx, ctx.primary)
    end
  end

  describe "refused with nothing fenced" do
    test "enough replicas for the cluster to act on its own", ctx do
      ctx = primary_lost(ctx)
      # the view counts one more alive, though it does not answer
      assert inspect_range(%{ctx | live: [ctx.follower.ref, gone(:other)]}) == {:error, :not_blocked}
    end

    test "enough copies answering, though the membership lost sight of them", ctx do
      [one, two] = [server!(), server!()]
      register!(ctx, [gone(:primary), one.ref, two.ref])
      for copy <- [one, two], do: {:ok, 0} = ReplicationServer.follow(copy.ref, @id, 0, records(["a"]))
      assert inspect_range(Map.put(ctx, :live, [one.ref])) == {:error, :not_blocked}
    end

    test "a node came back before the fence", ctx do
      ctx = primary_lost(ctx)
      view = view!(ctx)
      assert seal(%{ctx | live: [ctx.follower.ref, gone(:other)]}, view) == {:error, :not_blocked}
      untouched(ctx, ctx.follower)
    end

    test "a hold placed since", ctx do
      ctx = primary_lost(ctx)
      view = view!(ctx)
      {:ok, :ok} = MetadataServer.command(ctx.server_id, {:set_topic_hold, @topic, %{reason: "case", actor: "legal"}})

      assert seal(ctx, view) == {:error, :legal_hold}
      untouched(ctx, ctx.follower)
    end

    test "no surviving copy: failed, or replaced by an empty disk", ctx do
      failed = primary_lost(ctx)
      :ok = ReplicationServer.fail_copy(failed.follower.ref, @id, :eio)
      assert inspect_range(failed) == {:error, :no_survivor}
    end

    test "a replaced disk is no copy, and stays without one", ctx do
      empty = server!()
      register!(ctx, [gone(:primary), empty.ref, gone(:other)])
      assert inspect_range(Map.put(ctx, :live, [empty.ref])) == {:error, :no_survivor}
      assert File.ls!(empty.directory) == []
    end

    test "too few live brokers to open the next segment", ctx do
      ctx = primary_lost(ctx)
      assert inspect_range(ctx, nil, replica_floor: fn -> 2 end) == {:error, {:insufficient_replicas, 1, 2}}
    end

    test "live brokers in too few failure domains to place the next segment, judged by the topic's policy", ctx do
      ctx = primary_lost(ctx)
      {:ok, :ok} = MetadataServer.command(ctx.server_id, {:bind_topic_policy, @topic, "racks"})
      test = self()

      few = fn live, policy ->
        send(test, {:placement, live, policy})
        {:error, {:insufficient_domains, 1, 2}}
      end

      view = view!(ctx)
      assert inspect_range(ctx, nil, check_placement: few) == {:error, {:insufficient_domains, 1, 2}}
      assert_received {:placement, live, "racks"}
      assert live == ctx.live
      assert seal(ctx, view, @accept, check_placement: few) == {:error, {:insufficient_domains, 1, 2}}
      untouched(ctx, ctx.follower)
    end

    test "a topic, a range or an open segment that is not there", ctx do
      ctx = Map.put(ctx, :live, [])
      assert BlockedRanges.inspect_range("absent", 0, nil, seams(ctx)) == {:error, {:topic_not_found, "absent"}}
      assert BlockedRanges.inspect_range(@topic, 9, nil, seams(ctx)) == {:error, {:range_not_found, @topic, 9}}
      assert inspect_range(ctx) == {:error, :not_blocked}
      assert BlockedRanges.inspect_range("a/b", 0, nil, seams(ctx)) == {:error, :invalid_topic}
    end

    test "a topic on its way to another vnode", ctx do
      ctx = primary_lost(ctx)
      {:ok, :ok} = MetadataServer.command(ctx.server_id, {:begin_migration, @topic})
      assert inspect_range(ctx) == {:error, {:control_plane_unavailable, :migrating}}
    end

    test "the time ran out before the first fence", ctx do
      ctx = primary_lost(ctx)
      opts = [decide_ms: 0] ++ seams(ctx)
      assert BlockedRanges.seal(view!(ctx), @accept, "ops", opts) == {:error, {:control_plane_unavailable, :deadline}}
      untouched(ctx, ctx.follower)
    end

    test "no way to the vnode", ctx do
      ctx = primary_lost(ctx)

      for {located, reason} <- [
            {{:error, :split_in_progress}, :split_in_progress},
            {{:error, {:topology_unavailable, :timeout}}, :no_topology},
            {{:ok, {:nobody, {:no_such_vnode, node()}}}, :no_leader}
          ] do
        assert inspect_range(ctx, nil, locate: fn _topic -> located end) ==
                 {:error, {:control_plane_unavailable, reason}}
      end
    end

    test "a leader that cannot be reached", ctx do
      name = :"blocked_elsewhere_#{System.unique_integer([:positive])}"
      start_supervised!(%{id: name, start: {SilentRaMember, :start_link, [name]}})
      SilentRaMember.release(name, {:ok, [], {name, :"leader@gone.test"}})
      locate = fn _topic -> {:ok, {name, {name, node()}}} end

      assert inspect_range(Map.put(ctx, :live, []), nil, locate: locate) ==
               {:error, {:control_plane_unavailable, :no_answer}}
    end

    test "a vnode whose leader lost its majority", ctx do
      request = %{topic: @topic, range: 0, offset: nil}

      assert BlockedRanges.inspect_here(:no_such_vnode, request, seams(ctx)) ==
               {:error, {:control_plane_unavailable, :no_quorum}}
    end

    test "a membership that does not answer", ctx do
      ctx = primary_lost(ctx)

      assert inspect_range(ctx, nil, live_brokers: fn -> exit(:noproc) end) ==
               {:error, {:control_plane_unavailable, :no_answer}}
    end

    test "a vnode that has not finished the upgrade", ctx do
      Application.put_env(:malachi, :ra_machine_version_pin, 17)
      on_exit(fn -> Application.delete_env(:malachi, :ra_machine_version_pin) end)
      vnode = :"blocked_older_#{System.unique_integer([:positive])}"
      {:ok, server_id} = MetadataServer.start(vnode)
      on_exit(fn -> MetadataServer.delete(server_id) end)
      {:ok, {:ok, _root}} = MetadataServer.command(server_id, {:create_topic, @topic, 4})
      ctx = primary_lost(%{ctx | vnode: vnode, server_id: server_id})

      assert inspect_range(ctx) == {:error, {:unsupported_command, {:seal_blocked_segment, 8}, 18, 17}}
      untouched(ctx, ctx.follower)
    end

    test "a surviving replica of a release that cannot say what it holds", ctx do
      ctx = primary_lost(ctx)
      older = :"blocked_older_#{System.unique_integer([:positive])}"
      start_supervised!(%{id: older, start: {GenServer, :start_link, [OlderReplica, nil, [name: older]]}})
      set = [gone(:primary), ctx.follower.ref, {older, node()}, gone(:a), gone(:b)]
      {:ok, :ok} = MetadataServer.command(ctx.server_id, {:set_segment_replicas, @id, set})

      assert inspect_range(ctx) == {:error, {:unsupported_command, {:seal_blocked_segment, 8}, 18, nil}}
      untouched(ctx, ctx.follower)
    end

    test "an audit log that cannot take the intent", ctx do
      ctx = primary_lost(ctx)
      view = view!(ctx)
      pid = Process.whereis(AuditLog)
      Process.unregister(AuditLog)

      try do
        assert seal(ctx, view) == {:error, {:mutations, :audit_unavailable}}
      after
        Process.register(pid, AuditLog)
      end

      untouched(ctx, ctx.follower)
    end
  end

  describe "between the fence and the command" do
    test "a command that fails is tried again, and the range is sealed", ctx do
      ctx = primary_lost(ctx)
      tries = :counters.new(1, [])

      flaky = fn command ->
        :counters.add(tries, 1, 1)
        if :counters.get(tries, 1) < 3, do: exit({:timeout, :broker}), else: submit(ctx, command)
      end

      assert {:ok, _view} = seal(ctx, view!(ctx), @accept, apply_command: flaky)
      assert segment(ctx).state == :sealed
    end

    test "one whose answer was lost is not sealed twice", ctx do
      ctx = primary_lost(ctx)

      lost = fn command ->
        first? = segment(ctx).state == :active
        reply = submit(ctx, command)
        if first?, do: {:error, :timeout}, else: reply
      end

      assert {:ok, _view} = seal(ctx, view!(ctx), @accept, apply_command: lost)
    end

    test "a membership that stops answering after the fence does not stop the seal", ctx do
      ctx = primary_lost(ctx)
      view = view!(ctx)
      asked = :counters.new(1, [])

      once = fn ->
        :counters.add(asked, 1, 1)
        if :counters.get(asked, 1) == 1, do: ctx.live, else: exit(:noproc)
      end

      assert {:ok, _view} = seal(ctx, view, @accept, live_brokers: once)
      assert segment(ctx).state == :sealed
    end

    test "when it never lands the copy stays fenced, and repeating both steps finishes the seal", ctx do
      ctx = primary_lost(ctx)
      down = [apply_command: fn _command -> {:error, :timeout} end]

      assert seal(ctx, view!(ctx), @accept, down) == {:error, {:control_plane_unavailable, :outcome_unknown}}
      assert fenced?(ctx.follower)
      assert segment(ctx).state == :active

      view = view!(ctx)
      assert {:ok, %{fenced: true}} = view.evidence[ctx.follower.ref]
      assert {:ok, _view} = seal(ctx, view)
      assert segment(ctx).state == :sealed
    end

    test "a hold placed there is what the vnode answers", ctx do
      ctx = primary_lost(ctx)

      held = fn command ->
        {:ok, _} = MetadataServer.command(ctx.server_id, {:set_topic_hold, @topic, %{reason: "case", actor: "legal"}})
        submit(ctx, command)
      end

      assert seal(ctx, view!(ctx), @accept, apply_command: held) == {:error, {:seal_interrupted, :legal_hold}}
      assert segment(ctx).state == :active
    end

    test "a heal pass that sealed or moved the segment first wins", ctx do
      ctx = primary_lost(ctx)

      sealed_first = fn command ->
        {:ok, _} = MetadataServer.command(ctx.server_id, {:seal_segment, @id, 2, 10, 1})
        submit(ctx, command)
      end

      assert seal(ctx, view!(ctx), @accept, apply_command: sealed_first) ==
               {:error, {:seal_interrupted, :segment_changed}}

      assert %{length: 2, lost: []} = Map.put_new(segment(ctx), :lost, [])
    end

    test "a replica set that changed is not sealed", ctx do
      ctx = primary_lost(ctx)

      moved = fn command ->
        {:ok, _} = MetadataServer.command(ctx.server_id, {:set_segment_replicas, @id, Enum.reverse(ctx.set)})
        submit(ctx, command)
      end

      assert seal(ctx, view!(ctx), @accept, apply_command: moved) == {:error, {:seal_interrupted, :segment_changed}}
      assert segment(ctx).state == :active
    end

    test "a caller that dies does not stop it", ctx do
      ctx = primary_lost(ctx)
      view = view!(ctx)
      test = self()

      slow = fn command ->
        send(test, {:fenced, self()})
        receive do: (:go -> submit(ctx, command))
      end

      # the process that serves the call on the leader, which goes with a caller that is a node away
      order = %{
        fingerprint: view.fingerprint,
        acceptance: @accept,
        actor: "ops",
        audit_id: nil,
        decide_ms: 10_000
      }

      request = Map.take(view, [:topic, :range, :offset])
      seams = seams(ctx, apply_command: slow)
      {caller, monitor} = spawn_monitor(fn -> BlockedRanges.seal_here(ctx.vnode, request, order, seams) end)
      assert_receive {:fenced, worker}, 5_000
      Process.exit(caller, :kill)
      assert_receive {:DOWN, ^monitor, :process, ^caller, :killed}
      send(worker, :go)
      PollingHelper.wait_until!(fn -> segment(ctx).state == :sealed end)
    end
  end

  test "every refusal reads as text that starts with its name" do
    for {reason, name} <- [
          {{:topic_not_found, "t"}, "topic_not_found"},
          {{:range_not_found, "t", 1}, "range_not_found"},
          {:not_blocked, "not_blocked"},
          {:no_survivor, "no_survivor"},
          {{:offset_not_accepted, 7}, "offset_not_accepted"},
          {{:insufficient_replicas, 1, 2}, "insufficient_replicas"},
          {{:loss_not_accepted, %{unknown: true, groups_beyond: 0}}, "loss_not_accepted"},
          {{:mutations, :audit_unavailable}, "audit_unavailable"},
          {{:insufficient_domains, 1, 2}, "insufficient_domains"},
          {:seal_state_changed, "seal_state_changed"},
          {{:seal_interrupted, :copy_changed}, "seal_interrupted"},
          {{:control_plane_unavailable, :outcome_unknown}, "control_plane_unavailable: outcome_unknown"},
          {{:control_plane_unavailable, :no_leader}, "control_plane_unavailable"},
          {:legal_hold, "legal_hold"}
        ],
        do: assert(String.starts_with?(BlockedRanges.reason_string(reason), name))
  end
end
