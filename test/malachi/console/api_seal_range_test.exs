defmodule Malachi.Console.ApiSealRangeTest do
  # `POST /api/v1/topics/:topic/ranges/:range/seal` and its dry run over real HTTP, against a vnode and replication
  # servers of this test's own, reached through the `:blocked_ranges` seams. What the seal does step by step is
  # `Malachi.BlockedRangesTest`'s; here is the contract: who, the body, the plan, `expected`, the refusals.
  #
  # async: false. ra, users, the audit log and the application env are the node's.
  use ExUnit.Case, async: false

  alias Malachi.AuditLog
  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Console.Mutations.SealRange
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.TmpDir

  @moduletag :capture_log
  @topic "seal-events"
  @id {{@topic, 0}, 0}
  @path "/api/v1/topics/#{@topic}/ranges/0/seal"
  @primary {:seal_primary, :"primary@seal.test"}
  @other {:seal_other, :"other@seal.test"}

  setup do
    Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)
    vnode = :"api_seal_#{System.unique_integer([:positive])}"
    {:ok, server_id} = MetadataServer.start(vnode)
    {:ok, {:ok, _root}} = MetadataServer.command(server_id, {:create_topic, @topic, 4})

    directory = TmpDir.path("malachi_api_seal")
    name = :"api_seal_repl_#{System.unique_integer([:positive])}"
    start_supervised!({ReplicationServer, [name: name, directory: directory]})
    follower = {name, node()}

    {:ok, :ok} =
      MetadataServer.command(server_id, {:register_segment, {@topic, 0}, @id, [@primary, follower, @other], 0})

    {:ok, 1} = ReplicationServer.follow(follower, @id, 0, [Record.new("a"), Record.new("b")])

    Application.put_env(:malachi, :blocked_ranges,
      locate: fn _topic -> {:ok, {vnode, server_id}} end,
      live_brokers: fn -> [follower] end,
      replica_floor: fn -> nil end,
      check_placement: fn _live, _policy -> :ok end,
      apply_command: fn command -> with {:ok, reply} <- MetadataServer.command(server_id, command), do: reply end
    )

    on_exit(fn ->
      Application.delete_env(:malachi, :blocked_ranges)
      MetadataServer.delete(server_id)
      File.rm_rf!(directory)
    end)

    %{server_id: server_id, follower: follower, admin: AccessHelper.account!("seal_admin", [], :admin)}
  end

  defp post(path, token, body), do: AccessHelper.call(:console, "POST", path, token, body: body)
  defp dry_run(token, body), do: post(@path <> "/dry_run", token, body)

  defp segment(ctx) do
    {:ok, segment} = MetadataServer.query(ctx.server_id, &Metadata.get_segment(&1, @id))
    segment
  end

  defp commit!(ctx, group, offset) do
    command = {:commit_offset, group, @topic, %{{@topic, 0} => {0, offset}}}
    {:ok, :ok} = MetadataServer.command(ctx.server_id, command)
  end

  test "the dry run says what is discarded and changes nothing; the apply of its expected seals", ctx do
    commit!(ctx, "billing", 9)
    assert %{status: 200, json: body} = dry_run(ctx.admin, %{"offset" => 2})

    assert %{
             "mutation" => "ranges.seal",
             "target" => %{"topic" => @topic, "range" => 0},
             "expected" => %{
               "root" => 0,
               "segment" => 0,
               "accept_offset" => 2,
               "next_offset" => next,
               "acknowledged_loss" => "unknown",
               "replicas" => [
                 %{"node" => "primary@seal.test", "state" => "down", "end_offset" => nil},
                 %{"state" => "ok", "end_offset" => 2, "fenced" => false},
                 %{"node" => "other@seal.test", "state" => "down"}
               ]
             },
             "plan" => %{
               "state_machines" => ["metadata"],
               "changes" => [%{"field" => "state", "from" => "active", "to" => "sealed"}],
               "segments_sealed" => [%{"topic" => @topic, "range" => 0, "segment" => 0, "offset" => 2}],
               "copies_fenced" => [_fenced],
               "cursors_moved" => [],
               "topics" => %{"count" => 1, "names" => [@topic]},
               "records" => %{"count" => 7, "relation" => "gte"},
               "acknowledged_loss" => "unknown",
               "offsets_declared_lost" => lost,
               "silent_replicas" => ["other@seal.test", "primary@seal.test"],
               "groups_ahead" => %{"count" => 1, "groups" => [%{"group" => "billing", "offset" => 9}]},
               "groups_beyond" => %{"count" => 0, "groups" => []}
             },
             "replicas" => [_, _, _]
           } = body

    assert lost == next - 2
    assert segment(ctx).state == :active

    apply = %{"offset" => 2, "expected" => body["expected"]}

    assert %{status: 409, json: %{"type" => "errors.ranges.loss_not_accepted", "unknown_loss" => true}} =
             post(@path, ctx.admin, apply)

    assert segment(ctx).state == :active

    assert %{status: 200, json: %{"result" => result, "audit_id" => audit_id}} =
             post(@path, ctx.admin, Map.put(apply, "accept_unknown_loss", true))

    assert %{
             "sealed_at_offset" => 2,
             "next_offset" => ^next,
             "offsets_declared_lost" => ^lost,
             "acknowledged_loss" => "unknown",
             "records" => %{"count" => 7, "relation" => "gte"}
           } = result

    assert %{state: :sealed, length: ^next} = segment(ctx)
    _ = :sys.get_state(AuditLog)

    outcome =
      "seal_admin"
      |> AuditLog.get_events_by_user()
      |> Enum.find(&(&1.event_type == :range_sealed and &1.metadata[:audit_id] == audit_id))

    assert %{status: :success, metadata: %{offset: 2, offsets_declared_lost: ^lost, records_lost: %{count: 7}}} =
             outcome

    assert %{status: 409, json: %{"type" => "errors.ranges.not_blocked"}} = dry_run(ctx.admin, %{"offset" => 2})
  end

  test "a copy that moved since the dry run refuses the apply, and names it", ctx do
    %{json: %{"expected" => expected}} = dry_run(ctx.admin, %{"offset" => 2})
    # another node of the segment is thought alive again, but the copy that was seen is gone
    :ok = ReplicationServer.fail_copy(ctx.follower, @id, :eio)

    assert %{status: 409, json: %{"type" => "errors.ranges.no_survivor"}} =
             post(@path, ctx.admin, %{"offset" => 2, "expected" => expected, "accept_unknown_loss" => true})

    assert segment(ctx).state == :active
  end

  test "an expected that is not the server's is refused with what differs", ctx do
    %{json: %{"expected" => expected}} = dry_run(ctx.admin, %{"offset" => 2})
    sent = put_in(expected, ["replicas"], [])

    assert %{status: 409, json: %{"type" => "errors.mutations.state_changed", "changes" => [%{"path" => ["replicas"]}]}} =
             post(@path, ctx.admin, %{"offset" => 2, "expected" => sent, "accept_unknown_loss" => true})
  end

  test "a seal that stops after a fence says that copies are fenced, not that nothing was applied", ctx do
    %{json: %{"expected" => expected}} = dry_run(ctx.admin, %{"offset" => 2})
    seams = Application.get_env(:malachi, :blocked_ranges)
    refuse = fn _command -> {:error, :replica_set_changed} end
    Application.put_env(:malachi, :blocked_ranges, Keyword.put(seams, :apply_command, refuse))

    apply = %{"offset" => 2, "expected" => expected, "accept_unknown_loss" => true}

    assert %{status: 409, json: %{"type" => "errors.ranges.seal_interrupted", "cause" => "segment_changed"}} =
             post(@path, ctx.admin, apply)

    # the copy it fenced is no longer the one that was shown, and a new dry run and apply finish the seal
    Application.put_env(:malachi, :blocked_ranges, seams)

    assert %{status: 409, json: %{"type" => "errors.mutations.state_changed", "changes" => [%{"path" => ["replicas"]}]}} =
             post(@path, ctx.admin, apply)

    %{json: %{"expected" => fenced}} = dry_run(ctx.admin, %{"offset" => 2})
    assert %{status: 200} = post(@path, ctx.admin, %{apply | "expected" => fenced})
  end

  test "a copy that moves between the check and the seal, with nothing fenced, is answered as a new look finds it",
       ctx do
    %{json: %{"expected" => expected}} = dry_run(ctx.admin, %{"offset" => 2})
    seams = Application.get_env(:malachi, :blocked_ranges)
    asked = :counters.new(1, [])

    # the contract looks first; the second look is the seal's own, and this runs between it and the fence
    moves = fn ->
      :counters.add(asked, 1, 1)
      if :counters.get(asked, 1) == 2, do: {:ok, 2} = ReplicationServer.follow(ctx.follower, @id, 2, [Record.new("c")])
      nil
    end

    Application.put_env(:malachi, :blocked_ranges, Keyword.put(seams, :replica_floor, moves))

    assert %{status: 409, json: %{"type" => "errors.ranges.offset_not_accepted", "accept_offset" => 3}} =
             post(@path, ctx.admin, %{"offset" => 2, "expected" => expected, "accept_unknown_loss" => true})

    assert ReplicationServer.fenced_segments(ctx.follower, [{@id, 0}]) == {:ok, %{}}
    assert segment(ctx).state == :active
  end

  test "an offset other than the furthest surviving end is refused with that one", ctx do
    assert %{status: 409, json: %{"type" => "errors.ranges.offset_not_accepted", "accept_offset" => 2}} =
             dry_run(ctx.admin, %{"offset" => 1})
  end

  test "the refusals name what stands in the way", ctx do
    other = &"/api/v1/topics/#{&1}/ranges/#{&2}/seal/dry_run"
    body = %{"offset" => 2}

    assert %{status: 404, json: %{"type" => "errors.topics.not_found"}} = post(other.("absent", 0), ctx.admin, body)
    assert %{status: 404, json: %{"type" => "errors.ranges.not_found"}} = post(other.(@topic, 7), ctx.admin, body)

    seams = Application.get_env(:malachi, :blocked_ranges)
    Application.put_env(:malachi, :blocked_ranges, Keyword.put(seams, :replica_floor, fn -> 2 end))

    assert %{status: 409, json: %{"type" => "errors.ranges.insufficient_replicas", "live" => 1, "needed" => 2}} =
             dry_run(ctx.admin, body)

    few = fn _live, _policy -> {:error, {:insufficient_domains, 1, 2}} end
    Application.put_env(:malachi, :blocked_ranges, Keyword.put(seams, :check_placement, few))

    assert %{status: 409, json: %{"type" => "errors.ranges.insufficient_domains", "covered" => 1, "needed" => 2}} =
             dry_run(ctx.admin, body)

    unreachable = Keyword.put(seams, :locate, fn _topic -> {:error, :split_in_progress} end)
    Application.put_env(:malachi, :blocked_ranges, unreachable)

    assert %{
             status: 503,
             json: %{"type" => "errors.cluster.control_plane_unavailable", "reason" => "split_in_progress"}
           } = dry_run(ctx.admin, body)

    Application.put_env(:malachi, :blocked_ranges, seams)
    hold = {:set_topic_hold, @topic, %{reason: "case", actor: "legal"}}
    {:ok, :ok} = MetadataServer.command(ctx.server_id, hold)
    assert %{status: 409, json: %{"type" => "errors.topics.legal_hold"}} = dry_run(ctx.admin, body)
  end

  test "only an administrator's session may ask, for the dry run as for the seal", ctx do
    callers = [
      {AccessHelper.account!("seal_viewer", [], :viewer), 403, "errors.auth.missing_role"},
      {AccessHelper.account!("seal_editor", [], :editor), 403, "errors.auth.missing_role"},
      {nil, 401, "errors.auth.unauthenticated"},
      {AccessHelper.api_token!("seal_admin"), 403, "errors.auth.read_only_token"}
    ]

    for {token, status, type} <- callers, path <- [@path <> "/dry_run", @path] do
      assert %{status: ^status, json: %{"type" => ^type}} = post(path, token, %{"offset" => 2})
    end

    assert segment(ctx).state == :active
  end

  test "a request that is not one is refused before anything is read" do
    for {params, body} <- [
          {[@topic, "0"], %{}},
          {[@topic, "0"], %{"offset" => "2"}},
          {[@topic, "0"], %{"offset" => -1}},
          {[@topic, "0"], %{"offset" => 2, "force" => true}},
          {[@topic, "0"], %{"offset" => 2, "accept_unknown_loss" => "yes"}},
          {[@topic, "0"], %{"offset" => 2, "accept_groups_beyond" => "billing"}},
          {[@topic, "0"], %{"offset" => 2, "accept_groups_beyond" => [1]}},
          {[@topic, "x"], %{"offset" => 2}},
          {[@topic, "-1"], %{"offset" => 2}},
          {["a b", "0"], %{"offset" => 2}}
        ],
        do: assert(SealRange.parse(params, body) == {:error, :invalid_request})

    assert {:ok, %{range: 3, acceptance: %{unknown_loss: true, groups_beyond: ["g"]}}} =
             SealRange.parse([@topic, "3"], %{
               "offset" => 2,
               "accept_unknown_loss" => true,
               "accept_groups_beyond" => ["g"]
             })
  end
end
