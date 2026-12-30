defmodule Malachi.Console.ApiDeleteTopicTest do
  # `POST /api/v1/topics/:topic/delete` and its dry run over real HTTP, against a vnode and a replication server of this
  # test's own, reached through the `:topic_deletes` seams: a vnode that deleted a topic numbers the ranges of every
  # later one from above it, and other tests name ranges of the application's by their numbers.
  #
  # async: false. ra, users, the audit log and the application env are the node's.
  use ExUnit.Case, async: false

  alias Malachi.AuditLog
  alias Malachi.Auth.AclStore
  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Console.Mutations.DeleteTopic
  alias Malachi.Log.Record
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.TmpDir

  @moduletag :capture_log
  @path "/api/v1/topics/orders/delete"
  @range {"orders", 0}
  @hold %{reason: "case 7", actor: "legal"}

  setup do
    Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)
    directory = TmpDir.path("malachi_api_delete")
    name = :"api_delete_repl_#{System.unique_integer([:positive])}"
    start_supervised!({ReplicationServer, [name: name, directory: directory]})
    ctx = Map.put(vnode!(), :replica, {name, node()})

    on_exit(fn ->
      Application.delete_env(:malachi, :topic_deletes)
      File.rm_rf!(directory)
    end)

    use_vnode(ctx)
    Map.put(ctx, :admin, AccessHelper.account!("delete_admin", [], :admin))
  end

  defp vnode! do
    vnode = :"api_delete_#{System.unique_integer([:positive])}"
    {:ok, server_id} = MetadataServer.start(vnode)
    on_exit(fn -> MetadataServer.delete(server_id) end)
    {:ok, {:ok, @range}} = MetadataServer.command(server_id, {:create_topic, "orders", 4})
    %{vnode: vnode, server_id: server_id}
  end

  defp use_vnode(ctx, overrides \\ []) do
    seams = [
      locate: fn _topic -> {:ok, {ctx.vnode, ctx.server_id}} end,
      delete: fn topic, root -> command(ctx, {:retire_topic, topic, root}) end
    ]

    Application.put_env(:malachi, :topic_deletes, Keyword.merge(seams, overrides))
  end

  defp command(ctx, command) do
    with {:ok, reply} <- MetadataServer.command(ctx.server_id, command), do: reply
  end

  # A sealed segment of ten offsets, two of them declared lost, and an active one with `values`, on this node's copy.
  defp fill(ctx, values) do
    set = [ctx.replica]
    :ok = command(ctx, {:register_segment, @range, {@range, 0}, set, 0})
    :ok = command(ctx, {:seal_segment, {@range, 0}, 10, 640, 640, 1, [{3, 2, :exact}]})
    :ok = command(ctx, {:register_segment, @range, {@range, 1}, set, 10})
    {:ok, _last} = ReplicationServer.follow(ctx.replica, {@range, 1}, 10, Enum.map(values, &Record.new/1))
    :ok
  end

  defp commit!(ctx, group), do: :ok = command(ctx, {:commit_offset, group, "orders", %{@range => {0, 4}}})

  defp recreate!(ctx) do
    :ok = command(ctx, {:retire_topic, "orders", 0})
    {:ok, _root} = command(ctx, {:create_topic, "orders", 4})
  end

  defp topics(ctx) do
    {:ok, topics} = MetadataServer.query(ctx.server_id, &Map.keys(&1.topics))
    topics
  end

  defp post(path, token, body \\ %{}), do: AccessHelper.call("POST", path, token, body: body)
  defp dry_run(ctx), do: post(@path <> "/dry_run", ctx.admin)
  defp delete(ctx, expected), do: post(@path, ctx.admin, %{"expected" => expected})

  defp expected!(ctx) do
    assert %{status: 200, json: %{"expected" => expected}} = dry_run(ctx)
    expected
  end

  defp outcome(audit_id, type \\ :topic_deleted) do
    _ = :sys.get_state(AuditLog)

    "delete_admin"
    |> AuditLog.get_events_by_user()
    |> Enum.find(&(&1.event_type == type and &1.metadata.audit_id == audit_id))
  end

  describe "a dry run and the apply of its expected" do
    test "say what goes, change nothing, and then delete it", ctx do
      fill(ctx, ["a", "b", "c"])
      commit!(ctx, "etl")
      commit!(ctx, <<"bill", 0xFF>>)
      {:ok, before} = MetadataServer.query(ctx.server_id, & &1)

      assert %{status: 200, json: body} = dry_run(ctx)
      assert {:ok, ^before} = MetadataServer.query(ctx.server_id, & &1)

      assert %{
               "mutation" => "topics.delete",
               "target" => %{"topic" => "orders"},
               "expected" => %{
                 "root" => 0,
                 "ranges" => 1,
                 "segments" => 2,
                 "sealed" => %{"records" => 8, "bytes" => 640},
                 "groups" => %{"count" => 2, "digest" => digest}
               },
               "plan" => plan,
               "views_refresh_ms" => 1_000,
               "audit_id" => dry_run_id
             } = body

      assert digest =~ ~r/\A[0-9a-f]{64}\z/

      assert plan == %{
               "state_machines" => ["metadata"],
               "changes" => [%{"object" => "topic:orders", "field" => "state", "from" => "active", "to" => nil}],
               "segments_sealed" => [],
               "copies_fenced" => [],
               "cursors_moved" => [],
               "topics" => %{"count" => 1, "names" => ["orders"]},
               "ranges" => %{"active" => 1, "total" => 1},
               "segments" => %{"active" => 1, "total" => 2},
               "records" => %{"count" => 11, "relation" => "eq"},
               "bytes" => %{"count" => 640, "relation" => "gte"},
               "groups" => %{"count" => 2, "names" => ["bill\uFFFD", "etl"]},
               "silent_replicas" => [],
               "acls_kept" => %{"count" => 0}
             }

      assert %{status: 200, json: %{"result" => result, "audit_id" => audit_id}} = delete(ctx, body["expected"])

      # writes may have landed up to the commit
      assert result == %{
               "topic" => "orders",
               "root" => 0,
               "ranges" => 1,
               "segments" => 2,
               "records" => %{"count" => 11, "relation" => "gte"},
               "bytes" => %{"count" => 640, "relation" => "gte"},
               "groups" => %{"count" => 2},
               "views_refresh_ms" => 1_000
             }

      assert topics(ctx) == []
      assert %{status: :success, metadata: %{topic: "orders", root: 0}} = outcome(audit_id)

      for id <- [dry_run_id, audit_id] do
        event = AuditLog.get_event(id)
        assert %{target: "orders", root: 0, segments: 2, groups: %{count: 2}} = event.metadata
        assert event.metadata.records == %{"count" => 11, "relation" => "gte"}
        refute inspect(event) =~ "etl"
      end

      assert %{status: 404, json: %{"type" => "errors.topics.not_found"}} = dry_run(ctx)
      assert %{status: 404, json: %{"audit_id" => _}} = delete(ctx, body["expected"])
    end

    test "an empty topic is counted exactly", ctx do
      assert %{status: 200, json: %{"plan" => plan, "expected" => expected}} = dry_run(ctx)
      assert plan["records"] == %{"count" => 0, "relation" => "eq"}
      assert plan["bytes"] == %{"count" => 0, "relation" => "eq"}
      assert %{status: 200, json: %{"result" => %{"records" => %{"relation" => "eq"}}}} = delete(ctx, expected)
    end

    test "a replica that does not say where it ends makes the records a floor, and is named", ctx do
      fill(ctx, ["a"])
      :ok = command(ctx, {:set_segment_replicas, {@range, 1}, [ctx.replica, {:replica, :"gone@delete.test"}]})
      assert %{status: 200, json: %{"plan" => plan}} = dry_run(ctx)
      assert plan["records"] == %{"count" => 9, "relation" => "gte"}
      assert plan["silent_replicas"] == ["gone@delete.test"]
    end

    test "the records of every active segment are added", ctx do
      {:ok, left, right} = command(ctx, {:split_range, @range})

      for {range, count} <- [{left, 5}, {right, 3}] do
        :ok = command(ctx, {:register_segment, range, {range, 0}, [ctx.replica], 0})
        records = for n <- 1..count, do: Record.new("r#{n}")
        {:ok, _last} = ReplicationServer.follow(ctx.replica, {range, 0}, 0, records)
      end

      assert %{status: 200, json: %{"plan" => plan}} = dry_run(ctx)
      assert plan["segments"] == %{"active" => 2, "total" => 2}
      assert plan["records"] == %{"count" => 8, "relation" => "eq"}
    end

    test "a hundred groups are named and every one is counted", ctx do
      for n <- 1..101, do: commit!(ctx, "g#{n}")
      assert %{status: 200, json: %{"plan" => %{"groups" => groups}, "expected" => expected}} = dry_run(ctx)
      assert groups["count"] == 101 and length(groups["names"]) == 100
      assert expected["groups"]["count"] == 101
    end

    test "the grants that stay are counted, by name and by prefix, and are null when nobody could say", ctx do
      grants = [{:produce, {:literal, "orders"}}, {:consume, {:prefix, "ord"}}, {:consume, {:literal, "other"}}]
      for {operation, resource} <- grants, do: :ok = AclStore.grant("delete_grantee", operation, resource)
      on_exit(fn -> AclStore.revoke_user("delete_grantee") end)
      assert %{json: %{"plan" => %{"acls_kept" => %{"count" => 2}}}} = dry_run(ctx)

      store = Process.whereis(AclStore.cluster_name())
      :sys.suspend(store)

      try do
        # longer than the read of the store waits
        response = AccessHelper.call("POST", @path <> "/dry_run", ctx.admin, body: %{}, timeout: 15_000)
        assert %{status: 200, json: %{"plan" => %{"acls_kept" => nil}}} = response
      after
        :sys.resume(store)
      end
    end
  end

  describe "an apply is refused with what changed" do
    test "without the expected, and with a body that is not one", ctx do
      assert %{status: 428, json: %{"type" => "errors.mutations.expected_required", "audit_id" => _}} =
               post(@path, ctx.admin)

      _ = :sys.get_state(AuditLog)
      refused = Enum.filter(AuditLog.get_events_by_user("delete_admin"), &(&1.event_type == :mutation_requested))
      assert Enum.any?(refused, &match?(%{target: "orders"}, &1.metadata))

      assert %{status: 400} = post(@path, ctx.admin, %{"expected" => %{}, "force" => true})
      assert %{status: 400} = post(@path <> "/dry_run", ctx.admin, %{"root" => 0})
      assert %{status: 400} = post("/api/v1/topics/#{String.duplicate("t", 256)}/delete/dry_run", ctx.admin)
      assert DeleteTopic.parse([], %{}) == {:error, :invalid_request}
      assert topics(ctx) == ["orders"]
    end

    test "when a segment was sealed or a group appeared since", ctx do
      expected = expected!(ctx)
      fill(ctx, ["a"])
      commit!(ctx, "late")

      assert %{status: 409, json: json} = delete(ctx, expected)
      assert %{"type" => "errors.mutations.state_changed", "reason" => "changed", "audit_id" => _} = json
      refute is_map_key(json, "expected")

      assert Enum.map(json["changes"], & &1["path"]) == [
               ["groups", "count"],
               ["groups", "digest"],
               ["sealed", "bytes"],
               ["sealed", "records"],
               ["segments"]
             ]

      assert topics(ctx) == ["orders"]
    end

    test "when the topic was deleted and created again since the dry run", ctx do
      expected = expected!(ctx)
      recreate!(ctx)

      assert %{status: 409, json: %{"changes" => [change]}} = delete(ctx, expected)
      assert change == %{"path" => ["root"], "expected" => 0, "actual" => 1}
      assert topics(ctx) == ["orders"]
    end

    test "when it was deleted and created again between the check and the commit", ctx do
      expected = expected!(ctx)

      use_vnode(ctx,
        delete: fn topic, root ->
          recreate!(ctx)
          command(ctx, {:retire_topic, topic, root})
        end
      )

      # The refusal cannot be told from the delete's own command sent again after its first try deleted the topic
      # and the name was created again: the topic it was for is gone, so it may have applied.
      assert %{
               status: 503,
               json: %{
                 "type" => "errors.cluster.control_plane_unavailable",
                 "reason" => "outcome_unknown",
                 "audit_id" => audit_id
               }
             } = delete(ctx, expected)

      assert topics(ctx) == ["orders"]
      assert %{status: :failure, metadata: %{reason: "topic_changed: " <> _}} = outcome(audit_id)
      assert %{metadata: %{outcome_unknown: true}} = outcome(audit_id, :mutation_failed)
    end

    # The command sent again to another member after the first committed it: the second finds the topic gone. That is
    # what the delete asked for, so the answer cannot say it was refused.
    test "as possibly applied when it was gone at the commit", ctx do
      expected = expected!(ctx)

      use_vnode(ctx,
        delete: fn topic, root ->
          :ok = command(ctx, {:retire_topic, topic, root})
          command(ctx, {:retire_topic, topic, root})
        end
      )

      assert %{
               status: 503,
               json: %{
                 "type" => "errors.cluster.control_plane_unavailable",
                 "reason" => "outcome_unknown",
                 "audit_id" => audit_id
               }
             } = delete(ctx, expected)

      assert %{metadata: %{reason: "no_such_topic: " <> _}} = outcome(audit_id)
      assert %{metadata: %{outcome_unknown: true}} = outcome(audit_id, :mutation_failed)
      assert topics(ctx) == []
    end
  end

  describe "a topic that cannot be deleted" do
    test "a held one is refused and audited, by the dry run, the apply and the commit", ctx do
      expected = expected!(ctx)
      use_vnode(ctx, delete: fn topic, root -> hold(ctx) && command(ctx, {:retire_topic, topic, root}) end)
      assert %{status: 409, json: %{"type" => "errors.topics.legal_hold", "audit_id" => late}} = delete(ctx, expected)
      assert %{status: :failure, metadata: %{reason: "legal_hold: " <> _}} = outcome(late)

      for response <- [dry_run(ctx), delete(ctx, expected)] do
        assert %{status: 409, json: %{"type" => "errors.topics.legal_hold", "audit_id" => audit_id}} = response
        assert %{status: :failure, metadata: metadata} = AuditLog.get_event(audit_id)
        assert %{target: "orders", reason: "errors.topics.legal_hold"} = metadata
      end

      assert topics(ctx) == ["orders"]
    end

    defp hold(ctx), do: command(ctx, {:set_topic_hold, "orders", @hold}) == :ok

    test "one a split is moving, or has moved, is to be tried again", ctx do
      expected = expected!(ctx)

      use_vnode(ctx,
        delete: fn topic, root ->
          :ok = command(ctx, {:begin_migration, topic})
          command(ctx, {:retire_topic, topic, root})
        end
      )

      # refused at the commit, then by the plan
      for response <- [delete(ctx, expected), delete(ctx, expected), dry_run(ctx)] do
        assert %{status: 503, json: json} = response
        assert %{"type" => "errors.cluster.control_plane_unavailable", "reason" => "migrating"} = json
      end

      use_vnode(ctx, locate: fn _topic -> {:error, :split_in_progress} end)
      assert %{status: 503, json: %{"reason" => "split_in_progress"}} = dry_run(ctx)
    end

    test "a name whose arc of the ring this vnode ceded is not reported as missing", ctx do
      size = 4_294_967_296
      position = :erlang.phash2("moved", size)
      :ok = command(ctx, {:cede_arc, {position - 1, position, size}})

      assert %{status: 503, json: %{"reason" => "split_in_progress"}} =
               post("/api/v1/topics/moved/delete/dry_run", ctx.admin)

      assert %{status: 404} = post("/api/v1/topics/never/delete/dry_run", ctx.admin)
    end

    test "one whose vnode has not finished the upgrade", ctx do
      Application.put_env(:malachi, :ra_machine_version_pin, 19)
      on_exit(fn -> Application.delete_env(:malachi, :ra_machine_version_pin) end)
      older = Map.merge(ctx, vnode!())
      use_vnode(older)

      assert %{status: 409, json: json} = dry_run(older)
      assert %{"type" => "errors.cluster.upgrade_pending", "introduced" => 20, "effective" => 19} = json

      assert command(older, {:retire_topic, "orders", 0}) ==
               {:error, {:unsupported_command, {:retire_topic, 3}, 20, 19}}

      assert topics(older) == ["orders"]
    end

    test "a refusal by version at the commit says so, and any other failure that nobody knows the outcome", ctx do
      expected = expected!(ctx)

      for refusal <- [{:unsupported_command, {:retire_topic, 3}, 20, 19}, {:unknown_command, :retire_topic, 19}] do
        use_vnode(ctx, delete: fn _topic, _root -> {:error, refusal} end)
        assert %{status: 409, json: %{"type" => "errors.cluster.upgrade_pending"}} = delete(ctx, expected)
      end

      for reason <- [:timeout, :noproc, :nodedown, {:command_crashed, :killed}, {:broker_unavailable, :noproc}] do
        use_vnode(ctx, delete: fn _topic, _root -> {:error, reason} end)
        assert %{status: 503, json: json} = delete(ctx, expected)
        assert %{"type" => "errors.cluster.control_plane_unavailable", "reason" => "outcome_unknown"} = json
        assert %{status: :failure} = outcome(json["audit_id"])
      end

      # a broker that is not there, which exits instead of answering
      use_vnode(ctx, delete: fn _topic, _root -> GenServer.call(:no_such_broker, :hello) end)
      assert %{status: 503, json: %{"reason" => "outcome_unknown"}} = delete(ctx, expected)
    end
  end

  test "only an administrator's session may ask, and an API token never", ctx do
    editor = AccessHelper.account!("delete_editor", [], :editor)
    viewer = AccessHelper.account!("delete_viewer", [], :viewer)
    api_token = AccessHelper.api_token!("delete_admin")

    for path <- [@path, @path <> "/dry_run"] do
      assert %{status: 401} = post(path, nil)
      assert %{status: 403} = post(path, editor)
      assert %{status: 403} = post(path, viewer)

      assert %{status: 403, json: %{"type" => "errors.auth.read_only_token"}} =
               post(path, api_token)
    end

    assert topics(ctx) == ["orders"]
  end

  test "a topic whose range split is counted with all of its ranges, and is known by the first", ctx do
    {:ok, _left, _right} = command(ctx, {:split_range, @range})
    assert %{status: 200, json: %{"plan" => plan, "expected" => expected}} = dry_run(ctx)
    assert plan["ranges"] == %{"active" => 2, "total" => 3}
    assert expected["root"] == 0
    assert %{status: 200} = delete(ctx, expected)
    assert topics(ctx) == []
  end
end
