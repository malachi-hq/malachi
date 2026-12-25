defmodule Malachi.Console.ApiFlagsTest do
  # `GET /api/v1/flags` and the two mutations over real HTTP, against a flag store of this test's own, reached through
  # the `:flags` seams. What a change does step by step is `Malachi.FlagsTest`'s; here is the contract.
  #
  # async: false. ra, users, the audit log and the application env are the node's.
  use ExUnit.Case, async: false

  alias Malachi.AuditLog
  alias Malachi.Cluster.ClusterFlags
  alias Malachi.Cluster.ClusterFlagsServer
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.FlagsSeams

  @moduletag :capture_log
  @enable "/api/v1/flags/batch_format/enable"
  @pause "/api/v1/flags/batch_format/pause"
  @floor "0.30.0"

  setup do
    Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)
    seams = FlagsSeams.start!()
    Application.put_env(:malachi, :flags, seams)
    on_exit(fn -> Application.delete_env(:malachi, :flags) end)

    %{seams: seams, admin: AccessHelper.account!("flags_admin", [], :admin)}
  end

  defp post(path, token, body), do: AccessHelper.call(:console, "POST", path, token, body: body)
  defp get(token), do: AccessHelper.call(:console, "GET", "/api/v1/flags", token)
  defp seam(seams, key, value), do: Application.put_env(:malachi, :flags, Keyword.put(seams, key, value))

  defp state(seams, flag \\ :batch_format) do
    {:ok, flags} = ClusterFlagsServer.read(seams[:server_id], :consistent)
    ClusterFlags.state(flags, flag)
  end

  defp enable!(ctx),
    do: %{status: 200} = post(@enable, ctx.admin, %{"accept_floor" => @floor, "expected" => %{"state" => "off"}})

  test "the dry run shows the floor and the warning and changes nothing; its expected applies", ctx do
    assert %{status: 200, json: body} = post(@enable <> "/dry_run", ctx.admin, %{})

    assert %{
             "mutation" => "flags.enable",
             "target" => %{"flag" => "batch_format"},
             "expected" => %{"state" => "off"} = expected,
             "plan" => %{
               "state_machines" => ["cluster_flags"],
               "changes" => [
                 %{"object" => "cluster_flag:batch_format", "field" => "state", "from" => "off", "to" => "on"}
               ],
               "segments_sealed" => [],
               "topics" => %{"count" => 0},
               "records" => %{"count" => 0, "relation" => "eq"},
               "rollback_floor" => @floor,
               "warning" => warning
             }
           } = body

    assert warning =~ @floor
    assert state(ctx.seams) == :off

    assert %{status: 200, json: %{"result" => result, "audit_id" => audit_id}} =
             post(@enable, ctx.admin, %{"accept_floor" => @floor, "expected" => expected})

    assert result == %{"flag" => "batch_format", "state" => "on", "adoption" => "adopted"}
    assert state(ctx.seams) == :on
    _ = :sys.get_state(AuditLog)

    assert %{status: :success} =
             "flags_admin"
             |> AuditLog.get_events_by_user()
             |> Enum.find(&(&1.event_type == :cluster_flag_changed and &1.metadata[:audit_id] == audit_id))
  end

  test "an apply that does not accept the floor is refused with it", ctx do
    for body <- [%{}, %{"accept_floor" => "0.29.3"}] do
      assert %{status: 409, json: %{"type" => "errors.flags.floor_not_accepted", "accept_floor" => @floor}} =
               post(@enable, ctx.admin, Map.put(body, "expected", %{"state" => "off"}))
    end

    assert state(ctx.seams) == :off
  end

  test "an expected that is no longer the state is refused, so a stale enable does not undo a pause", ctx do
    enable!(ctx)
    assert %{status: 200, json: %{"expected" => on}} = post(@pause <> "/dry_run", ctx.admin, %{})

    assert %{status: 200, json: %{"result" => %{"state" => "paused"}}} =
             post(@pause, ctx.admin, %{"expected" => on})

    assert %{status: 409, json: %{"type" => "errors.mutations.state_changed"}} =
             post(@enable, ctx.admin, %{"accept_floor" => @floor, "expected" => %{"state" => "off"}})

    assert state(ctx.seams) == :paused

    # pausing what is paused changes nothing, and says so
    assert %{status: 200, json: %{"plan" => %{"changes" => []}}} = post(@pause <> "/dry_run", ctx.admin, %{})
  end

  test "each refusal has its type", ctx do
    assert %{status: 409, json: %{"type" => "errors.flags.not_enabled"}} = post(@pause <> "/dry_run", ctx.admin, %{})

    assert %{status: 409, json: %{"type" => "errors.flags.not_pausable"}} =
             post("/api/v1/flags/producer_streams/pause/dry_run", ctx.admin, %{})

    assert %{status: 404, json: %{"type" => "errors.flags.not_found"}} =
             post("/api/v1/flags/nope/enable/dry_run", ctx.admin, %{})

    seam(ctx.seams, :nodes, [node(), :old@h])
    seam(Application.get_env(:malachi, :flags), :reads, fn -> fn _node -> {:alive, %{}} end end)

    assert %{status: 409, json: %{"type" => "errors.flags.unsupported_nodes", "nodes" => nodes}} =
             post(@enable <> "/dry_run", ctx.admin, %{})

    assert "old@h" in nodes

    behind = FlagsSeams.survey([{node(), FlagsSeams.answer(versions: [vnode_a: 18])}])
    seam(ctx.seams, :survey, behind)

    assert %{status: 409, json: %{"type" => "errors.cluster.upgrade_pending"}} =
             post(@enable <> "/dry_run", ctx.admin, %{})

    seam(ctx.seams, :server_id, {:no_such_flags, node()})
    assert %{status: 503} = post(@enable <> "/dry_run", ctx.admin, %{})
  end

  test "a body that is not the request's is refused before anything is read", ctx do
    for {path, body} <- [
          {@enable, %{"accept_floor" => 30}},
          {@enable, %{"accept_floor" => @floor, "force" => true}},
          {@enable, %{"force" => true}},
          {@pause, %{"accept_floor" => @floor}}
        ],
        do: assert(%{status: 400} = post(path <> "/dry_run", ctx.admin, body))
  end

  test "a viewer and an API token read the flags, and neither changes one", ctx do
    viewer = AccessHelper.account!("flags_viewer", [], :viewer)
    editor = AccessHelper.account!("flags_editor", [], :editor)
    token = AccessHelper.api_token!("flags_admin")

    for credential <- [viewer, editor, token], do: assert(%{status: 200} = get(credential))

    for path <- [@enable, @pause, @enable <> "/dry_run", @pause <> "/dry_run"],
        credential <- [viewer, editor, token],
        do: assert(%{status: 403} = post(path, credential, %{}))

    assert state(ctx.seams) == :off
  end

  test "the read lists each flag, who adopted it, what each disk requires and the segments", ctx do
    enable!(ctx)
    marker = %{state: "present", format: 3, written_by: @floor, requires: @floor}
    answer = FlagsSeams.answer(enabled: ["batch_format"], format: marker)
    seam(ctx.seams, :survey, FlagsSeams.survey([{node(), answer}], unanswered: [:gone@h]))
    here = Atom.to_string(node())

    assert %{status: 200, json: body} = get(ctx.admin)
    assert %{"node" => ^here, "rollback_floor" => @floor, "unanswered_nodes" => ["gone@h"]} = body

    assert %{
             "state" => "on",
             "pausable" => true,
             "accept_floor" => @floor,
             "unsupported_nodes" => [],
             "adopted_nodes" => [^here]
           } = Enum.find(body["flags"], &(&1["name"] == "batch_format"))

    assert %{"state" => "off", "accept_floor" => nil, "adopted_nodes" => []} =
             Enum.find(body["flags"], &(&1["name"] == "producer_streams"))

    assert body["segments"]["batch"] == %{"active" => 0, "sealed" => 0}

    assert [%{"name" => ^here, "flags_read" => true, "enabled" => ["batch_format"], "paused" => [], "format" => format}] =
             body["nodes"]

    assert format == %{"state" => "present", "format" => 3, "written_by" => @floor, "requires" => @floor}
  end

  test "what the node cannot read is null, and a store it cannot read is a 503", ctx do
    seams = Keyword.merge(ctx.seams, sampled_reads: fn -> :unknown end, metadata: fn -> :none end)
    Application.put_env(:malachi, :flags, seams)
    assert %{status: 200, json: %{"segments" => nil, "flags" => flags}} = get(ctx.admin)
    assert Enum.all?(flags, &(&1["unsupported_nodes"] == nil))

    seam(ctx.seams, :sampled_flags, fn -> :none end)
    assert %{status: 503} = get(ctx.admin)
  end
end
