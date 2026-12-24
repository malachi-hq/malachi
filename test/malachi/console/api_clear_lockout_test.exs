defmodule Malachi.Console.ApiClearLockoutTest do
  # `POST /api/v1/lockouts/:username/clear` and its dry run over real HTTP, on lockouts earned by real wire logins or
  # written to the store: the plan, `expected`, what is cleared, the audit entries and the refusals. Over a
  # replicated store it is `Malachi.Auth.ClearLockoutMultinodeTest`'s.
  #
  # async: false. The lockout store, the audit log and the application env are the node's.
  use ExUnit.Case, async: false

  import Malachi.Test.PollingHelper, only: [wait_until!: 1]

  alias Malachi.AuditLog
  alias Malachi.Auth
  alias Malachi.Auth.LockoutManager
  alias Malachi.Auth.LockoutServer
  alias Malachi.Console.Mutations.ClearLockout
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.TCPHelper

  doctest Malachi.Auth.LockoutManager

  @moduletag :capture_log
  @server {Malachi.LogLockouts, node()}
  @config %{max_attempts: 5, base_duration_ms: 300_000, progressive: true}

  setup do
    for bucket <- [:dashboard_auth, :auth], do: Malachi.RateLimiter.reset_bucket("127.0.0.1", bucket)
    username = "lockout_#{System.unique_integer([:positive])}"
    on_exit(fn -> LockoutManager.unlock_account(username) end)
    %{username: username, admin: AccessHelper.account!("lockout_admin", [], :admin)}
  end

  defp fail(username, ip, times),
    do: for(_ <- 1..times, do: {:ok, _reply} = LockoutServer.record_failed_attempt(@server, {username, ip}, @config))

  defp post(username, suffix, token, body \\ %{}),
    do: AccessHelper.call(:console, "POST", "/api/v1/lockouts/#{username}/clear" <> suffix, token, body: body)

  defp locked?(username, ip), do: LockoutManager.locked?(username, ip) != :not_locked

  defp outcomes(audit_id) do
    _ = :sys.get_state(AuditLog)
    for event <- AuditLog.get_events_by_user("lockout_admin"), event.metadata[:audit_id] == audit_id, do: event
  end

  test "an account locked out by failed wire logins logs in again once it is cleared", ctx do
    :ok = Auth.add_user(ctx.username, "right-password", [:consume])
    on_exit(fn -> Auth.remove_user(ctx.username) end)

    login = fn password ->
      {:ok, socket} = TCPHelper.connect()
      answer = TCPHelper.authenticate_wire(socket, ctx.username, password)
      :gen_tcp.close(socket)
      answer
    end

    for _ <- 1..Application.get_env(:malachi, :max_auth_attempts, 5), do: {:error, _refused} = login.("wrong")
    wait_until!(fn -> locked?(ctx.username, "127.0.0.1") end)
    Malachi.RateLimiter.reset_bucket("127.0.0.1", :auth)
    assert {:error, _locked} = login.("right-password")

    assert %{status: 200, json: %{"expected" => expected}} = post(ctx.username, "/dry_run", ctx.admin)

    assert %{status: 200, json: %{"result" => %{"cleared" => true, "lockouts_cleared" => 1}}} =
             post(ctx.username, "", ctx.admin, %{"expected" => expected})

    assert {:ok, _token} = login.("right-password")
  end

  test "the whole account: the plan names every address and counts the attempts it forgets", ctx do
    fail(ctx.username, "10.0.0.1", 5)
    fail(ctx.username, "10.0.0.2", 10)
    fail(ctx.username, "10.0.0.3", 2)
    username = ctx.username

    assert %{status: 200, json: preview} = post(ctx.username, "/dry_run", ctx.admin)

    assert %{
             "mutation" => "lockouts.clear",
             "target" => %{"username" => ^username, "ip" => nil},
             "expected" => %{
               "count" => 2,
               "digest" => <<_::binary-size(64)>>,
               "addresses" => %{
                 "10.0.0.1" => %{"attempts" => 5, "locked_until" => until},
                 "10.0.0.2" => %{"attempts" => 10}
               }
             },
             "plan" => %{
               "state_machines" => ["lockouts"],
               "changes" => [%{"field" => "locked_until", "from" => until, "to" => nil}, _second],
               "segments_sealed" => [],
               "copies_fenced" => [],
               "cursors_moved" => [],
               "topics" => %{"count" => 0},
               "records" => %{"count" => 0, "relation" => "eq"},
               "lockouts" => %{"count" => 2, "items" => [%{"ip" => "10.0.0.1", "locked_at" => since}, _other]},
               "attempts_reset" => 1
             }
           } = preview

    assert is_binary(since)
    assert locked?(ctx.username, "10.0.0.1")

    assert %{status: 200, json: applied} = post(ctx.username, "", ctx.admin, Map.take(preview, ["expected"]))
    assert applied["result"] == %{"cleared" => true, "lockouts_cleared" => 2}
    for ip <- ["10.0.0.1", "10.0.0.2"], do: refute(locked?(ctx.username, ip))
    assert LockoutManager.get_failed_attempts(ctx.username, "10.0.0.3") == 0

    assert [%{event_type: :account_unlocked, status: :success, metadata: metadata}] = outcomes(applied["audit_id"])
    assert %{target: ^username, address: "all", cleared_ips: 2} = metadata
    assert outcomes(preview["audit_id"]) == []
  end

  test "one address: the others stay locked out, and the address may be written in any form", ctx do
    fail(ctx.username, "::1", 5)
    fail(ctx.username, "10.0.0.2", 5)
    fail(ctx.username, "unknown", 5)

    for {sent, stored} <- [{"0:0:0:0:0:0:0:1", "::1"}, {"unknown", "unknown"}] do
      assert %{status: 200, json: preview} = post(ctx.username, "/dry_run", ctx.admin, %{"ip" => sent})
      assert %{"target" => %{"ip" => ^stored}, "expected" => %{"count" => 1}} = preview
      body = %{"ip" => sent, "expected" => preview["expected"]}
      assert %{status: 200, json: applied} = post(ctx.username, "", ctx.admin, body)
      assert applied["result"] == %{"cleared" => true, "lockouts_cleared" => 1}
      assert [%{metadata: %{address: ^stored}}] = outcomes(applied["audit_id"])
      refute locked?(ctx.username, stored)
    end

    assert locked?(ctx.username, "10.0.0.2")
  end

  test "a lockout that grew, or was cleared, since the dry run is refused with what changed", ctx do
    fail(ctx.username, "10.0.0.1", 5)
    %{json: %{"expected" => expected}} = post(ctx.username, "/dry_run", ctx.admin)
    fail(ctx.username, "10.0.0.1", 1)

    assert %{status: 409, json: json} = post(ctx.username, "", ctx.admin, %{"expected" => expected})
    assert %{"type" => "errors.mutations.state_changed", "changes" => changes} = json

    assert %{"expected" => 5, "actual" => 6} =
             Enum.find(changes, &(&1["path"] == ["addresses", "10.0.0.1", "attempts"]))

    assert locked?(ctx.username, "10.0.0.1")

    LockoutManager.unlock_account(ctx.username)
    assert %{status: 409, json: %{"changes" => changes}} = post(ctx.username, "", ctx.admin, %{"expected" => expected})
    assert %{"expected" => 1, "actual" => 0} = Enum.find(changes, &(&1["path"] == ["count"]))
  end

  test "an account that is not locked out is 200, and keeps its failed attempts", ctx do
    fail(ctx.username, "10.0.0.1", 3)
    assert %{status: 200, json: preview} = post(ctx.username, "/dry_run", ctx.admin)
    assert %{"expected" => %{"count" => 0, "addresses" => none}, "plan" => plan} = preview
    assert none == %{}
    assert %{"state_machines" => [], "changes" => [], "attempts_reset" => 0} = plan

    assert %{status: 200, json: %{"result" => %{"cleared" => false, "lockouts_cleared" => 0}, "audit_id" => id}} =
             post(ctx.username, "", ctx.admin, Map.take(preview, ["expected"]))

    assert LockoutManager.get_failed_attempts(ctx.username, "10.0.0.1") == 3
    assert outcomes(id) == []
  end

  test "under an attack from many addresses a hundred are spelled out and the digest covers the rest", ctx do
    addresses = for n <- 1..120, do: "10.1.0.#{n}"
    for ip <- addresses, do: fail(ctx.username, ip, 5)

    assert %{status: 200, json: %{"expected" => expected}} = post(ctx.username, "/dry_run", ctx.admin)
    assert %{"count" => 120, "addresses" => listed} = expected
    assert map_size(listed) == 100

    [unlisted | _rest] = addresses -- Map.keys(listed)
    fail(ctx.username, unlisted, 1)
    assert %{status: 409, json: %{"changes" => [change]}} = post(ctx.username, "", ctx.admin, %{"expected" => expected})
    assert %{"path" => ["digest"]} = change

    %{json: %{"expected" => expected}} = post(ctx.username, "/dry_run", ctx.admin)

    assert %{status: 200, json: %{"result" => %{"lockouts_cleared" => 120}}} =
             post(ctx.username, "", ctx.admin, %{"expected" => expected})
  end

  test "an address that is none, a name no user can have and an unknown member are refused", ctx do
    for body <- [%{"ip" => "not an address"}, %{"ip" => 7}, %{"address" => "10.0.0.1"}, %{"ip" => "::1", "x" => 1}] do
      assert %{status: 400, json: %{"type" => "errors.http.invalid_request"}} =
               post(ctx.username, "/dry_run", ctx.admin, body)
    end

    assert %{status: 400} = post("a%0Ab", "/dry_run", ctx.admin)
  end

  test "only an admin may ask", ctx do
    editor = AccessHelper.account!("lockout_editor", [], :editor)

    for suffix <- ["", "/dry_run"],
        do: assert(%{status: 403, json: %{"required_role" => "admin"}} = post(ctx.username, suffix, editor))
  end

  test "a store that does not answer is not an account without lockouts, and a lost command is not a success", ctx do
    fail(ctx.username, "10.0.0.1", 5)
    {:ok, request} = ClearLockout.parse([ctx.username], %{})
    {:ok, plan} = ClearLockout.plan(request)

    :ok = :ra.stop_server(:default, @server)
    on_exit(fn -> :ra.restart_server(:default, @server) end)

    assert %{status: 503, json: json} = post(ctx.username, "/dry_run", ctx.admin)
    assert %{"type" => "errors.cluster.control_plane_unavailable", "reason" => "no_quorum"} = json

    for ip <- [:all, "10.0.0.1"] do
      id = "lost-#{System.unique_integer([:positive])}"

      assert ClearLockout.apply(%{request | ip: ip}, plan, "lockout_admin", id) ==
               {:error, {:control_plane_unavailable, :outcome_unknown}}

      assert [%{event_type: :account_unlocked, status: :failure}] = outcomes(id)
    end

    refute ClearLockout.stale?({:control_plane_unavailable, :outcome_unknown})
    # an unlock nobody signed for, as the tests' own clean up, records only what it did
    assert {:error, _noproc} = LockoutManager.unlock_account(ctx.username)
    _ = :sys.get_state(AuditLog)
    assert AuditLog.get_events_by_user(ctx.username) == []

    :ok = :ra.restart_server(:default, @server)
    wait_until!(fn -> match?({:ok, _}, LockoutManager.account_lockouts(ctx.username, :all)) end)
    assert locked?(ctx.username, "10.0.0.1")
  end
end
