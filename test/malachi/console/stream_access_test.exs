defmodule Malachi.Console.StreamAccessTest do
  # async: false: the recheck interval is application env, and the tokens are the node's.
  use ExUnit.Case, async: false

  alias Malachi.Auth
  alias Malachi.Console.Access
  alias Malachi.Console.StreamAccess
  alias Malachi.Test.AccessHelper

  setup do
    Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)
    on_exit(fn -> Application.delete_env(:malachi, :stream_recheck_ms) end)
    session = AccessHelper.account!("stream_access", [], :viewer)
    {:ok, %{secret: secret}} = Auth.create_api_token("stream_access", "x", nil, "test")
    {:ok, token_subject} = Access.resolve(secret, "127.0.0.1", "")
    {:ok, session_subject} = Access.resolve(session, "127.0.0.1", "")
    origin = %{token: session, ip: "127.0.0.1", user_agent: ""}
    %{token: token_subject, session: session_subject, origin: origin}
  end

  defp every(ms), do: Application.put_env(:malachi, :stream_recheck_ms, ms)

  test "without authentication nothing is checked again and no wait is shortened", ctx do
    every(0)
    watch = StreamAccess.watch(Access.anonymous(), :viewer, %{ctx.origin | token: nil})
    assert StreamAccess.check(watch) == {:ok, watch}
    assert StreamAccess.wait_ms(watch, 15_000) == 15_000
  end

  test "a session is checked again, and ends with the session or with the role", ctx do
    every(0)
    watch = StreamAccess.watch(ctx.session, :viewer, ctx.origin)
    assert {:ok, watch} = StreamAccess.check(watch)

    :ok = Auth.set_role("stream_access", nil, "test")
    assert StreamAccess.check(watch) == {:error, {:missing_role, :viewer, nil}}

    :ok = Auth.set_role("stream_access", :viewer, "test")
    assert {:ok, watch} = StreamAccess.check(watch)
    :ok = Auth.logout(ctx.origin.token)
    assert StreamAccess.check(watch) == {:error, :invalid_session}
  end

  test "a token is checked when it is due, every 10 seconds by default", ctx do
    watch = StreamAccess.watch(ctx.token, :viewer, ctx.origin)
    assert_in_delta watch.due - System.monotonic_time(:millisecond), 10_000, 1_000
    assert StreamAccess.wait_ms(watch, 15_000) in 1..10_000
    assert StreamAccess.wait_ms(watch, 200) == 200

    # Revoked, but not due yet: the interval is what bounds how long it goes on.
    :ok = Auth.revoke_api_token("stream_access", "x", "test")
    assert StreamAccess.check(watch) == {:ok, watch}

    past_due = %{watch | due: System.monotonic_time(:millisecond) - 1}
    assert StreamAccess.wait_ms(past_due, 15_000) == 0
    assert StreamAccess.check(past_due) == {:error, :invalid_api_token}
  end

  test "a check that passes sets the next one", ctx do
    every(0)
    watch = StreamAccess.watch(ctx.token, :viewer, ctx.origin)
    every(60_000)
    assert {:ok, next} = StreamAccess.check(watch)
    assert next.due > watch.due + 50_000
  end
end
