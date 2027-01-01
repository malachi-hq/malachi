defmodule Malachi.Console.RecordsTest do
  # What a running record search asks of the console as it goes: whether the user may still read the
  # topic, before each page, and whether the session and the role still hold, every ten seconds.
  #
  # async: false: it toggles the global `:acl_strict`, changes accounts and suspends the auth stores.
  use ExUnit.Case, async: false

  alias Malachi.Auth
  alias Malachi.Auth.AclStore
  alias Malachi.Auth.UserStore
  alias Malachi.Console.Access
  alias Malachi.Console.Records
  alias Malachi.Test.AccessHelper

  setup do
    Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)
    prior = Application.get_env(:malachi, :acl_strict)

    on_exit(fn ->
      if prior == nil,
        do: Application.delete_env(:malachi, :acl_strict),
        else: Application.put_env(:malachi, :acl_strict, prior)
    end)

    Application.put_env(:malachi, :acl_strict, false)
    token = AccessHelper.account!("records_check", [:consume], :editor)
    {:ok, subject} = Access.resolve(token, "127.0.0.1", "")
    %{subject: subject, origin: %{token: token, ip: "127.0.0.1", user_agent: ""}}
  end

  test "with every right in place both checks pass", ctx do
    assert Records.check(:page, ctx.subject, "any-topic", ctx.origin) == :ok
    assert Records.check(:session, ctx.subject, "any-topic", ctx.origin) == :ok
  end

  test "a session that ended is a revocation", ctx do
    :ok = Auth.logout(ctx.origin.token)
    assert Records.check(:session, ctx.subject, "any-topic", ctx.origin) == :revoked
    # the page check does not look at the session: it runs before every page and must stay cheap
    assert Records.check(:page, ctx.subject, "any-topic", ctx.origin) == :ok
  end

  test "a role lowered below editor is a revocation", ctx do
    :ok = Auth.set_role("records_check", :viewer, "records_test")
    assert Records.check(:session, ctx.subject, "any-topic", ctx.origin) == :revoked
  end

  test "a user removed is a revocation, also while the session still stands", ctx do
    # removed from the registry alone, as a replica that applied a removal before the session ended sees it
    :ok = UserStore.delete_user("records_check")
    assert Records.check(:session, ctx.subject, "any-topic", ctx.origin) == :revoked
  end

  test "the consume permission taken away is a revocation, read from the registry at the session check", ctx do
    # the registry holds no way to change permissions in place: the account is written again without them,
    # under the same session
    :ok = UserStore.delete_user("records_check")
    :ok = UserStore.insert_user("records_check", "unused-hash", [], :editor)
    assert Records.check(:session, ctx.subject, "any-topic", ctx.origin) == :revoked
  end

  test "under strict ACLs, a grant revoked is seen before the next page", ctx do
    Application.put_env(:malachi, :acl_strict, true)
    :ok = AclStore.grant("records_check", :consume, {:literal, "granted"})
    on_exit(fn -> AclStore.revoke_user("records_check") end)
    assert Records.check(:page, ctx.subject, "granted", ctx.origin) == :ok

    :ok = AclStore.revoke_user("records_check")
    assert Records.check(:page, ctx.subject, "granted", ctx.origin) == :revoked
  end

  test "an ACL store or a user registry that does not answer is unavailable, never a pass", ctx do
    Application.put_env(:malachi, :acl_strict, true)
    :ok = :sys.suspend(AclStore.cluster_name())

    try do
      assert Records.check(:page, ctx.subject, "any-topic", ctx.origin) == {:error, :unavailable}
    after
      :ok = :sys.resume(AclStore.cluster_name())
    end

    Application.put_env(:malachi, :acl_strict, false)
    :ok = :sys.suspend(UserStore.cluster_name())

    try do
      assert Records.check(:session, ctx.subject, "any-topic", ctx.origin) == {:error, :unavailable}
    after
      :ok = :sys.resume(UserStore.cluster_name())
    end
  end
end
