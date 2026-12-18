defmodule Malachi.Auth.TopicAccessTest do
  # async: false: it toggles the global `:acl_strict`, writes ACL grants and suspends the ACL store.
  use ExUnit.Case, async: false

  alias Malachi.Auth.AclStore
  alias Malachi.Auth.Authorization

  setup do
    prior = Application.get_env(:malachi, :acl_strict)
    username = "topic_access_#{System.unique_integer([:positive])}"
    topic = "topic-access-#{System.unique_integer([:positive])}"

    on_exit(fn ->
      AclStore.revoke_user(username)

      if prior == nil,
        do: Application.delete_env(:malachi, :acl_strict),
        else: Application.put_env(:malachi, :acl_strict, prior)
    end)

    %{user: %{username: username, permissions: [:consume]}, topic: topic}
  end

  test "outside strict mode a global permission allows any topic, and is all the wire needs", ctx do
    Application.put_env(:malachi, :acl_strict, false)

    assert Authorization.topic_access(ctx.user, :consume, ctx.topic) == {:ok, true}
    assert Authorization.topic_allowed?(ctx.user, :consume, ctx.topic)
    assert Authorization.topic_access(ctx.user, :produce, ctx.topic) == {:ok, false}
  end

  test "in strict mode only a grant on the topic allows it", ctx do
    Application.put_env(:malachi, :acl_strict, true)
    assert Authorization.topic_access(ctx.user, :consume, ctx.topic) == {:ok, false}

    :ok = AclStore.grant(ctx.user.username, :consume, {:literal, ctx.topic})
    assert Authorization.topic_access(ctx.user, :consume, ctx.topic) == {:ok, true}
    assert Authorization.topic_access(ctx.user, :consume, ctx.topic <> "-other") == {:ok, false}
  end

  test "an admin is allowed, and a subject with no user has no grant", ctx do
    Application.put_env(:malachi, :acl_strict, true)
    assert Authorization.topic_access(%{username: "root", permissions: [:admin]}, :consume, ctx.topic) == {:ok, true}
    assert Authorization.topic_access(%{username: nil, permissions: []}, :consume, ctx.topic) == {:ok, false}
  end

  test "an ACL store that does not answer is unavailable to the console and a refusal to the wire", ctx do
    Application.put_env(:malachi, :acl_strict, true)
    :ok = :sys.suspend(AclStore.cluster_name())

    try do
      assert Authorization.topic_access(ctx.user, :consume, ctx.topic) == {:error, :unavailable}
      refute Authorization.topic_allowed?(ctx.user, :consume, ctx.topic)
      refute AclStore.authorized?(ctx.user.username, :consume, ctx.topic)
    after
      :ok = :sys.resume(AclStore.cluster_name())
    end
  end
end
