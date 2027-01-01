defmodule Malachi.SessionsTest do
  # Which nodes `Malachi.Sessions` counts as missing, from the membership view: the ones it must not let pass for
  # "no such session".
  #
  # async: false. The sessions are the node's.
  use ExUnit.Case, async: false

  alias Malachi.Auth.SessionManager
  alias Malachi.Cluster.Membership
  alias Malachi.Console.Access
  alias Malachi.Sessions

  doctest Malachi.Sessions

  @absent String.duplicate("A", 22)
  @suspect :"suspect@sessions.test"
  @dead :"dead@sessions.test"

  setup do
    username = "sessions_unit_#{System.unique_integer([:positive])}"
    {:ok, token} = SessionManager.create_session(username, [:consume], "127.0.0.1")
    on_exit(fn -> SessionManager.revoke_session(token) end)
    %{username: username, token: token}
  end

  defp view(statuses) do
    Enum.reduce(statuses, Membership.new({:member, node()}), fn {node, status}, view ->
      {view, _effect} = Membership.apply_update(view, {{:member, node}, status, 1, %{}})
      view
    end)
  end

  defp membership(result), do: [membership: fn -> result end]
  defp sample(view, stale \\ false), do: {:ok, %{value: view, sampled_at: 0, stale: stale}}

  test "a suspect or dead member is not asked, and counts as one that did not answer", ctx do
    opts = membership(sample(view([{@suspect, :suspect}, {@dead, :dead}])))

    assert {:error, {:unavailable, members}} = Sessions.locate(@absent, opts)

    assert members == %{
             "unanswered_nodes" => ["dead@sessions.test", "suspect@sessions.test"],
             "unsupported_nodes" => []
           }

    assert Sessions.reason_string({:unavailable, members}) =~ "dead@sessions.test, suspect@sessions.test"

    assert {:ok, %{unreached: [@dead, @suspect], sessions: [_one]} = user} = Sessions.locate_user(ctx.username, opts)

    assert {:ok, %{sessions_revoked: 1, unreached: [@dead, @suspect]}} =
             Sessions.revoke_user(ctx.username, user, "test")
  end

  test "a session that is found does not wait for anyone else", ctx do
    for opts <- [membership(sample(view([{@dead, :dead}]))), membership({:error, :unavailable})] do
      assert {:ok, %{node: node, username: username}} = Sessions.locate(Access.session_digest(ctx.token), opts)
      assert {node, username} == {node(), ctx.username}
    end
  end

  test "a membership that is unreadable or stale cannot name who is missing", ctx do
    for result <- [{:error, :unavailable}, sample(view([]), true)] do
      assert {:error, {:unavailable, %{"membership" => _} = members}} = Sessions.locate(@absent, membership(result))
      assert {:error, {:unavailable, ^members}} = Sessions.locate_user(ctx.username, membership(result))
      assert Sessions.reason_string({:unavailable, members}) =~ "could not be listed"
    end
  end

  test "with every member alive, or no membership at all, absent is absent" do
    for result <- [:none, sample(view([]))], do: assert(Sessions.locate(@absent, membership(result)) == {:ok, nil})
  end

  test "the listing carries every node's sessions by digest and says who is missing", ctx do
    {sessions, fanout} = Sessions.list(membership(sample(view([{@dead, :dead}]))))
    digest = Access.session_digest(ctx.token)
    assert %{username: username} = Enum.find(sessions, &(&1.session == digest))
    assert username == ctx.username
    assert fanout.unanswered == [@dead]
  end

  test "each refusal reads as text that starts with its name" do
    assert Sessions.reason_string({:session_node_unavailable, @dead}) =~ ~r/^session_node_unavailable: dead@/
    assert Sessions.reason_string(:session_changed) =~ ~r/^session_changed/
    assert Sessions.reason_string(:timeout) =~ "timeout"
  end
end
