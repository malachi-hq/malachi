defmodule Mix.Tasks.Malachi.SessionTest do
  # The local-call cases revoke real sessions of this node: its session table, connection registry and audit log.
  use ExUnit.Case, async: false

  alias Malachi.AuditLog
  alias Malachi.Auth
  alias Malachi.Auth.SessionManager
  alias Malachi.Console.Access
  alias Malachi.Sessions
  alias Mix.Tasks.Malachi.Session, as: Task

  @moduletag :capture_log
  @digest "k3X9vQm2T0aBcDeFgHiJkA"
  @located %{username: "alice", created_at: 1_700_000_000, connections: 1, node: :n1@host}
  @view %{sessions: [], connections: 0, nodes: [:n1@host], unreached: []}

  # Answers each function of `Malachi.Sessions` with what `answers` has for it.
  defp answering(answers), do: fn Sessions, fun, _args -> Keyword.fetch!(answers, fun) end
  defp local_call, do: fn module, fun, args -> {:ok, apply(module, fun, args)} end
  defp never, do: fn module, fun, _args -> flunk("#{inspect(module)}.#{fun} was called") end

  defp session!(username) do
    {:ok, token} = SessionManager.create_session(username, [:consume], "127.0.0.1", "")
    on_exit(fn -> Auth.logout(token) end)
    {token, Access.session_digest(token)}
  end

  describe "against a real node" do
    setup do
      %{username: "session_task_#{System.unique_integer([:positive])}"}
    end

    test "lists a session by its digest, and revokes it as the CLI", %{username: username} do
      {token, digest} = session!(username)
      assert {:ok, listing} = Task.execute(["list"], [], local_call())
      assert [line] = listing |> String.split("\n") |> Enum.filter(&(&1 =~ username))
      assert String.starts_with?(line, digest <> "\t")
      refute listing =~ token

      assert {:ok, message} = Task.execute(["revoke", digest], [], local_call())
      assert message =~ "revoked session #{digest} of #{username} on #{node()} (0 connections closed)"
      refute Auth.session_valid?(token, "127.0.0.1", "")

      _ = :sys.get_state(AuditLog)
      actor = "cli@#{node()}"
      entry = Enum.find(AuditLog.get_events_by_user(actor), &(&1.metadata[:session] == digest))
      assert %{event_type: :session_revoked, status: :success, metadata: %{target: ^username}} = entry

      assert {:error, "no node has a session " <> _} = Task.execute(["revoke", digest], [], local_call())
    end

    test "revokes every session of a user", %{username: username} do
      tokens = for _ <- 1..2, do: elem(session!(username), 0)
      assert {:ok, "revoked 2 sessions of " <> _} = Task.execute(["revoke-user", username], [], local_call())
      for token <- tokens, do: refute(Auth.session_valid?(token, "127.0.0.1", ""))
      assert {:ok, "revoked 0 sessions of " <> _} = Task.execute(["revoke-user", username], [], local_call())
    end
  end

  test "an empty listing says so, and one some node is missing from names it" do
    whole = %{answers: [], unanswered: [], unsupported: [], membership_unavailable: false}
    assert Task.execute(["list"], [], answering(list: {:ok, {[], whole}})) == {:ok, "(no active sessions)"}

    partial = %{whole | unanswered: [:n2@host], unsupported: [:n1@host]}
    assert {:ok, message} = Task.execute(["list"], [], answering(list: {:ok, {[], partial}}))
    assert message =~ "incomplete: no answer from n1@host, n2@host"

    unlisted = %{whole | membership_unavailable: true}
    assert {:ok, message} = Task.execute(["list"], [], answering(list: {:ok, {[], unlisted}}))
    assert message =~ "nodes could not be listed"

    assert {:error, "rpc failed: :nodedown"} = Task.execute(["list"], [], answering(list: {:error, :nodedown}))
  end

  test "a username that would write to the terminal is not printed as it is" do
    session = Map.merge(@located, %{session: @digest, ip: "::1", expires_at: 1_700_003_600, username: "a\e[2J"})
    whole = %{answers: [], unanswered: [], unsupported: [], membership_unavailable: false}
    assert {:ok, message} = Task.execute(["list"], [], answering(list: {:ok, {[session], whole}}))
    refute message =~ "\e"
  end

  test "a session that may be on a node that did not answer is not said to be gone" do
    members = %{"unanswered_nodes" => ["n2@host"], "unsupported_nodes" => []}
    call = answering(locate: {:ok, {:error, {:unavailable, members}}})
    assert {:error, "unavailable: no answer from n2@host" <> _} = Task.execute(["revoke", @digest], [], call)
    assert {:error, "rpc failed: " <> _} = Task.execute(["revoke", @digest], [], answering(locate: {:error, :timeout}))
  end

  test "a revocation nobody confirmed is not said to have failed, nor to have worked" do
    located = {:ok, {:ok, @located}}
    lost = answering(locate: located, revoke: {:error, :timeout})
    assert {:error, message} = Task.execute(["revoke", @digest], [], lost)
    assert message =~ "may have been revoked all the same"

    refused = answering(locate: located, revoke: {:ok, {:error, {:session_node_unavailable, :n1@host}}})
    assert {:error, "session_node_unavailable: n1@host" <> _} = Task.execute(["revoke", @digest], [], refused)

    lost = answering(locate_user: {:ok, {:ok, @view}}, revoke_user: {:error, :nodedown})
    assert {:error, message} = Task.execute(["revoke-user", "alice"], [], lost)
    assert message =~ "may have been revoked all the same"
  end

  test "a user's sessions left on a node that did not answer make it an error that says what was done" do
    revoked = %{sessions_revoked: 3, connections_closed: 1, unreached: [:n2@host]}
    call = answering(locate_user: {:ok, {:ok, @view}}, revoke_user: {:ok, {:ok, revoked}})
    assert {:error, message} = Task.execute(["revoke-user", "alice"], [], call)
    assert message =~ "revoked 3 sessions of alice (1 connections closed)"
    assert message =~ "incomplete: no answer from n2@host"
  end

  test "what is not a digest or a username is refused before any call, and so is an unknown command" do
    assert {:error, "not a session digest" <> _} = Task.execute(["revoke", "a-token"], [], never())
    assert {:error, "not a username"} = Task.execute(["revoke-user", "a\nb"], [], never())
    assert {:error, usage} = Task.execute(["forget"], [], never())
    assert usage =~ "mix malachi.session revoke-user <username>"
    assert usage =~ "connection: --node"
  end

  describe "run/1" do
    setup do
      previous = Mix.shell()
      Mix.shell(Mix.Shell.Process)
      on_exit(fn -> Mix.shell(previous) end)
      %{target: ["--node", Atom.to_string(node()), "--cookie", Atom.to_string(Node.get_cookie())]}
    end

    test "prints the answer of a real node, and a refusal with a non-zero exit", %{target: target} do
      Task.run(["list" | target])
      assert_received {:mix_shell, :info, [_listing]}

      # a digest that starts with a hyphen is still a digest
      absent = "-" <> String.slice(@digest, 1..-1//1)
      assert catch_exit(Task.run(["revoke", absent | target])) == {:shutdown, 1}
      assert_received {:mix_shell, :error, ["no node has a session " <> _]}
    end

    test "an unknown option or a node that is not there is refused", %{target: [_flag, _node | cookie]} do
      assert_raise Mix.Error, ~r/unknown option\(s\): --force/, fn -> Task.run(["list", "--force"]) end
      nobody = "nobody_#{System.unique_integer([:positive])}@127.0.0.1"

      assert_raise Mix.Error, ~r/could not connect to #{nobody}/, fn ->
        Task.run(["list", "--node", nobody | cookie])
      end
    end
  end
end
