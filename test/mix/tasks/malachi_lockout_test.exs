defmodule Mix.Tasks.Malachi.LockoutTest do
  # The local-call cases lock and clear accounts in the application's own lockout store.
  use ExUnit.Case, async: false

  alias Malachi.AuditLog
  alias Malachi.Auth.LockoutManager
  alias Malachi.Auth.LockoutServer
  alias Mix.Tasks.Malachi.Lockout, as: Task

  @moduletag :capture_log
  @config %{max_attempts: 5, base_duration_ms: 300_000, progressive: true}
  @lockout %{
    username: "alice",
    ip: "10.0.0.1",
    locked_at: nil,
    locked_until: 1_700_000_300_000,
    time_remaining_ms: 1,
    attempt_count: 5
  }

  defp answering(answers), do: fn LockoutManager, fun, _args -> Keyword.fetch!(answers, fun) end
  defp local_call, do: fn module, fun, args -> {:ok, apply(module, fun, args)} end
  defp never, do: fn module, fun, _args -> flunk("#{inspect(module)}.#{fun} was called") end

  defp lock(username, ip) do
    for _ <- 1..5, do: LockoutServer.record_failed_attempt({Malachi.LogLockouts, node()}, {username, ip}, @config)
  end

  setup do
    username = "lockout_task_#{System.unique_integer([:positive])}"
    on_exit(fn -> LockoutManager.unlock_account(username) end)
    %{username: username}
  end

  test "lists an account locked out, clears one address, then the rest, as the CLI", %{username: username} do
    for ip <- ["10.0.0.1", "::1", "10.0.0.3"], do: lock(username, ip)
    assert {:ok, listing} = Task.execute(["list"], [], local_call())
    assert [first | _] = lines = listing |> String.split("\n") |> Enum.filter(&(&1 =~ username))
    assert length(lines) == 3
    assert first =~ ~r/\t10\.0\.0\.1\tattempts: 5\tsince: 20\S+Z\tuntil: 20\S+Z/

    assert {:ok, message} = Task.execute(["clear", username], [ip: "0:0::1"], local_call())
    assert message =~ "cleared the lockout of #{username} from ::1:"
    assert LockoutManager.locked?(username, "::1") == :not_locked
    assert {:locked, _ms} = LockoutManager.locked?(username, "10.0.0.1")

    assert {:ok, message} = Task.execute(["clear", username], [], local_call())
    assert message =~ "10.0.0.1" and message =~ "10.0.0.3"
    for ip <- ["10.0.0.1", "10.0.0.3"], do: assert(LockoutManager.locked?(username, ip) == :not_locked)

    _ = :sys.get_state(AuditLog)
    entries = for event <- AuditLog.get_events_by_user("cli@#{node()}"), event.metadata[:target] == username, do: event
    assert Enum.sort(Enum.map(entries, & &1.metadata.address)) == ["::1", "all"]

    assert Task.execute(["clear", username], [], local_call()) == {:error, "#{username} is not locked out"}
  end

  test "an empty listing says so, and a store that does not answer is not an empty one" do
    assert Task.execute(["list"], [], answering(locked_accounts: {:ok, {:ok, []}})) ==
             {:ok, "(no account is locked out)"}

    assert {:error, "the lockout store did not answer (noproc" <> _} =
             Task.execute(["list"], [], answering(locked_accounts: {:ok, {:error, :noproc}}))

    assert {:error, "rpc failed: :nodedown"} =
             Task.execute(["list"], [], answering(locked_accounts: {:error, :nodedown}))
  end

  test "a start no longer known is said, and a name that would write to the terminal is not printed as it is" do
    call = answering(locked_accounts: {:ok, {:ok, [%{@lockout | username: "a\e[2J"}]}})
    assert {:ok, message} = Task.execute(["list"], [], call)
    assert message =~ "since: unknown\tuntil: 2023-11-14T22:18:20Z"
    refute message =~ "\e"

    older = answering(locked_accounts: {:ok, {:ok, [Map.delete(@lockout, :locked_at)]}})
    assert {:ok, "alice\t10.0.0.1\tattempts: 5\tsince: unknown\t" <> _} = Task.execute(["list"], [], older)
  end

  test "a clear nobody confirmed is not said to have failed, nor to have worked" do
    found = {:ok, {:ok, %{locked: [@lockout], attempts_reset: 0}}}

    for lost <- [{:error, :timeout}, {:ok, {:error, :timeout}}] do
      call = answering(account_lockouts: found, unlock_account: lost)
      assert {:error, message} = Task.execute(["clear", "alice"], [], call)
      assert message =~ "may have been cleared all the same"
    end

    for unread <- [{:error, :nodedown}, {:ok, {:error, {:control_plane_unavailable, :no_quorum}}}] do
      assert {:error, message} = Task.execute(["clear", "alice"], [], answering(account_lockouts: unread))
      refute message =~ "may have been"
    end
  end

  test "what is not an address or a username is refused before any call, and so is an unknown command" do
    assert {:error, "--ip is not an address: here"} = Task.execute(["clear", "alice"], [ip: "here"], never())
    assert {:error, "not a username"} = Task.execute(["clear", "a\nb"], [], never())
    assert {:error, usage} = Task.execute([], [], never())
    assert usage =~ "mix malachi.lockout clear <username> [--ip <ip>]"
    assert usage =~ "connection: --node"
  end

  describe "run/1" do
    setup do
      previous = Mix.shell()
      Mix.shell(Mix.Shell.Process)
      on_exit(fn -> Mix.shell(previous) end)
      %{target: ["--node", Atom.to_string(node()), "--cookie", Atom.to_string(Node.get_cookie())]}
    end

    test "prints the answer of a real node, and a refusal with a non-zero exit", ctx do
      Task.run(["list" | ctx.target])
      assert_received {:mix_shell, :info, [_listing]}

      assert catch_exit(Task.run(["clear", ctx.username, "--ip", "10.0.0.1" | ctx.target])) == {:shutdown, 1}
      expected = "#{ctx.username} is not locked out from 10.0.0.1"
      assert_received {:mix_shell, :error, [^expected]}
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
