defmodule Malachi.Auth.SessionAuditTest do
  # What a session's life leaves in the audit log, in its file and in the node's own log: the session by its digest,
  # and nothing of its token. Every piece of eight characters of the token is looked for, so it does not matter which
  # one a leak would write.
  #
  # async: false. The sessions, the audit log and the application env are the node's.
  use ExUnit.Case, async: false

  alias Malachi.AuditLog
  alias Malachi.Auth.SessionManager
  alias Malachi.Console.Access
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.TmpDir

  @sessions :malachi_sessions
  @ip {192, 168, 7, 7}
  @elsewhere {192, 168, 7, 8}
  @env [session_ip_binding: true, session_ua_binding: true, trusted_proxy_ranges: []]

  # Hands each log event, its metadata included, to the test.
  defmodule Handler do
    def log(event, %{config: %{test: pid}}), do: send(pid, {:logged, event})
  end

  setup do
    before = for {key, _value} <- @env, do: {key, Application.fetch_env(:malachi, key)}
    Application.put_all_env(malachi: @env)

    on_exit(fn ->
      for {key, value} <- before do
        case value do
          {:ok, value} -> Application.put_env(:malachi, key, value)
          :error -> Application.delete_env(:malachi, key)
        end
      end
    end)

    username = "audited_#{System.unique_integer([:positive])}"
    on_exit(fn -> SessionManager.revoke_user_sessions(username) end)
    %{username: username}
  end

  # The audit log of the node, writing to a file of this test's until it ends.
  defp audit_file! do
    path = TmpDir.path("malachi_session_audit") <> ".log"

    before =
      swap(fn state ->
        %{state | output_mode: :file, file_path: path, file_handle: File.open!(path, [:append, :utf8])}
      end)

    on_exit(fn ->
      swap(fn state ->
        File.close(state.file_handle)
        Map.merge(state, Map.take(before, [:output_mode, :file_path, :file_handle]))
      end)

      File.rm(path)
    end)

    path
  end

  # In the audit log's process, which owns the file it opens. Answers the state there was.
  defp swap(change) do
    :ok = AuditLog.flush()
    before = :sys.get_state(AuditLog)
    :sys.replace_state(AuditLog, change)
    before
  end

  defp session!(username) do
    {:ok, token} = SessionManager.create_session(username, [:consume], @ip, "ua-original")
    token
  end

  defp expire(token) do
    [{^token, session}] = :ets.lookup(@sessions, token)
    :ets.insert(@sessions, {token, %{session | expires_at: System.system_time(:second) - 1}})
  end

  # Two sessions, through everything that writes about one. Answers their tokens.
  defp live_through(username) do
    [revoked, expired] = tokens = [session!(username), session!(username)]
    {:ok, _session} = SessionManager.validate_session(revoked, @ip, "ua-original")
    {:error, :session_hijack_attempt} = SessionManager.validate_session(revoked, @elsewhere, "ua-other")
    :ok = SessionManager.revoke_session(revoked)
    expire(expired)
    {:error, :session_expired} = SessionManager.validate_session(expired, @elsewhere, "ua-original")
    :ok = AuditLog.flush()
    tokens
  end

  defp pieces(token), do: for(at <- 0..(byte_size(token) - 8), do: binary_part(token, at, 8))
  defp leaked(text, tokens), do: tokens |> Enum.flat_map(&pieces/1) |> Enum.filter(&String.contains?(text, &1))
  defp whole(term), do: inspect(term, limit: :infinity, printable_limit: :infinity)

  defp logged do
    receive do
      {:logged, event} -> [event | logged()]
    after
      0 -> []
    end
  end

  @tag :capture_log
  test "every entry names the session by its digest, and no piece of a token is written anywhere", ctx do
    path = audit_file!()
    :ok = :logger.add_handler(__MODULE__, Handler, %{config: %{test: self()}})
    on_exit(fn -> :logger.remove_handler(__MODULE__) end)

    [revoked, expired] = tokens = live_through(ctx.username)
    entries = AuditLog.get_events_by_user(ctx.username)

    assert Enum.sort(Enum.map(entries, &{&1.event_type, &1.metadata.session})) ==
             Enum.sort([
               {:session_created, Access.session_digest(revoked)},
               {:session_created, Access.session_digest(expired)},
               {:session_hijack_attempt, Access.session_digest(revoked)},
               {:session_revoked, Access.session_digest(revoked)},
               {:session_hijack_attempt, Access.session_digest(expired)},
               {:session_expired, Access.session_digest(expired)}
             ])

    logged = logged()
    warnings = for %{level: :warning, meta: %{username: username} = meta} <- logged, username == ctx.username, do: meta
    assert Enum.sort(Enum.map(warnings, & &1.session)) == Enum.sort(Enum.map(tokens, &Access.session_digest/1))

    file = File.read!(path)
    for token <- tokens, do: assert(file =~ Access.session_digest(token))

    assert leaked(whole(entries), tokens) == []
    assert leaked(file, tokens) == []
    assert leaked(whole(logged), tokens) == []
  end

  test "the listing is of the live sessions, by digest, and the count agrees with it", ctx do
    before = SessionManager.count_active()
    [first, second, gone] = for _ <- 1..3, do: session!(ctx.username)
    expire(gone)

    sessions = SessionManager.list_sessions(ctx.username)
    assert Enum.sort(Enum.map(sessions, & &1.session)) == Enum.sort(Enum.map([first, second], &Access.session_digest/1))
    assert Enum.all?(sessions, &match?(%{username: _, ip: "192.168.7.7", ip_binding_disabled: false}, &1))
    assert leaked(whole(sessions), [first, second, gone]) == []

    assert SessionManager.count_active() == before + 2
    assert length(SessionManager.list_sessions()) == before + 2
  end

  test "the digest of the audit log is the one the console lists, and is refused as a credential" do
    token = AccessHelper.account!("audited_admin", [], :admin)
    :ok = AuditLog.flush()
    entries = Enum.filter(AuditLog.get_events_by_user("audited_admin"), &(&1.event_type == :session_created))
    digest = Access.session_digest(token)
    assert digest in Enum.map(entries, & &1.metadata.session)

    assert %{status: 200, json: %{"sessions" => sessions}} = get(token, "/api/v1/sessions?page_size=1000")
    assert digest in Enum.map(sessions, & &1["session"])

    assert %{status: 200} = get(token, "/api/v1/me")
    assert %{status: 200} = get(nil, "/api/v1/me", [{"Cookie", "malachi_token=#{token}"}])
    assert %{status: 401} = get(digest, "/api/v1/me")
    assert %{status: 401} = get(nil, "/api/v1/me", [{"Cookie", "malachi_token=#{digest}"}])
    # what every other door validates a session token with, the wire protocol's included
    assert Malachi.Auth.validate_token(digest, {127, 0, 0, 1}) == {:error, :invalid_session}
  end

  defp get(token, path, headers \\ []) do
    Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)
    AccessHelper.call(:console, "GET", path, token, headers: headers)
  end
end
