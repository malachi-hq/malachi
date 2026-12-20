defmodule Malachi.Auth.ApiTokensTest do
  # Creating, listing and revoking API tokens through Malachi.Auth, against the node's own user store.
  # async: false: the store, the audit log and the auth server are the node's.
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Malachi.AuditLog
  alias Malachi.Auth
  alias Malachi.Auth.ApiToken
  alias Malachi.Auth.UserStore
  alias Malachi.Test.AccessHelper

  @owner "token_owner"
  @actor "token_test_operator"

  setup do
    _session = AccessHelper.account!(@owner, [], :viewer)
    :ok
  end

  defp events(type) do
    :ok = AuditLog.flush()
    type |> AuditLog.get_events_by_type(200) |> Enum.filter(&(&1.username == @actor))
  end

  defp tokens_of(owner) do
    {:ok, tokens} = Auth.list_api_tokens()
    Enum.filter(tokens, &(&1.owner == owner))
  end

  test "create answers the secret once, and stores, lists and audits only what cannot be used" do
    name = "scraper-#{System.unique_integer([:positive])}"

    {created, log} =
      with_log(fn -> Auth.create_api_token(@owner, name, 60_000, @actor) end)

    assert {:ok, %{secret: secret, digest: digest}} = created
    assert ApiToken.api_token?(secret)
    assert digest == secret |> ApiToken.hash() |> ApiToken.digest()

    assert [%{name: ^name, digest: ^digest, created_at: created_at, expires_at: expires_at}] = tokens_of(@owner)
    assert expires_at - created_at == 60_000

    assert [event | _older] = events(:api_token_created)
    assert %{status: :success, metadata: %{target: @owner, name: ^name, digest: ^digest, ttl_ms: 60_000}} = event

    {:ok, exported} = UserStore.export_users()
    {:ok, {_index, state}, _leader} = :ra.local_query({UserStore.cluster_name(), node()}, &Function.identity/1)
    raw_random = secret |> String.replace_prefix("mlc_", "") |> Base.url_decode64!(padding: false)

    shown = [log: log, audit: inspect(event), list: inspect(tokens_of(@owner)), export: inspect(exported)]

    for {where, text} <- shown do
      refute text =~ secret, "the secret is in the #{where}"
    end

    assert log =~ name
    refute :erlang.term_to_binary(state) =~ secret
    refute :erlang.term_to_binary(state) =~ raw_random
  end

  test "a token without a lifetime never expires" do
    assert {:ok, _created} = Auth.create_api_token(@owner, "forever", nil, @actor)
    assert [%{expires_at: nil}] = tokens_of(@owner)
  end

  test "revoking ends it, and is audited whatever the outcome" do
    {:ok, %{secret: secret}} = Auth.create_api_token(@owner, "short-lived", nil, @actor)

    assert Auth.revoke_api_token(@owner, "short-lived", @actor) == :ok
    assert UserStore.get_api_token(ApiToken.hash(secret)) == {:error, :token_not_found}
    assert Auth.revoke_api_token(@owner, "short-lived", @actor) == {:error, :token_not_found}

    statuses = for event <- events(:api_token_revoked), event.metadata.name == "short-lived", do: event.status
    assert Enum.sort(Enum.take(statuses, 2)) == [:failure, :success]
  end

  test "removing the owner removes their tokens, and a user of the same name inherits none" do
    {:ok, %{secret: secret}} = Auth.create_api_token(@owner, "orphan", nil, @actor)
    :ok = Auth.remove_user(@owner)
    _session = AccessHelper.account!(@owner, [], :admin)

    assert tokens_of(@owner) == []
    assert UserStore.get_api_token(ApiToken.hash(secret)) == {:error, :token_not_found}
  end

  test "each refusal says what is wrong and creates nothing" do
    _session = AccessHelper.account!("token_no_role", [:produce, :consume], nil)
    {:ok, _created} = Auth.create_api_token(@owner, "taken", nil, @actor)

    assert Auth.create_api_token("token_no_role", "x", nil, @actor) == {:error, :no_console_role}
    assert Auth.create_api_token("token_ghost", "x", nil, @actor) == {:error, :user_not_found}

    # Refused before the server is asked, and audited all the same.
    for {owner, reason} <- [{"token_no_role", "no_console_role"}, {"token_ghost", "user_not_found"}] do
      assert [%{status: :failure, metadata: %{name: "x", digest: _digest, result: result}}] =
               Enum.filter(events(:api_token_created), &(&1.metadata.target == owner))

      assert result =~ reason
    end

    assert Auth.create_api_token(@owner, "taken", nil, @actor) == {:error, :token_exists}

    for {owner, name, ttl} <- [{@owner, "bad name", nil}, {@owner, "x", 0}, {@owner, "x", -1}, {nil, "x", nil}],
        do: assert(Auth.create_api_token(owner, name, ttl, @actor) == {:error, :invalid_token})

    assert [%{name: "taken"}] = tokens_of(@owner)
    assert tokens_of("token_no_role") == []
  end

  test "a wire superuser without a stored role may own one" do
    _session = AccessHelper.account!("token_superuser", [:admin], nil)
    assert {:ok, _created} = Auth.create_api_token("token_superuser", "x", nil, @actor)
  end

  # The auth server is held for longer than a caller waits (5 s), which is what a queue behind a store with
  # no leader does. The write still goes through once it runs, which is why the answer has to be :timeout.
  test "a caller that gives up hears a timeout, and the token it may have left behind can be revoked" do
    server = Process.whereis(Auth)
    :ok = :sys.suspend(server)
    on_exit(fn -> :sys.resume(server) end)

    assert Auth.create_api_token(@owner, "ambiguous", nil, @actor) == {:error, :timeout}
    :ok = :sys.resume(server)

    assert Auth.revoke_api_token(@owner, "ambiguous", @actor) == :ok
    assert Process.whereis(Auth) == server
  end

  # The owner's role is read before the server is asked: a replica that is alive and silent holds a reader for
  # five seconds, and the server has other callers.
  test "a silent replica holds the caller and not the server, and no token is said to exist" do
    replica = Process.whereis(UserStore.cluster_name())
    :ok = :sys.suspend(replica)
    on_exit(fn -> :sys.resume(replica) end)

    creating = Task.async(fn -> Auth.create_api_token(@owner, "silent", nil, @actor) end)
    assert Task.yield(creating, 500) == nil
    assert %{} = :sys.get_state(Auth, 1_000)

    assert Task.await(creating, 10_000) == {:error, :persist_failed}
    :ok = :sys.resume(replica)
    refute Enum.any?(tokens_of(@owner), &(&1.name == "silent"))
  end

  test "a store failure keeps what the operator can act on: its own refusals, a timeout, a pending upgrade" do
    refusal = {:error, {:unsupported_command, {:put_api_token, 5}, 16, 15}}

    for kept <- [
          :ok,
          {:error, :timeout},
          {:error, :token_exists},
          {:error, :token_not_found},
          {:error, :persist_failed},
          refusal
        ],
        do: assert(Auth.token_failure(kept) == kept)

    # Nothing was sent, so nothing can have been made.
    for unsent <- [:noproc, :system_not_started],
        do: assert(Auth.token_failure({:error, unsent}) == {:error, :persist_failed})

    # Sent to a leader that went away: the next one may still commit it.
    for lost <- [:nodedown, :shutdown, {:nodedown, node()}],
        do: assert(Auth.token_failure({:error, lost}) == {:error, :timeout})
  end

  # The exit a dead server leaves its caller holds the whole request, hash included.
  test "a server that is not running or dies mid call is an answer, never an exit with the hash in it" do
    server = Process.whereis(Auth)
    Process.unregister(Auth)
    on_exit(fn -> if Process.whereis(Auth) != server, do: Process.register(server, Auth) end)

    assert Auth.create_api_token(@owner, "absent", nil, @actor) == {:error, :persist_failed}

    dying = spawn(fn -> receive do: ({:"$gen_call", _from, _request} -> exit(:killed_mid_call)) end)
    Process.register(dying, Auth)
    assert Auth.revoke_api_token(@owner, "absent", @actor) == {:error, :timeout}

    Process.register(server, Auth)
  end

  test "a crash report of the server names the request and none of what it carried" do
    hash = ApiToken.hash("mlc_x")
    request = {:create_api_token, @owner, "crash", hash, nil, @actor}

    for message <- [request, {:"$gen_call", {self(), :tag}, request}] do
      shown = %{message: message, state: %{}} |> Auth.format_status() |> inspect(limit: :infinity)
      assert shown =~ "create_api_token"
      refute shown =~ inspect(hash, limit: :infinity)
      refute shown =~ "crash"
    end

    assert Auth.format_status(%{message: :tick}) == %{message: :tick}
    assert Auth.format_status(%{state: %{}}) == %{state: %{}}
  end

  # Wire clients authenticate with a password or a certificate; the only session check on that path is of
  # the session the node just made. An API token is neither, so it opens no binary connection.
  test "a token is not a password and not a session" do
    {:ok, %{secret: secret}} = Auth.create_api_token(@owner, "http-only", nil, @actor)

    assert Auth.authenticate(@owner, secret, {127, 0, 0, 1}) == {:error, :invalid_credentials}
    assert {:error, _reason} = Auth.validate_token(secret, {127, 0, 0, 1})
    refute Auth.session_valid?(secret, {127, 0, 0, 1}, "")
  end
end
