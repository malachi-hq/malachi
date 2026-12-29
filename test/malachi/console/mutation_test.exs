defmodule Malachi.Console.MutationTest do
  # The mutation contract's executor, driven with `Plug.Test` connections and a mutation shaped like the
  # manual seal of a blocked range (`Malachi.Test.SealMutation`): what every mutation gets from it whatever it
  # changes. The policy mutations over real HTTP are in `api_policy_mutations_test.exs`.
  # async: false: the audit log and the application env are node global.
  use ExUnit.Case, async: false
  import Plug.Test
  import Plug.Conn

  alias Malachi.AuditLog
  alias Malachi.Console.Access
  alias Malachi.Console.Mutation
  alias Malachi.Console.RequestBody
  alias Malachi.Console.RequestGuard
  alias Malachi.Test.SealMutation

  doctest Mutation
  doctest RequestGuard

  @subject %{authenticated: true, username: "seal_tester", role: :editor, api_token: nil}

  setup do
    SealMutation.put_state(%{accepted: 120, reachable: false})
    :ok
  end

  defp request(body, opts \\ []) do
    conn =
      conn(:post, "/api/v1/ranges/r1/seal", body)
      |> Map.put(:host, Keyword.get(opts, :host, "localhost"))

    opts
    |> Keyword.get(:headers, [{"content-type", "application/json"}])
    |> Enum.reduce(conn, fn {name, value}, acc -> put_req_header(acc, name, value) end)
  end

  defp run(body, mode, opts \\ []) do
    subject = Keyword.get(opts, :subject, @subject)
    response = Mutation.run(request(encode(body), opts), SealMutation, ["r1"], subject, mode)
    {response.status, Jason.decode!(response.resp_body), response}
  end

  defp encode(body) when is_binary(body), do: body
  defp encode(body), do: Jason.encode!(body)

  defp event(id) do
    _ = :sys.get_state(AuditLog)
    AuditLog.get_event(id)
  end

  defp preview(offset \\ 100) do
    assert {200, plan, _response} = run(%{"offset" => offset}, :dry_run)
    plan
  end

  describe "conformance: a seal shaped mutation" do
    test "the dry run carries the range, the accepted offset and what is discarded, as a floor" do
      plan = preview(100)

      assert %{
               "mutation" => "ranges.seal",
               "target" => %{"range" => "r1", "offset" => 100},
               "expected" => %{"range" => %{"accepted_offset" => 120}},
               "plan" => %{
                 "segments_sealed" => ["r1/7"],
                 "copies_fenced" => ["node-b"],
                 "records" => %{"count" => 20, "relation" => "gte"}
               },
               "audit_id" => audit_id
             } = plan

      assert %{event_type: :mutation_dry_run, status: :success, username: "seal_tester", ip: "127.0.0.1"} =
               event(audit_id)

      assert %{metadata: %{mutation: "ranges.seal", target: "r1"}} = event(audit_id)
      assert SealMutation.applied() == 0
    end

    test "the plan runs at low priority, and the request is back at its own after" do
      priority = Process.info(self(), :priority)
      preview()
      assert SealMutation.planned_at() == {:priority, :low}
      assert Process.info(self(), :priority) == priority
    end

    test "with every copy in reach, the count is exact" do
      SealMutation.put_state(%{accepted: 120, reachable: true})
      assert %{"plan" => %{"records" => %{"relation" => "eq"}}} = preview()
    end

    test "the apply of the previewed expectation applies, with its own audit id passed to the change" do
      %{"expected" => expected, "audit_id" => dry_run_id} = preview()

      assert {200, %{"result" => result, "audit_id" => audit_id}, _response} =
               run(%{"offset" => 100, "expected" => expected}, :apply)

      assert result == %{"sealed" => true, "audit_id_seen" => audit_id}
      assert audit_id != dry_run_id
      assert %{event_type: :mutation_requested, status: :success} = event(audit_id)
      assert SealMutation.applied() == 1
    end
  end

  describe "the expected state" do
    test "an apply without it is 428, audited, and nothing is applied" do
      assert {428, %{"type" => "errors.mutations.expected_required", "audit_id" => id}, _response} =
               run(%{"offset" => 100}, :apply)

      assert %{event_type: :mutation_requested, status: :failure} = event(id)
      assert SealMutation.applied() == 0
    end

    test "an expected the state moved away from is 409 with the difference, and nothing is applied" do
      %{"expected" => expected} = preview()
      SealMutation.put_state(%{accepted: 140, reachable: false})

      assert {409, problem, _response} = run(%{"offset" => 100, "expected" => expected}, :apply)

      assert %{
               "type" => "errors.mutations.state_changed",
               "reason" => "changed",
               "changes" => [%{"path" => ["range", "accepted_offset"], "expected" => 120, "actual" => 140}],
               "audit_id" => id
             } = problem

      refute Map.has_key?(problem, "expected")
      assert SealMutation.applied() == 0

      # The entry records the server's value and only the size of the client's.
      assert %{
               status: :failure,
               metadata: %{
                 reason: "errors.mutations.state_changed",
                 changes: [change],
                 unknown_paths: 0,
                 sent_bytes: bytes
               }
             } = event(id)

      assert change == %{path: ["range", "accepted_offset"], actual: 140, expected: "<3 bytes>"}
      assert bytes == byte_size(Jason.encode!(expected))
    end

    test "a compare and set the state machine refused names what moved between the check and the commit" do
      %{"expected" => expected} = preview()
      SealMutation.on_apply(fn state -> {{:error, :range_changed}, %{state | accepted: 150}} end)

      assert {409, %{"reason" => "changed", "changes" => [%{"expected" => 120, "actual" => 150}], "audit_id" => id},
              _response} = run(%{"offset" => 100, "expected" => expected}, :apply)

      assert %{event_type: :mutation_requested} = event(id)
    end

    test "a refusal after which nothing differs any more says the state changed and came back" do
      %{"expected" => expected} = preview()
      SealMutation.on_apply(fn state -> {{:error, :range_changed}, state} end)

      assert {409, %{"reason" => "changed_and_restored", "changes" => []}, _response} =
               run(%{"offset" => 100, "expected" => expected}, :apply)
    end

    test "a refusal of the change that is not a compare and set is answered as itself, with the audit id" do
      %{"expected" => expected} = preview()
      SealMutation.on_apply(fn state -> {{:error, :timeout}, state} end)

      assert {503, %{"type" => "errors.policies.timeout", "audit_id" => _id}, _response} =
               run(%{"offset" => 100, "expected" => expected}, :apply)
    end

    test "a plan the change would be refused with refuses the dry run too, audited" do
      response = Mutation.run(request(~s({"offset": 1})), SealMutation, ["missing"], @subject, :dry_run)
      assert %{"type" => "errors.policies.no_such_topic", "audit_id" => id} = Jason.decode!(response.resp_body)
      assert response.status == 404
      assert %{event_type: :mutation_dry_run, status: :failure, metadata: %{reason: reason}} = event(id)
      # The reason is the problem type, the server's own text.
      assert reason == "errors.policies.no_such_topic"
    end

    test "the expected member is the contract's: a dry run takes none, an apply's is an object" do
      assert {400, _problem, _response} = run(%{"offset" => 1, "expected" => %{}}, :dry_run)
      assert {400, _problem, _response} = run(%{"offset" => 1, "expected" => "x"}, :apply)
    end
  end

  describe "the body" do
    test "must be a JSON object; an empty one is {}" do
      assert {400, %{"type" => "errors.http.invalid_request"}, _response} = run("{nope", :dry_run)
      assert {400, _problem, _response} = run("[1]", :dry_run)
      # The seal needs an offset, so its own parse refuses {}.
      assert {400, _problem, _response} = run("", :dry_run)
    end

    test "a declared length above the limit is refused before reading, and the connection closed" do
      headers = [{"content-type", "application/json"}, {"content-length", "70000"}]
      assert {413, %{"type" => "errors.http.payload_too_large"}, response} = run("{}", :dry_run, headers: headers)
      assert get_resp_header(response, "connection") == ["close"]
    end

    test "a malformed declared length is refused" do
      headers = [{"content-type", "application/json"}, {"content-length", "12abc"}]
      assert {400, _problem, _response} = run("{}", :dry_run, headers: headers)
    end

    test "a body without a declared length is read in pieces and refused once it passes the limit" do
      padded = Jason.encode!(%{"offset" => 1, "pad" => String.duplicate("x", RequestBody.max_bytes())})
      assert {413, _problem, response} = run(padded, :dry_run)
      assert get_resp_header(response, "connection") == ["close"]

      # Exactly at the limit is read.
      fit = ~s({"offset": 1}) <> String.duplicate(" ", RequestBody.max_bytes() - 13)
      assert byte_size(fit) == RequestBody.max_bytes()
      assert {200, _plan, _response} = run(fit, :dry_run)
    end

    test "a body that does not arrive within the deadline is 408, and the connection closed" do
      original = Application.fetch_env(:malachi, :dashboard_recv_timeout_ms)
      Application.put_env(:malachi, :dashboard_recv_timeout_ms, 0)

      try do
        assert {408, %{"type" => "errors.http.request_timeout"}, response} = run(%{"offset" => 1}, :dry_run)
        assert get_resp_header(response, "connection") == ["close"]
      after
        case original do
          {:ok, value} -> Application.put_env(:malachi, :dashboard_recv_timeout_ms, value)
          :error -> Application.delete_env(:malachi, :dashboard_recv_timeout_ms)
        end
      end
    end
  end

  describe "origin" do
    test "only JSON, and no cross site or same site request, before the body is read" do
      assert {415, _problem, _response} = run(%{"offset" => 1}, :dry_run, headers: [{"content-type", "text/plain"}])

      for site <- ["cross-site", "same-site"] do
        headers = [{"content-type", "application/json"}, {"sec-fetch-site", site}]

        assert {403, %{"type" => "errors.auth.csrf_rejected"}, _response} =
                 run(%{"offset" => 1}, :dry_run, headers: headers)
      end

      for site <- ["same-origin", "none"] do
        headers = [{"content-type", "application/json"}, {"sec-fetch-site", site}]
        assert {200, _plan, _response} = run(%{"offset" => 1}, :dry_run, headers: headers)
      end
    end

    test "with authentication disabled, only localhost or an IP literal addresses a mutation, as the dashboard" do
      anonymous = Access.anonymous()

      for host <- ["localhost", "LOCALHOST.", "127.0.0.1", "[::1]", "10.0.0.7"] do
        assert {200, %{"audit_id" => id}, _response} = run(%{"offset" => 1}, :dry_run, host: host, subject: anonymous)
        assert %{username: "dashboard"} = event(id)
      end

      for host <- ["malachi.example", "localhost.attacker.example", "127.0.0.1.nip.io", ""] do
        assert {403, %{"type" => "errors.auth.host_rejected"}, _response} =
                 run(%{"offset" => 1}, :dry_run, host: host, subject: anonymous)
      end

      # Authenticated, the host is not the guard.
      assert {200, _plan, _response} = run(%{"offset" => 1}, :dry_run, host: "malachi.example")
    end

    test "a refusal before planning is recorded without the wait, by its problem type" do
      run(%{"offset" => 1}, :dry_run, host: "malachi.example", subject: Access.anonymous())
      _ = :sys.get_state(AuditLog)

      assert Enum.any?(
               AuditLog.get_events_by_user("dashboard"),
               &match?(
                 %{event_type: :mutation_dry_run, status: :failure, metadata: %{reason: "errors.auth.host_rejected"}},
                 &1
               )
             )
    end
  end

  test "an audit log that does not answer refuses the change, and nothing is applied" do
    %{"expected" => expected} = preview()
    :ok = :sys.suspend(AuditLog)

    try do
      assert {503, %{"type" => "errors.mutations.audit_unavailable"} = problem, _response} =
               run(%{"offset" => 100, "expected" => expected}, :apply)

      refute Map.has_key?(problem, "audit_id")
    after
      :ok = :sys.resume(AuditLog)
    end

    assert SealMutation.applied() == 0
  end
end
