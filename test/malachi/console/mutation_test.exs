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

  defmodule Reached do
    # `Malachi.Test.SealMutation` as a change whose command `ra` may send again: its stale refusals find the state
    # the request asked for unless the test says otherwise.
    @behaviour Mutation
    alias Malachi.Test.SealMutation

    @impl true
    defdelegate name, to: SealMutation
    @impl true
    defdelegate parse(params, body), to: SealMutation
    @impl true
    defdelegate plan(request), to: SealMutation
    @impl true
    defdelegate apply(request, plan, actor, audit_id), to: SealMutation
    @impl true
    defdelegate stale?(reason), to: SealMutation

    @impl true
    def reached?(request, plan, replan) do
      Process.put({__MODULE__, :asked}, {request, plan, replan})
      Process.get({__MODULE__, :answer}, true)
    end

    def asked, do: Process.get({__MODULE__, :asked})
    def answer(reached?), do: Process.put({__MODULE__, :answer}, reached?)
  end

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

  describe "the answer of a refused apply, recorded" do
    import ExUnit.CaptureLog

    # The `:mutation_failed` entries linked to the request `audit_id`.
    defp answered(audit_id) do
      _ = :sys.get_state(AuditLog)
      {_request, outcomes, _truncated} = AuditLog.linked(audit_id, 100)
      Enum.filter(outcomes, &(&1.event_type == :mutation_failed))
    end

    defp apply_previewed(on_apply) do
      SealMutation.put_state(%{accepted: 120, reachable: false})
      %{"expected" => expected} = preview()
      SealMutation.on_apply(on_apply)
      run(%{"offset" => 100, "expected" => expected}, :apply)
    end

    test "a stale refusal records the answer the client got, never the change's own reason" do
      for {to, reason} <- [{150, "changed"}, {120, "changed_and_restored"}] do
        assert {409, %{"reason" => ^reason, "audit_id" => id}, _response} =
                 apply_previewed(fn state -> {{:error, :range_changed}, %{state | accepted: to}} end)

        assert [entry] = answered(id)
        assert %{status: :failure, username: "seal_tester", ip: "127.0.0.1"} = entry

        assert entry.metadata == %{
                 audit_id: id,
                 mutation: "ranges.seal",
                 reason: "errors.mutations.state_changed",
                 outcome_unknown: false
               }
      end
    end

    test "a re-plan refused after a stale apply of a change never sent again records its own refusal" do
      for reason <- [:no_such_topic, :timeout] do
        assert {_status, %{"audit_id" => id} = problem, _response} =
                 apply_previewed(fn state -> {{:error, :range_changed}, Map.put(state, :plan_error, reason)} end)

        assert [%{metadata: %{reason: type, outcome_unknown: false}}] = answered(id)
        assert type == problem["type"]
      end
    end

    test "a refusal that may have committed says so, to the client too, and keeps its own type" do
      assert {503, %{"type" => "errors.policies.timeout", "reason" => "outcome_unknown", "audit_id" => id}, _response} =
               apply_previewed(fn state -> {{:error, :timeout}, state} end)

      assert [%{metadata: %{reason: "errors.policies.timeout", outcome_unknown: true}}] = answered(id)

      # A leader that took the command and then went down, shut down or timed out, directly or behind a vnode.
      for reason <- [
            {:broker_unavailable, :noproc},
            :nodedown,
            :shutdown,
            {:raft, :timeout},
            {:raft, :nodedown},
            {:raft, :shutdown},
            # The last server tried, after the members before it were passed over: the leader among them may have
            # taken the command and gone down.
            :noproc,
            :system_not_started,
            {:raft, :noproc}
          ] do
        assert {503, %{"reason" => "outcome_unknown", "audit_id" => id}, _response} =
                 apply_previewed(fn state -> {{:error, reason}, state} end)

        assert [%{metadata: %{outcome_unknown: true}}] = answered(id), inspect(reason)
      end

      assert {503, %{"reason" => "outcome_unknown", "audit_id" => id}, _response} =
               apply_previewed(fn state -> {{:error, {:control_plane_unavailable, :outcome_unknown}}, state} end)

      assert [%{metadata: %{outcome_unknown: true}}] = answered(id)
    end

    test "a refusal that proves nothing committed does not say it may have" do
      assert {409, %{"type" => "errors.ranges.no_survivor", "audit_id" => id} = problem, _response} =
               apply_previewed(fn state -> {{:error, :no_survivor}, state} end)

      refute Map.has_key?(problem, "reason")
      assert [%{metadata: %{reason: "errors.ranges.no_survivor", outcome_unknown: false}}] = answered(id)
    end

    test "a stale refusal that finds what the request asked for may be its own command sent again" do
      SealMutation.put_state(%{accepted: 120, reachable: false})
      %{"expected" => expected} = preview()
      SealMutation.on_apply(fn state -> {{:error, :range_changed}, %{state | accepted: 150}} end)

      response =
        Mutation.run(request(encode(%{"offset" => 100, "expected" => expected})), Reached, ["r1"], @subject, :apply)

      assert %{
               "type" => "errors.cluster.control_plane_unavailable",
               "reason" => "outcome_unknown",
               "audit_id" => id
             } = Jason.decode!(response.resp_body)

      assert response.status == 503
      assert [%{metadata: %{reason: "errors.cluster.control_plane_unavailable", outcome_unknown: true}}] = answered(id)
      assert {%{range: "r1", offset: 100}, %{expected: _}, {:ok, %{command: 150}}} = Reached.asked()
    end

    test "a stale refusal of a change that may be sent again is not known when the re-plan cannot say" do
      Reached.answer(false)
      %{"expected" => expected} = preview()
      body = encode(%{"offset" => 100, "expected" => expected})

      # A re-plan that is refused, times out, or crashes after the refusal.
      for after_refusal <- [&Map.put(&1, :plan_error, :no_such_topic), &Map.put(&1, :plan_error, :timeout)] do
        SealMutation.put_state(%{accepted: 120, reachable: false})
        SealMutation.on_apply(fn state -> {{:error, :range_changed}, after_refusal.(state)} end)
        response = Mutation.run(request(body), Reached, ["r1"], @subject, :apply)

        assert response.status == 503
        assert %{"reason" => "outcome_unknown", "audit_id" => id} = Jason.decode!(response.resp_body)

        assert [%{metadata: %{reason: "errors.cluster.control_plane_unavailable", outcome_unknown: true}}] =
                 answered(id)
      end

      log =
        capture_log(fn ->
          SealMutation.put_state(%{accepted: 120, reachable: false})
          SealMutation.on_apply(fn _state -> {{:error, :range_changed}, %{accepted: :not_a_number}} end)
          response = Mutation.run(request(body), Reached, ["r1"], @subject, :apply)

          assert response.status == 503
          assert %{"reason" => "outcome_unknown", "audit_id" => id} = Jason.decode!(response.resp_body)
          assert [%{metadata: %{outcome_unknown: true}}] = answered(id)
        end)

      assert log =~ "crashed in plan"
    end

    test "a stale refusal of a change that may be sent again, whose re-plan finds another state, is a 409" do
      Reached.answer(false)
      %{"expected" => expected} = preview()
      SealMutation.on_apply(fn state -> {{:error, :range_changed}, %{state | accepted: 150}} end)

      response =
        Mutation.run(request(encode(%{"offset" => 100, "expected" => expected})), Reached, ["r1"], @subject, :apply)

      assert response.status == 409
      assert %{"reason" => "changed", "audit_id" => id} = Jason.decode!(response.resp_body)
      assert [%{metadata: %{outcome_unknown: false}}] = answered(id)
    end

    test "an apply that raises, exits or throws may have committed: answered so, logged with its trace" do
      crashes = [
        fn _state -> raise ArgumentError, "apply blew up" end,
        fn _state -> exit(:apply_exited) end,
        fn _state -> throw(:apply_threw) end
      ]

      for {crash, trace} <- Enum.zip(crashes, ["apply blew up", "apply_exited", "apply_threw"]) do
        log =
          capture_log(fn ->
            assert {503, problem, _response} = apply_previewed(crash)

            assert %{
                     "type" => "errors.cluster.control_plane_unavailable",
                     "reason" => "outcome_unknown",
                     "audit_id" => id
                   } = problem

            assert [%{metadata: %{reason: "errors.cluster.control_plane_unavailable", outcome_unknown: true}}] =
                     answered(id)

            send(self(), {:audit_id, id})
          end)

        assert_received {:audit_id, id}
        assert log =~ "ranges.seal"
        assert log =~ id
        assert log =~ trace
      end
    end

    test "a re-plan that raises after a stale apply of a change never sent again is a 500, recorded once" do
      log =
        capture_log(fn ->
          assert {500, %{"type" => "errors.http.internal", "audit_id" => id}, _response} =
                   apply_previewed(fn _state -> {{:error, :range_changed}, %{accepted: :not_a_number}} end)

          assert [%{metadata: %{reason: "errors.http.internal", outcome_unknown: false}}] = answered(id)
          send(self(), {:audit_id, id})
        end)

      assert_received {:audit_id, id}
      assert log =~ id
      assert log =~ "crashed in plan"
      assert log =~ "MatchError"
    end

    test "a change found stale before the apply writes no answer of its own: the request entry says it" do
      %{"expected" => expected} = preview()
      SealMutation.put_state(%{accepted: 140, reachable: false})

      assert {409, %{"audit_id" => id}, _response} = run(%{"offset" => 100, "expected" => expected}, :apply)
      assert %{status: :failure} = event(id)
      assert answered(id) == []
    end

    test "an apply that succeeds writes no answer of its own" do
      assert {200, %{"audit_id" => id}, _response} = apply_previewed(fn state -> {:ok, state} end)
      assert answered(id) == []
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
