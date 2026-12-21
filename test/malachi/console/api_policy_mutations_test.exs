defmodule Malachi.Console.ApiPolicyMutationsTest do
  # The storage policy mutations of /api/v1 over real HTTP against the console the application started:
  # define, delete and bind, each with its dry run, its compare and set and its audit entry. The two reads
  # the dashboard keeps (GET /policies and GET /topics/:t/policy) read the outcome back.
  # async: false: users, the policy store, the audit log and the application env are node global.
  use ExUnit.Case, async: false

  alias Malachi.AuditLog
  alias Malachi.Cluster.PolicyStore
  alias Malachi.Console.Endpoint
  alias Malachi.DataPlaneRouter
  alias Malachi.LogApi
  alias Malachi.Policies
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.HttpClient

  setup do
    Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)
    suffix = System.unique_integer([:positive])
    name = "mutation_policy_#{suffix}"
    topic = "mutation-topic-#{suffix}"
    :ok = LogApi.create_topic(DataPlaneRouter.shard_for(topic), topic)

    on_exit(fn -> PolicyStore.delete(name) end)

    %{
      admin: AccessHelper.account!("mutation_admin", [], :admin),
      editor: AccessHelper.account!("mutation_editor", [], :editor),
      name: name,
      topic: topic,
      define: "/api/v1/policies/#{name}/define",
      delete: "/api/v1/policies/#{name}/delete",
      bind: "/api/v1/topics/#{topic}/policy/bind"
    }
  end

  defp post(path, token, body, headers \\ []),
    do: AccessHelper.call(:console, "POST", path, token, body: body, headers: headers)

  # A dry run and the apply of what it previewed, which must pass.
  defp preview_and_apply(path, token, body) do
    assert %{status: 200, json: %{"expected" => expected}} = post(path <> "/dry_run", token, body)
    assert %{status: 200} = response = post(path, token, Map.put(body, "expected", expected))
    response
  end

  defp event(audit_id), do: AuditLog.get_event(audit_id)

  describe "define" do
    test "the dry run says what changes and changes nothing; the apply of its expected defines", ctx do
      fields = %{"retention.max_age_ms" => 3_600_000}

      assert %{status: 200, json: plan} = post(ctx.define <> "/dry_run", ctx.editor, %{"fields" => fields})

      assert %{
               "mutation" => "policies.define",
               "target" => %{"policy" => name},
               "expected" => %{"definition" => nil},
               "plan" => %{
                 "state_machines" => ["policies"],
                 "changes" => [
                   %{"object" => object, "field" => "retention.max_age_ms", "from" => nil, "to" => 3_600_000}
                 ],
                 "segments_sealed" => [],
                 "copies_fenced" => [],
                 "cursors_moved" => [],
                 "topics" => %{"count" => 0, "names" => []}
               },
               "audit_id" => audit_id
             } = plan

      assert name == ctx.name
      assert object == "policy:#{ctx.name}"
      # A definition touches the policy store alone: nothing else is expected.
      assert map_size(plan["expected"]) == 1
      assert Map.has_key?(plan["plan"], "records") and Map.has_key?(plan["plan"], "segments_expiring")
      assert Map.has_key?(plan, "sampled_at")
      assert :error == Map.fetch(elem(PolicyStore.fetch_all(), 1), ctx.name)

      assert %{event_type: :mutation_dry_run, status: :success, metadata: %{mutation: "policies.define"}} =
               event(audit_id)

      expected = plan["expected"]
      assert %{status: 200, json: applied} = post(ctx.define, ctx.editor, %{"fields" => fields, "expected" => expected})
      assert %{"result" => %{"policy" => _, "definition" => ^fields}, "audit_id" => apply_id} = applied
      assert apply_id != audit_id
      assert {:ok, %{retention: %{max_age_ms: 3_600_000}}} = Map.fetch(elem(PolicyStore.fetch_all(), 1), ctx.name)

      assert %{event_type: :mutation_requested, status: :success} = event(apply_id)
      _ = :sys.get_state(AuditLog)

      # The outcome entry Malachi.Policies writes carries the same id.
      assert Enum.any?(
               AuditLog.get_events_by_user("mutation_editor"),
               &match?(%{event_type: :policy_defined, metadata: %{audit_id: ^apply_id}}, &1)
             )
    end

    test "an apply without the expected state is 428, audited, and changes nothing", ctx do
      assert %{status: 428, json: %{"type" => "errors.mutations.expected_required", "audit_id" => audit_id}} =
               post(ctx.define, ctx.editor, %{"fields" => %{}})

      assert %{event_type: :mutation_requested, status: :failure} = event(audit_id)
      assert :error == Map.fetch(elem(PolicyStore.fetch_all(), 1), ctx.name)
    end

    test "a change made through another surface after the dry run refuses the apply, naming it", ctx do
      fields = %{"retention.max_bytes" => 10}

      assert %{status: 200, json: %{"expected" => expected}} =
               post(ctx.define <> "/dry_run", ctx.editor, %{"fields" => fields})

      # The CLI and the wire define through the same service, without a preview.
      :ok = Policies.define(ctx.name, [{"retention.max_age_ms", 60_000}], "cli@test")

      assert %{status: 409, json: refused} = post(ctx.define, ctx.editor, %{"fields" => fields, "expected" => expected})

      assert %{
               "type" => "errors.mutations.state_changed",
               "reason" => "changed",
               "changes" => [
                 %{"path" => ["definition"], "expected" => nil, "actual" => %{"retention.max_age_ms" => 60_000}}
               ],
               "audit_id" => audit_id
             } = refused

      refute Map.has_key?(refused, "expected")
      assert %{status: :failure, metadata: %{changes: [%{path: ["definition"]}]}} = event(audit_id)
      assert {:ok, %{retention: %{max_age_ms: 60_000}}} = Map.fetch(elem(PolicyStore.fetch_all(), 1), ctx.name)
    end

    test "a topic bound after the dry run does not refuse a definition: defining touches the store alone", ctx do
      :ok = Policies.define(ctx.name, [], "cli@test")

      assert %{status: 200, json: %{"expected" => expected, "plan" => %{"topics" => %{"count" => 0}}}} =
               post(ctx.define <> "/dry_run", ctx.editor, %{"fields" => %{}})

      :ok = Policies.bind(ctx.topic, ctx.name, "cli@test")

      assert %{status: 200} = post(ctx.define, ctx.editor, %{"fields" => %{}, "expected" => expected})
    end

    test "with the bound topics out of reach, a definition is still planned and applied, without them", ctx do
      cluster = Application.get_env(:malachi, :log_cluster)
      Application.put_env(:malachi, :log_cluster, :no_such_metadata_cluster)
      on_exit(fn -> Application.put_env(:malachi, :log_cluster, cluster) end)

      assert {:error, _unreachable} = Malachi.Application.bound_topics(ctx.name)

      assert %{
               status: 200,
               json: %{"expected" => expected, "plan" => %{"topics" => nil, "estimate" => "unavailable"}}
             } = post(ctx.define <> "/dry_run", ctx.editor, %{"fields" => %{}})

      assert %{status: 200} = post(ctx.define, ctx.editor, %{"fields" => %{}, "expected" => expected})

      # A deletion still needs them: it refuses while topics are bound, so it cannot be planned without them.
      assert %{status: 503, json: %{"type" => "errors.policies.bindings_unavailable"}} =
               post(ctx.delete <> "/dry_run", ctx.editor, %{})
    end

    test "an expected the client rewrote is a difference, even a number written as a float", ctx do
      :ok = Policies.define(ctx.name, [{"retention.max_age_ms", 60_000}], "cli@test")

      assert %{status: 200, json: %{"expected" => expected}} =
               post(ctx.define <> "/dry_run", ctx.editor, %{"fields" => %{}})

      rewritten = put_in(expected, ["definition", "retention.max_age_ms"], 60_000.0)

      assert %{status: 409, json: %{"changes" => [%{"path" => ["definition", "retention.max_age_ms"]}]}} =
               post(ctx.define, ctx.editor, %{"fields" => %{}, "expected" => rewritten})

      unknown = Map.put(expected, "extra", 1)

      assert %{status: 409, json: %{"changes" => [%{"path" => ["extra"], "actual" => nil}], "audit_id" => audit_id}} =
               post(ctx.define, ctx.editor, %{"fields" => %{}, "expected" => unknown})

      # The entry records the paths the server knows; an unknown one is only counted.
      assert %{metadata: %{changes: [], unknown_paths: 1}} = event(audit_id)
    end

    test "refusals are named the way the service names them, dry run and apply alike", ctx do
      for path <- [ctx.define <> "/dry_run", ctx.define] do
        body = fn fields ->
          if String.ends_with?(path, "dry_run"),
            do: %{"fields" => fields},
            else: %{"fields" => fields, "expected" => %{}}
        end

        assert %{status: 400, json: %{"type" => "errors.policies.unknown_policy_field", "field" => "retention.ms"}} =
                 post(path, ctx.editor, body.(%{"retention.ms" => 1}))

        assert %{status: 400, json: %{"type" => "errors.policies.missing_policy_field"}} =
                 post(path, ctx.editor, body.(%{"retention.max_pin_bytes" => 1}))

        assert %{status: 400, json: %{"type" => "errors.http.invalid_request"}} = post(path, ctx.editor, %{"nope" => 1})
      end

      # Any non-empty name names a policy, but the entry records one that is not short safe text by its size.
      assert %{status: 200, json: %{"audit_id" => audit_id}} =
               post("/api/v1/policies/bad%0Aname/define/dry_run", ctx.editor, %{"fields" => %{}})

      assert %{metadata: %{target: "<8 bytes>"}} = event(audit_id)
      assert %{status: 400} = post("/api/v1/policies/bad%zzname/define/dry_run", ctx.editor, %{"fields" => %{}})

      # A dry run takes no expectation; an apply's is an object.
      assert %{status: 400} = post(ctx.define <> "/dry_run", ctx.editor, %{"fields" => %{}, "expected" => %{}})
      assert %{status: 400} = post(ctx.define, ctx.editor, %{"fields" => %{}, "expected" => [1]})
    end

    test "a policy store that cannot be read refuses the dry run with 503", ctx do
      server_id = {PolicyStore.cluster_name(), node()}
      :ok = :ra.stop_server(:default, server_id)

      try do
        assert %{status: 503, json: %{"type" => "errors.policies.unavailable"}} =
                 post(ctx.define <> "/dry_run", ctx.editor, %{"fields" => %{}})
      after
        :ok = :ra.restart_server(:default, server_id)
      end
    end
  end

  describe "delete" do
    test "a bound policy is refused, dry run included, with the topics counted and named", ctx do
      :ok = Policies.define(ctx.name, [], "cli@test")
      :ok = Policies.bind(ctx.topic, ctx.name, "cli@test")

      for path <- [ctx.delete <> "/dry_run", ctx.delete] do
        body = if String.ends_with?(path, "dry_run"), do: %{}, else: %{"expected" => %{}}

        assert %{status: 409, json: %{"type" => "errors.policies.policy_in_use", "topics" => topics, "audit_id" => id}} =
                 post(path, ctx.editor, body)

        assert topics == %{"count" => 1, "names" => [ctx.topic]}
        # The entry counts and digests them; the names are the response's.
        assert %{metadata: %{topics: %{"count" => 1, "digest" => _}}} = event(id)
      end
    end

    test "forced, it previews the topics it leaves unresolved and deletes", ctx do
      :ok = Policies.define(ctx.name, [{"retention.max_age_ms", 60_000}], "cli@test")
      :ok = Policies.bind(ctx.topic, ctx.name, "cli@test")

      assert %{status: 200, json: %{"plan" => plan, "expected" => expected}} =
               post(ctx.delete <> "/dry_run", ctx.editor, %{"force" => true})

      assert plan["topics"] == %{"count" => 1, "names" => [ctx.topic]}
      assert [%{"field" => "retention.max_age_ms", "from" => 60_000, "to" => nil}] = plan["changes"]
      assert expected["definition"] == %{"retention.max_age_ms" => 60_000}

      assert %{status: 200, json: %{"result" => %{"deleted" => true}}} =
               post(ctx.delete, ctx.editor, %{"force" => true, "expected" => expected})

      assert :error == Map.fetch(elem(PolicyStore.fetch_all(), 1), ctx.name)

      assert %{status: 200, json: %{"resolution" => "unresolved"}} =
               AccessHelper.call(:dashboard, "GET", "/topics/#{ctx.topic}/policy", ctx.editor)
    end

    test "a name nothing defines deletes nothing and answers 200", ctx do
      assert %{status: 200, json: %{"plan" => %{"changes" => []}, "expected" => %{"definition" => nil}}} =
               post(ctx.delete <> "/dry_run", ctx.editor, %{})

      assert %{json: %{"result" => %{"deleted" => true}}} = preview_and_apply(ctx.delete, ctx.editor, %{})
    end

    test "force must be a boolean", ctx do
      assert %{status: 400} = post(ctx.delete <> "/dry_run", ctx.editor, %{"force" => "true"})
    end
  end

  describe "bind" do
    test "binds and detaches through the preview, read back from the dashboard", ctx do
      :ok = Policies.define(ctx.name, [{"retention.max_bytes", 0}], "cli@test")

      assert %{status: 200, json: plan} = post(ctx.bind <> "/dry_run", ctx.editor, %{"policy" => ctx.name})

      assert %{
               "mutation" => "topics.policy.bind",
               "expected" => %{
                 "topic" => %{"root" => root, "policy" => nil},
                 "definition" => %{"retention.max_bytes" => 0}
               },
               "plan" => %{
                 "state_machines" => ["metadata"],
                 "changes" => [%{"field" => "policy", "to" => to}],
                 "topics" => %{"count" => 1}
               }
             } = plan

      assert is_integer(root) and to == ctx.name

      assert %{status: 200} = post(ctx.bind, ctx.editor, %{"policy" => ctx.name, "expected" => plan["expected"]})
      read = fn -> AccessHelper.call(:dashboard, "GET", "/topics/#{ctx.topic}/policy", ctx.editor).json end
      assert %{"policy" => policy} = read.()
      assert policy == ctx.name

      preview_and_apply(ctx.bind, ctx.editor, %{"policy" => nil})
      assert %{"policy" => nil} = read.()
    end

    test "a binding changed through another surface after the dry run refuses the apply", ctx do
      :ok = Policies.define(ctx.name, [], "cli@test")
      assert %{json: %{"expected" => expected}} = post(ctx.bind <> "/dry_run", ctx.editor, %{"policy" => ctx.name})
      :ok = Policies.bind(ctx.topic, ctx.name, "cli@test")

      assert %{
               status: 409,
               json: %{"changes" => [%{"path" => ["topic", "policy"], "expected" => nil, "actual" => actual}]}
             } =
               post(ctx.bind, ctx.editor, %{"policy" => ctx.name, "expected" => expected})

      assert actual == ctx.name
    end

    # The root is what tells a topic apart from one deleted and created again under its name. Deleting a topic
    # on the broker the whole suite shares raises its range numbering for every topic created after, so the
    # recreation itself is the state machine's test (metadata_test.exs); here the apply carries the root of
    # an earlier incarnation.
    test "an expected root that is not the topic's current one refuses the apply", ctx do
      :ok = Policies.define(ctx.name, [], "cli@test")
      assert %{json: %{"expected" => expected}} = post(ctx.bind <> "/dry_run", ctx.editor, %{"policy" => ctx.name})
      earlier = update_in(expected, ["topic", "root"], &(&1 + 1))

      assert %{status: 409, json: %{"changes" => [%{"path" => ["topic", "root"]}]}} =
               post(ctx.bind, ctx.editor, %{"policy" => ctx.name, "expected" => earlier})

      assert %{"policy" => nil} = AccessHelper.call(:dashboard, "GET", "/topics/#{ctx.topic}/policy", ctx.editor).json
    end

    test "refusals: a policy nothing defines, a topic that does not exist, a body that is not one", ctx do
      assert %{status: 404, json: %{"type" => "errors.policies.no_such_policy", "audit_id" => _}} =
               post(ctx.bind <> "/dry_run", ctx.editor, %{"policy" => ctx.name})

      assert %{status: 404, json: %{"type" => "errors.policies.no_such_topic"}} =
               post("/api/v1/topics/ghost-#{System.unique_integer([:positive])}/policy/bind/dry_run", ctx.editor, %{
                 "policy" => nil
               })

      assert %{status: 400} = post(ctx.bind <> "/dry_run", ctx.editor, %{"policy" => 1})
      assert %{status: 400} = post(ctx.bind <> "/dry_run", ctx.editor, %{})
      assert %{status: 400} = post(ctx.bind <> "/dry_run", ctx.editor, %{"policy" => nil, "other" => 1})
    end
  end

  describe "the contract's guards, over HTTP" do
    test "a viewer is refused with the role it lacks, a token with read_only_token", ctx do
      viewer = AccessHelper.account!("mutation_viewer", [], :viewer)

      assert %{status: 403, json: %{"required_role" => "editor"}} =
               post(ctx.define <> "/dry_run", viewer, %{"fields" => %{}})

      token = AccessHelper.api_token!("mutation_admin")

      assert %{status: 403, json: %{"type" => "errors.auth.read_only_token"}} =
               post(ctx.define <> "/dry_run", token, %{"fields" => %{}})
    end

    test "a body that is not JSON, a cross site request and an oversized body are refused before any work", ctx do
      response =
        AccessHelper.call(:console, "POST", ctx.define <> "/dry_run", ctx.editor,
          headers: [{"Content-Type", "text/plain"}, {"Content-Length", "0"}]
        )

      assert %{status: 415} = response

      for site <- ["cross-site", "same-site"] do
        assert %{status: 403, json: %{"type" => "errors.auth.csrf_rejected"}} =
                 post(ctx.define <> "/dry_run", ctx.editor, %{"fields" => %{}}, [{"Sec-Fetch-Site", site}])
      end

      assert %{status: 200} =
               post(ctx.define <> "/dry_run", ctx.editor, %{"fields" => %{}}, [{"Sec-Fetch-Site", "same-origin"}])

      large = %{"fields" => %{}, "pad" => String.duplicate("x", 64 * 1024)}
      assert %{status: 413} = response = post(ctx.define <> "/dry_run", ctx.editor, large)
      assert AccessHelper.header(response, "connection") == "close"
    end

    test "a chunked body is refused before any of it is read, and the connection closed", ctx do
      response =
        AccessHelper.call(:console, "POST", ctx.define <> "/dry_run", ctx.editor,
          headers: [{"Content-Type", "application/json"}, {"Transfer-Encoding", "chunked"}]
        )

      assert %{status: 411, json: %{"type" => "errors.http.length_required"}} = response
      assert AccessHelper.header(response, "connection") == "close"
    end

    test "a body slower than the deadline is refused as the contract's own 408, and recorded", ctx do
      original = Application.fetch_env(:malachi, :dashboard_recv_timeout_ms)
      Application.put_env(:malachi, :dashboard_recv_timeout_ms, 300)

      on_exit(fn ->
        case original do
          {:ok, value} -> Application.put_env(:malachi, :dashboard_recv_timeout_ms, value)
          :error -> Application.delete_env(:malachi, :dashboard_recv_timeout_ms)
        end
      end)

      {:ok, socket} = HttpClient.connect(Endpoint.port())

      headers = [
        {"Authorization", "Bearer #{ctx.editor}"},
        {"Content-Type", "application/json"},
        {"Content-Length", "100"}
      ]

      # Ten of the hundred bytes stated, and then nothing.
      :ok = HttpClient.send_raw(socket, [HttpClient.encode("POST", ctx.define <> "/dry_run", headers), "{\"fields\":"])
      assert {:ok, response, _rest} = HttpClient.recv(socket, "", timeout: 3_000)
      :gen_tcp.close(socket)

      assert %{status: 408} = response
      assert %{"type" => "errors.http.request_timeout"} = Jason.decode!(response.body)
      assert HttpClient.header(response, "connection") == "close"

      _ = :sys.get_state(AuditLog)

      assert Enum.any?(
               AuditLog.get_events_by_user("mutation_editor"),
               &match?(%{event_type: :mutation_dry_run, metadata: %{reason: "errors.http.request_timeout"}}, &1)
             )
    end

    test "with authentication off, a change is the dashboard's and only localhost or an IP may ask", ctx do
      original = Application.fetch_env(:malachi, :dashboard_auth_enabled)
      Application.put_env(:malachi, :dashboard_auth_enabled, false)

      on_exit(fn ->
        case original do
          {:ok, value} -> Application.put_env(:malachi, :dashboard_auth_enabled, value)
          :error -> Application.delete_env(:malachi, :dashboard_auth_enabled)
        end
      end)

      assert %{status: 403, json: %{"type" => "errors.auth.host_rejected"}} =
               post(ctx.define <> "/dry_run", nil, %{"fields" => %{}}, [{"Host", "malachi.example"}])

      # A session is what guards a node with authentication on, whatever name it is reached by.
      Application.put_env(:malachi, :dashboard_auth_enabled, true)

      assert %{status: 200} =
               post(ctx.define <> "/dry_run", ctx.editor, %{"fields" => %{}}, [{"Host", "malachi.example"}])

      Application.put_env(:malachi, :dashboard_auth_enabled, false)

      for host <- ["127.0.0.1", "[::1]", "LOCALHOST."] do
        assert %{status: 200} = post(ctx.define <> "/dry_run", nil, %{"fields" => %{}}, [{"Host", host}])
      end

      assert %{json: %{"audit_id" => audit_id}} = preview_and_apply(ctx.define, nil, %{"fields" => %{}})
      assert %{username: "dashboard"} = event(audit_id)
    end
  end
end
