defmodule Malachi.Console.ApiAuditTest do
  # `GET /api/v1/audit` and `GET /api/v1/audit/:audit_id` over real HTTP on one node: who may read them, what a
  # request may ask, the rows, and pages gathered from other nodes, stood in for by the `:console_fanout` env (real
  # ones are `Malachi.Console.ReadApiMultinodeTest`'s).
  #
  # async: false. The audit log and the application env are the node's.
  use ExUnit.Case, async: false

  alias Malachi.AuditLog
  alias Malachi.Console.Reads
  alias Malachi.Test.AccessHelper

  @moduletag :capture_log
  @other :"other@audit.test"

  setup do
    Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)
    on_exit(fn -> Application.delete_env(:malachi, :console_fanout) end)
    actor = "audit_actor_#{System.unique_integer([:positive])}"
    %{admin: AccessHelper.account!("audit_admin", [], :admin), actor: actor}
  end

  defp get(path, token), do: AccessHelper.call("GET", "/api/v1" <> path, token)

  defp request!(actor, type, mutation, status \\ :success, metadata \\ %{}) do
    {:ok, id} =
      AuditLog.log_event_durably(
        type,
        %{username: actor, ip: "192.0.2.7"},
        "#{mutation}.apply",
        status,
        Map.put(metadata, :mutation, mutation)
      )

    id
  end

  defp outcome!(audit_id, type, status, metadata) do
    {:ok, id} =
      AuditLog.log_event_durably(type, %{username: "op"}, "outcome", status, Map.put(metadata, :audit_id, audit_id))

    id
  end

  defp ids(%{json: %{"entries" => entries}}), do: Enum.map(entries, & &1["audit_id"])

  describe "who may read it" do
    test "an admin; not an editor, a viewer, an API token, or no credential", ctx do
      editor = AccessHelper.account!("audit_editor", [], :editor)
      viewer = AccessHelper.account!("audit_viewer", [], :viewer)
      api_token = AccessHelper.api_token!("audit_admin", "audit_#{System.unique_integer([:positive])}")

      for path <- ["/audit", "/audit/#{String.duplicate("A", 22)}"] do
        assert %{status: 403, json: %{"required_role" => "admin"}} = get(path, editor)
        assert %{status: 403} = get(path, viewer)
        assert %{status: 403} = get(path, api_token)
        assert %{status: 401} = get(path, nil)
      end

      assert %{status: 200} = get("/audit", ctx.admin)
    end
  end

  describe "GET /api/v1/audit" do
    test "lists dry runs and applies newest first, with the fixed members only", ctx do
      dry = request!(ctx.actor, :mutation_dry_run, "policies.define")
      apply = request!(ctx.actor, :mutation_requested, "policies.define")
      AuditLog.log_event_durably(:dashboard_access, %{username: ctx.actor}, "GET /", :success, %{})

      assert %{status: 200, json: json} = get("/audit?actor=#{ctx.actor}", ctx.admin)
      assert Enum.sort(ids(%{json: json})) == Enum.sort([dry, apply])
      assert %{"total" => %{"count" => 2, "relation" => "eq"}, "next_page_token" => "", "complete" => true} = json

      row = Enum.find(json["entries"], &(&1["audit_id"] == apply))

      assert %{
               "kind" => "apply",
               "mutation" => "policies.define",
               "actor" => actor,
               "ip" => "192.0.2.7",
               "outcome" => "success",
               "reason" => nil,
               "outcome_unknown" => false,
               "outcomes_elsewhere" => false
             } = row

      assert actor == ctx.actor
      assert row["node"] == Atom.to_string(node())
      refute Map.has_key?(row, "details")
    end

    test "filters by kind, mutation, actor and outcome, and a failure at commit is a failure", ctx do
      dry = request!(ctx.actor, :mutation_dry_run, "flags.pause")
      refused = request!(ctx.actor, :mutation_requested, "flags.pause", :failure, %{reason: "errors.auth.missing_role"})
      at_commit = request!(ctx.actor, :mutation_requested, "flags.enable")
      outcome!(at_commit, :cluster_flag_changed, :failure, %{reason: "flag_changed: moved"})

      outcome!(at_commit, :mutation_failed, :failure, %{
        reason: "errors.mutations.state_changed",
        outcome_unknown: false
      })

      ok = request!(ctx.actor, :mutation_requested, "flags.enable")

      list = &(get("/audit?actor=#{ctx.actor}&" <> &1, ctx.admin) |> ids() |> Enum.sort())

      assert list.("kind=dry_run") == [dry]
      assert list.("kind=apply") == Enum.sort([refused, at_commit, ok])
      assert list.("mutation=flags.enable") == Enum.sort([at_commit, ok])
      assert list.("outcome=failure") == Enum.sort([refused, at_commit])
      assert list.("outcome=success") == Enum.sort([dry, ok])
      assert list.("outcome=failure&kind=apply&mutation=flags.enable") == [at_commit]

      %{json: %{"entries" => [row]}} = get("/audit?actor=#{ctx.actor}&mutation=flags.enable&outcome=failure", ctx.admin)
      assert %{"reason" => "errors.mutations.state_changed", "outcome_unknown" => false} = row
    end

    test "anything else is a 400 before any node is asked", ctx do
      Application.put_env(:malachi, :console_fanout, nodes: [node()], rpc: fn _n, _m, _f, _a, _t -> flunk("asked") end)

      for query <- [
            "kind=both",
            "outcome=maybe",
            "mutation=nope.nope",
            "actor=",
            "other=1",
            "kind=apply&kind=dry_run",
            "kind[]=apply",
            "page_size=-1",
            "page_token=not-a-token"
          ] do
        assert %{status: 400, json: %{"type" => "errors.http.invalid_request"}} = get("/audit?" <> query, ctx.admin),
               query
      end
    end

    test "pages walk every node newest first, each entry once", ctx do
      here = for _n <- 1..3, do: request!(ctx.actor, :mutation_requested, "flags.pause")

      # The other node holds rows of its own, a millisecond apart from now on.
      now = System.system_time(:millisecond)

      theirs =
        for n <- 1..3 do
          %{
            audit_id: String.pad_leading("other#{n}", 22, "B"),
            timestamp: now + n,
            kind: :apply,
            mutation: "flags.pause",
            action: "flags.pause.apply",
            actor: ctx.actor,
            ip: nil,
            outcome: :success,
            reason: nil,
            outcome_unknown: false
          }
        end

      rpc = fn
        @other, Reads, :audit, [query], _timeout -> other_node(theirs, query)
        _node, module, function, args, _timeout -> apply(module, function, args)
      end

      Application.put_env(:malachi, :console_fanout, nodes: [node(), @other], rpc: rpc)

      pages =
        Stream.unfold("/audit?page_size=2&actor=#{ctx.actor}", fn
          nil ->
            nil

          path ->
            %{status: 200, json: json} = get(path, ctx.admin)
            token = json["next_page_token"]
            {json, if(token == "", do: nil, else: "/audit?page_size=2&actor=#{ctx.actor}&page_token=#{token}")}
        end)
        |> Enum.to_list()

      walked = for page <- pages, entry <- page["entries"], do: entry["audit_id"]
      assert Enum.sort(walked) == Enum.sort(here ++ Enum.map(theirs, & &1.audit_id))
      # The other node's are the newest.
      assert Enum.take(walked, 3) == theirs |> Enum.reverse() |> Enum.map(& &1.audit_id)
      assert Enum.all?(pages, &(length(&1["entries"]) <= 2))
      assert Enum.all?(tl(pages), &(&1["total"]["relation"] == "gte"))
    end

    test "a silent node and one that lacks the read are named, and the walk is not complete", ctx do
      request!(ctx.actor, :mutation_requested, "flags.pause")

      rpc = fn
        :"silent@audit.test", _m, _f, _a, _t -> :erlang.error({:erpc, :noconnection})
        :"older@audit.test", Reads, :audit, _args, _t -> :erlang.error({:exception, :undef, [{Reads, :audit, 1, []}]})
        _node, module, function, args, _timeout -> apply(module, function, args)
      end

      Application.put_env(:malachi, :console_fanout,
        nodes: [node(), :"silent@audit.test", :"older@audit.test"],
        rpc: rpc
      )

      assert %{status: 200, json: json} = get("/audit?actor=#{ctx.actor}", ctx.admin)

      assert %{
               "complete" => false,
               "total" => %{"relation" => "gte"},
               "unanswered_nodes" => ["silent@audit.test"],
               "unsupported_nodes" => ["older@audit.test"]
             } = json

      assert length(json["entries"]) == 1
    end
  end

  # Another node's answer to `Reads.audit/1`, from rows it holds: those past where it resumes, newest first.
  defp other_node(rows, %{after: after_key, limit: limit}) do
    keyed = rows |> Enum.map(&{{-&1.timestamp, &1.audit_id}, &1}) |> Enum.sort_by(&elem(&1, 0))

    start =
      case after_key do
        :start -> nil
        {:after, neg_ts} -> {neg_ts + 1, -1}
        {:inclusive, neg_ts} -> {neg_ts, -1}
        key -> key
      end

    remaining = Enum.drop_while(keyed, fn {key, _row} -> start != nil and key <= start end)
    {page, more} = Enum.split(remaining, limit)
    frontier = if more == [], do: :end, else: page |> List.last() |> elem(0)
    %{rows: Enum.map(page, &elem(&1, 1)), frontier: frontier}
  end

  describe "GET /api/v1/audit/:audit_id" do
    test "the request with its outcomes and its details, credentials never among them", ctx do
      apply = request!(ctx.actor, :mutation_requested, "policies.define", :success, %{token_prefix: "s3cr"})

      answered =
        outcome!(apply, :mutation_failed, :failure, %{reason: "errors.policies.timeout", outcome_unknown: true})

      outcome!(apply, :policy_defined, :failure, %{reason: "timeout", password: "hunter2"})

      assert %{status: 200, json: json} = get("/audit/#{apply}", ctx.admin)

      assert %{
               "request" => %{
                 "audit_id" => ^apply,
                 "outcome" => "failure",
                 "outcome_unknown" => true,
                 "details" => details
               },
               "truncated" => false
             } = json

      assert details["mutation"] == "policies.define"

      assert [%{"event_id" => ^answered, "answered" => true} | _] =
               Enum.sort_by(json["outcomes"], &(not &1["answered"]))

      assert Enum.map(json["outcomes"], & &1["event_type"]) |> Enum.sort() == ["mutation_failed", "policy_defined"]
      refute inspect(json) =~ "s3cr"
      refute inspect(json) =~ "hunter2"
    end

    test "is a 404 when no node holds it, and a 503 when a node that may did not answer", ctx do
      absent = String.duplicate("Q", 22)
      assert %{status: 404, json: %{"type" => "errors.http.not_found"}} = get("/audit/#{absent}", ctx.admin)

      Application.put_env(:malachi, :console_fanout,
        nodes: [node(), :"silent@audit.test"],
        rpc: fn
          :"silent@audit.test", _m, _f, _a, _t -> :erlang.error({:erpc, :noconnection})
          _node, module, function, args, _timeout -> apply(module, function, args)
        end
      )

      assert %{status: 503, json: %{"unanswered_nodes" => ["silent@audit.test"]}} = get("/audit/#{absent}", ctx.admin)
    end

    test "an id that is not one is a 400 before any node is asked", ctx do
      Application.put_env(:malachi, :console_fanout, nodes: [node()], rpc: fn _n, _m, _f, _a, _t -> flunk("asked") end)

      for bad <- ["short", String.duplicate("A", 23), String.duplicate("%2F", 22), "%ZZ"] do
        assert %{status: 400, json: %{"type" => "errors.http.invalid_request"}} = get("/audit/#{bad}", ctx.admin), bad
      end
    end
  end

  describe "the reads behind them" do
    test "put the caller's priority back, and an audit log that is not running answers nothing rather than not at all",
         ctx do
      id = request!(ctx.actor, :mutation_dry_run, "flags.pause")
      query = %{after: :start, limit: 10, scan_cap: 100, filter: %{actor: ctx.actor}}
      priority = Process.info(self(), :priority)

      assert %{rows: [%{audit_id: ^id, kind: :dry_run}], frontier: :end} = Reads.audit(query)
      assert %{request: %{event_id: ^id}, outcomes: [], truncated: false} = Reads.audit_linked(id)
      assert Process.info(self(), :priority) == priority

      _ = Supervisor.terminate_child(Malachi.Supervisor, AuditLog)

      try do
        assert Reads.audit(query) == %{rows: [], frontier: :end}
        assert Reads.audit_linked(id) == %{request: nil, outcomes: [], truncated: false}
      after
        {:ok, _pid} = Supervisor.restart_child(Malachi.Supervisor, AuditLog)
      end
    end
  end
end
