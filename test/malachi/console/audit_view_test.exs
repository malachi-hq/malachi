defmodule Malachi.Console.AuditViewTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.Console.Access
  alias Malachi.Console.AuditView

  doctest AuditView

  @request %{
    event_id: "Xr3v0q2Lm9TgB7cYwP1aZk",
    timestamp: 1_798_000_000_123,
    event_type: :mutation_requested,
    username: "ana",
    ip: "192.0.2.10",
    action: "users.revoke_sessions.apply",
    status: :success,
    metadata: %{mutation: "users.revoke_sessions"}
  }

  defp outcome(type, status, metadata, timestamp \\ 1_798_000_000_200, id \\ "o") do
    %{
      event_id: id,
      timestamp: timestamp,
      event_type: type,
      username: "ana",
      ip: nil,
      action: "x",
      status: status,
      metadata: metadata
    }
  end

  describe "summarize/2" do
    test "a request answered 200 with no failed outcome succeeded, with no reason" do
      row = AuditView.summarize(@request, [outcome(:session_revoked, :success, %{})])
      assert %{outcome: :success, reason: nil, outcome_unknown: false, kind: :apply} = row
      assert %{audit_id: "Xr3v0q2Lm9TgB7cYwP1aZk", actor: "ana", mutation: "users.revoke_sessions"} = row
    end

    test "a refused request has its own reason, whatever its outcomes say" do
      refused = %{@request | status: :failure, metadata: %{mutation: "x", reason: "errors.auth.missing_role"}}
      answered = outcome(:mutation_failed, :failure, %{reason: "errors.http.unavailable", outcome_unknown: true})

      assert %{outcome: :failure, reason: "errors.auth.missing_role", outcome_unknown: false} =
               AuditView.summarize(refused, [answered])
    end

    test "else the answer the client got, and whether it may have applied" do
      domain = outcome(:cluster_flag_changed, :failure, %{reason: "flag_changed: the flag moved"}, 100)

      answered =
        outcome(:mutation_failed, :failure, %{reason: "errors.mutations.state_changed", outcome_unknown: false}, 200)

      assert %{outcome: :failure, reason: "errors.mutations.state_changed", outcome_unknown: false} =
               AuditView.summarize(@request, [domain, answered])

      unknown = outcome(:mutation_failed, :failure, %{reason: "errors.flags.x", outcome_unknown: true})
      assert %{outcome_unknown: true} = AuditView.summarize(@request, [unknown])
    end

    test "else the earliest failed outcome's leading token, through the table" do
      table = [
        {"session_node_unavailable: n did not say", "errors.sessions.node_unavailable", true},
        {"session_changed: ended", "errors.mutations.state_changed", false},
        {"unavailable: no answer from n", "errors.http.unavailable", false},
        {"something_new: who knows", "errors.http.unavailable", false},
        {nil, "errors.http.unavailable", false}
      ]

      for {reason, type, unknown?} <- table do
        later = outcome(:session_revoked, :failure, %{reason: "session_changed: later"}, 300, "b")
        first = outcome(:session_revoked, :failure, %{reason: reason}, 100, "a")

        assert %{outcome: :failure, reason: ^type, outcome_unknown: ^unknown?} =
                 AuditView.summarize(@request, [later, first])
      end
    end

    test "ties between outcomes go by their own id" do
      b = outcome(:session_revoked, :failure, %{reason: "session_changed: x"}, 100, "b")
      a = outcome(:session_revoked, :failure, %{reason: "session_node_unavailable: x"}, 100, "a")
      assert %{reason: "errors.sessions.node_unavailable"} = AuditView.summarize(@request, [b, a])
    end

    test "the outcome the index derived is kept, and a dry run is its own kind" do
      assert %{outcome: :failure} = AuditView.summarize(Map.put(@request, :outcome, :failure), [])
      dry = %{@request | event_type: :mutation_dry_run}
      assert %{kind: :dry_run, outcome: :success} = AuditView.summarize(dry, [])
    end

    test "a mutation name that is not text is none" do
      assert %{mutation: nil} = AuditView.summarize(%{@request | metadata: %{mutation: :atom}}, [])
    end
  end

  describe "render/2 and detail/3" do
    test "a row has the fixed members only, and says when its outcomes may be on other nodes" do
      json = @request |> AuditView.summarize([]) |> AuditView.render("malachi@n1")

      assert json == %{
               "audit_id" => "Xr3v0q2Lm9TgB7cYwP1aZk",
               "at" => "2026-12-23T04:26:40.123Z",
               "node" => "malachi@n1",
               "kind" => "apply",
               "mutation" => "users.revoke_sessions",
               "action" => "users.revoke_sessions.apply",
               "actor" => "ana",
               "ip" => "192.0.2.10",
               "outcome" => "success",
               "reason" => nil,
               "outcome_unknown" => false,
               "outcomes_elsewhere" => true
             }

      refute Map.has_key?(json, "details")
    end

    test "names only mutations that exist as having outcomes elsewhere" do
      names = for {_path, _level, module} <- Access.mutations(), do: module.name()
      assert AuditView.outcomes_elsewhere() -- names == []
    end

    test "the detail labels the answer apart from what the change recorded, oldest first" do
      domain = outcome(:policy_defined, :failure, %{reason: "timeout", token_prefix: "abcd"}, 300, "d")

      answered =
        outcome(:mutation_failed, :failure, %{reason: "errors.policies.timeout", outcome_unknown: true}, 200, "f")

      request = %{@request | metadata: %{mutation: "policies.define", password: "hunter2"}}

      detail = AuditView.detail({request, "n1"}, [{domain, "n2"}, {answered, "n1"}], true)

      assert %{"request" => %{"details" => %{"mutation" => "policies.define"}}, "truncated" => true} = detail

      assert [%{"event_id" => "f", "answered" => true, "node" => "n1"}, %{"event_id" => "d", "answered" => false}] =
               detail["outcomes"]

      refute inspect(detail) =~ "hunter2"
      refute inspect(detail) =~ "abcd"

      assert %{"reason" => "errors.policies.timeout", "outcome_unknown" => true, "outcome" => "failure"} =
               detail["request"]
    end

    test "an outcome status that is neither success nor failure renders as other" do
      odd = outcome(:policy_defined, :pending, %{})
      assert %{"outcomes" => [%{"status" => "other"}]} = AuditView.detail({@request, "n"}, [{odd, "n"}], false)
    end
  end

  describe "json_safe/1" do
    test "carries what JSON can, and drops what it cannot" do
      value = %{
        :atom => :value,
        "text" => "ok",
        tuple: {:a, 1, "b"},
        list: [1, self(), make_ref(), fn -> :x end],
        bytes: <<255, 0>>,
        nested: %{csrf_token: "t", deeper: %{secret: "s", ok: true}},
        struct: URI.parse("http://x"),
        nothing: nil
      }

      safe = AuditView.json_safe(value)
      assert safe["atom"] == "value"
      assert safe["tuple"] == ["a", 1, "b"]
      assert safe["list"] == [1]
      assert safe["bytes"] == %{"bytes" => 2}
      assert safe["nested"] == %{"deeper" => %{"ok" => true}}
      assert safe["struct"]["host"] == "x"
      assert safe["nothing"] == nil
      assert {:ok, _json} = Jason.encode(safe)
    end

    test "is bounded in depth" do
      deep = Enum.reduce(1..20, :bottom, fn _n, acc -> %{n: acc} end)
      assert {:ok, json} = Jason.encode(AuditView.json_safe(deep))
      refute json =~ "bottom"
    end

    test "names a key that is not text by its size" do
      assert AuditView.json_safe(%{<<255>> => 1, {:k} => 2}) == %{"<1 bytes>" => 1, "{:k}" => 2}
    end

    property "no credential member survives at any depth, and the result always encodes" do
      check all(value <- metadata(), max_runs: 300) do
        safe = AuditView.json_safe(value)
        assert {:ok, _json} = Jason.encode(safe)
        refute credential_key?(safe)
      end
    end
  end

  @credential_keys [:token, :token_prefix, :password, :secret, :csrf, :csrf_token, "token", "csrf_x", "password"]

  defp metadata do
    key = one_of([member_of(@credential_keys), atom(:alphanumeric), string(:printable, max_length: 8)])
    leaf = one_of([integer(), boolean(), atom(:alphanumeric), binary(max_length: 8), string(:printable, max_length: 8)])

    tree(leaf, fn child ->
      one_of([list_of(child, max_length: 3), map_of(key, child, max_length: 3), tuple({child, child})])
    end)
  end

  defp credential_key?(%{} = map) do
    Enum.any?(map, fn {key, value} ->
      key in ["token", "token_prefix", "password", "secret"] or String.starts_with?(key, "csrf") or
        credential_key?(value)
    end)
  end

  defp credential_key?(list) when is_list(list), do: Enum.any?(list, &credential_key?/1)
  defp credential_key?(_leaf), do: false
end
