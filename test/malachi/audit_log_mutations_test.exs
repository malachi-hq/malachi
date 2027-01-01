defmodule Malachi.AuditLogMutationsTest do
  # The two indexes of `Malachi.AuditLog` that serve the console's audit read: what is indexed, the walk of
  # `mutation_page/4`, `linked/2`, their cleanup, and that the indexes it already had answer as before.
  #
  # async: false. Every test starts from an empty log, restarted under the application's supervisor, and the
  # clock it stamps entries with is set through its state.
  use ExUnit.Case, async: false

  alias Malachi.AuditLog

  @day_ms 86_400_000

  setup do
    restart()
    on_exit(&restart/0)
    :ok
  end

  defp restart do
    _ = Supervisor.terminate_child(Malachi.Supervisor, AuditLog)
    {:ok, _pid} = Supervisor.restart_child(Malachi.Supervisor, AuditLog)
    :ok
  end

  defp at(timestamp), do: :sys.replace_state(AuditLog, &%{&1 | clock: fn -> timestamp end})

  defp stamped(timestamp, write) do
    at(timestamp)
    write.()
  end

  defp request(type, actor, mutation, status \\ :success, metadata \\ %{}) do
    {:ok, id} =
      AuditLog.log_event_durably(
        type,
        %{username: actor, ip: "192.0.2.1"},
        "#{mutation}.x",
        status,
        %{
          mutation: mutation
        }
        |> Map.merge(metadata)
      )

    id
  end

  defp outcome(type, audit_id, status, metadata \\ %{}) do
    {:ok, id} =
      AuditLog.log_event_durably(type, %{username: "op"}, "outcome", status, Map.put(metadata, :audit_id, audit_id))

    id
  end

  defp ids({entries, _frontier}), do: Enum.map(entries, & &1.event_id)
  defp size(table), do: :ets.info(table, :size)

  describe "what is indexed" do
    test "a dry run and an apply that name a mutation, with type, mutation, actor and status in the object" do
      at(1_000)
      dry = request(:mutation_dry_run, "ana", "policies.define")
      apply = request(:mutation_requested, "ana", "policies.define", :failure)

      assert [{{-1_000, ^dry}, :mutation_dry_run, "policies.define", "ana", :success}] =
               :ets.lookup(:malachi_audit_mutations, {-1_000, dry})

      assert [{{-1_000, ^apply}, :mutation_requested, "policies.define", "ana", :failure}] =
               :ets.lookup(:malachi_audit_mutations, {-1_000, apply})

      # The object says what the main row says.
      for id <- [dry, apply] do
        main = AuditLog.get_event(id)
        [{_key, type, mutation, actor, status}] = :ets.lookup(:malachi_audit_mutations, {-1_000, id})
        assert {type, mutation, actor, status} == {main.event_type, main.metadata.mutation, main.username, main.status}
      end
    end

    test "nothing else: other types, and a request without a mutation name" do
      AuditLog.log_event_durably(:dashboard_access, %{username: "ana"}, "GET /", :success, %{mutation: "x"})
      AuditLog.log_event_durably(:mutation_requested, %{username: "ana"}, "x", :success, %{})
      AuditLog.log_event_durably(:mutation_requested, %{username: "ana"}, "x", :success, %{mutation: :atom})
      assert size(:malachi_audit_mutations) == 0
    end

    test "an outcome of a listed type that carries an audit id, with its timestamp, status and type" do
      at(2_000)
      apply = request(:mutation_requested, "ana", "policies.define")
      defined = outcome(:policy_defined, apply, :failure)
      failed = outcome(:mutation_failed, apply, :failure)

      links = :ets.select(:malachi_audit_links, [{{{apply, :_}, :_, :_, :_}, [], [:"$_"]}])

      assert Enum.sort(links) ==
               Enum.sort([
                 {{apply, defined}, 2_000, :failure, :policy_defined},
                 {{apply, failed}, 2_000, :failure, :mutation_failed}
               ])

      # The link says what the main row says.
      for id <- [defined, failed] do
        main = AuditLog.get_event(id)
        [{_key, timestamp, status, type}] = :ets.lookup(:malachi_audit_links, {apply, id})
        assert {timestamp, status, type} == {main.timestamp, main.status, main.event_type}
      end
    end

    test "no outcome whose audit id is nil or absent, nor one of a type not listed" do
      outcome(:policy_defined, nil, :success)
      AuditLog.log_event_durably(:policy_defined, %{username: "op"}, "outcome", :success, %{})
      outcome(:user_created, "Xr3v0q2Lm9TgB7cYwP1aZk", :success)
      assert size(:malachi_audit_links) == 0
    end

    test "every linked outcome type is indexed" do
      apply = request(:mutation_requested, "ana", "flags.enable")

      types = [
        :mutation_failed,
        :policy_defined,
        :policy_deleted,
        :topic_policy_bound,
        :topic_deleted,
        :range_sealed,
        :range_seal_started,
        :cluster_flag_changed,
        :session_revoked,
        :account_unlocked,
        :record_sent
      ]

      for type <- types, do: outcome(type, apply, :success)
      {_request, outcomes, false} = AuditLog.linked(apply, 100)
      assert outcomes |> Enum.map(& &1.event_type) |> Enum.sort() == Enum.sort(types)
    end
  end

  describe "mutation_page/4" do
    test "walks newest first, and resumes after the key it stopped at" do
      made = for ts <- 1..5, do: stamped(ts * 10, fn -> request(:mutation_requested, "ana", "flags.pause") end)
      newest_first = Enum.reverse(made)

      assert {first, {-40, _id} = frontier} = AuditLog.mutation_page(:start, 2, %{}, 100)
      assert Enum.map(first, & &1.event_id) == Enum.take(newest_first, 2)
      assert ids(AuditLog.mutation_page(frontier, 2, %{}, 100)) == Enum.slice(newest_first, 2, 2)
      assert {[last], :end} = AuditLog.mutation_page({-20, Enum.at(made, 1)}, 2, %{}, 100)
      assert last.event_id == hd(made)
    end

    test "entries are formatted as get_event/1 formats them, with their derived outcome" do
      id = request(:mutation_dry_run, "ana", "flags.pause")
      assert {[entry], :end} = AuditLog.mutation_page(:start, 10, %{}, 100)
      assert entry == Map.put(AuditLog.get_event(id), :outcome, :success)
    end

    test "in one millisecond, resumes at or past every entry of it" do
      at(500)
      same = for _n <- 1..3, do: request(:mutation_requested, "ana", "flags.pause")
      at(400)
      older = request(:mutation_requested, "ana", "flags.pause")

      assert ids(AuditLog.mutation_page({:inclusive, -500}, 10, %{}, 100)) == Enum.sort(same) ++ [older]
      assert ids(AuditLog.mutation_page({:after, -500}, 10, %{}, 100)) == [older]
      assert ids(AuditLog.mutation_page({:after, -400}, 10, %{}, 100)) == []
    end

    test "filters by kind, mutation, actor and outcome, from the object and the links" do
      at(100)
      dry = request(:mutation_dry_run, "ana", "flags.pause")
      ok = request(:mutation_requested, "ana", "flags.pause")
      refused = request(:mutation_requested, "bob", "policies.define", :failure)
      failed_at_commit = request(:mutation_requested, "bob", "flags.pause")
      outcome(:cluster_flag_changed, failed_at_commit, :failure)
      succeeded_outcome = request(:mutation_requested, "bob", "flags.pause")
      outcome(:cluster_flag_changed, succeeded_outcome, :success)

      page = &(&1 |> then(fn filter -> AuditLog.mutation_page(:start, 100, filter, 1_000) end) |> ids() |> Enum.sort())

      assert page.(%{kind: :dry_run}) == [dry]
      assert page.(%{kind: :apply}) == Enum.sort([ok, refused, failed_at_commit, succeeded_outcome])
      assert page.(%{mutation: "policies.define"}) == [refused]
      assert page.(%{actor: "ana"}) == Enum.sort([dry, ok])
      assert page.(%{outcome: :failure}) == Enum.sort([refused, failed_at_commit])
      assert page.(%{outcome: :success}) == Enum.sort([dry, ok, succeeded_outcome])
      assert page.(%{actor: "bob", outcome: :failure, mutation: "flags.pause"}) == [failed_at_commit]

      # The two outcomes split every row between them.
      all = page.(%{})
      assert Enum.sort(page.(%{outcome: :failure}) ++ page.(%{outcome: :success})) == all
    end

    test "scans at most scan_cap entries, and answers where it stopped" do
      for ts <- 1..5, do: stamped(ts, fn -> request(:mutation_requested, "ana", "flags.pause") end)

      assert {[], {-3, _id} = frontier} = AuditLog.mutation_page(:start, 10, %{actor: "nobody"}, 3)
      assert {[], {-1, _last}} = AuditLog.mutation_page(frontier, 10, %{actor: "nobody"}, 2)
      assert {[], :end} = AuditLog.mutation_page(frontier, 10, %{actor: "nobody"}, 3)
    end

    test "a key whose main row is gone is skipped, and no tables at all is an empty end" do
      id = request(:mutation_requested, "ana", "flags.pause")
      :ets.delete_all_objects(:malachi_audit_log)
      assert {[], :end} = AuditLog.mutation_page(:start, 10, %{}, 100)

      _ = Supervisor.terminate_child(Malachi.Supervisor, AuditLog)
      assert {[], :end} = AuditLog.mutation_page(:start, 10, %{}, 100)
      assert {nil, [], false} = AuditLog.linked(id, 10)
      assert AuditLog.outcome(:mutation_requested, id, :success) == :success
    end
  end

  describe "linked/2" do
    test "the request and its outcomes oldest first, truncated past the limit" do
      at(10)
      apply = request(:mutation_requested, "ana", "users.revoke_sessions")
      made = for ts <- 11..15, do: stamped(ts, fn -> outcome(:session_revoked, apply, :success) end)

      assert {%{event_id: ^apply}, outcomes, true} = AuditLog.linked(apply, 3)
      assert Enum.map(outcomes, & &1.event_id) == Enum.take(made, 3)
      assert {_request, all, false} = AuditLog.linked(apply, 5)
      assert length(all) == 5
    end

    test "outcomes held here for a request held elsewhere" do
      elsewhere = "Xr3v0q2Lm9TgB7cYwP1aZk"
      revoked = outcome(:session_revoked, elsewhere, :failure)
      assert {nil, [%{event_id: ^revoked}], false} = AuditLog.linked(elsewhere, 100)
    end
  end

  describe "cleanup" do
    test "the hourly pass drops both indexes' entries past the retention, and keeps the rest" do
      now = System.system_time(:millisecond)
      at(now - 31 * @day_ms)
      old = request(:mutation_requested, "ana", "flags.pause")
      outcome(:cluster_flag_changed, old, :success)
      at(now)
      kept = request(:mutation_requested, "ana", "flags.pause")
      outcome(:cluster_flag_changed, kept, :success)

      assert {size(:malachi_audit_mutations), size(:malachi_audit_links)} == {2, 2}
      send(AuditLog, :cleanup)
      _ = :sys.get_state(AuditLog)

      assert {size(:malachi_audit_mutations), size(:malachi_audit_links)} == {1, 1}
      assert ids(AuditLog.mutation_page(:start, 10, %{}, 100)) == [kept]
      assert {nil, [], false} = AuditLog.linked(old, 10)
    end

    test "the indexes it already had answer as before" do
      now = System.system_time(:millisecond)
      at(now - 31 * @day_ms)
      AuditLog.log_event_durably(:auth_success, %{username: "old"}, "login", :success, %{})
      at(now)
      AuditLog.log_event_durably(:auth_success, %{username: "ana"}, "login", :success, %{})
      request(:mutation_requested, "ana", "flags.pause")

      assert %{total_events: 3, by_type: %{auth_success: 2, mutation_requested: 1}} = AuditLog.get_stats()
      assert length(AuditLog.get_events_by_type(:auth_success)) == 2
      assert length(AuditLog.get_events_by_user("ana")) == 2

      send(AuditLog, :cleanup)
      _ = :sys.get_state(AuditLog)

      assert %{total_events: 2, by_type: %{auth_success: 1, mutation_requested: 1}} = AuditLog.get_stats()
      assert AuditLog.get_events_by_user("old") == []
      assert size(:malachi_audit_by_type) == 2
      assert size(:malachi_audit_by_user) == 2
    end
  end

  describe "cost" do
    test "an index entry holds at most 300 bytes with a 64 byte actor" do
      actor = String.duplicate("a", 64)
      word = :erlang.system_info(:wordsize)
      before = {:ets.info(:malachi_audit_mutations, :memory), :ets.info(:malachi_audit_links, :memory)}
      count = 1_000

      for _n <- 1..count do
        id = request(:mutation_requested, actor, "users.revoke_sessions")
        outcome(:session_revoked, id, :success)
      end

      {mutations, links} = before
      assert (:ets.info(:malachi_audit_mutations, :memory) - mutations) * word / count <= 300
      assert (:ets.info(:malachi_audit_links, :memory) - links) * word / count <= 300
    end
  end
end
