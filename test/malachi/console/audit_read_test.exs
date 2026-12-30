defmodule Malachi.Console.AuditReadTest do
  # The audit listing's request, its question to each node and the merge of their answers, against nodes simulated
  # here with the walk `Malachi.AuditLog.mutation_page/4` does (its own tests hold the real one to it).
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.Console.AuditRead
  alias Malachi.Console.Page

  @id_chars Enum.concat([?A..?Z, ?a..?z, ?0..?9, [?_, ?-]])

  defp audit_id(n), do: n |> Integer.to_string() |> String.pad_leading(22, "A")

  describe "request/1" do
    test "reads the filters through their tables" do
      assert {:ok, %{filter: filter, page: %{size: 100, after: nil}}} =
               AuditRead.request(%{
                 "kind" => "apply",
                 "outcome" => "failure",
                 "mutation" => "policies.define",
                 "actor" => "ana"
               })

      assert filter == %{kind: :apply, outcome: :failure, mutation: "policies.define", actor: "ana"}

      assert {:ok, %{filter: %{kind: :dry_run, outcome: :success}}} =
               AuditRead.request(%{"kind" => "dry_run", "outcome" => "success"})
    end

    test "refuses a parameter given twice, which decoding alone would keep the last of" do
      assert AuditRead.request(%{"kind" => "apply"}, "kind=dry_run&kind=apply") == :error

      assert AuditRead.request(%{"kind" => "apply"}, "kind=apply&outcome=success") ==
               {:ok, elem(AuditRead.request(%{"kind" => "apply"}), 1)}
    end

    test "lowers a page to 200" do
      assert {:ok, %{page: %{size: 200}}} = AuditRead.request(%{"page_size" => "1000"})
      assert {:ok, %{page: %{size: 50}}} = AuditRead.request(%{"page_size" => "50"})
    end

    test "refuses anything else" do
      for params <- [
            %{"other" => "x"},
            %{"kind" => "both"},
            %{"outcome" => "unknown"},
            %{"mutation" => "policies.nope"},
            %{"actor" => ""},
            %{"actor" => String.duplicate("a", 256)},
            %{"actor" => "a\nb"},
            %{"kind" => ["apply"]},
            %{"mutation" => %{"x" => "y"}},
            %{"page_size" => "-1"},
            %{"page_token" => "garbage"}
          ] do
        assert AuditRead.request(params) == :error, inspect(params)
      end
    end

    test "reads a token field by field, and refuses one that is not well formed" do
      listing = %{kind: "audit", key: & &1, encode: & &1, decode: fn _ -> :error end}
      token = &Page.encode_token(listing, &1, false)
      id = audit_id(1)

      assert {:ok, %{page: %{after: {1_000, "malachi@n1", ^id}}}} =
               AuditRead.request(%{"page_token" => token.(["1000", "malachi@n1", id])})

      # A node nobody knows is just a position: it is never made an atom.
      assert {:ok, %{page: %{after: {5, "ghost@nowhere", _id}}}} =
               AuditRead.request(%{"page_token" => token.(["5", "ghost@nowhere", id])})

      for fields <- [
            ["-1", "n", id],
            ["+5", "n", id],
            ["-0", "n", id],
            ["1e3", "n", id],
            [" 1", "n", id],
            [String.duplicate("9", 16), "n", id],
            ["1", "", id],
            ["1", String.duplicate("n", 256), id],
            ["1", <<255>>, id],
            ["1", "n", "short"],
            ["1", "n", String.duplicate("*", 22)],
            ["1", "n"],
            ["1", "n", id, "extra"]
          ] do
        assert AuditRead.request(%{"page_token" => token.(fields)}) == :error, inspect(fields)
      end

      # Another listing's token is not this one's.
      other = Page.encode_token(%{listing | kind: "sessions"}, ["1", "n", id], false)
      assert AuditRead.request(%{"page_token" => other}) == :error
    end

    test "names every mutation" do
      assert "policies.define" in AuditRead.mutation_names()
      assert "sessions.revoke" in AuditRead.mutation_names()
    end
  end

  describe "node_query/2" do
    test "a node resumes after, at or within the cut's millisecond, by its name against the cut's" do
      {:ok, query} = AuditRead.request(%{})
      cut = {1_000, "malachi@n2", audit_id(7)}
      query = put_in(query.page.after, cut)

      assert %{after: {:after, -1_000}} = AuditRead.node_query(query, :malachi@n1)
      assert %{after: {:inclusive, -1_000}} = AuditRead.node_query(query, :malachi@n3)
      assert %{after: {-1_000, "AAAAAAAAAAAAAAAAAAAAA7"}} = AuditRead.node_query(query, :malachi@n2)
      assert %{after: :start, limit: 100, scan_cap: 10_000} = AuditRead.node_query(put_in(query.page.after, nil), :n)
    end
  end

  test "audit_id?/1 takes only the shape of an event id" do
    assert AuditRead.audit_id?(audit_id(1))

    for bad <- ["", "short", String.duplicate("A", 23), String.duplicate("/", 22), nil, 1],
        do: refute(AuditRead.audit_id?(bad))
  end

  # ---- the merge ----------------------------------------------------------------------------------------

  # A node as `Malachi.Console.Reads.audit/1` answers: its matching rows from where it resumes, at most `limit`, and
  # at most `scan_cap` entries walked, with where it stopped.
  defp answer(entries, %{after: after_key, limit: limit, scan_cap: scan_cap}) do
    start =
      case after_key do
        :start -> nil
        {:after, neg_ts} -> {neg_ts + 1, -1}
        {:inclusive, neg_ts} -> {neg_ts, -1}
        key -> key
      end

    remaining = entries |> Enum.sort_by(& &1.key) |> Enum.drop_while(&(start != nil and &1.key <= start))
    walk(remaining, limit, scan_cap, [], nil)
  end

  defp walk(_entries, _limit, 0, acc, last), do: %{rows: Enum.reverse(acc), frontier: last}
  defp walk([], _limit, _cap, acc, _last), do: %{rows: Enum.reverse(acc), frontier: :end}

  defp walk([entry | rest], limit, cap, acc, _last) do
    acc = if entry.match, do: [row(entry) | acc], else: acc

    if length(acc) >= limit,
      do: %{rows: Enum.reverse(acc), frontier: entry.key},
      else: walk(rest, limit, cap - 1, acc, entry.key)
  end

  defp row(%{key: {neg_ts, id}}) do
    %{
      audit_id: id,
      timestamp: -neg_ts,
      kind: :apply,
      mutation: "flags.pause",
      action: "flags.pause.apply",
      actor: "ana",
      ip: nil,
      outcome: :success,
      reason: nil,
      outcome_unknown: false
    }
  end

  defp fanout(cluster, query, unanswered \\ []) do
    answers =
      for {node, entries} <- cluster,
          node not in unanswered,
          do: {node, answer(entries, AuditRead.node_query(query, node))}

    %{
      answers: answers,
      unanswered: unanswered,
      unsupported: [],
      asked: Map.keys(cluster),
      membership_unavailable: false
    }
  end

  # Every page of a walk, first to last.
  defp walk_pages(cluster, size, scan_cap) do
    Stream.unfold(%{"page_size" => Integer.to_string(size)}, fn
      nil ->
        nil

      params ->
        {:ok, query} = AuditRead.request(params)
        page = AuditRead.page(fanout_capped(cluster, query, scan_cap), query, false)
        next = if page["next_page_token"] == "", do: nil, else: Map.put(params, "page_token", page["next_page_token"])
        {page, next}
    end)
    |> Enum.take(10_000)
  end

  defp fanout_capped(cluster, query, scan_cap) do
    answers =
      for {node, entries} <- cluster do
        {node, answer(entries, %{AuditRead.node_query(query, node) | scan_cap: scan_cap})}
      end

    %{answers: answers, unanswered: [], unsupported: [], asked: Map.keys(cluster), membership_unavailable: false}
  end

  defp merged_key(entry, node), do: {elem(entry.key, 0), Atom.to_string(node), elem(entry.key, 1)}

  defp cluster_gen do
    entry =
      gen all(
            ts <- integer(1..6),
            id <- string(@id_chars, length: 22),
            match <- frequency([{4, constant(true)}, {1, constant(false)}])
          ) do
        %{key: {-ts, id}, match: match}
      end

    gen all(
          n1 <- uniq_list_of(entry, max_length: 12, uniq_fun: & &1.key),
          n2 <- uniq_list_of(entry, max_length: 12, uniq_fun: & &1.key),
          n3 <- uniq_list_of(entry, max_length: 12, uniq_fun: & &1.key)
        ) do
      %{malachi@n1: n1, malachi@n2: n2, malachi@n3: n3}
    end
  end

  property "the pages of a walk are every matching entry, once each, newest first" do
    check all(cluster <- cluster_gen(), size <- integer(1..7), scan_cap <- integer(1..8), max_runs: 300) do
      pages = walk_pages(cluster, size, scan_cap)

      got =
        for page <- pages, entry <- page["entries"], do: {entry["at"], entry["node"], entry["audit_id"]}

      expected =
        for {node, entries} <- cluster, entry <- entries, entry.match do
          {_neg_ts, node_name, id} = key = merged_key(entry, node)
          {key, node_name, id}
        end
        |> Enum.sort_by(&elem(&1, 0))
        |> Enum.map(fn {{neg_ts, node, id}, _node, _id} ->
          {-neg_ts |> DateTime.from_unix!(:millisecond) |> DateTime.to_iso8601(), node, id}
        end)

      assert got == expected
      assert Enum.all?(pages, &(length(&1["entries"]) <= size))
      assert List.last(pages)["next_page_token"] == ""

      # A first page that settled everything says so; any other is a floor.
      [first | rest] = pages
      if rest == [], do: assert(first["total"]["relation"] == "eq")
      assert Enum.all?(rest, &(&1["total"]["relation"] == "gte"))
    end
  end

  test "a node at its scan bound beside a node with a full page ends the page at the bound" do
    early = for n <- 1..3, do: %{key: {-(10 - n), audit_id(n)}, match: false}
    late = for n <- 1..3, do: %{key: {-(20 - n), audit_id(10 + n)}, match: true}
    cluster = %{malachi@a: early ++ [%{key: {-1, audit_id(9)}, match: true}], malachi@b: late}

    {:ok, query} = AuditRead.request(%{"page_size" => "2"})
    page = AuditRead.page(fanout_capped(cluster, query, 2), query, false)

    assert Enum.map(page["entries"], & &1["audit_id"]) == [audit_id(11), audit_id(12)]
    assert page["next_page_token"] != ""
    assert page["total"] == %{"count" => 2, "relation" => "gte"}
  end

  test "an empty page can carry a token, when every node walked its bound without a match" do
    cluster = %{malachi@a: for(n <- 1..5, do: %{key: {-n, audit_id(n)}, match: false})}
    {:ok, query} = AuditRead.request(%{})
    page = AuditRead.page(fanout_capped(cluster, query, 2), query, false)
    assert %{"entries" => [], "next_page_token" => token} = page
    assert token != ""
  end

  test "every node at its end, with nothing left out, is the whole count" do
    cluster = %{malachi@a: [%{key: {-1, audit_id(1)}, match: true}], malachi@b: []}
    {:ok, query} = AuditRead.request(%{})
    page = AuditRead.page(fanout(cluster, query), query, false)

    assert page == %{
             "entries" => page["entries"],
             "total" => %{"count" => 1, "relation" => "eq"},
             "next_page_token" => "",
             "complete" => true
           }
  end

  test "every node at its end, with more rows between them than the page holds, is a floor and goes on" do
    cluster =
      for {node, n} <- [malachi@a: 1, malachi@b: 2, malachi@c: 3],
          into: %{},
          do: {node, [%{key: {-n, audit_id(n)}, match: true}]}

    {:ok, query} = AuditRead.request(%{"page_size" => "2"})
    page = AuditRead.page(fanout(cluster, query), query, false)

    assert length(page["entries"]) == 2
    assert page["total"] == %{"count" => 2, "relation" => "gte"}
    assert page["next_page_token"] != ""
  end

  test "a node that did not answer makes the walk incomplete, and the count a floor, from then on" do
    two = [%{key: {-1, audit_id(1)}, match: true}, %{key: {-3, audit_id(3)}, match: true}]
    cluster = %{malachi@a: two, malachi@b: [%{key: {-2, audit_id(2)}, match: true}]}
    {:ok, query} = AuditRead.request(%{"page_size" => "1"})
    page = AuditRead.page(fanout(cluster, query, [:malachi@b]), query, true)
    assert %{"complete" => false, "total" => %{"relation" => "gte"}, "next_page_token" => token} = page

    # Every node answers the next page, and the walk still says it missed some.
    {:ok, next_query} = AuditRead.request(%{"page_token" => token, "page_size" => "1"})
    assert %{"complete" => false} = AuditRead.page(fanout(cluster, next_query), next_query, false)
  end

  test "a cut on a node that has left still splits its millisecond by node name, and the walk goes on" do
    cluster = %{
      malachi@a: [%{key: {-5, audit_id(1)}, match: true}, %{key: {-4, audit_id(2)}, match: true}],
      malachi@z: [%{key: {-5, audit_id(3)}, match: true}]
    }

    {:ok, query} = AuditRead.request(%{})
    query = put_in(query.page.after, {5, "malachi@gone", audit_id(9)})
    page = AuditRead.page(fanout(cluster, query), query, false)

    # `a` sorts before the cut's node, so its entry of that millisecond was on the page before; `z`'s was not.
    assert Enum.map(page["entries"], & &1["audit_id"]) == [audit_id(3), audit_id(2)]
  end

  describe "detail/1" do
    test "gathers the request from the node that holds it and the outcomes from every node" do
      request = %{
        event_id: audit_id(1),
        timestamp: 1_000,
        event_type: :mutation_requested,
        username: "ana",
        ip: nil,
        action: "sessions.revoke.apply",
        status: :success,
        metadata: %{mutation: "sessions.revoke"}
      }

      revoked = %{
        request
        | event_id: audit_id(2),
          event_type: :session_revoked,
          status: :failure,
          metadata: %{reason: "session_changed: x"}
      }

      fanout = %{
        answers: [
          {:malachi@a, %{request: request, outcomes: [], truncated: false}},
          {:malachi@b, %{request: nil, outcomes: [revoked], truncated: true}}
        ],
        unanswered: [],
        unsupported: []
      }

      assert {:ok, detail} = AuditRead.detail(fanout)
      assert %{"request" => %{"node" => "malachi@a", "outcome" => "failure"}, "truncated" => true} = detail
      assert [%{"node" => "malachi@b", "event_type" => "session_revoked"}] = detail["outcomes"]
    end

    test "is not found when no node that answered holds the request" do
      assert AuditRead.detail(%{answers: [{:a, %{request: nil, outcomes: [], truncated: false}}]}) == :not_found
    end
  end
end
