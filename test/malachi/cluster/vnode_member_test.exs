defmodule Malachi.Cluster.VnodeMemberTest do
  use ExUnit.Case, async: true

  alias Malachi.Cluster.Rebalance
  alias Malachi.Cluster.VnodeMember

  doctest VnodeMember, only: [fenced_budget: 2]

  # --- ra_add_member/4 against a scripted group -------------------------------------------------------

  @voter %{membership: :voter, uid: nil}
  @d {:vn_0, :d@h}

  # A seam whose successive calls answer `answers` in order, then keep answering the last one.
  defp script(answers) do
    {:ok, agent} = Agent.start_link(fn -> answers end)

    fn ->
      Agent.get_and_update(agent, fn
        [last] -> {last, [last]}
        [next | rest] -> {next, rest}
      end)
    end
  end

  # The leader's `members_info` answer for vnode `vn_0` with voters `a` and `b` and `d` in `d_role`:
  # `nil` (absent), `{membership, uid}`, `{:from, leader_node, d_role}` for another leader, or any other
  # term, answered as is.
  defp view({:from, leader, d_role}), do: leader_view(leader, d_role)
  defp view(nil), do: leader_view(:a@h, nil)

  defp view({membership, uid}) when membership in [:voter, :promotable, :non_voter],
    do: leader_view(:a@h, {membership, uid})

  defp view(other), do: other

  defp leader_view(leader, d_role) do
    peers = %{{:vn_0, :a@h} => peer(:voter, nil), {:vn_0, :b@h} => peer(:voter, nil)}

    peers =
      case d_role do
        nil -> peers
        {membership, uid} -> Map.put(peers, @d, peer(membership, uid))
      end

    {:ok, Map.update!(peers, {:vn_0, leader}, &Map.put(&1, :status, :normal)), {:vn_0, leader}}
  end

  defp peer(membership, nil), do: %{next_index: 9, voter_status: %{membership: membership}}
  defp peer(membership, uid), do: %{next_index: 9, voter_status: %{membership: membership, uid: uid}}

  # The seams of one add, each call reported to the test as `{seam, args...}`:
  #   * `:reads`, the wait's role reads (views, as above);
  #   * `:starts`, what `start_local_member/7` answers on `d`;
  #   * `:joins`, the answers to each join;
  #   * `:barriers`, `:same` (answered by the leader asked), `{:from, node}` or any answer;
  #   * `:uids`, the uids generated.
  defp seams(opts) do
    test_pid = self()
    reads = script(Keyword.get(opts, :reads, [{:voter, "NEW1"}]))
    starts = script(Keyword.get(opts, :starts, [{:created, "NEW1"}]))
    joins = script(Keyword.get(opts, :joins, [{:ok, :joined, {:vn_0, :a@h}}]))
    barriers = script(Keyword.get(opts, :barriers, [:same]))
    uids = script(Keyword.get(opts, :uids, ["NEW1", "NEW2"]))

    [
      members_info: fn server_id, timeout ->
        send(test_pid, {:read, server_id, timeout})
        view(reads.())
      end,
      erpc: fn node, module, fun, args, timeout ->
        send(test_pid, {:start, node, module, fun, args, timeout})
        starts.()
      end,
      join: fn server_id, member, timeout ->
        send(test_pid, {:join, server_id, member, timeout})
        joins.()
      end,
      query: fn leader, query, timeout ->
        send(test_pid, {:barrier, leader, query, timeout})

        case barriers.() do
          :same -> {:ok, true, leader}
          {:from, node} -> {:ok, true, {:vn_0, node}}
          other -> other
        end
      end,
      new_uid: uids,
      poll_ms: 1
    ]
  end

  # Adds `d` to `vn_0` (members `a` and `b`, both initial voters), with `d` in `d_role` in the roles the
  # step read: `nil` when absent, or a role map.
  defp add(d_role, opts \\ []) do
    roles = %{a@h: @voter, b@h: @voter}
    roles = if d_role, do: Map.put(roles, :d@h, d_role), else: roles
    passed = Keyword.take(opts, [:budget, :start_timeout_ms, :machine, :on_foreign])
    VnodeMember.ra_add_member(:vn_0, :d@h, [:a@h, :b@h], seams(opts) ++ [roles: roles] ++ passed)
  end

  # The seam calls made so far, in order, without the role reads (`reads: true` keeps them).
  defp seam_calls(opts \\ []) do
    {:messages, messages} = Process.info(self(), :messages)
    flush_seam_calls()
    if opts[:reads], do: messages, else: Enum.reject(messages, &match?({:read, _, _}, &1))
  end

  defp flush_seam_calls do
    receive do
      {seam, _, _, _} when seam in [:join, :barrier] -> flush_seam_calls()
      {:read, _, _} -> flush_seam_calls()
      {:start, _, _, _, _, _} -> flush_seam_calls()
    after
      0 -> :ok
    end
  end

  defp starts_made(calls), do: for({:start, :d@h, Rebalance, :start_local_member, args, _t} <- calls, do: args)
  defp joins_made(calls), do: for({:join, _server_id, member, _t} <- calls, do: member)

  defp promotable(uid), do: %{id: @d, uid: uid, membership: :promotable}

  describe "ra_add_member/4, a member the group does not have" do
    test "starts it as promotable on its node, announces it under the same uid, and waits for its promotion" do
      assert add(nil, reads: [{:promotable, "NEW1"}, {:voter, "NEW1"}]) == :ok

      assert [
               {:start, :d@h, Rebalance, :start_local_member,
                [:resume_or_create, @d, "NEW1", "NEW1", [{:vn_0, :a@h}, {:vn_0, :b@h}], 10_000], 10_000},
               {:join, {:vn_0, :a@h}, member, 5_000},
               {:barrier, {:vn_0, :a@h}, {:erlang, :is_map, []}, _timeout}
             ] = seam_calls()

      assert member == promotable("NEW1")
    end

    test "a start that fails announces nothing" do
      for failure <- [{:error, :system_not_started}, {:error, :noproc}] do
        assert add(nil, starts: [failure]) == failure
        assert joins_made(seam_calls()) == []
      end
    end

    test "a start whose node cannot be reached, times out, or runs old code is an error and announces nothing" do
      for raised <- [fn -> :erlang.error({:erpc, :noconnection}) end, fn -> exit(:boom) end] do
        erpc = fn _node, _module, _fun, _args, _timeout -> raised.() end
        opts = Keyword.put(seams([]), :erpc, erpc) ++ [roles: %{a@h: @voter}]
        assert {:error, {_kind, _reason}} = VnodeMember.ra_add_member(:vn_0, :d@h, [:a@h], opts)
        assert joins_made(seam_calls()) == []
      end
    end

    test "an answer that is no start result is an error" do
      assert add(nil, starts: [:what]) == {:error, {:unexpected_answer, :what}}
      assert joins_made(seam_calls()) == []
    end

    test "a server already running there that believes itself promotable is reused under its own uid" do
      assert add(nil, starts: [{:other, "ORPHAN", {:running, :promotable}}], reads: [{:voter, "ORPHAN"}]) == :ok
      assert joins_made(seam_calls()) == [promotable("ORPHAN")]
    end

    test "a server running there that believes itself a voter, or a non-voter, is replaced, never reused" do
      for membership <- [:voter, :non_voter] do
        starts = [{:other, "OLD", {:running, membership}}, {:created, "NEW2"}]
        assert add(nil, starts: starts, reads: [nil, nil, {:voter, "NEW2"}]) == :ok

        calls = seam_calls()
        assert [[:resume_or_create | _], [:replace_uncounted, @d, "OLD", "NEW2", _, _]] = starts_made(calls)
        assert joins_made(calls) == [promotable("NEW2")]
      end
    end

    test "a running server whose uid the group still counts is never deleted" do
      for counted <- [{:voter, "OLD"}, {:promotable, "OLD"}] do
        starts = [{:other, "OLD", {:running, :voter}}, {:created, "NEW2"}]
        assert add(nil, starts: starts, reads: [counted]) == {:error, {:stale_server, :d@h}}
        assert length(starts_made(seam_calls())) == 1
      end
    end

    test "a server whose role is not known yet is left for the next plan" do
      assert add(nil, starts: [{:other, "OLD", {:running, :unknown}}]) == {:error, {:membership_settling, :d@h}}
      assert joins_made(seam_calls()) == []
    end

    test "a stopped server is replaced once a settled read shows the group does not count it" do
      starts = [{:other, "OLD", :stopped}, {:created, "NEW2"}]
      assert add(nil, starts: starts, reads: [nil, nil, {:voter, "NEW2"}]) == :ok

      calls = seam_calls()

      assert [
               [:resume_or_create, @d, "NEW1", "NEW1", _ids, _t1],
               [:replace_uncounted, @d, "OLD", "NEW2", _ids2, _t2]
             ] = starts_made(calls)

      # the barrier of the settled read comes before the replacement, which comes before the join
      assert [
               {:start, _, _, _, _, _},
               {:barrier, _, _, _},
               {:start, _, _, _, _, _},
               {:join, _, _, _},
               {:barrier, _, _, _}
             ] =
               calls

      assert joins_made(calls) == [promotable("NEW2")]
    end

    test "a stopped server is never deleted while the group counts it" do
      starts = [{:other, "OLD", :stopped}, {:created, "NEW2"}]
      assert add(nil, starts: starts, reads: [{:voter, "OLD"}]) == {:error, {:stale_server, :d@h}}

      calls = seam_calls()
      assert length(starts_made(calls)) == 1
      assert joins_made(calls) == []
    end

    test "a stopped server is never deleted on a read that did not settle" do
      starts = [{:other, "OLD", :stopped}, {:created, "NEW2"}]

      # a barrier answered by another leader, or failing, never settles; the wait runs out instead
      for barriers <- [[{:from, :b@h}], [{:error, :noproc}], [{:timeout, {:vn_0, :a@h}}]] do
        assert add(nil, starts: starts, reads: [nil], barriers: barriers, budget: fn -> {:ok, 40} end) ==
                 {:error, :membership_unconfirmed}

        assert length(starts_made(seam_calls())) == 1
      end

      # a second read answered by another leader does not settle either (and every barrier answers from a)
      reads = [nil, {:from, :b@h, nil}]
      opts = [starts: starts, reads: reads, barriers: [{:from, :a@h}], budget: fn -> {:ok, 40} end]
      assert add(nil, opts) == {:error, :membership_unconfirmed}
      assert length(starts_made(seam_calls())) == 1
    end

    test "a stopped server whose member the second read shows changed is left alone" do
      starts = [{:other, "OLD", :stopped}, {:created, "NEW2"}]
      assert add(nil, starts: starts, reads: [nil, {:promotable, "X"}]) == {:error, {:membership_changed, :d@h}}
      assert length(starts_made(seam_calls())) == 1
    end

    test "a server found, when it is to be replaced, believing itself promotable or settling is left to adopt" do
      starts = [{:other, "OLD", :stopped}, {:other, "OLD", {:running, :promotable}}]
      assert add(nil, starts: starts, reads: [nil, nil, {:voter, "OLD"}]) == :ok
      assert joins_made(seam_calls()) == [promotable("OLD")]

      starts = [{:other, "OLD", :stopped}, {:other, "OLD", {:running, :unknown}}]
      assert add(nil, starts: starts, reads: [nil]) == {:error, {:membership_settling, :d@h}}
      assert joins_made(seam_calls()) == []
    end

    test "a replacement that finds another uid, or one counting itself, joins nothing" do
      for found <- [{:other, "ELSE", :stopped}, {:other, "OLD", {:running, :voter}}] do
        assert add(nil, starts: [{:other, "OLD", :stopped}, found], reads: [nil]) == {:error, {:uid_mismatch, :d@h}}
        assert joins_made(seam_calls()) == []
      end
    end

    test "a replacement that answers anything but the new uid is not joined" do
      starts = [{:other, "OLD", :stopped}, {:other, "ELSE", :stopped}]
      assert add(nil, starts: starts, reads: [nil]) == {:error, {:uid_mismatch, :d@h}}
      assert joins_made(seam_calls()) == []
    end

    test "a create that answers another uid than the one generated is not joined" do
      assert add(nil, starts: [{:created, "OTHER"}]) == {:error, {:uid_mismatch, :d@h}}
      assert joins_made(seam_calls()) == []
    end
  end

  describe "ra_add_member/4, a member the group already counts as a voter" do
    test "sends no join, resumes its server, and answers once a settled read confirms it a voter" do
      assert add(%{membership: :voter, uid: "U1"}, starts: [{:resumed, "U1"}], reads: [{:voter, "U1"}]) == :ok

      calls = seam_calls()
      assert joins_made(calls) == []
      assert [[:resume_only, @d, "U1", nil, _ids, _t]] = starts_made(calls)
      assert Enum.any?(calls, &match?({:barrier, _, _, _}, &1))
    end

    test "an initial member, with no uid, is resumed whatever uid it runs under" do
      assert add(@voter, starts: [{:resumed, "ANY"}], reads: [{:voter, nil}]) == :ok
      assert [[:resume_only, @d, nil, nil, _ids, _t]] = starts_made(seam_calls())
    end

    test "with no server registered on its node, it is refused and nothing is started" do
      assert add(%{membership: :voter, uid: "U1"}, starts: [{:error, :unregistered}]) ==
               {:error, {:counted_unregistered, :d@h}}

      calls = seam_calls()
      assert [[:resume_only | _]] = starts_made(calls)
      assert joins_made(calls) == []
    end

    test "a server running under another uid is refused and left untouched" do
      for liveness <- [:stopped, {:running, :voter}] do
        assert add(%{membership: :voter, uid: "U1"}, starts: [{:other, "U2", liveness}]) ==
                 {:error, {:uid_mismatch, :d@h}}

        assert joins_made(seam_calls()) == []
      end
    end

    test "a voter read from a deposed leader is not success on its own" do
      # the barrier is answered by another leader every time: the read is never settled
      opts = [
        starts: [{:resumed, "U1"}],
        reads: [{:voter, "U1"}],
        barriers: [{:from, :b@h}],
        budget: fn -> {:ok, 40} end
      ]

      assert add(%{membership: :voter, uid: "U1"}, opts) == {:error, :promotion_timeout}
    end
  end

  describe "ra_add_member/4, a member the group counts as promotable" do
    test "with its server registered under the group's uid, only waits for its promotion" do
      role = %{membership: :promotable, uid: "U1"}
      assert add(role, starts: [{:resumed, "U1"}], reads: [{:promotable, "U1"}, {:voter, "U1"}]) == :ok

      calls = seam_calls()
      assert joins_made(calls) == []
      assert [[:resume_only, @d, "U1", nil, _ids, _t]] = starts_made(calls)
    end

    test "with its server running promotable under another uid, announces that uid again" do
      role = %{membership: :promotable, uid: "U1"}
      assert add(role, starts: [{:other, "U2", {:running, :promotable}}], reads: [{:voter, "U2"}]) == :ok
      assert joins_made(seam_calls()) == [promotable("U2")]
    end

    test "with nothing registered on its node, announces a fresh uid before creating the server under it" do
      role = %{membership: :promotable, uid: "U1"}
      assert add(role, starts: [{:error, :unregistered}, {:created, "NEW1"}], reads: [{:voter, "NEW1"}]) == :ok

      calls = seam_calls()

      assert [
               {:start, :d@h, _, _, [:resume_only, @d, "U1", nil, _, _], _},
               {:join, {:vn_0, :a@h}, member, _},
               {:start, :d@h, _, _, [:resume_or_create, @d, "NEW1", "NEW1", _, _], _},
               {:barrier, _, _, _}
             ] = calls

      assert member == promotable("NEW1")
    end

    test "a fresh announce that fails creates nothing" do
      role = %{membership: :promotable, uid: "U1"}
      assert add(role, starts: [{:error, :unregistered}], joins: [{:error, :not_leader}]) == {:error, :not_leader}
      assert [[:resume_only | _]] = starts_made(seam_calls())
    end

    test "a server registered by then under yet another uid is refused, without waiting" do
      role = %{membership: :promotable, uid: "U1"}
      starts = [{:error, :unregistered}, {:other, "LATE", {:running, :promotable}}]
      assert add(role, starts: starts) == {:error, {:uid_mismatch, :d@h}}
      refute Enum.any?(seam_calls(reads: true), &match?({:read, _, _}, &1))
    end

    test "a promotable member with no uid, or one that is not one ra accepts, is never announced" do
      for uid <- [nil, "has/slash", ""] do
        assert add(%{membership: :promotable, uid: uid}) == {:error, {:no_uid, :d@h}}
        assert seam_calls() == []
      end
    end
  end

  describe "ra_add_member/4, the order members are asked in" do
    test "a call that reads the roles itself sends the join to the leader of that read first" do
      opts = seams(reads: [{:from, :b@h, nil}, {:from, :b@h, {:voter, "NEW1"}}], barriers: [:same])
      assert VnodeMember.ra_add_member(:vn_0, :d@h, [:a@h, :b@h], opts) == :ok
      assert [{:join, {:vn_0, :b@h}, _, _} | _] = for({:join, _, _, _} = j <- seam_calls(), do: j)
    end
  end

  describe "ra_add_member/4, errors on the new member's node" do
    test "a failing start or creation is answered as is, and nothing more is sent" do
      voter = %{membership: :voter, uid: "U1"}
      promotable = %{membership: :promotable, uid: "U1"}

      # the resume of a counted voter, or of a promotable member
      assert add(voter, starts: [{:error, :enoent}]) == {:error, :enoent}
      assert add(promotable, starts: [{:error, :enoent}]) == {:error, :enoent}
      assert joins_made(seam_calls()) == []

      # the creation after a fresh announce
      assert add(promotable, starts: [{:error, :unregistered}, {:error, :system_not_started}]) ==
               {:error, :system_not_started}

      assert length(joins_made(seam_calls())) == 1

      # the replacement of a stopped server
      assert add(nil, starts: [{:other, "OLD", :stopped}, {:error, :nodedown}], reads: [nil]) == {:error, :nodedown}
      assert joins_made(seam_calls()) == []
    end

    test "a stopped server under another uid than a promotable member's is replaced, the member not counting" do
      role = %{membership: :promotable, uid: "U1"}
      starts = [{:other, "OLD", :stopped}, {:created, "NEW1"}]
      reads = [{:promotable, "U1"}, {:promotable, "U1"}, {:voter, "NEW1"}]

      assert add(role, starts: starts, reads: reads) == :ok
      assert [[:resume_only | _], [:replace_uncounted, @d, "OLD", "NEW1", _, _]] = starts_made(seam_calls())
    end

    test "a stopped server whose uid the group gives the promotable member is never deleted" do
      starts = [{:other, "OLD", :stopped}]
      assert add(nil, starts: starts, reads: [{:promotable, "OLD"}]) == {:error, {:stale_server, :d@h}}
      assert length(starts_made(seam_calls())) == 1
    end

    test "a budget spent by the time the wait begins answers the lease lost, reading nothing" do
      # the join goes through, and takes the rest of the lease with it
      {:ok, budget} = Agent.start_link(fn -> {:ok, 5_000} end)

      join = fn _server_id, _member, _timeout ->
        Agent.update(budget, fn _ -> :expired end)
        {:ok, :joined, {:vn_0, :a@h}}
      end

      opts = Keyword.merge(seams([]), join: join, roles: %{a@h: @voter}, budget: fn -> Agent.get(budget, & &1) end)
      assert VnodeMember.ra_add_member(:vn_0, :d@h, [:a@h], opts) == {:error, :lease_expired}
      refute Enum.any?(seam_calls(reads: true), &match?({:read, _, _}, &1))
    end
  end

  describe "ra_add_member/4, uids" do
    test "a uid the remote start answers that is not a binary, or not valid, is never announced" do
      for uid <- [:undefined, ~c"charlist", "bad uid"] do
        assert add(nil, starts: [{:other, uid, {:running, :promotable}}]) == {:error, {:no_uid, :d@h}}
        assert joins_made(seam_calls()) == []
      end
    end

    test "a member whose role is unknown is refused, touching nothing" do
      assert add(%{membership: :unknown, uid: nil}) == {:error, {:membership_unknown, :d@h}}
      assert seam_calls() == []
    end
  end

  describe "ra_add_member/4, the join" do
    test "a join the member it was sent to could not take goes to the next member" do
      for answer <- [{:error, :noproc}, {:error, :nodedown}, {:error, :shutdown}, {:error, :system_not_started}] do
        assert add(nil, joins: [answer, {:ok, :joined, {:vn_0, :b@h}}]) == :ok

        assert [{:join, {:vn_0, :a@h}, _, _}, {:join, {:vn_0, :b@h}, _, _}] =
                 Enum.filter(seam_calls(), &match?({:join, _, _, _}, &1))
      end
    end

    test "a join that timed out is never sent again, here or elsewhere" do
      for answer <- [{:timeout, {:vn_0, :a@h}}, :timeout] do
        assert add(nil, joins: [answer, {:ok, :joined, {:vn_0, :b@h}}]) == {:error, :timeout}
        assert length(joins_made(seam_calls())) == 1
      end
    end

    test "a member the group already has under that role counts as announced" do
      assert add(nil, joins: [{:error, :already_member}]) == :ok
    end

    test "a join refused while an earlier membership change settles is retried until it is let through" do
      refused = {:error, :cluster_change_not_permitted}
      assert add(nil, joins: [refused, refused, {:ok, :joined, {:vn_0, :a@h}}]) == :ok
      assert length(joins_made(seam_calls())) == 3
    end

    test "a join refused while an earlier change settles is retried for at most five seconds" do
      assert add(nil, joins: [{:error, :cluster_change_not_permitted}]) == {:error, :cluster_change_not_permitted}
      # the first send, then one retry every 100 ms over the five seconds
      assert length(joins_made(seam_calls())) == 51
    end

    test "a join no member could take answers the last member's error" do
      assert add(nil, joins: [{:error, :noproc}]) == {:error, :noproc}
    end

    test "a vnode with no members to ask answers an error rather than crashing" do
      opts = seams([]) ++ [roles: %{}]
      assert VnodeMember.ra_add_member(:vn_0, :d@h, [], opts) == {:error, :no_members}
    end
  end

  describe "ra_add_member/4, the wait for the promotion" do
    test "a member gone from a leader's read was lost: the join was truncated" do
      assert add(nil, reads: [{:promotable, "NEW1"}, nil]) == {:error, :join_lost}
    end

    test "an unknown role, an unreadable answer or another uid keeps the wait going" do
      reads = [
        {:non_voter, "NEW1"},
        {:error, :noproc},
        {:timeout, {:vn_0, :a@h}},
        {:voter, "STALE"},
        {:ok, %{}, {:vn_0, :a@h}},
        {:voter, "NEW1"}
      ]

      assert add(nil, reads: reads) == :ok
    end

    test "a read only a follower would give is not trusted" do
      follower = {:ok, %{{:vn_0, :a@h} => %{}, @d => %{voter_status: %{membership: :voter, uid: "NEW1"}}}, @d}
      assert add(nil, reads: [follower], budget: fn -> {:ok, 40} end) == {:error, :promotion_timeout}
    end

    test "a second read from another leader is no success, and the wait goes on" do
      reads = [{:voter, "NEW1"}, {:from, :b@h, {:voter, "NEW1"}}, {:voter, "NEW1"}]
      assert add(nil, reads: reads) == :ok
      assert length(for {:barrier, _, _, _} <- seam_calls(), do: :barrier) == 2
    end

    test "a second read that shows the member promotable again answers it, and one that shows it gone too" do
      assert add(nil, reads: [{:voter, "NEW1"}, {:promotable, "NEW1"}]) == {:error, :promotion_reverted}
      assert add(nil, reads: [{:voter, "NEW1"}, nil]) == {:error, :join_lost}
    end

    test "waits at most what remained of the budget when it began, and says so while the lease holds" do
      started = System.monotonic_time(:millisecond)
      assert add(nil, reads: [{:promotable, "NEW1"}], budget: fn -> {:ok, 60} end) == {:error, :promotion_timeout}
      assert System.monotonic_time(:millisecond) - started < 2_000
    end

    test "every read and the barrier of the wait are bounded by what remained when it began" do
      # the lease answers more time on every read, so only the wait's own deadline keeps the bound
      {:ok, granted} = Agent.start_link(fn -> 300 end)
      growing = fn -> {:ok, Agent.get_and_update(granted, &{&1, &1 + 1_000})} end
      reads = [{:promotable, "NEW1"}, {:promotable, "NEW1"}, {:voter, "NEW1"}]

      assert add(nil, reads: reads, budget: growing) == :ok

      calls = seam_calls(reads: true)
      waited = for {:read, _, t} <- Enum.drop_while(calls, &(not match?({:join, _, _, _}, &1))), do: t
      barriers = for {:barrier, _, _, t} <- calls, do: t

      assert waited != [] and barriers != []
      assert Enum.all?(waited ++ barriers, &(&1 <= 2_300)), inspect({waited, barriers})
    end

    test "a lease lost during the wait answers the lease lost" do
      {:ok, budget} = Agent.start_link(fn -> [{:ok, 5_000}, {:ok, 5_000}, {:ok, 5_000}, {:ok, 5_000}, :expired] end)

      lease = fn ->
        Agent.get_and_update(budget, fn
          [last] -> {last, [last]}
          [next | rest] -> {next, rest}
        end)
      end

      assert add(nil, reads: [{:promotable, "NEW1"}], budget: lease) == {:error, :lease_expired}
    end
  end

  describe "ra_add_member/4, bounds" do
    test "the bound on the remote start reaches the erpc and the start itself" do
      assert add(nil, start_timeout_ms: 250) == :ok
      assert [[_mode, _id, _expected, _new, _ids, 250]] = starts_made(seam_calls())
    end

    test "the start and the join are each bounded by the budget when it is shorter than their own bound" do
      assert add(nil, budget: fn -> {:ok, 1_200} end) == :ok
      calls = seam_calls()
      assert [{:start, :d@h, _, _, _, 1_200}] = for(c = {:start, _, _, _, _, _} <- calls, do: c)
      assert [{:join, _, _, 1_200}] = for(c = {:join, _, _, _} <- calls, do: c)
    end

    test "a spent budget starts nothing" do
      assert add(nil, budget: fn -> :expired end) == {:error, :lease_expired}
      assert seam_calls() == []
    end

    test "a start that outlives the budget announces nothing" do
      {:ok, budget} = Agent.start_link(fn -> {:ok, 500} end)
      opts = seams([])

      erpc = fn _node, _module, _fun, [_mode, _id, _expected, uid | _], _timeout ->
        Agent.update(budget, fn _ -> :expired end)
        {:created, uid}
      end

      opts = Keyword.merge(opts, erpc: erpc, roles: %{a@h: @voter}, budget: fn -> Agent.get(budget, & &1) end)
      assert VnodeMember.ra_add_member(:vn_0, :d@h, [:a@h], opts) == {:error, :lease_expired}
      assert joins_made(seam_calls()) == []
    end

    test "a join is not sent to the next member once the budget has run out" do
      {:ok, budget} = Agent.start_link(fn -> {:ok, 5_000} end)

      join = fn _server_id, _member, _timeout ->
        Agent.update(budget, fn _ -> :expired end)
        {:error, :noproc}
      end

      opts = Keyword.merge(seams([]), join: join, budget: fn -> Agent.get(budget, & &1) end)
      opts = opts ++ [roles: %{a@h: @voter, b@h: @voter}]
      assert VnodeMember.ra_add_member(:vn_0, :d@h, [:a@h, :b@h], opts) == {:error, :lease_expired}
    end

    test "with no roles handed in, reads them first" do
      opts = seams(reads: [nil, {:voter, "NEW1"}])
      assert VnodeMember.ra_add_member(:vn_0, :d@h, [:a@h, :b@h], opts) == :ok
      assert [{:read, {:vn_0, :a@h}, 5_000} | _] = seam_calls(reads: true)
    end

    test "a first read that fails is answered as is" do
      opts = seams(reads: [{:error, :noproc}])
      assert VnodeMember.ra_add_member(:vn_0, :d@h, [:a@h, :b@h], opts) == {:error, :noproc}
    end
  end

  describe "member_roles/3" do
    defp roles_from(answer),
      do: VnodeMember.member_roles([{:vn_0, :a@h}], fn -> {:ok, 5_000} end, members_info: fn _, _ -> answer end)

    test "reads voters, promotable members and their uids from the leader's answer" do
      assert {:ok, roles, {:vn_0, :a@h}} = roles_from(leader_view(:a@h, {:promotable, "D1"}))
      assert roles == %{a@h: @voter, b@h: @voter, d@h: %{membership: :promotable, uid: "D1"}}
    end

    test "a member whose status names no membership is a voter with no uid, as ra counts it" do
      # what a join by server id alone records (`voter_status => #{}`), and every member added that way
      {:ok, info, leader} = leader_view(:a@h, nil)

      info =
        info
        |> Map.put({:vn_0, :c@h}, %{next_index: 1, voter_status: %{}})
        |> Map.put({:vn_0, :d@h}, %{next_index: 1})
        |> Map.put({:vn_0, :e@h}, %{next_index: 1, voter_status: %{uid: "E"}})

      assert {:ok, roles, ^leader} = roles_from({:ok, info, leader})
      assert %{c@h: @voter, d@h: @voter, e@h: %{membership: :voter, uid: "E"}} = roles
    end

    test "anything else is unknown: a non-voter, a membership ra does not name, a uid that is no binary" do
      {:ok, info, leader} = leader_view(:a@h, nil)

      info =
        info
        |> Map.put({:vn_0, :c@h}, %{voter_status: %{membership: :non_voter, uid: "C"}})
        |> Map.put({:vn_0, :d@h}, %{voter_status: %{membership: :learner}})
        |> Map.put({:vn_0, :e@h}, %{voter_status: %{membership: :voter, uid: :not_binary}})

      assert {:ok, roles, ^leader} = roles_from({:ok, info, leader})
      unknown = %{membership: :unknown, uid: nil}
      assert %{c@h: ^unknown, d@h: ^unknown, e@h: ^unknown} = roles
    end

    test "an answer not shaped like the leader's is refused" do
      follower =
        {:ok, %{{:vn_0, :a@h} => %{}, {:vn_0, :b@h} => %{match_index: 1, voter_status: %{membership: :voter}}},
         {:vn_0, :b@h}}

      assert roles_from(follower) == {:error, :not_leader_answer}

      {:ok, info, leader} = leader_view(:a@h, nil)
      assert roles_from({:ok, Map.put(info, :odd_key, %{}), leader}) == {:error, :not_leader_answer}
      assert roles_from({:ok, info, :not_a_server_id}) == {:error, {:unexpected_answer, {:ok, info, :not_a_server_id}}}
    end

    test "timeouts and errors come back as errors, and an exit is caught" do
      assert roles_from({:timeout, {:vn_0, :a@h}}) == {:error, :timeout}
      assert roles_from({:error, :noproc}) == {:error, :noproc}

      exits = fn _, _ -> exit(:boom) end

      assert {:error, {:exit, :boom}} =
               VnodeMember.member_roles([{:vn_0, :a@h}], fn -> {:ok, 1} end, members_info: exits)
    end

    test "moves on to the next member on a timeout or a member that could not answer" do
      {:ok, answers} = Agent.start_link(fn -> [{:timeout, {:vn_0, :a@h}}, leader_view(:b@h, nil)] end)
      read = fn _, _ -> Agent.get_and_update(answers, fn [next | rest] -> {next, rest} end) end

      assert {:ok, _roles, {:vn_0, :b@h}} =
               VnodeMember.member_roles([{:vn_0, :a@h}, {:vn_0, :b@h}], fn -> {:ok, 5_000} end, members_info: read)
    end
  end

  describe "capped_budget/2" do
    test "answers the shorter of the budget and the time left to the deadline" do
      deadline = System.monotonic_time(:millisecond) + 10_000

      assert {:ok, left} = VnodeMember.capped_budget(fn -> {:ok, :infinity} end, deadline).()
      assert left > 9_000 and left <= 10_000
      assert VnodeMember.capped_budget(fn -> {:ok, 300} end, deadline).() == {:ok, 300}
    end

    test "expires at the deadline, or with the budget" do
      past = System.monotonic_time(:millisecond) - 1
      assert VnodeMember.capped_budget(fn -> {:ok, 5_000} end, past).() == :expired

      future = System.monotonic_time(:millisecond) + 10_000
      assert VnodeMember.capped_budget(fn -> :expired end, future).() == :expired
    end
  end

  describe "fenced_budget/2" do
    test "answers what remains while the lease is held at the run's fence" do
      assert VnodeMember.fenced_budget(fn -> {:ok, 7, 2_500} end, 7).() == {:ok, 2_500}
      assert VnodeMember.fenced_budget(fn -> {:ok, 7, :infinity} end, 7).() == {:ok, :infinity}
    end

    test "expires when the lease is not held, ran out, or is held under another fence" do
      assert VnodeMember.fenced_budget(fn -> :error end, 7).() == :expired
      assert VnodeMember.fenced_budget(fn -> {:ok, 7, 0} end, 7).() == :expired
      assert VnodeMember.fenced_budget(fn -> {:ok, 7, -5} end, 7).() == :expired
      assert VnodeMember.fenced_budget(fn -> {:ok, 8, 2_500} end, 7).() == :expired
      assert VnodeMember.fenced_budget(fn -> {:ok, 8, :infinity} end, 7).() == :expired
    end

    test "reads the lease again on every call" do
      answers = script([{:ok, 7, 2_500}, :error])
      budget = VnodeMember.fenced_budget(answers, 7)

      assert budget.() == {:ok, 2_500}
      assert budget.() == :expired
    end
  end

  describe "ra_add_member/4 for a control-plane store other than a vnode" do
    @user_machine Malachi.Auth.UserMachine

    test "starts the member through the entry that takes the machine, with no seams" do
      assert add(nil, reads: [{:promotable, "NEW1"}, {:voter, "NEW1"}], machine: @user_machine) == :ok

      assert [[:resume_or_create, @d, "NEW1", "NEW1", [{:vn_0, :a@h}, {:vn_0, :b@h}], 10_000, @user_machine, []]] =
               starts_made(seam_calls())
    end

    test "a vnode keeps calling the entry without a machine, which every release has" do
      assert add(nil, reads: [{:voter, "NEW1"}], machine: Malachi.Cluster.MetadataMachine) == :ok
      assert [[:resume_or_create, @d, "NEW1", "NEW1", _ids, 10_000]] = starts_made(seam_calls())
    end

    test "an older node without that entry answers undef, which is an error and joins nothing" do
      undef = {:error, {:error, :undef}}
      assert add(nil, starts: [undef], machine: @user_machine) == undef
      assert joins_made(seam_calls()) == []
    end

    test "on_foreign: :refuse leaves a stopped server, or one that believes itself a voter, as it is" do
      for liveness <- [:stopped, {:running, :voter}, {:running, :non_voter}] do
        starts = [{:other, "OLD", liveness}, {:created, "NEW2"}]

        assert add(nil, starts: starts, machine: @user_machine, on_foreign: :refuse) ==
                 {:error, {:foreign_member, "OLD"}}

        calls = seam_calls()
        assert length(starts_made(calls)) == 1
        assert joins_made(calls) == []
      end
    end

    test "on_foreign: :refuse still reuses a promotable leftover of an interrupted add" do
      starts = [{:other, "LEFT", {:running, :promotable}}]
      opts = [starts: starts, reads: [{:voter, "LEFT"}], machine: @user_machine, on_foreign: :refuse]
      assert add(nil, opts) == :ok
      assert joins_made(seam_calls()) == [promotable("LEFT")]
    end
  end

  describe "start_local_member/8 (a member of another control-plane store)" do
    test "creates the member over the machine it is given, when that machine is a control-plane store's" do
      test_pid = self()

      ra = [
        uid_of: fn :users -> :undefined end,
        start_server: fn :default, :users, conf, machine, ids ->
          send(test_pid, {:start_server, conf, machine, ids})
          :ok
        end
      ]

      for machine <- VnodeMember.control_plane_machines() do
        assert VnodeMember.start_local_member(:resume_or_create, {:users, :d@h}, "U", "U", [], 700, machine, ra) ==
                 {:created, "U"}

        assert_received {:start_server, %{id: {:users, :d@h}, uid: "U", membership: :promotable},
                         {:module, ^machine, %{}}, []}
      end
    end

    test "refuses any other machine, a function included, and starts nothing" do
      ra = [uid_of: fn _ -> flunk("read the registry") end]

      for machine <- [Malachi.Broker, :erlang, fn -> :ok end, "Malachi.Auth.UserMachine"] do
        assert VnodeMember.start_local_member(:resume_or_create, {:users, :d@h}, "U", "U", [], 700, machine, ra) ==
                 {:error, {:machine_not_allowed, machine}}
      end
    end

    test "is reachable through Rebalance, the remote entry point" do
      ra = [uid_of: fn :users -> "U" end, restart: fn :default, _ -> :ok end]
      args = [:resume_only, {:users, :d@h}, "U", nil, [], 700, @user_machine, ra]

      assert apply(Rebalance, :start_local_member, args) == {:resumed, "U"}
    end
  end

  describe "start_local_member/7 (on the new member's node)" do
    @start_ids [{:vn_0, :a@h}]

    # ra seams over a registry with `registered` (`:undefined` or a uid) and `metrics` from key_metrics,
    # each call reported to the test.
    defp local_ra(registered, metrics, overrides \\ []) do
      test_pid = self()

      [
        uid_of: fn :vn_0 -> registered end,
        restart: fn :default, server_id ->
          send(test_pid, {:restart, server_id})
          :ok
        end,
        start_server: fn :default, :vn_0, conf, machine, ids ->
          send(test_pid, {:start_server, conf, machine, ids})
          :ok
        end,
        force_delete: fn :default, server_id, timeout ->
          send(test_pid, {:force_delete, server_id, timeout})
          :ok
        end,
        key_metrics: fn @d -> metrics end
      ]
      |> Keyword.merge(overrides)
    end

    defp local(mode, expected, new_uid, ra),
      do: VnodeMember.start_local_member(mode, @d, expected, new_uid, @start_ids, 700, ra)

    defp running(membership), do: %{state: :follower, membership: membership}
    @stopped %{state: :noproc, membership: :unknown}

    test "resume_only: nothing registered is an error, and nothing is created" do
      assert local(:resume_only, "U1", nil, local_ra(:undefined, @stopped)) == {:error, :unregistered}
      refute_received {:start_server, _, _, _}
    end

    test "create_voter: creates a voter where nothing is registered, and leaves a registered server untouched" do
      assert local(:create_voter, nil, "NEW", local_ra(:undefined, @stopped)) == {:created, "NEW"}
      assert_received {:start_server, %{uid: "NEW", membership: :voter}, _machine, @start_ids}

      for {metrics, liveness} <- [{@stopped, :stopped}, {running(:voter), {:running, :voter}}],
          expected <- [nil, "U1"] do
        assert local(:create_voter, expected, "NEW", local_ra("U1", metrics)) == {:other, "U1", liveness}
      end

      refute_received {:restart, _}
      refute_received {:force_delete, _, _}
      refute_received {:start_server, _, _, _}
    end

    test "resume_only: a server registered under the expected uid, or any for an initial member, is resumed" do
      assert local(:resume_only, "U1", nil, local_ra("U1", @stopped)) == {:resumed, "U1"}
      assert_received {:restart, @d}
      assert local(:resume_only, nil, nil, local_ra("ANY", @stopped)) == {:resumed, "ANY"}
    end

    test "resume_only: an already running server counts as resumed, and a failed restart is its error" do
      already = local_ra("U1", running(:voter), restart: fn _, _ -> {:error, {:already_started, self()}} end)
      assert local(:resume_only, "U1", nil, already) == {:resumed, "U1"}

      broken = local_ra("U1", @stopped, restart: fn _, _ -> {:error, :enoent} end)
      assert local(:resume_only, "U1", nil, broken) == {:error, :enoent}
    end

    test "a server registered under another uid is never restarted, and its liveness is told" do
      for {metrics, liveness} <- [
            {@stopped, :stopped},
            {running(:voter), {:running, :voter}},
            {running(:promotable), {:running, :promotable}},
            {running(:non_voter), {:running, :non_voter}},
            {%{state: :unknown, membership: :unknown}, {:running, :unknown}},
            {%{}, {:running, :unknown}}
          ],
          mode <- [:resume_only, :resume_or_create] do
        assert local(mode, "U1", "NEW", local_ra("OTHER", metrics)) == {:other, "OTHER", liveness}
        refute_received {:restart, _}
      end

      raising = local_ra("OTHER", nil, key_metrics: fn _ -> raise "no ets" end)
      assert local(:resume_only, "U1", nil, raising) == {:other, "OTHER", {:running, :unknown}}
    end

    test "resume_or_create: with nothing registered, creates it as promotable under the new uid" do
      assert local(:resume_or_create, "NEW", "NEW", local_ra(:undefined, @stopped)) == {:created, "NEW"}

      assert_received {:start_server, %{id: @d, uid: "NEW", membership: :promotable},
                       {:module, Malachi.Cluster.MetadataMachine, %{}}, @start_ids}
    end

    test "resume_or_create: a create that lost a race answers what is registered now" do
      {:ok, registry} = Agent.start_link(fn -> [:undefined, "RACER"] end)
      uid_of = fn :vn_0 -> Agent.get_and_update(registry, fn [next | rest] -> {next, rest ++ [next]} end) end

      nested = {:error, {:shutdown, {:failed_to_start_child, :vn_0, {:already_started, self()}}}}

      for refusal <- [{:error, :not_new}, {:error, {:already_started, self()}}, nested] do
        Agent.update(registry, fn _ -> [:undefined, "RACER"] end)
        ra = local_ra(nil, running(:promotable), uid_of: uid_of, start_server: fn _, _, _, _, _ -> refusal end)
        assert local(:resume_or_create, "NEW", "NEW", ra) == {:other, "RACER", {:running, :promotable}}
      end

      ra = local_ra(:undefined, @stopped, start_server: fn _, _, _, _, _ -> {:error, :not_new} end)
      assert local(:resume_or_create, "NEW", "NEW", ra) == {:error, :not_new}

      ra = local_ra(:undefined, @stopped, start_server: fn _, _, _, _, _ -> {:error, :system_not_started} end)
      assert local(:resume_or_create, "NEW", "NEW", ra) == {:error, :system_not_started}
    end

    test "replace_uncounted: deletes the stopped server, bounded by the timeout, then creates the new one" do
      assert local(:replace_uncounted, "OLD", "NEW", local_ra("OLD", @stopped)) == {:created, "NEW"}
      assert_received {:force_delete, @d, 700}
      assert_received {:start_server, %{uid: "NEW", membership: :promotable}, _, _}
    end

    test "replace_uncounted: deletes a running server that counts itself a voter or a non-voter" do
      for membership <- [:voter, :non_voter] do
        assert local(:replace_uncounted, "OLD", "NEW", local_ra("OLD", running(membership))) == {:created, "NEW"}
        assert_received {:force_delete, @d, 700}
        assert_received {:start_server, %{uid: "NEW", membership: :promotable}, _, _}
      end
    end

    test "replace_uncounted: deletes nothing promotable or settling, or registered under another uid" do
      assert local(:replace_uncounted, "OLD", "NEW", local_ra("OLD", running(:promotable))) ==
               {:other, "OLD", {:running, :promotable}}

      assert local(:replace_uncounted, "OLD", "NEW", local_ra("OLD", %{})) == {:other, "OLD", {:running, :unknown}}
      assert local(:replace_uncounted, "OLD", "NEW", local_ra("ELSE", @stopped)) == {:other, "ELSE", :stopped}
      refute_received {:force_delete, _, _}
      refute_received {:start_server, _, _, _}
    end

    test "replace_uncounted: a delete that fails creates nothing" do
      for failure <- [{:error, :nodedown}, {:badrpc, :timeout}] do
        ra = local_ra("OLD", @stopped, force_delete: fn _, _, _ -> failure end)
        assert {:error, _} = local(:replace_uncounted, "OLD", "NEW", ra)
        refute_received {:start_server, _, _, _}
      end
    end

    test "replace_uncounted: with nothing registered any more, creates the new one" do
      assert local(:replace_uncounted, "OLD", "NEW", local_ra(:undefined, @stopped)) == {:created, "NEW"}
      refute_received {:force_delete, _, _}
    end
  end

  describe "ra_remove_member/4 (what the leave-and-delete answers)" do
    # ra deletes a member only once its leave has committed, through rpcs to the member's node; the leave
    # itself never answers a badrpc nor exits. So everything below that can come only from the delete means
    # the group has already let the member go.
    defp removing(answer, stop \\ fn _system, _server -> flunk("must not stop here") end) do
      test_pid = self()

      leave = fn :default, server_id, {:vn_0, :b@h}, timeout ->
        send(test_pid, {:leave, server_id, timeout})
        answer.()
      end

      VnodeMember.ra_remove_member(:vn_0, :b@h, [:a@h, :b@h], leave: leave, stop: stop)
    end

    test "the leave committed and the member is gone" do
      assert removing(fn -> :ok end) == :ok
    end

    test "the leave committed and the member's node was down for the delete, as when a dead node's replica is replaced" do
      assert removing(fn -> {:error, {:badrpc, :nodedown}} end) == :ok
      assert removing(fn -> {:badrpc, :nodedown} end) == :ok
      assert removing(fn -> {:error, :system_not_started} end) == :ok
      assert removing(fn -> {:error, :not_found} end) == :ok
    end

    test "the leave committed and the member's node went away in the middle of the delete" do
      assert removing(fn -> exit({{:nodedown, :b@h}, {:gen_server, :call, [:sup, :terminate]}}) end) == :ok
    end

    test "a member the group no longer has is stopped, never deleted" do
      # Within one call, the leave ra retried after a timeout commits and is heard as not_member, and ra
      # deleted nothing: the member would keep running. But not_member comes from whichever server believes
      # it leads, and ra has no check-quorum, so an isolated old leader answers it from an old membership.
      # Stopping is what is safe either way: a member its group still counts is resumed by its own node.
      test_pid = self()

      stop = fn :default, server ->
        send(test_pid, {:stopped, server})
        :ok
      end

      assert removing(fn -> {:error, :not_member} end, stop) == :ok
      assert_received {:stopped, {:vn_0, :b@h}}
    end

    test "a member the group no longer has counts as removed even when its node cannot be reached" do
      assert removing(fn -> {:error, :not_member} end, fn _system, _server -> {:error, :nodedown} end) == :ok
      assert removing(fn -> {:error, :not_member} end, fn _system, _server -> exit(:nodedown) end) == :ok
    end

    test "a leave that did not commit is an error, and nothing is deleted" do
      assert removing(fn -> :timeout end) == {:error, :timeout}
      assert removing(fn -> {:error, :noproc} end) == {:error, :noproc}
      assert removing(fn -> {:error, :nodedown} end) == {:error, :nodedown}
    end

    test "a leave the member it was sent to could not take goes to the next member" do
      for answer <- [:timeout, {:error, :noproc}, {:error, :nodedown}, {:error, :shutdown}] do
        {:ok, answers} = Agent.start_link(fn -> [answer, :ok] end)
        assert removing(fn -> Agent.get_and_update(answers, fn [next | rest] -> {next, rest} end) end) == :ok
        assert_received {:leave, {:vn_0, :a@h}, 5_000}
        assert_received {:leave, {:vn_0, :b@h}, 5_000}
      end
    end

    test "a leave answered system_not_started is not sent again, since the delete alone may have answered it" do
      assert removing(fn -> {:error, :system_not_started} end) == :ok
      assert_received {:leave, {:vn_0, :a@h}, _timeout}
      refute_received {:leave, {:vn_0, :b@h}, _timeout}
    end

    test "a leave is bounded by the budget and not sent once it has run out" do
      leave = fn :default, server_id, _target, timeout ->
        send(self(), {:leave, server_id, timeout})
        :ok
      end

      opts = [leave: leave, stop: fn _, _ -> flunk("must not stop") end]

      assert VnodeMember.ra_remove_member(:vn_0, :b@h, [:a@h, :b@h], [budget: fn -> {:ok, 700} end] ++ opts) == :ok
      assert_received {:leave, {:vn_0, :a@h}, 700}

      assert VnodeMember.ra_remove_member(:vn_0, :b@h, [:a@h, :b@h], [budget: fn -> :expired end] ++ opts) ==
               {:error, :lease_expired}

      refute_received {:leave, _, _}
    end
  end

  describe "start_local_member/7, the modes that remove a stray server" do
    defp stray_ra(registered, metrics, overrides \\ []) do
      test_pid = self()

      [
        uid_of: fn :vn_0 -> registered end,
        stop: fn :default, server_id ->
          send(test_pid, {:stop, server_id})
          :ok
        end,
        force_delete: fn :default, server_id, timeout ->
          send(test_pid, {:force_delete, server_id, timeout})
          :ok
        end,
        key_metrics: fn @d -> metrics end
      ]
      |> Keyword.merge(overrides)
    end

    defp stray(mode, expected, ra), do: VnodeMember.start_local_member(mode, @d, expected, nil, [], 700, ra)

    test "stop_uncounted stops the server registered under the expected uid and keeps it registered" do
      assert stray(:stop_uncounted, "OLD", stray_ra("OLD", %{state: :follower, membership: :voter})) ==
               {:stopped, "OLD"}

      assert_received {:stop, @d}
      refute_received {:force_delete, _, _}
    end

    test "delete_uncounted deletes only a stopped server, within the timeout given" do
      assert stray(:delete_uncounted, "OLD", stray_ra("OLD", %{state: :noproc})) == {:deleted, "OLD"}
      assert_received {:force_delete, @d, 700}

      running = %{state: :follower, membership: :promotable}

      assert stray(:delete_uncounted, "OLD", stray_ra("OLD", running)) ==
               {:other, "OLD", {:running, :promotable}}

      refute_received {:force_delete, _, _}
    end

    test "neither mode touches a server registered under another uid, nor answers for an unregistered name" do
      for mode <- [:stop_uncounted, :delete_uncounted] do
        assert stray(mode, "OLD", stray_ra("NEW", %{state: :noproc})) == {:other, "NEW", :stopped}
        assert stray(mode, "OLD", stray_ra(:undefined, %{state: :noproc})) == {:error, :unregistered}
      end

      refute_received {:stop, _}
      refute_received {:force_delete, _, _}
    end

    test "a failed stop or delete is its error" do
      for answer <- [{:error, :system_not_started}, :unexpected] do
        expected = if answer == :unexpected, do: {:error, :unexpected}, else: answer
        assert stray(:stop_uncounted, "OLD", stray_ra("OLD", %{}, stop: fn _, _ -> answer end)) == expected

        deleting = stray_ra("OLD", %{state: :noproc}, force_delete: fn _, _, _ -> answer end)
        assert stray(:delete_uncounted, "OLD", deleting) == expected
      end

      exiting = stray_ra("OLD", %{}, stop: fn _, _ -> exit(:noproc) end)
      assert stray(:stop_uncounted, "OLD", exiting) == {:error, {:exit, :noproc}}
    end
  end

  describe "start_local_member/7, the lock on the vnode's name" do
    test "reads and acts on the registration while holding the lock on the name" do
      test_pid = self()

      uid_of = fn :vn_0 ->
        other = spawn(fn -> :ok end)
        send(test_pid, {:lock_free?, :global.set_lock({{VnodeMember, :vn_0}, other}, [node()], 0)})
        :undefined
      end

      assert VnodeMember.start_local_member(:resume_only, @d, nil, nil, [], 700, uid_of: uid_of) ==
               {:error, :unregistered}

      assert_received {:lock_free?, false}
    end

    test "answers member_busy when the lock cannot be taken, and does nothing" do
      ra = [lock: fn :vn_0, _fun -> :aborted end, uid_of: fn _ -> flunk("read without the lock") end]
      assert VnodeMember.start_local_member(:delete_uncounted, @d, "OLD", nil, [], 700, ra) == {:error, :member_busy}
    end
  end

  describe "repair_member/4" do
    defp repair(opts), do: VnodeMember.repair_member(:vn_0, :d@h, [:a@h, :b@h], seams(opts))

    test "a counted voter with no server registered is demoted under a fresh uid, created, and promoted" do
      opts = [
        reads: [{:voter, "U1"}, {:voter, "U1"}, {:voter, "NEW1"}],
        starts: [{:error, :unregistered}, {:created, "NEW1"}]
      ]

      assert repair(opts) == :ok
      calls = seam_calls()
      assert joins_made(calls) == [promotable("NEW1")]

      assert [[:resume_only, @d, "U1", nil, _ids1, _t1], [:resume_or_create, @d, "NEW1", "NEW1", _ids2, _t2]] =
               starts_made(calls)

      # the join comes after the settled read and before the server is created
      assert [{:barrier, _, _, _}, {:start, _, _, _, [:resume_only | _], _}, {:join, _, _, _} | _] = calls
    end

    test "a counted initial voter (no uid) with no server registered is demoted the same way" do
      opts = [
        reads: [{:voter, nil}, {:voter, nil}, {:voter, "NEW1"}],
        starts: [{:error, :unregistered}, {:created, "NEW1"}]
      ]

      assert repair(opts) == :ok
      assert joins_made(seam_calls()) == [promotable("NEW1")]
    end

    test "a counted voter whose server runs under another uid is announced under that uid and promoted" do
      opts = [
        reads: [{:voter, "U1"}, {:voter, "U1"}, {:voter, "RUN"}],
        starts: [{:other, "RUN", {:running, :promotable}}]
      ]

      assert repair(opts) == :ok
      assert joins_made(seam_calls()) == [promotable("RUN")]
    end

    test "a counted voter whose server is the group's needs nothing: it is resumed, nothing is joined" do
      assert repair(reads: [{:voter, "U1"}], starts: [{:resumed, "U1"}]) == :ok
      assert joins_made(seam_calls()) == []
    end

    test "a promotable member is repaired as an add repairs it" do
      opts = [
        reads: [{:promotable, "P1"}, {:promotable, "P1"}, {:voter, "NEW1"}],
        starts: [{:error, :unregistered}, {:created, "NEW1"}]
      ]

      assert repair(opts) == :ok
      assert joins_made(seam_calls()) == [promotable("NEW1")]
    end

    test "a member the group no longer counts is never joined back" do
      assert repair(reads: [nil]) == {:error, {:not_counted, :d@h}}
      calls = seam_calls()
      assert joins_made(calls) == []
      assert starts_made(calls) == []
    end

    test "a role that changes or does not settle stops the repair before anything is sent" do
      assert repair(reads: [{:voter, "U1"}, nil]) == {:error, {:membership_changed, :d@h}}
      assert repair(reads: [{:voter, "U1"}], barriers: [{:from, :b@h}]) == {:error, {:membership_unsettled, :d@h}}
      assert repair(reads: [{:non_voter, nil}]) == {:error, {:membership_unknown, :d@h}}
      calls = seam_calls()
      assert joins_made(calls) == []
      assert starts_made(calls) == []
    end

    test "an unreadable group and a failed start are their errors" do
      assert repair(reads: [{:error, :noproc}]) == {:error, :noproc}
      assert repair(reads: [{:voter, "U1"}], starts: [{:error, :enoent}]) == {:error, :enoent}
      assert joins_made(seam_calls()) == []
    end
  end

  describe "remove_uncounted/4 (on the stray server's own node)" do
    # The leader's answer with voters `a` and `b`, and this node in `role`: nil (absent) or {membership, uid}.
    defp local_view({:error, _reason} = error), do: error

    defp local_view(role) do
      me = {:vn_0, node()}
      peers = %{{:vn_0, :a@h} => %{next_index: 9, status: :normal, voter_status: %{membership: :voter}}}

      peers =
        case role do
          nil -> peers
          {membership, uid} -> Map.put(peers, me, %{next_index: 9, voter_status: %{membership: membership, uid: uid}})
        end

      {:ok, peers, {:vn_0, :a@h}}
    end

    defp remove(views, starts) do
      test_pid = self()
      views = script(views)
      starts = script(starts)

      VnodeMember.remove_uncounted(:vn_0, "OLD", [:a@h],
        members_info: fn _server_id, _timeout -> local_view(views.()) end,
        query: fn leader, _query, _timeout -> {:ok, true, leader} end,
        erpc: fn node, module, fun, args, _timeout ->
          send(test_pid, {:local, node, module, fun, args})
          starts.()
        end,
        poll_ms: 1,
        budget: fn -> {:ok, 300} end
      )
    end

    defp modes_sent do
      {:messages, messages} = Process.info(self(), :messages)
      for {:local, _node, _module, :start_local_member, [mode | _]} <- messages, do: mode
    end

    test "stops, reads again, and deletes a server the group does not count" do
      assert remove([nil], [{:stopped, "OLD"}, {:deleted, "OLD"}]) == :ok
      assert modes_sent() == [:stop_uncounted, :delete_uncounted]

      assert_received {:local, node, Malachi.Cluster.Rebalance, :start_local_member,
                       [:stop_uncounted, {:vn_0, node}, "OLD" | _]}

      assert node == node()
    end

    test "a server announced again under another uid as promotable is not counted, and is removed" do
      assert remove([{:promotable, "NEW"}], [{:stopped, "OLD"}, {:deleted, "OLD"}]) == :ok
    end

    test "a server the group counts is left alone" do
      for role <- [{:voter, "OLD"}, {:voter, nil}, {:promotable, "OLD"}] do
        assert remove([role], []) == {:error, {:stale_server, node()}}
      end

      assert modes_sent() == []
    end

    test "a join of its uid seen after the stop keeps it, stopped, and nothing is deleted" do
      assert remove([nil, nil, {:promotable, "OLD"}], [{:stopped, "OLD"}]) == {:error, {:stale_server, node()}}
      assert modes_sent() == [:stop_uncounted]
    end

    test "an unexpected answer on this node stops the removal" do
      assert remove([nil], [{:other, "NEW", :stopped}]) ==
               {:error, {:unexpected_answer, {:other, "NEW", :stopped}}}

      assert remove([nil], [{:error, :member_busy}]) == {:error, :member_busy}
    end

    test "no settled read within the budget deletes nothing" do
      assert remove([{:error, :noproc}], []) == {:error, :membership_unconfirmed}
      assert modes_sent() == []
    end
  end

  describe "registered_uids/2" do
    test "answers each vnode's registered uid on this node, or :undefined" do
      uid_of = fn
        :vn_0 -> "U0"
        :vn_1 -> :undefined
      end

      assert VnodeMember.registered_uids([:vn_0, :vn_1], uid_of: uid_of) == %{vn_0: "U0", vn_1: :undefined}
    end
  end

  describe "remove_replaced_dir/5" do
    # `role` is this node's role in the leader's answer, as in local_view/1: nil (absent) or {membership, uid}.
    defp dir_ra(current, old_pid, overrides \\ []) do
      test_pid = self()

      [
        uid_of: fn :vn_0 -> current end,
        where_is: fn "OLD" -> old_pid end,
        rm_rf: fn dir ->
          send(test_pid, {:rm_rf, dir})
          {:ok, [dir]}
        end,
        members_info: fn _server_id, _timeout -> send(test_pid, :group_read) && local_view(nil) end,
        query: fn leader, _query, _timeout -> {:ok, true, leader} end,
        poll_ms: 1,
        budget: fn -> {:ok, 300} end
      ]
      |> Keyword.merge(overrides)
    end

    defp in_group(role), do: [members_info: fn _server_id, _timeout -> local_view(role) end]

    defp remove_dir(current, old_pid, overrides \\ []) do
      VnodeMember.remove_replaced_dir(:vn_0, "OLD", "/ra/OLD", [:a@h, node()], dir_ra(current, old_pid, overrides))
    end

    test "removes the directory once the group does not count this node, or counts it under the new uid" do
      assert remove_dir("NEW", :undefined) == :ok
      assert_received {:rm_rf, "/ra/OLD"}

      # demoted and promoted again by a repair: the group counts this node under the uid registered now
      for role <- [{:voter, "NEW"}, {:promotable, "NEW"}] do
        assert remove_dir("NEW", :undefined, in_group(role)) == :ok
      end

      # ra keeps the replaced uid's entry, with the pid it last ran under, until it restarts
      dead = spawn(fn -> :ok end)
      ref = Process.monitor(dead)
      assert_receive {:DOWN, ^ref, :process, ^dead, _reason}
      assert remove_dir("NEW", dead) == :ok
    end

    test "keeps it while the group counts this node with no uid, or under the old one" do
      # ra replaced the name under a group that never agreed to it (formed over a stopped member): the old
      # directory may hold the only copy of what this member acknowledged
      for role <- [{:voter, nil}, {:voter, "OLD"}, {:promotable, "OLD"}, {:voter, "OTHER"}] do
        assert remove_dir("NEW", :undefined, in_group(role)) == {:error, {:still_counted, node()}}
      end

      refute_received {:rm_rf, _}
    end

    test "keeps it when this node's role changes between the read and its settled reread" do
      views = script([nil, {:voter, nil}])
      changing = [members_info: fn _server_id, _timeout -> local_view(views.()) end]
      assert remove_dir("NEW", :undefined, changing) == {:error, {:membership_changed, node()}}
      refute_received {:rm_rf, _}
    end

    test "keeps it when the group cannot be read, settled, within the budget" do
      unread = [members_info: fn _server_id, _timeout -> {:error, :timeout} end, budget: fn -> {:ok, 30} end]
      assert remove_dir("NEW", :undefined, unread) == {:error, :membership_unconfirmed}
      refute_received {:rm_rf, _}
    end

    test "keeps it, without reading the group, while the name is unregistered or still the old uid's" do
      for current <- [:undefined, "OLD"] do
        assert remove_dir(current, :undefined) == {:error, :not_replaced}
      end

      refute_received :group_read
      refute_received {:rm_rf, _}
    end

    test "keeps it when, under the lock, a server runs under the old uid or the name moved again" do
      assert remove_dir("NEW", self()) == {:error, :not_replaced}

      {:ok, reads} = Agent.start_link(fn -> ["NEW", "NEWER"] end)
      moving = fn :vn_0 -> Agent.get_and_update(reads, fn [uid | rest] -> {uid, rest} end) end
      assert remove_dir("NEW", :undefined, uid_of: moving) == {:error, :not_replaced}
      refute_received {:rm_rf, _}
    end

    test "a failed removal is its error, and a busy name removes nothing" do
      assert remove_dir("NEW", :undefined, rm_rf: fn dir -> {:error, :eacces, dir} end) == {:error, :eacces}
      assert remove_dir("NEW", :undefined, lock: fn :vn_0, _fun -> :aborted end) == {:error, :member_busy}
      refute_received {:rm_rf, _}
    end
  end
end
