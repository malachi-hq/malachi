defmodule Malachi.Cluster.ReplicatedMetadataTest do
  # async: false: ra is global/stateful (one data dir, on-disk Raft logs).
  use ExUnit.Case, async: false

  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.ReplicatedMetadata
  alias Malachi.Metadata
  alias Malachi.Test.SilentRaMember

  setup_all do
    :ok
  end

  defp start do
    {:ok, replicated} = ReplicatedMetadata.start(:"rm_#{System.unique_integer([:positive])}")
    on_exit(fn -> ReplicatedMetadata.delete(replicated) end)
    replicated
  end

  defp command_ok(replicated, command) do
    {reply, replicated} = ReplicatedMetadata.command(replicated, command)
    assert reply == :ok
    {:ok, replicated}
  end

  test "a committed command updates the local cache (read-your-writes)" do
    replicated = start()

    {reply, replicated} = ReplicatedMetadata.command(replicated, {:create_topic, "events", 4})
    assert {:ok, root_id} = reply

    # the cache reflects the committed command without any further query
    topic = ReplicatedMetadata.metadata(replicated) |> Metadata.get_topic("events")
    assert topic.name == "events"

    {{:ok, left, right}, replicated} = ReplicatedMetadata.command(replicated, {:split_range, root_id})
    active = ReplicatedMetadata.metadata(replicated) |> Metadata.active_ranges_of_topic("events")
    assert Enum.sort(Enum.map(active, & &1.id)) == Enum.sort([left, right])
  end

  test "a rejected command leaves the cache unchanged and surfaces the machine error" do
    replicated = start()
    {{:ok, _root}, replicated} = ReplicatedMetadata.command(replicated, {:create_topic, "events", 4})

    {reply, replicated} = ReplicatedMetadata.command(replicated, {:create_topic, "events", 4})
    assert reply == {:error, :already_exists}

    # still exactly one topic in the cache
    assert ReplicatedMetadata.metadata(replicated).topics |> map_size() == 1
  end

  test "a command the replicated machine refuses leaves the cache as it was, even one the cache would apply" do
    # ra commits the entry and the machine answers {:error, _}: the answer of a member whose effective
    # machine version is below the command's, or of a vnode refusing an export format. The cache runs
    # Malachi.Metadata.apply/2, which has no such gate, so applying the command there would put into it a
    # topic every replica refused, and the broker would route by a state the log never took.
    server = :"rm_refusing_#{System.unique_integer([:positive])}"
    {:ok, server_id} = RaCluster.start(Malachi.Test.RefusingInsertMachine, server, [node()])
    on_exit(fn -> RaCluster.delete(server_id) end)

    {source, {:ok, _root}} = Metadata.apply(Metadata.new(), {:create_topic, "events", 4})
    export = Metadata.export_topic(source, "events")
    cache = Metadata.new()

    assert {^cache, {:error, {:unsupported_export_format, 1, 0}}} =
             ReplicatedMetadata.apply_command(server_id, cache, {:insert_topic, export})

    assert {:ok, nil} = MetadataServer.query(server_id, &Metadata.get_topic(&1, "events"))
  end

  test "a command on a topic a vnode split took leaves the cache as it was" do
    # the cache, read before the split, knows of no arc and would hold a topic and a group the log refused
    replicated = start()
    cache = ReplicatedMetadata.metadata(replicated)
    at = :erlang.phash2("events", 4_294_967_296)
    assert {:ok, :ok} = MetadataServer.command(replicated.server_id, {:cede_arc, {at - 1, at, 4_294_967_296}})

    for command <- [{:create_topic, "events", 4}, {:open_group, "g", "events"}] do
      assert ReplicatedMetadata.apply_command(replicated.server_id, cache, command) == {cache, {:error, :migrating}}
    end
  end

  test "a command the log accepts reaches a cache read while the vnode had ceded the arc" do
    replicated = start()
    at = :erlang.phash2("events", 4_294_967_296)
    arc = {at - 1, at, 4_294_967_296}
    assert {:ok, :ok} = MetadataServer.command(replicated.server_id, {:cede_arc, arc})
    {:ok, replicated} = ReplicatedMetadata.refresh(replicated)
    assert {:ok, :ok} = MetadataServer.command(replicated.server_id, {:reclaim_arc, arc})

    assert {{:ok, _root}, replicated} = ReplicatedMetadata.command(replicated, {:create_topic, "events", 4})
    assert Metadata.get_topic(ReplicatedMetadata.metadata(replicated), "events").name == "events"
  end

  # The refusals a member makes under a machine version pin: a newer member knows the command and refuses it
  # at the pinned version, an older one does not know it at all. Either way no replica applied it.
  defp version_refusing_server do
    server = :"rm_version_#{System.unique_integer([:positive])}"
    {:ok, server_id} = RaCluster.start(Malachi.Test.VersionRefusingMachine, server, [node()])
    on_exit(fn -> RaCluster.delete(server_id) end)
    server_id
  end

  test "a command refused above the group's machine version leaves the cache as it was" do
    cache = Metadata.new()

    assert {^cache, {:error, {:unsupported_command, {:create_topic, 3}, 4, 3}}} =
             ReplicatedMetadata.apply_command(version_refusing_server(), cache, {:create_topic, "unsupported", 2})
  end

  test "a compare-and-swap the log refuses leaves a lagging cache as it was, and is not applied to it" do
    replicated = start()
    {{:ok, root}, replicated} = ReplicatedMetadata.command(replicated, {:create_topic, "events", 4})
    {:ok, replicated} = command_ok(replicated, {:register_segment, root, "seg1", [:a, :b, :c], 0})

    # The view a stale writer holds: the set as the log had it before another writer moved it.
    lagging = replicated.cache
    {:ok, replicated} = command_ok(replicated, {:set_segment_replicas, "seg1", [:c, :a, :b]})

    # The swap was decided against the lagging view, so it matches that cache, but the log holds [:c, :a, :b] and
    # refuses it. A cache that applied it would now say [:b, :c, :a], which the log never took.
    assert {^lagging, {:error, :replica_set_changed}} =
             ReplicatedMetadata.apply_command(
               replicated.server_id,
               lagging,
               {:set_segment_replicas, "seg1", [:b, :c, :a], [:a, :b, :c]}
             )
  end

  for {shape, expiry} <- [{"without an expiry", []}, {"with one", [:some]}] do
    test "an operator's seal #{shape} follows the log, never what a lagging cache would decide" do
      assert_seal_follows_the_log(unquote(expiry))
    end
  end

  defp assert_seal_follows_the_log(expiry) do
    replicated = start()
    {{:ok, root}, replicated} = ReplicatedMetadata.command(replicated, {:create_topic, "events", 4})
    id = {root, 0}
    {:ok, replicated} = command_ok(replicated, {:register_segment, root, id, [:a, :b, :c], 0})
    lagging = replicated.cache
    {:ok, replicated} = command_ok(replicated, {:set_segment_replicas, id, [:c, :a, :b]})

    # refused by the log for the set it holds, though the cache holds the set the seal names
    seal = &List.to_tuple([:seal_blocked_segment, id, &1, :b, 5, 90, 50, 77] ++ expiry)
    apply = &ReplicatedMetadata.apply_command(replicated.server_id, lagging, seal.(&1))
    assert {^lagging, {:error, :replica_set_changed}} = apply.([:a, :b, :c])

    # taken by the log for the set it holds, though the cache holds another
    assert {followed, :ok} = apply.([:c, :a, :b])
    assert %{state: :sealed, length: 90, replica_set: [:b, :c, :a]} = Metadata.get_segment(followed, id)

    # and the cache agrees with the log on everything but the clock each of them opened the segment by
    {:ok, %{cache: logged}} = ReplicatedMetadata.refresh(replicated)
    [from_cache, from_log] = for state <- [followed, logged], do: Metadata.get_segment(state, id)
    assert Map.delete(from_cache, :opened_at) == Map.delete(from_log, :opened_at)
  end

  test "a compare-and-set binding the log refuses leaves a lagging cache as it was" do
    replicated = start()
    {{:ok, _root}, replicated} = ReplicatedMetadata.command(replicated, {:create_topic, "events", 4})

    # The binding a stale preview saw, and the cache that saw it; the log then binds the topic elsewhere.
    lagging = replicated.cache
    stale = Metadata.binding(lagging, "events")
    {:ok, replicated} = command_ok(replicated, {:bind_topic_policy, "events", "other"})

    # The swap matches the lagging cache, so a cache that applied it would say "durable", which the log refused.
    assert {^lagging, {:error, :binding_changed}} =
             ReplicatedMetadata.apply_command(
               replicated.server_id,
               lagging,
               {:bind_topic_policy, "events", "durable", stale}
             )
  end

  test "a compare-and-set binding the log accepts is taken by a lagging cache too" do
    replicated = start()
    {{:ok, _root}, replicated} = ReplicatedMetadata.command(replicated, {:create_topic, "events", 4})

    # The cache has not seen the topic bound to "other" through another node, but the preview read the log,
    # which has: the log accepts the swap, and the cache must follow it rather than judge it again.
    lagging = replicated.cache
    {:ok, replicated} = command_ok(replicated, {:bind_topic_policy, "events", "other"})
    expected = Metadata.binding(replicated.cache, "events")

    assert {followed, :ok} =
             ReplicatedMetadata.apply_command(
               replicated.server_id,
               lagging,
               {:bind_topic_policy, "events", "durable", expected}
             )

    assert %{policy: "durable"} = Metadata.binding(followed, "events")
  end

  test "a compare-and-set binding on a topic the log no longer has leaves a lagging cache as it was" do
    replicated = start()
    {{:ok, _root}, replicated} = ReplicatedMetadata.command(replicated, {:create_topic, "events", 4})
    lagging = replicated.cache
    expected = Metadata.binding(lagging, "events")
    {:ok, replicated} = command_ok(replicated, {:delete_topic, "events"})

    assert {^lagging, {:error, :no_such_topic}} =
             ReplicatedMetadata.apply_command(
               replicated.server_id,
               lagging,
               {:bind_topic_policy, "events", "durable", expected}
             )
  end

  test "a compare-and-swap on a segment the log no longer has leaves a lagging cache as it was" do
    replicated = start()
    {{:ok, root}, replicated} = ReplicatedMetadata.command(replicated, {:create_topic, "events", 4})
    {_, replicated} = ReplicatedMetadata.command(replicated, {:register_segment, root, "seg1", [:a, :b, :c], 0})
    {_, replicated} = ReplicatedMetadata.command(replicated, {:seal_segment, "seg1", 1024, 2048, 1_700_000_000_000})

    # The cache still holds seg1, as a stale reader does, while the log has deleted it. Only a sealed segment is
    # deletable, which is why it was sealed first.
    lagging = replicated.cache
    {reply, replicated} = ReplicatedMetadata.command(replicated, {:delete_segment, "seg1"})
    assert reply == :ok

    assert {^lagging, {:error, :no_such_segment}} =
             ReplicatedMetadata.apply_command(
               replicated.server_id,
               lagging,
               {:set_segment_replicas, "seg1", [:b, :c, :a], [:a, :b, :c]}
             )
  end

  test "a command an older member does not know leaves the cache as it was" do
    cache = Metadata.new()

    assert {^cache, {:error, {:unknown_command, {:create_topic, 3}, 3}}} =
             ReplicatedMetadata.apply_command(version_refusing_server(), cache, {:create_topic, "unknown", 2})
  end

  test "a refusal of the metadata itself still reaches a stale cache, which then converges on it" do
    # Only the refusals the machine makes before the metadata sees the command are kept out of the cache.
    # A seal that loses to an earlier one (a roll fence racing a failover seal) is refused by the metadata,
    # and a cache still holding the segment active must still seal it: the broker's roll settles on the
    # winner's edge from here, and a cache that kept the segment active would have the next produce adopt it.
    replicated = start()
    {{:ok, root}, replicated} = ReplicatedMetadata.command(replicated, {:create_topic, "events", 4})
    segment = {root, 0}

    {:ok, replicated} = ReplicatedMetadata.command(replicated, {:register_segment, root, segment, [node()], 0})

    stale = ReplicatedMetadata.metadata(replicated)
    {:ok, _winner} = ReplicatedMetadata.command(replicated, {:seal_segment, segment, 50, 500, 1})

    assert {cache, {:error, {:already_sealed, 50}}} =
             ReplicatedMetadata.apply_command(replicated.server_id, stale, {:seal_segment, segment, 40, 400, 2})

    assert %{state: :sealed} = Map.fetch!(cache.segments, segment)
  end

  test "a registration the log refuses leaves in a lagging cache what the log has, or nothing" do
    {{:ok, root}, replicated} = ReplicatedMetadata.command(start(), {:create_topic, "events", 4})
    lagging = ReplicatedMetadata.metadata(replicated)
    id = {root, 0}
    winner = Metadata.register_command(root, id, [:a, :b], 0, :batch, <<1::128>>)
    {:ok, replicated} = ReplicatedMetadata.command(replicated, winner)
    server_id = replicated.server_id

    # the shape that says what the range did
    loser = Metadata.register_command(root, id, [:c, :d], 0, :batch, nil)

    assert {cache, {:error, {:range_ahead, :segment_exists, [open]}}} =
             ReplicatedMetadata.apply_command(server_id, lagging, loser)

    assert %{replica_set: [:a, :b], format: :batch, opened_by: <<1::128>>} = open
    assert Metadata.get_segment(cache, id) == open

    # the shapes that do not
    older = Metadata.register_command(root, id, [:c, :d], 0, :batch)
    assert ReplicatedMetadata.apply_command(server_id, lagging, older) == {lagging, {:error, :segment_exists}}
  end

  test "a group member's commit the log refused stays out of a cache that would have taken it" do
    # The cache lags the log: the range's next owner committed at a later generation through another
    # node. The log refuses the earlier owner's commit, and the lagging cache, whose fence has not seen the
    # later one, must not take it either, or a reader starting from the checkpoint here would start at a
    # position the group never committed.
    replicated = start()
    {{:ok, root}, replicated} = ReplicatedMetadata.command(replicated, {:create_topic, "events", 4})
    stale = ReplicatedMetadata.metadata(replicated)
    {:ok, replicated} = ReplicatedMetadata.command(replicated, {:commit_offset, "g", "events", %{root => {0, 60}}, 9})

    assert {cache, {:error, :stale_generation}} =
             ReplicatedMetadata.apply_command(
               replicated.server_id,
               stale,
               {:commit_offset, "g", "events", %{root => {0, 100}}, 5}
             )

    assert cache == stale
    assert Malachi.Metadata.committed_offsets(cache, "g", "events") == %{}
  end

  test "a legal hold's refusal stays out of a cache that has not seen the hold" do
    # The hold committed through another node; this cache lags and holds no hold. The log refuses the purge,
    # the segment delete and the topic delete, and the cache must not apply them either, or this node would
    # move its readers past held records, or drop what the log kept, until its next re-seed (#307).
    replicated = start()
    {{:ok, root}, replicated} = ReplicatedMetadata.command(replicated, {:create_topic, "events", 4})
    {:ok, replicated} = ReplicatedMetadata.command(replicated, {:register_segment, root, "seg1", [:a], 0})
    {:ok, replicated} = ReplicatedMetadata.command(replicated, {:seal_segment, "seg1", 10, 100, 1})
    stale = ReplicatedMetadata.metadata(replicated)
    {:ok, replicated} = ReplicatedMetadata.command(replicated, {:set_topic_hold, "events", %{reason: "r", actor: "a"}})

    for command <- [
          {:set_range_starts, "events", %{root => 5}},
          {:delete_segment, "seg1"},
          {:retire_topic, "events", elem(root, 1)}
        ] do
      assert {^stale, {:error, :legal_hold}} =
               ReplicatedMetadata.apply_command(replicated.server_id, stale, command),
             inspect(command)
    end
  end

  test "a delete the log took reaches a cache that shows an older topic of the name, or a hold since released" do
    replicated = start()
    server = replicated.server_id
    {{:ok, {_name, old}}, replicated} = ReplicatedMetadata.command(replicated, {:create_topic, "events", 4})
    holding_old = ReplicatedMetadata.metadata(replicated)
    {:ok, replicated} = ReplicatedMetadata.command(replicated, {:retire_topic, "events", old})
    {{:ok, {_name, new}}, replicated} = ReplicatedMetadata.command(replicated, {:create_topic, "events", 4})
    {:ok, replicated} = ReplicatedMetadata.command(replicated, {:set_topic_hold, "events", %{reason: "r", actor: "a"}})
    held = ReplicatedMetadata.metadata(replicated)
    {:ok, replicated} = ReplicatedMetadata.command(replicated, {:set_topic_hold, "events", nil})

    # refused for a topic created since: only a cache that still holds the one asked about lets go of it
    stale = {:retire_topic, "events", old}
    current = ReplicatedMetadata.metadata(replicated)
    assert {^current, {:error, :topic_changed}} = ReplicatedMetadata.apply_command(server, current, stale)
    assert {%{topics: gone}, {:error, :topic_changed}} = ReplicatedMetadata.apply_command(server, holding_old, stale)
    assert gone == %{}

    assert {%{topics: topics}, :ok} =
             ReplicatedMetadata.apply_command(server, holding_old, {:retire_topic, "events", new})

    assert topics == %{}
    assert Metadata.follow_retire(held, "events", new).topics == %{}
  end

  test "a create reaches a cache that missed the delete before it as the topic the log created" do
    replicated = start()
    server = replicated.server_id
    unaware = ReplicatedMetadata.metadata(replicated)
    {{:ok, root}, replicated} = ReplicatedMetadata.command(replicated, {:create_topic, "events", 4})
    {{:ok, 1}, replicated} = ReplicatedMetadata.command(replicated, {:open_group, "g", "events"})
    commit = {:commit_offset, "g", "events", %{root => {0, 7}}, Bitwise.bsl(1, 32)}
    {:ok, replicated} = ReplicatedMetadata.command(replicated, commit)
    holding_old = ReplicatedMetadata.metadata(replicated)
    {{:ok, _left, _right}, replicated} = ReplicatedMetadata.command(replicated, {:split_range, root})
    {:ok, _replicated} = ReplicatedMetadata.command(replicated, {:retire_topic, "events"})

    create = {:create_topic, "events", 4}
    assert {followed, {:ok, {"events", 3} = new_root}} = ReplicatedMetadata.apply_command(server, holding_old, create)
    assert Map.keys(followed.ranges) == [new_root]
    refute Metadata.group_known?(followed, "g", "events")
    assert Metadata.committed_offsets(followed, "g", "events") == %{}

    # the same for a cache that never heard of the first topic at all
    followed = Metadata.follow_create(unaware, create, new_root, 0)
    {:ok, log} = MetadataServer.query(server, & &1)
    assert {followed.topics, followed.ranges} == {log.topics, log.ranges}
  end

  test "the cache equals the replicated state (refresh is a no-op for the sole writer)" do
    replicated = start()
    {{:ok, root_id}, replicated} = ReplicatedMetadata.command(replicated, {:create_topic, "events", 4})
    {{:ok, _l, _r}, replicated} = ReplicatedMetadata.command(replicated, {:split_range, root_id})

    {:ok, refreshed} = ReplicatedMetadata.refresh(replicated)
    assert refreshed.cache == replicated.cache
  end

  describe "a command the group's machine version refuses" do
    # One member pinned below the version that introduced the command plays a group caught mid rolling
    # upgrade: ra refuses the command on every member, and the cache must not apply it either.
    setup do
      previous = Application.fetch_env(:malachi, :ra_machine_version_pin)
      Application.put_env(:malachi, :ra_machine_version_pin, 3)

      on_exit(fn ->
        case previous do
          {:ok, pin} -> Application.put_env(:malachi, :ra_machine_version_pin, pin)
          :error -> Application.delete_env(:malachi, :ra_machine_version_pin)
        end
      end)
    end

    test "leaves the cache as the replicated state holds it, and surfaces the refusal" do
      replicated = start()
      {{:ok, _root}, replicated} = ReplicatedMetadata.command(replicated, {:create_topic, "events", 4})

      {reply, replicated} = ReplicatedMetadata.command(replicated, {:bind_topic_policy, "events", "short"})

      assert reply == {:error, {:unsupported_command, {:bind_topic_policy, 3}, 4, 3}}
      assert Metadata.topic_policy_name(ReplicatedMetadata.metadata(replicated), "events") == nil

      {:ok, refreshed} = ReplicatedMetadata.refresh(replicated)
      assert refreshed.cache == replicated.cache
    end
  end

  test "a binding waits for its commit at most 2 s, well inside the default, on a vnode that cannot commit" do
    # The broker applies commands inside its own loop, so a produce on the shard waits behind this.
    silent = :"rm_mute_#{System.unique_integer([:positive])}"
    {:ok, _pid} = SilentRaMember.start_link(silent)
    on_exit(fn -> SilentRaMember.stop(silent) end)

    cache = Metadata.new()

    {elapsed_us, result} =
      :timer.tc(fn -> ReplicatedMetadata.apply_command({silent, node()}, cache, {:bind_topic_policy, "t", "p"}) end)

    assert result == {cache, {:error, :timeout}}
    assert elapsed_us < 3_000_000, "waited #{div(elapsed_us, 1000)} ms"
  end

  test "a group's commands wait at most 1.5 s, inside the coordinator's 2 s, on a vnode that cannot commit" do
    silent = :"rm_mute_#{System.unique_integer([:positive])}"
    {:ok, _pid} = SilentRaMember.start_link(silent)
    on_exit(fn -> SilentRaMember.stop(silent) end)
    cache = Metadata.new()

    for command <- [{:open_group, "g", "t"}, {:commit_offset, "g", "t", %{}, 1}] do
      {elapsed_us, result} = :timer.tc(fn -> ReplicatedMetadata.apply_command({silent, node()}, cache, command) end)
      assert result == {cache, {:error, :timeout}}, inspect(command)
      assert elapsed_us < 2_000_000, "#{inspect(command)} waited #{div(elapsed_us, 1000)} ms"
    end
  end

  test "a legal hold and a topic delete wait for their commit at most 2 s, like every operator command" do
    silent = :"rm_mute_#{System.unique_integer([:positive])}"
    {:ok, _pid} = SilentRaMember.start_link(silent)
    on_exit(fn -> SilentRaMember.stop(silent) end)
    cache = Metadata.new()

    for command <- [
          {:set_topic_hold, "t", %{reason: "r", actor: "a"}},
          {:set_topic_hold, "t", nil},
          {:retire_topic, "t", 0}
        ] do
      {elapsed_us, result} = :timer.tc(fn -> ReplicatedMetadata.apply_command({silent, node()}, cache, command) end)
      assert result == {cache, {:error, :timeout}}, inspect(command)
      assert elapsed_us < 3_000_000, "#{inspect(command)} waited #{div(elapsed_us, 1000)} ms"
    end
  end

  test "the 2 s are a deadline for the whole bind, not for each hop of a redirect" do
    # ra follows a redirect with a fresh full timeout, so members that keep redirecting (an election in
    # progress) would hold the broker's loop for as many hops as they make. Only a deadline on the whole
    # command bounds it.
    suffix = System.unique_integer([:positive])
    ping = :"rm_ping_#{suffix}"
    pong = :"rm_pong_#{suffix}"
    {:ok, _pid} = SilentRaMember.start_redirecting(ping, {pong, node()}, 20)
    on_exit(fn -> SilentRaMember.stop(ping) end)
    {:ok, _pid} = SilentRaMember.start_redirecting(pong, {ping, node()}, 20)
    on_exit(fn -> SilentRaMember.stop(pong) end)

    cache = Metadata.new()

    {elapsed_us, result} =
      :timer.tc(fn -> ReplicatedMetadata.apply_command({ping, node()}, cache, {:bind_topic_policy, "t", "p"}) end)

    assert result == {cache, {:error, :timeout}}
    assert elapsed_us < 3_000_000, "waited #{div(elapsed_us, 1000)} ms"
    refute_received {_tag, _late_reply}
  end

  test "a bind whose command process crashes answers the crash, and the cache stays as it was" do
    cache = Metadata.new()

    assert {^cache, {:error, {:command_crashed, _reason}}} =
             ReplicatedMetadata.apply_command({1, 2}, cache, {:bind_topic_policy, "t", "p"})
  end

  describe "run_within/2 (the deadline on an operator's command)" do
    test "answers what the function returned, and leaves nothing behind" do
      assert ReplicatedMetadata.run_within(fn -> :answered end, 1_000) == :answered
      refute_received _anything
    end

    test "a function past the deadline is dead by the time the answer is given, and its result never arrives" do
      # The contract, not a regression guard: the kill is asynchronous, and answering before the process
      # is gone would let a result it sends in that window reach the caller's handlers as an unexpected
      # message. That window is a few instructions wide and was never hit in about 12,000 probe runs, so an
      # implementation that skips waiting for the DOWN still passes here almost every time.
      parent = self()

      result =
        ReplicatedMetadata.run_within(
          fn ->
            send(parent, {:running, self()})
            Process.sleep(200)
            :too_late
          end,
          50
        )

      assert result == {:error, :timeout}
      assert_received {:running, pid}
      refute Process.alive?(pid)
      Process.sleep(250)
      refute_received {_tag, :too_late}
      refute_received {:DOWN, _ref, :process, _pid, _reason}
    end

    test "a function that crashes answers the crash" do
      assert {:error, {:command_crashed, {%RuntimeError{message: "boom"}, _stack}}} =
               ReplicatedMetadata.run_within(fn -> raise "boom" end, 1_000)
    end
  end
end
