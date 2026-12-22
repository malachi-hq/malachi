defmodule Malachi.Cluster.ReplicaIdentityTest do
  # The process a replication server is, from its announcement to the segment registered with it.
  use ExUnit.Case, async: true

  alias Malachi.Cluster.MachineVersion
  alias Malachi.Cluster.MembershipServer
  alias Malachi.Cluster.ReplicaIdentity
  alias Malachi.Metadata

  doctest Malachi.Cluster.ReplicaIdentity

  @identity <<7::128>>

  defp unique(prefix), do: :"#{prefix}_#{System.unique_integer([:positive])}"

  test "no two are the same" do
    refute ReplicaIdentity.new() == ReplicaIdentity.new()
  end

  test "an announcement reaches the membership server that runs, and the one that starts later" do
    [replica, membership] = [unique(:replica), unique(:membership)]
    assert ReplicaIdentity.announced(replica) == %{}

    # nobody runs under that name yet: the announcement waits on this node
    :ok = ReplicaIdentity.announce(replica, @identity, membership)
    attributes = fn -> ReplicaIdentity.announced(replica) end
    start_supervised!({MembershipServer, name: membership, peers: [], attributes: attributes})
    assert ReplicaIdentity.of(MembershipServer.attributes(membership, membership)) == @identity

    # the replication server restarted
    :ok = ReplicaIdentity.announce(replica, <<8::128>>, membership)
    assert ReplicaIdentity.of(MembershipServer.attributes(membership, membership)) == <<8::128>>
  end

  test "ensure/2 keeps the identity a caller did not state" do
    current = %{ReplicaIdentity.key() => @identity, "rack" => "a"}
    assert ReplicaIdentity.ensure(%{"rack" => "b"}, current) == %{ReplicaIdentity.key() => @identity, "rack" => "b"}
    assert ReplicaIdentity.ensure(%{ReplicaIdentity.key() => <<8::128>>}, current) |> ReplicaIdentity.of() == <<8::128>>
    assert ReplicaIdentity.ensure(%{"rack" => "b"}, %{}) == %{"rack" => "b"}
    assert ReplicaIdentity.of(%{ReplicaIdentity.key() => "short"}) == nil
  end

  describe "a segment registered with one" do
    setup do
      {state, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "events", 4})
      %{state: state, root: root, id: {root, 0}}
    end

    defp older(ctx, format), do: Metadata.register_command(ctx.root, ctx.id, [:a, :b, :c], 0, format)

    defp register(ctx, format \\ :record, opened_by \\ @identity),
      do: Metadata.register_command(ctx.root, ctx.id, [:a, :b, :c], 0, format, opened_by)

    test "is the segment the older shapes register, with the process beside it", ctx do
      for format <- [:record, :batch] do
        {plain, :ok} = Metadata.apply(ctx.state, older(ctx, format), 5)
        assert {^plain, :ok} = Metadata.apply(ctx.state, register(ctx, format, nil), 5)
        {named, :ok} = Metadata.apply(ctx.state, register(ctx, format), 5)
        segment = Metadata.get_segment(named, ctx.id)
        assert segment.opened_by == @identity
        assert Map.delete(segment, :opened_by) == Metadata.get_segment(plain, ctx.id)
      end
    end

    test "is refused for the reasons they are, and for an identity that is not one", ctx do
      {state, :ok} = Metadata.apply(ctx.state, register(ctx), 5)
      open = Metadata.get_segment(state, ctx.id)
      assert Metadata.apply(state, older(ctx, :record), 5) == {state, {:error, :segment_exists}}
      # the wider shape brings the segments the caller did not count on, and only when there is one
      assert Metadata.apply(state, register(ctx), 5) == {state, {:error, {:range_ahead, :segment_exists, [open]}}}
      next = Metadata.register_command(ctx.root, {ctx.root, 1}, [:a], 0, :record, nil)
      assert Metadata.apply(state, next, 5) == {state, {:error, {:range_ahead, :active_segment_exists, [open]}}}
      {sealed, :ok} = Metadata.apply(state, {:seal_segment, ctx.id, 3, 30, 6})
      first = Metadata.get_segment(sealed, ctx.id)
      assert Metadata.apply(sealed, register(ctx), 5) == {sealed, {:error, {:range_ahead, :segment_exists, [first]}}}

      ask = &Metadata.register_command(ctx.root, {ctx.root, 9}, [:a], &1, :record, nil)
      {state, :ok} = Metadata.apply(sealed, Metadata.register_command(ctx.root, {ctx.root, 1}, [:a], 3, :record), 7)
      {state, :ok} = Metadata.apply(state, {:seal_segment, {ctx.root, 1}, 4, 40, 8})
      second = Metadata.get_segment(state, {ctx.root, 1})
      assert {^state, {:error, {:range_ahead, :segment_overlap, [^first, ^second]}}} = Metadata.apply(state, ask.(2), 9)
      # one that ends below where the caller asks to start is one it knows
      assert {^state, {:error, {:range_ahead, :segment_overlap, [^second]}}} = Metadata.apply(state, ask.(5), 9)
      assert Metadata.apply(state, ask.(8), 9) == {state, {:error, :segment_overlap}}
    end

    test "a refusal about the range itself brings no segments", ctx do
      {state, :ok} = Metadata.apply(ctx.state, register(ctx), 5)
      other = Metadata.register_command({"nope", 0}, {{"nope", 0}, 0}, [:a], 0, :record, @identity)
      assert {^state, {:error, reason}} = Metadata.apply(state, other, 5)
      assert is_atom(reason)
    end

    test "a cache learns the segments it lacks, and keeps what it knows better", ctx do
      {open, :ok} = Metadata.apply(ctx.state, register(ctx), 5)
      {sealed, :ok} = Metadata.apply(open, {:seal_segment, ctx.id, 3, 30, 6})
      [active] = Metadata.segments_of_range(open, ctx.root)
      [closed] = Metadata.segments_of_range(sealed, ctx.root)

      assert Metadata.learn_segments(ctx.state, [active]) == open
      assert Metadata.segments_of_range(Metadata.learn_segments(ctx.state, [closed]), ctx.root) == [closed]
      assert Metadata.segments_of_range(Metadata.learn_segments(open, [closed]), ctx.root) == [closed]
      assert Metadata.learn_segments(sealed, [active]) == sealed
      moved = %{active | replica_set: [:z]}
      assert Metadata.learn_segments(open, [moved]) == open
      # the topic is not in this cache
      assert Metadata.learn_segments(Metadata.new(), [active]) == Metadata.new()
      assert Metadata.apply(ctx.state, register(ctx, :avro), 5) == {ctx.state, {:error, {:unknown_format, :avro}}}

      not_one = {:register_segment, ctx.root, ctx.id, [:a], 0, :record, :a}
      assert Metadata.apply(ctx.state, not_one, 5) == {ctx.state, {:error, :invalid_opened_by}}
    end

    test "is routed and fenced by its topic, like them", ctx do
      assert Metadata.routed_range_topics(register(ctx)) == ["events", "events"]
      assert Metadata.command_target_topic(register(ctx)) == "events"
      {migrating, _reply} = Metadata.apply(ctx.state, {:begin_migration, "events"})
      assert Metadata.apply(migrating, register(ctx), 5) == {migrating, {:error, :migrating}}
    end

    test "needs every member on version 18", ctx do
      apply_fun = fn _meta, command, state -> Metadata.apply(state, command, 5) end

      gated =
        &MachineVersion.apply(%{machine_version: &1}, register(ctx), ctx.state, Metadata.command_versions(), apply_fun)

      state = ctx.state
      assert {^state, {:error, {:unsupported_command, {:register_segment, 7}, 18, 17}}} = gated.(17)
      assert {_state, :ok} = gated.(18)
    end

    test "keeps the process while the same replica leads it, and forgets it with another leader", ctx do
      {state, :ok} = Metadata.apply(ctx.state, register(ctx), 5)
      {state, :ok} = Metadata.apply(state, {:set_segment_replicas, ctx.id, [:a, :d, :c]})
      assert Metadata.get_segment(state, ctx.id).opened_by == @identity

      {state, :ok} = Metadata.apply(state, {:set_segment_replicas, ctx.id, [:d, :a, :c]})
      {state, :ok} = Metadata.apply(state, {:set_segment_replicas, ctx.id, [:a, :d, :c]})
      refute Map.has_key?(Metadata.get_segment(state, ctx.id), :opened_by)
    end
  end
end
