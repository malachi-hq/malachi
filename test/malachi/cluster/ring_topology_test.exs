defmodule Malachi.Cluster.RingTopologyTest do
  use ExUnit.Case, async: true

  import Malachi.Test.RingFixtures, only: [ring: 1, topology: 2]

  alias Malachi.Cluster.HashRing
  alias Malachi.Cluster.RingTopology, as: Topo

  # A topology as a release before the marks wrote it: a struct without the `formed_vnodes` key at all.
  defp without_marks(topology), do: Map.delete(topology, :formed_vnodes)

  describe "seeds" do
    test "seeds/1 maps each vnode to its seed, skipping an empty one" do
      topo = %Topo{version: 0, ring: ring(v0: 0), placements: %{v0: [:a@h, :b@h], v1: []}}
      assert Topo.seeds(topo) == %{v0: [:a@h, :b@h]}
    end

    test "seed_nodes/2 is a vnode's seed, empty when it has none" do
      topo = %Topo{version: 0, ring: ring(v0: 0), placements: %{v0: [:a@h]}}
      assert Topo.seed_nodes(topo, :v0) == [:a@h]
      assert Topo.seed_nodes(topo, :v9) == []
    end
  end

  describe "formed marks" do
    test "a new topology marks nothing" do
      t0 = Topo.new(ring(v0: 0), %{v0: [:a]})
      refute Topo.formed?(t0, :v0)
      assert Topo.formed(t0) == MapSet.new()
    end

    test "mark_formed/2 marks at the next version and keeps everything else, a pending split included" do
      t0 = Topo.begin_split(Topo.new(ring(v0: 0), %{v0: [:a]}), :v1, 100, [:a])
      t1 = Topo.mark_formed(t0, [:v0])

      assert t1.version == t0.version + 1
      assert Topo.formed?(t1, :v0)
      refute Topo.formed?(t1, :v1)
      assert t1.pending == t0.pending
      assert t1.ring == t0.ring and t1.placements == t0.placements
      assert Topo.formed(Topo.mark_formed(t1, [:v0])) == MapSet.new([:v0])
    end

    test "advance/4, begin_split/4 and clear_pending/1 keep the marks, and advance/4 adds the new vnode" do
      marked = Topo.mark_formed(Topo.new(ring(v0: 0), %{v0: [:a]}), [:v0])

      pending = Topo.begin_split(marked, :v1, 100, [:b])
      assert Topo.formed(pending) == MapSet.new([:v0])
      assert Topo.formed(Topo.clear_pending(pending)) == MapSet.new([:v0])
      assert Topo.formed(Topo.advance(pending, ring(v0: 0, v1: 100), %{v0: [:a], v1: [:b]})) == MapSet.new([:v0])

      grown = Topo.advance(pending, ring(v0: 0, v1: 100), %{v0: [:a], v1: [:b]}, [:v1])
      assert Topo.formed(grown) == MapSet.new([:v0, :v1])
      assert grown.version == pending.version + 1
    end

    test "a topology written before the marks marks every vnode on its ring, and every writer keeps that" do
      old = without_marks(topology([v0: 0, v1: 100], []))
      refute Map.has_key?(old, :formed_vnodes)
      all = MapSet.new([:v0, :v1])

      assert Topo.formed?(old, :v0) and Topo.formed?(old, :v1)
      assert Topo.formed(old) == all
      assert Topo.formed(Topo.mark_formed(old, [:v0])) == all
      assert Topo.formed(Topo.begin_split(old, :v2, 500, [:a])) == all
      assert Topo.formed(Topo.clear_pending(old)) == all
      # a split completed over an old ring marks the vnode it formed as well
      grown = Topo.advance(old, ring(v0: 0, v1: 100, v2: 500), %{v0: [:a], v1: [:a], v2: [:a]}, [:v2])
      assert Topo.formed(grown) == MapSet.new([:v0, :v1, :v2])
      assert Topo.vnode_placement(old) == [{:v0, 0, [node()]}, {:v1, 100, [node()]}]
    end

    test "a topology whose field is nil, as this release builds one, marks nothing" do
      fresh = Topo.new(ring(v0: 0), %{v0: [:a]})
      assert Map.fetch!(fresh, :formed_vnodes) == nil
      refute Topo.formed?(fresh, :v0)
    end

    test "an old topology with no ring marks nothing" do
      refute Topo.formed?(without_marks(%Topo{}), :v0)
    end

    test "the marks ride gossip: merge/2 keeps the marks of the higher version" do
      base = Topo.new(ring(v0: 0), %{v0: [:a]})
      marked = Topo.mark_formed(base, [:v0])
      assert Topo.merge(base, marked) == marked
      assert Topo.merge(marked, base) == marked
      # a same-version clash that differs only by its marks still converges in either order
      clash = %{base | version: marked.version}
      assert Topo.merge(clash, marked) == Topo.merge(marked, clash)
    end
  end

  test "new/2 starts at version 0; advance/3 bumps the version monotonically" do
    t0 = Topo.new(ring(v0: 0), %{v0: [:a]})
    assert t0.version == 0

    t1 = Topo.advance(t0, ring(v0: 0, v1: 100), %{v0: [:a], v1: [:b]})
    assert t1.version == 1
    assert t1.ring |> HashRing.vnode_ids() |> Enum.sort() == [:v0, :v1]
    assert t1.placements == %{v0: [:a], v1: [:b]}
  end

  describe "pending-split intent" do
    test "new/2 and advance/3 leave no split pending" do
      t0 = Topo.new(ring(v0: 0), %{v0: [:a]})
      assert t0.pending == nil

      t1 = Topo.advance(t0, ring(v0: 0, v1: 100), %{v0: [:a], v1: [:b]})
      assert t1.pending == nil
    end

    test "begin_split/4 records the intent at the next version without moving the ring" do
      t0 = Topo.new(ring(v0: 0), %{v0: [:a]})
      t1 = Topo.begin_split(t0, :v1, 100, [:a, :b])

      assert t1.version == 1
      assert t1.pending == %{new_vnode: :v1, token: 100, nodes: [:a, :b]}
      # the ring still routes by the pre-split placement: only v0 exists until the split completes
      assert t1.ring == t0.ring
      assert t1.placements == t0.placements
    end

    test "advance/3 completes a pending split: ring moves forward and the intent clears" do
      pending = Topo.begin_split(Topo.new(ring(v0: 0), %{v0: [:a]}), :v1, 100, [:a])
      done = Topo.advance(pending, ring(v0: 0, v1: 100), %{v0: [:a], v1: [:a]})

      assert done.version == 2
      assert done.pending == nil
      assert done.ring |> HashRing.vnode_ids() |> Enum.sort() == [:v0, :v1]
    end

    test "clear_pending/1 aborts a pending split: intent clears but the ring is untouched" do
      pending = Topo.begin_split(Topo.new(ring(v0: 0), %{v0: [:a]}), :v1, 100, [:a])
      aborted = Topo.clear_pending(pending)

      assert aborted.version == 2
      assert aborted.pending == nil
      assert aborted.ring == pending.ring
      assert aborted.placements == pending.placements
    end

    test "the intent rides gossip: merge/2 carries the pending of the higher version" do
      base = Topo.new(ring(v0: 0), %{v0: [:a]})
      pending = Topo.begin_split(base, :v1, 100, [:a])

      # a node that only saw the older (v0, no-pending) topology converges onto the pending one
      assert Topo.merge(base, pending) == pending
      assert Topo.merge(pending, base) == pending
    end
  end

  describe "merge/2 (CRDT join)" do
    test "keeps the higher version, regardless of argument order" do
      a = topology([v0: 0], version: 1, placements: %{v0: [:a]})
      b = topology([v0: 0, v1: 100], version: 2, placements: %{v0: [:a], v1: [:b]})
      assert Topo.merge(a, b) == b
      assert Topo.merge(b, a) == b
    end

    test "is idempotent" do
      a = topology([v0: 0], version: 3, placements: %{v0: [:a]})
      assert Topo.merge(a, a) == a
    end

    test "is commutative, including on a same-version clash (deterministic tiebreak)" do
      a = topology([v0: 0], version: 5, placements: %{v0: [:a]})
      b = topology([v0: 0, v1: 100], version: 5, placements: %{v0: [:a], v1: [:b]})
      assert Topo.merge(a, b) == Topo.merge(b, a)
    end

    test "is associative" do
      a = topology([v0: 0], version: 1, placements: %{v0: [:a]})
      b = topology([v0: 0], version: 2, placements: %{v0: [:b]})
      c = topology([v0: 0], version: 3, placements: %{v0: [:c]})
      assert Topo.merge(Topo.merge(a, b), c) == Topo.merge(a, Topo.merge(b, c))
    end

    test "converges to the latest version regardless of gossip order" do
      observations = for v <- [2, 0, 3, 1], do: topology([v0: 0], version: v, placements: %{v0: [:"n#{v}"]})
      latest = Enum.find(observations, &(&1.version == 3))

      assert Enum.reduce(observations, &Topo.merge/2) == latest
      assert Enum.reduce(Enum.reverse(observations), &Topo.merge/2) == latest
    end
  end
end
