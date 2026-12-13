defmodule Malachi.Cluster.LeaseWork do
  @moduledoc """
  Marks, per node, the work done under the rebalancing lease that no store fences: a rebalance commit
  (`Malachi.Cluster.RebalanceCoordinator`) and a vnode split or its reconcile
  (`Malachi.Cluster.SplitCoordinator`). Their joins, leaves and topic migrations are plain ra commands, so
  one sent just before the work stops can still be appended for a while after it
  (`Malachi.Cluster.Rebalance.request_tail_ms/0`). Until the lease expires, nobody else can hold it, and
  that expiry is the only cover such a tail has.

  `Malachi.Cluster.LeaseHolder` hands the lease back early when its supervisor shuts it down, so the next
  holder need not wait for expiry. Releasing it while a tail can still land would let another node act at
  once, and two nodes would change the same vnodes. So the release asks `release_allowed?/1` first: it
  answers `true` only when no work is running and the last one ended at least a tail ago.

  Shutdown stops the coordinators before the holder, and they do not trap exits, so a coordinator killed
  in the middle of `run/2` never runs its `after`. Its count stays up and blocks the release, leaving the
  lease to expire as it would without an early release. That is the point: a coordinator cut short is the
  case whose tail is still live.

  Every run dates its end, even one that sent nothing: a reconcile with no split pending, or work refused
  because the lease is not held. One such run follows every start of `Malachi.Cluster.SplitCoordinator`
  and every acquisition of the lease, so a node stopped within the tail of either keeps the lease until it
  expires, as it did before the early release.

  What this covers is the release on shutdown only. Work that keeps running after its holder failed to
  renew stops on its own, at the renew deadline it reads before every request it sends
  (`Malachi.Cluster.LeaseHolder.lease_deadline/1`): a rebalance (`Malachi.Cluster.Rebalance`) and a vnode
  split or its reconcile (`Malachi.Cluster.ReplicatedDSRSM.split_vnode/5`). What stays open there is the
  same tail: a request sent before the deadline that lands after it, covered only by the margin between
  the lease's duration and its renew deadline. For a split, such a late request can overwrite a topic the
  next holder already moved with an older copy, which is why a split never rolls back once that margin
  could be needed.

  The marker is an `:atomics` of two slots, its reference kept in `:persistent_term`: how many runs are in
  flight, and when the last one ended (`System.monotonic_time/1`, in milliseconds). Only
  `Malachi.Application` calls `init/1`, once per start of the sharded control plane, before the
  coordinators and the holder start. Without a marker, `run/2` only runs the function, and
  `release_allowed?/1` answers `false`: a holder that cannot tell whether lease work may still land leaves
  the lease to expire, so a marker that was never created can only slow a failover down, never make a
  release unsafe. Tests pass their own reference (`:ref`) or key (`:key`), so they never share the node's.
  """

  alias Malachi.Cluster.Rebalance

  @key {__MODULE__, :ref}
  @in_flight 1
  @ended_at 2

  @typedoc "Where the marker lives: `:ref` (an `:atomics` reference) or `:key` (its `:persistent_term` key)."
  @type option :: {:ref, :atomics.atomics_ref()} | {:key, term()}

  @doc """
  Creates the marker under `:key` (default the node's) and answers its reference, as if the last run had
  ended a tail ago: nothing is in flight, and a release may go ahead at once.

  A marker that already exists keeps its reference (writing a new one to `:persistent_term` costs a global
  scan) but is reset: no run in flight, and the last one ended now. A previous start of the application
  in this VM may have been stopped with a run cut short, whose count would otherwise block every release
  for the life of the VM, while its tail is covered by dating the end now.
  """
  @spec init([option()]) :: :atomics.atomics_ref()
  def init(opts \\ []) do
    key = Keyword.get(opts, :key, @key)
    now = now_ms()

    case :persistent_term.get(key, nil) do
      nil ->
        ref = :atomics.new(2, signed: true)
        :atomics.put(ref, @ended_at, now - Rebalance.request_tail_ms())
        :persistent_term.put(key, ref)
        ref

      ref ->
        :atomics.put(ref, @in_flight, 0)
        :atomics.put(ref, @ended_at, now)
        ref
    end
  end

  @doc """
  Runs `fun` as work under the lease and answers what it answers. The count goes up before `fun` runs
  (so before `fun` reads the lease), and when `fun` returns, raises, throws or exits, the end is dated
  and then the count goes down, in that order. Without a marker, just runs `fun`.
  """
  @spec run((-> result), [option()]) :: result when result: term()
  def run(fun, opts \\ []) do
    case ref(opts) do
      nil ->
        fun.()

      ref ->
        :atomics.add(ref, @in_flight, 1)

        try do
          fun.()
        after
          :atomics.put(ref, @ended_at, now_ms())
          :atomics.sub(ref, @in_flight, 1)
        end
    end
  end

  @doc """
  Whether the lease may be handed back now: no run in flight and the last one ended at least
  `Malachi.Cluster.Rebalance.request_tail_ms/0` ago. `false` without a marker: what is not known to be
  over is taken as still running.
  """
  @spec release_allowed?([option()]) :: boolean()
  def release_allowed?(opts \\ []) do
    case ref(opts) do
      nil ->
        false

      ref ->
        release_allowed?(
          :atomics.get(ref, @in_flight),
          :atomics.get(ref, @ended_at),
          now_ms(),
          Rebalance.request_tail_ms()
        )
    end
  end

  @doc """
  The rule `release_allowed?/1` applies, over its four readings: nothing in flight (a count that is not
  zero, whatever its sign, is busy) and at least `tail_ms` since the last run ended.

  ## Examples

      iex> Malachi.Cluster.LeaseWork.release_allowed?(0, 0, 10_000, 10_000)
      true

      iex> Malachi.Cluster.LeaseWork.release_allowed?(0, 1, 10_000, 10_000)
      false

      iex> Malachi.Cluster.LeaseWork.release_allowed?(1, 0, 60_000, 10_000)
      false
  """
  @spec release_allowed?(integer(), integer(), integer(), non_neg_integer()) :: boolean()
  def release_allowed?(in_flight, ended_at, now, tail_ms), do: in_flight == 0 and now - ended_at >= tail_ms

  defp ref(opts) do
    case Keyword.fetch(opts, :ref) do
      {:ok, ref} -> ref
      :error -> :persistent_term.get(Keyword.get(opts, :key, @key), nil)
    end
  end

  defp now_ms, do: System.monotonic_time(:millisecond)
end
