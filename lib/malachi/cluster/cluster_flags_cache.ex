defmodule Malachi.Cluster.ClusterFlagsCache do
  @moduledoc """
  This node's local view of the cluster's feature flags: the read every feature on a hot path uses, the
  step that adopts a newly enabled flag, and the gate that stops a node which cannot honour one.

  ## Why a cache at all

  A produce or a replication append cannot ask Raft whether a flag is on. So the flags live in
  `:persistent_term`, which is read without copying and is the primitive this repo already uses for
  cluster state that is read constantly and written almost never (`Malachi.Consumer.CoordinatorRouter`).

  ## Why a lagging cache is safe

  Because a flag only ever goes from off to on here (a pause, below, is not off), and it only goes on
  once **every** node advertises the capability it names. The first half of that is enforced by
  `adopt/2`, which merges rather than replaces: the replicated set only grows, but a read of a lagging
  local replica can still answer with fewer flags than a previous read did. A node that has not yet
  noticed a flip keeps to the old behaviour, which every node in the cluster still understands, and a
  node that has noticed it produces the new behaviour, which every node can already handle. Neither
  direction can surprise a peer. That is the whole argument for refreshing on a 30 second tick instead
  of reading Raft per batch, and it is why `Malachi.Cluster.ClusterFlags` has no command to switch a
  flag off.

  ## Enabled and active

  `enabled?/1` says the cluster committed to a feature: what a peer may send, what a build must support to
  start. `active?/1` says new work should use it: enabled and not paused. A pause can lag here too, in both
  directions, and only decides what this node starts next, which every node handles either way. It does not go
  back once seen: a local read that would change a pause already published is confirmed by a consistent one first,
  since this node's replica may be behind the read that published it.

  ## Why the write is conditional

  `:persistent_term.put/2` triggers a global garbage-collection scan of every process in the VM. Writing
  on every tick would make each node pay that twice a minute, forever, to store a value that changes
  once per release. `refresh/1` writes only when the value actually changed.

  ## Order of adoption

  A flag's local side effect runs **before** the flag is published to the cache. The batch format raises the
  data-directory format marker when its flag flips, and the marker has to be up before the first byte of
  the new format is written; publishing first would leave a window where this node believes the feature
  is on and its own directory still says otherwise. A side effect that answers an error is logged, its flag
  is not published, and the next tick tries again; the other flags are published as usual. One that raises
  takes the reconciler down with nothing published, which is for a bug, not for a full disk.

  ## The gate

  A flag this node's build does not advertise cannot be honoured, and the flag will never be switched
  off. Serving anyway means writing data the cluster expects to be in another shape. So the node refuses
  to run, through `Malachi.StartupRefusal`, with the same exit status 78 an unreadable data directory
  uses. In practice this can only be reached by a node restarting on an older build after the flip, since
  the flip itself required every node to advertise the capability.

  A store that cannot be read yet (not formed, no quorum, this node still joining) never refuses and
  never publishes: there is no answer, and treating a failure to ask as an answer of no is the mistake
  the durable ring boot exists to avoid. What a node does in the meantime is carry on with the old
  behaviour, which every node in the cluster still understands, and try again on the next tick. It does
  not refuse to start, and it does not hold itself out of rotation: either would deadlock the one case
  this whole release exists for, because the flag store cannot reach a quorum until enough nodes run a
  build that has its machine module, so the first node of a rolling upgrade would be waiting for a
  cluster that is waiting for it. `read?/0` says which state a node is in, for the feature that will
  need to act on it.
  """

  require Logger

  alias Malachi.Cluster.Capabilities
  alias Malachi.Cluster.ClusterFlags
  alias Malachi.I18n
  alias Malachi.StartupRefusal

  @key {__MODULE__, :flags}

  # Never published, so it tells "this node has not read the store yet" apart from "the store answered
  # and no flag is on". The first read has to be consistent, and after that the local replica is enough.
  @unread :unread

  @doc """
  Whether `flag` is switched on, as far as this node has seen. The hot-path read: a `:persistent_term`
  lookup and a list membership test over a list that is almost always empty.
  """
  @spec enabled?(ClusterFlags.flag()) :: boolean()
  def enabled?(flag), do: flag in enabled()

  @doc "Whether new work should use the feature of `flag`: this node has seen it switched on, and not paused."
  @spec active?(ClusterFlags.flag()) :: boolean()
  def active?(flag) do
    case published() do
      :unread -> false
      {enabled, paused} -> flag in enabled and flag not in paused
    end
  end

  @doc """
  Whether this node has read the flag store at least once, as opposed to having read it and found
  nothing: `enabled/0` answers `[]` for both, and the difference matters to anything that would hold a
  node back until it knows.

  **Nothing gates on this yet, deliberately.** Readiness does not, because the flag store cannot reach a
  quorum until enough nodes run a build that has its machine module, and a StatefulSet rolling update
  will not start the second pod until the first is Ready: gating readiness on the flags would stall the
  rollout of the very release that introduces them. Nor does it need to yet, since this release's
  capability registry is empty, so no flag can be enabled at all.

  It exists for the first feature that ships a capability (#202), which will run with the store already
  formed cluster-wide and no bootstrap left to deadlock. That is the same shape as
  `Malachi.Storage.FormatMarker.raise_to/3`: the hook lands with the mechanism, wired by the feature that
  needs it.
  """
  @spec read?() :: boolean()
  def read?, do: published() != @unread

  @doc "Every flag this node has seen switched on, paused or not, sorted. `[]` before the store has been read."
  @spec enabled() :: [ClusterFlags.flag()]
  def enabled do
    case published() do
      @unread -> []
      {enabled, _paused} -> enabled
    end
  end

  @doc "Every flag this node has seen paused, sorted: a subset of `enabled/0`."
  @spec paused() :: [ClusterFlags.flag()]
  def paused do
    case published() do
      @unread -> []
      {_enabled, paused} -> paused
    end
  end

  defp published, do: :persistent_term.get(@key, @unread)

  @doc """
  One pass over the flag store: read, refuse if this build cannot honour what is on, adopt what is new,
  and publish.

  Called from the flag store's reconciler tick, so it runs on every node in every mode, at boot and for
  as long as the node lives.

  Options, all seams so the pass is testable without a cluster or a live VM to halt:

    * `:read` (required) - `(mode -> {:ok, ClusterFlags.t()} | {:error, reason})`, normally
      `Malachi.Cluster.ClusterFlagsServer.read/3` bound to this node's member;
    * `:mode` - how to read (default: consistent until this node has read the store once, local from then on);
    * `:advertised` - what this build can honour (default `Capabilities.advertised/0`);
    * `:adopt` - `(flag -> :ok | {:error, reason})`, the local side effect of a newly enabled flag (default none);
    * `:halt_fun` - how a refusal stops the node (default `System.halt/1`).
  """
  @spec refresh(keyword()) :: :ok
  def refresh(opts) do
    read = Keyword.fetch!(opts, :read)
    mode = Keyword.get_lazy(opts, :mode, &mode/0)

    with {:ok, %ClusterFlags{} = flags} <- read.(mode),
         {:ok, %ClusterFlags{} = flags} <- confirm_pauses(flags, mode, read) do
      adopt(flags, opts)
    else
      # Not formed, no quorum, or this node is still joining: no answer is not an answer, so nothing is
      # published and nothing is refused. The tick is the only reader and it simply tries again; what a
      # node has or has not read is observable through `read?/0`.
      {:error, _unreadable} ->
        :ok
    end
  end

  @doc """
  Applies flags this node has already read: refuse if this build cannot honour one, adopt what is new,
  publish.

  Split from `refresh/1` so a caller that has already read the store applies what it read without a
  second round trip through Raft.
  """
  @spec adopt(ClusterFlags.t(), keyword()) :: :ok
  def adopt(%ClusterFlags{} = flags, opts \\ []) do
    # Merged with what is already published, never replaced by it. A `:local` read comes from this
    # node's own replica, which can be behind the leader the first, consistent read went to, so taking
    # the newer answer at face value would turn an enabled flag off here. The replicated set only ever
    # grows, so the local view of it must only ever grow too: that is the property everything else
    # rests on, and this is where it is enforced rather than assumed.
    enabled = Enum.sort(Enum.uniq(ClusterFlags.enabled(flags) ++ enabled()))
    apply_flags(enabled, paused_among(enabled, flags), opts)
  end

  # The replica of this node can be behind the read that published a pause, or a resume, so what it says of a flag
  # already published is only taken to change that once the leader says so too.
  defp confirm_pauses(flags, :consistent, _read), do: {:ok, flags}

  defp confirm_pauses(flags, :local, read),
    do: if(paused_among(enabled(), flags) == paused(), do: {:ok, flags}, else: read.(:consistent))

  # Taken from the read, which is where a resume shows. A flag the read has not reached at all keeps what is
  # published: a replica that far behind says nothing about its pause.
  defp paused_among(enabled, flags) do
    Enum.filter(enabled, fn flag ->
      case ClusterFlags.state(flags, flag) do
        :off -> flag in paused()
        state -> state == :paused
      end
    end)
  end

  @doc false
  # Publishes `enabled` and which of them are `paused`, and only when that differs from what is already
  # there, answering which of the two happened. Public (and documented false) so the conditional write
  # can be asserted directly: a persistent_term write is invisible from outside, and writing on every
  # tick is a regression no behavioural test would catch.
  @spec put([ClusterFlags.flag()], [ClusterFlags.flag()]) :: :published | :unchanged
  def put(enabled, paused \\ []) do
    if published() == {enabled, paused} do
      :unchanged
    else
      :persistent_term.put(@key, {enabled, paused})
      :published
    end
  end

  @doc false
  # Drops the published value, so the next refresh reads consistently again. For tests, which share one
  # VM and therefore one persistent_term table across cases.
  @spec forget() :: :ok
  def forget do
    _ = :persistent_term.erase(@key)
    :ok
  end

  defp mode, do: if(read?(), do: :local, else: :consistent)

  defp apply_flags(enabled, paused, opts) do
    advertised = Keyword.get(opts, :advertised, Capabilities.advertised())

    case Enum.reject(enabled, &(&1 in advertised)) do
      [] -> adopt_and_publish(enabled, paused, opts)
      missing -> refuse(missing, advertised, Keyword.get(opts, :halt_fun, &System.halt/1))
    end
  end

  # The side effect first, the publication second: a flag is only true here once this node has actually
  # done what the flag means locally.
  defp adopt_and_publish(enabled, paused, opts) do
    adopt = Keyword.get(opts, :adopt, fn _flag -> :ok end)
    withheld = Enum.reject(enabled -- enabled(), &adopted?(&1, adopt))

    _ = put(enabled -- withheld, paused -- withheld)
    :ok
  end

  defp adopted?(flag, adopt) do
    case adopt.(flag) do
      :ok ->
        Logger.info(I18n.t(:cluster_flag_adopted, flag: flag))
        true

      {:error, reason} ->
        Logger.error(I18n.t(:cluster_flag_adoption_failed, flag: flag, reason: inspect(reason)))
        false
    end
  end

  defp refuse(missing, advertised, halt_fun) do
    detail =
      I18n.t(:cluster_flag_missing_capability,
        flags: Enum.map_join(missing, ", ", &to_string/1),
        capabilities: inspect(advertised)
      )

    StartupRefusal.refuse!(detail, halt_fun)
  end
end
