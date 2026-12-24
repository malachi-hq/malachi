defmodule Malachi.Cluster.ClusterFlags do
  @moduledoc """
  The pure state of the cluster's **feature flags**: the set of features an operator has switched on,
  replicated by `Malachi.Cluster.ClusterFlagsMachine` over a dedicated `ra` cluster, exactly as
  `Malachi.Cluster.Ring` sits behind `RingMachine` and `Malachi.Cluster.Lease` behind `LeaseMachine`.

  A flag is the operator's commitment that a format-changing or protocol-changing feature may start
  being used. It exists because finishing a rolling upgrade and committing to the new behaviour are two
  different moments: while every node runs the new build but no flag is on, rolling the build back is
  still free.

  ## A set that only grows

  There is no command to take a flag out of the set. Once a feature is on, peers and on-disk data may already
  be in the new shape, and going back is a migration, not a toggle. Being grow-only is what makes two other
  things safe and simple:

    * the local cache each node keeps may lag without any risk, because the worst a node that has not
      noticed yet can do is keep using the old behaviour, which every node still understands;
    * a node whose build lacks an enabled flag's capability can refuse to start on that alone, since the
      answer cannot change back while it is down.

  ## A pause

  An operator can pause a flag: it stays in the set, with everything above still true of it, and the feature
  stops being used for new work. For the batch storage format that means the next segments are opened in the
  record format. What was already written in the new shape stays, and so does the rollback floor. Whether a
  flag has anything to pause is the caller's to know (`Malachi.Flags`), for the reason the next section gives.

  A pause makes the order of commands matter, so the commands that move a flag between on and paused carry the
  state their caller saw and are refused when it moved: an operator who resumes a flag never undoes a pause
  ordered after they looked.

  ## Why the machine does not validate the name

  `apply/2` accepts any atom. Checking the name against a compile-time registry here would look
  tighter and would be a determinism bug: two members can sit at the same effective machine version on
  two different releases whose registries differ, and they would then disagree about whether the same
  command is valid, which is exactly the divergence the machine version exists to prevent. The name is
  validated by the caller, next to the capability check that actually gates the flip
  (`Malachi.Cluster.ClusterFlagsServer.enable/4`).

  ## Why this store and not the metadata

  `Malachi.Metadata` is sharded one Raft group per vnode, so a flag written there would be a per-vnode
  fact with no single source of truth, and the sharded write path routes by topic, which a command that
  names no topic cannot do. The ring store is not an option either: it is only formed on a clustered
  node, and a single-node deployment still has to be able to turn a format-changing feature on.
  """

  # A set held as a map of `flag => true`, the same shape `Malachi.Metadata` holds its migration fence
  # in. A plain map keeps the replicated state a canonical term with nothing opaque in it, which is what
  # a Raft log and its snapshots want. A paused flag holds `:paused` instead of `true`, rather than sitting
  # in a field of its own: a snapshot an older release took would lack the field, and a member restored
  # from it would hold another term than one that replayed the log.
  defstruct enabled: %{}

  @typedoc "The flags an operator has switched on, and which of them are paused."
  @type t :: %__MODULE__{enabled: %{optional(flag()) => true | :paused}}

  @typedoc "Where a flag stands."
  @type state :: :off | :on | :paused

  @typedoc "A flag, named after the capability every node must advertise for it (`Malachi.Cluster.Capabilities`)."
  @type flag :: atom()

  @typedoc """
    * `{:enable_flag, flag}` switches `flag` on, whatever its state, except that it leaves a paused one paused.
      Idempotent.
    * `{:enable_flag, flag, expected}` switches it on, or resumes it, if it is in the state `expected`.
    * `{:pause_flag, flag, expected}` pauses it, if it is in the state `expected` and that is not `:off`.

  There is deliberately no command that takes a flag out of the set.
  """
  @type command :: {:enable_flag, flag()} | {:enable_flag, flag(), state()} | {:pause_flag, flag(), state()}

  @typedoc """
  `:ok` when the flag is now in the state the command asks for; `{:error, :flag_changed}` when it was not in the
  state the caller expected; `{:error, :flag_not_enabled}` for a pause of a flag that is off; or
  `{:error, :invalid_flag}` for a command whose flag is not an atom.

  The last one is why there is a reply type at all. `Malachi.Cluster.MachineVersion`'s table is keyed
  by a command's **shape**, its tag and arity, which cannot tell `{:enable_flag, :batch_format}` from
  `{:enable_flag, "batch_format"}`. A clause that only accepted the atom would let the binary through
  admission and then raise here, on every replica, on every replay of the log, which is the exact
  failure that module's own documentation gives as the reason the gate exists.
  """
  @type reply :: :ok | {:error, :invalid_flag | :flag_changed | :flag_not_enabled}

  @behaviour Malachi.Cluster.MachineVersion

  @doc "A store with no flag switched on (the state every cluster starts in)."
  @spec new() :: t()
  def new, do: %__MODULE__{}

  @doc "Every command shape, mapped to the machine version that introduced it (see `Malachi.Cluster.MachineVersion`)."
  @impl Malachi.Cluster.MachineVersion
  def command_versions, do: %{{:enable_flag, 2} => 2, {:enable_flag, 3} => 19, {:pause_flag, 3} => 19}

  @doc """
  Applies a `command`, returning `{new_state, reply}`. Deterministic: no clock, no randomness, no node
  identity, so every replica reaches the same state from the same log.

  `{:enable_flag, flag}` always answers `:ok`, whether or not the flag was already in the set. An operator who
  re-runs the command, and a coordinator retrying after a timeout it never saw the answer to, both get
  the same answer as the first caller.

  A flag that is not an atom is refused with the state untouched. Nothing this repository writes produces
  one, because `Malachi.Cluster.ClusterFlagsServer` resolves the operator's text to a known atom before
  submitting, but refusing is the only safe answer available: raising here would take down every replica
  and keep doing it on every replay, since the log is never truncated.
  """
  @spec apply(t(), command()) :: {t(), reply()}
  def apply(%__MODULE__{} = state, {:enable_flag, flag}) when is_atom(flag) do
    {%{state | enabled: Map.put_new(state.enabled, flag, true)}, :ok}
  end

  def apply(%__MODULE__{} = state, {:enable_flag, _not_an_atom}), do: {state, {:error, :invalid_flag}}

  def apply(%__MODULE__{} = state, {tag, flag, _expected})
      when tag in [:enable_flag, :pause_flag] and not is_atom(flag),
      do: {state, {:error, :invalid_flag}}

  def apply(%__MODULE__{} = state, {tag, flag, expected}) when tag in [:enable_flag, :pause_flag] do
    case {tag, state(state, flag)} do
      {_tag, actual} when actual != expected -> {state, {:error, :flag_changed}}
      {:pause_flag, :off} -> {state, {:error, :flag_not_enabled}}
      {:pause_flag, _on_or_paused} -> {%{state | enabled: Map.put(state.enabled, flag, :paused)}, :ok}
      {:enable_flag, _any} -> {%{state | enabled: Map.put(state.enabled, flag, true)}, :ok}
    end
  end

  @doc "Where `flag` stands."
  @spec state(t(), flag()) :: state()
  def state(%__MODULE__{} = state, flag) do
    case Map.fetch(state.enabled, flag) do
      {:ok, :paused} -> :paused
      {:ok, true} -> :on
      :error -> :off
    end
  end

  @doc "Whether `flag` was switched on, paused since or not."
  @spec enabled?(t(), flag()) :: boolean()
  def enabled?(%__MODULE__{} = state, flag), do: Map.has_key?(state.enabled, flag)

  @doc "Every switched-on flag, the paused ones included, sorted, so two reads of the same state compare equal."
  @spec enabled(t()) :: [flag()]
  def enabled(%__MODULE__{} = state), do: state.enabled |> Map.keys() |> Enum.sort()

  @doc "Every paused flag, sorted: a subset of `enabled/1`."
  @spec paused(t()) :: [flag()]
  def paused(%__MODULE__{} = state), do: Enum.sort(for {flag, :paused} <- state.enabled, do: flag)
end
