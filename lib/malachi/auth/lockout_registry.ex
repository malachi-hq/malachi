defmodule Malachi.Auth.LockoutRegistry do
  @moduledoc """
  The pure state of **account lockouts**: failed-auth counters and progressive lockouts, keyed by
  `{username, ip}`. It is the deterministic core replicated by `Malachi.Auth.LockoutMachine` over a
  dedicated `ra` cluster (like `Malachi.Auth.UserRegistry`), so brute-force protection is **cluster-wide**
  (an attacker cannot spread attempts across nodes to dodge the limit) and **survives a restart** (a restart
  cannot reset a lockout): what the old node-local ETS store could not do.

  Progressive lockout after `max_attempts` failures, escalating on each further multiple: base → ×3 → ×9 →
  ×24 → ×72 (capped). Because `apply/3` must be deterministic across replicas, it reads **no** config and
  **no** clock: the config (`max_attempts`, `base_duration_ms`, `progressive`) travels **in the command**
  (the caller reads it once) and the time comes from the ra leader's `system_time` (`now`).
  """

  defstruct attempts: %{}, lockouts: %{}

  @type ip :: String.t()
  @type key :: {String.t(), ip()}
  @type config :: %{max_attempts: pos_integer(), base_duration_ms: pos_integer(), progressive: boolean()}
  @type attempt :: %{count: pos_integer(), first_at: integer(), last_at: integer()}
  @type lockout :: %{locked_until: integer(), count: pos_integer()}
  @type t :: %__MODULE__{attempts: %{key() => attempt()}, lockouts: %{key() => lockout()}}

  @type command ::
          {:failed_attempt, key(), config()}
          | {:successful_auth, key()}
          | {:unlock_user, String.t()}
          | {:unlock_key, key()}
          | {:cleanup, attempt_ttl_ms :: non_neg_integer()}

  @behaviour Malachi.Cluster.MachineVersion

  @doc "An empty registry."
  @spec new() :: t()
  def new, do: %__MODULE__{}

  @doc "Every command shape, mapped to the machine version that introduced it (see `Malachi.Cluster.MachineVersion`)."
  @impl Malachi.Cluster.MachineVersion
  def command_versions do
    %{
      {:failed_attempt, 3} => 0,
      {:successful_auth, 2} => 0,
      {:unlock_user, 2} => 0,
      {:unlock_key, 2} => 0,
      {:cleanup, 2} => 0
    }
  end

  @doc """
  Applies a `command` at time `now` (the ra leader's `system_time`, ms). Returns `{new_state, reply}`.
  Deterministic given `now`: never reads a clock or config itself.
  """
  @spec apply(t(), command(), integer()) :: {t(), term()}
  def apply(%__MODULE__{} = state, {:failed_attempt, key, config}, now) do
    prior = Map.get(state.attempts, key, %{count: 0, first_at: now, last_at: now})
    count = prior.count + 1
    attempts = Map.put(state.attempts, key, %{prior | count: count, last_at: now})
    state = %{state | attempts: attempts}

    if count >= config.max_attempts do
      duration = lockout_duration(count, config)
      locked_until = now + duration
      lockouts = Map.put(state.lockouts, key, %{locked_until: locked_until, count: count})
      {%{state | lockouts: lockouts}, %{count: count, locked: %{duration_ms: duration, locked_until: locked_until}}}
    else
      {state, %{count: count, locked: nil}}
    end
  end

  def apply(%__MODULE__{} = state, {:successful_auth, key}, _now) do
    {clear(state, key), :ok}
  end

  def apply(%__MODULE__{} = state, {:unlock_user, username}, _now) do
    cleared = state.lockouts |> Map.keys() |> Enum.count(fn {u, _ip} -> u == username end)
    state = %{state | attempts: drop_user(state.attempts, username), lockouts: drop_user(state.lockouts, username)}
    {state, {:ok, cleared}}
  end

  def apply(%__MODULE__{} = state, {:unlock_key, key}, _now) do
    {clear(state, key), :ok}
  end

  def apply(%__MODULE__{} = state, {:cleanup, attempt_ttl_ms}, now) do
    lockouts = for {k, l} <- state.lockouts, l.locked_until > now, into: %{}, do: {k, l}
    cutoff = now - attempt_ttl_ms
    attempts = for {k, a} <- state.attempts, a.last_at >= cutoff, into: %{}, do: {k, a}
    {%{state | attempts: attempts, lockouts: lockouts}, :ok}
  end

  # Defensive catch-all for callers outside ra (tests, direct use): an unknown command must not raise. Inside
  # ra, `Malachi.Cluster.MachineVersion` refuses an unknown or not-yet-effective command before it gets here.
  def apply(%__MODULE__{} = state, _unknown_command, _now), do: {state, {:error, :unknown_command}}

  @doc "`:not_locked`, or `{:locked, time_remaining_ms}` when `key` is locked at `now`."
  @spec locked?(t(), key(), integer()) :: :not_locked | {:locked, non_neg_integer()}
  def locked?(%__MODULE__{lockouts: lockouts}, key, now) do
    case Map.get(lockouts, key) do
      %{locked_until: until} when until > now -> {:locked, until - now}
      _absent_or_expired -> :not_locked
    end
  end

  @doc "The number of failed attempts recorded for `key` (0 if none)."
  @spec failed_attempts(t(), key()) :: non_neg_integer()
  def failed_attempts(%__MODULE__{attempts: attempts}, key) do
    case Map.get(attempts, key) do
      %{count: count} -> count
      nil -> 0
    end
  end

  @typedoc "A lockout as a reader is told of it. `locked_at` is `nil` when it is no longer known."
  @type info :: %{
          username: String.t(),
          ip: ip(),
          locked_at: integer() | nil,
          locked_until: integer(),
          time_remaining_ms: pos_integer(),
          attempt_count: pos_integer()
        }

  @doc "Every account currently locked at `now`, as info maps."
  @spec list_locked(t(), integer()) :: [info()]
  def list_locked(%__MODULE__{lockouts: lockouts, attempts: attempts}, now) do
    for {key, lockout} <- lockouts, lockout.locked_until > now, do: info(key, lockout, Map.get(attempts, key), now)
  end

  @doc """
  The lockouts of `username` in force at `now`, from every address or from `ip` alone, in address order, out of a
  `lockouts` map read without the attempts: `locked_at` is `nil` in all of them.
  """
  @spec locked_for(%{key() => lockout()}, String.t(), ip() | :all, integer()) :: [info()]
  def locked_for(lockouts, username, ip, now) do
    lockouts
    |> of_user(username, ip)
    |> Enum.filter(fn {_key, lockout} -> lockout.locked_until > now end)
    |> Enum.sort()
    |> Enum.map(fn {key, lockout} -> info(key, lockout, nil, now) end)
  end

  @doc "The failed attempts recorded for `username`, from every address or from `ip` alone, by address."
  @spec attempts_for(t(), String.t(), ip() | :all) :: %{ip() => attempt()}
  def attempts_for(%__MODULE__{attempts: attempts}, username, ip),
    do: attempts |> of_user(username, ip) |> Map.new(fn {{_username, ip}, attempt} -> {ip, attempt} end)

  defp of_user(map, username, :all), do: Enum.filter(map, fn {{u, _ip}, _value} -> u == username end)
  defp of_user(map, username, ip), do: map |> Map.take([{username, ip}]) |> Enum.to_list()

  defp info({username, ip}, %{locked_until: until, count: count} = lockout, attempt, now) do
    %{
      username: username,
      ip: ip,
      locked_at: locked_at(lockout, attempt),
      locked_until: until,
      time_remaining_ms: until - now,
      attempt_count: count
    }
  end

  @doc """
  When `lockout` was applied: the time of the attempt that earned it, the last one of `attempt`. `nil` when the
  counter is gone, as it is once it has been idle for an hour, or is not the one the lockout was counted
  by, which a counter started again after that is not.
  """
  @spec locked_at(lockout() | info(), attempt() | nil) :: integer() | nil
  def locked_at(%{count: count}, %{count: count, last_at: last_at}), do: last_at
  def locked_at(%{attempt_count: count}, %{count: count, last_at: last_at}), do: last_at
  def locked_at(_lockout, _attempt), do: nil

  # --- internals ---

  defp clear(state, key) do
    %{state | attempts: Map.delete(state.attempts, key), lockouts: Map.delete(state.lockouts, key)}
  end

  defp drop_user(map, username) do
    for {{u, _ip} = k, v} <- map, u != username, into: %{}, do: {k, v}
  end

  # Progressive: the lockout escalates on each multiple of `max_attempts`: base → ×3 → ×9 → ×24 → ×72 (cap).
  defp lockout_duration(count, %{progressive: true, max_attempts: max, base_duration_ms: base}) do
    case div(count, max) do
      1 -> base
      2 -> base * 3
      3 -> base * 9
      4 -> base * 24
      _ -> base * 72
    end
  end

  defp lockout_duration(_count, %{base_duration_ms: base}), do: base
end
