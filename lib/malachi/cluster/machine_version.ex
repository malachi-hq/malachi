defmodule Malachi.Cluster.MachineVersion do
  @moduledoc """
  The one versioning rule shared by every control-plane `ra` state machine: metadata, lease, ring,
  users, lockouts, ACLs, cluster flags and storage policies.

  ## Why a command needs a version

  A Raft group whose members run different code applies the same log with different `apply/3`
  functions. A command that a newer member understands and an older one skips leaves the replicas
  holding different states with no error anywhere. `ra` solves the transport half of this: every
  machine declares `version/0`, and under the `all` upgrade strategy (set explicitly in
  `config/config.exs`) a group only switches to version N once **every** member supports N. The
  switch is a `noop` entry in the log, applied as `{:machine_version, from, to}`, and from then on
  `meta.machine_version` in `apply/3` is N on every replica, including on a replay after a restart
  (the effective version rises at the same log index each time). A member whose code is below the
  effective version stops applying entries until it restarts on newer code: fail-stop, never
  divergence.

  This module is the other half: `apply/5` refuses a command whose tag was introduced **above** the
  effective version, and a tag it does not know at all, with the state unchanged and no effects.
  Because the decision reads only `meta.machine_version`, which is replicated, every member reaches
  the same refusal. Nothing node-local takes part: not `version/0`, not the pin, not membership.

  ## The rule for a new command

  A command introduced by a release goes into its module's `c:command_versions/0` table at
  `code_version() + 1`, and `@code_version` below rises in the same change. Giving an existing command
  another field is a new command by this rule: the table is keyed by shape, so the wider tuple is its
  own entry at the new version, and older members refuse it instead of raising on it or skipping it. With `all`, the command is
  then refused identically on every member until the last one runs and advertises the new version.
  Existing commands stay at the version they were introduced at forever: nothing takes a release
  cursor, so every command ever written is replayed on restart and must stay appliable. The one exit is
  a shape that no release has ever emitted into any log: no replay can reach it, so the command leaves
  the table and a member refuses its tag as unknown, the same refusal on every replica.

  The eight machines share one version number. That keeps one pin meaningful for all of them, and
  bumping it for one machine only costs the others a no-op `{:machine_version, n - 1, n}`. Version 2
  is where `Malachi.Cluster.ClusterFlags` introduced `{:enable_flag, flag}` and version 3 is where
  `Malachi.Cluster.PolicyRegistry` introduced `{:define_policy, name, policy}`, and version 4 is where
  `Malachi.Metadata` introduced `{:bind_topic_policy, topic, name}`, and version 5 is where
  `Malachi.Auth.UserRegistry` introduced the console roles (`{:set_role, username, role}`, a five element
  `put_user` and `{:import_users_with_roles, entries}`), and version 6 is where `Malachi.Cluster.Policy`
  introduced the `retention.segment_max_age_ms` field (#197), and version 7 is where `Malachi.Metadata`
  made `{:set_segment_replicas, id, replica_set, expected}` a compare-and-swap, and version 8 is where
  `Malachi.Metadata` introduced the group fence (`{:commit_offset, group, topic, offsets, generation}` and
  `{:open_group, group, topic}`), and version 9 is where `Malachi.Metadata` introduced the manual purge
  (`{:set_range_starts, topic, starts}`), and version 10 is where it introduced the batch storage format, and
  version 11 is where it introduced the legal hold (`{:set_topic_hold, topic, request}`), and version 12 is
  where `Malachi.Cluster.Policy` introduced the `retention.max_records` field, and version 13 is where
  `Malachi.Metadata` introduced the arc a vnode cedes in a split (`{:cede_arc, arc}` and
  `{:reclaim_arc, arc}`), and version 14 is where `Malachi.Cluster.Policy` introduced the consumer group
  fields (`consumer_groups`, `retention.max_pin_age_ms`, `retention.max_pin_bytes` and
  `backlog_max_bytes`) and `Malachi.Metadata` the delete that retires a topic's ids (`{:retire_topic, topic}`
  and `{:raise_floors, range_seq, group_epoch}`), and version 15 is where `Malachi.Metadata` introduced the
  seal that declares the offsets a single copy lost (`{:seal_segment, id, length, logical, stored, at, lost}`),
  version 16 is where `Malachi.Auth.UserRegistry` introduced the API tokens
  (`{:put_api_token, owner, name, hash, ttl_ms}` and `{:revoke_api_token, owner, name}`), version 17 is where
  the compare-and-set forms of the policy commands and of the binding came in, version 18 is where
  `Malachi.Metadata` introduced the seal of a blocked segment (`:seal_blocked_segment`) and the registration that
  names the primary's process (`:register_segment` with an `:opened_by`), and version 19 is where
  `Malachi.Cluster.ClusterFlags` introduced the pause of a flag (`{:pause_flag, flag, expected}`) and the
  compare-and-set form of its enable command, and version 20 is where `Malachi.Metadata` introduced the delete
  that names the topic's root range (`{:retire_topic, topic, root_seq}`), and version 21 is where
  `Malachi.Cluster.Policy` introduced the `default_ttl_ms` field and `Malachi.Metadata` the seals that record
  when a segment's messages expire (`{:seal_segment, id, length, logical, stored, at, lost, expiry}` and
  `:seal_blocked_segment` with an expiry) and the delete of a segment whose messages all have
  (`{:delete_segment, id, :ttl}`), so each time the others moved with nothing but that no-op.

  ## State that a command fills from the log entry

  A field added to the STATE a command produces, with the command's shape unchanged, is not a new
  command by the rule above, as long as nothing an older member decides reads it. `register_segment`
  is the case in point: since #197 a registered segment carries `opened_at`, filled from
  `meta.system_time`, the timestamp the leader wrote into the log entry (`Malachi.Cluster.MetadataMachine`).
  Every replica on this code stamps the same value, a replay stamps it again, and a member on older code
  stores the segment without the field and never reads it, so no member applies the command differently
  from another in anything either one acts on. The reverse direction is the reader's to handle: a member
  on this code can read an older leader's state (a consistent query runs at the leader), whose segments
  lack the key, so `Malachi.Cluster.SegmentRoll` treats a missing key as unknown and leaves the segment
  alone rather than raising or rolling it. The same holds for a topic export that carries the field
  (`:insert_topic`): a destination on older code stores a key it never reads, so the export format does
  not move for it. A consumer group's times (`Malachi.Metadata.group_active_at/3`) are filled the same way,
  by its opening and its commits, and so is where it stood in a range that has split or merged since
  (`Malachi.Metadata.last_positions/3`); an older member carries them along untouched. A field an older
  member would act on, or one carried in the command, still takes a new shape at a new version.

  ## Holding the version during an upgrade

  `version/0` is `min(code_version(), pin)`, where the pin is `MALACHI_RA_MACHINE_VERSION`
  (`:ra_machine_version_pin`). An operator rolling out a release pins the version in production, so
  the effective version stays put and rolling the build back stays possible at any moment. Removing
  the pin with a rolling restart finalizes the upgrade; from then on a binary below the new version
  stops applying entries, which is the rollback floor. A pin above the code version has no effect.

  ## Moving a topic between vnodes

  A vnode split copies a topic's whole state from one Raft group into another with `:insert_topic`,
  and the two groups may have different members and different effective versions. The command tag
  alone cannot say whether the destination understands that state, so the export carries an
  `export_format`, and an export above the destination's effective version is refused. Whoever
  changes the shape of a topic's exported state raises `Malachi.Metadata`'s export format to the
  version that change ships in.

  ## Seeing a member that stopped

  `check/3` compares the effective version `ra` recorded for a local member with the version this
  node supports. It is pure over its inputs apart from reading `ra`'s counters: the caller keeps the
  last status, so a member that stays stuck is logged once and reported on every call through the
  `[:malachi, :ra, :machine_version]` telemetry event.
  """

  require Logger

  alias Malachi.I18n

  # 6 introduces the `retention.segment_max_age_ms` policy field in `Malachi.Cluster.Policy` (#197), which
  # `{:define_policy, name, policy}` validates against the effective version. 5 introduced the console
  # roles in `Malachi.Auth.UserRegistry` (#228): `{:set_role, username, role}`,
  # `{:put_user, username, hash, permissions, role}` and `{:import_users_with_roles, entries}`. 4
  # introduced `{:bind_topic_policy, topic, name}` in `Malachi.Metadata` (#194), 3 the storage policy
  # store and 2 the cluster flags; all are released, which is why the field takes the next version. 7
  # introduced the compare-and-swap form `{:set_segment_replicas, id, replica_set, expected}` in
  # `Malachi.Metadata`: a wider tuple is a new command, so it takes the next version.
  # 8 introduces the group fence in `Malachi.Metadata` (#275): `{:commit_offset, group, topic, offsets,
  # generation}` and `{:open_group, group, topic}`, at the next version since 7 is released.
  # 9 introduces the manual purge in `Malachi.Metadata` (#198): `{:set_range_starts, topic, starts}`,
  # and the topic export format that carries a range's logical start.
  # 10 introduces the batch storage format in `Malachi.Metadata` (#202): `{:register_segment, range, id,
  # replicas, start, format}` and `{:seal_segment, id, length, byte_size, stored_bytes, at}`.
  # 11 introduces the legal hold in `Malachi.Metadata` (#307): `{:set_topic_hold, topic, request}`, and the
  # topic export format that carries a topic's hold.
  # 12 introduces the `retention.max_records` policy field in `Malachi.Cluster.Policy`, which
  # `{:define_policy, name, policy}` validates against the effective version, at the next version since 11 is
  # released.
  # 13 introduces the arc a vnode cedes in a split in `Malachi.Metadata`: `{:cede_arc, arc}` and
  # `{:reclaim_arc, arc}`, at the next version since 12 is released.
  # 14 introduces the `consumer_groups`, `retention.max_pin_age_ms`, `retention.max_pin_bytes` and
  # `backlog_max_bytes` policy fields in `Malachi.Cluster.Policy`, and `{:retire_topic, topic}` and
  # `{:raise_floors, range_seq, group_epoch}` in `Malachi.Metadata`, at the next version since 13 is released.
  # 15 introduces the seal that declares lost offsets in `Malachi.Metadata`: `{:seal_segment, id, length,
  # byte_size, stored_bytes, at, lost}`, and the topic export format that carries them.
  # 16 introduces the API tokens in `Malachi.Auth.UserRegistry`: `{:put_api_token, owner, name, hash, ttl_ms}`
  # and `{:revoke_api_token, owner, name}`. The name alphabet and the longest `ttl_ms` are frozen with them.
  # 17 introduces the compare-and-set forms the console's mutation contract submits:
  # `{:define_policy, name, policy, expected}` and `{:delete_policy, name, expected}` in
  # `Malachi.Cluster.PolicyRegistry`, and `{:bind_topic_policy, topic, name, expected}` in `Malachi.Metadata`.
  # A wider tuple is a new command, so each takes the next version, and an older member refuses it.
  # 18 introduces the seal an operator orders for a blocked segment in `Malachi.Metadata`: `{:seal_blocked_segment,
  # id, expected_set, head, accept_offset, next_offset, sizes, at}`, and the topic export format that carries its mark.
  # And `{:register_segment, range, id, set, start_offset, format, opened_by}`, which names the process of the primary
  # the segment was opened with, and whose refusal brings the segments the caller missed.
  # 19 introduces the pause of a cluster flag in `Malachi.Cluster.ClusterFlags`: `{:pause_flag, flag, expected}`,
  # and `{:enable_flag, flag, expected}`, the compare-and-set form that switches a flag on or resumes it.
  # 20 introduces the delete of the topic an operator saw in `Malachi.Metadata`: `{:retire_topic, topic, root_seq}`,
  # refused when the topic of that name has another root range.
  # 21 introduces the per-message TTL: the `default_ttl_ms` policy field in `Malachi.Cluster.Policy`, and in
  # `Malachi.Metadata` `{:seal_segment, id, length, byte_size, stored_bytes, at, lost, expiry}`,
  # `{:seal_blocked_segment, id, expected_set, head, accept_offset, next_offset, sizes, at, expiry}`,
  # `{:delete_segment, id, :ttl}` and the topic export format that carries what they record.
  @code_version 21

  # The first release that supports each version, which is the oldest one a cluster finalized on it can go back to.
  # A new version is added with the release it is planned for.
  @first_release %{
    1 => "0.12.2",
    2 => "0.14.0",
    3 => "0.14.2",
    4 => "0.17.0",
    5 => "0.21.0",
    6 => "0.22.0",
    7 => "0.22.1",
    8 => "0.23.0",
    9 => "0.25.0",
    10 => "0.26.0",
    11 => "0.27.0",
    12 => "0.29.0",
    13 => "0.29.2",
    14 => "0.30.0",
    15 => "0.30.0",
    16 => "0.30.0",
    17 => "0.30.0",
    18 => "0.30.0",
    19 => "0.30.0",
    20 => "0.30.0",
    21 => "0.30.0"
  }

  @typedoc "A command's shape: its leading atom and the size of the tuple that carries it."
  @type command_key :: {atom(), non_neg_integer()}

  @typedoc "The first machine version that understands each command shape."
  @type command_versions :: %{command_key() => non_neg_integer()}

  @typedoc "A local member's version health, as reported by `check/3`."
  @type status :: :ok | {:stuck, effective :: non_neg_integer(), supported :: non_neg_integer()}

  @typedoc "What changed since the previous status, if anything."
  @type transition :: nil | :stuck | :recovered

  @doc """
  The command shapes a pure state module accepts, each mapped to the version that introduced it.

  Keyed by shape rather than by tag, because a release that gives an existing command another field
  changes what old code can apply just as much as a new tag does. See `apply/5`.
  """
  @callback command_versions() :: command_versions()

  @doc "The newest machine version this code implements, before any pin."
  @spec code_version() :: pos_integer()
  def code_version, do: @code_version

  @doc """
  The machine version this node advertises to `ra`: `code_version/0`, lowered by the operator's pin
  (`:ra_machine_version_pin`) when one is set. Raises on a pin that is not a non-negative integer,
  which `config/runtime.exs` already rejects at boot.
  """
  @spec version() :: non_neg_integer()
  def version, do: pinned(@code_version)

  @doc """
  `code_version` lowered by the operator's pin, if one is set. `version/0` is this applied to
  `code_version/0`; it is public so a test machine that implements a newer version goes through the
  same rule.
  """
  @spec pinned(non_neg_integer()) :: non_neg_integer()
  def pinned(code_version) do
    case Application.get_env(:malachi, :ra_machine_version_pin) do
      nil -> code_version
      pin when is_integer(pin) and pin >= 0 -> min(code_version, pin)
      other -> raise ArgumentError, "invalid :ra_machine_version_pin: #{inspect(other)}"
    end
  end

  @doc """
  Applies `command` to `state` through `apply_fun` when the effective version in `meta` allows it.

  * `{:machine_version, from, to}` answers `:ok` with the state unchanged. This is where a future
    version that changes the state's shape migrates it.
  * A shape missing from `table` answers `{:error, {:unknown_command, {tag, arity}, effective}}`.
    A known tag in an unknown shape lands here too, which is the point: `{:release}` and
    `{:release, holder, fence, reason}` are not the `{:release, holder, fence}` the code implements,
    and dispatching either one would raise inside a pure module that has no clause for it, crashing
    the replica on every replay, or land in a catch-all that skips it while newer members apply it.
  * A shape introduced above the effective version answers
    `{:error, {:unsupported_command, {tag, arity}, introduced, effective}}`.
  * An `{:insert_topic, export}` whose `export_format` is above the effective version answers
    `{:error, {:unsupported_export_format, format, effective}}`. An export without the key predates
    the format and counts as 0.

  Every refusal leaves the state untouched and emits no effects.
  """
  @spec apply(map(), term(), state, command_versions(), (map(), term(), state -> result)) ::
          {state, term()} | result
        when state: term(), result: term()
  def apply(meta, command, state, table, apply_fun)

  def apply(_meta, {:machine_version, _from, _to}, state, _table, _apply_fun), do: {state, :ok}

  def apply(%{machine_version: effective} = meta, command, state, table, apply_fun) do
    key = command_key(command)

    case Map.fetch(table, key) do
      :error ->
        {state, {:error, {:unknown_command, key, effective}}}

      {:ok, introduced} when introduced > effective ->
        {state, {:error, {:unsupported_command, key, introduced, effective}}}

      {:ok, _introduced} ->
        apply_admitted(meta, command, state, apply_fun, effective)
    end
  end

  defp apply_admitted(meta, {:insert_topic, export} = command, state, apply_fun, effective) do
    case export_format(export) do
      format when format > effective -> {state, {:error, {:unsupported_export_format, format, effective}}}
      _format -> apply_fun.(meta, command, state)
    end
  end

  defp apply_admitted(meta, command, state, apply_fun, _effective), do: apply_fun.(meta, command, state)

  defp export_format(%{export_format: format}) when is_integer(format), do: format
  defp export_format(_export), do: 0

  @doc """
  The shape a command is versioned by: the leading atom of a tuple with that tuple's size, a bare atom
  with size 0, or `{:invalid, 0}` for anything else (which no table contains, so it is refused).
  """
  @spec command_key(term()) :: command_key()
  def command_key(command) when is_tuple(command) and tuple_size(command) > 0 and is_atom(elem(command, 0)),
    do: {elem(command, 0), tuple_size(command)}

  def command_key(command) when is_atom(command), do: {command, 0}
  def command_key(_command), do: {:invalid, 0}

  @doc """
  Whether `reply` is one of the refusals `apply/5` answers before the command reaches the state
  module: an unknown shape, a shape above the effective version, or an export format above it. The
  state is unchanged by any of them, on every member.

  ## Examples

      iex> Malachi.Cluster.MachineVersion.refusal?({:error, {:unsupported_command, {:bind_topic_policy, 3}, 4, 3}})
      true

      iex> Malachi.Cluster.MachineVersion.refusal?({:error, {:unknown_command, {:probe, 2}, 4}})
      true

      iex> Malachi.Cluster.MachineVersion.refusal?({:error, {:unsupported_export_format, 5, 4}})
      true

      iex> Malachi.Cluster.MachineVersion.refusal?({:error, :already_exists})
      false

  """
  @spec refusal?(term()) :: boolean()
  def refusal?({:error, {:unknown_command, _key, _effective}}), do: true
  def refusal?({:error, {:unsupported_command, _key, _introduced, _effective}}), do: true
  def refusal?({:error, {:unsupported_export_format, _format, _effective}}), do: true
  def refusal?(_reply), do: false

  @doc """
  The first release that supports machine version `version`, or `nil` for one this build does not know.

      iex> Malachi.Cluster.MachineVersion.first_release(10)
      "0.26.0"

      iex> Malachi.Cluster.MachineVersion.first_release(0)
      nil

  """
  @spec first_release(non_neg_integer()) :: String.t() | nil
  def first_release(version), do: Map.get(@first_release, version)

  @doc """
  What an operator is told when the control plane refused a command, or a policy field, because the
  group's effective version is below the one that introduced it. One text for every surface that can
  meet the refusal (`Malachi.Flags`, `Malachi.Policies`).

  ## Examples

      iex> Malachi.Cluster.MachineVersion.upgrade_pending_message(4, 3)
      "the control plane is still at machine version 3 and this needs 4; finish the rolling upgrade (see the operations guide on the machine version pin)"

  """
  @spec upgrade_pending_message(non_neg_integer(), non_neg_integer()) :: String.t()
  def upgrade_pending_message(introduced, effective) do
    "the control plane is still at machine version #{effective} and this needs #{introduced}; " <>
      "finish the rolling upgrade (see the operations guide on the machine version pin)"
  end

  @doc """
  Checks whether the local member `server_id` of a `machine` cluster can still apply its log, given
  the status the caller saw last time. Returns the new status and the transition, if any.

  A member is stuck when the effective version `ra` recorded for it is above what this node supports:
  it has met the `noop` of a newer version and stops applying until it restarts on newer code. A
  member whose counters are not registered (not started yet, or stopped) keeps its last status with no
  transition: there is nothing new to say about it, and the reconcile that owns it will start it.

  Emits `[:malachi, :ra, :machine_version]` on every call where the counters exist, and logs once on
  each transition.
  """
  @spec check(module(), {atom(), node()}, status()) :: {status(), transition()}
  def check(machine, server_id, last_status) do
    case effective_version(server_id) do
      nil ->
        {last_status, nil}

      effective ->
        supported = machine.version()
        status = if effective > supported, do: {:stuck, effective, supported}, else: :ok

        :telemetry.execute(
          [:malachi, :ra, :machine_version],
          %{effective: effective, supported: supported},
          %{server_id: server_id, machine: machine, stuck: status != :ok}
        )

        transition = transition(last_status, status)
        log_transition(transition, machine, server_id, effective, supported)
        {status, transition}
    end
  end

  @doc """
  The machine version a local `ra` member applies with, read from its counters, or `nil` when the member's
  counters are not registered (not started yet, or stopped).

  It is the version every command the member applies is judged at (`apply/5`): a command whose shape is
  newer than it is refused, whatever this release's code supports.
  """
  @spec effective_version({atom(), node()}) :: non_neg_integer() | nil
  def effective_version(server_id) do
    case :ra_counters.counters(server_id, [:effective_machine_version]) do
      %{effective_machine_version: effective} -> effective
      _not_registered -> nil
    end
  end

  defp transition(:ok, {:stuck, _effective, _supported}), do: :stuck
  defp transition({:stuck, _effective, _supported}, :ok), do: :recovered
  defp transition(_last_status, _status), do: nil

  defp log_transition(nil, _machine, _server_id, _effective, _supported), do: :ok

  defp log_transition(:stuck, machine, server_id, effective, supported) do
    Logger.error(
      I18n.t(:ra_machine_version_unsupported,
        server: inspect(server_id),
        machine: inspect(machine),
        effective: effective,
        supported: supported
      )
    )
  end

  defp log_transition(:recovered, machine, server_id, effective, _supported) do
    Logger.info(
      I18n.t(:ra_machine_version_recovered, server: inspect(server_id), machine: inspect(machine), effective: effective)
    )
  end
end
