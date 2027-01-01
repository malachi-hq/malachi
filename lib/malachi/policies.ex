defmodule Malachi.Policies do
  @moduledoc """
  The administrative entry point for storage policies: define and delete a named policy, bind a topic
  to one, and read back what a topic's retention actually is. The wire keys, `mix malachi.policy` and the
  dashboard are thin adapters over this module, so validation, the error vocabulary, the audit trail and
  the log line are written once.

  ## Where each half lives

  A policy's definition is one object for the cluster, in `Malachi.Cluster.PolicyStore`. Which policy a
  topic uses is that topic's own state, in its vnode's `Malachi.Metadata`
  (`{:bind_topic_policy, topic, name}`), so it travels with the topic when a vnode split moves it.

  ## The checks a replicated state machine cannot make

  Neither side can see the other: a metadata vnode cannot read the policy store, and the store cannot
  read the topics. So this module checks what they cannot, before it submits:

    * `bind/3` refuses a name the store does not define (`:no_such_policy`). A topic bound to an
      undefined name holds its data: nothing expires under it (`Malachi.Cluster.Retention.effective/4`).
    * `delete/3` refuses a policy some topic is still bound to (`{:policy_in_use, topics}`) unless it is
      given `force: true`, for the same reason.

  The delete asks the vnodes themselves, read linearizably, and refuses (`{:bindings_unavailable, _}`)
  when one of them does not answer or a split is moving topics between them. The bind reads this node's
  replica of the store. Both are still checks made before a submit, so a bind racing a delete can leave
  a topic bound to a name that is gone. That topic then shows up in `malachi_retention_unresolved_policy_sweeps_total` and in
  `topic_policy/1` as `resolution: :unresolved`, and the operator's backstop bound
  (`MALACHI_RETENTION_UNRESOLVED_POLICY_MAX_AGE_MS`) is the only one that applies to it.

  ## Compare and set

  The console's mutation contract (`Malachi.Console.Mutation`) previews a change and then applies it only
  against the state it previewed. For that, `define/4`, `delete/3` and `bind/4` take the state the caller
  saw as `expected:`, and the store or the topic's vnode checks it in the same command that changes it
  (machine version 17): `{:error, :policy_changed}` or `{:error, :binding_changed}` when it moved. `bound:`
  hands `delete/3` the bindings the caller has already read, so the vnodes are not asked twice, and
  `audit_id:` is the id of the caller's own durable entry, which the outcome entry here carries so one id
  finds both. Without those options every function behaves as before: the CLI and the wire use that form.

  ## Upgrades

  Binding needs machine version 4. Until every member of a topic's metadata group runs a release that
  implements it and the operator has lifted the version pin, the control plane refuses it identically on
  every member with `{:unsupported_command, key, 4, effective}`, which `reason_string/1` turns into
  "finish the rolling upgrade". Defining and deleting policies need version 3 only.
  """

  alias Malachi.AdminCall
  alias Malachi.BrokerServer
  alias Malachi.Cluster.MachineVersion
  alias Malachi.Cluster.Policy
  alias Malachi.Cluster.PolicyStore
  alias Malachi.Cluster.Retention
  alias Malachi.DataPlaneRouter

  # A policy name an audit entry records as it is; a longer one, or one that is not safe text, is recorded
  # by its size (`Malachi.AdminCall.describe_text/2`).
  @max_audited_name_bytes 255

  # How many bound topics a refusal names before it counts the rest (`reason_string/1`).
  @max_named_topics 100

  @typedoc "Who asked for a change, as the audit log records it: a username, or `cli@<node>`."
  @type actor :: AdminCall.actor()

  @typedoc "A topic's policy as read back by `topic_policy/1`."
  @type topic_policy :: %{
          topic: String.t(),
          policy: Policy.name() | nil,
          definition: Policy.t() | nil,
          resolution: Retention.resolution(),
          retention: %{atom() => {non_neg_integer() | nil, Retention.origin()}},
          spread_by: {String.t() | nil, :policy | :global},
          consumer_groups: {[String.t()] | nil, :policy | :global},
          backlog_max_bytes: {pos_integer() | nil, :policy | :global},
          default_ttl_ms: {pos_integer() | nil, :policy | :global},
          unknown_groups: [String.t()],
          legal_hold: Malachi.Metadata.legal_hold() | nil
        }

  @typedoc "Why a request was refused. `reason_string/1` renders every one of them."
  @type reason ::
          :invalid_policy_name
          | :invalid_topic
          | :invalid_policy
          | :no_such_policy
          | :no_such_topic
          | :migrating
          | {:policy_in_use, [String.t()]}
          | {:bindings_unavailable, term()}
          | {:unknown_policy_field | :invalid_policy_field | :duplicate_policy_field, String.t()}
          | {:missing_policy_field, String.t(), String.t()}
          | {:unsupported_policy_field, String.t(), non_neg_integer(), non_neg_integer()}
          | {:unsupported_command, term(), non_neg_integer(), non_neg_integer()}
          | term()

  @doc """
  Defines, or replaces, the policy `name`.

  `policy` is either a policy map or the flat `{field, value}` pairs every surface carries
  (`Malachi.Cluster.Policy.from_pairs/2`). The store validates the definition against the cluster's
  effective machine version.

  It replaces the whole definition: a field the new one leaves out is gone, so redefining a policy without
  its `consumer_groups` stops retention waiting for them.
  """
  @spec define(Policy.name(), Policy.t() | [{String.t(), term()}], actor(), keyword()) :: :ok | {:error, reason()}
  def define(name, policy, actor, opts \\ []) do
    result =
      with {:ok, policy} <- prepare_definition(name, policy) do
        case Keyword.fetch(opts, :expected) do
          {:ok, expected} -> PolicyStore.define(name, policy, expected)
          :error -> PolicyStore.define(name, policy)
        end
      end

    audit(:policy_defined, actor, "define_policy", result, with_audit_id(%{policy: name}, opts))
    log(result, :policy_defined, policy: name, actor: actor)
    result
  end

  @doc """
  Deletes the policy `name`. Refuses with `{:policy_in_use, topics}` while any topic is bound to it,
  unless `opts` has `force: true`. Deleting a name nothing defines is `:ok`.

  `bound:` is the topics the caller already read as bound to `name`, used instead of asking the vnodes
  again; `expected:` and `audit_id:` are described in the module doc.
  """
  @spec delete(Policy.name(), actor(), keyword()) :: :ok | {:error, reason()}
  def delete(name, actor, opts \\ []) do
    force = Keyword.get(opts, :force, false)

    result =
      with :ok <- check_name(name),
           :ok <- check_unbound(name, force, Keyword.fetch(opts, :bound)) do
        case Keyword.fetch(opts, :expected) do
          {:ok, expected} -> PolicyStore.delete(name, expected)
          :error -> PolicyStore.delete(name)
        end
      end

    audit(:policy_deleted, actor, "delete_policy", result, with_audit_id(%{policy: name, force: force}, opts))
    log(result, :policy_deleted, policy: name, actor: actor)
    result
  end

  @doc """
  What every judgement of retention on this node is computed with, besides the metadata and the
  policies: the time, the node's global limits (`Malachi.Application.retention_policy/0`) and the
  backstop for a topic bound to a name nothing defines (`:retention_unresolved_policy_max_age_ms`).
  """
  @spec retention_inputs() :: %{
          now_ms: non_neg_integer(),
          global: Retention.policy(),
          unresolved_max_age_ms: non_neg_integer() | nil
        }
  def retention_inputs do
    %{
      now_ms: System.system_time(:millisecond),
      global: Malachi.Application.retention_policy(),
      unresolved_max_age_ms: Application.get_env(:malachi, :retention_unresolved_policy_max_age_ms)
    }
  end

  @doc """
  The checks `define/4` makes before it asks the store, for a caller that previews a definition: the name,
  the flat pairs (or map) as a policy, and its consumer group names. What the cluster's machine version
  admits is the store's check (`Malachi.Cluster.Policy.validate/3`).
  """
  @spec prepare_definition(Policy.name(), Policy.t() | [{String.t(), term()}]) :: {:ok, Policy.t()} | {:error, reason()}
  def prepare_definition(name, policy) do
    with :ok <- check_name(name),
         {:ok, policy} <- to_policy(policy),
         :ok <- check_groups(policy),
         do: {:ok, policy}
  end

  @doc "Every definition, as a map from name to policy, read from this node's replica of the store."
  @spec list() :: {:ok, %{Policy.name() => Policy.t()}} | {:error, reason()}
  def list, do: PolicyStore.fetch_all()

  @doc """
  Binds `topic` to the policy `name`, or detaches it with `nil`. Refuses a name the store does not
  define, so a typo is reported here rather than holding the topic's data forever.
  """
  @spec bind(String.t(), Policy.name() | nil, actor(), keyword()) :: :ok | {:error, reason()}
  def bind(topic, name, actor, opts \\ []) do
    expected = Keyword.fetch(opts, :expected)

    result =
      with :ok <- check_topic(topic),
           :ok <- check_defined(name, expected) do
        broker_call(fn -> submit_bind(DataPlaneRouter.shard_for(topic), topic, name, expected) end)
      end

    # A refused topic, and a policy name that is not short safe text, are recorded by their size: their
    # bytes are whatever the request carried, and the name is not checked at all when the topic is refused.
    audited = %{topic: AdminCall.describe_topic(topic), policy: AdminCall.describe_text(name, @max_audited_name_bytes)}
    audit(:topic_policy_bound, actor, "bind_topic_policy", result, with_audit_id(audited, opts))

    log(result, if(name, do: :topic_policy_bound, else: :topic_policy_unbound),
      topic: topic,
      policy: name,
      actor: actor
    )

    result
  end

  @doc """
  What `topic`'s retention and placement spread actually are, and where each value comes from.

  The retention bounds are computed by `Malachi.Cluster.Retention.effective/4`, the function the sweep
  applies, over this node's configured global limits and its replica of the policy store, so what this
  reports is what the data sees. A store that cannot be read is an error here, never an empty store:
  answering "no policies" would report the global limits for a topic whose policy holds its data longer.

  `unknown_groups` are the groups the policy lists that have neither joined nor committed on the topic, as
  this node last saw it. Such a group protects nothing yet: it is one that has not started, or a typo.

  `legal_hold` is the topic's legal hold (`Malachi.LegalHold`), or `nil`: while one is in place, none of
  the retention bounds reported here expires anything.
  """
  @spec topic_policy(String.t()) :: {:ok, topic_policy()} | {:error, reason()}
  def topic_policy(topic) do
    with :ok <- check_topic(topic),
         {:ok, name} <- broker_call(fn -> BrokerServer.topic_policy_name(DataPlaneRouter.shard_for(topic), topic) end),
         {:ok, hold} <- broker_call(fn -> BrokerServer.legal_hold(DataPlaneRouter.shard_for(topic), topic) end),
         {:ok, policies} <- PolicyStore.fetch_all(),
         definition = if(name, do: Map.get(policies, name)),
         {groups, _origin} = consumer_groups = Policy.effective_policy_only(definition, :consumer_groups),
         {:ok, unknown} <-
           broker_call(fn -> BrokerServer.unknown_groups(DataPlaneRouter.shard_for(topic), topic, groups || []) end) do
      inputs = retention_inputs()
      effective = Retention.effective(name, policies, inputs.global, inputs.unresolved_max_age_ms)

      {:ok,
       %{
         topic: topic,
         policy: name,
         definition: definition,
         resolution: effective.resolution,
         retention: effective.retention,
         spread_by: Policy.effective_spread_by(definition, Application.get_env(:malachi, :log_spread_by)),
         consumer_groups: consumer_groups,
         backlog_max_bytes: Policy.effective_policy_only(definition, :backlog_max_bytes),
         default_ttl_ms: Policy.effective_policy_only(definition, :default_ttl_ms),
         unknown_groups: unknown,
         legal_hold: hold
       }}
    end
  end

  @doc """
  The effective value of every field `Malachi.Cluster.Policy.fields/0` lists, as `{name, value, origin}`
  in table order: the flat form a surface prints or encodes. A field with no effective value to report
  is left out.
  """
  @spec effective_pairs(topic_policy()) :: [{String.t(), term(), atom()}]
  def effective_pairs(%{} = topic_policy) do
    effective = Map.take(topic_policy, [:retention, :spread_by, :consumer_groups, :backlog_max_bytes, :default_ttl_ms])

    for %{name: name, path: path} <- Policy.fields(), {value, origin} <- [get_in(effective, path)] do
      {name, value, origin}
    end
  end

  @doc """
  A stable, human-readable rendering of a refusal, the same on the wire, in the CLI and on the dashboard.
  It starts with the reason's name, so a client can still branch on it.

  ## Examples

      iex> Malachi.Policies.reason_string({:policy_in_use, ["audit", "events"]})
      "policy_in_use: audit, events"

      iex> Malachi.Policies.reason_string(:no_such_policy)
      "no_such_policy"

  A policy bound to many topics names the first #{@max_named_topics} and counts the rest, so the line stays
  bounded however many topics a refused delete found.
  """
  @spec reason_string(reason()) :: String.t()
  def reason_string({:policy_in_use, topics}) when length(topics) > @max_named_topics do
    shown = Enum.take(topics, @max_named_topics)
    "policy_in_use: " <> Enum.join(shown, ", ") <> " and #{length(topics) - @max_named_topics} more"
  end

  def reason_string({:policy_in_use, topics}), do: "policy_in_use: " <> Enum.join(topics, ", ")

  def reason_string({:bindings_unavailable, reason}),
    do:
      "bindings_unavailable: the vnodes could not all be asked which topics use this policy (#{inspect(reason)}); retry"

  def reason_string({field_reason, name})
      when field_reason in [:unknown_policy_field, :invalid_policy_field, :duplicate_policy_field],
      do: "#{field_reason}: #{name}"

  def reason_string({:missing_policy_field, name, required}),
    do: "missing_policy_field: #{name} needs #{required} set in the same policy"

  def reason_string({:unsupported_policy_field, name, since, effective}),
    do: "unsupported_policy_field: #{name}: " <> MachineVersion.upgrade_pending_message(since, effective)

  def reason_string(reason), do: AdminCall.reason_string(reason)

  defp check_name(name), do: if(Policy.valid_name?(name), do: :ok, else: {:error, :invalid_policy_name})

  # The names reach log lines and metric labels, so they pass the rule every other name does; `%{` would be
  # read as a placeholder by the log line it is interpolated into. A value that is not a proper list is the
  # store's to refuse.
  defp check_groups(%{consumer_groups: groups}) when is_list(groups) do
    if List.improper?(groups) or Enum.all?(groups, &(AdminCall.name?(&1) and not String.contains?(&1, "%{"))),
      do: :ok,
      else: {:error, {:invalid_policy_field, "consumer_groups"}}
  end

  defp check_groups(_policy), do: :ok

  defp check_topic(topic), do: AdminCall.check_topic(topic)

  defp to_policy(pairs) when is_list(pairs), do: Policy.from_pairs(pairs)
  defp to_policy(policy) when is_map(policy), do: {:ok, policy}
  defp to_policy(_policy), do: {:error, :invalid_policy}

  # Detaching needs no definition. A name that cannot name a policy is refused before the store is read. A
  # compare-and-set bind reads the store linearizably, as its preview did: a replica behind the change the
  # caller saw would refuse a name the caller was shown as defined.
  defp check_defined(nil, _expected), do: :ok

  defp check_defined(name, expected) do
    with :ok <- check_name(name),
         {:ok, policies} <- read_policies(expected) do
      if Map.has_key?(policies, name), do: :ok, else: {:error, :no_such_policy}
    end
  end

  defp read_policies({:ok, _expected}), do: PolicyStore.fetch_all_linearizable()
  defp read_policies(:error), do: PolicyStore.fetch_all()

  defp submit_bind(shard, topic, name, {:ok, expected}),
    do: BrokerServer.bind_topic_policy(shard, topic, name, expected)

  defp submit_bind(shard, topic, name, :error), do: BrokerServer.bind_topic_policy(shard, topic, name)

  defp with_audit_id(metadata, opts) do
    case Keyword.fetch(opts, :audit_id) do
      {:ok, audit_id} -> Map.put(metadata, :audit_id, audit_id)
      :error -> metadata
    end
  end

  defp check_unbound(_name, true, _bound), do: :ok
  defp check_unbound(_name, false, {:ok, []}), do: :ok
  defp check_unbound(_name, false, {:ok, topics}), do: {:error, {:policy_in_use, topics}}
  defp check_unbound(name, false, :error), do: check_unbound(name, false)

  # Asked of the vnodes that hold the bindings, never of this node's cache (`Malachi.Application.bound_topics/1`).
  # A vnode that did not answer, or a split in progress, refuses the delete: the answer that would have
  # cleared it is the one that could not be read.
  defp check_unbound(name, false) do
    case Malachi.Application.bound_topics(name) do
      {:ok, []} -> :ok
      {:ok, topics} -> {:error, {:policy_in_use, topics}}
      {:error, reason} -> {:error, {:bindings_unavailable, reason}}
    end
  end

  defp broker_call(fun), do: AdminCall.call(fun)

  defp audit(event, actor, action, result, metadata),
    do: AdminCall.audit(event, actor, action, result, metadata, &reason_string/1)

  defp log(result, key, bindings), do: AdminCall.log(result, key, bindings)
end
