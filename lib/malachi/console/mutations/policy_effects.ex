defmodule Malachi.Console.Mutations.PolicyEffects do
  @moduledoc """
  What the policy mutations (`Malachi.Console.Mutations.DefinePolicy`, `DeletePolicy` and
  `BindTopicPolicy`) share: reading the state a change is planned from, and saying what the change does.

  ## State

  Read the way the change is checked, never from a node's cache: the definitions linearizably from the
  policy store (`Malachi.Cluster.PolicyStore.fetch_all_linearizable/1`), the topics bound to a policy
  and a topic's binding from the vnodes that hold them (`Malachi.Application.bound_topics/1`,
  `Malachi.Application.topic_binding/1`). A read that fails refuses the plan: `errors.policies.unavailable`
  or `errors.policies.bindings_unavailable`, both a `503` the same request may pass later. The one
  exception is a definition's bound topics, which only say what defining it does: when they cannot be
  read, the plan goes on without them (`plan/6` with `:unavailable`).

  A definition is carried in `expected` as its flat pairs (`Malachi.Cluster.Policy.to_pairs/2`), a JSON
  object from field name to value, or `null` when nothing defines the name. The topics bound to a policy
  are carried as their count and the SHA-256 of their sorted names joined by newlines, in lowercase hex
  (`digest/1`): enough to tell that the set moved, bounded whatever its size, and naming no topic. A `409`
  on them says the count and digest moved, not which topic did.

  ## Effects

  What the next retention sweep would remove that it would not have removed without the change, and what
  it would keep that it would have removed: `Malachi.Cluster.Retention.plan/5` run twice, with the
  policies before and after the change, over this node's sampled metadata restricted to the topics the
  change affects (`Malachi.Cluster.Retention.restrict/2`), with the inputs every judgement on this node
  uses (`Malachi.Policies.retention_inputs/0`). One pass over the sample's ranges and segments, whatever
  the number of topics.

  `records` counts the records of the segments that start expiring, less the offsets their seals
  declared lost (`Malachi.Log.Holes.held/2`); `records_kept` the same for the segments that stop
  expiring; `segments_expiring` how many start. It is an estimate at the time of `sampled_at`: the sample
  is this node's cached copy of the metadata, refreshed in the background. With no fresh sample (`stale`,
  or none read yet), the three are `null` and the plan says `"estimate": "unavailable"`; the plan stays
  valid, since `expected` does not depend on the sample.
  """

  alias Malachi.Cluster.MachineVersion
  alias Malachi.Cluster.Policy
  alias Malachi.Cluster.PolicyStore
  alias Malachi.Cluster.Retention
  alias Malachi.Console.Samples
  alias Malachi.Log.Holes
  alias Malachi.Metadata
  alias Malachi.Policies

  @typedoc "The sampled metadata and the policies a sweep would judge it with, before or after a change."
  @type effect :: (Metadata.t() -> {Metadata.t(), %{Policy.name() => Policy.t()}})

  # How many topics a plan names; the rest are counted.
  @max_named_topics 100

  # The longest policy name an audit entry records as it is (`Malachi.Policies` records names the same way).
  @max_audited_name_bytes 255

  @doc "Every definition, read linearizably, or the refusal a plan answers when the store cannot be read."
  @spec policies() :: {:ok, %{Policy.name() => Policy.t()}} | {:error, :policies_unavailable}
  def policies do
    case PolicyStore.fetch_all_linearizable() do
      {:ok, policies} -> {:ok, policies}
      {:error, _reason} -> {:error, :policies_unavailable}
    end
  end

  @doc "The topics bound to `name`, sorted, read from the vnodes."
  @spec bound(Policy.name()) :: {:ok, [Metadata.topic_name()]} | {:error, {:bindings_unavailable, term()}}
  def bound(name) do
    case Malachi.Application.bound_topics(name) do
      {:ok, topics} -> {:ok, topics}
      {:error, reason} -> {:error, {:bindings_unavailable, reason}}
    end
  end

  @doc """
  Whether the policy store's local member runs a machine version that applies `command`, refused as the
  store would refuse it, so a dry run promises nothing the apply would refuse during a rolling upgrade.
  """
  @spec check_version({atom(), non_neg_integer()}, non_neg_integer()) :: :ok | {:error, term()}
  def check_version(command, introduced),
    do: check_version(command, introduced, MachineVersion.effective_version({PolicyStore.cluster_name(), node()}))

  @doc """
  `check_version/2` against the `effective` version given, `nil` for a store whose local member does not
  answer.

      iex> Malachi.Console.Mutations.PolicyEffects.check_version({:define_policy, 4}, 17, 17)
      :ok

      iex> Malachi.Console.Mutations.PolicyEffects.check_version({:define_policy, 4}, 17, 16)
      {:error, {:unsupported_command, {:define_policy, 4}, 17, 16}}

      iex> Malachi.Console.Mutations.PolicyEffects.check_version({:define_policy, 4}, 17, nil)
      {:error, :policies_unavailable}

  """
  @spec check_version({atom(), non_neg_integer()}, non_neg_integer(), non_neg_integer() | nil) ::
          :ok | {:error, term()}
  def check_version(_command, _introduced, nil), do: {:error, :policies_unavailable}
  def check_version(_command, introduced, effective) when effective >= introduced, do: :ok

  def check_version(command, introduced, effective),
    do: {:error, {:unsupported_command, command, introduced, effective}}

  @doc """
  `policy` checked against the fields the store's effective machine version admits, refused as the store
  would refuse it (`Malachi.Cluster.Policy.validate/3`).
  """
  @spec validate(Policy.t()) :: :ok | {:error, term()}
  def validate(policy),
    do: validate(policy, MachineVersion.effective_version({PolicyStore.cluster_name(), node()}) || 0)

  @doc "`validate/1` against the `effective` version given, refused with that version as the store refuses."
  @spec validate(Policy.t(), non_neg_integer()) :: :ok | {:error, term()}
  def validate(policy, effective) do
    case Policy.validate(policy, effective) do
      {:error, {:unsupported_policy_field, field, since}} ->
        {:error, {:unsupported_policy_field, field, since, effective}}

      other ->
        other
    end
  end

  @doc """
  A definition as `expected` carries it: its flat pairs as a JSON object, or `nil`.

      iex> Malachi.Console.Mutations.PolicyEffects.definition(%{retention: %{max_age_ms: 60_000}})
      %{"retention.max_age_ms" => 60_000}

      iex> Malachi.Console.Mutations.PolicyEffects.definition(nil)
      nil

  """
  @spec definition(Policy.t() | nil) :: %{String.t() => term()} | nil
  def definition(nil), do: nil
  def definition(policy), do: Map.new(Policy.to_pairs(policy))

  @doc """
  The field by field changes from the definition `from` to `to` of the object named `object`, in field
  table order.

      iex> Malachi.Console.Mutations.PolicyEffects.changes("policy:short", nil, %{retention: %{max_age_ms: 1}})
      [%{"object" => "policy:short", "field" => "retention.max_age_ms", "from" => nil, "to" => 1}]

  """
  @spec changes(String.t(), Policy.t() | nil, Policy.t() | nil) :: [map()]
  def changes(object, from, to) do
    before = definition(from) || %{}
    later = definition(to) || %{}

    for %{name: field} <- Policy.fields(),
        Map.get(before, field) !== Map.get(later, field),
        do: %{"object" => object, "field" => field, "from" => Map.get(before, field), "to" => Map.get(later, field)}
  end

  @doc """
  The SHA-256 of the sorted `topics` joined by newlines, in lowercase hex.

      iex> Malachi.Console.Mutations.PolicyEffects.digest(["b", "a"]) == Malachi.Console.Mutations.PolicyEffects.digest(["a", "b"])
      true

  """
  @spec digest([Metadata.topic_name()]) :: String.t()
  def digest(topics), do: :crypto.hash(:sha256, topics |> Enum.sort() |> Enum.join("\n")) |> Base.encode16(case: :lower)

  @doc """
  A policy name as an audit entry records it: as it is when it is short safe text, by its size otherwise
  (`Malachi.AdminCall.describe_text/2`). Any non-empty string names a policy, and the name comes from
  the request's path.

      iex> Malachi.Console.Mutations.PolicyEffects.audited_name("short")
      "short"

      iex> Malachi.Console.Mutations.PolicyEffects.audited_name("a\\nb")
      "<3 bytes>"

  """
  @spec audited_name(Policy.name() | nil) :: String.t() | nil
  def audited_name(name), do: Malachi.AdminCall.describe_text(name, @max_audited_name_bytes)

  @doc "The topics bound to a policy as `expected` and the audit entry carry them: count and digest."
  @spec bound_expected([Metadata.topic_name()]) :: %{String.t() => term()}
  def bound_expected(topics), do: %{"count" => length(topics), "digest" => digest(topics)}

  @doc "The topics a change affects as the plan names them: their count and the first #{@max_named_topics}."
  @spec topics([Metadata.topic_name()]) :: %{String.t() => term()}
  def topics(topics), do: %{"count" => length(topics), "names" => Enum.take(Enum.sort(topics), @max_named_topics)}

  @doc """
  The plan body every policy mutation answers: `state_machines`, `changes` and `topics` as given, nothing
  sealed, fenced or moved, and the effects on retention of going from `before` to `later`, each a
  function that turns the sampled metadata, restricted to `topics`, and the policies into what
  `Malachi.Cluster.Retention.plan/5` judges. `sample` is this node's (`Malachi.Console.Samples.metadata/0`).
  With `topics` `:unavailable` (they could not be read), `topics` is `null` and the estimate unavailable.
  Answers the plan and the members it adds to the body.
  """
  @spec plan([String.t()], [map()], [Metadata.topic_name()] | :unavailable, effect(), effect(), Samples.result()) ::
          {map(), map()}
  def plan(state_machines, changes, topics, before, later, sample \\ Samples.metadata()) do
    {estimate, extra} = if topics == :unavailable, do: unavailable(), else: effects(sample, topics, before, later)

    plan =
      Map.merge(estimate, %{
        "state_machines" => state_machines,
        "changes" => changes,
        "segments_sealed" => [],
        "copies_fenced" => [],
        "cursors_moved" => [],
        "topics" => if(topics == :unavailable, do: nil, else: topics(topics))
      })

    {plan, extra}
  end

  defp effects(sample, topics, before, later) do
    case sample do
      {:ok, %{value: %Metadata{} = metadata, sampled_at: at, stale: false}} ->
        {estimate(metadata, topics, before, later, Policies.retention_inputs()), %{"sampled_at" => iso8601(at)}}

      _stale_or_none ->
        unavailable()
    end
  end

  defp unavailable,
    do:
      {%{"records" => nil, "records_kept" => nil, "segments_expiring" => nil, "estimate" => "unavailable"},
       %{"sampled_at" => nil}}

  @doc """
  The effects on retention of going from `before` to `later` over `metadata` restricted to `topics`, judged
  with `inputs` (`Malachi.Policies.retention_inputs/0`): `records`, `records_kept` and `segments_expiring`
  as the plan carries them. Pure: what `plan/5` computes over this node's sample.
  """
  @spec estimate(Metadata.t(), [Metadata.topic_name()], effect(), effect(), map()) :: map()
  def estimate(%Metadata{} = metadata, topics, before, later, inputs) do
    sample = Retention.restrict(metadata, topics)
    old = expired(before.(sample), inputs)
    new = expired(later.(sample), inputs)
    starting = MapSet.difference(new, old)

    %{
      "records" => records(sample, starting),
      "records_kept" => records(sample, MapSet.difference(old, new)),
      "segments_expiring" => MapSet.size(starting)
    }
  end

  defp expired({metadata, policies}, inputs) do
    metadata
    |> Retention.plan(inputs.now_ms, inputs.global, policies, inputs.unresolved_max_age_ms)
    |> Map.fetch!(:expired)
    |> MapSet.new()
  end

  defp records(metadata, ids) do
    count =
      Enum.reduce(ids, 0, fn id, acc ->
        case Map.fetch(metadata.segments, id) do
          {:ok, %{length: length} = segment} when is_integer(length) -> acc + Holes.held(length, Metadata.lost(segment))
          _unknown -> acc
        end
      end)

    %{"count" => count, "relation" => "eq"}
  end

  defp iso8601(ms), do: ms |> DateTime.from_unix!(:millisecond) |> DateTime.to_iso8601()
end
