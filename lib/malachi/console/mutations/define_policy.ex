defmodule Malachi.Console.Mutations.DefinePolicy do
  @moduledoc """
  `POST /api/v1/policies/:policy/define`, and its `dry_run`: defines, or replaces, a storage policy
  (`Malachi.Policies.define/4`), under the contract of `Malachi.Console.Mutation`.

  The body is `{"fields": {"<field>": value, ...}}`, the flat pairs every surface carries
  (`Malachi.Cluster.Policy.from_pairs/2`), plus `expected` on the apply. The whole definition is
  replaced: a field left out is gone.

  `expected` is the definition the name has now (`null` when nothing defines it): a definition changed by
  anyone since the dry run refuses the apply with `409`. It is also what the policy store's own compare and
  set checks, in the same command that replaces it (machine version 17), so a change between this check
  and the commit is refused there too. Defining touches the policy store alone, so nothing else is
  expected: the topics bound to the policy are read from the vnodes only to say what the change does
  (`topics` and the retention estimate), and when they cannot be read the plan says so (`topics` is `null`,
  `"estimate": "unavailable"`) rather than refusing a change a silent vnode has no part in.

  The dry run refuses, as the apply would, a definition the store's effective machine version does not
  admit and a store below version 17 (`409 errors.cluster.upgrade_pending`).
  """

  @behaviour Malachi.Console.Mutation

  alias Malachi.Console.Mutations.PolicyEffects
  alias Malachi.Policies

  @command {:define_policy, 4}
  @introduced 17

  @impl true
  def name, do: "policies.define"

  @impl true
  def parse([name], %{"fields" => %{} = fields} = body) when map_size(body) == 1 do
    with {:ok, policy} <- Policies.prepare_definition(name, Map.to_list(fields)),
         do: {:ok, %{name: name, policy: policy}}
  end

  def parse(_params, _body), do: {:error, :invalid_request}

  @impl true
  def plan(%{name: name, policy: policy}) do
    with :ok <- PolicyEffects.check_version(@command, @introduced),
         :ok <- PolicyEffects.validate(policy),
         {:ok, policies} <- PolicyEffects.policies() do
      bound = bound_if_read(name)
      current = Map.get(policies, name)
      changes = PolicyEffects.changes("policy:#{name}", current, policy)

      {body, extra} =
        PolicyEffects.plan(["policies"], changes, bound, &{&1, policies}, &{&1, Map.put(policies, name, policy)})

      {:ok,
       %{
         target: %{"policy" => name},
         expected: %{"definition" => PolicyEffects.definition(current)},
         plan: body,
         extra: extra,
         command: current,
         audit: %{
           target: PolicyEffects.audited_name(name),
           fields: Enum.map(changes, & &1["field"]),
           topics: if(bound == :unavailable, do: nil, else: PolicyEffects.bound_expected(bound)),
           records: body["records"]
         }
       }}
    end
  end

  # What the change reaches, when the vnodes say: a read that fails only leaves the plan without it.
  defp bound_if_read(name) do
    case PolicyEffects.bound(name) do
      {:ok, topics} -> topics
      {:error, {:bindings_unavailable, _reason}} -> :unavailable
    end
  end

  @impl true
  def apply(%{name: name, policy: policy}, plan, actor, audit_id) do
    with :ok <- Policies.define(name, policy, actor, expected: plan.command, audit_id: audit_id),
         do: {:ok, %{"policy" => name, "definition" => PolicyEffects.definition(policy)}}
  end

  @impl true
  def stale?(reason), do: reason == :policy_changed
end
