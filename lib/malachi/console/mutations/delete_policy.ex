defmodule Malachi.Console.Mutations.DeletePolicy do
  @moduledoc """
  `POST /api/v1/policies/:policy/delete`, and its `dry_run`: deletes a storage policy
  (`Malachi.Policies.delete/3`), under the contract of `Malachi.Console.Mutation`.

  The body is `{"force": boolean}` (`false` when absent), plus `expected` on the apply. Without `force`, a
  policy any topic is bound to is refused, dry run included, as `409 errors.policies.policy_in_use` with
  `topics: {count, names}` (the first 100); with it, those topics are left bound to a name nothing defines,
  which `:retention_unresolved_policy_max_age_ms` bounds, and the plan says what that expires.

  `expected` is the same as `Malachi.Console.Mutations.DefinePolicy`'s: the definition and the bound topics.
  The bound topics read for the plan are the ones the delete is checked against (`bound:`), so the apply
  asks the vnodes once. A topic bound between that read and the commit is the window between two state
  machines `Malachi.Policies` documents: the store's compare and set covers the definition, not the
  bindings, which live on the vnodes.

  Deleting a name nothing defines changes nothing and is `200`. The dry run refuses a store below
  version 17, as the apply would.
  """

  @behaviour Malachi.Console.Mutation

  alias Malachi.Cluster.Policy
  alias Malachi.Console.Mutations.PolicyEffects

  @command {:delete_policy, 3}
  @introduced 17

  @impl true
  def name, do: "policies.delete"

  @impl true
  def parse([name], body) do
    with {:ok, force} <- force(body),
         :ok <- check_name(name),
         do: {:ok, %{name: name, force: force}}
  end

  defp check_name(name),
    do: if(Policy.valid_name?(name), do: :ok, else: {:error, :invalid_policy_name})

  defp force(body) when map_size(body) == 0, do: {:ok, false}
  defp force(%{"force" => force} = body) when is_boolean(force) and map_size(body) == 1, do: {:ok, force}
  defp force(_body), do: {:error, :invalid_request}

  @impl true
  def plan(%{name: name, force: force}) do
    with :ok <- PolicyEffects.check_version(@command, @introduced),
         {:ok, policies} <- PolicyEffects.policies(),
         {:ok, bound} <- PolicyEffects.bound(name),
         :ok <- unbound(bound, force) do
      current = Map.get(policies, name)
      changes = PolicyEffects.changes("policy:#{name}", current, nil)

      {body, extra} =
        PolicyEffects.plan(["policies"], changes, bound, &{&1, policies}, &{&1, Map.delete(policies, name)})

      {:ok,
       %{
         target: %{"policy" => name},
         expected: %{
           "definition" => PolicyEffects.definition(current),
           "bound_topics" => PolicyEffects.bound_expected(bound)
         },
         plan: body,
         extra: extra,
         command: %{definition: current, bound: bound},
         audit: %{
           target: PolicyEffects.audited_name(name),
           force: force,
           fields: Enum.map(changes, & &1["field"]),
           topics: PolicyEffects.bound_expected(bound),
           records: body["records"]
         }
       }}
    end
  end

  defp unbound([], _force), do: :ok
  defp unbound(_bound, true), do: :ok
  defp unbound(bound, false), do: {:error, {:policy_in_use, bound}}

  @impl true
  def apply(%{name: name, force: force}, plan, actor, audit_id) do
    opts = [force: force, expected: plan.command.definition, bound: plan.command.bound, audit_id: audit_id]
    with :ok <- Malachi.Policies.delete(name, actor, opts), do: {:ok, %{"policy" => name, "deleted" => true}}
  end

  @impl true
  def stale?(reason), do: reason == :policy_changed

  @doc """
  What the audit entry of a refused delete records of the topics it found: their count and digest, never
  their names, which the response carries (the first 100).
  """
  @impl true
  def audit_refusal({:policy_in_use, topics}), do: %{topics: PolicyEffects.bound_expected(topics)}
  def audit_refusal(_reason), do: %{}
end
