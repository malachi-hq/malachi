defmodule Malachi.Console.Mutations.FlagChange do
  @moduledoc """
  What `Malachi.Console.Mutations.EnableFlag` and `Malachi.Console.Mutations.PauseFlag` share: the plan of a change of a
  cluster flag (`Malachi.Flags`) in the shape of `Malachi.Console.Mutation`, and its result.

  `expected` is the state the flag was in. The plan body adds two members to the ones every plan has: `rollback_floor`,
  the release the apply has to accept, and `warning`, what accepting it means, in the node's language. Both are `null`
  for a change that ends no rollback.
  """

  alias Malachi.Flags

  @doc "Plans `action` on the flag called `name`."
  @spec plan(Flags.action(), String.t()) :: {:ok, Malachi.Console.Mutation.plan()} | {:error, term()}
  def plan(action, name) do
    with {:ok, plan} <- Flags.plan(action, name) do
      {:ok,
       %{
         target: target(plan),
         expected: %{"state" => Atom.to_string(plan.from)},
         plan: body(plan),
         command: plan,
         audit: %{flag: plan.flag, from: plan.from, to: plan.to, rollback_floor: plan.floor}
       }}
    end
  end

  @doc "Applies what `plan/2` planned."
  @spec apply(Malachi.Console.Mutation.plan(), String.t() | nil, String.t(), String.t()) ::
          {:ok, map()} | {:error, term()}
  def apply(%{command: plan, target: target}, accept_floor, actor, audit_id) do
    with {:ok, changed} <- Flags.change(plan, accept_floor, actor, audit_id: audit_id) do
      {:ok,
       Map.merge(target, %{"state" => Atom.to_string(changed.state), "adoption" => Atom.to_string(changed.adoption)})}
    end
  end

  defp target(%{flag: flag}), do: %{"flag" => Atom.to_string(flag)}

  defp body(%{flag: flag} = plan) do
    %{
      "state_machines" => ["cluster_flags"],
      "changes" => changes(plan, "cluster_flag:#{flag}"),
      "segments_sealed" => [],
      "copies_fenced" => [],
      "cursors_moved" => [],
      "topics" => %{"count" => 0, "names" => []},
      "records" => %{"count" => 0, "relation" => "eq"},
      "rollback_floor" => plan.floor,
      "warning" => plan.warning
    }
  end

  defp changes(%{from: state, to: state}, _object), do: []

  defp changes(%{from: from, to: to}, object),
    do: [%{"object" => object, "field" => "state", "from" => Atom.to_string(from), "to" => Atom.to_string(to)}]
end
