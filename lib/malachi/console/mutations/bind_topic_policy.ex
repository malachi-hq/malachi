defmodule Malachi.Console.Mutations.BindTopicPolicy do
  @moduledoc """
  `POST /api/v1/topics/:topic/policy/bind`, and its `dry_run`: binds a topic to a storage policy, or
  detaches it with `null` (`Malachi.Policies.bind/4`), under the contract of `Malachi.Console.Mutation`.

  The body is `{"policy": "<name>"}` or `{"policy": null}`, plus `expected` on the apply.

  `expected` is the topic's binding as the vnode the ring routes it to holds it, the one the bind is
  submitted to (`Malachi.Metadata.binding/2`): its root range,
  which tells a topic apart from one deleted and created again under its name, and the policy it is bound
  to. Alongside it, the definition of the policy it is being bound to (`null` when detaching). A binding
  changed since the dry run, or a topic created again, refuses the apply with `409`; the binding is also
  what the vnode's own compare and set checks, in the same command that binds it (machine version 17).
  The definition lives in another state machine, the policy store, and is checked before the bind is
  submitted: the window between the two is the one `Malachi.Policies` documents.

  The dry run reads the binding from the vnode but does not promise the vnode's machine version: during a
  rolling upgrade the apply may still answer `409 errors.cluster.upgrade_pending`.
  """

  @behaviour Malachi.Console.Mutation

  alias Malachi.AdminCall
  alias Malachi.Cluster.Policy
  alias Malachi.Console.Mutations.PolicyEffects

  @impl true
  def name, do: "topics.policy.bind"

  @impl true
  def parse([topic], %{"policy" => policy} = body) when map_size(body) == 1 do
    with :ok <- AdminCall.check_topic(topic),
         :ok <- check_policy(policy),
         do: {:ok, %{topic: topic, policy: policy}}
  end

  def parse(_params, _body), do: {:error, :invalid_request}

  defp check_policy(nil), do: :ok
  defp check_policy(name), do: if(Policy.valid_name?(name), do: :ok, else: {:error, :invalid_policy_name})

  @impl true
  def plan(%{topic: topic, policy: name}) do
    with {:ok, binding} <- read_binding(topic),
         {:ok, policies} <- PolicyEffects.policies(),
         {:ok, target} <- target(policies, name) do
      changes =
        if binding.policy == name,
          do: [],
          else: [%{"object" => "topic:#{topic}", "field" => "policy", "from" => binding.policy, "to" => name}]

      {body, extra} =
        PolicyEffects.plan(["metadata"], changes, [topic], &{&1, policies}, &{rebound(&1, topic, name), policies})

      {:ok,
       %{
         target: %{"topic" => topic},
         expected: %{
           "topic" => %{"root" => binding.root, "policy" => binding.policy},
           "definition" => PolicyEffects.definition(target)
         },
         plan: body,
         extra: extra,
         command: binding,
         audit: %{
           target: topic,
           from: PolicyEffects.audited_name(binding.policy),
           to: PolicyEffects.audited_name(name),
           records: body["records"]
         }
       }}
    end
  end

  # The sample bound as the change would bind it. One that does not list the topic yet has nothing of it to
  # expire, before or after.
  defp rebound(sample, topic, name) do
    if Map.has_key?(sample.topics, topic), do: put_in(sample.topics[topic].policy, name), else: sample
  end

  defp read_binding(topic) do
    case Malachi.Application.topic_binding(topic) do
      {:ok, nil} -> {:error, :no_such_topic}
      {:ok, binding} -> {:ok, binding}
      {:error, reason} -> {:error, {:bindings_unavailable, reason}}
    end
  end

  defp target(_policies, nil), do: {:ok, nil}

  defp target(policies, name) do
    case Map.fetch(policies, name) do
      {:ok, definition} -> {:ok, definition}
      :error -> {:error, :no_such_policy}
    end
  end

  @impl true
  def apply(%{topic: topic, policy: name}, plan, actor, audit_id) do
    with :ok <- Malachi.Policies.bind(topic, name, actor, expected: plan.command, audit_id: audit_id),
         do: {:ok, %{"topic" => topic, "policy" => name}}
  end

  @impl true
  def stale?(reason), do: reason in [:binding_changed, :no_such_topic]

  # The same topic (its root unchanged) now bound to the policy asked for is what the bind asked for: the refusal may
  # be its own command, sent again to another member after the first committed it.
  @impl true
  def reached?(%{policy: name}, plan, {:ok, fresh}),
    do: fresh.command.root == plan.command.root and fresh.command.policy == name

  def reached?(_request, _plan, _replan), do: false
end
