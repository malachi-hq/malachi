defmodule Malachi.Console.Mutations.PolicyMutationApplyTest do
  # async: false: the policy store and the topics are node global.
  use ExUnit.Case, async: false

  alias Malachi.Cluster.PolicyStore
  alias Malachi.Console.Mutations.BindTopicPolicy
  alias Malachi.Console.Mutations.DefinePolicy
  alias Malachi.Console.Mutations.DeletePolicy
  alias Malachi.DataPlaneRouter
  alias Malachi.LogApi
  alias Malachi.Policies

  # Each apply submits the state its plan read as the state machine's own expectation: a change committed
  # between the plan and the submit is refused by the state machine, not only by the console's comparison.

  setup do
    suffix = System.unique_integer([:positive])
    name = "apply_policy_#{suffix}"
    topic = "apply-topic-#{suffix}"
    :ok = LogApi.create_topic(DataPlaneRouter.shard_for(topic), topic)
    :ok = Policies.define(name, [{"retention.max_age_ms", 60_000}], "cli@test")
    on_exit(fn -> PolicyStore.delete(name) end)
    %{name: name, topic: topic}
  end

  test "a definition replaced after the plan refuses the define", %{name: name} do
    {:ok, request} = DefinePolicy.parse([name], %{"fields" => %{"retention.max_age_ms" => 120_000}})
    {:ok, plan} = DefinePolicy.plan(request)

    :ok = Policies.define(name, [{"retention.max_age_ms", 90_000}], "cli@test")

    assert DefinePolicy.apply(request, plan, "apply_tester", "audit-define") == {:error, :policy_changed}
    assert {:ok, %{^name => %{retention: %{max_age_ms: 90_000}}}} = PolicyStore.fetch_all()
  end

  test "a definition replaced after the plan refuses the delete", %{name: name} do
    {:ok, request} = DeletePolicy.parse([name], %{})
    {:ok, plan} = DeletePolicy.plan(request)

    :ok = Policies.define(name, [{"retention.max_age_ms", 90_000}], "cli@test")

    assert DeletePolicy.apply(request, plan, "apply_tester", "audit-delete") == {:error, :policy_changed}
    assert {:ok, %{^name => _still_defined}} = PolicyStore.fetch_all()
  end

  test "a binding changed after the plan refuses the bind", %{name: name, topic: topic} do
    {:ok, request} = BindTopicPolicy.parse([topic], %{"policy" => name})
    {:ok, plan} = BindTopicPolicy.plan(request)

    other = name <> "_other"
    :ok = Policies.define(other, [], "cli@test")
    on_exit(fn -> PolicyStore.delete(other) end)
    :ok = Policies.bind(topic, other, "cli@test")

    assert BindTopicPolicy.apply(request, plan, "apply_tester", "audit-bind") == {:error, :binding_changed}
    assert {:ok, %{policy: ^other}} = Malachi.Application.topic_binding(topic)
  end
end
