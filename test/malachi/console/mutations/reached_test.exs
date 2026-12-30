defmodule Malachi.Console.Mutations.ReachedTest do
  # What a stale refusal of a delete or a bind finds when planned again, and whether that is the state the request
  # asked for: `ra` sends a command again to the next member of the vnode when the first goes down, so the refusal
  # may be the request's own command, which already committed.
  use ExUnit.Case, async: true

  alias Malachi.Console.Mutations.BindTopicPolicy
  alias Malachi.Console.Mutations.DeleteTopic

  describe "a topic delete" do
    @plan %{command: %{root: 1}}

    test "reached when the topic is gone, or another was created under its name since" do
      assert DeleteTopic.reached?(%{topic: "orders"}, @plan, {:error, {:topic_not_found, "orders"}})
      assert DeleteTopic.reached?(%{topic: "orders"}, @plan, {:ok, %{command: %{root: 2}}})
    end

    test "not reached when the topic is still there under its root, or the read failed" do
      refute DeleteTopic.reached?(%{topic: "orders"}, @plan, {:ok, %{command: %{root: 1}}})
      refute DeleteTopic.reached?(%{topic: "orders"}, @plan, {:error, {:topic_not_found, "other"}})
      refute DeleteTopic.reached?(%{topic: "orders"}, @plan, {:error, :timeout})
    end
  end

  describe "a topic bind" do
    @plan %{command: %{root: 7, policy: "old"}}

    test "reached when the same topic is now bound to the policy asked for, or detached when that was asked" do
      assert BindTopicPolicy.reached?(%{topic: "t", policy: "new"}, @plan, {:ok, %{command: %{root: 7, policy: "new"}}})
      assert BindTopicPolicy.reached?(%{topic: "t", policy: nil}, @plan, {:ok, %{command: %{root: 7, policy: nil}}})
    end

    test "not reached when bound to another policy, on a topic created again, or when the plan was refused" do
      refute BindTopicPolicy.reached?(%{topic: "t", policy: "new"}, @plan, {:ok, %{command: %{root: 7, policy: "x"}}})
      refute BindTopicPolicy.reached?(%{topic: "t", policy: "new"}, @plan, {:ok, %{command: %{root: 8, policy: "new"}}})
      refute BindTopicPolicy.reached?(%{topic: "t", policy: "new"}, @plan, {:error, :no_such_topic})
    end
  end
end
