defmodule Malachi.TopicsTest do
  # The broker and the audit log are the ones the application started: global state.
  use ExUnit.Case, async: false

  alias Malachi.AuditLog
  alias Malachi.DataPlaneRouter
  alias Malachi.LogApi
  alias Malachi.Topics

  doctest Malachi.Topics

  @moduletag :capture_log

  setup do
    topic = "topics-test-#{System.unique_integer([:positive])}"
    :ok = LogApi.create_topic(DataPlaneRouter.shard_for(topic), topic)
    %{topic: topic}
  end

  # Without the seams: the topology of record, the vnode's leader and this node's broker.
  test "a topic is looked at on its own vnode, and a delete of another one of the name is refused there", ctx do
    assert {:ok, view} = Topics.inspect_topic(ctx.topic)
    assert %{state: :active, ranges: %{active: 1, total: 1}, groups: %{count: 0, names: []}} = view

    assert Topics.delete(ctx.topic, view.root + 1, "topics-test", audit_id: "a1") == {:error, :topic_changed}
    assert Topics.inspect_topic(ctx.topic) == {:ok, view}

    _ = :sys.get_state(AuditLog)
    events = Enum.filter(AuditLog.get_events_by_user("topics-test"), &(&1.metadata.topic == ctx.topic))
    assert [%{event_type: :topic_deleted, status: :failure, metadata: metadata}] = events
    assert %{root: _, audit_id: "a1", reason: "topic_changed: " <> _} = metadata
  end

  test "the leader sums the vnode at low priority, which the request's own priority does not reach", ctx do
    {:ok, {vnode, _location}} = Malachi.Application.topic_vnode(ctx.topic)

    looked =
      Task.async(fn ->
        {:ok, _view} = Topics.inspect_here(vnode, ctx.topic)
        Process.info(self(), :priority)
      end)

    assert Task.await(looked) == {:priority, :low}
  end

  test "a malformed topic is refused by both, and audited by its size" do
    assert Topics.inspect_topic("a\nb") == {:error, :invalid_topic}
    assert Topics.delete("a\nb", 0, "topics-malformed") == {:error, :invalid_topic}
    _ = :sys.get_state(AuditLog)
    assert [%{metadata: %{topic: "<3 bytes>"}} | _] = AuditLog.get_events_by_user("topics-malformed")
  end
end
