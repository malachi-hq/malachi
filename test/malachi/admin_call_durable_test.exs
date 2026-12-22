defmodule Malachi.AdminCallDurableTest do
  @moduledoc """
  `Malachi.AdminCall.audit_durably/6` against the application's audit log, which these tests take away and
  give back: not async, so no other test sees it missing.
  """
  use ExUnit.Case, async: false

  alias Malachi.AdminCall

  defp actor, do: "durable_#{System.unique_integer([:positive])}"

  test "answers the entry's id once the entry is in the trail, with no wait for a flush" do
    actor = actor()

    assert {:ok, event_id} =
             AdminCall.audit_durably(:purge_request_recorded, actor, "record_purge_request", :ok, %{request_id: "R"})

    # no :sys.get_state: the call has already handled the event
    assert [event] = Malachi.AuditLog.get_events_by_user(actor)

    assert %{event_id: ^event_id, event_type: :purge_request_recorded, status: :success, metadata: %{request_id: "R"}} =
             event

    assert %{event_id: ^event_id, username: ^actor} = Malachi.AuditLog.get_event(event_id)
  end

  test "each entry gets its own id" do
    actor = actor()
    assert {:ok, first} = AdminCall.audit_durably(:purge_request_recorded, actor, "r", :ok, %{})
    assert {:ok, second} = AdminCall.audit_durably(:purge_request_recorded, actor, "r", :ok, %{})
    assert first != second
  end

  test "the client address given as :ip is the entry's, and none is recorded without it" do
    actor = actor()
    assert {:ok, with_ip} = AdminCall.audit_durably(:purge_request_recorded, actor, "r", :ok, %{}, ip: {10, 0, 0, 7})
    assert {:ok, without} = AdminCall.audit_durably(:purge_request_recorded, actor, "r", :ok, %{})

    assert %{ip: "10.0.0.7"} = Malachi.AuditLog.get_event(with_ip)
    assert %{ip: unknown} = Malachi.AuditLog.get_event(without)
    refute unknown == "10.0.0.7"
  end

  test "a refusal is recorded as a failure with its rendered reason, like audit/6" do
    actor = actor()

    assert {:ok, _event_id} =
             AdminCall.audit_durably(:topic_purged, actor, "purge_topic", {:error, :no_such_topic}, %{})

    assert [%{status: :failure, metadata: %{reason: "no_such_topic"}}] = Malachi.AuditLog.get_events_by_user(actor)
  end

  test "an id the memory does not hold is nil" do
    assert Malachi.AuditLog.get_event("no-such-event") == nil
  end

  test "an audit log that is not running is :audit_unavailable, where a cast would be dropped unseen" do
    pid = Process.whereis(Malachi.AuditLog)
    true = Process.unregister(Malachi.AuditLog)

    try do
      assert AdminCall.audit_durably(:purge_request_recorded, actor(), "r", :ok, %{}) == {:error, :audit_unavailable}
    after
      true = Process.register(pid, Malachi.AuditLog)
    end
  end

  test "an audit log that does not answer in time is :audit_unavailable" do
    :ok = :sys.suspend(Malachi.AuditLog)

    try do
      assert AdminCall.audit_durably(:purge_request_recorded, actor(), "r", :ok, %{}, timeout: 100) ==
               {:error, :audit_unavailable}
    after
      :ok = :sys.resume(Malachi.AuditLog)
    end
  end
end
