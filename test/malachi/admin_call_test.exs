defmodule Malachi.AdminCallTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias Malachi.AdminCall

  doctest Malachi.AdminCall

  describe "call/1" do
    test "returns what the function returns" do
      assert AdminCall.call(fn -> {:ok, 1} end) == {:ok, 1}
      assert AdminCall.call(fn -> {:error, :nope} end) == {:error, :nope}
    end

    test "turns a call timeout into {:error, :timeout}" do
      assert AdminCall.call(fn -> exit({:timeout, {GenServer, :call, []}}) end) == {:error, :timeout}
    end

    test "turns any other exit into {:error, {:broker_unavailable, reason}}" do
      assert AdminCall.call(fn -> exit(:noproc) end) == {:error, {:broker_unavailable, :noproc}}
    end
  end

  describe "name?/1" do
    test "takes 1 to 255 bytes of text, spaces and accents included" do
      for good <- ["a", "billing team", "cobrança", String.duplicate("a", 255)], do: assert(AdminCall.name?(good), good)
      assert AdminCall.max_name_bytes() == 255
    end

    test "refuses what is empty, too long, not text or not a string" do
      for bad <- ["", String.duplicate("a", 256), <<0xFF>>, "a\nb", "a\u202Eb", "a\u2028b", nil, 42, ["a"], %{}, :a],
          do: refute(AdminCall.name?(bad), inspect(bad))
    end
  end

  describe "check_topic/1" do
    test "accepts a name the control plane accepts and refuses anything else" do
      assert AdminCall.check_topic("events") == :ok
      assert AdminCall.check_topic("Orders_v2.eu-1") == :ok
      assert AdminCall.check_topic("") == {:error, :invalid_topic}
      assert AdminCall.check_topic(nil) == {:error, :invalid_topic}
      assert AdminCall.check_topic(:events) == {:error, :invalid_topic}
    end

    test "refuses what would forge a log line or escape a directory" do
      for bad <- ["a\nb", "a b", "a/b", "..", ".", "t%{actor}", "caf\u00e9", <<0>>, "a\u202Eb"] do
        assert AdminCall.check_topic(bad) == {:error, :invalid_topic}, "accepted #{inspect(bad)}"
      end
    end

    test "accepts up to 255 bytes and refuses 256" do
      assert AdminCall.check_topic(String.duplicate("a", 255)) == :ok
      assert AdminCall.check_topic(String.duplicate("a", 256)) == {:error, :invalid_topic}
    end
  end

  describe "log/3" do
    # capture_log captures every process's lines, and this module is async, so another test's line can
    # land in a capture: each assertion looks for this test's own line, never for an empty capture.
    test "logs the I18n line for :ok and {:ok, _}, nothing for a refusal" do
      bindings = [topic: "log-#{System.unique_integer([:positive])}", policy: "p", actor: "a"]
      line = Malachi.I18n.t(:topic_policy_bound, bindings)

      assert capture_log(fn -> AdminCall.log(:ok, :topic_policy_bound, bindings) end) =~ line
      assert capture_log(fn -> AdminCall.log({:ok, %{}}, :topic_policy_bound, bindings) end) =~ line
      refute capture_log(fn -> AdminCall.log({:error, :x}, :topic_policy_bound, bindings) end) =~ bindings[:topic]
    end
  end

  describe "audit/6" do
    test "records success for :ok and {:ok, _} and failure with the rendered reason" do
      assert :ok = AdminCall.audit(:topic_policy_bound, "tester", "bind_topic_policy", :ok, %{topic: "t"})
      assert :ok = AdminCall.audit(:topic_policy_bound, "tester", "bind_topic_policy", {:ok, 1}, %{topic: "t"})

      assert :ok =
               AdminCall.audit(:topic_policy_bound, "tester", "bind_topic_policy", {:error, :x}, %{}, fn :x ->
                 "rendered"
               end)
    end
  end

  describe "reason_string/1" do
    test "renders the shared refusals" do
      assert AdminCall.reason_string(:timeout) =~ "timeout: "
      assert AdminCall.reason_string({:unsupported_command, {:x, 1}, 9, 8}) =~ "unsupported_command: "
      assert AdminCall.reason_string({:broker_unavailable, :noproc}) == "{:broker_unavailable, :noproc}"
    end
  end
end
