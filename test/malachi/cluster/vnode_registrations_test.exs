defmodule Malachi.Cluster.VnodeRegistrationsTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias Malachi.Cluster.VnodeRegistrations

  defp probe(answers) do
    fn node, vnode_ids ->
      case Map.fetch!(answers, node) do
        :silent -> {:error, :nodedown}
        :slow -> Process.sleep(:infinity)
        uids -> {:ok, Map.new(vnode_ids, &{&1, Map.get(uids, &1, :undefined)})}
      end
    end
  end

  describe "verdicts/4" do
    test "every node answered and none registers it: the one verdict on which a vnode may be formed" do
      {verdicts, failed} = VnodeRegistrations.verdicts([:a, :b], [:v0], 200, probe(%{a: %{}, b: %{}}))
      assert verdicts == %{v0: :none}
      assert failed == %{}
    end

    test "a registration on any node wins, a minority one included, and silence elsewhere does not hide it" do
      {verdicts, failed} =
        VnodeRegistrations.verdicts([:a, :b, :c], [:v0, :v1], 200, probe(%{a: %{v0: "uid"}, b: :silent, c: %{}}))

      assert verdicts == %{v0: {:registered, [:a]}, v1: {:silent, [:b]}}
      assert Map.keys(failed) == [:b]
    end

    test "a node that does not answer in time is silent" do
      {verdicts, failed} = VnodeRegistrations.verdicts([:a, :b], [:v0], 50, probe(%{a: %{}, b: :slow}))
      assert verdicts == %{v0: {:silent, [:b]}}
      assert Map.has_key?(failed, :b)
    end

    test "the universe is asked once per node, whatever it repeats" do
      parent = self()
      counting = fn node, ids -> send(parent, {:asked, node}) && {:ok, Map.new(ids, &{&1, :undefined})} end
      {_verdicts, _failed} = VnodeRegistrations.verdicts([:a, :a, :b], [:v0], 200, counting)
      assert_received {:asked, :a}
      refute_received {:asked, :a}
    end
  end

  describe "registered_uids/3 and the default probe" do
    test "this node answers through :erpc" do
      vnode = :"vr_none_#{System.unique_integer([:positive])}"
      assert VnodeRegistrations.registered_uids(node(), [vnode], 1_000) == {:ok, %{vnode => :undefined}}
      assert {%{v: :none}, %{}} = fake_default(vnode)
    end

    test "a node that cannot be reached is an error, not an exception" do
      assert {:error, _reason} = VnodeRegistrations.registered_uids(:"nowhere@127.0.0.1", [:v0], 200)
    end
  end

  describe "warn_failures/3" do
    @key :vnode_member_repair_probe_failed

    test "logs a failure once per node and reason, and again when the reason changes" do
      log = capture_log(fn -> send(self(), {:state, VnodeRegistrations.warn_failures(%{a: :x}, %{}, @key)}) end)
      assert log =~ ":a"
      assert_received {:state, %{a: :x} = state}

      refute capture_log(fn -> VnodeRegistrations.warn_failures(%{a: :x}, state, @key) end) =~ ":x"
      assert capture_log(fn -> VnodeRegistrations.warn_failures(%{a: :y}, state, @key) end) =~ ":y"
    end
  end

  defp fake_default(vnode) do
    {verdicts, failed} = VnodeRegistrations.verdicts([node()], [vnode], 1_000)
    {%{v: Map.fetch!(verdicts, vnode)}, failed}
  end
end
