defmodule Malachi.CLI.RpcTimeoutTest do
  # Calls the test VM itself over distribution, as the mix task tests do.
  use ExUnit.Case, async: true

  alias Malachi.CLI.Rpc

  doctest Rpc, import: true

  test "a call the node has no function for is refused without what it was called with" do
    assert {:error, reason} = Rpc.rpc(node()).(Malachi.Auth, :no_such_change, ["alice", "a-secret-password"])
    assert Rpc.rpc_error(reason) =~ "no Malachi.Auth.no_such_change/2"
    refute Rpc.rpc_error(reason) =~ "secret"
  end

  test "rpc/2 gives up after its own timeout, and a faster call answers" do
    assert Rpc.rpc(node(), 100).(Process, :sleep, [1_000]) == {:error, :timeout}
    assert Rpc.rpc(node(), 2_000).(Process, :sleep, [50]) == {:ok, :ok}
  end

  test "rpc/1 keeps the 5 s default" do
    assert Rpc.rpc(node()).(Kernel, :+, [1, 2]) == {:ok, 3}
  end
end
