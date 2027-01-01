defmodule DistProbeTest do
  # benchmark/support/dist_probe.exs reads a node's busy limit and counts the processes its VM suspends, on builds with
  # and without Malachi's own metrics for them. Two real VMs here: one that is probed, and a peer whose OS process is
  # stopped so the buffer towards it fills. Linux only, like everything that says how a Malachi node behaves.
  use ExUnit.Case, async: true

  @moduletag :linux
  @moduletag timeout: 120_000

  @probe Path.expand("../../benchmark/support/dist_probe.exs", __DIR__)
  @cookie "dist_probe_test"

  defp start_peer(name, args) do
    {:ok, peer, node} =
      :peer.start_link(%{
        name: :"#{name}_#{System.unique_integer([:positive])}",
        host: ~c"127.0.0.1",
        longnames: true,
        connection: :standard_io,
        args: [~c"-setcookie", String.to_charlist(@cookie) | args] ++ [~c"-pa" | :code.get_path()]
      })

    {:ok, _apps} = :peer.call(peer, :application, :ensure_all_started, [:elixir])
    {peer, node}
  end

  defp probe(command, node) do
    args = ["--hidden", "--name", "probe_#{System.unique_integer([:positive])}@127.0.0.1", "--cookie", @cookie]
    {out, 0} = System.cmd("elixir", args ++ [@probe, command, Atom.to_string(node)], stderr_to_stdout: true)
    [_, json] = Regex.run(~r/^DIST_PROBE (.*)$/m, out)
    Jason.decode!(json)
  end

  defp signal(os_pid, signal), do: {_out, 0} = System.cmd("kill", ["-#{signal}", os_pid])

  test "says the limit in force, and counts by second the processes a full buffer suspended" do
    {probed, node} = start_peer("probed", [~c"+zdbbl", ~c"2048"])
    {reader, reader_node} = start_peer("reader", [])
    assert :peer.call(probed, :net_kernel, :connect_node, [reader_node])
    monitor = {:peer.call(probed, :erlang, :whereis, [:init]), [:busy_dist_port]}
    :peer.call(probed, :erlang, :system_monitor, [elem(monitor, 0), elem(monitor, 1)])

    assert probe("start", node) == %{"limit_bytes" => 2048 * 1024}
    # the node's own system monitor is not taken
    assert :peer.call(probed, :erlang, :system_monitor, []) == monitor

    os_pid = reader |> :peer.call(:os, :getpid, []) |> List.to_string()
    signal(os_pid, "STOP")
    on_exit(fn -> System.cmd("kill", ["-CONT", os_pid], stderr_to_stdout: true) end)

    # each of three processes sends until the buffer is full, and is suspended there
    flood = ~s"""
    for _ <- 1..3, do: spawn(fn -> for _ <- 1..200, do: send({:nobody, :"#{reader_node}"}, :binary.copy("x", 1_000_000)) end)
    """

    :peer.call(probed, Code, :eval_string, [flood])
    Process.sleep(2_000)
    signal(os_pid, "CONT")

    assert %{"busy" => busy} = probe("stop", node)
    assert busy |> Map.values() |> Enum.sum() >= 3
    now = System.os_time(:second)
    assert Enum.all?(Map.keys(busy), &(String.to_integer(&1) in (now - 60)..now))

    # gone after a stop, so a second one has nothing to ask
    assert {_out, status} =
             System.cmd(
               "elixir",
               ~w(--hidden --name probe_again@127.0.0.1 --cookie #{@cookie} #{@probe} stop #{node}),
               stderr_to_stdout: true
             )

    assert status != 0
  end
end
