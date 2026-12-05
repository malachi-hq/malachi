defmodule Malachi.Cluster.GossipStrategyTest do
  # Runs the gossip strategy Malachi.Cluster.Topology wires, on loopback only: port 0, no multicast join, so no
  # datagram leaves the machine and parallel runs never share a port. Malachi.Cluster.TopologyTest stays pure.
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias Cluster.Strategy.State
  alias Malachi.Cluster.Topology

  # Already an atom here, so the strategy resolves it without creating anything.
  @known_peer :"gossip_smoke_peer@127.0.0.1"

  @doc false
  # The connect callback: tells the test which node the strategy would connect to, and reports success.
  def connected(test, node) do
    send(test, {:connect, node})
    true
  end

  test "heartbeats that are not exactly %{node: name@host} create no atom and the strategy keeps serving" do
    unique = System.unique_integer([:positive])
    extra_key = "gossip_smoke_extra_key_#{unique}@host"
    no_host = "gossip_smoke_no_host_#{unique}"

    # Baseline: neither name is an atom yet, or the assertions at the end would prove nothing.
    for name <- [extra_key, no_host], do: assert_raise(ArgumentError, fn -> String.to_existing_atom(name) end)

    port = start_gossip!()
    {:ok, sender} = :gen_udp.open(0, [:binary, ip: {127, 0, 0, 1}])
    on_exit(fn -> :gen_udp.close(sender) end)

    capture_log(fn ->
      # One sender socket, so the strategy reads the three in this order.
      for payload <- [
            heartbeat([{"node", extra_key}, {"extra", "x"}]),
            heartbeat([{"node", no_host}]),
            heartbeat([{"node", Atom.to_string(@known_peer)}])
          ] do
        :ok = :gen_udp.send(sender, {127, 0, 0, 1}, port, payload)
      end

      # The valid heartbeat arrives last: being told about it means the two before it were handled and dropped.
      assert_receive {:connect, @known_peer}, 2_000
    end)

    refute_received {:connect, _}

    # libcluster before 3.6.1 decoded these with binary_to_term and would have created both atoms.
    for name <- [extra_key, no_host], do: assert_raise(ArgumentError, fn -> String.to_existing_atom(name) end)
  end

  # The strategy and config Topology builds for gossip, moved to loopback, and the port it bound.
  defp start_gossip! do
    [{_topology, spec}] = Topology.build(%{strategy: :gossip, gossip_port: 0})
    config = Keyword.merge(spec[:config], if_addr: "127.0.0.1", multicast_addr: "127.0.0.1", broadcast_only: true)

    state = %State{
      topology: :gossip_smoke,
      connect: {__MODULE__, :connected, [self()]},
      disconnect: {__MODULE__, :connected, [self()]},
      list_nodes: {Node, :list, [:connected]},
      config: config
    }

    pid = start_supervised!({spec[:strategy], [state]})

    # The socket is found by type: the layout of the strategy's meta tuple changes between releases.
    {:ok, port} =
      :sys.get_state(pid).meta
      |> Tuple.to_list()
      |> Enum.find(&is_port/1)
      |> :inet.port()

    port
  end

  # "heartbeat::" and a map of atom keys to atom values in the external term format, written byte by byte:
  # term_to_binary would need the atoms, and creating them is what the test must not do.
  defp heartbeat(pairs) do
    body = for {key, value} <- pairs, into: <<>>, do: atom_ext(key) <> atom_ext(value)
    ["heartbeat::", <<131, 116, length(pairs)::32>>, body]
  end

  # SMALL_ATOM_UTF8_EXT
  defp atom_ext(text) when byte_size(text) < 256, do: <<119, byte_size(text)>> <> text
end
