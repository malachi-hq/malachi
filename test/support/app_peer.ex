defmodule Malachi.Test.AppPeer do
  @moduledoc """
  A peer node running the whole Malachi application on its own, as a second server: its own listeners, users,
  sessions and audit log, on ports the operating system picks and directories of its own. For a test of what one
  node does to another through the application's real surfaces, such as a wire login on one that the other
  revokes. It forms no cluster with the test node, so the test says which nodes to ask (`:console_fanout`).
  """

  alias Malachi.Test.Distribution

  @doc "Starts the peer and the application on it, and stops both when the test exits."
  @spec start(String.t()) :: %{peer: pid(), node: node(), wire_port: :inet.port_number()}
  def start(prefix) do
    {peer, node, name} = Distribution.start_peer(prefix)
    directory = Path.join(System.tmp_dir!(), "malachi_app_peer_#{name}")

    ExUnit.Callbacks.on_exit(fn ->
      # again here, since the peer has to be down before its directory goes
      Distribution.stop_peer(peer)
      File.rm_rf!(directory)
    end)

    env =
      Keyword.merge(Application.get_all_env(:malachi),
        ra_data_dir: Path.join(directory, "ra"),
        log_data_dir: Path.join(directory, "log")
      )

    {:ok, _apps} = :erpc.call(node, :application, :ensure_all_started, [:elixir])
    :ok = :erpc.call(node, Application, :put_all_env, [[malachi: env, logger: [level: :error]]])
    {:ok, _apps} = :erpc.call(node, Application, :ensure_all_started, [:malachi], 60_000)
    %{peer: peer, node: node, wire_port: :erpc.call(node, Malachi.TCPAcceptorPool, :port, [])}
  end
end
