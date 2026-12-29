defmodule Malachi.Test.BootedPeer do
  @moduledoc """
  A peer node that boots the whole application under a name and directories the test chooses, so booting it
  again with the same name and directories is a restart (`ra` keeps a node's state under its name). For the
  tests of what the boot itself decides: a refusal (`Malachi.StartupRefusal` halts the peer), a node joining a
  running cluster, a node told to shrink.
  """

  alias Malachi.Test.Distribution
  alias Malachi.Test.PollingHelper

  @doc """
  Boots `name` over `log_dir` and `ra_dir` with this suite's configuration and `overrides`, `before_boot` run on
  the peer first. Answers `{node, result}`, the result being what `Application.ensure_all_started/2` answered, or
  `:halted` when the peer went down during the boot. `timeout` bounds the boot.
  """
  @spec boot(atom(), Path.t(), Path.t(), keyword(), (node() -> :ok), timeout()) :: {node(), term()}
  def boot(name, log_dir, ra_dir, overrides \\ [], before_boot \\ fn _node -> :ok end, timeout \\ 60_000) do
    node = prepare(name, log_dir, ra_dir, overrides, before_boot)
    {node, start_app(node, timeout)}
  end

  @doc """
  The first half of `boot/6`: the peer started and configured, linked to the calling process, the application
  not started yet. For a boot that waits (a node joining a cluster), started apart with `start_app/2`.
  """
  @spec prepare(atom(), Path.t(), Path.t(), keyword(), (node() -> :ok)) :: node()
  def prepare(name, log_dir, ra_dir, overrides \\ [], before_boot \\ fn _node -> :ok end) do
    {peer, node} = start_named(name)
    ExUnit.Callbacks.on_exit(fn -> Distribution.stop_peer(peer) end)

    env =
      Application.get_all_env(:malachi)
      |> Keyword.merge(log_data_dir: log_dir, ra_data_dir: ra_dir)
      |> Keyword.merge(overrides)

    :ok = :erpc.call(node, Application, :put_all_env, [[malachi: env]])
    :ok = before_boot.(node)
    node
  end

  @doc "Starts the application on a prepared `node`, answering as `boot/6` does."
  @spec start_app(node(), timeout()) :: term()
  def start_app(node, timeout \\ 60_000) do
    :erpc.call(node, Application, :ensure_all_started, [:malachi], timeout)
  catch
    :error, {:erpc, :noconnection} -> :halted
  end

  @doc "The node `name` is booted as on this host."
  @spec node_of(atom()) :: node()
  def node_of(name), do: :"#{name}@127.0.0.1"

  @doc """
  Starts a peer named `name`. A name a stopped peer held can stay registered in epmd for a moment after the
  node is gone, and a peer started under it then never comes up (`:peer.start_link/1` exits with a timeout
  rather than answering an error), so the name is waited free first.
  """
  @spec start_named(atom()) :: {pid(), node()}
  def start_named(name) do
    PollingHelper.wait_until!(fn -> :erl_epmd.port_please(Atom.to_charlist(name), ~c"127.0.0.1") == :noport end)
    {:ok, peer, node} = :peer.start_link(%{name: name, host: ~c"127.0.0.1", longnames: true})
    :ok = :erpc.call(node, :code, :add_paths, [:code.get_path()])
    {peer, node}
  end

  @doc "Stops `node` as a restart does, not as a crash: the application stops and `ra` closes its files."
  @spec stop_gracefully(node()) :: :ok
  def stop_gracefully(node) do
    true = Node.monitor(node, true)
    :ok = :erpc.call(node, :init, :stop, [])

    receive do
      {:nodedown, ^node} -> :ok
    after
      60_000 -> raise "#{node} did not stop"
    end
  end
end
