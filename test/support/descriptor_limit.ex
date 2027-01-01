defmodule Malachi.Test.DescriptorLimit do
  @moduledoc """
  A peer node that can really run out of file descriptors, for what no faulty store can show: which step of an
  operation meets the limit, and what it leaves behind. The limit belongs to the operating system process, so
  reaching it in the test node would fail every test running beside this one.
  """

  alias Malachi.Test.Distribution

  @limit 256

  @doc """
  Starts a peer allowed #{@limit} descriptors, with every module this needs already loaded (loading one takes a
  descriptor too). Linked to the calling test, and stopped with it.
  """
  @spec start_peer() :: pid()
  def start_peer do
    script = "ulimit -n #{@limit}; exec erl \"$@\""

    {:ok, peer, _node} =
      :peer.start_link(%{
        exec: {~c"/bin/sh", [~c"-c", String.to_charlist(script), ~c"erl"]},
        connection: :standard_io,
        args: [~c"-pa" | :code.get_path()]
      })

    {:ok, _apps} = :peer.call(peer, :application, :ensure_all_started, [:telemetry])
    :ok = :peer.call(peer, __MODULE__, :load_all, [], 60_000)
    ExUnit.Callbacks.on_exit(fn -> Distribution.stop_peer(peer) end)
    peer
  end

  @doc false
  def load_all do
    for app <- [:kernel, :stdlib, :elixir, :logger, :telemetry, :malachi] do
      _ = Application.load(app)
      _ = :code.ensure_modules_loaded(Application.spec(app, :modules))
    end

    :ok
  end

  @doc "Applies `{module, function, args}` on `peer` with only `spare` descriptors left to it."
  @spec apply_with(pid(), non_neg_integer(), {module(), atom(), [term()]}) :: term()
  def apply_with(peer, spare, mfa), do: :peer.call(peer, __MODULE__, :run, [spare, mfa], 30_000)

  @doc false
  def run(spare, {module, function, args}) do
    {freed, held} = Enum.split(take_all([]), spare)
    Enum.each(freed, &:file.close/1)

    try do
      apply(module, function, args)
    after
      Enum.each(held, &:file.close/1)
    end
  end

  @doc """
  Gives `peer` a `Malachi.Log.Manifest` whose `trusted/2` runs `body`, Elixir source, for a step that no number of
  descriptors left can fail alone. The other functions of the module are gone from the peer.
  """
  @spec replace_manifest(pid(), String.t()) :: :ok
  def replace_manifest(peer, body) do
    source = "defmodule Malachi.Log.Manifest do\ndef trusted(_manifest_path, _log_path) do\n#{body}\nend\nend"
    {:ok, _started} = :peer.call(peer, :application, :ensure_all_started, [:elixir])
    :peer.call(peer, Code, :put_compiler_option, [:ignore_module_conflict, true])
    [{Malachi.Log.Manifest, _beam}] = :peer.call(peer, Code, :compile_string, [source])
    :ok
  end

  @doc """
  Takes every descriptor left to this node, for as long as the calling process lives. They are kept in its dictionary,
  since a file nothing refers to is closed when it is collected.
  """
  @spec exhaust() :: :ok
  def exhaust do
    Process.put(__MODULE__, take_all([]))
    :ok
  end

  defp take_all(taken) do
    case :file.open(~c"/dev/null", [:read, :raw]) do
      {:ok, file} -> take_all([file | taken])
      {:error, :emfile} -> taken
    end
  end
end
