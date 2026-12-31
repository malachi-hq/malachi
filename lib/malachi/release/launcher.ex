defmodule Malachi.Release.Launcher do
  @moduledoc """
  Takes the Erlang distribution cookie off the command lines of `bin/malachi`.

  The launcher `mix release` writes hands the cookie to the VM as `--cookie`, which reaches the process as
  `-setcookie <cookie>`, and the arguments of a process are readable by every account of the machine. Whoever
  has the cookie and reaches the distribution port runs code on the node.

  So the release is built with a launcher that never passes it. The hook (`rel/env.sh.eex`) writes the cookie to
  `.erlang.cookie` in a directory only the node's user can enter and points `HOME` there, which is where Erlang
  reads it when no argument carries one. An arguments file would not do: `erl` expands it into the arguments of
  the process.

  `strip_cookie/1` is held to the template of the Elixir version in use: when a release of Elixir changes any
  place that names the cookie, the build stops, rather than shipping a launcher that still passes it.
  """

  @flag ~S(--cookie "$RELEASE_COOKIE")

  # Each text `mix release` writes, how many times it does, and what takes its place.
  @edits [
    # rpc (which stop, restart and pid go through) and remote
    {"--hidden #{@flag} \\\n", 2, "--hidden \\\n"},
    # start (and its iex and daemon forms) and eval
    {"\n       #{@flag} \\\n", 2, "\n"},
    # The fallback to the cookie baked into the release, and the export: the hook settles both.
    {~S|RELEASE_COOKIE="${RELEASE_COOKIE:-"$(cat "$RELEASE_ROOT/releases/COOKIE")"}"| <> "\nexport RELEASE_COOKIE\n", 1,
     ""}
  ]

  @doc """
  The release step (`steps:` in `mix.exs`), after `:assemble`: rewrites the launcher in place. Raises when the
  launcher is not the one `strip_cookie/1` knows, which stops the build.
  """
  @spec without_cookie(%{:path => Path.t(), :name => atom(), optional(atom()) => term()}) :: map()
  def without_cookie(%{path: path, name: name} = release) do
    launcher = Path.join([path, "bin", Atom.to_string(name)])

    case launcher |> File.read!() |> strip_cookie() do
      {:ok, text} ->
        # in place, so the file keeps its executable mode
        File.write!(launcher, text)
        release

      {:error, reason} ->
        raise "cannot take the cookie out of #{launcher}: #{reason}. Elixir's launcher changed; update #{inspect(__MODULE__)}"
    end
  end

  @doc "The launcher's text without any mention of the cookie, or why it is not the launcher this knows."
  @spec strip_cookie(String.t()) :: {:ok, String.t()} | {:error, String.t()}
  def strip_cookie(launcher) do
    with {:ok, text} <- Enum.reduce_while(@edits, {:ok, launcher}, &edit/2) do
      if text =~ "COOKIE", do: {:error, "it names the cookie somewhere else"}, else: {:ok, text}
    end
  end

  defp edit({from, times, to}, {:ok, text}) do
    case length(String.split(text, from)) - 1 do
      ^times -> {:cont, {:ok, String.replace(text, from, to)}}
      found -> {:halt, {:error, "expected #{times} of #{inspect(from)}, found #{found}"}}
    end
  end
end
