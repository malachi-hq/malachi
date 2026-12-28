defmodule Mix.Tasks.Malachi.Console.Export do
  @shortdoc "Generates the web console's interface texts from Malachi.I18n, or checks them"

  @moduledoc """
  #{@shortdoc}.

      mix malachi.console.export          # write the generated files
      mix malachi.console.export --check  # fail unless they match the catalogue, as CI does

  The texts of the interface, error messages included, live in `Malachi.I18n` with the rest of the node's. This
  task writes them to `assets/src/generated/i18n/<locale>.json`, one flat object of text by key for each locale, in
  key order, with the `%{name}` placeholders as they are. The console bundles those files, so it is built without
  Elixir.

  `--check` compares in memory and names every file that is missing or differs. The fix is to run the task without
  it and commit the result.

  `--root` points the task at another checkout. It exists for the tests, which run it against a scratch tree.
  """

  use Mix.Task

  alias Malachi.I18n

  @dir "assets/src/generated/i18n"
  @switches [check: :boolean, root: :string]

  @impl Mix.Task
  def run(argv) do
    {opts, _rest} = OptionParser.parse!(argv, strict: @switches)
    root = Keyword.get(opts, :root, File.cwd!())
    stale = Enum.reject(outputs(), fn {path, content} -> File.read(Path.join(root, path)) == {:ok, content} end)

    cond do
      stale == [] -> Mix.shell().info("console texts: every file matches the catalogue")
      Keyword.get(opts, :check, false) -> refuse(stale)
      true -> Enum.each(stale, fn {path, content} -> write(root, path, content) end)
    end
  end

  @doc "Every generated file, as `{path, content}`."
  @spec outputs() :: [{String.t(), String.t()}]
  def outputs do
    for locale <- I18n.available_locales() do
      texts = I18n.ui_keys() |> Enum.sort() |> Enum.map(&{&1, I18n.ui_t(&1, locale)})
      {Path.join(@dir, locale <> ".json"), Jason.encode!(Jason.OrderedObject.new(texts), pretty: true) <> "\n"}
    end
  end

  @spec refuse([String.t()]) :: no_return()
  defp refuse(stale) do
    Mix.raise(
      "these files do not match the interface catalogue, run mix malachi.console.export:\n\n" <>
        Enum.map_join(stale, "\n", fn {path, _content} -> "  " <> path end)
    )
  end

  defp write(root, path, content) do
    full = Path.join(root, path)
    File.mkdir_p!(Path.dirname(full))
    File.write!(full, content)
    Mix.shell().info("wrote #{path}")
  end
end
