defmodule Mix.Tasks.Malachi.Console.ExportTest do
  # Not async: Mix.shell/1 is global process state.
  use ExUnit.Case, async: false

  alias Malachi.I18n
  alias Mix.Tasks.Malachi.Console.Export

  @moduletag :tmp_dir

  setup do
    shell = Mix.shell()
    Mix.shell(Mix.Shell.Process)
    on_exit(fn -> Mix.shell(shell) end)
  end

  defp texts(root, locale),
    do: root |> Path.join("assets/src/generated/i18n/#{locale}.json") |> File.read!() |> Jason.decode!()

  test "writes every interface text in every locale, placeholders kept, and a second run changes nothing",
       %{tmp_dir: root} do
    Export.run(["--root", root])
    assert_received {:mix_shell, :info, ["wrote assets/src/generated/i18n/en_US.json"]}
    assert_received {:mix_shell, :info, ["wrote assets/src/generated/i18n/pt_BR.json"]}

    for locale <- I18n.available_locales() do
      assert root |> texts(locale) |> Map.keys() |> Enum.sort() == Enum.sort(I18n.ui_keys())
    end

    assert texts(root, "en_US")["errors.http.not_found"] == "Nothing is served at this address."
    assert texts(root, "pt_BR")["errors.auth.missing_role"] =~ "%{required_role}"

    Export.run(["--root", root])
    refute_received {:mix_shell, :info, ["wrote " <> _path]}
  end

  test "--check passes on fresh files and names the ones that are missing or differ", %{tmp_dir: root} do
    missing = assert_raise Mix.Error, fn -> Export.run(["--root", root, "--check"]) end
    assert missing.message =~ "en_US.json"
    assert missing.message =~ "pt_BR.json"
    assert File.ls!(root) == []

    Export.run(["--root", root])
    Export.run(["--root", root, "--check"])
    assert_received {:mix_shell, :info, ["console texts: every file matches the catalogue"]}

    File.write!(Path.join(root, "assets/src/generated/i18n/pt_BR.json"), "{}")
    stale = assert_raise Mix.Error, fn -> Export.run(["--root", root, "--check"]) end
    assert stale.message =~ "pt_BR.json"
    refute stale.message =~ "en_US.json"
  end

  test "the committed files are current" do
    Export.run(["--check"])
  end
end
