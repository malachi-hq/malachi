defmodule Malachi.Release.LauncherTest do
  # The launcher of the Elixir version running the suite is the fixture, so a version that changes it fails here
  # before it fails a build.
  use ExUnit.Case, async: true

  alias Malachi.Release.Launcher
  alias Mix.Tasks.Release.Init

  @moduletag :tmp_dir

  setup do
    {:ok, launcher: Init.cli_text()}
  end

  test "no command of the launcher names the cookie, and nothing else changes", %{launcher: launcher} do
    assert launcher =~ "--cookie"
    assert {:ok, text} = Launcher.strip_cookie(launcher)
    refute text =~ ~r/cookie/i

    # every line left is one of the launcher's own, in its order, but the two that only lose the flag
    kept = launcher |> String.replace(~S( --cookie "$RELEASE_COOKIE"), "") |> String.split("\n")
    assert String.split(text, "\n") -- kept == []

    assert length(String.split(launcher, "\n")) - length(String.split(text, "\n")) == 4
  end

  test "the shell still reads it", %{launcher: launcher, tmp_dir: dir} do
    {:ok, text} = Launcher.strip_cookie(launcher)
    path = Path.join(dir, "launcher")
    # what is left of the template once `mix release` renders it
    File.write!(path, String.replace(text, ~r/<%=.*?%>/, "rendered"))
    assert {"", 0} = System.cmd("sh", ["-n", path], stderr_to_stdout: true)
  end

  test "a launcher that passes the cookie fewer or more times is refused", %{launcher: launcher} do
    flag = "       --cookie \"$RELEASE_COOKIE\" \\\n"
    assert {:error, reason} = Launcher.strip_cookie(String.replace(launcher, flag, "", global: false))
    assert reason =~ "expected 2"
    assert reason =~ "found 1"

    assert {:error, _reason} = Launcher.strip_cookie(String.replace(launcher, flag, flag <> flag, global: false))
  end

  test "a launcher that names the cookie in a place this does not know is refused", %{launcher: launcher} do
    assert {:error, "it names the cookie somewhere else"} =
             Launcher.strip_cookie(launcher <> ~S(echo "$RELEASE_COOKIE") <> "\n")
  end

  describe "the release step" do
    defp release(dir, launcher) do
      File.mkdir_p!(Path.join(dir, "bin"))
      path = Path.join([dir, "bin", "malachi"])
      File.write!(path, launcher)
      File.chmod!(path, 0o755)
      {%{path: dir, name: :malachi}, path}
    end

    test "rewrites the launcher in place, still executable, and hands the release on", ctx do
      {release, path} = release(ctx.tmp_dir, ctx.launcher)
      assert Launcher.without_cookie(release) == release
      assert {:ok, File.read!(path)} == Launcher.strip_cookie(ctx.launcher)
      assert Bitwise.band(File.stat!(path).mode, 0o777) == 0o755
    end

    test "stops the build on a launcher it does not know, and leaves it as it was", ctx do
      {release, path} = release(ctx.tmp_dir, "#!/bin/sh\n")

      assert_raise RuntimeError, ~r/cannot take the cookie out of .*Elixir's launcher changed/, fn ->
        Launcher.without_cookie(release)
      end

      assert File.read!(path) == "#!/bin/sh\n"
    end

    test "runs between assembling the release and packing it" do
      steps = Mix.Project.config()[:releases][:malachi][:steps]
      assert [:assemble, step, :tar] = steps
      assert step == (&Launcher.without_cookie/1)
    end
  end
end
