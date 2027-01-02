defmodule RetentionMutationsTest do
  # test/support/retention_mutations holds what scripts/docker-retention-chaos.sh applies to the broker to prove that
  # each phase still notices when the guard it certifies is gone. Nothing compiles the patches, so a change to the files
  # they touch could leave one behind unnoticed until a drill fails to build: here they still apply, and the trees they
  # produce still compile.
  use ExUnit.Case, async: true

  @root Path.expand("../..", __DIR__)
  @dir Path.join(@root, "test/support/retention_mutations")

  # The one file each mutation changes.
  @touched %{
    "no_orphan_sweep" => "lib/malachi/retention/orphan_sweeper.ex",
    "no_pin" => "lib/malachi/cluster/retention.ex",
    "no_zero_length_guard" => "lib/malachi/broker/segment_read.ex",
    "unconditional_delete" => "lib/malachi/retention/expirer.ex"
  }

  setup_all do
    System.find_executable("git") || flunk("git is required to check test/support/retention_mutations")
    :ok
  end

  test "the drill knows every mutation there is" do
    on_disk = for path <- Path.wildcard(Path.join(@dir, "*.patch")), do: Path.basename(path, ".patch")
    assert on_disk == @touched |> Map.keys() |> Enum.sort()

    drill = File.read!(Path.join(@root, "scripts/docker-retention-chaos.sh"))
    for name <- on_disk, do: assert(drill =~ ~r/^  #{name}\) CONTROLLED=/m)
  end

  for {name, file} <- @touched do
    @mutation name
    @file_touched file

    test "#{name} applies, touches only its file, and carries the marker the drill looks for" do
      patch = Path.join(@dir, @mutation <> ".patch")
      assert {output, status} = git(["apply", "--check", patch])
      assert status == 0, "#{@mutation} no longer applies; rebase it onto lib/:\n#{output}"
      assert {numstat, 0} = git(["apply", "--numstat", patch])

      assert [[_added, _removed, @file_touched]] =
               for(line <- String.split(numstat, "\n", trim: true), do: String.split(line, "\t"))

      assert File.read!(patch) =~ ~r/^\+ +# chaos mutation: #{@mutation}$/m
    end
  end

  # One tree for the four, each with its own file, so they apply together and compile once. The copy sits under this
  # repository (tmp/), so git is kept from finding the repository around it, as the drill does.
  @tag :tmp_dir
  @tag timeout: 180_000
  test "the trees they produce compile, warnings included", %{tmp_dir: dir} do
    for path <- ~w(mix.exs mix.lock config lib priv), do: File.cp_r!(Path.join(@root, path), Path.join(dir, path))
    File.mkdir_p!(Path.join(dir, "_build"))
    File.cp_r!(Path.join([@root, "_build", "test"]), Path.join([dir, "_build", "test"]))
    File.ln_s!(Path.join(@root, "deps"), Path.join(dir, "deps"))
    env = [{"GIT_CEILING_DIRECTORIES", Path.dirname(dir)}, {"MIX_ENV", "test"}]

    for name <- Map.keys(@touched) do
      patch = Path.join(@dir, name <> ".patch")
      assert {output, status} = System.cmd("git", ["apply", patch], cd: dir, env: env, stderr_to_stdout: true)
      assert status == 0, "#{name} does not apply to a copy of the tree:\n#{output}"
    end

    assert {output, status} =
             System.cmd("mix", ["compile", "--warnings-as-errors"], cd: dir, env: env, stderr_to_stdout: true)

    assert status == 0, "the mutated tree does not compile:\n#{output}"
  end

  defp git(args), do: System.cmd("git", args, cd: @root, stderr_to_stdout: true)
end
