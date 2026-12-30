defmodule Malachi.TuiWorkspaceTest do
  # What the terminal interface's own checks cannot see, because they run inside it: that the toolchain is named once
  # in effect (rust-toolchain.toml, the crates' rust-version and the container), that every tool the container
  # downloads is held to a digest for both architectures, and that CI builds and runs both binaries that ship.
  use ExUnit.Case, async: true

  alias Malachi.Test.WorkflowText

  @root Path.expand("../..", __DIR__)

  defp read(path), do: @root |> Path.join(path) |> File.read!()

  defp channel do
    [_, channel] = Regex.run(~r/^channel = "(\d+\.\d+\.\d+)"$/m, read("tui/rust-toolchain.toml"))
    channel
  end

  test "the container and the crates use the toolchain rust-toolchain.toml names" do
    assert read("tui/Dockerfile") =~ ~r/^FROM rust:#{Regex.escape(channel())}-alpine[\d.]+@sha256:[0-9a-f]{64}$/m
    assert read("tui/Cargo.toml") =~ ~s(rust-version = "#{channel()}")
  end

  test "each tool is pinned by digest, for both architectures, and installed" do
    tools =
      for line <- String.split(read("tui/tools.sha256"), "\n", trim: true) do
        assert [_, tool, arch] =
                 Regex.run(
                   ~r"^[0-9a-f]{64} https://github\.com/\S+/(cargo-[a-z-]+?)-[v\d.]*-?(aarch64|x86_64)-\S+$",
                   line
                 )

        {tool, arch}
      end

    names = tools |> Enum.map(&elem(&1, 0)) |> Enum.uniq() |> Enum.sort()
    assert Enum.sort(tools) == for(tool <- names, arch <- ~w(aarch64 x86_64), do: {tool, arch})
    assert read("tui/Dockerfile") =~ "for tool in #{Enum.join(names, " ")}; do"
  end

  test "the crates take their lints, version and license from the workspace, and none is published" do
    manifests = Path.wildcard(Path.join(@root, "tui/crates/*/Cargo.toml"))
    assert length(manifests) == 3

    for manifest <- manifests, text = File.read!(manifest) do
      assert text =~ "[lints]\nworkspace = true\n", manifest

      for key <- ~w(version edition rust-version license publish),
          do: assert(text =~ "#{key}.workspace = true", manifest)
    end

    assert read("tui/Cargo.toml") =~ "publish = false"
    assert read("tui/Cargo.toml") =~ ~s(unsafe_code = "forbid")
  end

  test "CI checks the interface, and builds and runs a binary for each architecture that ships" do
    runs =
      for step <- WorkflowText.steps(read(".github/workflows/ci.yml")), step.job == "tui", step.run != "" do
        assert step.continue_on_error == [] and step.conditions == [], step.name
        step.run
      end

    text = Enum.join(runs, "\n")
    assert text =~ "scripts/tui.sh check"

    for {platform, target} <- [{"linux/amd64", "x86_64"}, {"linux/arm64", "aarch64"}] do
      assert text =~ "scripts/tui.sh build #{target}-unknown-linux-musl"
      assert text =~ "scripts/tui-static-check.sh #{platform} tui/dist/#{target}-unknown-linux-musl/malachi-tui"
    end
  end
end
