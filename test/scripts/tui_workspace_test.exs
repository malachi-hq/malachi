defmodule Malachi.TuiWorkspaceTest do
  # What the terminal interface's own checks cannot see, because they run inside it: that the toolchain is named once
  # in effect (rust-toolchain.toml, the crates' rust-version and the container), that every tool the container
  # downloads is held to a digest for both architectures, and that CI builds and runs both binaries that ship.
  use ExUnit.Case, async: true

  alias Malachi.Test.TmpDir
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

  test "the image is built with the same toolchain image and the same compiler packages as the checks" do
    [_, checked] = Regex.run(~r/^FROM (rust:\S+)$/m, read("tui/Dockerfile"))
    dockerfile = read("Dockerfile")
    assert dockerfile =~ "FROM --platform=$BUILDPLATFORM #{checked} AS tui\n"
    packages = fn text -> ~r/\b(?:clang|lld|llvm)\d+\b/ |> Regex.scan(text) |> List.flatten() |> Enum.uniq() end
    assert packages.(dockerfile) == packages.(read("tui/Dockerfile"))
  end

  test "the image compiles the dependencies before it copies any source, and copies all the sources read" do
    [_, stage] = String.split(read("Dockerfile"), " AS tui\n", parts: 2)
    [stage, _] = String.split(stage, "\nFROM ", parts: 2)
    [dependencies, own] = String.split(stage, "\nCOPY tui/licenses.sh", parts: 2)
    assert dependencies =~ "cargo auditable build --release --locked"

    for manifest <- Path.wildcard(Path.join(@root, "tui/crates/*/Cargo.toml")) do
      crate = manifest |> Path.dirname() |> Path.basename()
      assert dependencies =~ "COPY tui/crates/#{crate}/Cargo.toml crates/#{crate}/\n"
    end

    refute dependencies =~ ~r"^COPY tui/crates crates$"m
    refute dependencies =~ ~r"^COPY assets"m

    read_when_compiled =
      for source <- Path.wildcard(Path.join(@root, "tui/crates/*/src/**/*.rs")),
          [code | _] = source |> File.read!() |> String.split("#[cfg(test)]\nmod tests"),
          [_, path] <- Regex.scan(~r/include_(?:str|bytes)!\("([^"]+)"\)/, code),
          do: path |> Path.expand(Path.dirname(source)) |> Path.relative_to(@root)

    assert "assets/src/keymap.json" in read_when_compiled

    for path <- read_when_compiled do
      assert own =~ "COPY #{path} " or own =~ "COPY #{Path.dirname(path)} ", "the image does not copy #{path}"
    end
  end

  test "the archive of a release holds the binary and the licenses, and only a real version is packed" do
    dir = TmpDir.path("tui-package")
    on_exit(fn -> File.rm_rf!(dir) end)
    built = Path.join(dir, "dist/aarch64-unknown-linux-musl")
    File.mkdir_p!(built)
    File.write!(Path.join(built, "malachi-tui"), "binary")
    File.write!(Path.join(built, "THIRD-PARTY-LICENSES.txt"), "licenses")

    pack = fn version, arch ->
      System.cmd(Path.join(@root, "scripts/tui-package.sh"), [version, arch, Path.join(dir, "out")],
        env: [{"TUI_DIST", Path.join(dir, "dist")}],
        stderr_to_stdout: true
      )
    end

    name = "malachi-tui-1.2.3-aarch64-linux-musl"
    assert {_, 0} = pack.("1.2.3", "aarch64")
    {listed, 0} = System.cmd("tar", ["-tzf", Path.join(dir, "out/#{name}.tar.gz")])

    assert listed |> String.split("\n", trim: true) |> Enum.sort() ==
             Enum.map(["", "LICENSE", "THIRD-PARTY-LICENSES.txt", "malachi-tui"], &"#{name}/#{&1}")

    assert {_, 1} = pack.("1.2.3", "x86_64")

    for {version, arch} <- [{"../1", "aarch64"}, {"", "aarch64"}, {"1.2.3", "riscv64"}],
        do: assert({_, 64} = pack.(version, arch))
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
      assert text =~ "scripts/tui-package.sh 0.0.0 #{target} "
    end
  end
end
