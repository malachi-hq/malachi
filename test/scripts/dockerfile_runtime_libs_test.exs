defmodule DockerfileRuntimeLibsTest do
  # The release image ships OpenSSL and zlib from Alpine packages newer than the pinned base images, as
  # explicit minimum versions. The builder stage must install the patched OpenSSL because the runner copies
  # libssl.so.3 and libcrypto.so.3 from it, and that copy is what OTP's crypto NIF loads; the runner pins
  # the same packages plus zlib so the apk database image scanners read matches what ships. Dropping a
  # minimum, or turning it into a bare package name, would silently ship the vulnerable versions again.
  # The busybox packages, built from one source, share one minimum per architecture, held here like the
  # OpenSSL one. aarch64 has its own while Alpine publishes no newer package for it. The busybox versions the
  # VEX statements name are those minimums: moving a minimum without the VEX fails.
  # The check is against the Dockerfile, not the image, so a base digest that installs a newer busybox
  # than the minimum is not caught here.
  use ExUnit.Case, async: true

  @dockerfile Path.expand("../../Dockerfile", __DIR__)
  @vex Path.expand("../../.vex/malachi.openvex.json", __DIR__)

  @openssl ["libssl3>=3.5.10-r0", "libcrypto3>=3.5.10-r0"]
  @zlib "zlib>=1.4-r0"
  @busybox ~w(busybox busybox-binsh ssl_client)
  @busybox_minimums %{"aarch64" => "1.38.0-r9", "*" => "1.38.0-r13"}
  @pinned ~w(zlib libssl3 libcrypto3 busybox busybox-binsh ssl_client)

  setup_all do
    text = File.read!(@dockerfile)
    {:ok, stages: stages(text), froms: froms(text)}
  end

  test "the Dockerfile has a builder and a runner stage", %{stages: stages} do
    assert Map.has_key?(stages, "builder")
    assert Map.has_key?(stages, "runner")
  end

  test "the builder installs each patched OpenSSL package exactly once, in an apk add", %{stages: stages} do
    for constraint <- @openssl do
      assert apk_constraints(stages["builder"]) |> Enum.count(&(&1 == constraint)) == 1,
             "builder stage must apk add '#{constraint}' exactly once"
    end
  end

  test "the runner installs zlib and the patched OpenSSL packages in an apk add", %{stages: stages} do
    runner = apk_constraints(stages["runner"])

    for constraint <- [@zlib | @openssl] do
      assert constraint in runner, "runner stage must apk add '#{constraint}'"
    end
  end

  test "no stage installs one of these packages without a minimum version", %{stages: stages} do
    for {stage, text} <- stages, package <- apk_packages(text), package in @pinned do
      flunk("#{stage} stage installs #{package} with no minimum version")
    end
  end

  test "the runner installs each busybox package with one shared minimum per architecture", %{stages: stages} do
    assert busybox_minimums(stages["runner"]) ==
             Map.new(@busybox_minimums, fn {arch, version} -> {arch, {:ok, version}} end)
  end

  test "the busybox packages are installed only by the per-architecture step", %{stages: stages} do
    for {stage, text} <- stages, constraint <- apk_constraints(text), package <- @busybox do
      refute String.starts_with?(constraint, package <> ">="), "#{stage} stage also installs #{constraint}"
    end
  end

  test "the VEX statements name the busybox minimum of each architecture" do
    assert @vex |> File.read!() |> vex_busybox_versions() |> Enum.sort() ==
             @busybox_minimums |> Map.values() |> Enum.sort()
  end

  # Only these CVEs: a later busybox flaw with no fixed package may still carry a not_affected statement.
  test "the VEX records the wget flaws as fixed only where the fixed package ships" do
    fixed = "pkg:apk/alpine/busybox@#{@busybox_minimums["*"]}"
    arm = "pkg:apk/alpine/busybox@#{@busybox_minimums["aarch64"]}?arch=aarch64"

    assert vex_statuses("CVE-2025-60876") == [{"fixed", [fixed]}, {"not_affected", [arm]}]
    assert vex_statuses("CVE-2026-124747") == [{"not_affected", [arm]}]
  end

  test "the runner stage is built from alpine pinned by digest", %{froms: froms} do
    assert runner_from_pinned?(froms["runner"]), "runner stage is built from #{froms["runner"]}"
  end

  test "the runner still takes its OpenSSL libraries from the builder", %{stages: stages} do
    assert stages["runner"] =~ ~r{^COPY --from=builder /usr/lib/libssl\.so\.3 /usr/lib/$}m
    assert stages["runner"] =~ ~r{^COPY --from=builder /usr/lib/libcrypto\.so\.3 /usr/lib/$}m
  end

  describe "the checks themselves" do
    test "a constraint without >= is not taken as a minimum" do
      text = "FROM alpine AS runner\nRUN apk add --no-cache zlib libssl3\n"
      assert apk_constraints(stages(text)["runner"]) == []
      assert apk_packages(stages(text)["runner"]) == ["zlib", "libssl3"]
    end

    test "a minimum in a comment or outside apk add does not count" do
      text = "FROM alpine AS builder\n# apk add 'libssl3>=3.5.9-r1'\nRUN echo 'libssl3>=3.5.9-r1'\n"
      assert apk_constraints(stages(text)["builder"]) == []
    end

    test "a minimum commented out inside a continued apk add does not count" do
      text =
        "FROM alpine AS runner\nRUN apk add --no-cache \\\n    'busybox>=1.38.0-r9' \\\n" <>
          "#   'busybox-binsh>=1.38.0-r9' \\\n    'ssl_client>=1.38.0-r9'\n"

      assert apk_constraints(stages(text)["runner"]) == ["busybox>=1.38.0-r9", "ssl_client>=1.38.0-r9"]
      assert {:error, %{"busybox-binsh" => nil}} = busybox_minimum(stages(text)["runner"])
    end

    test "busybox packages on different minimums, or one missing, are refused" do
      same = "RUN apk add 'busybox>=1.38.0-r9' 'busybox-binsh>=1.38.0-r9' 'ssl_client>=1.38.0-r9'\n"
      split = "RUN apk add 'busybox>=1.38.0-r9' 'busybox-binsh>=1.38.0-r9' 'ssl_client>=1.37.0-r32'\n"
      missing = "RUN apk add 'busybox>=1.38.0-r9' 'busybox-binsh>=1.38.0-r9' ssl_client\n"

      assert busybox_minimum(same) == {:ok, "1.38.0-r9"}

      assert busybox_minimum(split) ==
               {:error, %{"busybox" => "1.38.0-r9", "busybox-binsh" => "1.38.0-r9", "ssl_client" => "1.37.0-r32"}}

      assert {:error, %{"ssl_client" => nil}} = busybox_minimum(missing)
    end

    test "each architecture's minimum is read from its own branch" do
      text =
        "FROM alpine AS runner\nRUN case \"$(apk --print-arch)\" in \\\n" <>
          "      aarch64) apk add 'busybox>=1-r1' 'busybox-binsh>=1-r1' 'ssl_client>=1-r1' ;; \\\n" <>
          "      *) apk add 'busybox>=1-r2' 'busybox-binsh>=1-r2' ssl_client ;; \\\n    esac\n"

      assert %{"aarch64" => {:ok, "1-r1"}, "*" => {:error, %{"ssl_client" => nil}}} =
               busybox_minimums(stages(text)["runner"])

      assert busybox_minimums("RUN apk add 'busybox>=1-r1'\n") == %{}
    end

    test "the VEX busybox version is read without its architecture qualifier" do
      assert vex_busybox_versions(~s("pkg:apk/alpine/busybox@1.38.0-r9?arch=aarch64")) == ["1.38.0-r9"]
    end

    test "the VEX busybox version is read from every busybox subcomponent" do
      vex = ~s({"x": [{"@id": "pkg:apk/alpine/busybox@1.37.0-r31"}, {"@id": "pkg:apk/alpine/busybox-binsh@9"}]})
      assert vex_busybox_versions(vex) == ["1.37.0-r31"]
      assert vex_busybox_versions(~s({"x": []})) == []
    end

    test "a runner FROM without a digest, or another image, is not pinned" do
      digest = String.duplicate("a", 64)
      assert runner_from_pinned?("alpine:3.25@sha256:#{digest}")
      refute runner_from_pinned?("alpine:3.25")
      refute runner_from_pinned?("alpine@sha256:#{digest}")
      refute runner_from_pinned?("alpine:3.25@sha256:#{String.duplicate("a", 63)}")
      refute runner_from_pinned?("debian:13@sha256:#{digest}")
    end
  end

  # Splits the file into `%{stage_name => text}` on `FROM ... AS name`.
  defp stages(text) do
    ~r/^FROM\s+\S+\s+AS\s+(\w+)\s*$/m
    |> Regex.split(text, include_captures: true, trim: true)
    |> Enum.drop_while(&(not String.starts_with?(&1, "FROM")))
    |> Enum.chunk_every(2)
    |> Map.new(fn [from, body] ->
      [_, name] = Regex.run(~r/AS\s+(\w+)/, from)
      {name, body}
    end)
  end

  # Splits the file into `%{stage_name => image}` on `FROM image AS name`.
  defp froms(text) do
    ~r/^FROM\s+(\S+)\s+AS\s+(\w+)\s*$/m
    |> Regex.scan(text, capture: :all_but_first)
    |> Map.new(fn [image, name] -> {name, image} end)
  end

  defp runner_from_pinned?(image), do: image =~ ~r/\Aalpine:[0-9][0-9.]*@sha256:[0-9a-f]{64}\z/

  # `%{architecture => busybox_minimum}` from the branches of the `RUN case "$(apk --print-arch)"` step.
  defp busybox_minimums(text) do
    case Regex.run(~r/^RUN case "\$\(apk --print-arch\)" in(.*?)\besac\b/ms, text, capture: :all_but_first) do
      [branches] ->
        ~r/(\S+)\)\s+(apk add .*?);;/s
        |> Regex.scan(branches, capture: :all_but_first)
        |> Map.new(fn [arch, install] -> {arch, busybox_minimum("RUN " <> install)} end)

      nil ->
        %{}
    end
  end

  # `{status, subcomponent ids}` of every statement the VEX makes about a CVE, sorted.
  defp vex_statuses(cve) do
    statements = @vex |> File.read!() |> Jason.decode!() |> Map.fetch!("statements")

    for %{"vulnerability" => %{"name" => ^cve}} = statement <- statements do
      {statement["status"],
       for(product <- statement["products"], subcomponent <- product["subcomponents"], do: subcomponent["@id"])}
    end
    |> Enum.sort()
  end

  # The one minimum every busybox package shares, or the minimum each has (nil for none) when they differ.
  defp busybox_minimum(text) do
    minimums =
      Map.new(@busybox, fn package ->
        minimum =
          Enum.find_value(apk_constraints(text), fn constraint ->
            case String.split(constraint, ">=", parts: 2) do
              [^package, version] -> version
              _ -> nil
            end
          end)

        {package, minimum}
      end)

    case minimums |> Map.values() |> Enum.uniq() do
      [version] when is_binary(version) -> {:ok, version}
      _ -> {:error, minimums}
    end
  end

  # The versions of every `pkg:apk/alpine/busybox@<version>` the VEX statement names, without repeats.
  defp vex_busybox_versions(text) do
    ~r{"pkg:apk/alpine/busybox@([^"?]+)(?:\?[^"]*)?"}
    |> Regex.scan(text, capture: :all_but_first)
    |> List.flatten()
    |> Enum.uniq()
  end

  # Every word of every `RUN apk add` instruction (continuation lines joined), quotes stripped. Comment
  # lines go first, as Docker removes them before it joins continuations: a pin commented out inside a
  # continued `apk add` is not installed, so it must not count here either.
  defp apk_words(text) do
    text
    |> String.split("\n")
    |> Enum.reject(&(&1 =~ ~r/^\s*#/))
    |> Enum.join("\n")
    |> String.replace(~r/\\\n/, " ")
    |> String.split("\n")
    |> Enum.filter(&(&1 =~ ~r/^RUN\s+apk\s+add\b/))
    |> Enum.flat_map(&String.split/1)
    |> Enum.map(&String.trim(&1, "'"))
  end

  defp apk_constraints(text), do: text |> apk_words() |> Enum.filter(&String.contains?(&1, ">="))

  defp apk_packages(text) do
    text
    |> apk_words()
    |> Enum.reject(&(&1 in ~w(RUN apk add) or String.starts_with?(&1, "-") or String.contains?(&1, ">=")))
  end
end
