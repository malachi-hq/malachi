defmodule WorkflowHardeningTest do
  # The CI hardening of #303 is a shape, not a behaviour: every job starts with the StepSecurity runner in audit mode,
  # the runner is pinned by commit SHA, and the Scorecard job is the one place that may publish results. Those are
  # the properties a later edit can lose silently (a new job added without the runner, a tag swapped in for a SHA,
  # a second job quietly given id-token). This reads the workflow files as text, as dependency_updates_skill_test
  # does, because the repository has no YAML parser among its test dependencies.
  use ExUnit.Case, async: true

  @root Path.expand("../..", __DIR__)
  @workflows Path.join(@root, ".github/workflows")

  @harden_runner "step-security/harden-runner"

  # GitHub runs both extensions, so a workflow named .yaml must not escape every check below.
  defp workflow_files, do: Path.wildcard(Path.join(@workflows, "*.{yml,yaml}"))
  defp read(file), do: File.read!(Path.join(@workflows, file))

  # Every job's `steps:` key sits at four spaces. The step that follows it is the job's first step.
  defp job_first_steps(text) do
    Regex.scan(~r/^    steps:\n      - name: [^\n]*\n        uses: ([^\n]+)\n/m, text, capture: :all_but_first)
    |> Enum.map(fn [uses] -> uses end)
  end

  defp jobs_with_steps(text) do
    Regex.scan(~r/^    steps:$/m, text) |> length()
  end

  defp uses_names(text) do
    Regex.scan(~r/uses: ([^@\s]+)@/, text, capture: :all_but_first)
    |> Enum.map(fn [name] -> name end)
    |> MapSet.new()
  end

  # The top-level `permissions:` block (column 0, before `jobs:`), up to the next top-level key, or nil.
  defp top_level_permissions(text) do
    [head | _] = String.split(text, ~r/^jobs:/m, parts: 2)

    case Regex.run(~r/^permissions:[^\n]*\n?(?:(?:[ \t]+[^\n]*|)\n)*/m, head) do
      [block] -> block |> String.split("\n") |> Enum.reject(&(&1 =~ ~r/^\s*(#.*)?$/)) |> Enum.join("\n")
      nil -> nil
    end
  end

  describe "the token's default permissions" do
    # Scorecard's Token-Permissions check flags a workflow with no top-level block: the token then gets the
    # repository's default, which can be write. A job that needs more grants it to itself.
    test "every workflow declares a read-only top-level permissions block before its jobs" do
      for file <- workflow_files() do
        block = top_level_permissions(File.read!(file))
        assert block, "#{Path.basename(file)} has no top-level permissions: block before jobs:"
        refute block =~ ~r/write/, "#{Path.basename(file)} grants a write at the top level:\n#{block}"
      end
    end

    test "Pages reads the repository at the top level and nothing more" do
      assert top_level_permissions(read("pages.yml")) == "permissions:\n  contents: read"
    end

    test "the reader finds a block, misses an absent one, and sees a write" do
      assert top_level_permissions("on: push\npermissions:\n  contents: read\n\njobs:\n  a:\n") ==
               "permissions:\n  contents: read"

      assert top_level_permissions("on: push\njobs:\n  a:\n    permissions:\n      contents: read\n") == nil
      assert top_level_permissions("permissions: write-all\njobs:\n") =~ "write"

      assert top_level_permissions("permissions:\n  # a comment\n  contents: write\nconcurrency: x\njobs:\n") ==
               "permissions:\n  contents: write"
    end
  end

  describe "StepSecurity Harden-Runner" do
    test "every job in every workflow starts with Harden-Runner" do
      for file <- workflow_files() do
        text = File.read!(file)
        firsts = job_first_steps(text)

        assert length(firsts) == jobs_with_steps(text),
               "#{Path.basename(file)}: #{jobs_with_steps(text)} jobs have steps but only #{length(firsts)} start with a " <>
                 "uses: step as their first step, so a job lacks Harden-Runner"

        for uses <- firsts do
          assert String.starts_with?(uses, @harden_runner <> "@"),
                 "#{Path.basename(file)}: a job starts with #{uses}, not Harden-Runner"
        end
      end
    end

    test "Harden-Runner is pinned by a full commit SHA, with the release it came from in a comment" do
      for file <- workflow_files(),
          line <- String.split(read(Path.basename(file)), "\n"),
          String.contains?(line, @harden_runner) do
        assert line =~ ~r/#{@harden_runner}@[0-9a-f]{40} # v\d+\.\d+\.\d+\z/,
               "#{Path.basename(file)}: Harden-Runner is not pinned by SHA with its version: #{String.trim(line)}"
      end
    end

    test "every job runs Harden-Runner in audit mode, so nothing is blocked before an endpoint baseline exists" do
      for file <- workflow_files() do
        text = read(Path.basename(file))
        modes = Regex.scan(~r/egress-policy: (\S+)/, text, capture: :all_but_first) |> List.flatten()

        assert Enum.all?(modes, &(&1 == "audit")),
               "#{Path.basename(file)} sets egress-policy to #{inspect(Enum.uniq(modes))}; block is a follow-up issue"

        assert length(modes) == jobs_with_steps(text),
               "#{Path.basename(file)}: #{length(modes)} egress-policy lines for #{jobs_with_steps(text)} jobs"
      end
    end
  end

  # A `uses:` key in block style, the one form these workflows use: under a named step, after a dash and any spaces,
  # or quoted. A step written as a flow mapping (`- { uses: ... }`) is refused outright by the test below rather
  # than parsed, since a line-based reading of a flow mapping is fooled by key order and by `#` inside a value.
  @uses_key ~r/^\s*(?:-\s+)?["']?uses["']?\s*:\s*/
  # A `uses` key anywhere after an opening brace or bracket, before any comment: a step as a flow mapping or sequence.
  @flow_uses ~r/^[^#]*[\[{][^#]*\b["']?uses["']?\s*:/
  @sha_pinned ~r/\A[A-Za-z0-9_.-]+\/[A-Za-z0-9_.\/-]+@[0-9a-f]{40}\z/
  # The release a pin came from, which Dependabot reads to keep the pin current. Whether `# v5` names a tag or a
  # branch cannot be told offline; the supply chain floor of `scripts/deps_check.exs floor-action` checks that.
  @version_comment ~r/#\s*v\d\S*\s*\z/

  # The ref after the key, up to the first space, unquoted.
  defp uses_value(line) do
    [value | _] = line |> String.replace(@uses_key, "", global: false) |> String.split(~r/\s/, parts: 2)
    value |> String.trim("\"") |> String.trim("'")
  end

  defp local_ref?(line), do: String.starts_with?(uses_value(line), "./")

  # A tag or a branch moves under the same name, so only a full commit SHA fixes what runs. A `./` reference is an
  # action or reusable workflow of this repository, read at the commit being run, so it needs no pin. Anything
  # else (a tag, a branch, a short or uppercase SHA, a `docker://` image by tag, no ref at all) is not pinned.
  defp pinned_by_sha?(line), do: local_ref?(line) or uses_value(line) =~ @sha_pinned

  defp version_commented?(line), do: local_ref?(line) or line =~ @version_comment

  defp workflow_lines do
    for file <- workflow_files(),
        {line, n} <- file |> File.read!() |> String.split("\n") |> Enum.with_index(1),
        do: {"#{Path.basename(file)}:#{n}", line}
  end

  describe "Action pins" do
    test "every action in every workflow is pinned by a full commit SHA, with its release in a comment" do
      for {where, line} <- workflow_lines(), line =~ @uses_key do
        assert pinned_by_sha?(line), "#{where} is not pinned by a full commit SHA: #{String.trim(line)}"
        assert version_commented?(line), "#{where} has no release in a comment (# vX.Y.Z): #{String.trim(line)}"
      end
    end

    test "no workflow writes a step that uses an action as a flow mapping, which the pin checks cannot read" do
      for {where, line} <- workflow_lines() do
        refute line =~ @flow_uses,
               "#{where} uses an action in flow style; write the step in block style: " <>
                 String.trim(line)
      end
    end

    test "the key matches every block form a step can take, so no form escapes the checks" do
      for line <- [
            "        uses: a/b@x",
            "      - uses: a/b@x",
            "      -   uses: a/b@x",
            "        \"uses\": a/b@x",
            "        'uses' : a/b@x",
            "    uses: ./.github/workflows/reusable.yml"
          ] do
        assert line =~ @uses_key, "missed: #{line}"
      end

      for line <- ["        run: echo uses: a/b@x", "        # uses: a/b@x", "        with:", "  reuses: a/b@x"] do
        refute line =~ @uses_key, "matched: #{line}"
      end
    end

    test "the flow check finds a uses key inside braces or brackets in any key order, and nothing else" do
      for line <- [
            "      - { uses: a/b@x }",
            "      - {uses: a/b@x, with: {k: v}}",
            "      - { name: Checkout, uses: a/b@x }",
            "      - {with: {k: v}, uses: a/b@x}",
            "      - {\"uses\": a/b@x}",
            "    steps: [{uses: a/b@x}]"
          ] do
        assert line =~ @flow_uses, "missed: #{line}"
      end

      for line <- [
            "        uses: a/b@x # v1",
            "      - uses: a/b@x",
            "        with: {ref: main}",
            "        run: echo uses: a/b@x",
            "        # - { uses: a/b@x }",
            "        uses: a/b@x # see { uses: x }"
          ] do
        refute line =~ @flow_uses, "matched: #{line}"
      end
    end

    test "the pin check accepts a full SHA and a local reference, and refuses every movable ref" do
      sha = String.duplicate("0123456789", 4)

      for line <- [
            "        uses: actions/checkout@#{sha} # v7.0.1",
            "        uses: actions/checkout@#{sha}",
            "      - uses: github/codeql-action/upload-sarif@#{sha} # v4.39.5",
            "      -   uses: actions/checkout@#{sha} # v7.0.1",
            "        \"uses\": \"actions/checkout@#{sha}\" # v7.0.1",
            "        uses: 'actions/checkout@#{sha}' # v7.0.1",
            "        uses: ./.github/actions/setup",
            "    uses: ./.github/workflows/reusable.yml"
          ] do
        assert line =~ @uses_key and pinned_by_sha?(line), "refused: #{line}"
      end

      for line <- [
            "        uses: actions/dependency-review-action@v5",
            "        uses: actions/checkout@main",
            "        uses: actions/checkout@#{String.slice(sha, 0, 39)}",
            "        uses: actions/checkout@#{sha}0",
            "        uses: actions/checkout@#{String.upcase("abcdef" <> String.slice(sha, 6, 34))}",
            "        uses: docker://alpine:3",
            "        uses: actions/checkout",
            "        uses: checkout@#{sha}",
            "      -   uses: actions/checkout@v4",
            "        \"uses\": \"actions/checkout@main\"",
            "        uses: 'actions/checkout@v4'"
          ] do
        assert line =~ @uses_key, "the key missed: #{line}"
        refute pinned_by_sha?(line), "accepted: #{line}"
      end
    end

    test "the release comment is required on a pinned action, and not on a local reference" do
      sha = String.duplicate("0123456789", 4)

      for line <- [
            "        uses: actions/checkout@#{sha} # v7.0.1",
            "        uses: actions/checkout@#{sha} #v7.0.1",
            "        uses: erlef/setup-beam@#{sha} # v1",
            "        uses: ./.github/actions/setup"
          ] do
        assert version_commented?(line), "refused: #{line}"
      end

      for line <- [
            "        uses: actions/checkout@#{sha}",
            "        uses: actions/checkout@#{sha} # main",
            "        uses: actions/checkout@#{sha} # latest",
            "        uses: actions/checkout@#{sha} # v7.0.1 trailing words",
            "        uses: actions/checkout@#{sha} #"
          ] do
        refute version_commented?(line), "accepted: #{line}"
      end
    end
  end

  describe "OpenSSF Scorecard workflow" do
    setup do
      %{text: read("scorecard.yml")}
    end

    test "is not triggered by pull_request or workflow_dispatch, which the scorecard action does not publish from", %{
      text: text
    } do
      refute text =~ ~r/^\s+pull_request/m
      refute text =~ ~r/^\s+workflow_dispatch/m
      refute text =~ "pull_request_target"
    end

    test "runs on a push to main and on the weekly schedule, so removing either trigger fails here", %{text: text} do
      assert text =~ ~r/^  push:\n    branches: \[main\]$/m
      assert text =~ ~r/^  schedule:\n(?:    #[^\n]*\n)*    - cron: '30 1 \* \* 1'$/m
    end

    test "pins every action in the job by a full commit SHA, with its version in a comment", %{text: text} do
      uses_lines = text |> String.split("\n") |> Enum.filter(&String.contains?(&1, "uses:"))
      assert uses_lines != []

      for line <- uses_lines do
        assert line =~ ~r/^\s*(- )?uses: [^@\s]+@[0-9a-f]{40} # v\d+\.\d+\.\d+$/,
               "not pinned by SHA: #{String.trim(line)}"
      end
    end

    test "grants no permission beyond read at the top level", %{text: text} do
      assert text =~ ~r/^permissions: read-all$/m
    end

    test "grants id-token and security-events only to its analysis job", %{text: text} do
      assert text =~ ~r/^    permissions:\n      security-events: write\n      id-token: write\n      contents: read$/m
    end

    test "uses only the actions scorecard-action allows when results are published", %{text: text} do
      allowed =
        MapSet.new([
          @harden_runner,
          "actions/checkout",
          "ossf/scorecard-action",
          "actions/upload-artifact",
          "github/codeql-action/upload-sarif"
        ])

      assert uses_names(text) == allowed
    end

    test "publishes the results, and writes them as SARIF for the Security tab", %{text: text} do
      assert text =~ "publish_results: true"
      assert text =~ "results_format: sarif"
      assert text =~ ~r/sarif_file: results\.sarif/
    end

    test "does not keep credentials after checkout", %{text: text} do
      assert text =~ ~r/uses: actions\/checkout@[0-9a-f]{40} # v\d+\.\d+\.\d+\n\s+with:\n\s+persist-credentials: false/
    end

    test "is the only workflow besides Pages that holds id-token" do
      holders =
        workflow_files()
        |> Enum.filter(&(read(Path.basename(&1)) =~ "id-token: write"))
        |> Enum.map(&Path.basename/1)
        |> Enum.sort()

      assert holders == ["pages.yml", "scorecard.yml"]
    end
  end
end
