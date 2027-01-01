defmodule PublishWorkflowsTest do
  # The measured results reach main the way the release does: pushed by the malachi-release App, whose key lives
  # in the release environment that only main may use. These pin what keeps that narrow in results.yml and
  # upgrade-chaos.yml, and the one property that matters most once an App pushes: a push by an App starts
  # workflows, so results.yml must skip the App's own pushes or it measures and publishes forever.
  use ExUnit.Case, async: true

  alias Malachi.Test.WorkflowText

  @app_guard "github.actor != 'malachi-release[bot]'"
  @token_action ~r/uses: actions\/create-github-app-token@[0-9a-f]{40} # v\d+\.\d+\.\d+\n/

  setup_all do
    results = File.read!(WorkflowText.path("results.yml"))
    upgrade = File.read!(WorkflowText.path("upgrade-chaos.yml"))

    %{
      results: results,
      upgrade: upgrade,
      results_jobs: WorkflowText.jobs(results),
      upgrade_jobs: WorkflowText.jobs(upgrade)
    }
  end

  # The checks every job that pushes to main as the App shares, wherever it lives.
  defp assert_pushes_as_the_app(job, label) do
    assert job =~ ~r/^    environment: release$/m, "#{label} does not run in the release environment"
    assert job =~ @token_action, "#{label} mints no pinned App token"
    assert job =~ "client-id: ${{ vars.RELEASE_APP_CLIENT_ID }}"
    assert Regex.scan(~r/permission-[a-z-]+: \S+/, job) == [["permission-contents: write"]], label
    assert job =~ ~r/fetch-depth: 0\n\s+token: \$\{\{ steps\.app-token\.outputs\.token \}\}/, label
    assert job =~ ~s(run: scripts/app-bot-git-identity.sh "$APP_SLUG"), label
    assert job =~ "run: scripts/publish-results.sh", label
    # The job's own token stays read-only: the push is the App's.
    assert job =~ ~r/^    permissions:\n      contents: read\n\n/m, "#{label} grants its own token more than read"
    refute job =~ "github-actions[bot]", label

    assert job =~
             ~r/concurrency:\n      group: publish-results-\$\{\{ github\.ref \}\}\n      cancel-in-progress: false/
  end

  describe "results.yml" do
    test "the jobs are the ones these checks read", %{results_jobs: jobs} do
      assert jobs |> Map.keys() |> Enum.sort() == ["chaos", "commit-results", "loadtest", "publish"]
    end

    test "a failed certification uploads its evidence apart from the results, which are collected by name", %{
      results: text
    } do
      jobs = WorkflowText.yaml_jobs(text)

      steps = fn name ->
        {^name, job} = List.keyfind(jobs, name, 0)
        for step <- job["steps"], do: Map.new(step)
      end

      uses = fn name, action ->
        for %{"uses" => used} = step <- steps.(name),
            String.starts_with?(used, action <> "@"),
            do: Map.put(step, "with", Map.new(step["with"]))
      end

      [drill] = Enum.filter(steps.("chaos"), &((&1["run"] || "") =~ "docker-chaos-test.sh"))
      assert Map.new(drill["env"])["CHAOS_WORK_ROOT"] == "${{ runner.temp }}/chaos"

      assert [%{"with" => results}, %{"if" => "failure()", "with" => evidence}] =
               uses.("chaos", "actions/upload-artifact")

      assert results["path"] == "${{ runner.temp }}/results/*.json"
      assert evidence["path"] == "${{ runner.temp }}/chaos/evidence/"
      assert to_string(evidence["retention-days"]) == "14"

      for job <- ["publish", "commit-results"] do
        assert [%{"with" => %{"pattern" => "*-results*"}}] = uses.(job, "actions/download-artifact")
      end

      assert results["name"] =~ "-results"
      refute evidence["name"] =~ "-results"
      assert [%{"with" => %{"name" => "loadtest-results-" <> _}}] = uses.("loadtest", "actions/upload-artifact")
    end

    test "a pull request sweeps the headline batch size alone, and a push to main every one", %{results: text} do
      # The comment on a pull request shows the headline peak only; main's run is the curve the site publishes
      # (#390). An empty BATCH_LADDER is the script's default ladder (test/scripts/loadtest_ceiling_test.exs).
      {"loadtest", job} = List.keyfind(WorkflowText.yaml_jobs(text), "loadtest", 0)
      [sweep] = for step <- job["steps"], step = Map.new(step), (step["run"] || "") =~ "loadtest-ceiling.sh", do: step
      env = Map.new(sweep["env"])

      assert env["BATCH_LADDER"] == "${{ github.event_name == 'pull_request' && '10' || '' }}"

      # the pull request's ladder must hold the headline the script reports, or every pull request exits 2
      script = File.read!(Path.expand("../../scripts/loadtest-ceiling.sh", __DIR__))
      assert script =~ ~s[HEADLINE_BATCH="${HEADLINE_BATCH:-10}"]
    end

    test "every job skips a push by the release App, so its commits never start another measurement",
         %{results_jobs: jobs} do
      # Either the job skips the App's pushes, or it runs on a pull request only, which the App never opens.
      pull_request_only = "github.event_name == 'pull_request' }}"

      for {id, job} <- jobs do
        assert job =~ @app_guard or job =~ pull_request_only,
               "#{id} would run on the release App's own push"
      end

      assert jobs["loadtest"] =~ "if: (github.event_name != 'push' || #{@app_guard}) && !inputs.batch_format"
      assert jobs["chaos"] =~ "if: github.event_name != 'push' || #{@app_guard}"
    end

    test "a dispatch can certify batch segments alone, and everything else certifies the record format",
         %{results: text, results_jobs: jobs} do
      assert text =~ ~r/      batch_format:\n        description: [^\n]+\n        type: boolean\n/
      assert jobs["chaos"] =~ "BATCH_FORMAT: ${{ inputs.batch_format && '1' || '0' }}"
      refute jobs["commit-results"] =~ "workflow_dispatch"
    end

    test "the header says why the App's pushes are skipped", %{results: text} do
      [header, _] = String.split(text, ~r/^on:$/m, parts: 2)
      assert header =~ "skips a push by that App"
    end

    test "commit-results runs on a push to main only, and pushes as the App", %{results_jobs: jobs} do
      job = jobs["commit-results"]

      assert job =~
               ~r/\$\{\{ !cancelled\(\) && github\.event_name == 'push' && github\.ref == 'refs\/heads\/main' &&\n\s+#{Regex.escape(@app_guard)} \}\}/

      assert_pushes_as_the_app(job, "commit-results")
    end

    test "commit-results never clears a published result before committing", %{results_jobs: jobs} do
      refute jobs["commit-results"] =~ "rm -f"
    end

    test "the pull request job only comments: no environment, no App, no write to contents, no push",
         %{results_jobs: jobs} do
      job = jobs["publish"]
      assert job =~ "if: ${{ !cancelled() && github.event_name == 'pull_request' }}"
      assert job =~ ~r/^    permissions:\n      contents: read\n      pull-requests: write$/m
      refute job =~ "environment:"
      refute job =~ "create-github-app-token"
      refute job =~ "publish-results.sh"
      refute job =~ "git push"
    end
  end

  describe "upgrade-chaos.yml" do
    test "publishes from main only, never from a run taken to another release or window, and pushes as the App",
         %{upgrade_jobs: jobs} do
      job = jobs["publish"]

      assert job =~
               "if: ${{ !cancelled() && github.ref == 'refs/heads/main' && inputs.old_ref == '' && " <>
                 "inputs.phase3_window_s == '' }}"

      assert_pushes_as_the_app(job, "upgrade-chaos publish")
    end

    test "publishes both drills' results, each measured on a runner of its own", %{upgrade_jobs: jobs} do
      assert jobs["publish"] =~ "needs: [upgrade-chaos, format-chaos]"
      assert jobs["publish"] =~ ~r/^          pattern: chaos-\*$/m
      job = jobs["format-chaos"]
      assert job =~ "results/chaos-format.json\" scripts/docker-format-chaos.sh"
      assert job =~ ~r/^          name: chaos-format$/m
      # its releases are tags, exported by git
      assert job =~ "fetch-depth: 0"
      refute job =~ "inputs."
    end

    test "takes an optional phase 3 window, read only through the environment and checked before the run",
         %{upgrade: upgrade, upgrade_jobs: jobs} do
      assert upgrade =~
               ~r/      phase3_window_s:\n        description: [^\n]+\n        required: false\n        default: ''\n/

      job = jobs["upgrade-chaos"]
      assert job =~ "PHASE3_WINDOW_S_INPUT: ${{ inputs.phase3_window_s }}"

      # anywhere but an `env:` value or the publish condition, an input expression is spliced into the script
      for line <- String.split(upgrade, "\n"), line =~ "inputs.phase3_window_s" do
        assert line =~ ~r/^\s+PHASE3_WINDOW_S_INPUT: \$\{\{ inputs\.phase3_window_s \}\}$/ or
                 line =~ ~r/^    if: /,
               "the input reaches more than the environment: #{line}"
      end

      [_, run] = Regex.run(~r/PHASE3_WINDOW_S_INPUT: [^\n]+\n        run: \|\n(.*?)\n\n/s, job)
      assert run =~ ~s(if [ -n "${PHASE3_WINDOW_S_INPUT:-}" ]; then)
      assert run =~ ~s([[ "$PHASE3_WINDOW_S_INPUT" =~ ^[1-9][0-9]*$ ]])
      assert run =~ ~s([ "$PHASE3_WINDOW_S_INPUT" -gt 1080 ])
      # the step runs without -e, so a refusal has to exit on its own
      assert run =~ ~r/exit 2\n/
      assert run =~ ~s(export PHASE3_WINDOW_S="$PHASE3_WINDOW_S_INPUT")
    end

    test "the guard on the window refuses what is not a number of seconds up to 1080, and exports the rest",
         %{upgrade_jobs: jobs} do
      [_, run] =
        Regex.run(~r/PHASE3_WINDOW_S_INPUT: [^\n]+\n        run: \|\n(.*?)\n          mkdir/s, jobs["upgrade-chaos"])

      guard = run |> String.split("\n") |> Enum.map_join("\n", &String.replace_prefix(&1, "          ", ""))
      script = guard <> "\necho \"window=${PHASE3_WINDOW_S:-unset}\""

      cases = [{"", 0, "window=unset"}, {"1080", 0, "window=1080"}, {"960", 0, "window=960"}]
      refused = ["1081", "0", "09", "-5", "abc", "900; rm -rf /", "$(id)", " 900"]

      for {value, status, out} <- cases ++ Enum.map(refused, &{&1, 2, "must be a whole number"}) do
        {output, code} =
          System.cmd("bash", ["-c", script],
            env: [{"PHASE3_WINDOW_S_INPUT", value}, {"PHASE3_WINDOW_S", nil}],
            stderr_to_stdout: true
          )

        assert code == status, "#{inspect(value)}: #{output}"
        assert output =~ out, "#{inspect(value)}: #{output}"
      end
    end

    test "keeps every run's evidence, passing or not, for 30 days", %{upgrade_jobs: jobs} do
      for job <- [jobs["upgrade-chaos"], jobs["format-chaos"]] do
        assert job =~ ~r/^          CHAOS_KEEP_EVIDENCE: always$/m
        assert job =~ ~r/if-no-files-found: warn\n          retention-days: 30\n/
      end
    end

    test "the drills themselves hold no App token and no environment", %{upgrade_jobs: jobs} do
      for job <- [jobs["upgrade-chaos"], jobs["format-chaos"]] do
        refute job =~ "environment:"
        refute job =~ "create-github-app-token"
      end
    end
  end

  describe "across every workflow" do
    test "the App's key is read only by a job in the release environment" do
      for file <- WorkflowText.files(),
          {id, job} <- file |> File.read!() |> WorkflowText.jobs(),
          String.contains?(job, "secrets.RELEASE_APP_PRIVATE_KEY") do
        assert job =~ ~r/^    environment: release$/m,
               "#{Path.basename(file)} job #{id} reads the App's key outside the release environment"
      end
    end

    test "the jobs that read it are exactly the three publishers" do
      readers =
        for file <- WorkflowText.files(),
            {id, job} <- file |> File.read!() |> WorkflowText.jobs(),
            String.contains?(job, "secrets.RELEASE_APP_PRIVATE_KEY"),
            do: "#{Path.basename(file)}:#{id}"

      assert Enum.sort(readers) == [
               "release.yml:release",
               "results.yml:commit-results",
               "upgrade-chaos.yml:publish"
             ]
    end

    test "nothing commits as github-actions[bot] any more: the token it stands for cannot push to main" do
      for file <- WorkflowText.files() do
        refute File.read!(file) =~ ~r/git config user\.(name|email) ['"]?github-actions\[bot\]/,
               "#{Path.basename(file)} still commits as github-actions[bot]"
      end
    end
  end
end
