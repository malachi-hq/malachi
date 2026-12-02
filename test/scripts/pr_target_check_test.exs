defmodule PrTargetCheckTest do
  # The target branch check: main takes a release branch, Dependabot or a hotfix, and every other pull
  # request targets its milestone's release branch. The script runs for real with the environment pr-checks.yml
  # gives it, and the workflow is checked to give it exactly that, through env and never inlined.
  use ExUnit.Case, async: true

  alias Malachi.Test.WorkflowText

  @script Path.expand("../../scripts/pr-target-check.sh", __DIR__)

  # A pull request into main from an issue branch of this repository, with no labels and no milestone, under
  # the flow; each case changes what it names.
  @base %{
    "BASE_REF" => "main",
    "HEAD_REF" => "feat/x",
    "HEAD_REPO" => "malachi-hq/malachi",
    "REPO" => "malachi-hq/malachi",
    "PR_AUTHOR" => "someone",
    "PR_LABELS" => "[]",
    "PR_MILESTONE" => "",
    "PR_TITLE" => "fix: close the segment",
    "FLOW" => "on"
  }

  defp check(env) do
    {out, code} =
      System.cmd("bash", ["-c", ~s("$0" 2>&1), @script], env: Map.to_list(Map.merge(@base, env)))

    {code, out}
  end

  describe "into main" do
    @passes [
      {"a release branch of this repository", %{"HEAD_REF" => "release/v0.29.0"}},
      {"Dependabot", %{"HEAD_REF" => "dependabot/hex/ra-3.2.0", "PR_AUTHOR" => "dependabot[bot]"}},
      {"a hotfix with no milestone", %{"PR_LABELS" => ~s(["bug"])}},
      {"a hotfix among other labels", %{"PR_LABELS" => ~s(["security", "bug", "P0"])}},
      {"a hotfix whose milestone is a theme, not a release",
       %{"PR_LABELS" => ~s(["bug"]), "PR_MILESTONE" => "Correctness and durability"}},
      {"a hotfix whose milestone only looks like a release", %{"PR_LABELS" => ~s(["bug"]), "PR_MILESTONE" => "v0.29"}},
      {"a hotfix whose title needs no version", %{"PR_LABELS" => ~s(["bug"]), "PR_TITLE" => "docs: fix the guide"}},
      {"a hotfix whose title has no recognised type", %{"PR_LABELS" => ~s(["bug"]), "PR_TITLE" => "Fix it"}}
    ]

    for {name, env} <- @passes do
      test "passes #{name}" do
        assert {0, _} = check(unquote(Macro.escape(env)))
      end
    end

    @refusals [
      {"an issue branch with no milestone", %{}, "label it bug if it is a hotfix"},
      {"a fork's branch named like a release", %{"HEAD_REF" => "release/v0.29.0", "HEAD_REPO" => "someone/malachi"},
       "Give the issue the milestone vX.Y.Z"},
      {"a branch that only looks like a release", %{"HEAD_REF" => "release/v0.29"}, "Give the issue the milestone"},
      {"a branch named like Dependabot's by someone else", %{"HEAD_REF" => "dependabot/hex/ra"},
       "Give the issue the milestone"},
      {"a bug in a release's milestone", %{"PR_LABELS" => ~s(["bug"]), "PR_MILESTONE" => "v0.29.0"},
       "target release/v0.29.0, not main"},
      {"an issue of a release", %{"PR_MILESTONE" => "v0.29.0"}, "target release/v0.29.0, not main"},
      {"a label that only contains bug", %{"PR_LABELS" => ~s(["bugfix", "not-a-bug"])}, "label it bug"},
      {"labels that are not JSON", %{"PR_LABELS" => "bug"}, "label it bug"},
      {"a bug labelled feat", %{"PR_LABELS" => ~s(["bug"]), "PR_TITLE" => "feat: retry on timeout"},
       "this pull request needs a minor"},
      {"a bug labelled breaking fix", %{"PR_LABELS" => ~s(["bug"]), "PR_TITLE" => "fix!: drop the field"},
       "this pull request needs a major"},
      {"a bug also labelled major", %{"PR_LABELS" => ~s(["bug", "major"])}, "this pull request needs a major"}
    ]

    for {name, env, message} <- @refusals do
      test "refuses #{name}, saying what to target" do
        assert {3, out} = check(unquote(Macro.escape(env)))
        assert out =~ unquote(message)
      end

      test "only warns about #{name} until RELEASE_BRANCH_FLOW is on" do
        for flow <- ["", "off", "On"] do
          assert {0, out} = check(Map.put(unquote(Macro.escape(env)), "FLOW", flow))
          assert out =~ "::warning::"
          assert out =~ "RELEASE_BRANCH_FLOW is not on yet"
        end
      end
    end
  end

  describe "into a release branch" do
    test "passes an issue of that release, or with no milestone of a release" do
      for milestone <- ["v0.29.0", "", "Scale and resource use"] do
        assert {0, out} = check(%{"BASE_REF" => "release/v0.29.0", "PR_MILESTONE" => milestone})
        assert out =~ "Targets release/v0.29.0."
      end
    end

    test "refuses an issue of another release, naming both ways out" do
      assert {3, out} = check(%{"BASE_REF" => "release/v0.29.0", "PR_MILESTONE" => "v0.30.0"})
      assert out =~ "its milestone v0.30.0 belongs to release/v0.30.0"
      assert out =~ "Change its base to release/v0.30.0, or its milestone to v0.29.0"
    end

    test "passes any other base" do
      assert {0, _} = check(%{"BASE_REF" => "feat/other", "PR_MILESTONE" => "v0.30.0"})
    end
  end

  describe "pr-checks.yml" do
    setup do
      text = File.read!(WorkflowText.path("pr-checks.yml"))
      {"pr-validation", job} = text |> WorkflowText.yaml_jobs() |> List.keyfind("pr-validation", 0)
      steps = for step <- job["steps"], step = Map.new(step), into: %{}, do: {step["name"], step}
      %{text: text, steps: steps}
    end

    defp env(step), do: Map.new(step["env"] || [])

    test "runs the check in PR Validation, every value through env and none inlined", %{steps: steps} do
      step = steps["🎯 Check the target branch"]
      assert step["run"] == "scripts/pr-target-check.sh"

      assert env(step) == %{
               "BASE_REF" => "${{ github.base_ref }}",
               "HEAD_REF" => "${{ github.head_ref }}",
               "HEAD_REPO" => "${{ github.event.pull_request.head.repo.full_name }}",
               "REPO" => "${{ github.repository }}",
               "PR_AUTHOR" => "${{ github.event.pull_request.user.login }}",
               "PR_LABELS" => "${{ toJSON(github.event.pull_request.labels.*.name) }}",
               "PR_MILESTONE" => "${{ github.event.pull_request.milestone.title }}",
               "PR_TITLE" => "${{ github.event.pull_request.title }}",
               "FLOW" => "${{ vars.RELEASE_BRANCH_FLOW }}"
             }
    end

    test "the title check knows the head, so a release pull request is titled after its branch", %{steps: steps} do
      assert env(steps["🔍 Check PR title follows conventional commits"])["PR_HEAD_REF"] == "${{ github.head_ref }}"
    end

    test "re-runs when a label or the milestone changes, as a hotfix is decided by them", %{text: text} do
      assert text =~
               "types: [opened, synchronize, reopened, ready_for_review, edited, labeled, unlabeled, milestoned, demilestoned]"
    end

    test "every diff is against the pull request's own base, never main by name", %{text: text} do
      refute text =~ "origin/main"

      for {name, step} <-
            WorkflowText.yaml_jobs(text)
            |> Enum.flat_map(fn {_, job} -> job["steps"] end)
            |> Enum.map(&Map.new/1)
            |> Enum.map(&{&1["name"], &1}),
          (step["run"] || "") =~ "git diff" do
        assert env(step)["BASE_REF"] == "${{ github.base_ref }}", name
        assert step["run"] =~ ~s("origin/$BASE_REF...HEAD"), name
      end
    end
  end
end
