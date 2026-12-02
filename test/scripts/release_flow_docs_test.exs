defmodule ReleaseFlowDocsTest do
  # The release flow is described in prose a contributor reads before any tool runs: CONTRIBUTING, the
  # README, the issue template and the release communication playbook. A later edit that brings back the old
  # rule (every merge's title decides a release, the release label publishes a patch) would send contributors
  # to main, where pr-checks refuses them. These checks pin what the prose says.
  use ExUnit.Case, async: true

  @root Path.expand("../..", __DIR__)

  defp read(path), do: File.read!(Path.join(@root, path))

  test "CONTRIBUTING describes the release branches, the two ways into main and the maintainer setup" do
    text = read("CONTRIBUTING.md")
    assert text =~ "## Releases"
    assert text =~ "`release/vX.Y.Z` is cut from `main`"
    assert text =~ "It merges with **Create a merge commit**, never a squash"
    assert text =~ "- **Dependabot's.**"
    assert text =~ "- **A hotfix:** an issue labelled `bug` with no release milestone"
    assert text =~ "### Maintainer setup"
    assert text =~ "**`RELEASE_BRANCH_FLOW=on`.**"
    assert text =~ "has no rule against deletion"
    refute text =~ "`release` turns a title that publishes nothing into a"
    refute text =~ "A rebase onto a newer `origin/main` starts the count again"
    assert text =~ "Its bypass list holds the maintainer"
    assert text =~ "once the repository variable `RELEASE_BRANCH_FLOW` is\n`on` (before that it only warns)"
  end

  test "the changelog is described as one entry per pull request, never per issue" do
    for path <- ["CONTRIBUTING.md", "README.md", "docs/guides/release-communication.md"] do
      refute read(path) =~ "entry per issue", path
      assert read(path) =~ "entry per pull request", path
    end
  end

  test "the README points branches and pull requests at the release branch" do
    text = read("README.md")
    assert text =~ "(`git checkout -b feat/amazing-feature origin/release/vX.Y.Z`)"
    assert text =~ "its merge into\n`main` publishes exactly `X.Y.Z`"
    refute text =~ "or the `release` label"
  end

  test "the issue template says the milestone sets the release" do
    assert read(".github/ISSUE_TEMPLATE/issue.md") =~ "The milestone sets the release."
  end

  test "the release communication says the article covers every issue of the release" do
    assert read("docs/guides/release-communication.md") =~ "the article covers every one of them"
    assert read(".github/ISSUE_TEMPLATE/release-communication.md") =~ "covers every issue of the milestone"
  end

  test "the agent instructions and the Dependabot config no longer say a merged title or chore(deps) publishes" do
    refute read(".github/copilot-instructions.md") =~ "The merged title decides the release"
    refute read(".github/dependabot.yml") =~ "chore(deps) publishes a release"
  end
end
