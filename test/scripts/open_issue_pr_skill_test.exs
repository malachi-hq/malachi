defmodule OpenIssuePrSkillTest do
  # open-issue-pr opens an issue's pull request into the branch the release flow says it targets: the release
  # branch of its milestone, or main for a hotfix. pr-checks.yml refuses any other target once the flow is on,
  # so a skill that drifted back to main would open pull requests that fail. These checks read what it ships.
  use ExUnit.Case, async: true

  @root Path.expand("../..", __DIR__)
  @skill File.read!(Path.join(@root, ".claude/skills/open-issue-pr/SKILL.md"))
  @command File.read!(Path.join(@root, ".claude/commands/open-pr.md"))
  @template File.read!(Path.join(@root, ".github/pull_request_template.md"))

  test "resolves the base from a vX.Y.Z milestone, a bug label, or stops" do
    assert @skill =~ ~S[base="release/$milestone"]
    assert @skill =~ "  base=main\n"
    assert @skill =~ ~S[echo "stop: no release milestone and no bug label"]
    assert @skill =~ ~S<grep -Eqx 'v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)'>
    assert @skill =~ ~S<[ -n "$base" ] && { /usr/bin/git fetch origin "$base">
  end

  test "creates the pull request into that base and reads the base back" do
    assert @skill =~ ~S[args=(--draft --base "$base" --head "$branch"]
    refute @skill =~ "--base main"
    assert @skill =~ "--json url,title,isDraft,baseRefName,"
    assert @skill =~ "that its `baseRefName` is `$base`"
  end

  test "counts the branch's commits against its base, and stops on a branch cut from another one" do
    assert @skill =~ ~S[/usr/bin/git rev-list --count "origin/$base..origin/$branch"]
    refute @skill =~ "origin/main..origin/$branch"
    assert @skill =~ ~S[scripts/branch-base.sh" --prefer "origin/$base" "origin/$branch"]
  end

  test "no longer says the merged title decides a release, nor that the release label publishes" do
    refute @skill =~ "decides the release from"
    refute @skill =~ "the `release` label, which the PR"
    assert @skill =~ "No `patch`, `minor` or `release` label is added"
    refute @skill =~ "versioning note"
  end

  test "the open-pr command names the base and the stop" do
    assert @command =~ "target the issue's release branch (`release/vX.Y.Z` of its"
    assert @command =~ "neither a release milestone nor the `bug`"
    refute @command =~ "whether the merge publishes a release"
  end

  test "the pull request template has no versioning note, and its type says what the release needs" do
    refute @template =~ "Note about versioning"
    refute @template =~ "The merged title decides the release"
    assert @template =~ "📄 **None**"
    assert @template =~ "release branch's name (release/vX.Y.Z) is the version published"
    assert String.ends_with?(@template, "## 🔗 Related Issues\n\n<!-- Ex: Closes #123 -->\n")
  end

  test "has no em dash, a repository rule" do
    for text <- [@skill, @command, @template], do: refute(text =~ "—")
  end
end
