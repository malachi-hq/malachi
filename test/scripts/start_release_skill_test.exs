defmodule StartReleaseSkillTest do
  # The start-release skill creates a release branch and opens its pull request into main: the two moments a
  # release is shaped by hand. These checks read what it ships and pin what keeps those moments safe: a merge
  # of main and never a rebase, no upstream on the new branch, the one title pr-checks.yml accepts from a
  # release branch, and a yes before every outward write.
  use ExUnit.Case, async: true

  @root Path.expand("../..", __DIR__)
  @skill File.read!(Path.join(@root, ".claude/skills/start-release/SKILL.md"))
  @command File.read!(Path.join(@root, ".claude/commands/release.md"))

  # Lines that run a command, not lines that mention one in prose.
  defp command_lines(text, pattern) do
    text |> String.split("\n") |> Enum.filter(&Regex.match?(pattern, &1))
  end

  test "is one skill with both modes, which the command points at" do
    assert @skill =~ "## 3. `start vX.Y.Z`"
    assert @skill =~ "## 4. `open vX.Y.Z`"
    assert @command =~ "`start-release` skill"
    assert @command =~ "argument-hint: start vX.Y.Z | open vX.Y.Z"
  end

  test "checks the version as a whole value before any command uses it" do
    assert @skill =~ ~S<grep -Eqx '(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)'>
    assert @skill =~ ~S<[ "$(printf '%s' "$version" | wc -l)" -eq 0 ]>
    assert @skill =~ ~S<[ "$(version_cmp "$1" "$2")" -gt 0 ]>
    assert @skill =~ ~S[' _ "$version" "$current"]
    assert @skill =~ ~S[refs/tags/v$version]
  end

  test "checks the version against what the milestone's issues need, with the release rule's own functions" do
    assert @skill =~ "scripts/issue-section.sh branch"
    assert @skill =~ ~S[required=$(next_version "$2" "$3")]
    assert @skill =~ ~S[' _ "$version" "$current" "$need"]
  end

  test "creates the release branch from the remote main with no upstream" do
    assert @skill =~ ~S[/usr/bin/git branch --no-track "release/v$version" origin/main]
  end

  test "open merges main into the release branch in its own worktree, never a rebase" do
    assert @skill =~ ~S[/usr/bin/git -C "$wt" merge --no-ff -m "Merge main into release/v$version" origin/main]
    assert @skill =~ "**never a rebase**"
    assert @skill =~ ~S[git -C "$wt" merge --abort]
    assert command_lines(@skill, ~r/^\s*(\/usr\/bin\/)?git [^\n]*rebase/) == []
    refute @skill =~ ~r/push[^\n]*(--force|-f\b|\+release)/
  end

  test "open refuses an open issue, an open pull request into the branch, or a second release pull request" do
    assert @skill =~ "**Every issue of the milestone is closed**"
    assert @skill =~ ~S[gh pr list --repo malachi-hq/malachi --base "release/v$version" --state open]
    assert @skill =~ ~S[--head "release/v$version"]
  end

  test "opens a draft into main titled as pr-checks.yml requires, and says to merge with a merge commit" do
    assert @skill =~
             ~S[gh pr create --repo malachi-hq/malachi --draft --base main --head "release/v$version"]

    assert @skill =~ ~S[--title "release: v$version" --milestone "v$version" --body-file "$S/release-body.md"]

    assert @skill =~ "**Create a merge commit**, never a squash"
    assert @skill =~ "mix malachi.release.post v$version"
  end

  test "the sync push needs the maintainer's bypass, and never goes through a pull request from main" do
    assert @skill =~ "lands only for an\n  actor on its bypass list, the maintainer"
    assert @skill =~ "Never route the merge through a pull request from `main` instead"
    refute @skill =~ "entry per issue"
  end

  test "every gh command names the repository" do
    for line <- command_lines(@skill, ~r/(^|[\s(\$])gh (issue|pr|api) /) do
      assert line =~ "--repo malachi-hq/malachi" or line =~ "repos/malachi-hq/malachi",
             "gh command without the repository: #{String.trim(line)}"
    end
  end

  test "every outward write waits for its own yes" do
    assert @skill =~ "**Every outward write waits for its own yes:**"
    assert length(Regex.scan(~r/only on the yes:/, @skill)) == 3
  end

  test "runs the release rule's bash functions under bash, never sourced into a zsh session" do
    assert length(Regex.scan(~r/bash -c '\. scripts\/release_lib\.sh/, @skill)) == 2
    refute @skill =~ "( . scripts/release_lib.sh"
  end

  test "has no em dash, a repository rule" do
    refute @skill =~ "—"
    refute @command =~ "—"
  end
end
