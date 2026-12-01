---
name: start-release
description: Start or open a Malachi release. Use when the user asks to start, create or cut a release, a release branch or release/vX.Y.Z, or to open, finish or ship one, in any wording and in any language. `start vX.Y.Z` checks the milestone vX.Y.Z and the version, and creates release/vX.Y.Z from origin/main with no upstream. `open vX.Y.Z` checks that every issue of the milestone is closed, merges the current main into the release branch (never a rebase), and opens the draft pull request `release: vX.Y.Z` into main. Every push and every write to GitHub waits for its own yes. Never merges the pull request.
---

# Starting and opening a Malachi release

A release is decided before it is built. Its scope is the GitHub milestone `vX.Y.Z`, chosen by people:
the issues worth announcing together, since every release is announced by a technical article. Its branch
is `release/vX.Y.Z`, cut from `main`. Every issue of the milestone is cut from that branch
(`start-issue-work`) and its pull request merges back into it (`open-issue-pr`). When the milestone is done,
the release branch merges into `main` with a merge commit, and that merge publishes exactly `X.Y.Z`
(`scripts/release_lib.sh`), refused when `X.Y.Z` is below what the changes it holds need.

Two modes, one skill, so the checks they share are written once:

- `start vX.Y.Z`: before any issue of the release starts.
- `open vX.Y.Z`: when the milestone is done, to propose the merge into `main`.

Every `gh` call passes `--repo malachi-hq/malachi`. Git runs as `/usr/bin/git`. Run from the primary
checkout (`~/malachi`), which this skill never moves: it creates branch refs and worktrees, and never checks
anything out there.

**Every outward write waits for its own yes:** each push, the pull request, any comment. A yes for one is
not a yes for the next. Show the exact command and what it changes before asking.

## 1. The version, checked first

The version comes from the argument. It reaches every command below, so it is checked before any of them
runs, as a whole value rather than line by line:

```
case "$version" in
  v*) version=${version#v} ;;
esac
if printf '%s' "$version" | grep -Eqx '(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)' \
  && [ "$(printf '%s' "$version" | wc -l)" -eq 0 ]; then
  echo "ok: v$version"
else
  echo "stop: not a version"
fi
```

On `stop`, go no further. From here `v$version` is the milestone, `release/v$version` the branch.

Then the version against what is released, from `origin/main` after a fetch, never the local `main`. The
release rule's functions are bash (`scripts/release_lib.sh`), and this session's shell may be zsh, where
they give wrong answers: they always run under `bash -c`, the values passed as arguments, never sourced
into the session's own shell.

```
S=$(mktemp -d)                                   # or $CLAUDE_JOB_DIR/tmp/release in a background job
/usr/bin/git fetch --prune origin
current=$(/usr/bin/git show origin/main:mix.exs | sed -n 's/^ *@version "\([0-9.]*\)".*/\1/p' | head -1)
bash -c '. scripts/release_lib.sh
  [ "$(version_cmp "$1" "$2")" -gt 0 ] && echo "ok: v$1 > v$2" || echo "stop: v$1 is not above v$2"' _ "$version" "$current"
/usr/bin/git rev-parse --verify --quiet "refs/tags/v$version" > /dev/null && echo "stop: v$version is already tagged"
```

## 2. The milestone and what its issues need

```
gh api --paginate 'repos/malachi-hq/malachi/milestones?state=all&per_page=100' \
  --jq '.[] | [.title, .state, .open_issues, .closed_issues] | @tsv' > "$S/milestones"
awk -F'\t' -v t="v$version" '$1 == t' "$S/milestones"
```

No row: stop, the release has no scope yet. A `closed` milestone: stop and report it.

What the issues need decides the lowest version the release can carry, so a branch named too low is caught
now rather than when its merge is refused. For each issue of the milestone, open and closed, read the branch
its `## PR` section names with the repository's reader, and its labels:

```
gh issue list --repo malachi-hq/malachi --milestone "v$version" --state all --limit 500 \
  --json number,labels --jq '.[] | [.number, ([.labels[].name] | join(","))] | @tsv' > "$S/issues"
while IFS=$'\t' read -r n labels; do
  gh issue view "$n" --repo malachi-hq/malachi --json body --jq .body > "$S/issue-$n.md"
  printf '%s\t%s\t%s\n' "$n" "$(scripts/issue-section.sh branch "$S/issue-$n.md" || echo -)" "$labels"
done < "$S/issues"
```

The need of one issue: `major` for a `major` or `breaking` label, `minor` for a `feat/` branch, `patch` for
`fix/`, `perf/` and `revert/`, none otherwise. An issue with no usable branch (`-`) is reported by number:
it cannot be started either. The release needs the largest, and its version must be at least that bump
above the current one:

```
bash -c '. scripts/release_lib.sh
  required=$(next_version "$2" "$3")
  [ "$(version_cmp "$1" "$required")" -ge 0 ] && echo "ok: v$1 holds a $3" \
    || echo "stop: a $3 needs at least v$required"' _ "$version" "$current" "$need"
```

`release.yml` checks the same rule again on the merge, from the pull requests the branch really holds, so a
title typed differently from its branch, or an issue added later, is still caught there.

## 3. `start vX.Y.Z`

On top of sections 1 and 2:

- The milestone is open and holds open issues (`open_issues` above 0). An empty milestone is a release
  nobody has scoped: stop.
- No `release/v$version` exists yet, on the remote or here:

  ```
  /usr/bin/git rev-parse --verify --quiet "refs/remotes/origin/release/v$version"
  /usr/bin/git rev-parse --verify --quiet "refs/heads/release/v$version"
  ```

  Either one: stop and report it. Another open release branch (`git branch -r --list 'origin/release/v*'`)
  is reported, not a stop: two releases can be in progress, and the one merged first publishes first.

Then the branch, from the remote `main`, with no upstream, so nothing ever pushes it to `main` by mistake:

```
/usr/bin/git branch --no-track "release/v$version" origin/main
```

Show the push and ask; only on the yes:

```
/usr/bin/git push origin "release/v$version"
```

Report the branch, the version and its need, and the issues of the milestone, each to start with
`start-issue-work` (`/work <N>`), which now cuts them from this branch.

## 4. `open vX.Y.Z`

On top of sections 1 and 2:

- **Every issue of the milestone is closed** (`open_issues` is 0). An open one is either unfinished or
  belongs to the next release: report it and stop. Moving it is a decision for people, and its branch then
  changes base (`start-issue-work` says how).
- **No pull request into the release branch is still open:**

  ```
  gh pr list --repo malachi-hq/malachi --base "release/v$version" --state open --json number,title,url
  ```

- **No release pull request exists yet:** `gh pr list --repo malachi-hq/malachi --head "release/v$version"
  --state open`. One that exists is reported by URL, not opened twice.

### Bring the release branch up to main

`main` moves while a release is open: Dependabot updates and hotfixes land on it. The release takes them
by a merge, **never a rebase**: a rebase rewrites every commit the issue pull requests merged, and their
branches, reviews and checks would then name commits that are gone.

The merge runs in a worktree of the release branch of its own, never in the primary checkout:

```
wt=~/malachi-release-$version
/usr/bin/git worktree list --porcelain | grep -Fx "branch refs/heads/release/v$version"
# None: a local branch tracking the remote one.
/usr/bin/git worktree add --track -b "release/v$version" "$wt" "origin/release/v$version"
# A local branch that no worktree holds: the worktree, then up to the remote one.
/usr/bin/git worktree add "$wt" "release/v$version"
/usr/bin/git -C "$wt" merge --ff-only "origin/release/v$version"
```

A worktree already holding the branch is used as it is, after checking `git -C "$wt" status --porcelain`
is empty. A local branch with commits the remote one lacks (`git rev-list --count
"origin/release/v$version..release/v$version"` above 0) is a stop: someone's unpushed work.

Then the merge:

```
/usr/bin/git -C "$wt" merge --no-ff -m "Merge main into release/v$version" origin/main
```

- `Already up to date.`: the release already holds main; nothing to push for it.
- **A conflict:** list the files (`git -C "$wt" diff --name-only --diff-filter=U`), run
  `git -C "$wt" merge --abort` so the worktree is clean again, and stop. Resolving a conflict is a change
  to the release nobody has reviewed: it is the user's, never this skill's.
- A merge commit: show `git -C "$wt" log --oneline -1` and the files main brought
  (`git -C "$wt" diff --stat HEAD^1 HEAD`), show the push and ask; only on the yes:

  ```
  /usr/bin/git -C "$wt" push origin "release/v$version"
  ```

  CI runs on that push (`ci.yml` runs on pushes to `release/**`), and the release pull request needs its
  `CI Summary` green. The ruleset on `release/**` requires a pull request, so this push lands only for an
  actor on its bypass list, the maintainer (CONTRIBUTING, Maintainer setup). Refused for lack of the
  bypass: report it and stop. Never route the merge through a pull request from `main` instead, since the
  ruleset squashes it and the release branch would lose `main`'s history.

### The release pull request

Draft, into `main`, from the release branch, titled exactly `release: v$version`: that is the one title
`pr-checks.yml` accepts from `release/v$version`, and the subject the merge commit carries. The body lists
the milestone's issues and points at the release article; it is written to a file, never through a shell
string:

```
{
  echo "Merges the release v$version into main. The merge publishes v$version: its tag, GitHub release,"
  echo "image and changelog section, with one entry per pull request: the issues below, plus Dependabot's"
  echo "updates and the hotfixes merged into main since the previous release."
  echo
  echo "## Issues"
  echo
  gh issue list --repo malachi-hq/malachi --milestone "v$version" --state closed --limit 500 \
    --json number,title --jq '.[] | "- #\(.number) \(.title)"'
  echo
  echo "## Release article"
  echo
  echo "Once the tag exists, \`mix malachi.release.post v$version\` drafts the article from the tag and"
  echo "the changelog section; it covers every issue above (docs/guides/release-communication.md)."
} > "$S/release-body.md"
```

Show the title and the body, and ask; only on the yes:

```
gh pr create --repo malachi-hq/malachi --draft --base main --head "release/v$version" \
  --title "release: v$version" --milestone "v$version" --body-file "$S/release-body.md"
```

Read it back (`gh pr view "release/v$version" --repo malachi-hq/malachi --json url,isDraft,baseRefName,title`)
and check the draft, the base `main` and the title. Finish with the URL on its own line, and say that the
pull request merges with **Create a merge commit**, never a squash: a squash would leave no second parent,
and the release would publish nothing.

## What not to do

- Never rebase or force-push a release branch, and never merge it into `main` yourself.
- Never resolve a merge conflict, and never leave a merge half done in the worktree.
- Never create a release branch without its milestone, nor one at or below the current version.
- Never push, open a pull request or comment without the yes for that one action.
- Never check out a release branch in the primary checkout.
