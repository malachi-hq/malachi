---
description: 'Start a release branch from its milestone, or open its pull request into main'
argument-hint: start vX.Y.Z | open vX.Y.Z
---

Start or open the Malachi release named by $ARGUMENTS: `start vX.Y.Z` or `open vX.Y.Z`. Ask for the mode
or the version when either is missing.

Follow the `start-release` skill exactly. For `start`: check the version (SemVer, above the current
`@version`, not tagged), the milestone `vX.Y.Z` (open, with open issues) and what its issues need (a
`feat/` branch a minor, a `major` or `breaking` label a major), then create `release/vX.Y.Z` from
`origin/main` with no upstream. For `open`: check that every issue of the milestone is closed and no pull
request into the release branch is open, merge the current `origin/main` into the release branch in its
own worktree (never a rebase, and a conflict is aborted and reported), then open the draft pull request
`release: vX.Y.Z` into main, listing the issues and pointing at the release article.

Show each push and the pull request before it happens, and do it only on a yes for that one action.
Finish with the branch, or the pull request URL, on its own line.

Stop and report instead of proceeding when a check fails. Never rebase or force-push a release branch,
never resolve a conflict, and never merge the pull request.
