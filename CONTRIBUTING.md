# Contributing to Malachi

Malachi is an independent OSS implementation inspired by the public design of LinkedIn's NorthGuard (not
affiliated with LinkedIn): a CP log broker on the BEAM, where a
record belongs to a segment, a segment is the unit of replication, and an acknowledged write is durable
on a majority before the client hears about it.

The mechanics of contributing (fork, branch, quality checks, Conventional Commits, the git hooks setup)
are in the [README's Contributing section](README.md#-contributing). This document covers what the
README does not: where to start reading, what "done" means here, and the conventions this project
learned the hard way.

## Where to start

**Start from the [project board](https://github.com/users/HectorIFC/projects/4).** It is ordered, and
every open issue carries a Priority and a Size, so anything in Backlog sized XS or S is a reasonable
entry point. The [`good first issue`](https://github.com/malachi-hq/malachi/labels/good%20first%20issue)
label exists and is worth watching, but it is not always populated: the board is the reliable list.

**Read the umbrella before touching its theme.** Some areas have an issue that records the triage
behind them, including the options that were evaluated and rejected, and why:

| Theme | Read first |
| --- | --- |
| Throughput, the path to 1M msgs/s | [#85](https://github.com/malachi-hq/malachi/issues/85), plus the `throughput` label |
| Diskless topics on object storage | [#109](https://github.com/malachi-hq/malachi/issues/109) |
| Security assessment | [#71](https://github.com/malachi-hq/malachi/issues/71) |

This is not ceremony. #85 lists 14 throughput techniques that were evaluated and **not** adopted, each
with its reason (O_DIRECT conflicts with the BEAM deployment model; acking from page cache weakens the
fsync-before-ack contract the chaos certification enforces). Proposing one of them again without
engaging with the recorded reason wastes your time first.

**Understand the model before changing it.** [docs/guides/log-model.md](docs/guides/log-model.md)
explains what the log guarantees and, just as importantly, what it deliberately does not.
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) is the shorter map.

**Install Git LFS before touching the blog or the kit.** Two folders keep their PNG images in Git LFS
(`.gitattributes`): the blog's charts, `site/blog/**/*.png`, and the social and LinkedIn kit,
`site/kit/**/*.png`. Run `git lfs install` once after installing [git-lfs](https://git-lfs.com); without it a
new image there is committed as a plain file, and CI refuses it. `scripts/site-images-pull.sh` fetches them,
after checking each one against its size budget (150 KB for a chart, 300 KB for a kit image). A PNG anywhere
else under `site/` is neither stored in LFS nor checked by it.

## How an issue is shaped here

Every issue uses the same five sections, whatever its label:
[Context](.github/ISSUE_TEMPLATE/issue.md), Plan, Risks and open questions, Verification, PR. The
template explains what each one is for. Two of them are worth calling out:

**The Plan lists options, not a decision.** Two or more, each with its cost, plus "do nothing" and a
recommendation. An issue with one option is a decision whose reasoning is hidden, and the rejected
options are what stop the same idea returning in six months with the same argument.

**The PR section's branch name is read by tooling.** It goes in a code block, and the repository's
`start-issue-work` skill takes the branch name from there to create the worktree. A paraphrased or
missing name stops the automation.

A `bug` label always means Priority P0 on the board.

## Releases

Every release is announced by a technical article, so a release gathers issues worth announcing together
instead of shipping one pull request at a time.

1. **The scope is a milestone.** The issues of a release are decided first, as the GitHub milestone
   `vX.Y.Z`: the version it will publish, in SemVer, greater than the current `@version` in `mix.exs`.
2. **The release has a branch.** `release/vX.Y.Z` is cut from `main` (the `start-release` skill, `/release
   start vX.Y.Z`, checks the milestone and the version first).
3. **Each issue branches from it.** An issue of the milestone is cut from `release/vX.Y.Z` (`start-issue-work`,
   `/work <N>`), and its pull request targets that branch (`open-issue-pr`, `/open-pr`), where it is squash
   merged. An issue that misses the release leaves the milestone, and its branch moves to the next release's.
4. **The merge into `main` publishes it.** When every issue of the milestone is closed, `main` is merged into
   the release branch (never a rebase) and the pull request `release: vX.Y.Z` opens into `main`
   (`/release open vX.Y.Z`). It merges with **Create a merge commit**, never a squash, and that merge
   publishes exactly `X.Y.Z`: the tag, the GitHub release, the image and one `CHANGELOG.md` entry per pull
   request (each issue's, plus Dependabot's and the hotfixes merged into `main` since the previous release),
   from which the article is written (`mix malachi.release.post vX.Y.Z`).

Two kinds of pull request still go straight to `main`:

- **Dependabot's.** Dependabot cannot target a branch that changes every release. Its updates publish nothing
  on their own and reach users with the next release, when `main` is merged into the release branch. A group
  of updates the `dependency-updates` skill prepares is an issue like any other, in a release's milestone.
- **A hotfix:** an issue labelled `bug` with no release milestone (none, or a theme rather than `vX.Y.Z`). It
  is cut from `main`, and its merge publishes a patch. An open release then takes it when `main` is merged
  into it.

`pr-checks` refuses any other pull request into `main` once the repository variable `RELEASE_BRANCH_FLOW` is
`on` (before that it only warns), and names the release branch to target when the pull request has a
`vX.Y.Z` milestone. A hotfix whose title needs more than a patch (`feat`, `!`, or the `major` label) is
refused too: it ships in a release.

## What publishes a release

The merge of `release/vX.Y.Z` into `main` publishes `X.Y.Z`, and a hotfix publishes a patch; no other merge
publishes anything. The release workflow refuses a release branch whose name is not greater than the previous
release, or is lower than what the changes it holds need. Each change needs what its pull request's title
says, in Conventional Commits form (`type(scope)!: summary`); `pr-checks` refuses a title the release would
not understand.

| Title | The release needs at least |
| --- | --- |
| `feat` | a minor |
| `fix`, `perf`, `revert`, `chore(deps)`, `chore(docker)` | a patch |
| `!` after the type or scope (`feat!:`, `fix(api)!:`), or the `major` label | a major |
| `docs`, `chore`, `ci`, `test`, `refactor`, `style`, `build` | nothing more: listed in the release's notes |

A release pull request is titled exactly `release: vX.Y.Z` after its branch, and no other pull request may
be. No label other than `major` and `bug` (a hotfix) has an effect; the old `release` label no longer
publishes anything.

A release deserves more than a line in a list. Write two or three sentences in the issue's `## PR`
section under `**Release highlights**` (or in the pull request's `## Release highlights` section) and they
open the release notes, one entry per pull request. Only a pull request whose author has write access to the
repository contributes highlights, since a description can be edited after the merge.

A change an operator has to act on when upgrading (a setting to add, a step before a rolling restart, a
behaviour that changes) goes in the pull request's `## Upgrading` section. It is printed under Upgrading
in the release notes and in `CHANGELOG.md`, under the same write access rule as the highlights.

### Maintainer setup

The flow relies on repository settings no file holds:

- **Merge commits allowed.** The repository must allow merge commits as well as squash merges: a release
  merges into `main` with one. A ruleset on `release/**` requires a pull request and `CI Summary`, allows only
  squash merges, and has no rule against deletion, so the repository's setting that deletes a merged branch
  removes the release branch after its merge. Its bypass list holds the maintainer (the repository admin
  role): `/release open` pushes the merge of `main` into the release branch directly, which the
  pull request rule would otherwise refuse, and a pull request from `main` would be squashed and lose
  `main`'s history.
- **`main`'s ruleset** requires `CI Summary` on the release pull request like any other.
- **The first milestone** `vX.Y.Z` exists before the first release starts.
- **`RELEASE_BRANCH_FLOW=on`.** The repository variable turns the target branch check of `pr-checks` from a
  warning into a failure. Set it once the pull requests opened into `main` before the flow have merged or
  moved to a release branch.

## What "done" means

Passing CI is the floor, not the bar. Before a change is ready:

```bash
mix test --include multinode
mix format --check-formatted
mix credo --strict
mix dialyzer
mix docs --warnings-as-errors
mix coveralls
```

Coverage aims at 100% on the files a change touches, and 80% is the floor. CI fails below 85% on the
whole suite (`minimum_coverage` in `coveralls.json`, the only place the threshold is set).

### How CI runs the suite

CI runs the suite once, split across `TEST_PARTITIONS` jobs (8) that run at the same time: `mix test
--partitions` gives each test module to one partition, so together they run every test once. Each one
exports its coverage, and the Coverage job merges the exports, applies the threshold and uploads the one
report Codecov receives. Code Quality runs the checks that read the source rather than run it (warnings,
formatting, design tokens, credo, unused dependencies, Hex advisories) and the docs build, and none of them
hides a failure behind `continue-on-error` (#390). One partition runs locally as CI runs it:

```bash
MIX_TEST_PARTITION=3 mix test --partitions 8
```

A module runs whole inside one partition, so the slowest module sets the floor of the partition that gets
it: a module of a few minutes is better split, and one that shares nothing with the running application is
better async. Measured on the Linux runners for #390: before, the five green runs on main of the old
single job suite (runs 45717082251, 45745739980, 45831056103, 45862513551 and 45865484130); after, four
attempts of one commit of its pull request (run 45912431193). Each range is the spread between those runs,
the noise of the runners:

| | Before (5 runs) | After (4 runs) |
|---|---|---|
| CI run, first job start to CI Summary | 23 min 51 s to 25 min 37 s | 6 min 3 s to 7 min 6 s |
| The suite | one job of 21 min 47 s to 23 min 33 s (in the first run, 1275 s of tests: 72 s async, 1203 s sync) | 8 partitions, the slowest 268 s to 291 s, then Coverage 66 s to 82 s |
| Code Quality | 20 min 42 s to 24 min 5 s, running the suite and Dialyzer a second time | 48 s to 67 s |

Changes to durability, replication, storage, retention or failover also run the chaos drills, which inject real
faults into a 3-node cluster and certify that every acknowledged write survives:

```bash
./scripts/docker-chaos-test.sh      # node faults: kill, partition, stall, rolling restart
./scripts/docker-storage-chaos.sh   # storage faults: corruption, truncation, a full volume
./scripts/docker-retention-chaos.sh # deletes: a kill mid-expiry, a hold, a slow group, a reshard, a wrong clock
```

### Three conventions that are not obvious

**A test must fail without the fix.** Write the change, then revert it and confirm the new test goes
red. This is not a formality: a set of six tests in this repository was once presented as the
regression guard for a durability fix, and every one of them passed on a tree that still had the bug.
Reverting half the fix would have kept the suite green and shipped the loss again. State in the PR
which tests fail without the change, and how many.

**A performance decision carries its benchmark, and "no difference" is a result.** Say what you will
measure, on which harness, with how many repetitions, and what noise floor makes a difference real,
*before* you run it. Otherwise the measurement confirms whatever was already believed. Issue
[#82](https://github.com/malachi-hq/malachi/issues/82) is the worked example, and it cuts both ways.
Switching `fsync` to `fdatasync` was implemented and measured against an A-A control: the median
per-flush latency moved by less than the control's own variance, the change was not merged, and that
measurement is what showed that [#83](https://github.com/malachi-hq/malachi/issues/83) had to land
before #82 could be answered. Re-measured on preallocated segments, the median still tied while the
p99 halved (381us to 182us), so the issue stayed open with a sharper question instead of being closed
on its first answer. "No difference" held for the statistic that was measured, and said nothing about
the one that was not.

**Documentation that promises more than the code delivers is a defect, not a rough edge.** A moduledoc
here once claimed the segment store fenced a returning old primary. It did not, and the gap between the
sentence and the code cost 519 acknowledged records before anyone noticed. If you change what the code
guarantees, change the sentence that describes it in the same commit; if you find a sentence that
overstates, fixing it is a contribution on its own.

## Pull requests

Keep unrelated fixes in their own commits. Pre-existing debt found along the way (a credo finding, a
stale doc, an inconsistent helper) is welcome, in a separate commit from the feature, so a revert of one
does not drag the other.

If you work with Claude Code, the repository's `prepare-commits` skill (`/commits`) does that split for
you without committing anything: it assigns every change to a commit, splitting a file by hunk when it
belongs to more than one, writes each message and one patch per commit, checks that the patches replay
to the intended tree, and hands back a script that creates the commits in order and then removes its own
files. You read the messages and run the script.

Write the commit message for the person who will read it in a year with no memory of the discussion:
what changed, why the alternative was not taken, and what it does not cover. Prose over bullet lists.

Reviews here are adversarial on purpose. A reviewer trying to break your change and failing is worth
more than one agreeing with it, and a finding against your own work is a good outcome, not an
embarrassment.

What a reviewer flags, and how severe it is, is written down in [`REVIEW.md`](REVIEW.md). The managed
Code Review reads it on pull requests, and so does the local review below.

If you work with Claude Code, the adversarial review runs on the branch before you call the work done. The
`adversarial-review` skill has parallel reviewer subagents that see only the diff and `REVIEW.md`, then a
verifier per finding that tries to refute it, and finally the surviving findings as numbered options for
you to choose from. Nothing is changed before you choose.

The review runs once when the work is ready: when you ask for it by name ("review the branch"), or when
`prepare-commits` starts it before the commits are written. That first round is the full review. Later
rounds are deltas: each reviews only what changed since the last complete round, and is told what was
already fixed or declined, so a finding is not raised twice. A base allows three rounds. After the third,
what is still open goes to the pull request review or to a follow-up issue, not to another round, unless
you ask for one extra round by name. A rebase onto a newer base (the release branch the branch was cut
from, or `origin/main` for a hotfix, as `scripts/branch-base.sh` resolves it) starts the count again, since
it is a new branch as far as review goes.

A Stop hook (`scripts/auto-review-hook.sh`, registered in `.claude/settings.json`) does not run the review.
It says once, when a branch has commits ahead of its base and no round has run for it yet, and it
never blocks a turn. To turn that reminder off for a session, start Claude Code with
`MALACHI_SKIP_AUTO_REVIEW=1`. Sessions already open when this changed keep the old behaviour until they
restart, or until they start with that variable set.

A second opinion is there when you ask for it by name: the `pr-agent-review` skill (`/pr-agent`) runs a
port of [PR-Agent](https://github.com/The-PR-Agent/pr-agent)'s review, improve and describe on the
branch or on a pull request by number. It checks the diff against the Plan and Verification of the issue
it implements, proposes code suggestions that an independent pass scores, and describes the change,
printing everything to the terminal and posting nothing. Trust `adversarial-review` for defects, and
this one for compliance with the issue, suggestions and the summary. Both read the diff the same way,
through `scripts/pin-diff.sh`.

## Getting help

Open an issue with the template, or comment on an existing one. An observation you cannot yet fit into
a full Plan is still worth filing: blank issues are enabled for exactly that, and triage will shape it.
