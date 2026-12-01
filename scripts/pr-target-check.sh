#!/usr/bin/env bash
# Checks the branch a pull request targets, from pr-checks.yml:
#
#   scripts/pr-target-check.sh
#
# A release is a branch `release/vX.Y.Z` scoped by the milestone `vX.Y.Z`, and an issue's pull request targets
# its release's branch. main takes only three kinds of pull request:
#   - a release: its head is this repository's `release/vX.Y.Z`;
#   - Dependabot's, by its author `dependabot[bot]` (a login no person can register), not by its branch name;
#   - a hotfix: labelled `bug`, with no milestone of a release (none, or one not named `vX.Y.Z`), whose title
#     needs no more than a patch (release_lib.sh's bump_for: no `feat`, no `!`, no `major` label). A hotfix
#     publishes a patch, so one that needs more would fail every later release run until a release merged.
# A pull request into `release/vX.Y.Z` whose milestone names another release is told which branch to target.
#
# Reads, from the environment, BASE_REF and HEAD_REF (branch names), HEAD_REPO and REPO (owner/name),
# PR_AUTHOR (login), PR_LABELS (a JSON array of label names), PR_MILESTONE (its title, or empty) and
# PR_TITLE.
# FLOW is the repository variable RELEASE_BRANCH_FLOW: until it is `on`, a pull request that breaks the rule
# gets a warning and passes, so the pull requests open when the flow arrived are not failed for it.
#
# Exits 0, or 3 with the branch to target. The values are data: nothing in them is evaluated.
set -uo pipefail

# shellcheck source=scripts/release_lib.sh
. "$(dirname "$0")/release_lib.sh"

base=${BASE_REF:-}
head=${HEAD_REF:-}
milestone=${PR_MILESTONE:-}
labels=$(printf '%s' "${PR_LABELS:-[]}" | jq -r '.[]? | strings' 2> /dev/null) || labels=""

release_of_milestone=""
[[ $milestone =~ ^v((0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*))$ ]] && release_of_milestone="release/$milestone"

# refuse <message...>: the rule is broken; fails when the flow is on, warns otherwise.
refuse() {
  if [ "${FLOW:-}" = on ]; then
    printf '%s\n' "$@" >&2
    exit 3
  fi
  printf '::warning::%s\n' "$*"
  echo "RELEASE_BRANCH_FLOW is not on yet, so this pull request passes."
  exit 0
}

if [ "$base" != main ]; then
  if [[ $base =~ $RELEASE_BRANCH_RE ]] && [ -n "$release_of_milestone" ] && [ "$base" != "$release_of_milestone" ]; then
    refuse "This pull request targets $base, but its milestone $milestone belongs to $release_of_milestone." \
      "Change its base to $release_of_milestone, or its milestone to v${BASH_REMATCH[1]}."
  fi
  echo "Targets $base."
  exit 0
fi

if [[ $head =~ $RELEASE_BRANCH_RE ]] && [ -n "${REPO:-}" ] && [ "${HEAD_REPO:-}" = "$REPO" ]; then
  echo "The release v${BASH_REMATCH[1]} targets main."
  exit 0
fi

if [ "${PR_AUTHOR:-}" = "dependabot[bot]" ]; then
  echo "A Dependabot update targets main; it is published with the next release."
  exit 0
fi

if has_label "$labels" bug && [ -z "$release_of_milestone" ]; then
  need=$(bump_for "${PR_TITLE:-}" "$labels")
  if [ "$(bump_rank "$need")" -gt 1 ]; then
    refuse "A hotfix publishes a patch, and this pull request needs a $need (its title or the major label)." \
      "Give the issue the milestone vX.Y.Z of a release and target release/vX.Y.Z, or retitle it as a fix."
  fi
  echo "A hotfix (labelled bug, no release milestone) targets main; it publishes a patch."
  exit 0
fi

if [ -n "$release_of_milestone" ]; then
  refuse "This pull request belongs to the milestone $milestone: target $release_of_milestone, not main."
fi
refuse "main takes a release branch, Dependabot, or a hotfix (labelled bug, with no vX.Y.Z milestone)." \
  "Give the issue the milestone vX.Y.Z of its release and target release/vX.Y.Z, or label it bug if it is a hotfix."
