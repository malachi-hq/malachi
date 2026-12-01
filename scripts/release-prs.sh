#!/usr/bin/env bash
# Records what a release needs from each pull request merged since the previous release (issues #366, #405):
#
#   scripts/release-prs.sh <prev_tag|""> <head> <out_dir>
#
# For every change release_lib.sh's release_entries lists in <prev_tag>..<head> (main's squash merges, its
# merges, and the pull requests squashed into each merged branch), writes <out_dir>/N.json with the pull
# request's labels (names), its author's login, that author's permission on the repository (admin, maintain,
# write, triage, read or none), its body, and its head branch and that branch's repository. release-bump.sh
# reads the labels and the head, release-notes.sh the body and the permission. A change names its pull request
# by the `(#N)` GitHub appends to a merged title, or the `Merge pull request #N from ...` of a default merge
# commit. A merge that names none is looked up by its commit, and the number is recorded in
# <out_dir>/merge-<sha>. With no previous tag (the first release) nothing is fetched: the whole history would
# be one call per pull request ever merged, and the first release has no use for them.
#
# The permission, and not the pull request's author_association: in a repository owned by an organization
# every member is MEMBER, whatever they may do in this repository, and nobody is OWNER.
#
# Needs GITHUB_REPOSITORY and an authenticated gh (GH_TOKEN). Every response goes straight to a file through
# gh's own jq filter: nothing in a title or a body is ever evaluated by a shell, and a login is used in a path
# only when it is made of the characters GitHub allows in one.
#
# A pull request that no longer exists (HTTP 404) is recorded as having no labels and no body, and an author
# GitHub knows no permission for (HTTP 404, a bot, a deleted account) as `none`. Anything else is retried
# RELEASE_PRS_ATTEMPTS times (default 3), RELEASE_PRS_RETRY_DELAY seconds apart (default 5), and then fails
# the run: a release built on a partial read could miss a label that decides its version.
#
# Exits 0 on success, 1 when a fetch keeps failing, 2 on a usage error.
set -uo pipefail

# shellcheck source=scripts/release_lib.sh
. "$(dirname "$0")/release_lib.sh"

usage() {
  sed -n '4p' "$0" | sed 's/^# *//' >&2
  exit 2
}

[ $# -eq 3 ] || usage
prev=$1
head=$2
out=$3
[ -n "${GITHUB_REPOSITORY:-}" ] || {
  echo "release-prs: GITHUB_REPOSITORY is not set" >&2
  exit 2
}
# Checked here because a git log inside the process substitution below fails silently.
for ref in ${prev:+"$prev"} "$head"; do
  git rev-parse --verify -q "$ref^{commit}" > /dev/null || {
    echo "release-prs: $ref names no commit" >&2
    exit 2
  }
done
mkdir -p "$out" || exit 2
[ -n "$prev" ] || exit 0

attempts=${RELEASE_PRS_ATTEMPTS:-3}
PR_FILTER='{labels: [.labels[]?.name], author: (.user.login // ""), body: .body, head_ref: (.head.ref // ""), head_repo: (.head.repo.full_name // "")}'
delay=${RELEASE_PRS_RETRY_DELAY:-5}
work=$(mktemp -d "${TMPDIR:-/tmp}/release-prs.XXXXXX") || exit 2
trap 'rm -rf "$work"' EXIT

# api_get <path under the repository> <jq filter> <file>: 0 on success, 4 when GitHub answers 404, 1 when
# every attempt failed otherwise.
api_get() {
  local path=$1 filter=$2 file=$3 try
  for ((try = 1; try <= attempts; try++)); do
    if gh api "repos/$GITHUB_REPOSITORY/$path" --jq "$filter" > "$file" 2> "$work/err"; then
      return 0
    fi
    grep -q 'HTTP 404' "$work/err" && return 4
    echo "release-prs: reading $path failed (attempt $try/$attempts): $(head -c 300 "$work/err")" >&2
    [ "$try" -lt "$attempts" ] && sleep "$delay"
  done
  return 1
}

fetch() {
  local n=$1 login permission rc
  api_get "pulls/$n" "$PR_FILTER" "$work/pr.json"
  rc=$?
  if [ "$rc" -eq 4 ]; then
    echo "release-prs: #$n does not exist (HTTP 404); recorded with no labels and no body" >&2
    printf '%s\n' '{"labels":[],"author":"","body":null,"head_ref":"","head_repo":""}' > "$work/pr.json"
  elif [ "$rc" -ne 0 ]; then
    return 1
  fi

  login=$(jq -r '.author' "$work/pr.json")
  permission=none
  if [[ $login =~ ^[A-Za-z0-9]([A-Za-z0-9-]*[A-Za-z0-9])?$ ]]; then
    api_get "collaborators/$login/permission" '.permission // "none"' "$work/permission"
    rc=$?
    if [ "$rc" -eq 0 ]; then
      permission=$(cat "$work/permission")
    elif [ "$rc" -ne 4 ]; then
      return 1
    fi
  fi
  jq --arg permission "$permission" '. + {permission: $permission}' "$work/pr.json" > "$out/$n.json"
}

# merge_pr <sha>: the number of the pull request whose merge is <sha>, recorded in <out_dir>/merge-<sha>.
# Nothing is recorded when GitHub knows none (a merge pushed without a pull request).
merge_pr() {
  local sha=$1 rc n
  [[ $sha =~ $RELEASE_SHA_RE ]] || return 0
  api_get "commits/$sha/pulls" ".[] | select(.merge_commit_sha == \"$sha\") | .number" "$work/merge"
  rc=$?
  [ "$rc" -eq 4 ] && return 0
  [ "$rc" -eq 0 ] || return 1
  n=$(head -1 "$work/merge")
  [[ $n =~ ^[0-9]+$ ]] || return 0
  printf '%s\n' "$n" > "$out/merge-$sha"
}

range=$(release_range "$prev" "$head")
while IFS=' ' read -r sha kind subject; do
  if ! n=$(pr_number "$subject"); then
    [ "$kind" = merge ] || continue
    merge_pr "$sha" || {
      echo "release-prs: could not find the pull request of the merge $sha after $attempts attempts" >&2
      exit 1
    }
    n=$(entry_pr "$out" "$sha" "$subject") || continue
  fi
  [ -f "$out/$n.json" ] && continue
  fetch "$n" || {
    rm -f "$out/$n.json"
    echo "release-prs: could not read #$n after $attempts attempts" >&2
    exit 1
  }
done < <(release_entries "$range")
