#!/usr/bin/env bash
# The base a branch was cut from, for the review tooling that compares a branch with it:
#
#   scripts/branch-base.sh [--prefer <ref>] [<rev>]
#
# Prints `<ref> <merge base>`: the remote branch <rev> (HEAD by default) was cut from, and the commit where
# <rev> left it. An issue branch is cut from its release's `origin/release/vX.Y.Z`, a hotfix from
# `origin/main`. Of those candidates, the one whose merge base with <rev> leaves the fewest commits of <rev>
# after it is the base. A tie goes to the release with the highest version, then to origin/main: a branch cut
# from a release branch no issue has merged into yet is as close to main, and leaves the same diff. When the
# tied candidates have different merge bases, a warning on stderr names them.
#
# --prefer <ref> (`origin/main` or `origin/release/vX.Y.Z`) is for a caller that already knows the base the
# branch should have, from its issue's milestone: a tie then goes to that ref. A hotfix cut from main right
# after a release branch was cut from the same commit ties with that release, and so does an issue of a
# release started from the same main as a higher one; without the hint the highest release would win, and a
# caller comparing the name would take the branch for one cut from another base.
#
# Reads only what was already fetched, never the network: it runs in the Stop hook. A remote branch under
# origin/release/ that is not named vX.Y.Z is not a candidate.
#
# Exits 0; 1 when no candidate shares history with <rev> (no origin/main and no release branch fetched);
# 2 on a usage error or a <rev> that names no commit.
set -uo pipefail

# git reads these ahead of the directory it runs in, so a session started from inside a git hook would
# otherwise have this look at another repository.
unset GIT_DIR GIT_WORK_TREE GIT_COMMON_DIR GIT_INDEX_FILE

# shellcheck source=scripts/release_lib.sh
. "$(dirname "$0")/release_lib.sh"

usage() {
  sed -n '4p' "$0" | sed 's/^# *//' >&2
  exit 2
}

prefer=''
if [ "${1:-}" = --prefer ]; then
  [ $# -ge 2 ] || usage
  prefer=$2
  shift 2
  if [ "$prefer" != origin/main ] && ! [[ ${prefer#origin/} =~ $RELEASE_BRANCH_RE && $prefer == origin/* ]]; then
    echo "branch-base: --prefer takes origin/main or origin/release/vX.Y.Z, not $prefer" >&2
    exit 2
  fi
fi
[ $# -le 1 ] || usage
rev=${1:-HEAD}
git rev-parse --verify --quiet "$rev^{commit}" > /dev/null || {
  echo "branch-base: $rev names no commit" >&2
  exit 2
}

# candidates: the release branches, highest version first, then origin/main: the order a tie is decided in.
candidates() {
  git for-each-ref --format='%(refname:lstrip=3)' refs/remotes/origin/release/ |
    while IFS= read -r name; do
      [[ $name =~ $RELEASE_BRANCH_RE ]] && printf '%s origin/%s\n' "${BASH_REMATCH[1]}" "$name"
    done |
    sort -t. -k1,1nr -k2,2nr -k3,3nr | cut -d' ' -f2
  git rev-parse --verify --quiet refs/remotes/origin/main > /dev/null && echo origin/main
}

refs=() bases=() distances=()
while IFS= read -r ref; do
  base=$(git merge-base "$rev" "$ref" 2> /dev/null) || continue
  distance=$(git rev-list --count "$base..$rev" 2> /dev/null) || continue
  refs+=("$ref") bases+=("$base") distances+=("$distance")
done < <(candidates)

best=''
for i in "${!refs[@]}"; do
  if [ -z "$best" ] || [ "${distances[i]}" -lt "${distances[best]}" ]; then best=$i; fi
done
# The caller's expected base wins a tie with the one the order picked.
for i in "${!refs[@]}"; do
  [ -n "$best" ] && [ "${refs[i]}" = "$prefer" ] && [ "${distances[i]}" -eq "${distances[best]}" ] && best=$i
done

[ -n "$best" ] || {
  echo "branch-base: no origin/main nor origin/release/vX.Y.Z shares history with $rev" >&2
  exit 1
}

tied=''
for i in "${!refs[@]}"; do
  [ "${distances[i]}" -eq "${distances[best]}" ] && [ "${bases[i]}" != "${bases[best]}" ] && tied="$tied ${refs[i]}"
done
[ -z "$tied" ] || echo "branch-base: warning: ${refs[best]} is the base, but$tied is as close with another merge base" >&2
printf '%s %s\n' "${refs[best]}" "${bases[best]}"
