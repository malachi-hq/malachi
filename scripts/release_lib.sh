# shellcheck shell=bash
# The release rule, in one place. Sourced by scripts/release-prs.sh, release-bump.sh and release-notes.sh,
# so the pull request title check, the release gate and the grouped notes read the history the same way; by
# branch-base.sh and pr-target-check.sh for the release branch name and the bump a title needs; and by the
# start-release skill, under bash -c, for the version checks (version_cmp, next_version).
#
# A release is a branch `release/vX.Y.Z`: the issue pull requests are squash merged into it, and it is merged
# into main with a merge commit, which publishes exactly X.Y.Z. Two other kinds of pull request reach main
# directly, as squash merges: a hotfix (labelled `bug`), which publishes a patch, and everything else
# (Dependabot, the published results), which publishes nothing and is listed in the next release's notes.
#
# release_entries reads that shape. On main's first parents, a commit with one parent is a squash merge, whose
# subject is its pull request's title with the number GitHub appends, `type(scope)!: summary (#N)`. A commit
# with two parents is a merge, `release: vX.Y.Z (#N)` (or `Merge pull request #N from ...`), and the pull
# requests merged into its branch are its second parent's first parents, `merge^1..merge^2`. The subjects are
# what decide: they are written when the pull request merges and never change afterwards, unlike a title.
#
# Each change weighs what its version needs, from its subject and its pull request's labels:
#
#   type(scope)!: ...  or the label `major`        major
#   feat                                           minor
#   fix, perf, revert, chore(deps), chore(docker)  patch
#   docs chore ci test refactor style build        none
#   anything else                                  unknown (counted as none; see release-bump.sh)
#
# Labels are compared whole, one per line: `majority` is not `major`.

RELEASE_TYPES=" feat fix docs style refactor perf test chore ci build revert "
# A scope is anything but parentheses, so `fix(a) (b): x` is not read as the scope `a) (b`.
RELEASE_SUBJECT_RE='^([a-z]+)(\(([^()]+)\))?(!)?: (.+)$'
RELEASE_PR_RE='\(#([0-9]+)\)$'
RELEASE_MERGE_RE='^Merge pull request #([0-9]+) from '
# Read by the scripts that source this file.
# shellcheck disable=SC2034
RELEASE_VERSION_RE='^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$'
RELEASE_BRANCH_RE='^release/v((0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*))$'
# shellcheck disable=SC2034
RELEASE_TITLE_RE='^release: v((0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*))$'
# shellcheck disable=SC2034
RELEASE_SHA_RE='^[0-9a-f]{40}$'

# parse_subject <subject>: sets CT_TYPE, CT_SCOPE, CT_BANG (`!` or empty) and CT_SUMMARY, and returns 1
# when the subject is not `type(scope)!: summary` with a known type. CT_SUMMARY is read by release-notes.sh.
# shellcheck disable=SC2034
parse_subject() {
  CT_TYPE='' CT_SCOPE='' CT_BANG='' CT_SUMMARY=''
  [[ $1 =~ $RELEASE_SUBJECT_RE ]] || return 1
  case "$RELEASE_TYPES" in
    *" ${BASH_REMATCH[1]} "*) ;;
    *) return 1 ;;
  esac
  CT_TYPE=${BASH_REMATCH[1]}
  CT_SCOPE=${BASH_REMATCH[3]}
  CT_BANG=${BASH_REMATCH[4]}
  CT_SUMMARY=${BASH_REMATCH[5]}
}

# pr_number <subject>: the pull request a subject names, or nothing: the number GitHub appends at the very end
# of a merged title, or the one a default merge commit's subject starts with. Only the last `(#N)` counts: a
# title that already ends in `(#123)` is squashed as `... (#123) (#400)`.
pr_number() {
  if [[ $1 =~ $RELEASE_PR_RE ]] || [[ $1 =~ $RELEASE_MERGE_RE ]]; then
    printf '%s\n' "${BASH_REMATCH[1]}"
  else
    return 1
  fi
}

# has_label <labels> <name>: whether one line of <labels> is exactly <name>. Not a pipe: grep -q leaves at the
# first match, and under pipefail a writer that was still at it would turn a label that is there into a failure.
has_label() {
  grep -qxF -- "$2" <<< "$1"
}

# bump_for <subject> <labels>: major, minor, patch, none or unknown, from the table above.
bump_for() {
  local subject=$1 labels=$2
  if has_label "$labels" major; then
    echo major
    return
  fi
  if ! parse_subject "$subject"; then
    echo unknown
  elif [ -n "$CT_BANG" ]; then
    echo major
  else
    case "$CT_TYPE" in
      feat) echo minor ;;
      fix | perf | revert) echo patch ;;
      chore) case "$CT_SCOPE" in deps | docker) echo patch ;; *) echo none ;; esac ;;
      *) echo none ;;
    esac
  fi
}

# bump_rank <bump>: the order max_bump compares in; unknown ranks as none.
bump_rank() {
  case "$1" in
    major) echo 3 ;;
    minor) echo 2 ;;
    patch) echo 1 ;;
    *) echo 0 ;;
  esac
}

# max_bump <a> <b>: the larger of two bumps, none when both are none or unknown.
max_bump() {
  if [ "$(bump_rank "$1")" -ge "$(bump_rank "$2")" ]; then
    [ "$(bump_rank "$1")" -eq 0 ] && echo none || echo "$1"
  else
    echo "$2"
  fi
}

# version_cmp <a> <b>: -1, 0 or 1 as the version a is lower than, equal to or greater than b. Both must
# match RELEASE_VERSION_RE; callers check.
version_cmp() {
  local a b i
  IFS=. read -ra a <<< "$1"
  IFS=. read -ra b <<< "$2"
  for i in 0 1 2; do
    if [ "${a[i]}" -lt "${b[i]}" ]; then
      echo -1
      return
    elif [ "${a[i]}" -gt "${b[i]}" ]; then
      echo 1
      return
    fi
  done
  echo 0
}

# next_version <version> <bump>: the version after <version> for a major, minor or patch bump.
next_version() {
  local v
  IFS=. read -ra v <<< "$1"
  case "$2" in
    major) echo "$((v[0] + 1)).0.0" ;;
    minor) echo "${v[0]}.$((v[1] + 1)).0" ;;
    *) echo "${v[0]}.${v[1]}.$((v[2] + 1))" ;;
  esac
}

# tag_version <tag|"">: the version a release tag names, 0.0.0 for no tag (the first release).
tag_version() {
  if [ -z "$1" ]; then echo 0.0.0; else echo "${1#v}"; fi
}

# is_release_noise <subject>: the commits no reader acts on, which never count nor appear in the notes: the
# version bump the release job pushes, and the results the Publish results workflow pushes.
is_release_noise() {
  case "$1" in
    "chore: bump version"* | "chore(results):"*) return 0 ;;
    *) return 1 ;;
  esac
}

# release_range <prev_tag> <head>: the git range of a release, the whole history when there is no tag yet.
release_range() {
  if [ -n "$1" ]; then printf '%s..%s\n' "$1" "$2"; else printf '%s\n' "$2"; fi
}

# release_entries <range>: every change in <range>, in merge order, one line each: `<sha> <kind> <subject>`.
# <kind> is `main` for a commit with one parent on main's first parents, `merge` for one with two, and
# `branch` for each first-parent commit of a merge's branch, listed right after its merge. A commit with two
# parents inside a branch is main merged into it (a release branch takes main's hotfixes that way), already
# listed on main's side, so it is left out; so is the noise. Callers check that the range's refs exist.
# The fields are split on the unit separator, never on whitespace: a root commit's parents are empty, and
# whitespace would let its subject slide into them.
release_entries() {
  local sha parents subject first second
  while IFS=$'\x1f' read -r sha parents subject; do
    is_release_noise "$subject" && continue
    read -r first second _ <<< "$parents"
    if [ -z "$second" ]; then
      printf '%s main %s\n' "$sha" "$subject"
      continue
    fi
    printf '%s merge %s\n' "$sha" "$subject"
    while IFS=$'\x1f' read -r sha parents subject; do
      [[ $parents == *" "* ]] && continue
      is_release_noise "$subject" && continue
      printf '%s branch %s\n' "$sha" "$subject"
    done < <(git log --reverse --first-parent --format='%H%x1f%P%x1f%s' "$first..$second")
  done < <(git log --reverse --first-parent --format='%H%x1f%P%x1f%s' "$1")
}

# entry_pr <prs_dir> <sha> <subject>: the pull request a change belongs to: the number its subject names, or,
# for a merge whose subject names none, the one release-prs.sh found by its commit (<prs_dir>/merge-<sha>).
entry_pr() {
  local file="$1/merge-$2"
  pr_number "$3" && return 0
  [ -f "$file" ] || return 1
  cat "$file"
}

# pr_labels <prs_dir> <number>: the labels release-prs.sh recorded for a pull request, one per line.
pr_labels() {
  local file="$1/$2.json"
  [ -n "$2" ] && [ -f "$file" ] || return 0
  jq -r '.labels[]?' "$file"
}

# release_version <prs_dir> <number>: X.Y.Z when the pull request merged this repository's branch
# `release/vX.Y.Z`, and returns 1 otherwise. A fork can name its branch the same, so the head's repository
# must be GITHUB_REPOSITORY.
release_version() {
  local file="$1/$2.json" ref repo
  [ -n "$2" ] && [ -f "$file" ] || return 1
  ref=$(jq -r '.head_ref // ""' "$file")
  repo=$(jq -r '.head_repo // ""' "$file")
  [ -n "${GITHUB_REPOSITORY:-}" ] && [ "$repo" = "$GITHUB_REPOSITORY" ] || return 1
  [[ $ref =~ $RELEASE_BRANCH_RE ]] || return 1
  printf '%s\n' "${BASH_REMATCH[1]}"
}
