#!/usr/bin/env bash
# The release gate (issues #366 and #405): which version, if any, the changes since the previous release publish.
#
#   scripts/release-bump.sh --check | --range <prev_tag|""> <head> <prs_dir> [--trigger <sha>]
#
# --check   validates the pull request title in PR_TITLE (pr-checks.yml): `type(scope)!: summary` with a
#           known type. A release pull request, whose head in PR_HEAD_REF is `release/vX.Y.Z`, takes exactly
#           `release: vX.Y.Z` instead, and no other pull request may. Exits 0, or 3 with the accepted forms.
# --range   prints the version to publish, or none, from the changes in <prev_tag>..<head> that
#           release_lib.sh's release_entries lists, with the labels and heads release-prs.sh recorded in
#           <prs_dir>:
#             - a merge of this repository's `release/vX.Y.Z` publishes X.Y.Z. It fails when X.Y.Z is not
#               greater than <prev_tag>, or is lower than what the range needs: every change counts, inside
#               the release branch and on main, `feat` a minor and `!` or the `major` label a major. Two
#               release merges in one range fail too, since the first one's version would never be published.
#             - otherwise a hotfix, a change on main whose pull request is labelled `bug`, publishes a patch.
#               It fails when that change needs more than a patch: only a release branch publishes one.
#             - otherwise none. A change on main that needs a version but is no hotfix (a `feat` merged
#               straight into main) is said on stderr, and is published by the next release.
#           Every change is read, not only the merge that started the run: releases run one at a time, so a
#           merge whose own run was cancelled while queued must still be published by the next run.
#           A subject with no recognised type counts as none, except the commit named by --trigger (the
#           merge this run is for): that one exits 3, unless it is a release merge or a hotfix.
#           Needs GITHUB_REPOSITORY.
#
# Exits 2 on a usage error. The title and the subjects are data: nothing in them is evaluated.
set -uo pipefail

# shellcheck source=scripts/release_lib.sh
. "$(dirname "$0")/release_lib.sh"

usage() {
  sed -n '4p' "$0" | sed 's/^# *//' >&2
  exit 2
}

check_title() {
  local title=${PR_TITLE:-} head=${PR_HEAD_REF:-}
  if [[ $head =~ $RELEASE_BRANCH_RE ]]; then
    local version=${BASH_REMATCH[1]}
    if [ "$title" = "release: v$version" ]; then
      echo "The title names the release this branch publishes: v$version."
      return 0
    fi
    echo "A release pull request from $head is titled exactly: release: v$version" >&2
    return 3
  fi
  if [[ $title =~ $RELEASE_TITLE_RE ]]; then
    echo "Only a pull request from release/v${BASH_REMATCH[1]} is titled release: v${BASH_REMATCH[1]}." >&2
    return 3
  fi
  if parse_subject "$title"; then
    echo "The title follows Conventional Commits: type $CT_TYPE${CT_SCOPE:+, scope $CT_SCOPE}${CT_BANG:+, breaking}."
    return 0
  fi
  {
    echo "The pull request title must be type(scope)!: summary, with type one of:${RELEASE_TYPES% }."
    echo "The scope and the ! (a breaking change) are optional. Examples:"
    echo "  feat: add range reads"
    echo "  fix(storage): close the segment on rollover"
    echo "  feat!: drop the v1 wire protocol"
    echo "  docs: describe retention"
  } >&2
  return 3
}

range_version() {
  local prev=$1 head=$2 prs=$3 trigger=$4
  local sha kind subject n labels b v ref range target
  local need=none release='' release_merges='' hotfix='' too_big=''
  # Checked here because a git log inside the process substitution below fails silently.
  for ref in ${prev:+"$prev"} "$head"; do
    git rev-parse --verify -q "$ref^{commit}" > /dev/null || {
      echo "release-bump: $ref names no commit" >&2
      return 2
    }
  done
  [ -d "$prs" ] || {
    echo "release-bump: $prs is not a directory" >&2
    return 2
  }
  [ -n "${GITHUB_REPOSITORY:-}" ] || {
    echo "release-bump: GITHUB_REPOSITORY is not set" >&2
    return 2
  }
  [ -z "$prev" ] || [[ ${prev#v} =~ $RELEASE_VERSION_RE ]] || {
    echo "release-bump: $prev is not a release tag (vX.Y.Z)" >&2
    return 2
  }

  range=$(release_range "$prev" "$head")
  while IFS=' ' read -r sha kind subject; do
    n=$(entry_pr "$prs" "$sha" "$subject")
    labels=$(pr_labels "$prs" "$n")
    if [ "$kind" = merge ] && v=$(release_version "$prs" "$n"); then
      release=$v
      release_merges="$release_merges $sha"
      # The release pull request's own title names no type; only its `major` label weighs.
      has_label "$labels" major && need=$(max_bump "$need" major)
      continue
    fi

    b=$(bump_for "$subject" "$labels")
    need=$(max_bump "$need" "$b")
    [ "$kind" = branch ] && continue

    if has_label "$labels" bug; then
      hotfix=$sha
      [ "$(bump_rank "$b")" -gt 1 ] && too_big="$too_big ${n:+#$n }($b): $subject"$'\n'
      continue
    fi

    if [ "$b" = unknown ]; then
      if [ -n "$trigger" ] && [ "$sha" = "$trigger" ]; then
        target="its pull request"
        [ -n "$n" ] && target="pull request #$n"
        {
          echo "The merge $sha has no Conventional Commits type in its subject: $subject"
          echo "If it is a hotfix, apply the label \`bug\` to $target and re-run this workflow."
          echo "Otherwise leave it: it is listed under Other in the next release."
        } >&2
        return 3
      fi
      echo "release-bump: $sha has no recognised type, counted as none: $subject" >&2
    elif [ "$(bump_rank "$b")" -gt 0 ]; then
      echo "release-bump: $sha needs a $b but reached main outside a release branch; the next release publishes it: $subject" >&2
    fi
  done < <(release_entries "$range")

  local current required merges
  current=$(tag_version "$prev")
  read -ra merges <<< "$release_merges"
  if [ "${#merges[@]}" -gt 1 ]; then
    {
      echo "${#merges[@]} release branches were merged since ${prev:-the first commit}: ${merges[*]}"
      echo "Only one version can be published from here; tag the earlier one by hand, then re-run."
    } >&2
    return 3
  fi

  if [ -n "$release" ]; then
    if [ "$(version_cmp "$release" "$current")" -le 0 ]; then
      echo "release/v$release is not greater than the previous release, v$current." >&2
      return 3
    fi
    required=$(next_version "$current" "$need")
    if [ "$(version_cmp "$release" "$required")" -lt 0 ]; then
      echo "release/v$release is lower than v$required: the release holds a change that needs a $need since v$current." >&2
      return 3
    fi
    echo "$release"
  elif [ -n "$hotfix" ]; then
    if [ -n "$too_big" ]; then
      {
        echo "A hotfix publishes a patch, and these need more; ship them in a release branch:"
        printf '%s' "$too_big"
      } >&2
      return 3
    fi
    next_version "$current" patch
  else
    echo none
  fi
}

case "${1:-}" in
  --check)
    [ $# -eq 1 ] || usage
    check_title
    ;;
  --range)
    [ $# -eq 4 ] || { [ $# -eq 6 ] && [ "$5" = --trigger ] && [ -n "$6" ]; } || usage
    trigger=""
    if [ $# -eq 6 ]; then
      trigger=$(git rev-parse --verify -q "$6^{commit}") || {
        echo "release-bump: $6 names no commit" >&2
        exit 2
      }
    fi
    range_version "$2" "$3" "$4" "$trigger"
    ;;
  *) usage ;;
esac
