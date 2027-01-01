#!/usr/bin/env sh
# Paired A/B of a heal pass over the active segments of a healthy cluster: the baseline tree against the branch
# tree, with an A-A control, interleaved by run. See benchmark/heal_pass_ab.exs for what is measured and
# support/paired_stats.exs for the verdict rule. Needs Elixir on PATH and a real filesystem under AB_DIR; only a
# Linux run counts.
#
# Usage: benchmark/heal_pass_ab.sh BASELINE_TREE BRANCH_TREE [OUT_DIR]
#   AB_REPS    repetitions per arm and case (default 7, a verdict needs at least 5)
#   AB_SIZES   active segment counts (default 1000 10000)
#   AB_DIR     scratch directory for the fixtures (default $TMPDIR/heal_pass_ab)
set -eu

BASELINE=$(cd "$1" && pwd)
BRANCH=$(cd "$2" && pwd)
OUT=${3:-${TMPDIR:-/tmp}/heal_pass_ab_results}
REPS=${AB_REPS:-7}
SIZES=${AB_SIZES:-1000 10000}
export AB_DIR=${AB_DIR:-${TMPDIR:-/tmp}/heal_pass_ab}

. "$BRANCH/benchmark/support/ab_lib.sh"

# The baseline tree gets the branch's harness, which only calls what both trees have, so the baseline measures its
# own heal pass.
mkdir -p "$BASELINE/benchmark/support"
for file in heal_pass_ab.exs support/ab_run.exs support/paired_stats.exs; do
  cp "$BRANCH/benchmark/$file" "$BASELINE/benchmark/$file"
done

# A case is STATE-SIZE, such as cold-1000.
run_one() {
  kase=$1 rep=$2 arm=$3
  if ! (cd "$(tree_of "$arm")" && AB_MODE=sample AB_STATE="${kase%-*}" AB_N="${kase#*-}" \
    mix run --no-start benchmark/heal_pass_ab.exs) >"$OUT/$kase/$rep-$arm.out" 2>&1; then
    tail -40 "$OUT/$kase/$rep-$arm.out" >&2
    exit 1
  fi
}

rm -rf "$OUT"
mkdir -p "$OUT"
build "$BASELINE"
build "$BRANCH"

expected=""
for n in $SIZES; do
  say "fixture: $n active segments"
  (cd "$BASELINE" && AB_MODE=fixture AB_N="$n" mix run --no-start benchmark/heal_pass_ab.exs)
  # A replica keeps one log open per segment, so a low descriptor limit fails the fixture, and a crash there can
  # still leave mix exiting 0.
  if [ ! -f "$AB_DIR/fixture-$n/metadata.bin" ]; then
    say "fixture $n was not written; is ulimit -n ($(ulimit -n)) above 3 x $n?"
    exit 1
  fi
  for state in open cold; do
    run_case "$state-$n" "$REPS"
    expected="$expected $state-$n"
  done
done

say "analyzing"
# To a file and not through a pipe: POSIX sh has no pipefail, so a pipe would hide the analyzer's exit code.
status=0
(cd "$BRANCH" && AB_MODE=analyze AB_RESULTS="$OUT" AB_OUT="$OUT/report.json" AB_EXPECTED="$expected" \
  mix run --no-start benchmark/heal_pass_ab.exs) >"$OUT/verdict.txt" 2>&1 || status=$?
cat "$OUT/verdict.txt"
exit "$status"
