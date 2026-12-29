#!/usr/bin/env sh
# Paired A/B of what per-message TTL costs: a baseline tree from before it against the branch tree, with an A-A
# control, interleaved by run. See benchmark/ttl_ab.exs for the cases and support/paired_stats.exs for the verdict
# rule. Needs Elixir on PATH; only a Linux run counts.
#
# Usage: benchmark/ttl_ab.sh BASELINE_TREE BRANCH_TREE [OUT_DIR]
#   AB_REPS  repetitions per arm (default 10, a verdict needs at least 5)
#   AB_DIR   scratch directory for the broker's data (default $TMPDIR/ttl_ab). In memory (/dev/shm) an fsync costs
#            nothing, so what the code itself costs is not hidden behind the disk.
set -eu

BASELINE=$(cd "$1" && pwd)
BRANCH=$(cd "$2" && pwd)
OUT=${3:-${TMPDIR:-/tmp}/ttl_ab_results}
REPS=${AB_REPS:-10}
export AB_DIR="${AB_DIR:-${TMPDIR:-/tmp}/ttl_ab}"

. "$BRANCH/benchmark/support/ab_lib.sh"

# The baseline tree gets the branch's harness, with the support files it loads. It only calls APIs both trees have.
mkdir -p "$BASELINE/benchmark/support"
for file in ttl_ab.exs support/ab_run.exs support/paired_stats.exs; do
  cp "$BRANCH/benchmark/$file" "$BASELINE/benchmark/$file"
done

# Each sample boots the application on empty data directories of its own: the trees run different machine versions, and
# a baseline that finds a log of the branch refuses to start.
run_one() {
  kase=$1 rep=$2 arm=$3
  data="$AB_DIR-app/$kase-$rep-$arm"
  rm -rf "$data"
  (cd "$(tree_of "$arm")" &&
    MALACHI_RA_DATA_DIR="$data/ra" MALACHI_LOG_DATA_DIR="$data/log" AB_MODE=sample mix run benchmark/ttl_ab.exs) \
    >"$OUT/$kase/$rep-$arm.out" 2>&1
  rm -rf "$data"
}

rm -rf "$OUT"
mkdir -p "$OUT"
build "$BASELINE"
build "$BRANCH"
run_case ttl "$REPS"

say "analyzing"
cd "$BRANCH"
AB_MODE=analyze AB_RESULTS="$OUT" AB_OUT="$OUT/report.json" mix run --no-start benchmark/ttl_ab.exs
