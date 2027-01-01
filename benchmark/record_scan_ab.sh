#!/usr/bin/env sh
# Paired A/B of what a record search costs the node that serves it, on Linux: see benchmark/record_scan_ab.exs
# for the cases and their limits, and support/paired_stats.exs for the verdict rule. The routes and quota cases compare
# the baseline tree with the branch tree; every other case runs the branch tree in every arm, and its branch
# arm is the one that searches, measures the consumer group lag, reads the serving checks, or has the console open. Needs Elixir on PATH; only a Linux run counts.
#
# Every sample is a fresh node whose data directories start empty.
#
# Usage: benchmark/record_scan_ab.sh BASELINE_TREE BRANCH_TREE [OUT_DIR]
#   AB_REPS   repetitions per arm (default 7, a verdict needs at least 5)
#   AB_CASES  the cases to run (default: routes quota scan_record scan_batch cold group_lag serving console open)
#   AB_DUR    measured seconds of a produce sample (default 12)
#   AB_SEGMENTS  sealed segments of open, group_lag and console (default 4000)
set -eu

BASELINE=$(cd "$1" && pwd)
BRANCH=$(cd "$2" && pwd)
OUT=${3:-${TMPDIR:-/tmp}/record_scan_ab_results}
REPS=${AB_REPS:-7}
DATA="$OUT.data"

. "$BRANCH/benchmark/support/ab_lib.sh"

# The harness is new here, so the baseline tree gets the branch's copy with the support files it loads. The
# baseline runs only the routes and quota cases, which call nothing the release lacks.
mkdir -p "$BASELINE/benchmark/support"
for file in record_scan_ab.exs support/ab_run.exs support/paired_stats.exs support/tcp_producer.exs; do
  cp "$BRANCH/benchmark/$file" "$BASELINE/benchmark/$file"
done

export MALACHI_LOG_REPLICATION_FACTOR=1 MALACHI_GROUP_COMMIT=true MALACHI_GROUP_COMMIT_INTERVAL_MS=2 \
  MALACHI_SEGMENT_PREALLOC_BYTES=0 MALACHI_SEGMENT_MAX_BYTES=1073741824 \
  MALACHI_RATE_LIMIT_ENABLED=false MALACHI_CONNECTION_LIMIT_ENABLED=false \
  MALACHI_LOG_DATA_DIR="$DATA/log" MALACHI_RA_DATA_DIR="$DATA/ra" \
  MALACHI_AUDIT_LOG_OUTPUT=file MALACHI_AUDIT_LOG_FILE="$DATA/audit.log" MALACHI_AUDIT_LOG_MAX_SIZE_MB=64
# A search is audited durably before it reads, and refuses to read without an audit file: the default
# path under /var/log is not writable on a runner.

run_one() {
  kase=$1 rep=$2 arm=$3
  case "$kase" in
    routes | quota) tree=$(tree_of "$arm") ;;
    # open measures the branch alone: the release has no search to open
    open) [ "$arm" = branch ] || return 0; tree=$BRANCH ;;
    *) tree=$BRANCH ;;
  esac
  # quotas nobody reaches, for the case that charges them
  limited=false
  [ "$kase" != quota ] || limited=true
  rm -rf "$DATA" && mkdir -p "$DATA"
  if ! (cd "$tree" && AB_MODE=sample AB_CASE=$kase AB_ARM=$arm MALACHI_RATE_LIMIT_ENABLED=$limited \
    MALACHI_PUBLISH_RATE_LIMIT=1000000000 MALACHI_PUBLISH_BYTES_RATE_LIMIT=1000000000000 \
    MALACHI_AUTH_RATE_LIMIT=1000000 \
    mix run --no-start benchmark/record_scan_ab.exs) >"$OUT/$kase/$rep-$arm.out" 2>&1; then
    tail -40 "$OUT/$kase/$rep-$arm.out" >&2
    exit 1
  fi
}

rm -rf "$OUT" && mkdir -p "$OUT"
build "$BASELINE"
build "$BRANCH"
for kase in ${AB_CASES:-routes quota scan_record scan_batch cold group_lag serving console open}; do run_case "$kase" "$REPS"; done

# open has one arm, which the paired analysis would refuse: its samples are read as they are
if [ -d "$OUT/open" ]; then
  mv "$OUT/open" "$OUT.open"
  grep -h '^AB_SAMPLE' "$OUT.open"/[0-9]*.out
fi

say "analyzing"
cd "$BRANCH"
AB_MODE=analyze AB_RESULTS="$OUT" AB_OPEN="$OUT.open" AB_OUT="$OUT/report.json" mix run --no-start benchmark/record_scan_ab.exs
