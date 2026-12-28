#!/usr/bin/env bash
# What verbatim replication changes, against the release it goes into: the three-node RF 3 produce benchmark in four
# arms, then the timed backfill of a replica (benchmark/verbatim-backfill.sh).
#
#   base        the baseline checkout
#   base-again  the same image: how far two runs of one build land apart
#   off         this checkout with the verbatim_replication cluster flag off, what an upgrade alone changes; its batch
#               segments replicate as frames all the same, since the flag decides for record segments only
#   on          this checkout with the flag on, seen by all three nodes
#
# Every arm runs both segment formats in every repetition, each case on a fresh cluster (benchmark/docker-cluster.sh,
# data on tmpfs so the fsync costs nothing and CPU and network decide), with the same load generator image, the same
# wait before it starts, and an order of arms that rotates by repetition. The payload is `json` only: nothing on this
# path compresses, so `random` values of the same size would measure the same bytes.
#
# The rule, fixed before any run: a difference is claimed only when the ranges of two arms do not overlap AND their
# medians are further apart than those of base and base-again (benchmark/verbatim-replication-summary.jq).
#
# Knobs (env): REPS (default 5), FORMATS (default "record batch"), and those of the two harnesses it runs.
#
# Usage: benchmark/verbatim-replication-ab.sh <baseline checkout> <output directory>
set -uo pipefail
cd "$(cd "$(dirname "$0")/.." && pwd)" || exit 1

[ "$#" = 2 ] || { echo "usage: $0 <baseline checkout> <output directory>" >&2; exit 2; }
BASELINE="$1"
OUT_DIR="$2"
REPS="${REPS:-5}"
FORMATS="${FORMATS:-record batch}"
case "$REPS" in '' | *[!0-9]* | 0*) echo "REPS must be a positive integer, got '$REPS'" >&2; exit 2 ;; esac
[ -f "$BASELINE/benchmark/Dockerfile.loadtest" ] || { echo "$BASELINE is not a checkout of this repository" >&2; exit 2; }
mkdir -p "$OUT_DIR" || exit 2
CASES="$OUT_DIR/cases.jsonl"
: > "$CASES" || exit 2

BASE_IMAGE=malachi-verbatim-ab:base
BRANCH_IMAGE=malachi-verbatim-ab:branch
docker build -q -t "$BASE_IMAGE" -f "$BASELINE/benchmark/Dockerfile.loadtest" "$BASELINE" || { echo "the baseline image did not build"; exit 1; }
docker build -q -t "$BRANCH_IMAGE" -f benchmark/Dockerfile.loadtest . || { echo "the branch image did not build"; exit 1; }

FAILED=0
ARMS=(base off on base-again)

# A baseline from before the batch_format cluster flag takes the format from its environment.
BASE_FORMAT_BY=env
grep -q ':batch_format' "$BASELINE/lib/malachi/cluster/capabilities.ex" 2> /dev/null && BASE_FORMAT_BY=flag

run_case() { # run_case <arm> <format>
  local image="$BRANCH_IMAGE" verbatim=0 format_by=flag
  case "$1" in
    base | base-again) image="$BASE_IMAGE" format_by="$BASE_FORMAT_BY" ;;
    on) verbatim=1 ;;
  esac
  ARM="$1" NODE_IMAGE="$image" VERBATIM_REPLICATION="$verbatim" SEGMENT_FORMAT="$2" SEGMENT_FORMAT_BY="$format_by" \
    RFS=3 REAL_DISK=0 PAYLOAD=json OUT="$CASES" benchmark/docker-cluster.sh
}

for rep in $(seq 1 "$REPS"); do
  for position in 0 1 2 3; do
    arm="${ARMS[$(((rep - 1 + position) % 4))]}"
    for format in $FORMATS; do
      echo "== repetition $rep, arm $arm, $format segments =="
      run_case "$arm" "$format" || { echo "repetition $rep, arm $arm, $format segments FAILED"; FAILED=1; }
    done
  done
done

echo "== backfill =="
REPS="$REPS" NODE_IMAGE="$BRANCH_IMAGE" OUT="$CASES" benchmark/verbatim-backfill.sh || { echo "the backfill FAILED"; FAILED=1; }

jq -rs -L benchmark -f benchmark/verbatim-replication-summary.jq "$CASES" > "$OUT_DIR/summary.md" || FAILED=1
cat "$OUT_DIR/summary.md"
exit "$FAILED"
