#!/usr/bin/env sh
# Paired A/B of what serving consumers costs a broker, on Linux: see benchmark/serve_batches_ab.exs for the cases, the
# measures and their limits, and support/paired_stats.exs for the verdict rule. Each arm runs its own tree's server and
# its own tree's client, in two processes on CPUs apart. Needs Elixir on PATH and four CPUs.
#
# Usage: benchmark/serve_batches_ab.sh BASELINE_TREE BRANCH_TREE [OUT_DIR]
#   AB_REPS    repetitions per arm (default 15, a verdict needs at least 5)
#   AB_CASES   the cases to run (default: the ten of the .exs)
#   AB_DATA    the broker's data directory (default /dev/shm/serve_batches_ab: memory, so no read waits for a disk)
#   SRV_CPUSET, LT_CPUSET  the CPUs of the broker and of the client (default 0,1 and 2,3)
set -eu

BASELINE=$(cd "$1" && pwd)
BRANCH=$(cd "$2" && pwd)
OUT=${3:-${TMPDIR:-/tmp}/serve_batches_ab_results}
REPS=${AB_REPS:-15}
DATA=${AB_DATA:-/dev/shm/serve_batches_ab}
SERVER=

. "$BRANCH/benchmark/support/ab_lib.sh"

# The harness is new here, so the baseline tree gets the branch's copy, with the support files it loads.
mkdir -p "$BASELINE/benchmark/support"
for file in serve_batches_ab.exs support/ab_run.exs support/paired_stats.exs; do
  cp "$BRANCH/benchmark/$file" "$BASELINE/benchmark/$file"
done

export MALACHI_LOG_REPLICATION_FACTOR=1 MALACHI_GROUP_COMMIT=true MALACHI_GROUP_COMMIT_INTERVAL_MS=2 \
  MALACHI_RATE_LIMIT_ENABLED=false MALACHI_CONNECTION_LIMIT_ENABLED=false MALACHI_SCRUB_ENABLED=false \
  MALACHI_LOG_DATA_DIR="$DATA/log" MALACHI_RA_DATA_DIR="$DATA/ra" \
  MALACHI_AUDIT_LOG_OUTPUT=file MALACHI_AUDIT_LOG_FILE="$DATA/audit.log" MALACHI_AUDIT_LOG_MAX_SIZE_MB=64
# Turning the batch format on is audited before it happens, and refused without an audit file: the default path under
# /var/log is not writable on a runner.

stop_server() {
  [ -n "$SERVER" ] || return 0
  kill -9 "$SERVER" 2>/dev/null || true
  wait "$SERVER" 2>/dev/null || true
  SERVER=
}
trap 'stop_server; rm -rf "$DATA"' EXIT

failed() {
  echo "[ab] $1" >&2
  tail -40 "$2" >&2
  exit 1
}

run_one() {
  kase=$1 rep=$2 arm=$3
  sample="$OUT/$kase/$rep-$arm"
  rm -rf "$DATA" && mkdir -p "$DATA"
  cd "$(tree_of "$arm")"

  # A scheduler that waits by spinning would count as CPU the broker spent on its consumers. `exec`, so that the
  # process to stop is the broker and not a shell around it.
  (
    export AB_MODE=serve AB_CASE="$kase" AB_READY="$DATA/ready" \
      ERL_FLAGS="+sbwt none +sbwtdcpu none +sbwtdio none"
    exec taskset -c "${SRV_CPUSET:-0,1}" mix run --no-start benchmark/serve_batches_ab.exs
  ) >"$sample.server" 2>&1 &
  SERVER=$!

  waited=0
  until [ -f "$DATA/ready" ]; do
    kill -0 "$SERVER" 2>/dev/null || failed "the broker of $kase $rep $arm stopped" "$sample.server"
    [ "$waited" -lt 300 ] || failed "the broker of $kase $rep $arm was not ready in five minutes" "$sample.server"
    sleep 1
    waited=$((waited + 1))
  done

  AB_MODE=sample AB_CASE="$kase" AB_READY="$DATA/ready" \
    taskset -c "${LT_CPUSET:-2,3}" mix run --no-start benchmark/serve_batches_ab.exs >"$sample.out" 2>&1 ||
    failed "the client of $kase $rep $arm failed" "$sample.out"
  stop_server
}

rm -rf "$OUT" && mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
build "$BASELINE"
build "$BRANCH"
for kase in ${AB_CASES:-hist_batch_c5 hist_batch_c1 hist_record_c5 hist_record_c1 hist_batch_c5_b1 hist_batch_c5_b1000 \
  live_batch_c5 live_batch_c1 live_record_c5 live_record_c1}; do run_case "$kase" "$REPS"; done

say "analyzing"
cd "$BRANCH"
AB_MODE=analyze AB_RESULTS="$OUT" AB_OUT="$OUT/report.json" mix run --no-start benchmark/serve_batches_ab.exs
