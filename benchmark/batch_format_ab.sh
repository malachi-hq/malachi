#!/usr/bin/env bash
# What the batch_format cluster flag changes on one node: nothing while it is off, against the release before it, and
# what the batch format itself does once it is on. Linux only counts.
#
#   base, base-again  the baseline checkout: how far two sets of runs of one build land apart
#   record            this checkout, the flag off
#   base-batch        the baseline with MALACHI_SEGMENT_FORMAT=batch, which is how it is asked for batches
#   batch             this checkout, the flag on
#   record-1, record-1-again, batch-1  the same two formats of this checkout with one record per request, where a batch
#                     frame costs the most
#
# All but the last three send 10 records per request. Every run is one call of scripts/loadtest-ceiling.sh: the Elixir
# generator of this checkout, 128 connections, 15 s after 3 s of warmup, against a server booted for it alone over empty
# directories. The order of the arms rotates by repetition. The rule and the noise it has to clear were fixed before
# any run: see benchmark/batch-format-summary.jq.
#
# Knobs (env): REPS (default 7), CONNS (default 128), and SRV_CPUSET, LT_CPUSET, DUR and WARM of the harness.
#
# Usage: benchmark/batch_format_ab.sh <baseline checkout> <output directory>
set -uo pipefail
cd "$(cd "$(dirname "$0")/.." && pwd)" || exit 1

[ "$#" = 2 ] || { echo "usage: $0 <baseline checkout> <output directory>" >&2; exit 2; }
REPS="${REPS:-7}"
CONNS="${CONNS:-128}"
for knob in REPS CONNS; do
  case "${!knob}" in '' | *[!0-9]* | 0*) echo "$knob must be a positive integer, got '${!knob}'" >&2; exit 2 ;; esac
done
[ -f "$1/mix.exs" ] || { echo "$1 is not a checkout of this repository" >&2; exit 2; }
BASELINE="$(cd "$1" && pwd)"
# Its server would refuse to start on the variable that base-batch sets.
if grep -q ':batch_format' "$BASELINE/lib/malachi/cluster/capabilities.ex" 2> /dev/null; then
  echo "the baseline already has the batch_format flag; name a commit from before it" >&2
  exit 2
fi
mkdir -p "$2" || exit 2
OUT_DIR="$(cd "$2" && pwd)"
CASES="$OUT_DIR/cases.jsonl"
: > "$CASES" || exit 2

# shellcheck source=benchmark/support/ab_lib.sh
. benchmark/support/ab_lib.sh
export MIX_ENV=dev
# Switching the flag on is refused by a node that cannot audit it, and the default path is not writable on a runner.
# Every arm gets the same file, so the audit log weighs the same on all of them.
export MALACHI_AUDIT_LOG_OUTPUT=file MALACHI_AUDIT_LOG_FILE="$OUT_DIR/audit.log"

build "$BASELINE" || { echo "the baseline did not build"; exit 1; }
build "$PWD" || { echo "this checkout did not build"; exit 1; }

FAILED=0
ARMS=(base record base-batch batch base-again record-1 batch-1 record-1-again)

run_arm() { # run_arm <arm> <repetition>
  local root="$PWD" flag=0 server_format="" batch=10 dir="$OUT_DIR/$2-$1"
  case "$1" in
    base | base-again) root="$BASELINE" ;;
    base-batch) root="$BASELINE" server_format=batch ;;
    batch) flag=1 ;;
    batch-1) flag=1 batch=1 ;;
    record-1*) batch=1 ;;
  esac
  GENERATOR=elixir SERVER_ROOT="$root" BATCH_FORMAT="$flag" SERVER_SEGMENT_FORMAT="$server_format" AA_CONTROL=0 REPS=1 \
    BATCH_LADDER="$batch" HEADLINE_BATCH="$batch" CONNS_LADDER="$CONNS" RUN_DIR="$dir" OUT="$dir/result.json" \
    scripts/loadtest-ceiling.sh || return 1
  jq -c --arg arm "$1" --argjson rep "$2" \
    '{arm: $arm, rep: $rep, batch, records_per_s, latency_ms, errors, server_cpu_cores, flush_latency_seconds}' \
    "$dir/run-b$batch-c$CONNS-r1.json" >> "$CASES"
}

for rep in $(seq 1 "$REPS"); do
  for position in "${!ARMS[@]}"; do
    arm="${ARMS[$(((rep - 1 + position) % ${#ARMS[@]}))]}"
    say "repetition $rep/$REPS, $arm"
    run_arm "$arm" "$rep" || { echo "repetition $rep, arm $arm FAILED"; FAILED=1; }
  done
done

jq -rs -L benchmark -f benchmark/batch-format-summary.jq "$CASES" > "$OUT_DIR/summary.md" || FAILED=1
cat "$OUT_DIR/summary.md"
exit "$FAILED"
