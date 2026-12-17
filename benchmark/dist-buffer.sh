#!/usr/bin/env bash
# The measurement behind the default of MALACHI_DIST_BUF_BUSY_LIMIT_KB: the three-node cluster at RF 3 on a real disk and
# TLS distribution, a fresh cluster per case, through benchmark/docker-cluster.sh.
#
# SCENARIO=select (default)  six arms, REPS times each, the order rotating one place per repetition so no arm always
#   runs first: A and A2 at 1 MB (their distance is what the runner does on its own), 8m, 32m and 128m, and base, the
#   server of BASE_REF's merge base at 1 MB. Each case acknowledges 1M records. benchmark/dist-buffer-summary.jq holds
#   the rule that turns them into a default, written down before the first run.
# SCENARIO=stalled  the limit in force, with node 3 frozen for 40s of a 55s window and without, REPS times each: what
#   a peer that stopped reading costs the others in memory. benchmark/dist-buffer-stalled.jq prints it.
#
# Knobs (env): REPS (5), BASE_REF (select only: main, or the release branch this one targets), OUT (required, JSON
#   lines, appended), RECORDS (select only: 1000000), and the ones of docker-cluster.sh that size the load. A stalled
#   case runs a fixed 55s window, whatever RECORDS and DUR say.
# Usage: BASE_REF=origin/release/vX.Y.Z OUT=cases.jsonl benchmark/dist-buffer.sh
set -uo pipefail
cd "$(cd "$(dirname "$0")/.." && pwd)" || exit 1

usage_error() { echo "$*" >&2; exit 2; }

SCENARIO="${SCENARIO:-select}"
REPS="${REPS:-5}"
RECORDS="${RECORDS:-1000000}"
OUT="${OUT:-}"
for knob in REPS RECORDS; do
  case "${!knob}" in
    '' | *[!0-9]* | 0*) usage_error "$knob must be a positive integer, got '${!knob}'" ;;
  esac
done
[ -n "$OUT" ] || usage_error "OUT is required: the file the cases are appended to"

PREFIX="malachi-dist-buffer-bench"
WORK="$(mktemp -d)" || exit 1
trap 'rm -rf "$WORK"' EXIT
failed=0

build_server() { # build_server <tag> <context>
  docker build -q -t "$1" -f "$2/benchmark/Dockerfile.loadtest" "$2" > "$WORK/build.log" 2>&1 ||
    { tail -20 "$WORK/build.log"; echo "the image $1 did not build"; exit 1; }
}

run_case() { # run_case <arm> <image> [VAR=value ...]
  local arm="$1" image="$2"
  shift 2
  echo "== $arm"
  env REAL_DISK=1 RFS=3 DIST_MODES=tls DIST_PROBE=1 OUT="$OUT" ARM="$arm" SERVER_IMAGE="$image" "$@" \
    benchmark/docker-cluster.sh || { echo "case $arm failed"; failed=1; }
}

case "$SCENARIO" in
  select)
    BASE_REF="${BASE_REF:-}"
    [ -n "$BASE_REF" ] || usage_error "BASE_REF is required: what the base server is built from, with this branch's point of departure from it"
    base="$(git merge-base HEAD "$BASE_REF" -- 2> /dev/null)" || usage_error "there is no merge base with BASE_REF=$BASE_REF"
    [ "$base" != "$(git rev-parse HEAD)" ] || usage_error "BASE_REF=$BASE_REF already holds this branch, so there is no base server to compare with"
    mkdir "$WORK/base" && git archive "$base" | tar -x -C "$WORK/base" || usage_error "cannot read the tree of $base"
    echo "base server: $base"
    build_server "$PREFIX:new" .
    build_server "$PREFIX:base" "$WORK/base"

    # arm, limit in KB, image
    arms=("A 1024 new" "A2 1024 new" "8m 8192 new" "32m 32768 new" "128m 131072 new" "base 1024 base")
    for rep in $(seq 1 "$REPS"); do
      for i in $(seq 0 $((${#arms[@]} - 1))); do
        read -r arm kb image <<< "${arms[$(((i + rep - 1) % ${#arms[@]}))]}"
        echo "-- repetition $rep"
        run_case "$arm" "$PREFIX:$image" MALACHI_DIST_BUF_BUSY_LIMIT_KB="$kb" RECORDS="$RECORDS" DUR="${DUR:-120}"
      done
    done
    ;;
  stalled)
    build_server "$PREFIX:new" .
    for rep in $(seq 1 "$REPS"); do
      order="healthy stalled"
      [ $((rep % 2)) = 1 ] || order="stalled healthy"
      for arm in $order; do
        echo "-- repetition $rep"
        if [ "$arm" = stalled ]; then stall=40; else stall=""; fi
        run_case "$arm" "$PREFIX:new" RECORDS="" STALL_SECONDS="$stall" DUR=55
      done
    done
    ;;
  *) usage_error "SCENARIO must be select or stalled, got '$SCENARIO'" ;;
esac
exit "$failed"
