#!/usr/bin/env bash
# Times filling a replica with a whole segment on a real disk, copying records (the shape every release knows)
# against copying the source's frames (the verbatim_replication cluster flag), and reports how big a replication
# push is in each shape. benchmark/verbatim_backfill.exs is the measurement and explains the arms; this brings up
# the three-node cluster it runs in, each node's data on its named volume with production preallocation, and
# refuses a volume that is a tmpfs. The flag itself stays off: the copies name their path, so one cluster serves
# every arm.
#
# Linux only, like every measurement here, unless ALLOW_NON_LINUX=1 (a smoke test whose numbers mean nothing).
#
# Knobs (env): REPS (default 5), RECORD_SIZES (default "256 1024"), SEGMENT_BYTES (default 67108864),
#   NODE_IMAGE (an image already built from this checkout, instead of building one), SRV_CPUSET, and OUT, the file
#   the JSON lines are appended to (default: standard output only).
#
# Usage: OUT=results/backfill.jsonl benchmark/verbatim-backfill.sh
set -uo pipefail
cd "$(cd "$(dirname "$0")/.." && pwd)" || exit 1

usage_error() { echo "$*" >&2; exit 2; }

export REPS="${REPS:-5}" RECORD_SIZES="${RECORD_SIZES:-256 1024}" SEGMENT_BYTES="${SEGMENT_BYTES:-67108864}"
NODE_IMAGE="${NODE_IMAGE:-}"
OUT="${OUT:-}"
[ -n "${RECORD_SIZES// /}" ] || usage_error "RECORD_SIZES is empty"
for value in "$REPS" "$SEGMENT_BYTES" $RECORD_SIZES; do
  case "$value" in
    '' | *[!0-9]* | 0*) usage_error "REPS, SEGMENT_BYTES and RECORD_SIZES take positive integers, got '$value'" ;;
  esac
done
if [ "$(uname -s)" != Linux ] && [ "${ALLOW_NON_LINUX:-0}" != 1 ]; then
  usage_error "this benchmark runs on Linux only; ALLOW_NON_LINUX=1 runs it as a smoke test whose numbers are not comparable"
fi
[ -z "$OUT" ] || mkdir -p "$(dirname "$OUT")" || usage_error "cannot create the directory of OUT=$OUT"

export RF=3 MALACHI_DATA_ROOT=/data MALACHI_SEGMENT_PREALLOC_BYTES=67108864
export SRV_CPUSET="${SRV_CPUSET:-4,5,6,7}"
# The scrub reads whole segments from the same disk, at moments of its own.
export MALACHI_SCRUB_ENABLED=false
COMPOSE="docker compose -f docker-compose.cluster.yml"

# shellcheck source=scripts/cluster_lib.sh
. scripts/cluster_lib.sh
# shellcheck source=scripts/cluster_dist_lib.sh
. scripts/cluster_dist_lib.sh
cluster_preflight malachi-cluster || exit 1

WORK="$(mktemp -d)" || exit 1
mkdir -p tmp/dist || exit 1
DIST_DIR="$(mktemp -d "$PWD/tmp/dist/run.XXXXXX")" || exit 1
trap 'rm -rf "$WORK" "$DIST_DIR"' EXIT
cluster_dist_setup "$DIST_DIR" || exit 1

if [ -n "$NODE_IMAGE" ]; then
  COMPOSE="$COMPOSE -f docker-compose.upgrade.yml"
  export UPGRADE_IMAGE_1="$NODE_IMAGE" UPGRADE_IMAGE_2="$NODE_IMAGE" UPGRADE_IMAGE_3="$NODE_IMAGE"
else
  $COMPOSE build malachi1 malachi2 malachi3 || { echo "build failed"; exit 1; }
fi

# shellcheck disable=SC2086 # COMPOSE is a command line, split into its words on purpose
cluster_fresh_up "$WORK/up.log" $COMPOSE
trap '$COMPOSE down -v >/dev/null 2>&1; rm -rf "$WORK" "$DIST_DIR"' EXIT
cluster_wait_healthy malachi-cluster 3 || { cat "$WORK/up.log"; echo "the cluster never reported three healthy nodes"; exit 1; }

for n in 1 2; do
  fstype="$(docker exec "malachi-cluster-$n" sh -c "awk '\$2 == \"/data\" { print \$3 }' /proc/self/mounts")"
  case "$fstype" in
    '' | tmpfs) echo "/data on node $n is '${fstype:-not a mount}', so this is not a real-disk run"; exit 1 ;;
  esac
  echo "node $n keeps its data on $fstype"
done

# The script goes in on stdin: /tmp is a tmpfs in these containers, which `docker cp` cannot write to.
docker exec -i -e VERBATIM_BACKFILL=1 -e REPS -e RECORD_SIZES -e SEGMENT_BYTES malachi-cluster-1 sh -c \
  'cd /app && cat > /tmp/verbatim_backfill.exs && elixir --sname verbatimbackfill --cookie "$MALACHI_COOKIE" -S mix run --no-start /tmp/verbatim_backfill.exs' \
  < benchmark/verbatim_backfill.exs > "$WORK/backfill.out" 2> "$WORK/backfill.err"
status=$?
grep -E '^\{' "$WORK/backfill.out" | if [ -n "$OUT" ]; then tee -a "$OUT"; else cat; fi
# A run that measured nothing exits 0 too: the script on stdin does nothing unless it is asked to.
grep -qE '^\{' "$WORK/backfill.out" || status=1
if [ "$status" != 0 ]; then
  echo "the backfill measurement failed:"
  tail -n 30 "$WORK/backfill.out" "$WORK/backfill.err"
  exit 1
fi
