#!/usr/bin/env sh
# Paired A/B of consumer-aware retention on Linux, in one container: a baseline ref against this checkout's
# working tree, with an A-A control. See benchmark/consumer_retention_ab.exs for the cases and their limits,
# and support/paired_stats.exs for the verdict rule.
#
# Every sample is a fresh node with its data on a tmpfs, so no disk hides what the check costs: an fsync on a
# real disk is most of an append there. The segment is sized so that none rolls in the middle of a sample.
#
# Usage: benchmark/consumer_retention_ab.sh BASELINE_REF WORK_DIR
#   WORK_DIR    where the two trees and the results go. The Docker VM must share it: under the home
#               directory, never /tmp or /var/folders.
#   AB_REPS     repetitions per arm (default 7, a verdict needs at least 5)
#   AB_CASES    the cases to run (default: off quota ballast commit sweep sweep64)
#   AB_DUR      measured seconds of a produce sample (default 12, two passes of the quota worker or more)
#   SRV_CPUSET  the cores the run is pinned to (default 0-3)
#   AB_IMAGE    the Elixir image (default: the one benchmark/Dockerfile.loadtest pins)
set -eu

if [ "${AB_INSIDE:-}" = 1 ]; then
  BASELINE=/work/baseline BRANCH=/work/branch OUT=/work/out
  . "$BRANCH/benchmark/support/ab_lib.sh"

  # The harness is new here, so the baseline tree gets the branch's copy with the support files it loads.
  mkdir -p "$BASELINE/benchmark/support"
  for file in consumer_retention_ab.exs support/ab_run.exs support/paired_stats.exs; do
    cp "$BRANCH/benchmark/$file" "$BASELINE/benchmark/$file"
  done

  run_one() {
    kase=$1 rep=$2 arm=$3
    # sweep64 judges the branch against an absolute limit: the baseline has no such fields to run it with
    [ "$kase" = sweep64 ] && [ "$arm" != branch ] && return 0
    rm -rf /data/* # the tmpfs of this container only, so every sample starts from nothing
    if ! (cd "$(tree_of "$arm")" && AB_MODE=sample AB_CASE=$kase AB_ARM=$arm \
      mix run --no-start benchmark/consumer_retention_ab.exs) >"$OUT/$kase/$rep-$arm.out" 2>&1; then
      tail -40 "$OUT/$kase/$rep-$arm.out" >&2
      exit 1
    fi
  }

  rm -rf "$OUT" && mkdir -p "$OUT"
  build "$BASELINE"
  build "$BRANCH"
  for kase in ${AB_CASES:-off quota ballast commit sweep sweep64}; do run_case "$kase" "$AB_REPS"; done

  if [ -d "$OUT/sweep64" ]; then
    mv "$OUT/sweep64" /work/sweep64
    grep -h '^AB_SAMPLE' /work/sweep64/[0-9]*.out
  fi

  say "analyzing"
  cd "$BRANCH"
  AB_MODE=analyze AB_RESULTS="$OUT" AB_OUT=/work/report.json mix run --no-start benchmark/consumer_retention_ab.exs
  exit
fi

REF=$1
WORK=$(mkdir -p "$2" && cd "$2" && pwd)
REPO=$(cd "$(dirname "$0")/.." && pwd)
IMAGE=${AB_IMAGE:-$(sed -n 's/^FROM //p' "$REPO/benchmark/Dockerfile.loadtest" | head -1)}

case "$WORK" in
  /tmp/* | /private/* | /var/*) echo "WORK_DIR $WORK is not shared with the Docker VM" >&2 && exit 64 ;;
esac

# Copies, since the container compiles its own Linux _build and deps into them.
rm -rf "$WORK/baseline" "$WORK/branch" "$WORK/sweep64"
mkdir -p "$WORK/baseline" "$WORK/branch"
git -C "$REPO" archive "$REF" | tar -x -C "$WORK/baseline"
(cd "$REPO" && git ls-files -z --cached --others --exclude-standard | xargs -0 tar -cf - | tar -x -C "$WORK/branch")

docker run --rm \
  --ulimit nofile=65536:65536 \
  --cpuset-cpus "${SRV_CPUSET:-0-3}" \
  --memory 3g \
  --tmpfs /data:rw,size=1500m \
  -e AB_INSIDE=1 \
  -e AB_REPS="${AB_REPS:-7}" \
  -e AB_CASES="${AB_CASES:-}" \
  -e AB_DUR="${AB_DUR:-12}" \
  -e MIX_ENV=dev \
  -e MALACHI_LOG_DATA_DIR=/data/log \
  -e MALACHI_RA_DATA_DIR=/data/ra \
  -e MALACHI_LOG_REPLICATION_FACTOR=1 \
  -e MALACHI_GROUP_COMMIT=true \
  -e MALACHI_GROUP_COMMIT_INTERVAL_MS=2 \
  -e MALACHI_SEGMENT_PREALLOC_BYTES=0 \
  -e MALACHI_SEGMENT_MAX_BYTES=1073741824 \
  -e MALACHI_RATE_LIMIT_ENABLED=false \
  -e MALACHI_CONNECTION_LIMIT_ENABLED=false \
  -v "$WORK:/work" \
  "$IMAGE" \
  sh -c 'apk add --no-cache git build-base >/dev/null &&
    mix local.hex --force >/dev/null && mix local.rebar --force >/dev/null &&
    sh /work/branch/benchmark/consumer_retention_ab.sh'
