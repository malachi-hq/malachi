# shellcheck shell=bash
# Generic plumbing for a Docker cluster of Malachi nodes, shared by the chaos drills (scripts/chaos_lib.sh) and
# the network pentest (scripts/docker-pentest.sh): which containers of a cluster run, waiting for them to report
# healthy, refusing to start over a cluster someone else runs, and bringing one up fresh.
#
# Sourced from the repository root (`. scripts/cluster_lib.sh`). It defines functions and nothing else: no
# variable, no trap, no scratch directory, no exit. Every function returns a status, and the caller decides
# whether a failure ends its run, so a chaos drill keeps its own `abort_run` and the pentest its own cleanup.
#
# A cluster is named by a container name prefix (`malachi-cluster` for the drills and the benchmarks); Docker
# matches `name=` filters as substrings, so a prefix also matches any longer name that contains it.

# The running containers whose name contains $1, sorted, on one line separated by spaces. Empty if none.
cluster_running() {
  docker ps --filter "name=$1" --format '{{.Names}}' | sort | tr '\n' ' ' | sed 's/ $//'
}

# Waits until exactly $2 containers whose name contains $1 report healthy, polling every 5 seconds for up to $3
# polls (default 48, four minutes). Status 0 once they do, 1 when the polls run out.
cluster_wait_healthy() {
  local prefix="$1" count="$2" polls="${3:-48}" healthy
  for _ in $(seq 1 "$polls"); do
    healthy=$(docker ps --filter "name=$prefix" --filter "health=healthy" --format '{{.Names}}' | wc -l | tr -d ' ')
    [ "$healthy" = "$count" ] && return 0
    sleep 5
  done
  return 1
}

# Refuses to start a cluster while a container whose name contains $1 is running: every harness that uses
# these helpers begins with `down -v`, which would destroy that cluster and its volumes and fail both runs.
# Prints the refusal and returns 1; returns 0 when nothing runs. A stopped leftover is not refused.
cluster_preflight() {
  local running
  running=$(cluster_running "$1")
  if [ -n "$running" ]; then
    echo "refusing to start: another cluster is already running ($running)."
    return 1
  fi
  return 0
}

# The host's load averages, on one line. A run that shares the machine with a CPU heavy job can fail for
# reasons outside the broker, and the run should say so on its face.
cluster_host_load() {
  echo "host load:$(uptime | sed 's/.*load average/ load average/')"
}

# Brings malachi1..3 up from nothing: `down -v` first, then `up -d --force-recreate`, the output of `up` into
# the log file $1. The remaining arguments are the compose command, words and all, such as
# `docker compose -f docker-compose.cluster.yml`. Returns the status of `up`.
cluster_fresh_up() {
  local log="$1"
  shift
  "$@" down -v >/dev/null 2>&1
  "$@" up -d --force-recreate malachi1 malachi2 malachi3 >"$log" 2>&1
}
