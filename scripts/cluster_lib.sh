# shellcheck shell=bash
# Generic plumbing for a Docker cluster of Malachi nodes, shared by the chaos drills (scripts/chaos_lib.sh) and
# the network pentest (scripts/docker-pentest.sh): which containers of a cluster run, waiting for them to report
# healthy, refusing to start over a cluster someone else runs, bringing one up fresh, running an operator task or
# an expression beside a node, and switching a cluster flag on until every node sees it.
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

# Runs operator mix task $3 (with its arguments) inside node $2 of cluster $1, targeting that same node. The
# cluster uses short names, so the task has to run from a VM that is itself short-named with the same cookie; a
# separate long-named container could not connect to it at all. CLUSTER_TASK_NAME names that VM (chaoscli when not
# given), for two tasks beside one node at the same time.
cluster_node_task() {
  local prefix="$1" idx="$2"
  shift 2
  docker exec "$prefix-$idx" sh -c \
    "cd /app && elixir --sname ${CLUSTER_TASK_NAME:-chaoscli} --cookie \"\$MALACHI_COOKIE\" -S mix $* --node malachi@malachi$idx" 2>&1
}

# Evaluates Elixir expression $3 in a VM beside node $2 of cluster $1, short-named with the cluster's cookie. The
# expression goes between single quotes, so it holds none.
cluster_node_eval() {
  docker exec "$1-$2" sh -c "cd /app && elixir --sname chaoseval --cookie \"\$MALACHI_COOKIE\" -e '$3'" 2>&1
}

# Node $1 as the Elixir expression that names it, for `cluster_node_eval`.
cluster_node_atom() { echo "String.to_atom(~s(malachi@malachi$1))"; }

# The release that switching cluster flag $1 on makes the rollback floor, as `mix malachi.flag enable` has to be told
# it (Malachi.Flags), or nothing for a flag that ends no rollback.
cluster_flag_floor() { case "$1" in batch_format) echo 0.30.0 ;; esac; }

# Switches cluster flag $2 on through node 1 of cluster $1, accepting the rollback floor it ends at, if it has one.
# Status 1 when it is refused, the reason printed.
cluster_enable_flag() {
  local out floor
  floor=$(cluster_flag_floor "$2")
  out=$(cluster_node_task "$1" 1 "malachi.flag enable $2${floor:+ --accept-floor $floor}")
  echo "$out" | grep -q "cluster flag enabled: $2" && return 0
  echo "the $2 flag could not be enabled: $(echo "$out" | tail -2 | tr '\n' ' ')"
  return 1
}

# Whether node $2 of cluster $1 sees cluster flag $3, asked of the cache its own processes read: true or false.
cluster_flag_seen() {
  cluster_node_eval "$1" "$2" \
    "IO.inspect(:rpc.call($(cluster_node_atom "$2"), Malachi.Cluster.ClusterFlagsCache, :enabled?, [:$3]))" | tail -1
}

# Waits until each node of cluster $1 sees cluster flag $2: a node learns of a flag on its own next refresh, up to
# half a minute after it was switched on. Polls every 2 seconds, up to $3 times per node (default 45). The nodes are
# CLUSTER_AWAIT_NODES (default all three: "1 2 3"), for a drill that runs fewer. Status 1 when a node never does,
# naming it and its last answer.
cluster_await_flag() {
  local prefix="$1" flag="$2" polls="${3:-45}" n seen
  for n in ${CLUSTER_AWAIT_NODES:-1 2 3}; do
    seen=""
    for _ in $(seq 1 "$polls"); do
      seen=$(cluster_flag_seen "$prefix" "$n" "$flag")
      [ "$seen" = true ] && continue 2
      sleep 2
    done
    echo "node $n never saw the $flag flag (last answer: '$seen')"
    return 1
  done
}
