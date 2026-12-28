#!/usr/bin/env bash
# 3-node cluster benchmark: can a Malachi cluster of three nodes behind ONE metadata vnode reach 1M rec/s
# aggregate? The client (pinned to its own cores) drives all three nodes at once via multi-host
# round-robin, over enough topics that segment placement spreads primaries across the nodes.
#
# Two regimes are measured, each on a FRESH cluster (recreated, volumes removed before and after):
# - RF=1: segments striped across the three primaries, group commit ACTIVE on each node. The
#   throughput regime, the one with a real shot at 1M.
# - RF=3: every batch quorum-fsynced across the nodes and group commit gated off (rf > 1). The
#   full-durability regime; expected far lower, reported honestly.
#
# Two data modes, one per invocation, chosen by REAL_DISK:
# - REAL_DISK=0 (default): data on each node's 1g tmpfs /tmp, preallocation off. fsync costs nothing
#   there, which is what keeps runs comparable to each other; it is NOT the durable path.
# - REAL_DISK=1: data on each node's named volume /data, preallocation at DISK_PREALLOC_BYTES (64MB,
#   the production default). The durable path, paid in full. A case fails unless /data is a real
#   filesystem (not tmpfs) and the preallocation is on it afterward: the store falls back to an
#   unpreallocated segment when preallocation fails (ENOSPC, say), which would otherwise measure the
#   wrong path without a word. The store makes a segment's room in steps (PREALLOC_STEP_BYTES), so what a
#   case must leave is one step per segment copy, and one segment file per copy that still ends in the zeros
#   of its unwritten room, which a segment that fell back never has.
# Comparing the two takes two invocations per repetition, with the order rotating by repetition (tmpfs
# then disk, disk then tmpfs, ...), so the spread between repetitions of one mode is the noise floor a
# difference has to clear and no position effect lands on the same mode every time.
#
# Every segment is created before the measured window: each topic starts with one range whose segment
# opens on its first produce, and on a real disk that produce writes the first step of its preallocation. `--prepopulate $BATCH` sends one batch per topic during setup, so those
# stalls land there and not in the warmup or the window (the steps after the first land wherever a segment
# reaches them). Both modes pass it, so the modes differ only in where the data lives.
#
# Per-flush latency, the most direct cost of the durable path, is read from each node's own /metrics: a
# scrape when the generator's window opens and one when the generator exits, subtracted and added up
# across the nodes by `mix malachi.loadtest.ceiling flush-window` (#164). The dashboard port is not
# published, so the scrape runs inside each node against 127.0.0.1 (busybox wget logs in, busybox nc
# scrapes), logged in with MALACHI_USER/MALACHI_PASS (the dev image's admin by default). The password and
# the session token reach the node on `docker exec -i`'s stdin, never as a process argument (#180). The opening scrape waits on the same
# half-second marker poll as the CPU snapshot, so the flush window starts up to about half a second
# after the measured one; the flushes are the same steady-state flushes either way. A node that cannot
# be scraped leaves `flush.all` null with the reason in `flush.error`, and the case keeps its throughput.
#
# A `docker stats` snapshot is taken mid-window so a CPU-saturated node set is visible evidence (the
# three servers share the cores of SRV_CPUSET). The window is the one the generator marks with
# `--measure-marker`, never a guess from its start time: setup length varies with the data mode.
#
# Linux only, like Malachi: the measurement counts only there. On any other host the script refuses to
# run unless ALLOW_NON_LINUX=1, which runs it as a smoke test whose numbers are not comparable.
#
# Knobs (env): DUR WARM CONNS BATCH RSIZE PAYLOAD TOPICS RFS SRV_CPUSET LT_CPUSET, and
#   MALACHI_USER, MALACHI_PASS  the dashboard login for the flush scrape (default admin / admin123)
#   REAL_DISK            0 or 1, see above
#   DIST_MODES           the Erlang distribution each case runs on, in order: tls (the default, what a clustered node
#                        requires), plain (the explicit MALACHI_DIST_TLS=false baseline), or both, "tls plain" or
#                        "plain tls", for the A/B of what TLS distribution costs replication (#385). Every mode runs
#                        every RF on fresh clusters, with its own cookie and certificates (scripts/cluster_dist_lib.sh);
#                        a rotation of the order across repetitions is the caller's, as for REAL_DISK.
#   SEGMENT_FORMAT       how the nodes frame new segments: record (the default) or batch
#   SEGMENT_FORMAT_BY    how `batch` is asked for: flag (the default) switches the batch_format cluster flag on, as
#                        VERBATIM_REPLICATION=1 does its own, wait included; env is for a NODE_IMAGE of a release from
#                        before the flag, which reads MALACHI_SEGMENT_FORMAT
#   NODE_IMAGE           an image already built for the three nodes, instead of building this checkout: the way to
#                        measure another build with this checkout's load generator
#   VERBATIM_REPLICATION 1 switches the verbatim_replication cluster flag on and fails the case unless all three
#                        nodes see it before the generator starts; 0 leaves it off. Either way every case then
#                        waits SETTLE_S from the moment the cluster is healthy, so the arms of a comparison start
#                        their generators at the same age. Unset (the default) does neither.
#   SETTLE_S             that wait in seconds (default 60; a node learns of a flag within about 30)
#   ARM                  a name for the case, recorded with it
#   DISK_PREALLOC_BYTES  preallocation in disk mode, 1..67108864 (the broker clamps it to the 64MB
#                        segment size, and the disk check relies on that bound). The check looks for room still
#                        unwritten at the end of every copy, so a value below what one copy receives in a case fails it
#   CASE_TIMEOUT         seconds one load generator run may take, setup included (default 300); a run
#                        that exceeds it is killed, reported as a timeout, and the next case still runs
#   SCRAPE_TIMEOUT       seconds one dashboard request inside a node may take, docker exec included
#                        (default 10); one that exceeds it leaves that node's flush window out, with why
#   RECORDS              when set, the measured window ends once this many records were acknowledged in it, and DUR is
#                        the longest it may take: a case that runs out of time first fails. The CPU snapshot is then
#                        taken as soon as the window opens, since its middle is not known in advance.
#   MALACHI_DIST_BUF_BUSY_LIMIT_KB  the distribution buffer busy limit of the nodes (scripts/cluster_dist_lib.sh)
#   DIST_PROBE           1 reads each node's distribution buffers from outside Malachi, so a build without the metrics
#                        answers too (benchmark/support/dist_probe.exs): the case fails unless every VM applies the
#                        limit asked for, and records per node the processes suspended in the window, the pushes
#                        replication had refused (null from a server that does not count them), and the resident
#                        memory at its opening and at its peak
#   STALL_SECONDS        when set, node 3 is frozen (`docker pause`) for that long as soon as the window opens: a peer
#                        that stops reading without closing its connections. Keep it under 45, the shortest time the
#                        distribution takes to give up on a silent peer. RF 3 only. The disk check then counts the two
#                        other nodes alone: the cluster seals the segments node 3 led, trims their copies and opens
#                        their successors on the two others, so node 3 may hold no copy with room left
#   ARM                  a name for the case in OUT, for a caller that compares several
#   OUT                  when set, one JSON object per case is APPENDED to this file (JSON lines)
#
# Usage: benchmark/docker-cluster.sh
#        REAL_DISK=1 OUT=results/docker-cluster.jsonl benchmark/docker-cluster.sh
set -uo pipefail
cd "$(cd "$(dirname "$0")/.." && pwd)" || exit 1
COMPOSE="docker compose -f docker-compose.cluster.yml"

# --- knobs, all refused (exit 2) before anything runs ---

usage_error() { echo "$*" >&2; exit 2; }

require_positive() {
  case "$2" in
    '' | *[!0-9]* | 0*) usage_error "$1 must be a positive integer, got '$2'" ;;
  esac
}

DUR="${DUR:-4}"
# Cluster warmup must cover cross-node metadata propagation: a topic created via one node reaches the
# other nodes' caches on the periodic refresh (~1s), so a 1s warmup leaks no_such_topic transients into
# the measured window. 5s puts the window fully in steady state.
WARM="${WARM:-5}"
CONNS="${CONNS:-192}"
BATCH="${BATCH:-100}"
RSIZE="${RSIZE:-256}"
# What the record values are: constant (the default), json or random (lib/malachi/loadtest/payload.ex).
# The label task refuses any other value before a case runs, and the generator gets the flag only when it
# is not constant, so a constant run records the command it always did.
PAYLOAD="${PAYLOAD:-constant}"
payload_args=()
if [ "$PAYLOAD" != constant ]; then payload_args+=(--payload "$PAYLOAD"); fi
TOPICS="${TOPICS:-64}"
RFS="${RFS:-1 3}"
DIST_MODES="${DIST_MODES-tls}"
# Only an unset REAL_DISK means tmpfs: an empty one (a blank CI variable, say) is refused below rather
# than silently running the mode nobody asked for.
REAL_DISK="${REAL_DISK-0}"
# The size the broker preallocates at most: `segment_prealloc_bytes/0` in lib/malachi/application.ex
# clamps the setting to the segment size, 64MB unless MALACHI_SEGMENT_MAX_BYTES says otherwise.
MAX_PREALLOC_BYTES=67108864
DISK_PREALLOC_BYTES="${DISK_PREALLOC_BYTES:-$MAX_PREALLOC_BYTES}"
# How much room the store makes at a time: `@default_prealloc_step_bytes` in lib/malachi/storage/elixir_store.ex.
PREALLOC_STEP_BYTES=4194304
CASE_TIMEOUT="${CASE_TIMEOUT:-300}"
SEGMENT_FORMAT="${SEGMENT_FORMAT:-record}"
SEGMENT_FORMAT_BY="${SEGMENT_FORMAT_BY:-flag}"
NODE_IMAGE="${NODE_IMAGE:-}"
VERBATIM_REPLICATION="${VERBATIM_REPLICATION:-}"
SETTLE_S="${SETTLE_S:-60}"
ARM="${ARM:-}"
# Seconds one dashboard request inside a node may take, the docker exec included. wget's -T and nc's -w end
# a request a node stops answering; this ends a docker exec that never returns, which neither of them can.
SCRAPE_TIMEOUT="${SCRAPE_TIMEOUT:-10}"
RECORDS="${RECORDS:-}"
DIST_PROBE="${DIST_PROBE:-0}"
STALL_SECONDS="${STALL_SECONDS:-}"
ARM="${ARM:-}"
OUT="${OUT:-}"
MALACHI_USER="${MALACHI_USER:-admin}"
MALACHI_PASS="${MALACHI_PASS:-admin123}"
export SRV_CPUSET="${SRV_CPUSET:-4,5,6,7}" LT_CPUSET="${LT_CPUSET:-0,1,2,3}"

for knob in DUR WARM CONNS BATCH RSIZE TOPICS CASE_TIMEOUT SCRAPE_TIMEOUT SETTLE_S DISK_PREALLOC_BYTES; do
  require_positive "$knob" "${!knob}"
done
for knob in RECORDS STALL_SECONDS; do
  [ -z "${!knob}" ] || require_positive "$knob" "${!knob}"
done
if [ -n "$STALL_SECONDS" ] && { [ "$STALL_SECONDS" -ge 45 ] || [ "$STALL_SECONDS" -ge "$DUR" ]; }; then
  usage_error "STALL_SECONDS must be under 45 and under DUR ($DUR), got $STALL_SECONDS"
fi
if [ -n "$STALL_SECONDS" ] && [ "$RFS" != 3 ]; then
  usage_error "STALL_SECONDS freezes one node of three, so it needs RFS=3, got RFS='$RFS'"
fi
case "$DIST_PROBE" in
  0 | 1) ;;
  *) usage_error "DIST_PROBE must be 0 or 1, got '$DIST_PROBE'" ;;
esac
case "$ARM" in
  *[!A-Za-z0-9._-]*) usage_error "ARM may hold letters, digits, dots, dashes and underscores only, got '$ARM'" ;;
esac
[ -n "${RFS// /}" ] || usage_error "RFS is empty"
for rf in $RFS; do
  case "$rf" in
    1 | 2 | 3) ;;
    *) usage_error "RFS entries must be 1, 2 or 3 (the cluster has three nodes), got '$rf'" ;;
  esac
done
[ -n "${DIST_MODES// /}" ] || usage_error "DIST_MODES is empty"
seen_dist=" "
for dist in $DIST_MODES; do
  case "$dist" in
    tls | plain) ;;
    *) usage_error "DIST_MODES entries must be tls or plain, got '$dist'" ;;
  esac
  case "$seen_dist" in *" $dist "*) usage_error "DIST_MODES names $dist twice" ;; esac
  seen_dist="$seen_dist$dist "
done
case "$REAL_DISK" in
  0 | 1) ;;
  *) usage_error "REAL_DISK must be 0 or 1, got '$REAL_DISK'" ;;
esac
case "$SEGMENT_FORMAT" in
  record | batch) ;;
  *) usage_error "SEGMENT_FORMAT must be record or batch, got '$SEGMENT_FORMAT'" ;;
esac
case "$SEGMENT_FORMAT_BY" in
  flag | env) ;;
  *) usage_error "SEGMENT_FORMAT_BY must be flag or env, got '$SEGMENT_FORMAT_BY'" ;;
esac
if [ "$SEGMENT_FORMAT_BY" = env ] && [ -z "$NODE_IMAGE" ]; then
  usage_error "SEGMENT_FORMAT_BY=env needs a NODE_IMAGE of a release from before the batch_format flag"
fi
[ -z "${MALACHI_SEGMENT_FORMAT:-}" ] || usage_error "MALACHI_SEGMENT_FORMAT is not read here; use SEGMENT_FORMAT"
# The cluster flags every case switches on before its generator starts.
CASE_FLAGS=""
[ "$VERBATIM_REPLICATION" = 1 ] && CASE_FLAGS="verbatim_replication"
if [ "$SEGMENT_FORMAT_BY" = env ]; then
  export MALACHI_SEGMENT_FORMAT="$SEGMENT_FORMAT"
elif [ "$SEGMENT_FORMAT" = batch ]; then
  CASE_FLAGS="$CASE_FLAGS batch_format"
fi
case "$VERBATIM_REPLICATION" in
  '' | 0 | 1) ;;
  *) usage_error "VERBATIM_REPLICATION must be 0 or 1, got '$VERBATIM_REPLICATION'" ;;
esac
if [ "$DISK_PREALLOC_BYTES" -gt "$MAX_PREALLOC_BYTES" ]; then
  usage_error "DISK_PREALLOC_BYTES must be at most $MAX_PREALLOC_BYTES (the segment size the broker clamps it to), got $DISK_PREALLOC_BYTES"
fi
# Both change the clamp above, which the disk check depends on, and nothing here needs them.
for knob in MALACHI_SEGMENT_MAX_BYTES MALACHI_LOG_ROLL_MAX_BYTES; do
  [ -z "${!knob:-}" ] || usage_error "$knob is not supported by this benchmark (it changes the preallocation clamp the disk check relies on)"
done

SMOKE=0
if [ "$(uname -s)" != "Linux" ]; then
  [ "${ALLOW_NON_LINUX:-0}" = "1" ] ||
    usage_error "this benchmark runs on Linux only; ALLOW_NON_LINUX=1 runs it as a smoke test whose numbers are not comparable"
  SMOKE=1
fi
required_tools="docker jq timeout"
[ "$SMOKE" = 1 ] || required_tools="$required_tools findmnt lsblk"
for tool in $required_tools; do
  command -v "$tool" > /dev/null 2>&1 || usage_error "$tool is required to run this benchmark"
done

if [ "$REAL_DISK" = 1 ]; then
  DATA_MODE=disk
  export MALACHI_DATA_ROOT=/data MALACHI_SEGMENT_PREALLOC_BYTES="$DISK_PREALLOC_BYTES"
else
  DATA_MODE=tmpfs
  export MALACHI_DATA_ROOT=/tmp MALACHI_SEGMENT_PREALLOC_BYTES=0
fi

if [ -n "$OUT" ]; then
  mkdir -p "$(dirname "$OUT")" || usage_error "cannot create the directory of OUT=$OUT"
fi

# Private scratch dir (not a predictable /tmp path a local attacker could pre-create as a symlink).
WORK="$(mktemp -d)"
# This run's cookie and distribution certificates (#385), under the repository so the Docker host can mount them.
# shellcheck source=scripts/cluster_dist_lib.sh
. scripts/cluster_dist_lib.sh
# shellcheck source=scripts/cluster_lib.sh
. scripts/cluster_lib.sh
mkdir -p tmp/dist || exit 1
DIST_DIR="$(mktemp -d "$PWD/tmp/dist/run.XXXXXX")" || exit 1
trap 'rm -rf "$WORK" "$DIST_DIR"' EXIT
cluster_dist_setup "$DIST_DIR" || exit 1
NODES="malachi1 malachi2 malachi3"
LOADTEST_CONTAINER="malachi-cluster-loadtest-$$"
# Created by the generator, inside its own container, the moment the measured window opens.
MEASURE_MARKER=/tmp/malachi-measure-window
FAILED=0

# --- the nodes' own flush latency ---

source scripts/metrics_scrape_lib.sh

# The node a dashboard request goes to, set by the caller before each ms_* call.
SCRAPE_NODE=""

# The transport metrics_scrape_lib.sh asks for, run inside SCRAPE_NODE: the body on a 2xx, else one line
# saying what went wrong. Neither the password nor the session token is ever a process argument, neither
# on the host's docker client nor on the tool inside the node (the host sees the container's processes
# too): both go through `docker exec -i` on stdin (#180). busybox wget takes the login body from
# `--post-file /dev/stdin`; it can read no header from a file, so the scrape is a raw HTTP/1.0 request
# written to busybox nc, which the dashboard answers with a Content-Length body and then closes.
node_container() { echo "malachi-cluster-${SCRAPE_NODE#malachi}"; }

# The login. busybox wget reports a refused request as `server returned error: HTTP/1.1 <status> ...` on
# stderr, which is where the status comes from.
ms_http_post() { # ms_http_post <path> <json>
  local body err="$WORK/wget-$SCRAPE_NODE.err" code status
  body="$(printf '%s' "$2" | timeout "$SCRAPE_TIMEOUT" docker exec -i "$(node_container)" \
    wget -q -O - -T 5 --header 'Content-Type: application/json' --post-file /dev/stdin "http://127.0.0.1:4041$1" 2> "$err")"
  code=$?
  if [ "$code" -eq 0 ]; then
    printf '%s\n' "$body"
    return 0
  fi
  if [ "$code" -eq 124 ]; then
    echo "wget on $SCRAPE_NODE timed out after ${SCRAPE_TIMEOUT}s"
    return 1
  fi
  status="$(grep -oE 'HTTP/1\.[01] [0-9]{3}' "$err" | head -1 | cut -d' ' -f2)"
  if [ -n "$status" ]; then
    echo "HTTP $status"
  else
    echo "wget on $SCRAPE_NODE failed: $(head -1 "$err")"
  fi
  return 1
}

# The scrape, as the session TOKEN. The token is written into the request unescaped: ms_login only hands
# out base64url tokens, which hold no CR or LF that could add a header.
ms_http_get() { # ms_http_get <path> <token>
  local response err="$WORK/nc-$SCRAPE_NODE.err" code
  response="$(printf 'GET %s HTTP/1.0\r\nHost: 127.0.0.1\r\nAuthorization: Bearer %s\r\nAccept: text/plain\r\n\r\n' "$1" "$2" |
    timeout "$SCRAPE_TIMEOUT" docker exec -i "$(node_container)" nc -w 5 127.0.0.1 4041 2> "$err")"
  code=$?
  if [ "$code" -eq 124 ]; then
    echo "nc on $SCRAPE_NODE timed out after ${SCRAPE_TIMEOUT}s"
    return 1
  fi
  if [ "$code" -ne 0 ]; then
    echo "nc on $SCRAPE_NODE failed: $(head -1 "$err")"
    return 1
  fi
  ms_parse_http_response "nc on $SCRAPE_NODE" "$response"
}

declare -A FLUSH_TOKEN FLUSH_LOGIN_FAILURE

# Logs in to every node before the generator starts, so opening the window costs one request per node.
flush_login() {
  local node token
  rm -f "$WORK"/flush-*
  for node in $NODES; do
    FLUSH_LOGIN_FAILURE[$node]=""
    SCRAPE_NODE="$node"
    if ! token="$(ms_login "$MALACHI_USER" "$MALACHI_PASS")"; then
      FLUSH_LOGIN_FAILURE[$node]="$token"
      token=""
    fi
    FLUSH_TOKEN[$node]="$token"
  done
}

# Opens every node's window at once, in the background; the caller waits on the pids it leaves in
# FLUSH_OPENERS.
flush_open() {
  local node
  FLUSH_OPENERS=""
  for node in $NODES; do
    (SCRAPE_NODE="$node" ms_open_window "${FLUSH_TOKEN[$node]}" "$WORK/flush-$node") &
    FLUSH_OPENERS="$FLUSH_OPENERS $!"
  done
}

# Closes every node's window, in parallel, leaving the reason a node has no window in
# $WORK/flush-<node>.reason (absent when it has one).
flush_close() {
  local node pids=""
  for node in $NODES; do
    (
      SCRAPE_NODE="$node"
      reason="$(ms_close_window "${FLUSH_TOKEN[$node]}" "${FLUSH_LOGIN_FAILURE[$node]}" "$WORK/flush-$node")" ||
        reason="${reason:-the closing scrape failed}"
      [ -z "$reason" ] || printf '%s' "$reason" > "$WORK/flush-$node.reason"
    ) &
    pids="$pids $!"
  done
  # shellcheck disable=SC2086  # a list of pids
  wait $pids
}

# The case's flush object: per node, all nodes added up, and why `all` is missing when it is. Computed by
# the ceiling task in the load generator image, like the regime label; always valid JSON.
flush_result() {
  local rf="$1" input='{}' node result
  for node in $NODES; do
    if [ -e "$WORK/flush-$node.reason" ]; then
      input="$(jq -c --arg n "$node" --rawfile e "$WORK/flush-$node.reason" '. + {($n): {error: $e}}' <<< "$input")"
    else
      input="$(jq -c --arg n "$node" --rawfile b "$WORK/flush-$node.before.prom" --rawfile a "$WORK/flush-$node.after.prom" \
        '. + {($n): {before: $b, after: $a}}' <<< "$input")"
    fi
  done
  result="$(jq -c '{nodes: .}' <<< "$input" |
    RF="$rf" $COMPOSE run --rm --no-deps -T --entrypoint mix loadtest malachi.loadtest.ceiling flush-window --stdin \
      2> "$WORK/flush-window.err" | tail -1)"
  if jq -e 'type == "object" and has("all")' > /dev/null 2>&1 <<< "$result"; then
    printf '%s\n' "$result"
  else
    jq -cn --arg e "flush-window gave no answer: $(tail -1 "$WORK/flush-window.err")" '{nodes: null, all: null, error: $e}'
  fi
}

# One console line for the case's flush latency.
describe_flush() {
  jq -r 'def us: if . == null then "n/a" else (. * 1e6 | round | tostring) + "us" end;
    if .all == null then "flush latency: none (\(.error))"
    else "flush latency, all nodes: p50 \(.all.p50 | us), p99 \(.all.p99 | us) over \(.all.flushes) flushes (\(.all.records) records)"
    end' <<< "$1"
}

# --- the nodes' distribution buffers (DIST_PROBE=1) ---

# Runs benchmark/support/dist_probe.exs inside a node and prints its answer, or nothing with its stderr kept. The
# probe's own VM inherits the node's distribution options, so it connects over the same transport.
dist_probe() { # dist_probe <start|stop> <node>
  # shellcheck disable=SC2016  # expanded by the shell inside the node, whose environment holds the cookie
  timeout 60 docker exec -i "$(SCRAPE_NODE="$2" node_container)" sh -c '
    cat > /tmp/dist_probe.exs &&
      exec elixir --hidden --sname "dist_probe_$1" --cookie "$MALACHI_COOKIE" /tmp/dist_probe.exs "$1" "malachi@$2"
  ' sh "$1" "$2" < benchmark/support/dist_probe.exs 2> "$WORK/probe-$2.err" | sed -n 's/^DIST_PROBE //p'
}

# Starts the probe on every node and checks the limit each VM applies. Prints why the case cannot run, if it cannot.
dist_probe_start() {
  local node limit expected=$((${MALACHI_DIST_BUF_BUSY_LIMIT_KB:-$CLUSTER_DIST_BUF_DEFAULT_KB} * 1024))
  rm -f "$WORK"/window.* "$WORK"/rss-*
  for node in $NODES; do
    limit="$(dist_probe start "$node" | jq -r '.limit_bytes' 2> /dev/null)"
    if [ -z "$limit" ]; then
      echo "the probe gave no answer on $node: $(tail -1 "$WORK/probe-$node.err")"
      return 1
    fi
    if [ "$limit" != "$expected" ]; then
      echo "$node applies a busy limit of $limit bytes, and $expected were asked for"
      return 1
    fi
  done
}

# The resident memory of a node's VM, in KB, from the container's first process: what it is now, its peak from here
# on reset, or that peak. The peak of a whole run would be the one of the node's start, which compiles and loads.
# Page cache is not in it, unlike the container's own memory figure. Nothing when process 1 is not the VM.
node_memory() { # node_memory <open|peak> <node>
  # shellcheck disable=SC2016  # expanded by the shell inside the node
  docker exec "$(SCRAPE_NODE="$2" node_container)" sh -c '
    grep -q "^Name:.*beam" /proc/1/status || exit 1
    if [ "$1" = open ]; then
      awk "/^VmRSS:/ { print \$2 }" /proc/1/status && echo 5 > /proc/1/clear_refs
    else
      awk "/^VmHWM:/ { print \$2 }" /proc/1/status
    fi' sh "$1" "$2" 2> /dev/null
}

# The sum of a metric's samples in a Prometheus exposition, over the ones whose labels hold $3; null without one.
prom_sum() { # prom_sum <file> <metric> [<label pair>]
  [ -s "$1" ] || { echo null; return; }
  awk -v metric="$2" -v label="${3:-}" '
    { name = $1; sub(/\{.*/, "", name) }
    name == metric && (label == "" || index($1, label)) { sum += $2; found = 1 }
    END { if (found) printf "%.0f\n", sum; else print "null" }' "$1"
}

# Seconds are whole, so the window is read from the second it opened in to the one it closed in.
dist_buffer_result() {
  local node busy rss_open rss_peak before after input='{}' opened closed
  opened="$(cat "$WORK/window.opened" 2> /dev/null)"
  closed="$(cat "$WORK/window.closed" 2> /dev/null)"
  for node in $NODES; do
    before="$WORK/flush-$node.before.prom"
    after="$WORK/flush-$node.after.prom"
    busy="$(dist_probe stop "$node" | jq -c --argjson from "${opened:-null}" --argjson to "${closed:-null}" '
      if $from == null or $to == null then null
      else [.busy | to_entries[] | select((.key | tonumber) >= $from and (.key | tonumber) <= $to) | .value] | add // 0
      end' 2> /dev/null)"
    rss_open="$(cat "$WORK/rss-$node" 2> /dev/null)"
    rss_peak="$(node_memory peak "$node")"
    input="$(jq -c --arg n "$node" --argjson busy "${busy:-null}" \
      --argjson open "${rss_open:-null}" --argjson peak "${rss_peak:-null}" \
      --argjson gauge "$(prom_sum "$after" malachi_dist_buffer_busy_limit_bytes)" \
      --argjson metric_before "$(prom_sum "$before" malachi_dist_busy_total)" \
      --argjson metric_after "$(prom_sum "$after" malachi_dist_busy_total)" \
      --argjson skipped_before "$(prom_sum "$before" malachi_replication_pushes_refused_total 'outcome="skipped"')" \
      --argjson skipped_after "$(prom_sum "$after" malachi_replication_pushes_refused_total 'outcome="skipped"')" \
      --argjson held_before "$(prom_sum "$before" malachi_replication_pushes_refused_total 'outcome="held"')" \
      --argjson held_after "$(prom_sum "$after" malachi_replication_pushes_refused_total 'outcome="held"')" '
      def over($a; $b): if $a == null or $b == null then null else $b - $a end;
      . + {($n): {suspended: $busy, dist_busy_total: over($metric_before; $metric_after),
        pushes_skipped: over($skipped_before; $skipped_after), pushes_held: over($held_before; $held_after),
        limit_gauge_bytes: $gauge, rss_open_kb: $open, rss_peak_kb: $peak}}' <<< "$input")"
  done
  jq -c --argjson kb "${MALACHI_DIST_BUF_BUSY_LIMIT_KB:-$CLUSTER_DIST_BUF_DEFAULT_KB}" '{limit_bytes: ($kb * 1024), nodes: .}' <<< "$input"
}

# One console line per node.
describe_dist_buffer() {
  jq -r '.nodes | to_entries[] | .key as $n | .value
    | def n: if . == null then "n/a" else tostring end;
      "     \($n): suspended \(.suspended | n), pushes skipped \(.pushes_skipped | n) held \(.pushes_held | n), "
      + "memory \(.rss_open_kb | n)KB at the opening, \(.rss_peak_kb | n)KB at the peak"' <<< "$1"
}

# --- where the numbers come from ---

# The disk under a mounted filesystem, from its MAJ:MIN: the partition's parent when there is one.
describe_disk() {
  lsblk -J -l -o NAME,PKNAME,MAJ:MIN,ROTA,MODEL 2> /dev/null | jq -r --arg mm "$1" '
    .blockdevices as $all
    | ([$all[] | select(.["maj:min"] == $mm)] | first) as $part
    | if $part == null then "disk unknown"
      else ([$all[] | select(.name == ($part.pkname // $part.name))] | first // $part)
        | "disk \(.name) rota=\(.rota | tostring) model=\((.model // "unknown") | tostring | gsub("^\\s+|\\s+$"; ""))"
      end' 2> /dev/null || echo "disk unknown"
}

# What backs the Docker root on the host, where the named volumes live.
describe_docker_root() {
  local root="$1" fstype options source majmin
  if [ "$SMOKE" = 1 ]; then
    echo "unknown (not a Linux host)"
    return
  fi
  if ! read -r fstype options source majmin < <(findmnt -no FSTYPE,OPTIONS,SOURCE,MAJ:MIN --target "$root" 2> /dev/null); then
    echo "unknown (findmnt could not resolve $root)"
    return
  fi
  echo "$fstype $options on $source ($(describe_disk "$majmin"))"
}

HOST="$(uname -srm)"
DOCKER_DESC="$(docker info --format '{{.OperatingSystem}}, kernel {{.KernelVersion}}, storage driver {{.Driver}}' 2> /dev/null)" ||
  usage_error "docker info failed; is the Docker daemon running?"
DOCKER_ROOT="$(docker info --format '{{.DockerRootDir}}' 2> /dev/null)"
BACKING="$(describe_docker_root "$DOCKER_ROOT")"

echo "Building images (first run compiles all deps; slow)..."
if [ -n "$NODE_IMAGE" ]; then
  docker image inspect "$NODE_IMAGE" > /dev/null 2>&1 || usage_error "there is no image $NODE_IMAGE; build it first"
  # The override the upgrade drill gives each node its image with.
  COMPOSE="$COMPOSE -f docker-compose.upgrade.yml"
  export UPGRADE_IMAGE_1="$NODE_IMAGE" UPGRADE_IMAGE_2="$NODE_IMAGE" UPGRADE_IMAGE_3="$NODE_IMAGE"
  $COMPOSE build loadtest || { echo "build failed"; exit 1; }
else
  $COMPOSE build || { echo "build failed"; exit 1; }
fi

# The broker turns group commit off above RF 1 whatever MALACHI_GROUP_COMMIT says
# (`group_commit_flag and replication_factor == 1` in lib/malachi/broker_server.ex).
group_commit_for_rf() { if [ "$1" = 1 ]; then echo true; else echo false; fi; }

# Regime names come from the same formatter the ceiling results use, run in the load generator image.
# They name the preallocation too, so a tmpfs case and a disk case never carry the same label.
declare -A LABELS
for rf in $RFS; do
  label="$($COMPOSE run --rm --no-deps --entrypoint mix loadtest malachi.loadtest.ceiling label \
             --batch "$BATCH" --record-size "$RSIZE" --group-commit "$(group_commit_for_rf "$rf")" \
             --segment-prealloc-bytes "$MALACHI_SEGMENT_PREALLOC_BYTES" --payload "$PAYLOAD" \
             2> "$WORK/label.err" | tail -1)"
  if [ -z "$label" ]; then
    echo "could not name the regime for RF=$rf; its stderr:"
    tail -15 "$WORK/label.err" | sed 's/^/  /'
    exit 1
  fi
  LABELS[$rf]="$label"
done

echo "data:    $DATA_MODE (MALACHI_DATA_ROOT=$MALACHI_DATA_ROOT, preallocation $MALACHI_SEGMENT_PREALLOC_BYTES bytes)"
echo "host:    $HOST"
echo "docker:  $DOCKER_DESC"
echo "volumes: $DOCKER_ROOT on $BACKING"
if [ "$SMOKE" = 1 ]; then
  echo "SMOKE TEST: not a Linux host, these numbers are not comparable to anything"
fi
echo

printf "%-4s | %10s %8s %8s %8s %8s\n" rf "rec/s" "p50 ms" "p99 ms" dropped overload
printf -- "----------------------------------------------------------------\n"

# Waits until all three nodes report healthy. `up --wait` cannot be used: the formation race makes a
# node exit once before its restart converges, and --wait fails fast on that first exit even though the
# restart policy will bring it back healthy seconds later.
wait_healthy() {
  for _ in $(seq 1 36); do
    healthy=$(docker ps --filter "name=malachi-cluster" --filter "health=healthy" --format '{{.Names}}' | wc -l | tr -d ' ')
    [ "$healthy" = "3" ] && return 0
    sleep 5
  done
  return 1
}

# Removes the containers AND the volumes, so no case ever starts on another case's data.
teardown() { RF="$1" $COMPOSE down -v > /dev/null 2>&1; }

# "<fstype> <options>" of the filesystem holding the data root inside a node, as the broker sees it: the
# longest mount point in /proc/self/mounts that contains the data root.
node_mount() {
  RF="$1" $COMPOSE exec -T "$2" awk -v p="$MALACHI_DATA_ROOT/" '
    { mp = ($2 == "/") ? "/" : $2 "/" }
    index(p, mp) == 1 && length(mp) > best { best = length(mp); fs = $3; opts = $4 }
    END { if (fs == "") exit 1; print fs, opts }' /proc/self/mounts 2> /dev/null
}

# Bytes the case may take on the host disk: every topic's segment on every replica, fully preallocated.
# The three volumes share that disk, so the total is what matters.
needed_bytes() { echo $((TOPICS * $1 * MALACHI_SEGMENT_PREALLOC_BYTES)); }

# Bytes the case leaves on it at least: the first step of every copy, which its first flush makes.
first_step_bytes() {
  local step=$((MALACHI_SEGMENT_PREALLOC_BYTES < PREALLOC_STEP_BYTES ? MALACHI_SEGMENT_PREALLOC_BYTES : PREALLOC_STEP_BYTES))
  echo $((TOPICS * $1 * step))
}

# How many segment files on a node end in zeros: room made and not written yet. An empty file made none.
# shellcheck disable=SC2016  # expanded by the shell inside the node
PREALLOCATED_FILES='
  n=0
  for file in $(find "$1" -type f -name "*.log"); do
    [ -s "$file" ] && [ "$(tail -c 16 "$file" | tr -d "\\000" | wc -c)" -eq 0 ] && n=$((n + 1))
  done
  echo "$n"'
preallocated_files() { RF="$1" $COMPOSE exec -T "$2" sh -c "$PREALLOCATED_FILES" sh "$MALACHI_DATA_ROOT/malachi_log" 2> /dev/null; }

# Snapshots CPU% of every container around the middle of the measured window, into $WORK/stats.txt. The
# window opens when the generator creates MEASURE_MARKER in its container, which is polled until then,
# and the sampler gives up once the run is over ($WORK/run.done) without having seen it. Timing the
# snapshot from the generator's start instead put it inside setup whenever setup was long: in the disk
# mode, where setup writes the whole preallocation first, it read 6 to 16% per node against about 100%
# on tmpfs (dispatch run 35125794435), which said nothing about the window.
#
# `docker stats --no-stream` samples for about two seconds before it prints (2.4s measured on Docker
# Desktop), so it starts that much before the middle: started at the middle of a 4s window it ended
# after the window, and the generator, already gone, was missing from the reading.
#
# The same moment opens the flush window on every node, in the background so the snapshot keeps its timing.
sample_cpu() {
  until [ -e "$WORK/run.done" ]; do
    if [ "$(docker exec "$LOADTEST_CONTAINER" sh -c "test -e $MEASURE_MARKER && echo yes" 2> /dev/null)" = yes ]; then
      if [ "$DIST_PROBE" = 1 ]; then
        date +%s > "$WORK/window.opened"
        for node in $NODES; do node_memory open "$node" > "$WORK/rss-$node"; done
      fi
      flush_open
      if [ -n "$STALL_SECONDS" ]; then
        # shellcheck disable=SC2086  # a list of pids
        wait $FLUSH_OPENERS
        docker pause malachi-cluster-3 > /dev/null
        sleep "$STALL_SECONDS"
        docker unpause malachi-cluster-3 > /dev/null
        return
      fi
      [ -n "$RECORDS" ] || sleep "$((DUR > 2 ? (DUR - 2) / 2 : 0))"
      docker stats --no-stream --format '{{.Name}} {{.CPUPerc}}' > "$WORK/stats.txt" 2> /dev/null
      # shellcheck disable=SC2086  # a list of pids
      wait $FLUSH_OPENERS
      return
    fi
    sleep 0.5
  done
}

# Switches on the flags the case asks for, then waits out what is left of SETTLE_S since $1, the $SECONDS value at
# which the cluster was healthy. Prints why and returns 1 when a flag was refused, when a node never saw one, or when
# that took longer than the wait every other arm gets.
settle() {
  local spent flag
  # All of them first, then one wait: a node reads them in the same refresh.
  for flag in $CASE_FLAGS; do cluster_enable_flag malachi-cluster "$flag" || return 1; done
  for flag in $CASE_FLAGS; do cluster_await_flag malachi-cluster "$flag" || return 1; done
  spent=$((SECONDS - $1))
  if [ "$spent" -gt "$SETTLE_S" ]; then
    echo "switching the flags on took ${spent}s, longer than SETTLE_S=$SETTLE_S; raise it in every arm"
    return 1
  fi
  sleep $((SETTLE_S - spent))
}

# Appends the case to OUT; a no-op without it.
record_case() {
  local rf="$1" outcome="$2" loadtest="${3:-null}" du_bytes="${4:-null}" cpu="${5:-}" flush="${6:-null}"
  [ -n "$OUT" ] || return 0
  jq -cn \
    --arg data_mode "$DATA_MODE" --argjson rf "$rf" --arg regime_label "${LABELS[$rf]}" \
    --arg outcome "$outcome" --argjson prealloc_bytes "$MALACHI_SEGMENT_PREALLOC_BYTES" \
    --argjson du_bytes "$du_bytes" --argjson nodes "$MOUNTS_JSON" --arg host "$HOST" \
    --arg docker "$DOCKER_DESC" --arg docker_root_backing "$BACKING" --argjson smoke "$SMOKE" \
    --arg mid_window_cpu "$cpu" --argjson loadtest "$loadtest" --argjson flush "$flush" --arg dist "$DIST" \
    --arg arm "$ARM" --argjson stall "${STALL_SECONDS:-null}" --argjson dist_buffer "$DIST_BUFFER_JSON" \
    --arg segment_format "$SEGMENT_FORMAT" --arg verbatim "$VERBATIM_REPLICATION" \
    '{data_mode: $data_mode, dist: $dist, rf: $rf, regime_label: $regime_label, outcome: $outcome,
      prealloc_bytes: $prealloc_bytes, du_bytes: $du_bytes, nodes: $nodes, host: $host, docker: $docker,
      docker_root_backing: $docker_root_backing, smoke_test: ($smoke == 1),
      mid_window_cpu: (if $mid_window_cpu == "" then null else $mid_window_cpu end), loadtest: $loadtest,
      flush: $flush, arm: (if $arm == "" then null else $arm end), stall_seconds: $stall,
      dist_buffer: $dist_buffer, segment_format: $segment_format,
      verbatim_replication: (if $verbatim == "" then null else $verbatim == "1" end)}' \
    >> "$OUT"
}

# A case that stops before the load generator ran: reported, recorded, torn down, counted as failed.
fail_case() {
  local rf="$1" outcome="$2" message="$3"
  printf "%-4s | %s\n" "$rf" "($outcome)"
  echo "     $message"
  record_case "$rf" "$outcome"
  teardown "$rf"
  FAILED=1
}

for DIST in $DIST_MODES; do
# Each distribution mode on its own cookie and certificates, which the nodes of every case below mount.
rm -rf "$DIST_DIR" && mkdir -p "$DIST_DIR" || exit 1
if [ "$DIST" = tls ]; then DIST_TLS=1; else DIST_TLS=0; fi
DIST_TLS="$DIST_TLS" cluster_dist_setup "$DIST_DIR" || exit 1
echo "== Erlang distribution: $DIST =="
for rf in $RFS; do
  teardown "$rf"
  RF="$rf" $COMPOSE up -d --force-recreate malachi1 malachi2 malachi3 > "$WORK/up.log" 2>&1
  MOUNTS_JSON='{}'
  DIST_BUFFER_JSON=null

  if ! wait_healthy; then
    echo "  cluster did not converge to healthy (RF=$rf); node 1 log tail:"
    RF="$rf" $COMPOSE logs --tail 25 malachi1 2>&1 | tail -25
    fail_case "$rf" "unhealthy" "the cluster never reported three healthy nodes"
    continue
  fi

  healthy_at=$SECONDS

  # Where each node's data really lives. In disk mode a tmpfs here means the mode did nothing.
  mount_error=""
  for node in $NODES; do
    if ! read -r fstype options < <(node_mount "$rf" "$node"); then
      mount_error="could not read the mount holding $MALACHI_DATA_ROOT on $node"
      break
    fi
    MOUNTS_JSON="$(jq -c --arg n "$node" --arg f "$fstype" --arg o "$options" \
      '. + {($n): {fstype: $f, mount_options: $o}}' <<< "$MOUNTS_JSON")"
    if [ "$DATA_MODE" = disk ] && [ "$fstype" = tmpfs ]; then
      mount_error="$MALACHI_DATA_ROOT on $node is tmpfs, so this is not a real-disk run"
      break
    fi
  done
  if [ -n "$mount_error" ]; then
    fail_case "$rf" "wrong filesystem" "$mount_error"
    continue
  fi
  echo "     data on: $(jq -r 'to_entries | map("\(.key) \(.value.fstype)") | join(", ")' <<< "$MOUNTS_JSON")"

  if [ "$DATA_MODE" = disk ]; then
    needed=$(( $(needed_bytes "$rf") + 1024 * 1024 * 1024 ))
    free_kb="$(RF="$rf" $COMPOSE exec -T malachi1 df -Pk "$MALACHI_DATA_ROOT" 2> /dev/null | awk 'NR == 2 { print $4 }')"
    if [ -z "$free_kb" ]; then
      fail_case "$rf" "no disk space reading" "df could not read $MALACHI_DATA_ROOT on malachi1"
      continue
    fi
    if [ $((free_kb * 1024)) -lt "$needed" ]; then
      fail_case "$rf" "not enough disk" \
        "need $needed bytes ($TOPICS topics x RF $rf x $MALACHI_SEGMENT_PREALLOC_BYTES preallocated + 1GB margin), $((free_kb * 1024)) free"
      continue
    fi
  fi

  if [ -n "$VERBATIM_REPLICATION$CASE_FLAGS" ] && ! settle_error="$(settle "$healthy_at")"; then
    fail_case "$rf" "flag not on" "$settle_error"
    continue
  fi
  if [ "$DIST_PROBE" = 1 ] && ! probe_error="$(dist_probe_start)"; then
    fail_case "$rf" "wrong distribution buffer" "$probe_error"
    continue
  fi

  flush_login

  # The CPU snapshot runs beside the generator; it is evidence of who saturated, not a measurement.
  rm -f "$WORK/stats.txt" "$WORK/run.done"
  sample_cpu &
  stats_pid=$!

  # stderr goes to a file rather than /dev/null. It used to be discarded, and the cost of that showed
  # up twice: a run reported `(no json)` with the reason already thrown away, and diagnosing it needed
  # the whole step reproduced by hand. It turned out to be `compose run` racing a teardown that had not
  # finished draining, which the first line of that stderr says outright.
  RF="$rf" timeout --kill-after=10 "$CASE_TIMEOUT" $COMPOSE run --rm --name "$LOADTEST_CONTAINER" loadtest \
    --host malachi1,malachi2,malachi3 --scenario produce \
    --connections "$CONNS" --batch "$BATCH" --topics "$TOPICS" --prepopulate "$BATCH" \
    --duration "$DUR" --warmup "$WARM" --record-size "$RSIZE" --measure-marker "$MEASURE_MARKER" --json \
    ${RECORDS:+--records "$RECORDS"} ${payload_args[@]+"${payload_args[@]}"} > "$WORK/loadtest.out" 2> "$WORK/loadtest-rf$rf.err"
  status=$?
  date +%s > "$WORK/window.closed"
  touch "$WORK/run.done"
  wait "$stats_pid" 2> /dev/null
  # Right away, while the nodes still hold the window's flushes and nothing else has run.
  flush_close
  [ "$DIST_PROBE" = 0 ] || DIST_BUFFER_JSON="$(dist_buffer_result)"
  cpu=""
  [ -s "$WORK/stats.txt" ] && cpu="$(tr '\n' ' ' < "$WORK/stats.txt" | sed 's/ $//')"

  if [ "$status" = 124 ] || [ "$status" = 137 ]; then
    # Killing the compose client can leave its container running.
    docker rm -f "$LOADTEST_CONTAINER" > /dev/null 2>&1
    fail_case "$rf" "timeout after ${CASE_TIMEOUT}s" "the load generator did not finish; raise CASE_TIMEOUT if setup is legitimately slow"
    continue
  fi

  json="$(grep -E '^\{' "$WORK/loadtest.out" | tail -1)"
  if [ -z "$json" ] || ! jq -e 'type == "object"' > /dev/null 2>&1 <<< "$json"; then
    # A caseless client must fail the run, not blend in as a blank row.
    printf "%-4s | %s\n" "$rf" "(no json)"
    echo "     the load generator produced no result; its stderr:"
    tail -15 "$WORK/loadtest-rf$rf.err" | sed 's/^/       /'
    record_case "$rf" "no json" null null "$cpu"
    teardown "$rf"
    FAILED=1
    continue
  fi

  read -r recs p50 p99 err drop over < <(jq -r \
    '[.records_per_s,.latency_ms.p50,.latency_ms.p99,.errors,.dropped,.overloaded]|@tsv' <<< "$json")
  outcome="ok"
  # Errors are a lower number, not a failed run: RF=3 on a real disk is expected to time some out.
  if [ "$err" != "0" ]; then
    drop="$drop(err=$err)"
    outcome="ok with errors"
  fi
  printf "%-4s | %10s %8s %8s %8s %8s\n" "$rf" "$recs" "$p50" "$p99" "$drop" "$over"
  if [ -n "$RECORDS" ] && [ "$(jq -r '.target_reached' <<< "$json")" != true ]; then
    echo "     only $(jq -r '.records' <<< "$json") of the $RECORDS records asked for were acknowledged within ${DUR}s"
    outcome="record count not reached"
    FAILED=1
  fi
  if [ "$DIST_PROBE" = 1 ]; then
    describe_dist_buffer "$DIST_BUFFER_JSON"
    if ! jq -e '[.nodes[] | .suspended, .rss_open_kb, .rss_peak_kb] | all(. != null)' > /dev/null <<< "$DIST_BUFFER_JSON"; then
      echo "     a node's distribution buffer reading is missing; the probe's last words: $(tail -qn 1 "$WORK"/probe-*.err | tr '\n' ' ')"
      outcome="no distribution buffer reading"
      FAILED=1
    fi
  fi
  echo "     regime: ${LABELS[$rf]}"
  [ -n "$cpu" ] && echo "     mid-window CPU: $cpu"

  du_bytes=null
  if [ "$DATA_MODE" = disk ]; then
    du_kb=0
    preallocated=0
    # The nodes whose copies the check counts, and how many copies of each topic they hold together
    checked_nodes="$NODES" copies_per_topic="$rf" left_out=""
    if [ -n "$STALL_SECONDS" ]; then
      checked_nodes="malachi1 malachi2" copies_per_topic=2 left_out="; malachi3, frozen in the window, not counted"
    fi
    for node in $checked_nodes; do
      kb="$(RF="$rf" $COMPOSE exec -T "$node" du -sk "$MALACHI_DATA_ROOT/malachi_log" 2> /dev/null | awk '{ print $1 }')"
      du_kb=$((du_kb + ${kb:-0}))
      files="$(preallocated_files "$rf" "$node")"
      preallocated=$((preallocated + ${files:-0}))
    done
    du_bytes=$((du_kb * 1024))
    expected="$(first_step_bytes "$copies_per_topic")"
    copies=$((TOPICS * copies_per_topic))
    echo "     on disk: $du_bytes bytes across the nodes (at least $expected expected), $preallocated preallocated segments (at least $copies expected$left_out)"
    if [ "$du_bytes" -lt "$expected" ] || [ "$preallocated" -lt "$copies" ]; then
      echo "     preallocation did not land on the volume: $TOPICS topics x $copies_per_topic copies is $copies segments, $expected bytes with the first step of each"
      [ "$DISK_PREALLOC_BYTES" -ge "$MAX_PREALLOC_BYTES" ] ||
        echo "     (a DISK_PREALLOC_BYTES of $DISK_PREALLOC_BYTES may be less than one copy received, which leaves no unwritten room to find)"
      outcome="preallocation missing"
      FAILED=1
    fi
  fi

  flush="$(flush_result "$rf")"
  echo "     $(describe_flush "$flush")"

  record_case "$rf" "$outcome" "$json" "$du_bytes" "$cpu" "$flush"
  teardown "$rf"
done
done

echo
if [ "$FAILED" != "0" ]; then
  echo "done, WITH FAILED CASES (see above)"
  exit 1
fi
echo "done ($DATA_MODE, distribution $DIST_MODES; target: 1M rec/s aggregate at RF=1; the three servers share SRV_CPUSET=$SRV_CPUSET)"
