#!/usr/bin/env bash
# Grow-in-place certification: a single node with data grows into a three-node RF=3 cluster in place, under load, on
# real containers with their own volumes, and keeps every write it acknowledged.
#
# Phase 1, single node: malachi1 starts alone (its node list is itself), the storage flags are switched on, and the
#   acked-durability checker produces to it for P1_WINDOW_S, beside background traffic over twelve topics that seals
#   segments the single node holds the only copy of. A run whose single node sealed nothing fails: it would prove
#   nothing about the copies.
# Phase 2, growth under load: the checker produces through malachi1 for P2_WINDOW_S while malachi2 and malachi3 start
#   configured with all three (they wait, serving nothing, and are never formed over), malachi1 is recreated with the
#   same list (its leaders add the two), and malachi2 is killed with SIGKILL mid-growth and started again. Every node
#   must end healthy, none of them refused (exit 78), and every static control-plane store must count the three as
#   voters.
# Phase 3, the replication factor: every sealed segment must reach three copies, which the heal pass backfills over
#   several passes, MALACHI_HEAL_MAX_SEGMENTS_PER_PASS at a time (8 here, below what phase 1 seals, so the pacing is
#   what is measured). The seconds from the growth to the last copy, and the segments sealed at the growth, are in
#   the result. The wait scales with what there is to copy (`copies_timeout_s`): twice the passes the cap needs for
#   the segments short at the growth, at one pass per heal interval, and never below COPIES_FLOOR_S.
# Phase 4, a broker lost and back: malachi3 is stopped while the checker produces through the other two, started
#   again, and every sealed segment must reach three copies again; the time it took is in the result, so the heal
#   pacing cannot slow ordinary recovery unseen.
# Phase 5, shrinking: malachi1 recreated alone must refuse to start (exit 78, shrinking is not supported), and start
#   again once its list names the three.
#
# Invariants: every write acknowledged in phases 1, 2 and 4 is readable through each of the three nodes; every Raft
# group holds the same state on every member at the end; a clean produce passes at the end.
#
# Knobs: P1_WINDOW_S, P2_WINDOW_S, P4_WINDOW_S, COPIES_TIMEOUT_S (fixes the wait for the copies instead of scaling
# it), COPIES_FLOOR_S, MALACHI_SEGMENT_MAX_BYTES, MALACHI_HEAL_MAX_SEGMENTS_PER_PASS.
#
# Usage: scripts/docker-grow-chaos.sh
set -uo pipefail
cd "$(cd "$(dirname "$0")/.." && pwd)" || exit 1
export SRV_CPUSET="${SRV_CPUSET:-2,3,4,5,6,7}" LT_CPUSET="${LT_CPUSET:-0,1}"
export RF=3
export MALACHI_DATA_ROOT=/data
# Segments of 1 MB, preallocated to their size, so the traffic of phase 1 alone seals segments a single node holds one
# copy of, which the growth then has to bring to three, and a heal cap below their count.
export MALACHI_SEGMENT_PREALLOC_BYTES="${MALACHI_SEGMENT_PREALLOC_BYTES:-1048576}"
export MALACHI_SEGMENT_MAX_BYTES="${MALACHI_SEGMENT_MAX_BYTES:-1048576}"
export MALACHI_HEAL_MAX_SEGMENTS_PER_PASS="${MALACHI_HEAL_MAX_SEGMENTS_PER_PASS:-8}"
export MALACHI_LOG_VNODES=1
P1_WINDOW_S="${P1_WINDOW_S:-90}"
P2_WINDOW_S="${P2_WINDOW_S:-180}"
P4_WINDOW_S="${P4_WINDOW_S:-60}"
COPIES_TIMEOUT_S="${COPIES_TIMEOUT_S:-}"
COPIES_FLOOR_S="${COPIES_FLOOR_S:-600}"
# The heal pass period (`Malachi.Cluster.HealCoordinator`'s default interval, which no environment variable sets).
HEAL_INTERVAL_S=5
ALL_NODES="malachi@malachi1,malachi@malachi2,malachi@malachi3"
CHAOS_CERTIFICATION="GROW IN PLACE CERTIFICATION"
source "$(dirname "$0")/chaos_lib.sh"
COMPOSE="$COMPOSE -f docker-compose.grow.yml"
export GROW_NODES_1=malachi@malachi1 GROW_RESTART_1=on-failure

GROWTH_S="" FIRST_COPIES_S="" RECOVERY_COPIES_S="" SEALED_AT_GROWTH="" SHORT_AT_GROWTH=""

record_details() {
  CHAOS_DETAILS=$(jq -n -c \
    --argjson growth_s "${GROWTH_S:-null}" --argjson first_copies_s "${FIRST_COPIES_S:-null}" \
    --argjson recovery_copies_s "${RECOVERY_COPIES_S:-null}" --argjson sealed "${SEALED_AT_GROWTH:-null}" \
    --argjson short "${SHORT_AT_GROWTH:-null}" --argjson cap "$MALACHI_HEAL_MAX_SEGMENTS_PER_PASS" \
    --argjson copies_timeout_s "${COPIES_TIMEOUT_S:-null}" \
    --argjson verbatim "${VERBATIM_MODE:-null}" --argjson batch "${BATCH_MODE:-null}" \
    '{seconds_to_every_store_grown: $growth_s, seconds_to_three_copies_after_growth: $first_copies_s,
      seconds_to_three_copies_after_a_broker_returned: $recovery_copies_s, sealed_segments_at_growth: $sealed,
      short_segments_at_growth: $short, heal_max_segments_per_pass: $cap, copies_timeout_s: $copies_timeout_s,
      verbatim_replication: $verbatim, batch_format: $batch}')
}

healthy_count() { docker ps --filter "name=malachi-cluster-" --filter "health=healthy" --format '{{.Names}}' | wc -l | tr -d ' '; }

# Waits until $1 nodes are healthy, polling every 5 seconds for up to $2 seconds.
wait_healthy_count() {
  for _ in $(seq 1 $(($2 / 5))); do
    [ "$(healthy_count)" = "$1" ] && return 0
    sleep 5
  done
  return 1
}

# `name=voters` for every static control-plane store node 1 runs, as the leader it reaches counts them. Node 1 ran
# every store before the growth; the list also names the lease store, which only a sharded node runs, so it is
# counted only when registered there.
store_voters() {
  node_eval 1 "node = $(node_atom 1)
    names = :rpc.call(node, Malachi.Cluster.ControlPlaneGrowth, :names, [:malachi_log])
    for name <- names, :rpc.call(node, :ra_directory, :uid_of, [:default, name]) != :undefined do
      voters =
        case :rpc.call(node, :ra, :members_info, [{name, node}]) do
          {:ok, info, _leader} -> Enum.count(info, fn {_id, member} -> match?(%{voter_status: %{membership: :voter}}, member) end)
          _other -> 0
        end
      IO.puts(\"#{inspect(name)}=#{voters}\")
    end" | grep -E '=[0-9]+$'
}

every_store_grown() {
  out=$(store_voters)
  [ -n "$out" ] && ! grep -qvE '=3$' <<<"$out"
}

# `sealed=N short=M`: the sealed segments the control plane records, and those with fewer than three copies.
sealed_copies() {
  node_eval 1 "node = $(node_atom 1)
    {:ok, metadata} = :rpc.call(node, Malachi.Cluster.MetadataServer, :query, [{:malachi_log, node}, &Function.identity/1])
    sealed = for {_id, segment} <- metadata.segments, segment.state == :sealed, do: segment
    short = Enum.count(sealed, fn segment -> length(Enum.uniq(segment.replica_set)) < 3 end)
    IO.puts(\"sealed=#{length(sealed)} short=#{short}\")" | grep -E '^sealed=' | tail -1
}

# The seconds to wait for every sealed segment to have three copies, for $1 segments short of them: twice the heal
# passes they take at MALACHI_HEAL_MAX_SEGMENTS_PER_PASS each, one pass per heal interval, and never below
# COPIES_FLOOR_S. A fixed wait failed a healthy run whose copies took a little longer than the others did.
copies_timeout_s() {
  cap=$MALACHI_HEAL_MAX_SEGMENTS_PER_PASS
  scaled=$(( 2 * ((${1:-0} + cap - 1) / cap) * HEAL_INTERVAL_S ))
  echo $(( scaled > COPIES_FLOOR_S ? scaled : COPIES_FLOOR_S ))
}

# Waits until every sealed segment has three copies, polling every 5 seconds for up to COPIES_TIMEOUT_S; prints
# the seconds since $1 (a $SECONDS reading, now by default).
await_three_copies() {
  started=${1:-$SECONDS} copies=""
  for _ in $(seq 1 $((COPIES_TIMEOUT_S / 5))); do
    copies=$(sealed_copies)
    case "$copies" in sealed=*" short=0") echo $((SECONDS - started)); return 0 ;; esac
    sleep 5
  done
  echo "never (${copies:-no answer})"
  return 1
}

# Whether the log of node $1 has $2. The log is read whole first: piped, grep -q leaves at the first match, the command
# still writing dies of it, and under pipefail what was found counts as missing.
logged() { grep -qF "$2" <<<"$(docker logs "malachi-cluster-$1" 2>&1)"; }

# Fails when any node's log says it refused to start: a refusal during growth is the bug this drill exists to catch.
check_no_refusal() {
  for n in 1 2 3; do
    if logged "$n" "REFUSING TO START"; then
      fail "malachi$n refused to start during $1: $(docker logs "malachi-cluster-$n" 2>&1 | grep "REFUSING TO START" | tail -1)"
    fi
  done
}

# Keeps the acks of the window that just closed as phase $1's, and opens the next under its own topic.
keep_phase_acks() { mv "$WORK/acked.log" "$WORK/acked-p$1.log"; }

# Every write acknowledged in phase $1 is readable through each node.
verify_phase() {
  for host in malachi1 malachi2 malachi3; do
    cp "$WORK/acked-p$1.log" "$WORK/acked.log"
    CHAOS_HOSTS=$host CHAOS_TOPIC="grow_p$1" verify_acked
  done
}

preflight_cluster
build_images
OWN_CLUSTER=1
# The drill starts every node itself, and a node that waits to be admitted is not healthy: the checker must not
# start, or wait for, the cluster it measures.
CHECKER_RUN_ARGS=(--no-deps)

say "phase 1: a single node"
$COMPOSE down -v >/dev/null 2>&1
$COMPOSE up -d --force-recreate --no-deps malachi1 >"$WORK/up.log" 2>&1 || abort_run "compose could not start malachi1"
wait_healthy_count 1 240 || { cat "$WORK/up.log"; abort_run "the single node never became healthy"; }
CLUSTER_AWAIT_NODES=1 enable_storage_flags || abort_run "$FLAG_PROBLEM"
CHAOS_HOSTS=malachi1 CHAOS_TOPIC=grow_p1 start_checker "$P1_WINDOW_S" p1
CHAOS_HOSTS=malachi1 start_traffic "$P1_WINDOW_S"
close_window
TRAFFIC=""
keep_phase_acks 1
event "p1: the single node acknowledged $ACKED_WRITES writes"

say "phase 2: growth under load"
CHAOS_HOSTS=malachi1 CHAOS_TOPIC=grow_p2 start_checker "$P2_WINDOW_S" p2
sleep 10
event "p2: malachi2 and malachi3 started with the three-node list"
$COMPOSE up -d --no-deps malachi2 malachi3 >/dev/null 2>&1 || fail "compose could not start malachi2 and malachi3"
sleep 20
[ "$(healthy_count)" = "1" ] || fail "a new node served before the single node was configured with it"
# What the growth has to copy, read at the growth: every segment the single node sealed has its one copy.
at_growth=$(sealed_copies)
SEALED_AT_GROWTH=$(sed -nE 's/^sealed=([0-9]+) short=[0-9]+$/\1/p' <<<"$at_growth")
SHORT_AT_GROWTH=$(sed -nE 's/^sealed=[0-9]+ short=([0-9]+)$/\1/p' <<<"$at_growth")
[ "${SHORT_AT_GROWTH:-0}" -gt 0 ] || fail "no sealed segment to copy at the growth (${at_growth:-no answer}): the drill would prove nothing about the copies"
[ -n "$COPIES_TIMEOUT_S" ] || COPIES_TIMEOUT_S=$(copies_timeout_s "$SHORT_AT_GROWTH")
grown_from=$SECONDS
event "p2: malachi1 recreated with the three-node list"
export GROW_NODES_1=$ALL_NODES
$COMPOSE up -d --force-recreate --no-deps malachi1 >/dev/null 2>&1 || fail "compose could not recreate malachi1"
sleep 15
event "p2: malachi2 killed with SIGKILL mid-growth, then started again"
docker kill -s KILL malachi-cluster-2 >/dev/null 2>&1 || fail "could not kill malachi2"
sleep 5
docker start malachi-cluster-2 >/dev/null 2>&1 || fail "could not start malachi2 again"
wait_healthy_count 3 300 || fail "the three nodes did not become healthy after the growth"
for _ in $(seq 1 60); do every_store_grown && break; sleep 5; done
GROWTH_S=$((SECONDS - grown_from))
if every_store_grown; then
  echo "every static control-plane store counts the three nodes as voters, ${GROWTH_S}s after malachi1 was reconfigured"
else
  fail "not every static control-plane store grew to three voters: $(store_voters | tr '\n' ' ')"
fi
check_no_refusal "the growth"
close_window
keep_phase_acks 2

say "phase 3: every sealed segment to three copies"
if FIRST_COPIES_S=$(await_three_copies "$grown_from"); then
  echo "every sealed segment (${SHORT_AT_GROWTH} of ${SEALED_AT_GROWTH} short at the growth) has three copies, ${FIRST_COPIES_S}s after malachi1 was reconfigured"
else
  fail "sealed segments short of three copies after ${COPIES_TIMEOUT_S}s (${SHORT_AT_GROWTH} short at the growth): $FIRST_COPIES_S"
  FIRST_COPIES_S=""
fi

say "phase 4: a broker lost and back"
CHAOS_HOSTS=malachi1,malachi2 CHAOS_TOPIC=grow_p4 start_checker "$P4_WINDOW_S" p4
sleep 5
event "p4: malachi3 stopped while the others take writes"
$COMPOSE stop malachi3 >/dev/null 2>&1 || fail "compose could not stop malachi3"
sleep $((P4_WINDOW_S / 2))
event "p4: malachi3 started again"
$COMPOSE up -d --no-deps malachi3 >/dev/null 2>&1 || fail "compose could not start malachi3"
close_window
keep_phase_acks 4
wait_healthy_count 3 300 || fail "malachi3 did not become healthy again"
if RECOVERY_COPIES_S=$(await_three_copies); then
  echo "every sealed segment has three copies again, ${RECOVERY_COPIES_S}s after the window"
else
  fail "sealed segments short of three copies after malachi3 returned: $RECOVERY_COPIES_S"
  RECOVERY_COPIES_S=""
fi

say "invariants"
for phase in 1 2 4; do verify_phase "$phase"; done
check_convergence
check_clean_produce

say "phase 5: shrinking back is refused"
event "p5: malachi1 recreated alone"
export GROW_NODES_1=malachi@malachi1 GROW_RESTART_1=no
$COMPOSE up -d --force-recreate --no-deps malachi1 >/dev/null 2>&1 || fail "compose could not recreate malachi1 alone"
status=$(timeout 120 docker wait malachi-cluster-1) || status=timeout
if [ "$status" = 78 ] && logged 1 "Shrinking a cluster to one node in place is not supported"; then
  echo "malachi1 configured alone refused to start (exit 78)"
else
  fail "malachi1 configured alone was not refused as a shrink (status $status)"
fi
export GROW_NODES_1=$ALL_NODES GROW_RESTART_1=on-failure
$COMPOSE up -d --force-recreate --no-deps malachi1 >/dev/null 2>&1 || fail "compose could not recreate malachi1"
wait_healthy_count 3 300 || fail "malachi1 did not come back with the three-node list"
every_store_grown || fail "a store lost a voter after the refused shrink: $(store_voters | tr '\n' ' ')"

ACKED_WRITES=$(cat "$WORK"/acked-p*.log 2>/dev/null | wc -l | tr -d ' ')
record_details
finish "$CHAOS_CERTIFICATION"
