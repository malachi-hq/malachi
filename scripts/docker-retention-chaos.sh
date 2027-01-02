#!/usr/bin/env bash
# Retention certification: the subsystem that deletes acknowledged data on purpose, on the real 3-node RF=3 cluster,
# under faults (real disks and containers, kill -9, a node with a wrong clock, a reshard under load).
#
# Small segments and a sweep a second, so that segments seal and expire within seconds. Every phase has a topic and a
# storage policy of its own; PHASES picks which ones run. An observer reads what the control plane lists of every
# topic once a second from start to end, and its history is what holes, deletion lags and moves are read from.
#
#   kill        the node that runs an expiry is killed with SIGKILL between the delete of the segment in the control
#               plane and the delete of its replicas. INVARIANT 2: once it is back, no node is left with a directory
#               whose segment the control plane does not list. The window is microseconds wide, so a module loaded into
#               the running nodes (scripts/retention_seam.exs) stops one expiry there; no build of the broker has it.
#   young       an expiry is stopped before it asks the control plane, a legal hold is placed on the topic, and the
#               expiry goes on: the delete has to be refused. INVARIANT 1: everything the policy still owed when the
#               hold was placed is readable, and so is everything the control plane lists, the refused segment too, whose
#               copies must hold the same records on the three nodes.
#   slow-group  a consumer group the policy waits for reads far behind the policy's age and under the pin caps.
#               INVARIANT 3: it gets every acknowledged record.
#   race        expiry, purges, a time roll and a reshard that moves the topic, at once. INVARIANT 5: every segment
#               listed at the end is readable and no reader is wedged, on a topic under load and on an idle one whose
#               only segment is rolled with nothing in it before the first record arrives.
#   skew        node 2 runs with its clock SKEW_S behind, then ahead. INVARIANT 4: no segment leaves while an older one
#               of its range stays. The phases before it have the same check, with every clock right.
#
# A phase that did not exercise what it certifies fails too: nothing expired, nothing refused, no group behind, no
# topic moved, no seal stamped by the wrong clock.
#
# Every wait is a poll up to a deadline derived from the configuration, and the terms are printed and recorded. How long
# a segment outlives its policy is measured and reported, and is never a verdict: a pin, a hold, a dead replica and a
# change of leader all stretch it legitimately.
#
# Negative control: RETENTION_MUTATION names a patch of test/support/retention_mutations, which takes one guard out of
# the broker. Only the phase that certifies that guard runs, and the run passes when that phase finds the violation and
# nothing else went wrong.
#
# Known failure: the skew phase finds holes today. The time of a seal is taken from the clock of the broker that records
# it, and the age rule judges each segment by that time alone. KNOWN_FAILURES (`skew` by default, or `none`) keeps
# the run from failing on that one signature, every hole between two segments whose seal times are inverted, in that
# phase. It is printed and recorded, and a run that no longer finds it says that the mark can go. Anything else fails.
#
# Knobs: PHASES; SKEW_S; KILL_MAX_AGE_MS, YOUNG_MAX_AGE_MS, SLOW_MAX_AGE_MS, RACE_MAX_AGE_MS, SKEW_MAX_AGE_MS;
# KILL_WINDOW_S, YOUNG_WINDOW_S, SLOW_WINDOW_S, RACE_WINDOW_S, SKEW_WINDOW_S; RETENTION_MUTATION.
#
# Usage: scripts/docker-retention-chaos.sh
#        KNOWN_FAILURES=none scripts/docker-retention-chaos.sh   # every invariant counts
set -uo pipefail
cd "$(cd "$(dirname "$0")/.." && pwd)" || exit 1
export SRV_CPUSET="${SRV_CPUSET:-2,3,4,5,6,7}" LT_CPUSET="${LT_CPUSET:-0,1}"
export RF=3
export MALACHI_DATA_ROOT=/data
# A checker sends 50 records a second, one per append, so a segment of 8 KB seals every couple of seconds.
export MALACHI_SEGMENT_MAX_BYTES="${MALACHI_SEGMENT_MAX_BYTES:-8192}"
export MALACHI_SEGMENT_PREALLOC_BYTES="${MALACHI_SEGMENT_PREALLOC_BYTES:-8192}"
# Sharded, so that retention runs per vnode, as it does in a cluster that can be resharded.
export MALACHI_LOG_VNODES=4
RESHARD_TO=6
export BATCH_FORMAT="${BATCH_FORMAT:-1}"

MUTATION="${RETENTION_MUTATION:-}"
case "$MUTATION" in
  "") CONTROLLED="" ;;
  no_orphan_sweep) CONTROLLED="kill" ;;
  unconditional_delete) CONTROLLED="young" ;;
  no_pin) CONTROLLED="slow-group" ;;
  no_zero_length_guard) CONTROLLED="race" ;;
  *) echo "RETENTION_MUTATION names no mutation of test/support/retention_mutations: $MUTATION"; exit 2 ;;
esac
PHASES="${CONTROLLED:-${PHASES:-kill young slow-group race skew}}"
for phase in $PHASES; do
  case "$phase" in
    kill | young | slow-group | race | skew) ;;
    *) echo "PHASES names no phase of this drill: $phase"; exit 2 ;;
  esac
done

KNOWN_FAILURES="${KNOWN_FAILURES:-skew}"
case "$KNOWN_FAILURES" in
  none | skew) ;;
  *) echo "KNOWN_FAILURES is skew or none, got: $KNOWN_FAILURES"; exit 2 ;;
esac

KILL_MAX_AGE_MS="${KILL_MAX_AGE_MS:-10000}" KILL_WINDOW_S="${KILL_WINDOW_S:-60}"
YOUNG_MAX_AGE_MS="${YOUNG_MAX_AGE_MS:-20000}" YOUNG_WINDOW_S="${YOUNG_WINDOW_S:-90}"
SLOW_MAX_AGE_MS="${SLOW_MAX_AGE_MS:-20000}" SLOW_WINDOW_S="${SLOW_WINDOW_S:-110}"
RACE_MAX_AGE_MS="${RACE_MAX_AGE_MS:-15000}" RACE_WINDOW_S="${RACE_WINDOW_S:-150}"
SKEW_S="${SKEW_S:-30}" SKEW_MAX_AGE_MS="${SKEW_MAX_AGE_MS:-45000}" SKEW_WINDOW_S="${SKEW_WINDOW_S:-100}"

# --- the terms every deadline is made of ---

SWEEP_MS=1000
ORPHAN_INTERVAL_MS=5000
ORPHAN_SIGHTINGS=2
# Malachi.Retention.OrphanSweeper's default deadline for the owners of the directories to answer.
ORPHAN_AUTHORITY_MS=15000
# How long the kill may take once the expiry has stopped. A stopped segment's directory is as old as the policy's age,
# so a minimum age under this sum would let another node's orphan sweep take it before the kill.
CONFIRM_MS=45000
ORPHAN_MIN_AGE_MS=$((KILL_MAX_AGE_MS + SWEEP_MS + CONFIRM_MS))
# A GenServer call's default timeout, and how often a node looks for vnodes it came to lead: what a delete that failed,
# or the sweep of a vnode that changed leaders, can wait before the next sweep makes it again.
CALL_MS=5000
VNODE_RECONCILE_MS=5000
# What it takes the cluster to answer for everything at once, which no setting gives.
SLACK_MS=30000
ORPHAN_BUDGET_MS=$((ORPHAN_MIN_AGE_MS + ORPHAN_SIGHTINGS * ORPHAN_INTERVAL_MS + ORPHAN_AUTHORITY_MS + SLACK_MS))
HOLE_ALLOWED_MS=$((2 * SWEEP_MS + 2 * CALL_MS + VNODE_RECONCILE_MS))
# A group is behind the policy when a segment outlived its age by more than sweeps alone explain.
OVERDUE_MS=$HOLE_ALLOWED_MS
# The containers of one host share its clock, so this is only the rounding of the two readings.
CLOCK_MARGIN_MS=1000
# The floor of `retention.segment_max_age_ms` (Malachi.Cluster.Policy).
ROLL_AGE_MS=60000
# How long a reader may stay behind what was acknowledged: a node down, its segments sealed and led elsewhere.
MAX_STALL_MS=60000
# A group this far behind is past the policy's age and well under the cap of its pin.
GROUP_BEHIND_MS=$((SLOW_MAX_AGE_MS + OVERDUE_MS + 10000))
PIN_AGE_MS=600000 PIN_BYTES=1073741824

export MALACHI_RETENTION_INTERVAL_MS=$SWEEP_MS
export MALACHI_RETENTION_ORPHAN_SWEEP=delete
export MALACHI_RETENTION_ORPHAN_SWEEP_INTERVAL_MS=$ORPHAN_INTERVAL_MS
export MALACHI_RETENTION_ORPHAN_MIN_AGE_MS=$ORPHAN_MIN_AGE_MS
export MALACHI_RETENTION_ORPHAN_SIGHTINGS=$ORPHAN_SIGHTINGS

CHAOS_CERTIFICATION="RETENTION CERTIFICATION"
[ -n "$MUTATION" ] && CHAOS_CERTIFICATION="RETENTION NEGATIVE CONTROL ($MUTATION)"
source "$(dirname "$0")/chaos_lib.sh"
source "$(dirname "$0")/upgrade_lib.sh"
CERTS_MADE_AT=$(date +%s)
COMPOSE="$COMPOSE -f docker-compose.retention.yml"
export RETENTION_IMAGE="malachi-retention:${MUTATION:-tree}"
export RETENTION_CLOCK_2="" RETENTION_PRELOAD_2=""
FAKETIME_LIB=/usr/lib/faketime/libfaketimeMT.so.1

NODES="malachi@malachi1,malachi@malachi2,malachi@malachi3"
VIOLATIONS=()
KNOWN_FOUND=()
TOPIC_ROWS="[]"
COUNTER_ROWS=()
CLOCK_ROWS=()
ORPHANS_FOUND=0
ORPHANS_REMOVED=0
WATCH="" WATCHED=""

runs() { case " $PHASES " in *" $1 "*) return 0 ;; *) return 1 ;; esac; }

# A broken invariant of phase $1, told apart from a run that could not be made: a negative control passes on the first
# and fails on the second.
violated() {
  VIOLATIONS+=("$1: $2")
  fail "$1: $2"
}

# A mode of ChaosChecker.Retention inside the cluster's distribution, from a hidden node, so the brokers do not take it
# for one of them. $1 names the VM and the log its output goes to, which the line `outcome` reads comes from.
ask() {
  label=$1
  shift
  dist_checker_run "chaos$label" --hidden "$*" >"$WORK/checker-$label.log" 2>&1
  asked=$?
  grep -E "$SAID" "$WORK/checker-$label.log"
  return "$asked"
}
# What the modes print that a run is read by.
SAID='^(HISTORY|HOLE|HOLES|ORPHAN|ORPHANS|PAUSED|SEAM|RELEASED|RETENTION|OWED|LISTED|SCAN|FOLLOW|GROUP|HEAD|MOVES|COUNTERS|CLOCK|TOPICS?|WATCH|VERIFY|COPIES) '

# The value of field $2 in line $1.
field() { sed -n "s/.*[ ]$2=\([^ ]*\).*/\1/p" <<<" $1"; }

# malachi@malachi2 -> 2
number_of() { echo "${1##*malachi}"; }

epoch_ms() { echo $(($(date +%s) * 1000)); }

# Polls a command until it succeeds or $1 milliseconds of wall clock went by. A stubbed `sleep` ends it after as many
# seconds' worth of sleeps.
within() {
  within_ms=$1 within_from=$SECONDS within_slept=0
  shift
  until "$@"; do
    [ $(((SECONDS - within_from) * 1000)) -ge "$within_ms" ] && return 1
    [ $((within_slept * 1000)) -ge "$within_ms" ] && return 1
    sleep 2
    within_slept=$((within_slept + 2))
  done
}

# An operator task through node 1, which has to succeed for the phase to mean anything.
operator() {
  task_said=$(node_task 1 "$1") && return 0
  echo "$task_said" | tail -3
  fail "the operator task did not succeed: mix $1"
  return 1
}

# Policy ret_$1 with the --set arguments after it, and topic $2 bound to it.
apply_policy() {
  policy="ret_$1" bound=$2
  shift 2
  sets=""
  for set in "$@"; do sets="$sets --set $set"; done
  operator "malachi.policy define $policy$sets" && operator "malachi.policy bind $bound $policy"
}

# Produces to topic $1 for $2 seconds in the background, each acknowledged value with when it was sent, into
# acked-$1.log. PRODUCER is the pid.
produce_to() {
  rm -f "$WORK/acked-$1.log"
  CHECKER_RUN_ARGS=(--no-deps)
  checker_run "produce $CHAOS_HOSTS $1 $2 /chaos/acked-$1.log sent" >"$WORK/checker-produce-$1.log" 2>&1 &
  PRODUCER=$!
  CHECKER_RUN_ARGS=()
}

# Waits for the producer of topic $1 and adds what it got acknowledged to the run's total.
close_producer() {
  wait "$PRODUCER" 2>/dev/null
  got=$(wc -l <"$WORK/acked-$1.log" 2>/dev/null | tr -d ' ')
  ACKED_WRITES=$((${ACKED_WRITES:-0} + ${got:-0}))
  echo "$1: ${got:-0} writes acknowledged"
  [ "${got:-0}" -gt 0 ] || { tail -3 "$WORK/checker-produce-$1.log"; fail "nothing was acknowledged on $1"; }
}

# A mode that reads over the wire, which needs no distribution, with its output in checker-$1.log.
over_the_wire() {
  label=$1
  shift
  CHECKER_RUN_ARGS=(--no-deps)
  checker_run "$*" >"$WORK/checker-$label.log" 2>&1
  asked=$?
  CHECKER_RUN_ARGS=()
  grep -E "$SAID" "$WORK/checker-$label.log"
  return "$asked"
}

start_watch() {
  rm -f "$WORK/watch.stop"
  dist_checker_run chaoswatch --hidden "watch-retention $NODES $WATCHED /chaos/history.log /chaos/watch.stop" \
    >"$WORK/checker-watch.log" 2>&1 &
  WATCH=$!
}

stop_watch() {
  [ -n "$WATCH" ] || return 0
  touch "$WORK/watch.stop"
  wait "$WATCH" 2>/dev/null || { tail -3 "$WORK/checker-watch.log"; fail "the observer of what is listed did not run"; }
  WATCH=""
}

# What the history says of topic $1 under an age of $2 ms, as its HISTORY line in LINE.
read_history() {
  over_the_wire history "history /chaos/history.log $1 $2 $OVERDUE_MS $HOLE_ALLOWED_MS" >"$WORK/history.txt"
  history_status=$?
  LINE=$(grep '^HISTORY' "$WORK/history.txt")
  [ -n "$LINE" ]
}

# Whether the history of topic $1 under an age of $2 has field $3 at $4 or more.
history_has() {
  read_history "$1" "$2" && [ "$(field "$LINE" "$3")" -ge "$4" ] 2>/dev/null
}

# Requires it within $5 ms. What is missing then is what the phase needed to happen ($6), not a broken invariant.
require_history() {
  within "$5" history_has "$1" "$2" "$3" "$4" && return 0
  fail "$6 ($3=$(field "${LINE:-}" "$3"), needed $4 within $5ms)"
  return 1
}

# The topic's row of the report, and the check for holes of phase $1 on topic $2 under an age of $3.
check_holes() {
  if ! read_history "$2" "$3"; then
    tail -3 "$WORK/checker-history.log"
    fail "the history of $2 could not be read"
    return 1
  fi
  cat "$WORK/history.txt"
  TOPIC_ROWS=$(jq -c --arg topic "$2" --argjson age "$3" \
    --argjson expired "$(field "$LINE" expired)" --argjson purged "$(field "$LINE" purged)" \
    --argjson lag "$(field "$LINE" max_lag_ms)" --argjson holes "$(field "$LINE" holes)" \
    '. + [{topic: $topic, max_age_ms: $age, segments_expired: $expired, segments_purged: $purged,
           largest_gap_past_policy_ms: $lag, holes: $holes}]' <<<"$TOPIC_ROWS")
  [ "$history_status" = 0 ] && return 0
  verdict=$(grep '^HOLES FAILED' "$WORK/history.txt")
  found="segments of $2 left while older ones of their range stayed: $verdict"
  if [ "$1" = "$KNOWN_FAILURES" ] && [[ "$verdict" =~ \ inverted=[1-9][0-9]*\ other=0$ ]]; then
    echo "KNOWN FAILURE: $1: $found"
    KNOWN_FOUND+=("$1: $found")
    return 0
  fi
  violated "$1" "$found"
}

count_counters() {
  while IFS= read -r row; do COUNTER_ROWS+=("$1 $row"); done < <(ask counters "counters $NODES")
  printf '%s\n' ${COUNTER_ROWS[@]+"${COUNTER_ROWS[@]}"} | grep "^$1 "
}

# --- phases ---

phase_kill() {
  topic=ret_kill
  event "kill: SIGKILL the expiring node between the control plane's delete and the replicas'"
  apply_policy kill $topic "retention.max_age_ms=$KILL_MAX_AGE_MS" || return 1
  produce_to $topic "$KILL_WINDOW_S"
  paused=$(ask seam "seam-arm $NODES $topic before_replicas $((KILL_WINDOW_S * 1000))" | grep '^PAUSED')
  if [ -z "$paused" ]; then
    tail -3 "$WORK/checker-seam.log"
    close_producer $topic
    fail "kill: no expiry was stopped between the two deletes, so nothing was killed there"
    return 1
  fi
  echo "$paused"
  victim=$(field "$paused" node)
  segment=$(field "$paused" segment)
  held_by=$(field "$paused" held_by)
  [ "$(field "$paused" listed)" = false ] || fail "kill: the control plane still listed $segment when its expiry stopped"
  [ "$held_by" = "$NODES" ] || fail "kill: $segment was on $held_by when its expiry stopped, not on the three nodes"

  container="malachi-cluster-$(number_of "$victim")"
  docker kill -s KILL "$container" >/dev/null || fail "kill: $container could not be killed"
  event "kill: $container is down with $segment deleted from the control plane and on every disk"
  survivors=$(tr ',' '\n' <<<"$NODES" | grep -vx "$victim" | paste -s -d, -)
  ask orphans "orphans $survivors $topic some $SLACK_MS" ||
    fail "kill: the survivors hold no orphan after the kill, so the sweep has nothing to prove"

  docker start "$container" >/dev/null || fail "kill: $container could not be started"
  wait_healthy || { fail "kill: the cluster did not reconverge after the kill"; return 1; }
  close_producer $topic

  say "invariant 2: no directory is left without a segment"
  # The counts are the sweep's own: the killed node also comes back with directories of segments that expired meanwhile.
  ask orphans "orphans $NODES $topic none $ORPHAN_BUDGET_MS" >"$WORK/orphans.txt"
  orphans_status=$?
  cat "$WORK/orphans.txt"
  counts=$(grep '^ORPHANS' "$WORK/orphans.txt")
  found=$(field "$counts" found) left=$(field "$counts" left)
  ORPHANS_FOUND=${found:-0} ORPHANS_REMOVED=$((${found:-0} - ${left:-0}))
  if [ "$orphans_status" = 0 ]; then
    echo "$ORPHANS_REMOVED orphan directories found and removed"
  elif grep -q '^ORPHANS FAILED' "$WORK/checker-orphans.log"; then
    violated kill "directories of deleted segments are still on disk after ${ORPHAN_BUDGET_MS}ms"
  else
    tail -3 "$WORK/checker-orphans.log"
    fail "kill: the nodes could not be searched for orphans"
  fi
  check_holes kill $topic "$KILL_MAX_AGE_MS"
}

phase_young() {
  topic=ret_young
  event "young: place a legal hold between an expiry's decision and its delete"
  apply_policy young $topic "retention.max_age_ms=$YOUNG_MAX_AGE_MS" || return 1
  produce_to $topic "$YOUNG_WINDOW_S"
  require_history $topic "$YOUNG_MAX_AGE_MS" expired 1 $((YOUNG_WINDOW_S * 1000)) "young: nothing expired"
  paused=$(ask seam "seam-arm $NODES $topic before_control_plane $((YOUNG_WINDOW_S * 1000))" | grep '^PAUSED')
  if [ -z "$paused" ]; then
    tail -3 "$WORK/checker-seam.log"
    close_producer $topic
    fail "young: no expiry was stopped before its delete, so none was refused"
    return 1
  fi
  echo "$paused"
  segment=$(field "$paused" segment)
  operator "malachi.hold set $topic --reason drill"
  # A second rounded up: a record young only within it is not claimed.
  held_at=$(($(epoch_ms) + 1000))
  released=$(ask release "seam-release $NODES")
  echo "$released"
  case "$released" in
    *"reply={:error, :legal_hold}"*) echo "the control plane refused to delete $segment" ;;
    *) fail "young: the delete of $segment was not refused under the hold: ${released:-no answer}" ;;
  esac
  close_producer $topic

  say "invariant 1: what the policy owes and what the control plane lists is readable"
  if ! ask verify "verify-retention $NODES $CHAOS_HOSTS $topic /chaos/acked-$topic.log $YOUNG_MAX_AGE_MS $CLOCK_MARGIN_MS $held_at 100"; then
    if grep -qE '^RETENTION FAILED' "$WORK/checker-verify.log"; then
      violated young "records the policy owes, or segments the control plane lists, are not readable"
    else
      tail -3 "$WORK/checker-verify.log"
      fail "young: the topic could not be verified"
    fi
  fi
  CHAOS_TOPIC=$topic
  if copies 6 5000 "segment=$segment" malachi-cluster-1 malachi-cluster-2 malachi-cluster-3 >"$WORK/checker-copies.log" 2>&1; then
    echo "the refused segment $segment holds the same records on the three nodes"
  elif grep -q '^COPIES verdict=' "$WORK/checker-copies.log"; then
    grep -E '^(COPY|COPIES)' "$WORK/checker-copies.log"
    violated young "the copies of $segment, whose delete was refused, are not intact"
  else
    tail -3 "$WORK/checker-copies.log"
    fail "young: the copies of $segment could not be read"
  fi
  check_holes young $topic "$YOUNG_MAX_AGE_MS"
}

phase_slow_group() {
  topic=ret_slow
  event "slow-group: a group reads ${GROUP_BEHIND_MS}ms behind a policy of ${SLOW_MAX_AGE_MS}ms"
  apply_policy slow $topic "retention.max_age_ms=$SLOW_MAX_AGE_MS" "consumer_groups=slow" \
    "retention.max_pin_age_ms=$PIN_AGE_MS" "retention.max_pin_bytes=$PIN_BYTES" || return 1
  rm -f "$WORK/slow.stop"
  produce_to $topic "$SLOW_WINDOW_S"
  over_the_wire group "slow-group $CHAOS_HOSTS $topic slow /chaos/acked-$topic.log /chaos/slow.stop $GROUP_BEHIND_MS" &
  group=$!
  close_producer $topic
  touch "$WORK/slow.stop"

  say "invariant 3: the slow group gets every acknowledged record"
  if ! wait "$group"; then
    if grep -q '^GROUP FAILED' "$WORK/checker-group.log"; then
      violated slow-group "retention skipped a listed group below its commit, under the pin caps"
    else
      tail -5 "$WORK/checker-group.log"
      fail "slow-group: the group could not be read to the end"
    fi
  fi
  # Without the pin nothing outlives its age, which is a broken invariant above and not a phase that proved nothing.
  [ "$MUTATION" = no_pin ] ||
    require_history $topic "$SLOW_MAX_AGE_MS" kept_overdue 1 "$SLACK_MS" "slow-group: no segment outlived the policy's age, so the group was never behind it"
  require_history $topic "$SLOW_MAX_AGE_MS" expired 1 "$SLACK_MS" "slow-group: nothing expired once the group had read it"
  check_holes slow-group $topic "$SLOW_MAX_AGE_MS"
}

# Purges the topic up to five seconds ago, again and again, until the reshard ended and the idle topic's head was
# rolled. A purge refused while the topic moves is made again.
purge_until_raced() {
  before=$(($(epoch_ms) - 5000))
  # Under a name of its own: the reshard may be running from a VM beside the same node.
  if CLUSTER_TASK_NAME=chaospurge node_task 1 "malachi.purge $BUSY --before $before" >"$WORK/purge.txt"; then
    PURGES=$((PURGES + 1)) PURGED_BEFORE=$before
  fi
  kill -0 "$reshard" 2>/dev/null && return 1
  history_has ret_idle "$PIN_AGE_MS" empty_sealed 1
}

phase_race() {
  event "race: expiry, purges, a time roll and a reshard to $RESHARD_TO vnodes at once"
  apply_policy busy "$BUSY" "retention.max_age_ms=$RACE_MAX_AGE_MS" || return 1
  # Nothing of the idle topic may expire while it is read, or the expiry would undo the wedge it is here to find.
  apply_policy idle ret_idle "retention.max_age_ms=$PIN_AGE_MS" "retention.segment_max_age_ms=$ROLL_AGE_MS" || return 1
  ask head "open-head $NODES ret_idle" || { fail "race: the idle topic's first segment could not be registered"; return 1; }
  rm -f "$WORK/follow.stop"
  produce_to "$BUSY" "$RACE_WINDOW_S"
  over_the_wire follow "follow-retention $CHAOS_HOSTS $BUSY /chaos/acked-$BUSY.log /chaos/follow.stop $MAX_STALL_MS" &
  follower=$!
  require_history "$BUSY" "$RACE_MAX_AGE_MS" expired 1 $((RACE_WINDOW_S * 1000)) "race: nothing expired under load"

  reshard_on_lease_holder "$RESHARD_TO" >"$WORK/reshard.txt" 2>&1 &
  reshard=$!
  PURGES=0 PURGED_BEFORE=0
  within $((ROLL_AGE_MS + RACE_WINDOW_S * 1000)) purge_until_raced ||
    fail "race: the idle topic's empty segment was not rolled, or the reshard never ended"
  wait "$reshard" || { cat "$WORK/reshard.txt"; fail "race: the reshard failed under load"; }
  echo "reshard done, $PURGES purges, the last up to $PURGED_BEFORE"
  [ "$PURGES" -gt 0 ] || { tail -3 "$WORK/purge.txt"; fail "race: no purge succeeded"; }

  operator "malachi.hold set $BUSY --reason drill"
  held_at=$(($(epoch_ms) + 1000))
  close_producer "$BUSY"
  touch "$WORK/follow.stop"

  say "invariant 5: every listed segment is readable and no reader is wedged"
  if ! wait "$follower"; then
    if grep -q '^FOLLOW FAILED' "$WORK/checker-follow.log"; then
      violated race "a reader of the busy topic stopped short of what was acknowledged"
    else
      tail -5 "$WORK/checker-follow.log"
      fail "race: the busy topic could not be followed"
    fi
  fi
  # A purge takes younger records than the policy does, so nothing sent before the last one is owed.
  owed_age=$((held_at - PURGED_BEFORE))
  [ "$owed_age" -lt "$RACE_MAX_AGE_MS" ] || owed_age=$RACE_MAX_AGE_MS
  if ! ask verify "verify-retention $NODES $CHAOS_HOSTS $BUSY /chaos/acked-$BUSY.log $owed_age $CLOCK_MARGIN_MS $held_at 1"; then
    if grep -qE '^RETENTION FAILED' "$WORK/checker-verify.log"; then
      violated race "records the policy owes, or segments the control plane lists, are not readable on the busy topic"
    else
      tail -3 "$WORK/checker-verify.log"
      fail "race: the busy topic could not be verified"
    fi
  fi

  # The reader is there before the topic's first record. Nothing of this topic expires, so one that stops short of what
  # was acknowledged is wedged.
  rm -f "$WORK/idle.stop"
  over_the_wire idle-follow "follow-retention $CHAOS_HOSTS ret_idle /chaos/acked-ret_idle.log /chaos/idle.stop $MAX_STALL_MS" &
  follower=$!
  produce_to ret_idle 10
  close_producer ret_idle
  touch "$WORK/idle.stop"
  if ! wait "$follower"; then
    if grep -q '^FOLLOW FAILED' "$WORK/checker-idle-follow.log"; then
      violated race "a reader of the idle topic is wedged at the segment that was rolled empty"
    else
      tail -5 "$WORK/checker-idle-follow.log"
      fail "race: the idle topic could not be followed"
    fi
  elif ! ask idle "verify-retention $NODES $CHAOS_HOSTS ret_idle /chaos/acked-ret_idle.log $PIN_AGE_MS $CLOCK_MARGIN_MS $(epoch_ms) 1"; then
    if grep -qE '^RETENTION FAILED' "$WORK/checker-idle.log"; then
      violated race "records written after an empty segment was rolled are not readable"
    else
      tail -5 "$WORK/checker-idle.log"
      fail "race: the idle topic could not be verified"
    fi
  fi
  require_history "$BUSY" "$RACE_MAX_AGE_MS" moves 1 "$SLACK_MS" "race: the reshard did not move the busy topic"
  require_history "$BUSY" "$RACE_MAX_AGE_MS" purged 1 "$SLACK_MS" "race: no segment went for a purge"
  check_holes race "$BUSY" "$RACE_MAX_AGE_MS"
}

# Node 2 started again with its clock $1 seconds away (0 for none), and every node's clock measured.
set_clock() {
  RETENTION_CLOCK_2="" RETENTION_PRELOAD_2=""
  [ "$1" = 0 ] || RETENTION_CLOCK_2="$1" RETENTION_PRELOAD_2=$FAKETIME_LIB
  capture_logs malachi-cluster-2 "before its clock goes to $1s"
  $COMPOSE up -d --no-deps malachi2 >/dev/null 2>&1 || { fail "skew: compose could not recreate malachi2"; return 1; }
  wait_healthy || { fail "skew: the cluster did not reconverge with node 2 at ${1}s"; return 1; }
  clocks=$(ask clocks "clocks $NODES") || { fail "skew: the clocks could not be read"; return 1; }
  echo "$clocks"
  while IFS= read -r row; do
    CLOCK_ROWS+=("$row")
    want=0
    case "$row" in *"node=malachi@malachi2 "*) want=$(($1 * 1000)) ;; esac
    for clock in offset_ms os_offset_ms monotonic_drift_ms; do
      wanted=$want
      [ "$clock" = monotonic_drift_ms ] && wanted=0
      off=$(($(field "$row" "$clock") - wanted))
      [ "${off#-}" -lt 2000 ] || { fail "skew: $clock of $(field "$row" node) is ${off}ms from the ${wanted}ms it was set to"; return 1; }
    done
  done <<<"$clocks"
}

# One direction: topic $1 under load with node 2's clock $2 seconds away.
skewed() {
  event "skew: node 2's clock ${2}s from the others'"
  set_clock "$2" || return 1
  apply_policy "${1#ret_}" "$1" "retention.max_age_ms=$SKEW_MAX_AGE_MS" || return 1
  produce_to "$1" "$SKEW_WINDOW_S"
  close_producer "$1"
  require_history "$1" "$SKEW_MAX_AGE_MS" off_clock 1 "$SLACK_MS" "skew: node 2 sealed no segment of $1, so its clock decided nothing"
  require_history "$1" "$SKEW_MAX_AGE_MS" expired 10 $((SKEW_MAX_AGE_MS + SKEW_S * 1000 + SLACK_MS)) "skew: too little of $1 expired to show a hole"
  check_holes skew "$1" "$SKEW_MAX_AGE_MS"
}

phase_skew() {
  say "invariant 4: a node with a wrong clock leaves no hole"
  docker exec malachi-cluster-2 test -f $FAKETIME_LIB || { fail "skew: the image has no $FAKETIME_LIB"; return 1; }
  # A certificate is not valid before it was made, which a clock that far behind would have it.
  cert_age_left=$((SKEW_S + 30 - ($(date +%s) - CERTS_MADE_AT)))
  if [ "$cert_age_left" -gt 0 ]; then
    echo "waiting ${cert_age_left}s for the distribution certificates to be older than the skew"
    sleep "$cert_age_left"
  fi
  skewed ret_behind "-$SKEW_S"
  skewed ret_ahead "+$SKEW_S"
  event "skew: node 2's clock right again"
  set_clock 0
  if [ "$KNOWN_FAILURES" = skew ] && [ ${#KNOWN_FOUND[@]} -eq 0 ]; then
    echo "the known failure of this phase was not found: if it was fixed, KNOWN_FAILURES can go"
  fi
}

# --- the run ---

record_details() {
  CHAOS_DETAILS=$(jq -n -c \
    --arg phases "$PHASES" --arg mutation "$MUTATION" \
    --argjson violations "$(json_array ${VIOLATIONS[@]+"${VIOLATIONS[@]}"})" \
    --argjson known "$(json_array ${KNOWN_FOUND[@]+"${KNOWN_FOUND[@]}"})" \
    --argjson topics "$TOPIC_ROWS" --argjson found "$ORPHANS_FOUND" --argjson removed "$ORPHANS_REMOVED" \
    --argjson counters "$(json_array ${COUNTER_ROWS[@]+"${COUNTER_ROWS[@]}"})" \
    --argjson clocks "$(json_array ${CLOCK_ROWS[@]+"${CLOCK_ROWS[@]}"})" \
    --argjson seconds "$SECONDS" --argjson batch "$BATCH_MODE" --argjson verbatim "$VERBATIM_MODE" \
    --argjson sweep "$SWEEP_MS" --argjson orphan_min_age "$ORPHAN_MIN_AGE_MS" --argjson orphan_budget "$ORPHAN_BUDGET_MS" \
    --argjson hole "$HOLE_ALLOWED_MS" --argjson margin "$CLOCK_MARGIN_MS" --argjson skew "$SKEW_S" \
    '{phases: ($phases | split(" ")), negative_control: (if $mutation == "" then null else $mutation end),
      violations: $violations, known_failures: $known, duration_s: $seconds,
      segments_expired: ($topics | map(.segments_expired) | add // 0),
      largest_gap_past_policy_ms: ($topics | map(.largest_gap_past_policy_ms) | max),
      orphan_directories: {found: $found, removed: $removed},
      topics: $topics, counters: $counters, clocks: $clocks,
      window: {sweep_ms: $sweep, orphan_min_age_ms: $orphan_min_age, orphan_budget_ms: $orphan_budget,
               hole_allowed_ms: $hole, clock_margin_ms: $margin, skew_s: $skew},
      verbatim_replication: $verbatim, batch_format: $batch}')
}

# A control passes when its phase found the violation and nothing else failed.
judge_control() {
  caught=0
  for violation in ${VIOLATIONS[@]+"${VIOLATIONS[@]}"}; do
    case "$violation" in "$CONTROLLED: "*) caught=$((caught + 1)) ;; esac
  done
  if [ "$caught" -gt 0 ] && [ ${#FAILURES[@]} -eq "$caught" ]; then
    echo "control: $CONTROLLED caught $MUTATION"
    FAILED=0 FAILURES=()
    CHAOS_PASSED_MEANS="the $CONTROLLED phase found the violation that $MUTATION causes"
  elif [ "$caught" = 0 ]; then
    fail "control: $CONTROLLED did not notice that $MUTATION took its guard out"
  else
    fail "control: the run failed for reasons of its own besides the violation"
  fi
}

cat <<TERMS
phases: $PHASES${MUTATION:+ (negative control: $MUTATION)}
window terms, in ms:
  sweep interval              $SWEEP_MS
  orphan minimum age          $ORPHAN_MIN_AGE_MS = $KILL_MAX_AGE_MS (policy) + $SWEEP_MS (sweep) + $CONFIRM_MS (kill)
  orphans gone within         $ORPHAN_BUDGET_MS = $ORPHAN_MIN_AGE_MS (minimum age) + $ORPHAN_SIGHTINGS x $ORPHAN_INTERVAL_MS (sightings) + $ORPHAN_AUTHORITY_MS (owners' answer) + $SLACK_MS (slack)
  hole with right clocks      $HOLE_ALLOWED_MS = 2 x $SWEEP_MS (sweeps) + 2 x $CALL_MS (calls) + $VNODE_RECONCILE_MS (new leader)
  owed until                  the hold, less $CLOCK_MARGIN_MS (clocks)
TERMS

TREE="$PWD"
if [ -n "$MUTATION" ]; then
  TREE="$WORK/mutated"
  mkdir -p "$TREE"
  copy_working_tree "$TREE"
  apply_to "$TREE" "test/support/retention_mutations/$MUTATION.patch" "$MUTATION" mutated
fi
say "building the image"
build_tree_image "$RETENTION_IMAGE" "$TREE" "${MUTATION:-drill}" --build-arg EXTRA_PACKAGES=libfaketime
start_cluster
if [ -n "$MUTATION" ]; then
  for n in 1 2 3; do
    docker exec "malachi-cluster-$n" grep -rqF "chaos mutation: $MUTATION" /app/lib ||
      abort_run "node $n does not run the $MUTATION mutation"
  done
fi
enable_storage_flags || abort_run "$FLAG_PROBLEM"

# The busy topic has to be one the reshard moves; the ring says which.
if runs race; then
  candidates=$(for i in $(seq 1 24); do printf 'ret_busy_%s,' "$i"; done)
  BUSY=$(ask moves "moved-by $NODES $RESHARD_TO ${candidates%,}" | sed -n 's/^MOVES //p')
  case "$BUSY" in ret_busy_*) ;; *) abort_run "no topic the reshard would move was found" ;; esac
  echo "the reshard will move $BUSY"
fi

# Every topic exists before the observer starts, so its history has the whole life of each.
for phase in $PHASES; do
  case "$phase" in
    kill) WATCHED="$WATCHED,ret_kill" ;;
    young) WATCHED="$WATCHED,ret_young" ;;
    slow-group) WATCHED="$WATCHED,ret_slow" ;;
    race) WATCHED="$WATCHED,ret_idle,$BUSY" ;;
    skew) WATCHED="$WATCHED,ret_behind,ret_ahead" ;;
  esac
done
WATCHED="${WATCHED#,}"
over_the_wire topics "create-topics $CHAOS_HOSTS $WATCHED" || abort_run "the topics could not be created"
start_watch

for phase in $PHASES; do
  say "phase $phase"
  phase_started=$SECONDS
  "phase_${phase//-/_}"
  echo "phase $phase took $((SECONDS - phase_started))s"
  count_counters "$phase"
done
stop_watch

# A mutated build is not held to the closing checks: what its missing guard did to the cluster is the point.
if [ -z "$MUTATION" ]; then
  check_convergence
  check_clean_produce
  [ ${#KNOWN_FOUND[@]} -eq 0 ] ||
    CHAOS_PASSED_MEANS="every invariant held but the known failure of the skew phase, found ${#KNOWN_FOUND[@]} time(s)"
else
  say "negative control"
  judge_control
fi
record_details
finish "$CHAOS_CERTIFICATION"
