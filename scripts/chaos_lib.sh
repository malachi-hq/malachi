# Shared plumbing for the chaos certification harnesses (the docker-*-chaos*.sh drills): compose
# lifecycle, health polling, node rolls, operator tasks inside a node, the acked-durability checker,
# and the closing invariants. Callers export their env knobs (RF, MALACHI_DATA_ROOT, cpusets, ...)
# BEFORE sourcing this file; it defines functions and the WORK scratch dir, nothing runs yet.
#
# Contract: every check calls `fail` instead of exiting, so a run always reaches its summary;
# `finish <name>` prints the PASS/FAIL banner and exits with the accumulated status.
#
# Set CHAOS_RESULT_FILE to also have `finish` write the run as JSON: what was injected, what held,
# and on which commit. That file is what the published results page renders, so a drill that is not
# read by a human still leaves a record.

COMPOSE="docker compose -f docker-compose.cluster.yml"
# shellcheck source=scripts/cluster_lib.sh
. scripts/cluster_lib.sh
# shellcheck source=scripts/cluster_dist_lib.sh
. scripts/cluster_dist_lib.sh
# The scratch dir is bind-mounted into the checker container (`-v "$WORK:/chaos"`), so it must live where the
# Docker host can see it. A bare `mktemp -d` does not guarantee that: on macOS it ignores TMPDIR and picks
# /var/folders, which Docker Desktop need not share with its VM. The checker then wrote acked.log inside the
# VM, `close_window` read nothing, and the drill failed with "checker acked nothing" while every write had
# been acknowledged. Every caller cds to the repo root before sourcing this file, and the repo sits on a path
# the host shares; CHAOS_WORK_ROOT overrides it.
CHAOS_WORK_ROOT="${CHAOS_WORK_ROOT:-$PWD/tmp/chaos}"
# CHAOS_KEEP_EVIDENCE=always keeps the saved container logs and the checker logs on a passing run too, as a
# failed run always does (`keep_evidence`): the run that passes is the baseline a later failure is read
# against. Empty keeps them on a failure only. Anything else is a typo, refused before the run starts.
case "${CHAOS_KEEP_EVIDENCE:-}" in
  "" | always) ;;
  *)
    echo "CHAOS_KEEP_EVIDENCE must be empty or always, not: $CHAOS_KEEP_EVIDENCE"
    exit 2
    ;;
esac
mkdir -p "$CHAOS_WORK_ROOT" || { echo "cannot create $CHAOS_WORK_ROOT"; exit 1; }
WORK="$(mktemp -d "$CHAOS_WORK_ROOT/work.XXXXXX")" || { echo "cannot create a scratch dir under $CHAOS_WORK_ROOT"; exit 1; }
trap 'rm -rf "$WORK"' EXIT
# This run's cookie and distribution certificates, inside WORK so the trap removes them (#385).
cluster_dist_setup "$WORK/dist" || exit 1
# Where a failed check keeps what it saw. Beside WORK rather than inside it, so the EXIT trap leaves it, and
# named by time and commit so runs never overwrite each other. Created only when something is kept.
EVIDENCE_DIR="$CHAOS_WORK_ROOT/evidence/$(date -u +%Y%m%dT%H%M%SZ)-$(git rev-parse --short HEAD 2>/dev/null || echo nogit)"
EVIDENCE_KEPT=""
# Captures kept so far in this run, numbering their directories in order.
EVIDENCE_SEQ=0
# The log of the checker window opened last (`start_checker`), which `close_window` reads.
CHECKER_LOG="$WORK/checker-window.log"
# Extra `docker compose run` arguments for the next checker_run and start_traffic (mounts, --no-deps). Callers set
# and reset it.
CHECKER_RUN_ARGS=()
# Images this run built for itself (the upgrade drill's OLD and NEW), removed by `finish` once no container
# uses them. Images a compose build tagged for the project are not listed: every drill shares those.
OWN_IMAGES=()
# The image each node runs, malachi1 to malachi3, for a drill that runs them on different images (the upgrade
# drill). Empty means one build for all three, which is what every other drill starts: compose tags that
# build once per service, so the tags themselves cannot say whether the nodes run the same code.
NODE_IMAGES=()
# Set once this run has brought the cluster up, so a second start (the storage drill's phase 2) replaces its
# own cluster instead of being refused as someone else's.
OWN_CLUSTER=0
FAILED=0
CHAOS_HOSTS="malachi1,malachi2,malachi3"
EVENTS=()
FAILURES=()

# What a node logs (en_US, the language every node of a drill logs in) about a segment its store fenced while
# the control plane never recorded it sealed. A heal pass that finds one says it reconciled it, or that it could
# not record the seal: either way the segment's range refused every write until then, the outage a rolling
# upgrade must not have (`ORPHANED_FENCE`). A roll whose seal failed to record says so too, but the fence is
# sent again and may land, so that alone is reported, not failed (`SEAL_RECORD_FAILED`). A segment is named
# as `{{topic, range}, segment}` (`SEGMENT_ID`), which tells one segment logged twice from two.
ORPHANED_FENCE='reconciled [0-9]+ segment\(s\) whose store was fenced while the control plane still called them active|could not record the seal for [0-9]+ fenced segment\(s\)'
SEAL_RECORD_FAILED='Segment .* was fenced but recording its seal failed'
# A roll fences a segment and then records its seal, milliseconds apart. A heal pass on another node that asks in
# between, or judges by a view of the control plane from before the seal, logs the segment as reconciled although the
# roll had closed it. `SEAL_RECORDED_BY_ROLL` is the roll's own line for it, which tells the two apart, and only when the
# cache it read back has the segment sealed: the line of a seal that did not stick says something else there.
SEAL_RECORDED_BY_ROLL='roll of segment .*: seal recorded through .*; the cache now says \{:sealed, [0-9]+\}'
SEGMENT_ID='\{\{"[^"]*", [0-9]+\}, [0-9]+\}'

say() { printf '\n== %s ==\n' "$1"; }

fail() {
  echo "FAIL: $1"
  FAILED=1
  FAILURES+=("$1")
}

# Announces an injected fault AND records it. One call site per event rather than a banner plus a
# separate bookkeeping line, so the printed run and the recorded run can never disagree.
event() {
  EVENTS+=("$1")
  say "event $1"
}

wait_healthy() { cluster_wait_healthy malachi-cluster 3; }

build_images() {
  say "building images"
  $COMPOSE build >/dev/null 2>&1 || { echo "build failed"; exit 1; }
}

# The compose project and its container names are shared with every other cluster harness (the benchmark in
# benchmark/docker-cluster.sh brings up the same file), and start_cluster begins with `down -v`: starting a drill
# while another harness runs would destroy that run's cluster and volumes, and fail both. So a RUNNING cluster
# that this run did not start is refused. A stopped leftover is not refused, the `down -v` is what clears it.
# The refusal goes through `abort_run`, so a drill that names its certification still writes its result and
# removes the images it built before getting here.
#
# The host load is printed too: a drill that shares the machine with a CPU-heavy job can fail for reasons that
# are not in the broker, and the run should say so on its face.
preflight_cluster() {
  if [ "$OWN_CLUSTER" != "1" ] && ! cluster_preflight malachi-cluster-; then
    echo "Another harness may be using it. If it is a leftover, remove it with: $COMPOSE down -v"
    abort_run "another cluster is already running ($(cluster_running malachi-cluster-))"
  fi
  cluster_host_load
}

# Fresh cluster on fresh volumes; sets NET to the compose network name for partition events.
start_cluster() {
  say "starting 3-node RF=${RF} cluster (fresh persistent volumes)"
  preflight_cluster
  OWN_CLUSTER=1
  # shellcheck disable=SC2086 # COMPOSE is a command line, split into its words on purpose
  cluster_fresh_up "$WORK/up.log" $COMPOSE
  wait_healthy || { cat "$WORK/up.log"; abort_run "cluster never converged"; }
  NET=$(docker inspect malachi-cluster-1 --format '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}')
  echo "cluster healthy; network: $NET"
}

# Ends a run that cannot go on, recording $1 as its failure. A drill that named its certification in
# CHAOS_CERTIFICATION goes through `finish`, so its result is still written (a nightly job then publishes that
# the run failed rather than nothing) and the images it built are removed; any other drill prints the node
# postmortem and keeps the evidence `finish` would have, and stops: a cluster that never converged says why in
# its logs.
abort_run() {
  fail "$1"
  [ -n "${CHAOS_CERTIFICATION:-}" ] && finish "$CHAOS_CERTIFICATION"
  node_postmortem
  capture_failed_cluster
  keep_evidence
  exit 1
}

# Each node's state (a node that restarts in a loop is up but never healthy) and the lines of its log that say
# what went wrong. Only for a cluster this run started: a run that stopped before (a refused preflight, an image
# that did not build) would print another cluster's logs as its own.
node_postmortem() {
  [ "$OWN_CLUSTER" = "1" ] || return 0
  say "postmortem: node state and logs (matching lines with their following context)"
  for c in malachi-cluster-1 malachi-cluster-2 malachi-cluster-3; do
    echo "--- $c: $(docker inspect "$c" --format '{{.State.Status}} health={{if .State.Health}}{{.State.Health.Status}}{{end}} restarts={{.RestartCount}} exit={{.State.ExitCode}}' 2>&1) ---"
    # -A 20, and it is the whole point of this line. An Erlang crash report puts the reason and
    # the stack trace on the lines AFTER the one that matches, and not one of those lines contains
    # error, warn, crash or terminating. Filtering line by line printed the first two lines of a
    # MatchError and swallowed the trace that says where it came from, which cost a diagnosis
    # round on a failure that then did not reproduce. The wider --tail is so a trace near the end
    # of the window is not cut off before grep ever sees it.
    docker logs --tail 200 "$c" 2>&1 | grep -iE -A 20 "error|warn|crash|terminat" | tail -80
  done
}

# Runs the checker/topology script inside the compose network (the cluster publishes no host
# ports); the acked file and the scripts dir are mounted in from the host.
checker_run() {
  $COMPOSE run --rm ${CHECKER_RUN_ARGS[@]+"${CHECKER_RUN_ARGS[@]}"} -v "$WORK:/chaos" -v "$PWD/scripts:/chaos_scripts" --entrypoint sh loadtest \
    -c "cd /app && mix run --no-start /chaos_scripts/chaos_checker.exs $*"
}

# The named volume mounted at /data in container $1, and the image it runs.
data_volume_of() { docker inspect "$1" --format '{{range .Mounts}}{{if eq .Destination "/data"}}{{.Name}}{{end}}{{end}}'; }
image_of() { docker inspect "$1" --format '{{.Config.Image}}'; }

# The acknowledged writes so far in this window: one line per ack in the checker's file, 0 before the first.
acked_count() { wc -l < "$WORK/acked.log" 2>/dev/null | tr -d ' '; }

# Requires the acked count to grow past $1: availability held through the step named $2. Polled for up to
# PROGRESS_TIMEOUT_S rather than read once, because a node reports healthy as soon as its HTTP listener
# answers, which can be before its broker serves: a single read right after `wait_healthy` catches that gap
# and calls it an outage. Availability measured this way is what the NorthGuard certification checks through
# every admin operation (transcript 581), and it is why no readiness endpoint stands in for it here.
#
# The result line ends in how long the step went without an ack it could see, counted from $3 (a $SECONDS
# value; the call itself when not given), and that wait in epoch seconds (`wait_start=`, `wait_end=`), which
# is what a drill lines up against the checker's own epoch stamps.
#
# The poll ends PROGRESS_TIMEOUT_S after the call by the clock, so time spent between polls (a slow
# `acked_count`) cannot stretch the wait past it; it also ends after that many seconds' worth of sleeps, so a
# stubbed `sleep` does not spin for PROGRESS_TIMEOUT_S of wall clock.
#
# A drill that defines `outage_snapshot` gets it run once per wait, in the background, when the wait has gone
# OUTAGE_SNAPSHOT_AFTER_S (25 by default, above the longest wait a passing outage was seen to take) without an
# ack: what the survivors say about a stalled outage while it lasts, written to $WORK/snapshots.log (kept by
# `keep_evidence`). The wait never waits for it, so its verdict and epochs are the same with or without it.
require_progress() {
  progress_mark="${3:-$SECONDS}"
  progress_start_epoch=$(($(date -u +%s) - (SECONDS - progress_mark)))
  progress_called=$SECONDS
  progress_snapshot=""
  waited=0
  while :; do
    now=$(acked_count)
    if [ "${now:-0}" -gt "$1" ]; then
      progress_elapsed=$((SECONDS - progress_mark))
      echo "acks kept flowing through $2 ($1 -> $now) after ${progress_elapsed}s" \
        "wait_start=$progress_start_epoch wait_end=$(date -u +%s)"
      return 0
    fi
    progress_elapsed=$((SECONDS - progress_mark))
    if [ -z "$progress_snapshot" ] && [ "$progress_elapsed" -ge "${OUTAGE_SNAPSHOT_AFTER_S:-25}" ] &&
      declare -F outage_snapshot >/dev/null; then
      progress_snapshot=1
      echo "no ack ${progress_elapsed}s into $2: snapshot of the survivors taken in the background (snapshots.log)"
      { echo "== $2, ${progress_elapsed}s without an ack, at_epoch=$(date -u +%s) =="; outage_snapshot "$2"; } \
        >>"$WORK/snapshots.log" 2>&1 &
      OUTAGE_SNAPSHOT_PIDS="${OUTAGE_SNAPSHOT_PIDS:-} $!"
    fi
    [ $((SECONDS - progress_called)) -ge "${PROGRESS_TIMEOUT_S:-60}" ] && break
    [ "$waited" -ge "${PROGRESS_TIMEOUT_S:-60}" ] && break
    sleep 2
    waited=$((waited + 2))
  done
  progress_elapsed=$((SECONDS - progress_mark))
  fail "no produce was acknowledged through $2 (stuck at ${now:-0}) after ${progress_elapsed}s wait_start=$progress_start_epoch wait_end=$(date -u +%s)"
  return 1
}

# Prints which build each node still up runs while compose service $1 (malachiN) is down, as
# `survivors: malachiA=NEW malachiB=OLD`, the label being the tag of the node's image (`NODE_IMAGES`) in
# capitals: whether an outage was served by two nodes of the build under test is what a drill's availability
# verdict is read by. Prints nothing for a drill that runs every node on one build (no `NODE_IMAGES`).
print_survivors() {
  [ ${#NODE_IMAGES[@]} -gt 0 ] || return 0
  survivors="survivors:"
  for n in 1 2 3; do
    [ "malachi$n" = "$1" ] && continue
    image="${NODE_IMAGES[$((n - 1))]:-}"
    survivors="$survivors malachi$n=$(printf '%s' "${image##*:}" | tr '[:lower:]' '[:upper:]')"
  done
  echo "$survivors"
}

# Saves container $1's log under $WORK/logs, numbered in order, with a line in index.txt naming the step $2.
# Recreating a container (`up -d` after its image or environment changed) deletes its log with it, and the log
# of the build being replaced is the only record of what that build did. `finish` keeps the directory on a
# failed run. A log that cannot be read is reported and is not itself a failure: the container may be gone.
LOG_SEQ=0
capture_logs() {
  mkdir -p "$WORK/logs"
  LOG_SEQ=$((LOG_SEQ + 1))
  seq=$(printf '%02d' "$LOG_SEQ")
  echo "$seq $1 $2" >> "$WORK/logs/index.txt"
  # The image the container ran, so a drill that runs two builds can tell which one wrote each log.
  echo "$seq $(image_of "$1" 2>/dev/null)" >> "$WORK/logs/images.txt"
  docker logs "$1" >"$WORK/logs/$seq-$1.log" 2>&1 || echo "could not read the log of $1"
}

# Saves the whole log of every node of a failed run. The postmortem prints only the end of each and the lines that
# look like errors, and what went wrong can be neither: a formation that stopped halfway shows in the first lines of
# a node that has restarted since. Only for a cluster this run started, as the postmortem.
capture_failed_cluster() {
  [ "$OWN_CLUSTER" = "1" ] || return 0
  for n in 1 2 3; do capture_logs "malachi-cluster-$n" "the run failed"; done
}

# Replaces compose service $1 (malachiN) with whatever the compose files now say for it, image and environment
# alike, and certifies the step named $2: the replaced container's log is kept, the cluster served while it was
# down, it is back to 3/3 healthy, and it serves again. Returns non-zero, after recording the failure, when any
# of that did not hold.
#
# The node is stopped first and only then recreated, so the outage is a window of its own that can be measured:
#   * acks grew from a count taken once the node had stopped, polled while it stays stopped: the other two, a
#     quorum, served without it. Measured across the recreate instead, an ack from before the stop or from
#     after the node came back would pass it, and a build that stops serving whenever one node is down with it;
#   * acks grew from a count taken once the node was back: the cluster still serves after the recreate;
#   * a produce through the replaced node alone was clean: the replaced node itself serves. Acks need only a
#     quorum and the checker stays on one host, so neither count above can see a node that answers its health
#     check and never serves.
# The log is read once the container has stopped, so it holds the whole life of the build being replaced. The
# outage is counted from the stop, not from the log read: the count and the clock are taken first, so the
# seconds spent reading the log are part of the outage measured, and how long the stop itself took is printed
# apart (`stopped in`). The node is brought back whatever the outage measure said: left down, it would take
# the next step's node below a quorum with it, and every check after the first failure would fail for that
# reason instead of its own.
roll_node() {
  stop_started=$SECONDS
  $COMPOSE stop "$1" >/dev/null 2>&1 || { fail "compose could not stop $1 ($2)"; return 1; }
  stopped_at=$SECONDS
  down=$(acked_count)
  echo "$1 stopped in $((stopped_at - stop_started))s ($2)"
  capture_logs "malachi-cluster-${1#malachi}" "$2"
  print_survivors "$1"
  served_while_down=1
  require_progress "${down:-0}" "$2, while $1 was down" "$stopped_at" && served_while_down=0
  $COMPOSE up -d "$1" >/dev/null 2>&1 || { fail "compose could not recreate $1 ($2)"; return 1; }
  wait_healthy || { fail "the cluster did not reconverge after $2"; return 1; }
  [ "$served_while_down" = 0 ] || return 1
  rejoined=$(acked_count)
  require_progress "${rejoined:-0}" "$2, after the node rejoined" || return 1
  if serves_through "$1"; then
    echo "$1 served a clean produce of its own after $2"
  else
    fail "$1 did not serve a clean produce of its own after $2"
    return 1
  fi
}

# The operator helpers of scripts/cluster_lib.sh on this cluster: node_task <node> <task>, node_eval <node>
# <expression>, node_atom <node>.
node_task() { cluster_node_task malachi-cluster "$@"; }
node_eval() { cluster_node_eval malachi-cluster "$@"; }
node_atom() { cluster_node_atom "$1"; }

# Polls command $1 (a function name and arguments) until its output is $2, up to $3 tries two seconds apart.
await_value() {
  want=$1
  tries=$2
  shift 2
  for _ in $(seq 1 "$tries"); do
    got=$("$@")
    [ "$got" = "$want" ] && return 0
    sleep 2
  done
  return 1
}

# Switches cluster flag $1 on through node 1. Returns 1 when it is refused, with the reason in FLAG_PROBLEM.
switch_flag_on() { FLAG_PROBLEM=$(cluster_enable_flag malachi-cluster "$1"); }

# Switches the producer_streams cluster flag on through node 1. A build of this tree serves the stream keys
# whatever the flag says (it is a retired no-op here); a release that predates that serves them only while
# the flag is on. Only the upgrade drill calls this, right after `start_cluster`, because its cluster starts
# on such an OLD release and the checker produces and reads on the stream keys: a cluster that refuses the
# flag ends the run there rather than certify nothing. Each node learns of the flag on its own next
# refresh; the checker waits for the node it asks to serve the keys before it starts.
enable_stream_keys() {
  switch_flag_on producer_streams || abort_run "$FLAG_PROBLEM"
  echo "the stream keys are on"
}

# Switches on the cluster flags that change how records are stored and replicated, through node 1, and then waits
# until every node sees them: verbatim_replication unless VERBATIM_REPLICATION=0, and batch_format when
# BATCH_FORMAT=1. Each node learns of a flag on its own next refresh, up to half a minute later, and until then it
# works as before: traffic that started earlier would certify a mix nobody can name. The result records which ones
# were on, in `details`; a drill that writes `details` of its own takes them from VERBATIM_MODE and BATCH_MODE, which
# stay null until every node was seen to have what they say. Returns 1 with the reason in FLAG_PROBLEM.
VERBATIM_REPLICATION="${VERBATIM_REPLICATION:-1}"
BATCH_FORMAT="${BATCH_FORMAT:-0}"
VERBATIM_MODE=null
BATCH_MODE=null
enable_storage_flags() {
  verbatim_wanted=$(flag_mode "$VERBATIM_REPLICATION") ||
    { FLAG_PROBLEM="VERBATIM_REPLICATION must be 0 or 1, got '$VERBATIM_REPLICATION'"; return 1; }
  batch_wanted=$(flag_mode "$BATCH_FORMAT") ||
    { FLAG_PROBLEM="BATCH_FORMAT must be 0 or 1, got '$BATCH_FORMAT'"; return 1; }
  storage_flags=""
  [ "$verbatim_wanted" = true ] && storage_flags="verbatim_replication"
  [ "$batch_wanted" = true ] && storage_flags="$storage_flags batch_format"
  # All of them first, then one wait: a node reads them in the same refresh.
  for flag in $storage_flags; do switch_flag_on "$flag" || return 1; done
  for flag in $storage_flags; do
    FLAG_PROBLEM=$(cluster_await_flag malachi-cluster "$flag") || return 1
    echo "$flag is on, and every node sees it"
  done
  VERBATIM_MODE=$verbatim_wanted BATCH_MODE=$batch_wanted
  CHAOS_DETAILS="{\"verbatim_replication\":$VERBATIM_MODE,\"batch_format\":$BATCH_MODE}"
  echo "storage flags: verbatim_replication=$VERBATIM_MODE batch_format=$BATCH_MODE"
}

# The JSON boolean of a 0 or 1 knob, or status 1 for anything else.
flag_mode() { case "$1" in 0) echo false ;; 1) echo true ;; *) return 1 ;; esac; }

# Re-sharding is lease-gated and the lease is elected, so an operator has to issue it on the node that
# currently holds it; refusing elsewhere with "try another node" is the task's documented behaviour.
# Walking the three nodes is what an operator does, and it keeps a drill from failing on an election
# that simply landed somewhere other than node 1.
reshard_on_lease_holder() {
  for idx in 1 2 3; do
    out=$(node_task "$idx" "malachi.reshard --to $1")
    status=$?
    if [ $status -eq 0 ]; then
      echo "reshard ran on node $idx (the lease holder)"
      return 0
    fi
    if ! echo "$out" | grep -q "does not hold the cluster lease"; then
      echo "$out" | sed 's/^/    /'
      return 1
    fi
  done
  echo "    no node accepted the reshard; none reported holding the lease"
  return 1
}

# The ring as the cluster records it, through node 1. The query is linearizable, so ra routes it to the
# leader wherever that is. Retried, because right after a restart the ring store may need a moment to elect
# before it can answer, and an unreadable store is not the same as a changed ring.
ring_show() {
  for _ in $(seq 1 20); do
    out=$(node_task 1 "malachi.ring --show")
    if echo "$out" | grep -q "durable ring: version"; then
      echo "$out"
      return 0
    fi
    sleep 3
  done
  echo "$out"
  return 1
}

# How many vnodes the recorded ring has, or nothing when it could not be read.
ring_vnode_count() {
  ring_show | sed -n 's/.*, \([0-9][0-9]*\) vnodes .*/\1/p' | head -1
}

# Where a node of a drill that runs on a real volume (MALACHI_DATA_ROOT=/data) keeps its segments.
DATA_DIR=/data/malachi_log

# The checker's copies mode (ChaosChecker.Copies) over the data volumes of the given containers, mounted
# read-only. --no-deps because a copy on a STOPPED node is a copy too, and `compose run` would otherwise start
# the node first. Args: attempts interval_ms [segment=<dir>] container... Exit status is the checker's: 0
# when every segment's copies hold the same records.
copies() {
  attempts=$1 interval_ms=$2
  shift 2
  filter=""
  case "${1:-}" in segment=*) filter="$1 " && shift ;; esac

  roots=""
  CHECKER_RUN_ARGS=(--no-deps)
  for c in "$@"; do
    node="malachi${c##*-}"
    CHECKER_RUN_ARGS+=(-v "$(data_volume_of "$c"):/copies/$node:ro")
    roots="$roots $node=/copies/$node/${DATA_DIR#/data/}"
  done

  checker_run "copies $CHAOS_HOSTS $CHAOS_TOPIC $attempts $interval_ms $filter${roots# }"
  copies_status=$?
  CHECKER_RUN_ARGS=()
  return "$copies_status"
}

# One md5 line per file of the node's data on volume $1, sorted by path, read through image $2 with the volume
# mounted read-only: the log directory and the control plane's (`ra`) beside it, since a build that refuses the
# data has to leave both as they were. Fails when there is no log directory, which is no node's volume; a node
# that never started `ra` has no control-plane directory, and that is left out rather than failed. The node that
# owns the volume must be stopped for the answer to mean anything.
volume_md5() {
  docker run --rm -v "$1:/data:ro" --entrypoint sh "$2" -c \
    "cd /data && test -d malachi_log && find malachi_log \$(test -d malachi_ra && echo malachi_ra) -type f -exec md5sum {} + | sort -k 2"
}

# Starts the acked-durability checker in the background for $1 seconds; sets CHECKER (pid). Its output goes to
# $WORK/checker-$2.log ($2 a label, `window` when not given), so a drill that opens several windows keeps each
# one's log apart instead of overwriting it; `close_window` reads the last one opened, and `keep_evidence`
# keeps them all.
start_checker() {
  say "starting acked-durability checker (${1}s window)"
  CHECKER_LOG="$WORK/checker-${2:-window}.log"
  checker_run "produce $CHAOS_HOSTS $CHAOS_TOPIC $1 /chaos/acked.log" >"$CHECKER_LOG" 2>&1 &
  CHECKER=$!
}

# Starts background multi-topic produce traffic for $1 seconds; sets TRAFFIC (pid). It takes CHECKER_RUN_ARGS too,
# so a drill that keeps a run from starting the nodes keeps this one from it as well.
start_traffic() {
  $COMPOSE run --rm ${CHECKER_RUN_ARGS[@]+"${CHECKER_RUN_ARGS[@]}"} loadtest \
    --host "$CHAOS_HOSTS" --scenario produce --connections 24 --batch 10 --topics 12 \
    --duration "$1" --warmup 5 --record-size 256 --json \
    >"$WORK/traffic.log" 2>&1 &
  TRAFFIC=$!
}

# Waits for the checker window (and background traffic if any) and requires at least one ack.
close_window() {
  say "waiting for the checker window to close"
  wait "$CHECKER" 2>/dev/null
  [ -n "${TRAFFIC:-}" ] && wait "$TRAFFIC" 2>/dev/null
  acked=$(wc -l < "$WORK/acked.log" 2>/dev/null | tr -d ' ')
  ACKED_WRITES="${acked:-0}"
  echo "checker acked $acked writes through the chaos (log tail:)"
  tail -3 "$CHECKER_LOG"
  [ "${acked:-0}" -gt 0 ] || fail "checker acked nothing: no availability at any point"
}

# Invariant: every acknowledged write is still readable.
verify_acked() {
  say "invariant: every acknowledged write survived"
  # Let the cluster reconverge FIRST. The invariant under test is that an acknowledged write survived,
  # not that it is visible within seconds of a rolling restart, and scanning a cluster that is still
  # coming back measures the second while claiming to measure the first: that is what made this drill
  # fail roughly one run in four with nothing wrong in the broker. Waiting cannot hide a real loss,
  # because re-replication only copies records that exist; nothing can invent one back. A cluster that
  # never converges is still reported, by check_convergence, which owns that invariant.
  wait_healthy || echo "cluster not fully healthy before the scan; verifying anyway"

  # VERIFY_ALLOW (allow=/chaos/<file>) names acknowledged values a seal declared lost, which no read can find.
  checker_run "verify $CHAOS_HOSTS $CHAOS_TOPIC /chaos/acked.log${VERIFY_ALLOW:+ $VERIFY_ALLOW}" >"$WORK/verify.log" 2>&1
  # The counts line comes before the verdict, so a fixed tail of 3 used to cut it off exactly when it
  # mattered most.
  grep -E "^(declared lost=|acked=|VERIFY|[0-9]+ values not visible|missing |first missing)" "$WORK/verify.log" | tail -7
  # The checker dumps the page trace and the segment map on any non-OK verdict. Printed separately
  # from the tail above so neither can push the verdict itself out of view, and only when there is
  # one: this is the evidence a rerun cannot recover, because by then the cluster has moved on.
  #
  # The SCAN SKIPPED line comes first because it is the finding, not the raw material: it separates a
  # scan that ran out of time (raise the budget) from a position that advanced past records the server
  # had not made visible (a different bug entirely), which the verdict alone could never distinguish.
  grep "^SCAN SKIPPED" "$WORK/verify.log" || true
  if grep -q "^PAGE " "$WORK/verify.log"; then
    echo "scan trace, one line per fetch:"
    grep "^PAGE " "$WORK/verify.log"
  fi
  if grep -q "^SEGMENT " "$WORK/verify.log"; then
    echo "segment map at the time of the failure:"
    grep "^SEGMENT " "$WORK/verify.log"
  fi
  if grep -q "VERIFY OK" "$WORK/verify.log"; then
    echo "durability invariant holds"
  elif grep -q "VERIFY INCONCLUSIVE" "$WORK/verify.log"; then
    # The checker could not finish reading the topic, so it never established whether anything is
    # missing. Still a failed run, since the invariant went unverified, but calling it lost data would
    # be an accusation the evidence does not support.
    fail "the durability invariant could not be verified (see verify output above); this is not evidence of data loss"
  elif grep -q "VERIFY FAILED: .* unreachable" "$WORK/verify.log"; then
    # Two full reads skipped the same block at the same page boundary. The values were acknowledged
    # and are not readable through the API, which is a failure in its own right and a different bug
    # from a lost write: the records may well be on disk, under a segment the scan cannot reach.
    # Checked before the generic branch so it is never reported as loss.
    fail "acknowledged writes are unreachable: the scan skipped over them (see the page trace above)"
  else
    fail "acked writes were lost (see verify output above)"
  fi
}

# Invariant: the cluster ends fully healthy, and its control plane converged. Three healthy nodes is not
# enough on its own: members whose Raft groups diverged answer health checks all the same (issue #188), so
# every group is compared across its members too.
check_convergence() {
  say "invariant: final convergence"
  if ! wait_healthy; then
    fail "cluster is not fully healthy at the end"
    return 1
  fi
  echo "3/3 healthy"
  check_control_plane all
}

# Runs the checker's control-plane mode from a VM short-named with the cluster's cookie, the only kind of
# VM a short-named cluster accepts a connection from, over the cluster's distribution (the certificates mounted,
# TLS on unless DIST_TLS=0). --no-deps: the cluster is already up, and a dependency check must not restart a node
# the drill stopped on purpose.
control_plane_run() { dist_checker_run chaoschk "" "control-plane $*"; }

# Runs the checker with the arguments $3 from a VM named $1 on the cluster's distribution, with $2 as extra flags of
# `elixir`. The scratch directory is mounted as `checker_run` does. Two VMs up at once need different names.
dist_checker_run() {
  $COMPOSE run --rm --no-deps -v "$WORK:/chaos" -v "$PWD/scripts:/chaos_scripts" -v "$MALACHI_DIST_DIR:/dist:ro" \
    -e MALACHI_COOKIE -e ELIXIR_ERL_OPTIONS="$MALACHI_DIST_ERL_OPTIONS" --entrypoint sh loadtest \
    -c "cd /app && elixir --sname $1 ${2:+$2 }--cookie \"\$MALACHI_COOKIE\" -S mix run --no-start /chaos_scripts/chaos_checker.exs $3"
}

# Invariant: every Raft group holds the same state on every member, compared at equal applied indexes
# (ChaosChecker.ControlPlane). $1 is the projection: `all`, a digest of each whole state, which means
# something only between members on one build, so it is refused while NODE_IMAGES says the nodes run
# different images; or `topics`, the part every build keeps, for a cluster caught mid-upgrade.
check_control_plane() {
  projection="$1"
  if [ "$projection" = all ] && [ ${#NODE_IMAGES[@]} -gt 0 ]; then
    images=$(printf '%s\n' "${NODE_IMAGES[@]}" | sort -u | wc -l | tr -d ' ')
    if [ "$images" != "1" ]; then
      fail "harness error: whole control-plane states are comparable on one image only, and the nodes run $images (${NODE_IMAGES[*]})"
      return 1
    fi
  fi

  control_plane_run "malachi@malachi1,malachi@malachi2,malachi@malachi3 --project $projection" \
    >"$WORK/control-plane.log" 2>&1
  grep "^CONTROL-PLANE" "$WORK/control-plane.log" | tail -12
  if grep -q "^CONTROL-PLANE OK" "$WORK/control-plane.log"; then
    echo "every control-plane group holds the same state on every member ($projection)"
    return 0
  elif grep -q "^CONTROL-PLANE DIVERGED" "$WORK/control-plane.log"; then
    fail "the control plane diverged: members hold different states at the same index (see the MISMATCH lines above)"
  elif grep -q "^CONTROL-PLANE UNSETTLED" "$WORK/control-plane.log"; then
    fail "the control plane never settled on every member (see the PENDING lines above)"
  else
    fail "the control-plane check did not run: $(tail -3 "$WORK/control-plane.log" | tr '\n' ' ')"
  fi
  return 1
}

# A short produce through the hosts in $1 only. Prints the load test's JSON summary and succeeds when it
# counted no error and no drop and moved records. --no-deps: the loadtest service depends on every node being
# healthy, and a node a drill holds down on purpose would otherwise be started again by this very check.
produce_through() {
  post=$($COMPOSE run --rm --no-deps loadtest \
          --host "$1" --scenario produce --connections 12 --batch 10 --topics 6 \
          --duration 3 --warmup 3 --record-size 256 --json 2>/dev/null | grep -E '^\{' | tail -1)
  echo "$post"
  post_errs=$(echo "$post" | jq -r '[.errors,.dropped]|add' 2>/dev/null)
  post_recs=$(echo "$post" | jq -r .records_per_s 2>/dev/null)
  [ "${post_errs:-1}" = "0" ] && [ "${post_recs:-0}" -gt 0 ]
}

# Retries a short produce through the hosts in $1 alone until one is clean, for up to PROGRESS_TIMEOUT_S of wall
# clock. A node that answers its health check can take a few more seconds to serve, and what a step certifies
# is that availability comes back, not that it is there on the first try. Measured with SECONDS rather than by
# counting the pauses, since each try is a load test run of several seconds itself.
serves_through() {
  deadline=$((SECONDS + ${PROGRESS_TIMEOUT_S:-60}))
  while :; do
    produce_through "$1" >/dev/null && return 0
    [ "$SECONDS" -ge "$deadline" ] && return 1
    sleep 2
  done
}

# Invariant: a clean produce+fetch passes after the chaos, through the hosts in $1 (default: all three).
# Retried like any other step (serves_through): what it certifies is that availability came back.
check_clean_produce() {
  say "invariant: clean produce+fetch after the chaos"
  if serves_through "${1:-$CHAOS_HOSTS}"; then
    POST_CHAOS_RECORDS_PER_S="$post_recs"
    echo "post-chaos produce clean: ${post_recs} rec/s, 0 errors/drops"
  else
    fail "post-chaos produce not clean: $post"
  fi
}

# A JSON array of the arguments, escaped by jq rather than by hand. Event and failure text is free
# form (it carries node names, paths and error strings), and one quote in any of it would produce a
# file no parser accepts, which is a poor way for a published result to fail.
# One array element per argument, whatever the argument contains. The previous form piped the
# arguments through `jq -R`, which reads a LINE at a time, so a failure message spanning two lines
# became two failures: the recorded result overstated how many things broke and split the sentence
# describing each. `--args` passes them as arguments rather than as text to be re-split.
json_array() {
  jq -n -c '$ARGS.positional' --args ${1+"$@"}
}

# When and from what, so a recorded run stands on its own. Same shape the two load generators write,
# so one renderer covers all three. The version is read from mix.exs the way the release workflow
# reads it; git is optional (a checkout is not guaranteed) and simply leaves the field empty.
chaos_meta() {
  ref="$(git rev-parse --short HEAD 2>/dev/null || true)"
  if [ -n "$ref" ] && [ -n "$(git status --porcelain 2>/dev/null)" ]; then ref="${ref}-dirty"; fi

  jq -n \
    --arg timestamp "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    --arg command "${CHAOS_COMMAND:-$0}" \
    --arg git_ref "$ref" \
    --arg git_ref_date "$(git show -s --format=%cI HEAD 2>/dev/null || true)" \
    --arg malachi_version "$(grep '@version' mix.exs | head -1 | sed -E 's/.*"([0-9]+\.[0-9]+\.[0-9]+)".*/\1/')" \
    --arg cpu "$(uname -m)" \
    --arg os "$(uname -s) $(uname -r)" \
    --argjson cores "$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo null)" \
    '{timestamp: $timestamp, command: $command, git_ref: $git_ref, git_ref_date: $git_ref_date,
      malachi_version: $malachi_version, hardware: {cpu: $cpu, cores: $cores, os: $os}}'
}

# The measured invariants, null where a harness does not run that check (the storage and config
# drills certify other things). null says not measured; 0 would say measured and empty.
chaos_invariants() {
  jq -n \
    --argjson acked "${ACKED_WRITES:-null}" \
    --argjson post "${POST_CHAOS_RECORDS_PER_S:-null}" \
    '{acked_writes: $acked, post_chaos_records_per_s: $post}'
}

# Writes the run as JSON when CHAOS_RESULT_FILE is set, and stays silent otherwise so an interactive
# drill behaves exactly as before.
write_result() {
  [ -n "${CHAOS_RESULT_FILE:-}" ] || return 0
  mkdir -p "$(dirname "$CHAOS_RESULT_FILE")"

  verdict=passed
  [ "$FAILED" != "0" ] && verdict=failed
  [ -n "${SKIPPED:-}" ] && verdict=skipped

  jq -n \
    --argjson meta "$(chaos_meta)" \
    --arg certification "$1" \
    --arg verdict "$verdict" \
    --argjson replication_factor "${RF:-null}" \
    --argjson events "$(json_array ${EVENTS[@]+"${EVENTS[@]}"})" \
    --argjson invariants "$(chaos_invariants)" \
    --argjson failures "$(json_array ${FAILURES[@]+"${FAILURES[@]}"})" \
    --arg evidence_dir "$EVIDENCE_KEPT" \
    --argjson details "${CHAOS_DETAILS:-null}" \
    --arg skip_reason "${SKIPPED:-}" \
    '{meta: $meta, certification: $certification, verdict: $verdict,
      replication_factor: $replication_factor, events: $events,
      invariants: $invariants, failures: $failures,
      evidence_dir: (if $evidence_dir == "" then null else $evidence_dir end),
      details: $details,
      skip_reason: (if $skip_reason == "" then null else $skip_reason end)}' > "$CHAOS_RESULT_FILE"

  echo "result written to $CHAOS_RESULT_FILE"
}

# Ends a run that has nothing to certify, $1 saying why, before it started anything: recorded as skipped,
# neither passed nor failed, and exit 0, so a scheduled job does not report a failure for a run that cannot
# be made yet. Only a drill that named its certification in CHAOS_CERTIFICATION can skip.
skip_run() {
  SKIPPED="$1"
  say "result"
  write_result "$CHAOS_CERTIFICATION"
  echo "$CHAOS_CERTIFICATION SKIPPED: $1"
  exit 0
}

# Copies what only the scratch dir holds out of it before the EXIT trap removes it: the logs `capture_logs`
# saved, of containers that no longer exist or are about to be removed, and each checker window's log. Never the rest of
# WORK: `dist` holds this run's cookie and certificates. A failed run names the evidence in its result
# (`EVIDENCE_KEPT`); a passing one kept with CHAOS_KEEP_EVIDENCE=always leaves it for the upload only, so the
# published record of a pass stays as it was.
keep_evidence() {
  if [ -d "$WORK/logs" ]; then
    EVIDENCE_SEQ=$((EVIDENCE_SEQ + 1))
    kept="$EVIDENCE_DIR/$(printf '%02d' "$EVIDENCE_SEQ")-node-logs"
    mkdir -p "$kept" && cp "$WORK/logs/"* "$kept/" && echo "saved container logs kept in $kept" &&
      { [ "$FAILED" = "0" ] || EVIDENCE_KEPT="$EVIDENCE_DIR"; }
  fi
  if compgen -G "$WORK/checker-*.log" >/dev/null; then
    EVIDENCE_SEQ=$((EVIDENCE_SEQ + 1))
    kept="$EVIDENCE_DIR/$(printf '%02d' "$EVIDENCE_SEQ")-checker-logs"
    mkdir -p "$kept" && cp "$WORK/"checker-*.log "$kept/" && echo "checker logs kept in $kept" &&
      { [ "$FAILED" = "0" ] || EVIDENCE_KEPT="$EVIDENCE_DIR"; }
  fi
  # A snapshot still being taken finishes first (each is bounded by its own timeouts), or its tail is lost.
  for pid in ${OUTAGE_SNAPSHOT_PIDS:-}; do wait "$pid" 2>/dev/null; done
  if [ -s "$WORK/snapshots.log" ]; then
    EVIDENCE_SEQ=$((EVIDENCE_SEQ + 1))
    kept="$EVIDENCE_DIR/$(printf '%02d' "$EVIDENCE_SEQ")-outage-snapshots"
    mkdir -p "$kept" && cp "$WORK/snapshots.log" "$kept/" && echo "outage snapshots kept in $kept" &&
      { [ "$FAILED" = "0" ] || EVIDENCE_KEPT="$EVIDENCE_DIR"; }
  fi
  return 0
}

# Prints the certification banner named $1 and exits 0/1 by the accumulated FAILED flag. On
# failure, dumps each node's recent logs first: `down` removes the containers, and losing the
# postmortem to the teardown cost a diagnosis round once.
# CHAOS_PASSED_MEANS replaces what a pass is said to mean, for a run that passes by finding a violation.
finish() {
  if [ "$FAILED" != "0" ]; then
    node_postmortem
    capture_failed_cluster
  fi
  if [ "$FAILED" != "0" ] || [ "${CHAOS_KEEP_EVIDENCE:-}" = always ]; then
    keep_evidence
  fi

  # Only a cluster this run started: a run that ends before `start_cluster` (an image that did not build)
  # shares the compose project with whatever other run may be up, and must leave it alone.
  [ "$OWN_CLUSTER" = "1" ] && $COMPOSE down >/dev/null 2>&1
  # After the containers are gone, since an image a container still uses cannot be removed.
  if [ ${#OWN_IMAGES[@]} -gt 0 ]; then
    docker image rm "${OWN_IMAGES[@]}" >/dev/null 2>&1 || echo "could not remove the images ${OWN_IMAGES[*]}"
  fi
  say "result"
  # Before the exit below, not after: a failed drill is exactly the run whose record is worth having.
  write_result "$1"
  if [ "$FAILED" != "0" ]; then
    echo "$1 FAILED (see FAIL lines above)"
    exit 1
  fi
  echo "$1 PASSED: ${CHAOS_PASSED_MEANS:-every invariant held through all events}"
}
