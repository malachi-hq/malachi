#!/usr/bin/env bash
# Batch format activation certification: the deploy the build / roll back the build operations of the NorthGuard
# certification pipeline (transcript 576-582) across the one change of this repository that ends rollback on disk,
# on the real 3-node RF=3 cluster, with the acked-durability checker and background traffic producing through it.
#
# Builds. READER is the last release that reads batch segments and has no flag for them (0.29.3). TREE is the working
# tree. NEXT is the working tree with test/support/upgrade_canary.patch applied, which stands for the release after it.
# BLIND is a release that cannot read a batch segment at all (0.25.0). Every node keeps its volume across every swap.
#
# Phase 1, activation: the cluster starts on READER, every node goes to TREE under READER's machine version pin, where
#   switching batch_format on must be refused; the pin is removed node by node; the flag without the acceptance of the
#   rollback floor must change nothing, and with it must raise every data directory to format 3; segments are then
#   written in batches.
# Phase 2, the build deployed and rolled back over batches: every node goes TREE -> NEXT under TREE's machine version
#   and back to TREE, under load.
# Phase 3, the rollbacks that must be refused: node 3 is started on BLIND and then on READER. Each must exit 78 with
#   the format marker's refusal, and leave the data directory byte for byte what it was. Then BLIND is started on node
#   3 with an empty volume, which has no marker to read: it must be refused by the cluster flag. That is a node whose
#   disk was replaced. A node that joins under a new name, malachi4, is started on each release too, also over an empty
#   volume: it is no member of the control plane, so it must fail to boot without ever becoming a member of the
#   cluster, and so without ever being given a segment.
#
# verbatim_replication stays off throughout, so the last refusal can only be over batch_format.
#
# Invariants: every write acknowledged in every phase is readable, again after the refused rollbacks; every Raft
# group holds the same state on every member at the end of each phase; availability holds through every node swap
# (`roll_node`); no process crashed on a build of this tree, and none of them left a fenced segment unsealed; a clean
# produce passes at the end.
#
# Knobs: READER_REF and BLIND_REF; PHASE1_WINDOW_S, PHASE2_WINDOW_S and PHASE3_WINDOW_S; UPGRADE_CANARY_PATCH.
#
# Usage: scripts/docker-format-chaos.sh
set -uo pipefail
cd "$(cd "$(dirname "$0")/.." && pwd)" || exit 1
export SRV_CPUSET="${SRV_CPUSET:-2,3,4,5,6,7}" LT_CPUSET="${LT_CPUSET:-0,1}"
export RF=3
export MALACHI_DATA_ROOT=/data
# Preallocation at the production default, as in the other drills. Segments of 8 MB, so the traffic seals batch
# segments within a phase and a swap meets sealed and active ones.
export MALACHI_SEGMENT_PREALLOC_BYTES="${MALACHI_SEGMENT_PREALLOC_BYTES:-67108864}"
export MALACHI_SEGMENT_MAX_BYTES="${MALACHI_SEGMENT_MAX_BYTES:-8388608}"
export MALACHI_LOG_VNODES=1
READER_REF="${READER_REF:-v0.29.3}"
BLIND_REF="${BLIND_REF:-v0.25.0}"
PHASE1_WINDOW_S="${PHASE1_WINDOW_S:-900}"
PHASE2_WINDOW_S="${PHASE2_WINDOW_S:-480}"
PHASE3_WINDOW_S="${PHASE3_WINDOW_S:-900}"
UPGRADE_CANARY_PATCH="${UPGRADE_CANARY_PATCH:-test/support/upgrade_canary.patch}"
# What the flag raises a data directory to (Malachi.Storage.FormatMarker).
ACTIVATED_FORMAT=3
PHASE_TOPIC_PREFIX=chaos_format
CHAOS_TOPIC=chaos_format_p1
CHAOS_CERTIFICATION="BATCH FORMAT ACTIVATION CERTIFICATION"
# malachi4 is started too, so the run's certificate names it: a node left out for its certificate would prove nothing.
CLUSTER_DIST_HOSTS="malachi1,malachi2,malachi3,malachi4"
source "$(dirname "$0")/chaos_lib.sh"
source "$(dirname "$0")/upgrade_lib.sh"
COMPOSE="$COMPOSE -f docker-compose.upgrade.yml -f docker-compose.joiner.yml"

READER_VERSION="" READER_PIN="" BLIND_VERSION="" TREE_PIN="" NEXT_VERSION="" SEGMENTS=""

record_details() {
  ACKED_WRITES=$ACKED_TOTAL
  CHAOS_DETAILS=$(jq -n -c \
    --arg reader_ref "$READER_REF" --arg reader_version "$READER_VERSION" --argjson reader_pin "${READER_PIN:-null}" \
    --arg blind_ref "$BLIND_REF" --arg blind_version "$BLIND_VERSION" \
    --argjson machine_version "${TREE_PIN:-null}" --argjson next_version "${NEXT_VERSION:-null}" \
    --argjson acked_writes_by_phase "$ACKED_BY_PHASE" --arg segments "$SEGMENTS" \
    '{reader_ref: $reader_ref, reader_version: $reader_version, reader_machine_version: $reader_pin,
      blind_ref: $blind_ref, blind_version: $blind_version, machine_version: $machine_version,
      next_machine_version: $next_version, acked_writes_by_phase: $acked_writes_by_phase,
      batch_segments: (if $segments == "" then null else $segments end),
      batch_format: true, verbatim_replication: false}')
}

# A release's tree, exported by git into directory $2. Through a file, as the upgrade drill does it.
export_release() {
  mkdir -p "$2"
  git archive -o "$2.tar" "$1^{commit}" && tar -x -f "$2.tar" -C "$2" ||
    abort_run "could not export $1; fetch the tags (fetch-depth: 0)"
}

prepare_builds() {
  export_release "$READER_REF" "$WORK/ctx-reader"
  export_release "$BLIND_REF" "$WORK/ctx-blind"
  mkdir -p "$WORK/ctx-tree" "$WORK/ctx-next"
  copy_working_tree "$WORK/ctx-tree"
  copy_working_tree "$WORK/ctx-next"
  apply_to "$WORK/ctx-next" "$UPGRADE_CANARY_PATCH" "upgrade canary" "NEXT"
  READER_VERSION=$(tree_version "$WORK/ctx-reader")
  READER_PIN=$(tree_pin "$WORK/ctx-reader")
  BLIND_VERSION=$(tree_version "$WORK/ctx-blind")
  TREE_PIN=$(tree_pin "$WORK/ctx-tree")
  NEXT_VERSION=$(tree_pin "$WORK/ctx-next")
  record_details
  [ -n "$READER_PIN" ] && [ -n "$TREE_PIN" ] && [ -n "$NEXT_VERSION" ] ||
    abort_run "cannot read the machine version of $READER_REF, the working tree or the canary tree"
  echo "READER is $READER_REF (machine version $READER_PIN), BLIND is $BLIND_REF, TREE is the working tree" \
    "(machine version $TREE_PIN), NEXT is the working tree with the canary (machine version $NEXT_VERSION)"
}

build_images_of_every_tree() {
  say "building the READER, TREE, NEXT and BLIND images"
  prefix="${COMPOSE_PROJECT_NAME:-$(basename "$PWD")}-format"
  READER_IMAGE="$prefix:reader" TREE_IMAGE="$prefix:tree" NEXT_IMAGE="$prefix:next" BLIND_IMAGE="$prefix:blind"
  # What the shared invariants call the release the cluster starts on, and the build that is only started to be refused.
  OLD_IMAGE=$READER_IMAGE CRASH_EXEMPT_IMAGE=$BLIND_IMAGE
  # Compose reads the joiner's override on every call, and it requires an image.
  export UPGRADE_IMAGE_4=$READER_IMAGE
  for n in 1 2 3; do place "$n" "$READER_IMAGE"; done
  build_tree_image "$READER_IMAGE" "$WORK/ctx-reader" READER
  build_tree_image "$TREE_IMAGE" "$WORK/ctx-tree" TREE
  build_tree_image "$NEXT_IMAGE" "$WORK/ctx-next" NEXT
  build_tree_image "$BLIND_IMAGE" "$WORK/ctx-blind" BLIND
  build_client_image
}

built_from_tree() { [ "$1" = "$TREE_IMAGE" ] || [ "$1" = "$NEXT_IMAGE" ]; }

flag_list() { node_task 1 "malachi.flag --list"; }
flag_state() { flag_list | sed -n 's/^batch_format[[:space:]]*\([a-z]*\)$/\1/p' | tail -1; }
sealed_batches() { flag_list | sed -n 's/^batch segments[[:space:]].* \([0-9][0-9]*\) sealed$/\1/p' | tail -1; }

refused_under_the_pin() {
  out=$(node_task 1 "malachi.flag enable batch_format --accept-floor $(cluster_flag_floor batch_format)")
  if grep -q "machine version $READER_PIN" <<<"$out"; then
    echo "batch_format is refused while the control plane is at machine version $READER_PIN"
  else
    fail "batch_format was not refused at machine version $READER_PIN: $(echo "$out" | tail -2 | tr '\n' ' ')"
  fi
}

unaccepted_changes_nothing() {
  out=$(node_task 1 "malachi.flag enable batch_format")
  grep -q "rollback floor, for good" <<<"$out" && echo "without the acceptance the flag prints what it ends" ||
    fail "enabling batch_format without the acceptance did not print the warning: $(echo "$out" | tail -2 | tr '\n' ' ')"
  state=$(flag_state)
  [ "$state" = off ] && echo "and stays off" || fail "batch_format is '$state' after an enable nobody accepted"
}

activate() {
  event "p1: switching batch_format on under traffic"
  switch_flag_on batch_format || { fail "$FLAG_PROBLEM"; return 1; }
  FLAG_PROBLEM=$(cluster_await_flag malachi-cluster batch_format) || { fail "$FLAG_PROBLEM"; return 1; }
  for n in 1 2 3; do
    await_value "$ACTIVATED_FORMAT" 5 marker_format "$n" &&
      echo "node $n's data directory is at format $ACTIVATED_FORMAT" ||
      fail "node $n's data directory did not reach format $ACTIVATED_FORMAT (at '$(marker_format "$n")')"
  done
  if await_value_positive sealed_batches; then
    echo "$(sealed_batches) batch segments sealed"
  else
    fail "no batch segment was sealed after the flag was switched on"
  fi
}

# Every acknowledged write of every phase so far, read again: a phase's own check ran before what came after it.
verify_every_phase() {
  for acked_file in "$WORK"/acked-p*.log; do
    [ -e "$acked_file" ] || continue
    CHAOS_TOPIC="${PHASE_TOPIC_PREFIX}_$(basename "$acked_file" .log | sed 's/^acked-//')"
    # Removed first: the checker's container wrote it as root, so it can be replaced here and not written over.
    if rm -f "$WORK/acked.log" && cp "$acked_file" "$WORK/acked.log"; then
      verify_acked
    else
      fail "the writes of $(basename "$acked_file" .log) could not be read again: their list was not put in place"
    fi
  done
}

# Copies volume $1 over volume $2, emptied first, through image $3.
copy_volume() {
  docker run --rm -v "$1:/from:ro" -v "$2:/to" --entrypoint sh "$3" -c \
    'find /to -mindepth 1 -delete && cp -a /from/. /to/'
}

refused_rollbacks() {
  event "p3: node 3 started on $BLIND_REF and then on $READER_REF over batches must refuse its data directory"
  take_node3_down "p3 TREE node 3 before the refused rollbacks" "the rollbacks" "$TREE_IMAGE"
  for build in BLIND READER; do
    image="${build}_IMAGE"
    refused_start "${!image}" "$build" "format $ACTIVATED_FORMAT directory" "format marker's refusal" \
      "the format marker .* records format $ACTIVATED_FORMAT"
    node3_data_unchanged "the rollback to $build" "$TREE_IMAGE"
  done
  others_serve_without_node3 "the refused rollbacks of node 3"

  event "p3: node 3 started on $BLIND_REF over an empty volume must be refused by the cluster flag"
  kept="$node3_volume-kept"
  copy_volume "$node3_volume" "$kept" "$TREE_IMAGE" || abort_run "could not keep node 3's data aside"
  docker run --rm -v "$node3_volume:/data" --entrypoint sh "$TREE_IMAGE" -c 'find /data -mindepth 1 -delete' ||
    abort_run "could not empty node 3's volume"
  refused_start "$BLIND_IMAGE" BLIND "cluster with batch_format on" "cluster flag's refusal" \
    "the cluster has enabled batch_format" after-serving
  copy_volume "$kept" "$node3_volume" "$TREE_IMAGE" || abort_run "could not put node 3's data back"
  docker volume rm "$kept" >/dev/null 2>&1

  export UPGRADE_RESTART_3=on-failure
  swap 3 "$TREE_IMAGE" "p3: node 3 back on TREE"
}

# The nodes node 1 counts as members of the cluster, in any state, as an Elixir list.
known_members() {
  node_eval 1 "for({{_name, member}, _state} <- :rpc.call($(node_atom 1), Malachi.Cluster.MembershipServer, :view, [Malachi.LogMembership]).members, do: member) |> Enum.sort() |> IO.inspect()" | tail -1
}

# Starts malachi4 on image $1, the build called $2, over an empty volume, and requires it to exit on the durable ring it
# cannot read without node 1 ever having counted it. The log goes beside the others but not among them (`.txt`): a
# boot that ends in an exception is what is asked for here, not a crash to report.
refused_joiner() {
  export UPGRADE_IMAGE_4=$1
  acks_before=$(acked_count)
  $COMPOSE up -d malachi4 >/dev/null 2>&1 || fail "compose could not start node 4 on $2"
  joiner=""
  # Three minutes to the refusal: ra gives each of the six stores it starts first 20 s to form a cluster it cannot
  # form, and the ring then has its own 60 s.
  for _ in $(seq 1 150); do
    joiner=$(docker inspect malachi-cluster-4 --format '{{.State.Status}} {{.State.ExitCode}} {{if .State.Health}}{{.State.Health.Status}}{{end}}')
    case "$joiner" in *" healthy" | "exited "*) break ;; esac
    sleep 2
  done
  mkdir -p "$WORK/logs"
  docker logs malachi-cluster-4 >"$WORK/logs/joiner-$2.txt" 2>&1
  joiner_volume=$(data_volume_of malachi-cluster-4)
  $COMPOSE rm -sf malachi4 >/dev/null 2>&1
  docker volume rm "$joiner_volume" >/dev/null 2>&1

  case "$joiner" in
    "exited 0 "* | *" healthy") fail "node 4 on $2 was not refused (last state: $joiner)" ;;
    "exited "*)
      if grep -q "The durable ring could not be read" "$WORK/logs/joiner-$2.txt"; then
        echo "node 4 on $2 could not join: it stopped at boot, unable to read the durable ring"
      else
        fail "node 4 on $2 stopped for another reason than the durable ring: $(tail -2 "$WORK/logs/joiner-$2.txt" | tr '\n' ' ')"
      fi ;;
    *) fail "node 4 on $2 neither served nor stopped (last state: $joiner)" ;;
  esac
  members=$(known_members)
  [ "$members" = "[:malachi@malachi1, :malachi@malachi2, :malachi@malachi3]" ] &&
    echo "and the cluster never counted it as a member" ||
    fail "node 1 does not count exactly the three nodes after node 4 on $2: $members"
  require_progress "$acks_before" "node 4 on $2 trying to join"
}

preflight_cluster
prepare_builds
build_images_of_every_tree

export UPGRADE_RESTART_3=on-failure
export MALACHI_RA_MACHINE_VERSION="$READER_PIN"
start_cluster
# READER serves the stream keys, which the checker and the traffic speak, only while this flag is on.
enable_stream_keys

say "phase 1: activation"
begin_phase 1 "$PHASE1_WINDOW_S"
event "p1: rolling every node from $READER_REF to this tree (pin $READER_PIN)"
for n in 3 2 1; do swap "$n" "$TREE_IMAGE" "p1: node $n to TREE"; done
refused_under_the_pin
event "p1: finalizing: the pin removed node by node"
export MALACHI_RA_MACHINE_VERSION=
for n in 3 2 1; do roll_node "malachi$n" "p1: node $n without the pin"; done
if await_value "$TREE_PIN" 30 effective_version 1; then
  echo "the control plane moved to machine version $TREE_PIN"
else
  fail "the control plane did not move to machine version $TREE_PIN (at '$(effective_version 1)')"
fi
unaccepted_changes_nothing
activate
end_phase

say "phase 2: the next build and back, over batches"
begin_phase 2 "$PHASE2_WINDOW_S"
event "p2: rolling every node from this tree to the next build (pin $TREE_PIN)"
export MALACHI_RA_MACHINE_VERSION="$TREE_PIN"
for n in 3 2 1; do swap "$n" "$NEXT_IMAGE" "p2: node $n to NEXT"; done
event "p2: rolling every node back to this tree"
for n in 3 2 1; do swap "$n" "$TREE_IMAGE" "p2: node $n back to TREE"; done
end_phase

say "phase 3: the rollbacks that must be refused"
begin_phase 3 "$PHASE3_WINDOW_S"
refused_rollbacks
event "p3: a new node, malachi4, started on $BLIND_REF and then on $READER_REF must not get into the cluster"
refused_joiner "$BLIND_IMAGE" BLIND
refused_joiner "$READER_IMAGE" READER
end_phase

say "every write of every phase, after the refused rollbacks"
verify_every_phase
SEGMENTS=$(flag_list | sed -n 's/^batch segments[[:space:]]*//p' | tail -1)

check_no_crash
check_no_orphaned_fence
check_clean_produce
record_details
finish "$CHAOS_CERTIFICATION"
