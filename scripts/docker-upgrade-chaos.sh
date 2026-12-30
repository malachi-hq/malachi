#!/usr/bin/env bash
# Rolling-upgrade certification: the deploy the build / roll back the build operations of the NorthGuard
# certification pipeline (transcript 576-582), on the real 3-node RF=3 cluster, with the acked-durability
# checker and background traffic producing through every step (issue #196).
#
# Two images. OLD is a release, built from its own tree (git archive of OLD_REF; by default the newest release
# whose code differs from this tree's, see resolve_old_ref), and one that serves the stream keys, which the
# checker and the traffic speak and nothing else. While no release serves them yet, the default OLD is the
# working tree itself, and the newest release takes a phase of its own (phase 0 below) that carries the data
# it wrote over to the working tree, a third image, DATA. NEW is the working tree with
# test/support/upgrade_canary.patch applied, so it has what no release has yet: a capability and a cluster
# flag (upgrade_canary), a metadata command at the next machine version ({:canary_note, topic, note} at NEW's
# @code_version, read from the patched tree), a
# replication cast older builds do not know, and a data format (4) its flag raises the marker to. Every node
# keeps its volume across every swap.
#
# Phase 0, only while OLD is the working tree: the data of the newest release, carried over. The cluster starts
#   on DATA under DATA's machine version pin, and DATA's own checker (its tree's scripts/chaos_checker.exs, on
#   the keys DATA speaks) writes for PHASE0_WINDOW_S seconds. Then every node goes DATA -> OLD with no traffic
#   (no client speaks both sets of keys), the pin moves to OLD's version node by node, the control plane must
#   follow it, and this tree's checker must read, on the stream keys, every write DATA acknowledged, with every
#   Raft group holding the same state on every member: the log replay and the data directories the release
#   left behind, which is what an upgrade from it has to keep.
# Phase 1, roll forward under the machine version pin (MALACHI_RA_MACHINE_VERSION = OLD's version):
#   each node goes OLD -> NEW. With node 3 on NEW and nodes 1 and 2 on OLD, the drill certifies that the
#   flag is refused naming the OLD nodes (#193), that the canary command is refused (#188) and leaves the
#   topic metadata identical on all three replicas and out of node 3's own cache, and that an OLD node
#   counted the unknown cast instead of crashing (#187). With all three on NEW, and when OLD can bring its
#   vnode members back after a restart (choose_control_plane), the metadata ring is split from 4 vnodes to 5,
#   so that phase 2 has to bring up a vnode created by a split on the OLD build (#242).
# Phase 2, roll back before the flip: every node goes back to OLD, still under load. This must succeed.
# Phase 3, roll forward, finalize, flip, and a rollback that must be refused: every node goes to NEW under
#   the pin, then the pin is removed node by node, which moves the control plane to NEW's version, where the
#   canary command applies. The flag is switched on, which raises every data directory to format 4, and then
#   verbatim_replication, off until here because an OLD node may not know the frames it sends. Node 3 is
#   then started on OLD: it must exit 78 with the format marker's refusal (#189), its data directory (segment
#   files and control-plane state) must be byte for byte what it was, and the other two must keep serving.
#   Node 3 then goes back to NEW.
#
# Invariants: every write acknowledged in each phase is readable (one checker window and one topic per
# phase), every Raft group holds the same state on every member at the end of each phase, availability holds
# through every node swap (`roll_node`), no process crashed except an OLD one in a way that release is known to
# (check_no_crash, OLD_KNOWN_CRASHES), no build of this tree left a fenced segment unsealed
# (check_no_orphaned_fence), and a clean produce passes at the end.
#
# Knobs: OLD_REF (a release at 0.14.2 or later, 0.16.1 for a sharded run, which no release is before the first
# with the fix for #136, and one that serves the stream keys); OLD_PATCH and NEW_PATCH, an extra
# patch applied to either tree, for the fails-before runs (a run with either is recorded as such in the
# result); PHASE0_WINDOW_S, PHASE1_WINDOW_S, PHASE2_WINDOW_S and PHASE3_WINDOW_S; UPGRADE_CANARY_PATCH, the canary patch (a
# test seam).
#
# Usage: scripts/docker-upgrade-chaos.sh
set -uo pipefail
# The data format the canary flag raises a directory to (test/support/upgrade_canary.patch): one past the
# newest format a release reads, so the OLD build refuses the directory whatever release it is.
CANARY_FORMAT=4
cd "$(cd "$(dirname "$0")/.." && pwd)" || exit 1
export SRV_CPUSET="${SRV_CPUSET:-2,3,4,5,6,7}" LT_CPUSET="${LT_CPUSET:-0,1}"
export RF=3
export MALACHI_DATA_ROOT=/data
# Segment preallocation at the production default, as in the other drills: a restart must meet the tail of
# zeros a real deployment leaves behind.
export MALACHI_SEGMENT_PREALLOC_BYTES="${MALACHI_SEGMENT_PREALLOC_BYTES:-67108864}"
# The control plane's shape is chosen once OLD is known (choose_control_plane): sharded, and split in phase 1,
# when OLD can bring its vnode members back after a restart; unsharded otherwise.
export MALACHI_LOG_VNODES=1
SPLIT_TO=""
VNODE_RULE=""
PHASE0_WINDOW_S="${PHASE0_WINDOW_S:-120}"
PHASE1_WINDOW_S="${PHASE1_WINDOW_S:-480}"
PHASE2_WINDOW_S="${PHASE2_WINDOW_S:-360}"
PHASE3_WINDOW_S="${PHASE3_WINDOW_S:-900}"
UPGRADE_CANARY_PATCH="${UPGRADE_CANARY_PATCH:-test/support/upgrade_canary.patch}"
OLD_PATCH="${OLD_PATCH:-}"
NEW_PATCH="${NEW_PATCH:-}"
# The oldest release this drill can take as OLD, one per shape of the control plane (choose_control_plane).
# Unsharded: the first release with every gate the canary exercises (capabilities and cluster flags, the machine
# version pin, the format marker) and every control-plane group NEW starts, the storage policy store included:
# a NEW node starts that group, and on an OLD without it the group is never running on the OLD nodes, so the
# mixed cluster's control plane could never compare equal. Sharded: the first that brings up a vnode created
# by a split on a node that did not boot with it (#242), which a sharded phase 2 needs.
OLD_FLOOR_UNSHARDED=0.14.2
OLD_FLOOR_SHARDED=0.16.1
CHAOS_TOPIC=chaos_upgrade_p1
# Named before the library is sourced, so a run it has to abort (a cluster that never converges) still ends in
# `finish`: the result is written and the images this run built are removed.
CHAOS_CERTIFICATION="UPGRADE AND ROLLBACK CERTIFICATION"
source "$(dirname "$0")/chaos_lib.sh"
source "$(dirname "$0")/upgrade_lib.sh"
COMPOSE="$COMPOSE -f docker-compose.upgrade.yml"

# A run that cannot start is still recorded, as failed, so the nightly job publishes that it did not certify
# anything rather than nothing at all. Exit 2 tells a mistake in how the drill was called from a failed run.
usage_error() {
  echo "usage error: $1"
  fail "usage error: $1"
  write_result "$CHAOS_CERTIFICATION"
  exit 2
}

# Whether version $1 is at least $2, both X.Y.Z.
version_at_least() {
  awk -v a="$1" -v b="$2" 'BEGIN {
    split(a, x, "."); split(b, y, ".")
    for (i = 1; i <= 3; i++) { if (x[i] + 0 > y[i] + 0) exit 0; if (x[i] + 0 < y[i] + 0) exit 1 }
    exit 0
  }'
}

# --- the two images ---

# OLD is the release an operator would be upgrading from. A merge that changes no code (docs, tests, CI) publishes
# no release, but one right after a release leaves main's code equal to the newest tag's, and rolling from it would
# certify a release against itself. So: when the working tree's code (lib, config, mix.lock) is the newest release's, OLD is the
# newest release whose code differs; when it differs from the newest, as on a branch ahead of the last
# release, OLD is the newest release.
# Whether this tree's code is exactly release $1's: lib, config and mix.lock. A file under lib or config that
# git does not track yet is code too, since the NEW image is built with it.
same_code_as() {
  git diff --quiet "$1" -- lib config mix.lock && [ -z "$(git ls-files --others --exclude-standard -- lib config)" ]
}

# Whether release $1 serves the stream keys, which the checker speaks and nothing else: the last of them it
# reads with, fetch_range, answered by its wire protocol (an older tree may name the keys, or gate them
# behind their flag, and answer none). Its number changed in 0.30.0; the checker asks a node of an older release
# on the number that one knows.
serves_stream_keys() { git show "$1:lib/malachi/tcp_protocol.ex" 2>/dev/null | grep -q 'api_key == Wire.fetch_range_key()'; }

resolve_old_ref() {
  if [ -n "${OLD_REF:-}" ]; then
    OLD_RULE="given as OLD_REF"
  else
    newest=$(git describe --tags --abbrev=0 --match 'v*' 2>/dev/null)
    [ -n "$newest" ] ||
      usage_error "no release tag is reachable from HEAD; fetch the tags (fetch-depth: 0) or set OLD_REF"
    if same_code_as "$newest"; then
      # Back through the releases until one whose code differs: a release may change only the docs (every
      # merge was released once, and a release branch may hold nothing but docs), and the one before it holds
      # this very code.
      OLD_REF=""
      for tag in $(git tag --list 'v*' --merged "$newest" --sort=-v:refname); do
        same_code_as "$tag" || { OLD_REF=$tag; break; }
      done
      [ -n "$OLD_REF" ] ||
        usage_error "this tree is release $newest and no older release with different code is reachable; set OLD_REF"
      OLD_RULE="the newest release whose code differs from this tree, which is release $newest's"
    else
      OLD_REF=$newest
      OLD_RULE="the newest release, whose code this tree changes"
    fi
  fi
  OLD_SHA=$(git rev-parse --verify -q "$OLD_REF^{commit}") ||
    usage_error "OLD_REF=$OLD_REF names no commit here; fetch the tags (fetch-depth: 0)"
  # From here on a run that stops early still records which release it was rolling from.
  record_details
  # A release that predates the stream keys cannot be rolled from under traffic: the checker this tree runs
  # against it speaks no other keys, and no client speaks both. Releases are cut in order, so when the release
  # chosen above predates them every older one does too. The roll is then certified from the working tree, and
  # that release's data in phase 0.
  if ! serves_stream_keys "$OLD_REF"; then
    [ "$OLD_RULE" = "given as OLD_REF" ] &&
      usage_error "OLD_REF=$OLD_REF predates the stream keys, which the checker speaks; pick a release that serves them"
    DATA_REF=$OLD_REF
    DATA_SHA=$OLD_SHA
    DATA_RULE=$OLD_RULE
    OLD_FROM_TREE=1
    OLD_REF="working tree"
    OLD_SHA=$(git rev-parse HEAD)
    OLD_RULE="the working tree: $DATA_REF, $DATA_RULE, predates the stream keys, so its data is carried over in phase 0"
    record_details
  fi
}

prepare_contexts() {
  OLD_CTX="$WORK/ctx-old"
  NEW_CTX="$WORK/ctx-new"
  mkdir -p "$OLD_CTX" "$NEW_CTX"

  # Through a file, not a pipe: bsdtar (macOS) stops reading at the end-of-archive marker, and `git archive`
  # may still have its last padding to write, which then dies of SIGPIPE (exit 141, nothing on stderr) and,
  # under pipefail, failed the export now and then on a loaded host.
  if [ -n "$OLD_FROM_TREE" ]; then
    copy_working_tree "$OLD_CTX"
    DATA_CTX="$WORK/ctx-data"
    mkdir -p "$DATA_CTX"
    git archive -o "$WORK/data.tar" "$DATA_SHA" && tar -x -f "$WORK/data.tar" -C "$DATA_CTX" ||
      usage_error "could not export $DATA_REF"
    DATA_VERSION=$(tree_version "$DATA_CTX")
    DATA_PIN=$(tree_pin "$DATA_CTX")
    [ -n "$DATA_PIN" ] || usage_error "cannot read the machine version of $DATA_REF"
  else
    git archive -o "$WORK/old.tar" "$OLD_SHA" && tar -x -f "$WORK/old.tar" -C "$OLD_CTX" ||
      usage_error "could not export $OLD_REF"
  fi
  OLD_VERSION=$(tree_version "$OLD_CTX")
  OLD_PIN=$(tree_pin "$OLD_CTX")
  [ -n "$OLD_PIN" ] || usage_error "cannot read the machine version of $OLD_REF"
  choose_control_plane
  record_details
  # The oldest build the cluster runs is held to the floors: DATA when there is one, since the cluster starts on
  # it, and OLD otherwise.
  floor_ref=$OLD_REF floor_version=$OLD_VERSION
  [ -n "$OLD_FROM_TREE" ] && floor_ref=$DATA_REF floor_version=$DATA_VERSION
  if [ -n "$SPLIT_TO" ]; then
    version_at_least "$floor_version" "$OLD_FLOOR_SHARDED" ||
      usage_error "OLD_REF=$floor_ref is release $floor_version; a sharded run needs $OLD_FLOOR_SHARDED or later, the first release that brings up a vnode created by a split (#242)"
  else
    version_at_least "$floor_version" "$OLD_FLOOR_UNSHARDED" ||
      usage_error "OLD_REF=$floor_ref is release $floor_version; an unsharded run needs $OLD_FLOOR_UNSHARDED or later, the first release with every gate the canary exercises and every control-plane group NEW starts"
  fi

  copy_working_tree "$NEW_CTX"

  apply_to "$NEW_CTX" "$UPGRADE_CANARY_PATCH" "upgrade canary" "NEW"
  # The machine version the canary command is introduced at, which the control plane reaches once the pin
  # is removed: read from NEW's own tree, as OLD_PIN is from OLD's, so a release that raises the version
  # needs only the patch to follow it.
  NEW_VERSION=$(sed -n 's/^  @code_version \([0-9][0-9]*\)$/\1/p' "$NEW_CTX/lib/malachi/cluster/machine_version.ex")
  [ -n "$NEW_VERSION" ] || usage_error "cannot read the machine version of the canary tree"
  [ -n "$NEW_PATCH" ] && apply_to "$NEW_CTX" "$NEW_PATCH" "NEW_PATCH" "NEW"
  [ -n "$OLD_PATCH" ] && apply_to "$OLD_CTX" "$OLD_PATCH" "OLD_PATCH" "OLD"
  [ -n "$OLD_FROM_TREE" ] &&
    echo "DATA is $DATA_REF (release $DATA_VERSION, machine version $DATA_PIN: $DATA_RULE), carried over in phase 0"
  echo "OLD is $OLD_REF (release $OLD_VERSION, machine version $OLD_PIN: $OLD_RULE); NEW is the working tree with the canary"
}

build_upgrade_images() {
  say "building the OLD and NEW images"
  prefix="${COMPOSE_PROJECT_NAME:-$(basename "$PWD")}-upgrade"
  OLD_IMAGE="$prefix:old"
  NEW_IMAGE="$prefix:new"
  [ -n "$OLD_FROM_TREE" ] && DATA_IMAGE="$prefix:data"
  # Every node starts on DATA when there is one, on OLD otherwise. Set before any compose command, because the
  # override requires an image for every node and compose reads the whole file whatever service a command names.
  for n in 1 2 3; do place "$n" "${DATA_IMAGE:-$OLD_IMAGE}"; done
  OWN_IMAGES=()
  [ -n "$OLD_FROM_TREE" ] && build_tree_image "$DATA_IMAGE" "$DATA_CTX" DATA
  build_tree_image "$OLD_IMAGE" "$OLD_CTX" OLD
  build_tree_image "$NEW_IMAGE" "$NEW_CTX" NEW
  build_client_image
}

# A node that comes back must restart its own members of the metadata vnodes: ra does not, and releases
# before the fix for #136 have nothing that does, so a rolling restart of a sharded cluster on one of them
# loses each vnode's quorum at its second node. Phase 2 restarts every node on OLD, so a sharded run needs an
# OLD that has the fix: then the cluster runs four vnodes and phase 1 splits the ring to five, which makes
# phase 2 bring up a vnode a split created (#242) on OLD. On an older OLD the cluster runs unsharded and
# nothing is split. Chosen from OLD's own tree, printed and recorded.
choose_control_plane() {
  if grep -q "def resume_local_vnodes" "$OLD_CTX/lib/malachi/application.ex" 2>/dev/null; then
    export MALACHI_LOG_VNODES=4
    SPLIT_TO=5
    VNODE_RULE="sharded: $OLD_REF resumes its vnode members after a restart"
  else
    export MALACHI_LOG_VNODES=1
    SPLIT_TO=""
    VNODE_RULE="unsharded, no split: $OLD_REF does not resume its vnode members after a restart (#136)"
  fi
  echo "control plane: $MALACHI_LOG_VNODES vnodes ($VNODE_RULE)"
}

# Swaps node $1 to image $2 with no traffic to measure, as phase 0 does: the cluster must reconverge, and
# nothing more is asked of the swap. Its log is kept, as `roll_node` keeps it.
swap_quiet() {
  place "$1" "$2"
  $COMPOSE stop "malachi$1" >/dev/null 2>&1 || { fail "compose could not stop malachi$1 ($3)"; return 1; }
  capture_logs "malachi-cluster-$1" "$3"
  $COMPOSE up -d "malachi$1" >/dev/null 2>&1 || { fail "compose could not recreate malachi$1 ($3)"; return 1; }
  wait_healthy || fail "the cluster did not reconverge after $3"
}

# DATA's own checker, from DATA's tree and on DATA's image, on the cluster's network: a client of the keys
# DATA serves, which this tree's checker does not speak.
data_checker_run() {
  network=$(docker inspect -f '{{range $name, $_ := .NetworkSettings.Networks}}{{$name}}{{end}}' malachi-cluster-1)
  docker run --rm --network "$network" --cpuset-cpus "$LT_CPUSET" -v "$WORK:/chaos" -v "$DATA_CTX/scripts:/chaos_scripts" \
    --entrypoint sh "$DATA_IMAGE" -c "cd /app && mix run --no-start /chaos_scripts/chaos_checker.exs $*"
}

# Phase 0 (see the header): DATA writes, every node moves to OLD, the control plane to OLD's machine version,
# and this tree's checker reads back everything DATA acknowledged.
carry_data_over() {
  say "phase 0: the data of $DATA_REF, carried over to the working tree"
  PHASE=0
  PHASE_WINDOW_S=$PHASE0_WINDOW_S
  PHASE_STARTED=$(date +%s)
  CHAOS_TOPIC="chaos_upgrade_p0"
  rm -f "$WORK/acked.log"
  event "p0: $DATA_REF's own checker writing for ${PHASE0_WINDOW_S}s"
  data_checker_run "produce $CHAOS_HOSTS $CHAOS_TOPIC $PHASE0_WINDOW_S /chaos/acked.log" >"$WORK/checker-p0.log" 2>&1 ||
    { tail -5 "$WORK/checker-p0.log"; fail "$DATA_REF's checker did not run"; }
  ACKED_WRITES=$(acked_count)
  [ "${ACKED_WRITES:-0}" -gt 0 ] || fail "$DATA_REF's checker acked nothing"
  echo "$DATA_REF's checker acked $ACKED_WRITES writes"

  event "p0: every node from $DATA_REF to the working tree (pin $DATA_PIN), with no traffic"
  for n in 3 2 1; do swap_quiet "$n" "$OLD_IMAGE" "p0: node $n to the working tree"; done
  event "p0: the pin moved to $OLD_PIN node by node"
  export MALACHI_RA_MACHINE_VERSION="$OLD_PIN"
  for n in 3 2 1; do swap_quiet "$n" "$OLD_IMAGE" "p0: node $n at the pin $OLD_PIN"; done
  if await_value "$OLD_PIN" 30 effective_version 1; then
    echo "the control plane moved from machine version $DATA_PIN to $OLD_PIN"
  else
    fail "the control plane did not move to machine version $OLD_PIN (at '$(effective_version 1)')"
  fi

  ACKED_TOTAL=$((ACKED_TOTAL + ACKED_WRITES))
  ACKED_BY_PHASE=$(echo "$ACKED_BY_PHASE" | jq -c --argjson n "$ACKED_WRITES" '.phase0 = $n')
  verify_acked
  check_convergence
}

# --- phases ---

# What is known about OLD so far; `record_details` writes whatever is set, so each starts empty.
OLD_SHA=""
OLD_VERSION=""
OLD_RULE=""
OLD_PIN=""
# The release phase 0 carries over, set only while OLD is the working tree (resolve_old_ref).
OLD_FROM_TREE=""
DATA_REF=""
DATA_SHA=""
DATA_RULE=""
DATA_VERSION=""
DATA_PIN=""
DATA_IMAGE=""

# What node $1 says, from inside it, about the outage a wait is stuck on (see `outage_snapshot`): what its
# membership server is doing (status, mailbox length and stack, read first and without a call, since a server held
# up there is one this snapshot exists to catch), its SWIM live set, each vnode of the ring with its ra members and leader as this node sees them, the vnodes it runs
# coordinators for, each of its healers' mailbox length and current stack (a pass stuck in a call shows there),
# the checker topic's routes, and the topic's active segments as each vnode's control plane holds them here.
# The function runs on the node (an evaluated fun travels by value) and returns `{label, term}` pairs that the
# evaluating VM prints. Its own short name, so a stuck VM does not block the next, and bounded where `timeout`
# exists (the CI runner); every remote call has its own timeout. A node that is down answers with docker's error,
# which is itself what the snapshot needs to say.
snapshot_node() {
  snap_expr="n = $(node_atom "$1"); topic = ~s($CHAOS_TOPIC)
safe = fn f -> try do f.() catch kind, why -> {:error, {kind, why}} end end
snap = fn ->
  vnodes = case Malachi.Application.current_vnodes() do
    {:ok, v} -> for {vn, _token, nodes} <- v, do: {vn, nodes}
    other -> [{:placement_unreadable, other}]
  end
  running = safe.(fn -> :sys.get_state(Malachi.LogVnodeCoordinatorManager, 2000).running end)
  healers = if is_map(running), do: (for {vn, sup} <- running, is_pid(sup), {Malachi.LogHealer, pid, _, _} <- Supervisor.which_children(sup), is_pid(pid), do: {vn, Process.info(pid, [:message_queue_len, :current_stacktrace])}), else: running
  segments = for {vn, _nodes} <- vnodes, is_atom(vn), do: {vn, safe.(fn -> Malachi.Cluster.MetadataServer.query({vn, node()}, fn m -> for {id, seg} <- m.segments, is_tuple(id) and is_tuple(elem(id, 0)) and elem(elem(id, 0), 0) == topic and seg.state == :active, do: {id, seg.replica_set} end) end)}
  membership = case Process.whereis(Malachi.LogMembership) do
    nil -> :not_running
    pid -> Process.info(pid, [:status, :message_queue_len, :current_stacktrace])
  end
  [membership: membership,
   alive_members: safe.(fn -> Malachi.Cluster.MembershipServer.alive_members(Malachi.LogMembership) end),
   vnodes: (for {vn, nodes} <- vnodes, do: {vn, nodes, if(is_atom(vn), do: safe.(fn -> :ra.members({vn, node()}, 2000) end))}),
   coordinators_running_for: (if is_map(running), do: Map.keys(running), else: running),
   healers: healers,
   routes: safe.(fn -> Malachi.Routing.read_topic_routes(topic) end),
   active_segments: segments]
end
case :rpc.call(n, :erlang, :apply, [snap, []], 15_000) do
  pairs when is_list(pairs) -> for {label, term} <- pairs, do: IO.inspect(term, label: label, limit: 50, printable_limit: 400)
  other -> IO.inspect(other, label: :snapshot_failed)
end"
  if command -v timeout >/dev/null 2>&1; then set -- "$1" timeout 20; else set -- "$1"; fi
  echo "-- malachi$1 --"
  "${@:2}" docker exec "malachi-cluster-$1" sh -c "cd /app && elixir --sname chaossnap$1x$$ --cookie \"\$MALACHI_COOKIE\" -e '$snap_expr'" 2>&1
}

# `require_progress`'s hook (chaos_lib.sh): every node, the stopped one included, so the snapshot says which
# one did not answer rather than trusting the drill's idea of which is down.
outage_snapshot() {
  for n in 1 2 3; do snapshot_node "$n"; done
}

# Sends the canary command {:canary_note, topic, $2} through node $1's broker and prints the reply.
canary_note() {
  node_eval "$1" "IO.inspect(:rpc.call($(node_atom "$1"), GenServer, :call, [Malachi.LogBroker, {:canary_note, ~s($CHAOS_TOPIC), $2}]))"
}

# Sends {:canary_note, topic, $2} through node $1's broker and, in the same VM and right after the reply, reads
# the note that broker's own metadata cache then holds for the topic (nil for none). The broker re-seeds its
# cache from the replicas every second, so a note that entered it is gone a couple of seconds later: only a
# read this close to the command can see it. Prints `reply: ...` and `canary_note: ...`.
canary_and_cache() {
  node_eval "$1" "n = $(node_atom "$1"); r = :rpc.call(n, GenServer, :call, [Malachi.LogBroker, {:canary_note, ~s($CHAOS_TOPIC), $2}]); b = :rpc.call(n, :sys, :get_state, [Malachi.LogBroker]).broker; t = :rpc.call(n, Malachi.Cluster.DSRSM, :get_topic, [b.dsrsm, ~s($CHAOS_TOPIC)]); IO.inspect(r, label: :reply); IO.inspect(Map.get(t || %{}, :canary_note), label: :canary_note)"
}

# How many replication casts node $1 dropped as unknown, read from its /metrics like an operator would.
# The script runs in the node's shell from stdin, and neither the password nor the session token is ever a
# process argument there (#180): ash's printf is a builtin, wget takes the login body from stdin, and the
# scrape is a raw HTTP/1.0 request on nc's stdin, since busybox wget reads no header from a file.
unexpected_casts() {
  docker exec -i "malachi-cluster-$1" sh -s 2>/dev/null <<'EOF' | sed -n 's/^malachi_unexpected_messages_total{server="replication",kind="cast"} \([0-9][0-9]*\).*/\1/p'
# /token is the scripts' login; a node still on a release from before it was added only has /login, which
# answered with the token in its body there.
login() {
  printf '%s' '{"username":"admin","password":"admin123"}' |
    wget -qO- -T 5 --header 'Content-Type: application/json' --post-file /dev/stdin "http://127.0.0.1:4041/$1" |
    sed -n 's/.*"token":"\([A-Za-z0-9_-]*\)".*/\1/p'
}
token=$(login token)
[ -n "$token" ] || token=$(login login)
[ -n "$token" ] || exit 1
printf 'GET /metrics HTTP/1.0\r\nHost: 127.0.0.1\r\nAuthorization: Bearer %s\r\nAccept: text/plain\r\n\r\n' "$token" |
  nc -w 5 127.0.0.1 4041
EOF
}

mixed_cluster_checks() {
  event "p1: mixed cluster (node 3 on NEW, nodes 1 and 2 on OLD)"

  out=$(node_task 3 "malachi.flag enable upgrade_canary")
  if echo "$out" | grep -q "do not support that flag: malachi@malachi1, malachi@malachi2"; then
    echo "the canary flag is refused while nodes 1 and 2 run OLD"
  else
    fail "the canary flag was not refused while nodes 1 and 2 run OLD: $(echo "$out" | tail -2 | tr '\n' ' ')"
  fi

  # The reply is the Raft leader's, whichever member that is: an OLD leader does not know the command at all, a
  # NEW one knows it and refuses it at the pinned version. Either refusal is correct; what proves every member
  # refused it is the comparison below, not the wording of one reply.
  out=$(canary_and_cache 3 1)
  reply=$(echo "$out" | sed -n 's/^reply: //p' | tail -1)
  note=$(echo "$out" | sed -n 's/^canary_note: //p' | tail -1)
  if echo "$reply" | grep -qF -e "{:error, {:unknown_command, {:canary_note, 3}, $OLD_PIN}}" \
    -e "{:error, {:unsupported_command, {:canary_note, 3}, $NEW_VERSION, $OLD_PIN}}"; then
    echo "the canary command is refused at machine version $OLD_PIN"
  else
    fail "the canary command was not refused at machine version $OLD_PIN: $(echo "$out" | tail -2 | tr '\n' ' ')"
  fi
  # The command the NEW member knows and the OLD ones do not must leave the topic metadata the same on all three
  # replicas, and out of the NEW node's own metadata cache, which applies what the leader answers.
  check_control_plane topics
  [ "$note" = nil ] && echo "node 3's metadata cache did not take the refused command" ||
    fail "node 3's metadata cache took the command every replica refused (canary_note=${note:-unreadable})"

  if await_value_positive unexpected_casts 1; then
    echo "OLD node 1 dropped $(unexpected_casts 1) unknown replication casts and kept serving"
  else
    fail "OLD node 1 counted no unknown replication cast: the canary never reached an OLD node"
  fi
}

split_ring() {
  event "p1: splitting the metadata ring from $MALACHI_LOG_VNODES to $SPLIT_TO vnodes on NEW"
  before=$(acked_count)
  reshard_on_lease_holder "$SPLIT_TO" || fail "the split did not complete"
  require_progress "$before" "the split"
  check_ring
}

check_ring() {
  count=$(ring_vnode_count)
  [ "$count" = "$SPLIT_TO" ] && echo "the ring has $SPLIT_TO vnodes" ||
    fail "expected a $SPLIT_TO-vnode ring, got '${count:-none}'"
}

refused_rollback() {
  event "p3: node 3 started on OLD after the flip must refuse its data directory"
  take_node3_down "p3 NEW node 3 before the refused rollback" "the rollback" "$NEW_IMAGE"
  refused_start "$OLD_IMAGE" OLD "format $CANARY_FORMAT directory" "format marker's refusal" \
    "the format marker .* records format $CANARY_FORMAT"
  node3_data_unchanged "the rollback" "$NEW_IMAGE"
  others_serve_without_node3 "the refused rollback of node 3"

  export UPGRADE_RESTART_3=on-failure
  swap 3 "$NEW_IMAGE" "p3: node 3 back on NEW"
}

# Whether image $1 (a line of `images.txt`) is a build of this tree: NEW always, OLD too when OLD is the working
# tree (OLD_FROM_TREE), and DATA never. What a build of this tree logs is what the drill certifies; a release's
# known faults are only reported.
built_from_tree() {
  [ "$1" != "${DATA_IMAGE:-}" ] && { [ -n "$OLD_FROM_TREE" ] || [ "$1" != "$OLD_IMAGE" ]; }
}

record_details() {
  ACKED_WRITES=$ACKED_TOTAL
  CHAOS_DETAILS=$(jq -n -c \
    --arg old_ref "$OLD_REF" \
    --arg old_rule "$OLD_RULE" \
    --arg old_sha "$OLD_SHA" \
    --arg old_version "$OLD_VERSION" \
    --argjson old_pin "${OLD_PIN:-null}" \
    --arg old_patch "$OLD_PATCH" \
    --arg new_patch "$NEW_PATCH" \
    --argjson acked_writes_by_phase "$ACKED_BY_PHASE" \
    --argjson split_to "${SPLIT_TO:-null}" \
    --argjson vnodes "$MALACHI_LOG_VNODES" \
    --arg vnode_rule "$VNODE_RULE" \
    --arg data_ref "$DATA_REF" \
    --arg data_rule "$DATA_RULE" \
    --arg data_sha "$DATA_SHA" \
    --arg data_version "$DATA_VERSION" \
    --argjson data_pin "${DATA_PIN:-null}" \
    --argjson verbatim_replication "$VERBATIM_MODE" \
    --argjson batch_format "$BATCH_MODE" \
    '{old_ref: $old_ref, old_rule: $old_rule, old_sha: $old_sha, old_version: $old_version, old_machine_version: $old_pin,
      data_ref: (if $data_ref == "" then null else $data_ref end),
      data_rule: (if $data_rule == "" then null else $data_rule end),
      data_sha: (if $data_sha == "" then null else $data_sha end),
      data_version: (if $data_version == "" then null else $data_version end),
      data_machine_version: $data_pin,
      old_patch: (if $old_patch == "" then null else $old_patch end),
      new_patch: (if $new_patch == "" then null else $new_patch end),
      negative_control: ($old_patch != "" or $new_patch != ""),
      acked_writes_by_phase: $acked_writes_by_phase, vnodes: $vnodes, vnode_rule: $vnode_rule,
      vnodes_after_split: $split_to, verbatim_replication: $verbatim_replication, batch_format: $batch_format}')
}

# Before anything is built: the images are tagged per checkout, so a run refused because another one is up
# would otherwise re-tag, then remove on its way out, the images that run is using. `start_cluster` checks again.
preflight_cluster
resolve_old_ref
prepare_contexts
build_upgrade_images

export UPGRADE_RESTART_3=on-failure
if [ -n "$OLD_FROM_TREE" ]; then
  export MALACHI_RA_MACHINE_VERSION="$DATA_PIN"
  start_cluster
  carry_data_over
else
  export MALACHI_RA_MACHINE_VERSION="$OLD_PIN"
  start_cluster
  # The cluster starts on OLD, and a release that predates the stream keys being always served answers them
  # only while the producer_streams flag is on: the checker and the traffic speak no other keys. NEW keeps
  # advertising the flag as a retired no-op, so turning it on here holds across every swap, rollback included.
  enable_stream_keys
fi

say "phase 1: roll forward under the pin"
begin_phase 1 "$PHASE1_WINDOW_S"
event "p1: rolling every node from OLD to NEW (pin $OLD_PIN)"
swap 3 "$NEW_IMAGE" "p1: node 3 to NEW"
mixed_cluster_checks
swap 2 "$NEW_IMAGE" "p1: node 2 to NEW"
swap 1 "$NEW_IMAGE" "p1: node 1 to NEW"
[ -n "$SPLIT_TO" ] && split_ring
end_phase

say "phase 2: roll back before the flip"
begin_phase 2 "$PHASE2_WINDOW_S"
event "p2: rolling every node from NEW back to OLD (pin $OLD_PIN)"
swap 3 "$OLD_IMAGE" "p2: node 3 back to OLD"
swap 2 "$OLD_IMAGE" "p2: node 2 back to OLD"
swap 1 "$OLD_IMAGE" "p2: node 1 back to OLD"
[ -n "$SPLIT_TO" ] && check_ring
end_phase

say "phase 3: roll forward, finalize, flip, refused rollback"
begin_phase 3 "$PHASE3_WINDOW_S"
event "p3: rolling every node from OLD to NEW (pin $OLD_PIN)"
swap 3 "$NEW_IMAGE" "p3: node 3 to NEW"
swap 2 "$NEW_IMAGE" "p3: node 2 to NEW"
swap 1 "$NEW_IMAGE" "p3: node 1 to NEW"

event "p3: finalizing: the pin removed node by node"
export MALACHI_RA_MACHINE_VERSION=
for n in 3 2 1; do roll_node "malachi$n" "p3: node $n without the pin"; done
if await_value "$NEW_VERSION" 30 effective_version 1; then
  echo "the control plane moved to machine version $NEW_VERSION"
else
  fail "the control plane did not move to machine version $NEW_VERSION after the pin was removed (at '$(effective_version 1)')"
fi
reply=$(canary_note 1 2)
echo "$reply" | grep -q "^:ok$" && echo "the canary command applies at machine version $NEW_VERSION" ||
  fail "the canary command did not apply at machine version $NEW_VERSION: $(echo "$reply" | tail -2 | tr '\n' ' ')"
check_control_plane all

event "p3: switching the canary flag on"
switch_flag_on upgrade_canary && echo "the canary flag is on" ||
  fail "the canary flag was refused with every node on NEW: $FLAG_PROBLEM"
for n in 1 2 3; do
  await_value "$CANARY_FORMAT" 45 marker_format "$n" && echo "node $n's data directory is at format $CANARY_FORMAT" ||
    fail "node $n's data directory did not reach format $CANARY_FORMAT after the flip (at '$(marker_format "$n")')"
done

# Under the phase's traffic, with every node on NEW: the pushes change shape mid-stream, and node 3, stopped by
# the refused rollback below, catches up on what it missed by copying frames.
[ "$VERBATIM_REPLICATION" = 0 ] || event "p3: switching verbatim replication on under traffic"
enable_storage_flags || fail "$FLAG_PROBLEM"

refused_rollback
end_phase

check_no_crash
check_no_orphaned_fence
check_clean_produce
record_details
finish "UPGRADE AND ROLLBACK CERTIFICATION"
