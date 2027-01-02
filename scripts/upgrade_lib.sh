# shellcheck shell=bash
# What the drills that run nodes on different builds share (scripts/docker-upgrade-chaos.sh and
# scripts/docker-format-chaos.sh): exporting and patching the trees each image is built from, placing an image on a
# node, a phase with its own checker window, starting node 3 on a build that must refuse to run, and the invariants
# read from the logs of every container the run replaced.
#
# Sourced after chaos_lib.sh, from the repository root. The drill defines `built_from_tree <image>`, which says
# whether an image is a build of this tree, and names the release its cluster starts on OLD_IMAGE. A build it starts
# only to see it refused goes in CRASH_EXEMPT_IMAGE, whose crashes are reported and not failed.

absolute() { (cd "$(dirname "$1")" && echo "$(pwd)/$(basename "$1")"); }

# Applies patch $2 to the tree in $1. GIT_CEILING_DIRECTORIES stops git from finding the repository the scratch
# dir sits in, which would make it apply the patch to the checkout instead of to the tree.
apply_to() {
  patch_file=$(absolute "$2")
  (cd "$1" && GIT_CEILING_DIRECTORIES="$(dirname "$1")" git apply "$patch_file") ||
    abort_run "the $3 patch ($2) does not apply to the $4 tree"
}

# The working tree as it is, uncommitted changes included, minus what git ignores and what was deleted, into
# directory $1. Through a file for the same reason as OLD's export: an extracting tar that stops at the end
# marker would leave the creating one to die of SIGPIPE writing its padding.
copy_working_tree() {
  git ls-files -z --cached --others --exclude-standard |
    while IFS= read -r -d '' f; do [ -e "$f" ] && printf '%s\0' "$f"; done |
    tar --null -T - -cf "$WORK/tree-$(basename "$1").tar" && tar -xf "$WORK/tree-$(basename "$1").tar" -C "$1" ||
    abort_run "could not copy the working tree"
}

# The release of $1's tree, X.Y.Z, and its machine version.
tree_version() { grep '@version' "$1/mix.exs" | head -1 | sed -E 's/.*"([0-9]+\.[0-9]+\.[0-9]+)".*/\1/'; }
tree_pin() { sed -n 's/^  @code_version \([0-9][0-9]*\)$/\1/p' "$1/lib/malachi/cluster/machine_version.ex"; }

# Builds image $1 from tree $2 and its own Dockerfile, so a release is built the way it was. $3 names it, and anything
# after it goes to `docker build`.
build_tree_image() {
  log="$WORK/build-$(basename "$2").log"
  docker build -q -t "$1" "${@:4}" -f "$2/benchmark/Dockerfile.loadtest" "$2" >"$log" 2>&1 ||
    { tail -20 "$log"; abort_run "the $3 image did not build"; }
  OWN_IMAGES+=("$1")
}

# The checker and the load generator stay on the working tree: they are clients.
build_client_image() {
  $COMPOSE build loadtest >"$WORK/build-loadtest.log" 2>&1 ||
    { tail -20 "$WORK/build-loadtest.log"; abort_run "the load generator image did not build"; }
}

# Node $1 runs image $2 from its next recreate on.
place() {
  export "UPGRADE_IMAGE_$1=$2"
  NODE_IMAGES[$(($1 - 1))]="$2"
}

# Swaps node $1 to image $2 and certifies the swap (`roll_node`).
swap() {
  place "$1" "$2"
  roll_node "malachi$1" "$3"
}

ACKED_BY_PHASE="{}"
ACKED_TOTAL=0

# Opens phase $1: its own topic, and a checker window of $2 seconds with traffic beside it.
begin_phase() {
  PHASE=$1
  PHASE_WINDOW_S=$2
  PHASE_STARTED=$(date +%s)
  CHAOS_TOPIC="${PHASE_TOPIC_PREFIX:-chaos_upgrade}_p$1"
  rm -f "$WORK/acked.log"
  start_checker "$2" "p$1"
  start_traffic "$2"
  sleep 10
}

# Closes the phase's window and checks its invariants. A phase whose steps outlasted its window measured
# availability against a checker that had stopped, so that is a failure of its own, named, rather than a
# stuck count blamed on the cluster. How long the phase took is printed either way: the slack left in a
# window is what says whether it can take a few more outage waits.
end_phase() {
  elapsed=$(($(date +%s) - PHASE_STARTED))
  echo "phase $PHASE took ${elapsed}s of its ${PHASE_WINDOW_S}s window"
  [ "$elapsed" -lt "$PHASE_WINDOW_S" ] ||
    fail "phase $PHASE took ${elapsed}s, past its ${PHASE_WINDOW_S}s checker window; raise PHASE${PHASE}_WINDOW_S"
  close_window
  cp "$WORK/acked.log" "$WORK/acked-p$PHASE.log" 2>/dev/null
  ACKED_TOTAL=$((ACKED_TOTAL + ${ACKED_WRITES:-0}))
  ACKED_BY_PHASE=$(echo "$ACKED_BY_PHASE" | jq -c --arg p "phase$PHASE" --argjson n "${ACKED_WRITES:-0}" '.[$p] = $n')
  verify_acked
  check_convergence
}

# The effective machine version of node $1's cluster flag store, which every control-plane machine shares.
effective_version() {
  node_eval "$1" "IO.inspect(:rpc.call($(node_atom "$1"), :ra_counters, :counters, [{Malachi.LogClusterFlags, $(node_atom "$1")}, [:effective_machine_version]]))" |
    sed -n 's/.*effective_machine_version: \([0-9][0-9]*\).*/\1/p' | tail -1
}

# Polls "$@" until it prints a number above zero, up to 30 tries.
await_value_positive() {
  for _ in $(seq 1 30); do
    got=$("$@")
    [ "${got:-0}" -gt 0 ] 2>/dev/null && return 0
    sleep 2
  done
  return 1
}

# The format recorded in node $1's data-directory marker.
marker_format() {
  docker exec "malachi-cluster-$1" sh -c 'cat /data/malachi_log/malachi.format' 2>/dev/null |
    sed -n 's/^format=\([0-9][0-9]*\)$/\1/p'
}

# Stops node 3 for a build that must refuse to run on its data, $1 naming its log, and records its data directory, read
# through image $3, for `node3_data_unchanged` and the acks for `others_serve_without_node3`. $2 names what comes.
take_node3_down() {
  capture_logs malachi-cluster-3 "$1"
  $COMPOSE stop malachi3 >/dev/null 2>&1
  # Counted once node 3 has stopped, as `roll_node` does: counted before, the acks node 3 took while it still
  # ran would pass the quorum-on-2/3 check without nodes 1 and 2 ever acknowledging a write alone.
  node3_down_acks=$(acked_count)
  node3_volume=$(data_volume_of malachi-cluster-3)
  volume_md5 "$node3_volume" "$3" >"$WORK/md5-before.txt" || fail "could not read node 3's data before $2"
}

# Starts node 3 on image $1, the build called $2, which must exit 78 over a $3 with a log line that says $5 after
# `REFUSING TO START (exit 78): `; $4 names that refusal. Leaves node 3 stopped. A node that becomes healthy has
# started, which ends the wait, unless $6 is `after-serving`: a refusal over a cluster flag comes once the node has
# read the store, up to a refresh (30 seconds) after it began to answer.
refused_start() {
  place 3 "$1"
  export UPGRADE_RESTART_3=on-failure:3
  $COMPOSE up -d malachi3 >/dev/null 2>&1 || fail "compose could not start node 3 on $2"

  refused=""
  for _ in $(seq 1 60); do
    state=$(docker inspect malachi-cluster-3 --format '{{.State.Status}} {{.State.ExitCode}} {{if .State.Health}}{{.State.Health.Status}}{{end}}')
    case "$state" in
      *" healthy") [ "${6:-}" = after-serving ] || break ;;
      *" 78"*) refused=yes; break ;;
    esac
    sleep 2
  done
  $COMPOSE stop malachi3 >/dev/null 2>&1
  logs=$(docker logs malachi-cluster-3 2>&1)
  capture_logs malachi-cluster-3 "node 3 on $2, over a $3"

  if [ -z "$refused" ]; then
    fail "node 3 on $2 did not exit 78 on a $3 (last state: $state)"
  elif ! grep -q "REFUSING TO START (exit 78): $5" <<<"$logs"; then
    fail "node 3 on $2 exited 78 without the $4: $(echo "$logs" | grep "REFUSING" | tail -1)"
  else
    echo "node 3 on $2 refused the $3 with exit 78"
  fi
}

# Invariant: node 3's data directory, still stopped, is what `take_node3_down` recorded. $1 and $2 as its $2 and $3.
node3_data_unchanged() {
  volume_md5 "$node3_volume" "$2" >"$WORK/md5-after.txt" || fail "could not read node 3's data after $1"
  if [ -s "$WORK/md5-before.txt" ] && diff -q "$WORK/md5-before.txt" "$WORK/md5-after.txt" >/dev/null; then
    echo "node 3's data directory is byte for byte what it was ($(wc -l <"$WORK/md5-before.txt" | tr -d ' ') files)"
  else
    diff "$WORK/md5-before.txt" "$WORK/md5-after.txt" | head -20
    fail "node 3's data directory changed across the refused start"
  fi
}

# Requires nodes 1 and 2 to have served through $1, with node 3 down since `take_node3_down`.
others_serve_without_node3() {
  print_survivors malachi3
  require_progress "$node3_down_acks" "$1 (quorum on 2/3)"
  if serves_through malachi1,malachi2; then
    echo "nodes 1 and 2 serve a clean produce while node 3 is down"
  else
    fail "nodes 1 and 2 did not serve a clean produce while node 3 was down"
  fi
}

# Invariant: no process crashed on a message it did not know, in any container of the run, the replaced ones
# included (their logs were saved before each recreate).
# Any crash report fails the run, in a NEW build's log and in an OLD one's, with one exception: a crash an OLD
# build is known to have, listed below with the change that fixed it. A released build cannot be fixed by
# certifying the next one, but only a crash someone has read and named is excused: a crash in an OLD log over a
# message it did not know, whatever form it takes (an unknown tag, or a known tag in a shape it cannot read),
# is what the upgrade itself causes, and fails. An excused crash is printed all the same, so it is seen.
CRASH_ANY="FunctionClauseError|GenServer .* terminating|\*\* \(EXIT\)"
# One extended regex per known crash, matched against the line after its "GenServer ... terminating" line.
OLD_KNOWN_CRASHES=(
  # A heal or retention coordinator dying on the broker's :metadata call timing out while other nodes restart.
  # Fixed by fix(cluster): heal and retention skip a pass the broker cannot answer.
  'GenServer\.call\(Malachi\.LogBroker, :metadata'
  # The same coordinator dying on the call that hands the broker its heal commands, met with v0.18.0. The same fix.
  'GenServer\.call\(Malachi\.LogBroker, \{:apply_heal'
  # A heal coordinator dying on the membership server's :alive_members call timing out while a peer leaves or
  # rejoins, met with v0.28.4. The entry matches any OLD process that dies on that call, not only the healer;
  # only OLD logs are filtered, so a build of this tree is still failed on it.
  # Fixed by fix(cluster): heal tick skips a pass the membership server cannot answer.
  'GenServer\.call\(Malachi\.LogMembership, :alive_members'
)

# $1 with every crash report of an OLD_KNOWN_CRASHES kind removed: the "GenServer ... terminating" line and
# everything up to the next timestamped line.
# Closed when in doubt: with no entry it removes nothing, an entry that matches an empty line makes it fail (an
# empty regex, .* or () matches every line and would excuse every crash), and so does an entry awk cannot read,
# rather than print what it read before the error. An entry that matches only almost every line (a single space)
# is not caught: the list is reviewed like the rest of the script.
without_known_crashes() {
  if [ "${#OLD_KNOWN_CRASHES[@]}" -eq 0 ]; then
    cat "$1"
    return
  fi
  for entry in "${OLD_KNOWN_CRASHES[@]}"; do
    KNOWN_CRASH="$entry" awk 'BEGIN { exit ("" ~ ENVIRON["KNOWN_CRASH"]) }' || return 2
  done
  # Through the environment, not -v: awk reads escape sequences in a -v value, which would turn the regexes'
  # backslashes into nothing and leave them unbalanced.
  KNOWN_CRASHES=$(IFS='|'; echo "${OLD_KNOWN_CRASHES[*]}") awk '
    skipping && /^[0-9][0-9]:[0-9][0-9]:/ { skipping = 0 }
    skipping { next }
    /GenServer .* terminating/ { held = $0; if ((getline line) > 0) { if (line ~ ENVIRON["KNOWN_CRASHES"]) { skipping = 1; next } print held; print line; next } print held; next }
    { print }
  ' "$1"
}

check_no_crash() {
  say "invariant: no process crashed on a message it did not know"
  for n in 1 2 3; do capture_logs "malachi-cluster-$n" "end of the drill"; done
  crashed=0
  for f in "$WORK/logs/"*.log; do
    [ -f "$f" ] || continue
    seq=$(basename "$f" | cut -d- -f1)
    image=$(awk -v s="$seq" '$1 == s {print $2}' "$WORK/logs/images.txt" 2>/dev/null)
    # The known crashes are a release's: OLD's when OLD is one, and DATA's. A build of this tree excuses none.
    if built_from_tree "$image"; then
      checked=$(cat "$f")
    elif ! checked=$(without_known_crashes "$f"); then
      fail "OLD_KNOWN_CRASHES holds an entry that matches an empty line or one awk cannot read as a regular expression"
      checked=$(cat "$f")
    fi
    if [ -n "${CRASH_EXEMPT_IMAGE:-}" ] && [ "$image" = "$CRASH_EXEMPT_IMAGE" ]; then
      grep -qE "$CRASH_ANY" "$f" && echo "--- $(basename "$f") ($image, a build this drill starts where it must not run; not failed)"
    # Not `echo | grep -q`: grep stops reading at the first match, and under pipefail the echo it cuts off in a long
    # log turns the match into a miss.
    elif grep -qE "$CRASH_ANY" <<<"$checked"; then
      echo "--- $(basename "$f") (${image:-unknown image})"
      echo "$checked" | grep -E -A 5 "$CRASH_ANY" | head -20
      crashed=1
    elif grep -qE "$CRASH_ANY" "$f"; then
      build=OLD
      [ "$image" = "${DATA_IMAGE:-}" ] && build=DATA
      echo "--- $(basename "$f") ($build, a crash it is known to have, listed in OLD_KNOWN_CRASHES; not failed)"
      grep -E -A 3 "$CRASH_ANY" "$f" | head -8
    fi
  done
  if [ "$crashed" = 0 ]; then
    echo "no crash report the certification counts in any of the $(grep -c . "$WORK/logs/index.txt") saved container logs"
  else
    fail "a process crashed during the upgrade (see the logs above)"
  fi
}

# How long after a roll sealed a segment another node's heal pass may still report it, in milliseconds: that node
# judges by its own cache, refreshed every second. The longest seen in a passing run was 954 ms.
SEAL_RACE_MS=5000

# Milliseconds from clock reading $1 to clock reading $2 (HH:MM:SS.mmm, as the log lines have them, without a date): a $2
# that reads earlier is taken as the next day's.
ms_between() {
  awk -v from="$1" -v to="$2" '
    function ms(clock, part) { split(clock, part, /[:.]/); return ((part[1] * 60 + part[2]) * 60 + part[3]) * 1000 + part[4] }
    BEGIN { gap = ms(to) - ms(from); print (gap < 0 ? gap + 86400000 : gap) }'
}

# Whether the roll that fenced segment $1 had recorded its seal, by the `time segment` lines of file $3, at most
# SEAL_RACE_MS before the report made at $2. A seal recorded later, or long before, excuses nothing: a heal pass that
# still finds the segment active by then found one whose seal was lost.
just_sealed() {
  while IFS= read -r sealed_at; do
    [ "$(ms_between "$sealed_at" "$2")" -le "$SEAL_RACE_MS" ] && return 0
  done < <(grep -F -- " $1" "$3" | cut -c1-12)
  return 1
}

# The lines of log $1 that report an orphaned fence, without the reconciled ones whose every segment was `just_sealed`
# by the seals of file $2.
orphaned_fences() {
  grep -E "$ORPHANED_FENCE" "$1" | while IFS= read -r line; do
    case "$line" in
      *"reconciled "*)
        open=""
        while IFS= read -r segment; do
          just_sealed "$segment" "${line:0:12}" "$2" || open=yes
        done < <(grep -oE "$SEGMENT_ID" <<<"$line")
        [ -n "$open" ] || continue
        ;;
    esac
    printf '%s\n' "$line"
  done
}

# Invariant: no build of this tree left a segment fenced in its store while the control plane still called it
# active (`ORPHANED_FENCE` in chaos_lib.sh). Its range refuses every write until a heal pass reconciles it, so
# a drill that only measures acks can pass through one when the outage happens to fall between two checks.
# Read from the logs check_no_crash captured at the end, so it runs after it. One failure for the run, counting
# distinct segments: the same container's log can be captured twice. What only a release logged, and a roll's
# seal that failed to record (the fence is sent again), are reported without failing.
check_no_orphaned_fence() {
  say "invariant: no fenced segment was left unsealed"
  orphaned_files=0
  orphaned_segments=""
  reported=0
  raced=0
  grep -hE "$SEAL_RECORDED_BY_ROLL" "$WORK/logs/"*.log 2>/dev/null |
    sed -E "s/^(.{12}).*($SEGMENT_ID).*/\\1 \\2/" >"$WORK/sealed-by-roll.txt"
  for f in "$WORK/logs/"*.log; do
    [ -f "$f" ] || continue
    seq=$(basename "$f" | cut -d- -f1)
    image=$(awk -v s="$seq" '$1 == s {print $2}' "$WORK/logs/images.txt" 2>/dev/null)
    step=$(awk -v s="$seq" '$1 == s {$1 = ""; $2 = ""; sub(/^ +/, ""); print}' "$WORK/logs/index.txt" 2>/dev/null)
    lines=$(orphaned_fences "$f" "$WORK/sealed-by-roll.txt")
    raced=$((raced + $(grep -cE "$ORPHANED_FENCE" "$f") - $(grep -c . <<<"$lines")))
    if [ -n "$lines" ] && built_from_tree "$image"; then
      orphaned_files=$((orphaned_files + 1))
      echo "--- $(basename "$f") (${image:-unknown image}${step:+, $step})"
      echo "$lines" | head -5
      orphaned_segments="$orphaned_segments$(echo "$lines" | grep -oE "$SEGMENT_ID")
"
    elif [ -n "$lines" ]; then
      echo "--- $(basename "$f") (${image}, a release: reported, not failed)"
      echo "$lines" | head -3
      reported=$((reported + $(echo "$lines" | grep -c .)))
    fi
    seal_failures=$(grep -cE "$SEAL_RECORD_FAILED" "$f")
    if [ "${seal_failures:-0}" -gt 0 ]; then
      echo "--- $(basename "$f") (${image:-unknown image}): $seal_failures roll seal(s) failed to record; the fence is sent again, so reported, not failed"
      reported=$((reported + seal_failures))
    fi
  done
  [ "$raced" -gt 0 ] && echo "$raced heal report(s) of a segment its own roll had already sealed: not an orphaned fence"
  [ "$reported" -gt 0 ] && echo "$reported fence line(s) reported without failing"
  if [ "$orphaned_files" -gt 0 ]; then
    segments=$(printf '%s' "$orphaned_segments" | grep -v '^$' | sort -u | grep -c .)
    fail "a build of this tree left $segments distinct segment(s) fenced but unsealed, in $orphaned_files saved log(s) (see above)"
  else
    echo "no build of this tree left a fenced segment unsealed"
  fi
}
