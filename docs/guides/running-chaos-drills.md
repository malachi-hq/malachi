# Running the chaos drills

Eight harnesses take a real 3-node RF=3 Docker cluster, inject real failures while synthetic traffic
runs, and certify that a set of invariants held. They are the repo's version of NorthGuard's
certification pipeline: not tests of code paths, but proof that the system as deployed survives the
things that actually happen to it.

They are worth the wall clock. Every one of them has found a bug that no unit test caught, because
the failures they inject are the ones that only exist once processes, disks and a network are real:
control-plane amnesia across restarts, cold reads answering `:eof`, a peer addressed by the wrong
registered name.

## What you need

Docker, and a Docker VM with at least 8 CPUs. The harnesses pin the three servers and the load
generator to **disjoint** cpusets (`SRV_CPUSET` defaults to `2-7`, `LT_CPUSET` to `0-1`) so the client
can never steal server CPU and make the numbers lie. Adjust both if your machine is smaller. `jq` is
required as well.

Each harness builds the cluster images if they are missing, runs to completion, tears the cluster
down, and exits non-zero if any invariant broke.

The nodes run the distribution a clustered node requires: each run draws a random cookie and writes a CA and node
certificate for `malachi1` to `malachi3` (`scripts/cluster_dist_lib.sh`, `openssl` on the host), mounted read-only
at `/dist` on the nodes and removed when the run ends, so the drills certify TLS distribution. The compose files hold
no cookie and refuse to start a cluster outside a harness. `DIST_TLS=0` runs a harness on plaintext distribution,
explicitly, as the baseline `benchmark/docker-cluster.sh DIST_MODES="tls plain"` measures TLS against.

Run one harness at a time. They all bring up the same compose project with the same container names
(`malachi-cluster-1` to `-3`), as does `benchmark/docker-cluster.sh`, and each starts with
`docker compose down -v`. A harness therefore refuses to start while any `malachi-cluster-*` container
is running, and prints the command that removes a leftover. It also prints the host load when it starts:
a drill sharing the machine with a CPU-heavy job can fail for reasons that are not in the broker.

## Node faults

```bash
scripts/docker-chaos-test.sh
```

Four events, each followed by a wait for the cluster to reconverge:

- **power pull**: `docker kill` (SIGKILL) of node 3, then restart. No graceful shutdown, no flush.
- **network partition**: node 2 disconnected from the network, then reconnected.
- **stalled node**: `docker pause` (SIGSTOP) of node 1. Worse than a dead node, because its sockets
  stay open and accept connections while nothing behind them answers.
- **rolling restart** of all three.

Three invariants are certified. An acknowledged write is never lost: a checker produces sequential
values through the whole window on the stream keys (a producer stream per range, opened where the routes
say, a few appends in flight), sends again every value whose append failed, records only **acknowledged**
writes, and at the end reads every range back with `fetch_range` to prove each of them is still readable.
The upgrade drill switches the stream keys on (`mix malachi.flag enable producer_streams`) as soon as its
cluster is up, before its checker or its traffic starts, when that cluster starts on an older release that
serves them only behind the flag; every other drill runs this build, which always serves them. The
cluster reconverges to 3/3 healthy after every event. And a clean produce plus fetch passes once the
chaos ends: errors *during* an event are expected, errors after it are not.

`CHECKER_WINDOW_S` (default 150) sets how long the durability checker runs, and so roughly how long
the drill takes.

This drill, the storage drill and the config drill can run with either storage flag on or off. They switch the flags on
once the cluster is up, start no traffic until all three nodes see them, and the result says which ran
(`details.verbatim_replication`, `details.batch_format`).

| Drill | `VERBATIM_REPLICATION` | `BATCH_FORMAT` |
|---|---|---|
| node faults | 1 | 0, what a cluster writes until an operator switches the format on |
| storage corruption | 1, and 0 on the weekly run | 1, and 0 on the weekly run |
| config deployment | 1 | 1 |

Both shapes stay in use, so CI runs both. The Publish results workflow has a `batch_format` input that runs the node
drill with batches; that run skips the load tests.

## Storage corruption

```bash
scripts/docker-storage-chaos.sh
```

Five kinds of damage, always to a **follower** copy, always injected with that node **stopped**. The
stopped part is not incidental: an early version injected damage into a live node and in-flight
pushes refilled a truncation back to full size before the restart, hiding the very hole the probe was
meant to find.

- **torn write**: a segment copy cut to three quarters with a garbage tail, the classic
  crash-mid-write shape.
- **truncation**: a copy cut to half.
- **file loss**: a sealed segment directory deleted outright. Metadata still says RF=3, so only a
  physical probe can notice.
- **bit rot**: bytes flipped *inside* a sealed copy, keeping the file's exact size. No size probe can
  see this one. The copy looks perfect and answers reads with the records before the damage and
  nothing after, silently. Only checksum verification catches it.
- **rotted index**: the sparse index sidecar corrupted while its records stay intact. The index is
  derived data, so the repair has to be local, rebuilt from the segment without consulting a peer.

On top of the node-fault invariants, this one certifies that the damaged copies physically
reconverge. The check (`copies` mode of `scripts/chaos_checker.exs`) reads each node's data volume
read-only and compares, per segment, what every copy holds:

- **the records**, byte for byte over the valid part of each file, concatenated in offset order;
- **the count**, which for a segment the control plane sealed must equal its sealed length;
- **the readability**, since a copy that fails verification, holds non-zero bytes past its valid end,
  or whose files do not chain (a file named for an offset its records do not start at, or one that does
  not start where the previous ended) is damaged whatever the other copies say.

It does not require the files themselves to be identical, and it used to. Healthy copies differ as
files on every run ([#152](https://github.com/malachi-hq/malachi/issues/152)). Only a fenced copy, usually
the primary's, has its preallocated tail trimmed, so a follower's last file keeps its blank tail. And each
node rolls its internal files at its own sync points. The report calls that `benign`. That recovery zeroes
a torn write inside the preallocated region, instead of truncating it, is pinned by the store's own tests.

The check retries for a minute and prints a
`COPIES segments=... whole_file=... content=... control=...` summary, where `control` says whether the
topology was read; a report with `control=unavailable` never certifies.
When it fails, it prints, per node, every segment whose copies are not identical: the files with their
sizes and md5s, the records and bytes that verify, a digest of the valid records, and a verdict naming
the nodes that disagree. A disagreement in record counts is named by its direction, because the two
directions are different defects: `behind` is a copy short of what the segment holds, which is data this
replica lost or has not caught up on, while `ahead` is a copy holding records its segment's seal excludes
([#175](https://github.com/malachi-hq/malachi/issues/175)). `record_count_split` is the case where the
named copies differ both ways at once, or where a two-copy tie leaves nothing to compare against. When
the control plane's sealed length is known it is what the direction is measured from, not what the peers
happen to hold. It also keeps the evidence under `tmp/chaos/evidence/<time>-<commit>/`, in a
numbered directory per failed check (`01-repair`, `02-invariant-4`): the report, the host's substrate and
load, and each node's copy of those segments. That happens before the second phase, whose fresh cluster
deletes the volumes. The result JSON names the run's directory in `evidence_dir`. The repairs of the
file-loss and bit-rot events are judged by the same rule, and keep their evidence the same way when they
do not converge; the rotted index is judged by byte equality of the index files.

Set `STORAGE_CHAOS_NEGATIVE_CONTROL=1` to prove the comparison is not vacuous. After the check, the
drill stops a follower, inverts one byte inside the records of one of its sealed copies, and requires
the comparison to fail naming that node before the node comes back. Then it requires the integrity
scrub to repair the copy. Run it by hand whenever the comparison changes.

Then a second phase, on a fresh cluster of its own:

- **full volume**: one node's log directory is a small volume (a size-limited tmpfs, from
  `docker-compose.storage-full.yml`), filled to ENOSPC while the checker keeps producing. The node must
  stay up: no restart, no crash of the replication server, still healthy. The failures must actually
  happen (the node logs them, so the event cannot pass without injecting anything), and the segments
  whose copy failed must be sealed on the other two replicas so producers move to new ones. Space is
  freed at the end and the acked-durability and clean-produce invariants close the run.

It needs a cluster of its own because a tmpfs comes back empty whenever its container restarts, and
the corruption events restart followers: sharing one cluster would turn each of those restarts into
the loss of every copy on that node.

## Config deployment

```bash
scripts/docker-config-chaos.sh
```

Two events, with the durability checker producing through both:

- **rolling config deploy**: a harmless setting rolled node by node (recreate, wait healthy, next).
  Availability must hold between steps, all three must end healthy, and the new value must be
  effective everywhere.
- **bad config and rollback**: a config that fails fast at boot is deployed to **one** node. It must
  crash-loop and never go healthy, while the other two keep serving quorum writes; rolling the
  environment back must bring it home.

## Reshard durability

```bash
scripts/docker-reshard-restart-chaos.sh
```

Two events, with the durability checker producing through both:

- **grow the ring while serving**: the cluster boots with `MALACHI_LOG_VNODES=4` and
  `mix malachi.reshard --to 6` runs against it. The reshard must complete, the recorded ring must
  report six vnodes with two of them created by splitting, and acks must keep flowing through the
  metadata migrations.
- **full-cluster restart**: all three nodes are stopped **together**, so no node survives to gossip
  the ring, and then started again. The recorded ring must come back with exactly the same six
  vnodes, split-created ones included, even though `MALACHI_LOG_VNODES` still says four.

This is the drill an in-process test cannot stand in for: it takes away the operating-system
processes and every copy of the ring held in memory. Before the ring was durable, the second event
came back believing the environment and orphaned the metadata the reshard had moved.

## Batch format activation

```bash
scripts/docker-format-chaos.sh
```

What the [operations guide](operations.md#the-batch-storage-format) tells an operator to do, done under load, and the
rollbacks it says are refused. Four builds take part, each from its own tree: the last release before the flag
(`READER_REF`, v0.29.3), a release that cannot read a batch segment at all (`BLIND_REF`, v0.25.0), your working tree,
and your working tree with the upgrade drill's canary applied, which stands for the release after it.

- **activation**: the cluster goes from the reader release to your tree under the release's machine version pin, where
  the flag must be refused. The pin is removed node by node. Enabling the flag without accepting the floor must change
  nothing, and with it every data directory must rise to format 3 and new segments must be batches.
- **the next build, deployed and rolled back**: every node goes to the canary build and back, over batch segments.
- **refused rollbacks**: node 3 is started on each of the two releases. Each start must exit 78 with the format
  marker's refusal and leave the data directory byte for byte what it was. The older release is then started on an
  **empty** volume, which has no marker to refuse it: the cluster flag must.
- **a new node on an old release**: a fourth node, with a name and an empty volume of its own, is started on each of the
  two releases, listing itself in `MALACHI_LOG_NODES` with the other three. It must stop at boot, unable to read the
  durable ring, and the cluster must never have counted it as a member, so no segment can have been placed on it.

Every write acknowledged in any phase must be readable at the end, and the swaps are certified as in the upgrade drill
below. What no drill covers is a node of an older release whose `MALACHI_LOG_NODES` names the cluster but not the node
itself: that one can get in, which is why the operations guide has every broker listed.

## Growing a single node

```bash
scripts/docker-grow-chaos.sh
```

What the [operations guide](operations.md#growing-a-single-node-into-a-cluster) tells an operator to do, done under
load. Node 1 starts as a single node; the other two join it in place.

- **single node**: node 1 starts alone, the storage flags are switched on, and the checker produces to it beside
  background traffic over twelve topics, in segments of 1 MB. The run fails if node 1 sealed nothing, since the growth
  would then have nothing to copy.
- **growth under load**: with the checker producing through node 1, nodes 2 and 3 start with the three-node list. They
  must not serve while node 1 is still configured alone. Node 1 is recreated with the list, and node 2 is killed with
  SIGKILL mid-growth and started again. All three must end healthy with no refusal, and every static control-plane
  store must count the three as voters.
- **the replication factor**: every sealed segment, written when node 1 held the only copy, must reach three copies,
  with the heal capped at 8 segments a pass so the pacing binds. The result records the segments sealed at the growth
  and the seconds from node 1's reconfiguration to the last copy. The wait scales with the work: twice the heal passes
  the segments short at the growth take at that cap, one pass every 5 seconds, and never less than 600 seconds
  (`COPIES_TIMEOUT_S` fixes it instead, `COPIES_FLOOR_S` moves the floor).
- **a broker lost and back**: node 3 is stopped while the others take writes and started again; every sealed segment
  must reach three copies again. Both waits are recorded, so the heal pacing cannot slow ordinary recovery unseen.
- **shrinking**: node 1 recreated alone must exit 78, and come back once its list names the three.

Every write acknowledged in phases 1, 2 and 4 must be readable through each node, and the control plane must have
converged. Its own workflow runs it on pull requests that change what the growth goes through, and on demand
(`records_window_s` gives the single node more data to copy).

## Retention

```bash
scripts/docker-retention-chaos.sh
PHASES="kill young" scripts/docker-retention-chaos.sh
```

Retention is the one subsystem that deletes acknowledged data on purpose, so "every acknowledged write is readable" is
the wrong invariant for it. This drill certifies what retention still promises. Segments are 8 KB and the sweep runs
every second, so segments seal and expire within seconds; each phase has a topic and a storage policy of its own, and an
observer reads what the control plane lists of every topic once a second from start to end.

- **kill**: the node that runs an expiry is killed with SIGKILL after the control plane deleted the segment and before
  any replica was. Once the node is back, no node may be left with a directory whose segment the control plane does not
  list.
- **young**: an expiry is stopped before it asks the control plane, a legal hold is placed, and the expiry goes on. The
  delete must be refused. Every record the policy still owed when the hold was placed must be readable, and so must every
  segment the control plane lists, the refused one on all three nodes.
- **slow-group**: a consumer group its policy lists reads far behind the policy's age and within the caps of its pin. It
  must get every acknowledged record.
- **race**: expiry, purges, a time roll and a reshard that moves the topic, at once. Every segment listed at the end must
  be readable and no reader may be wedged, on a topic under load and on an idle one whose only segment is rolled with
  nothing in it before its first record arrives.
- **skew**: node 2 runs with its clock 30 seconds behind, then ahead (libfaketime, in the drill's image only; the
  monotonic clock stays right). No segment may leave while an older one of its range stays.

The window between the two deletes of an expiry is microseconds wide, so the drill loads `scripts/retention_seam.exs`
into the running nodes, which stops one expiry at a chosen point. No build of the broker has that code.

A phase that did not exercise what it certifies fails as well, with a message that accuses no invariant: nothing expired,
no delete refused, no group behind the policy, no topic moved, no segment sealed by the wrong clock. Every wait is a poll
up to a deadline made of the configuration (the sweep and orphan intervals, the minimum age of an orphan, the timeout of a
call), and the run prints the terms before it starts. How long a segment outlived its policy is measured and reported, and
is not a verdict: a pin, a hold, a dead replica and a change of leader all stretch it legitimately.

The `skew` phase has a known failure. The time of a seal comes from the clock of the broker that records it, and the age
rule judges each segment by that time alone, so a broker with a wrong clock does leave holes today. The run prints and
records it (`known_failures` in the result) and does not fail on it, and only on it: in that phase, with the seal times of
every pair inverted. `KNOWN_FAILURES=none` makes it count, which is how a fix is certified.

`RETENTION_MUTATION` proves the phases are not vacuous. It names a patch of `test/support/retention_mutations`, which takes
one guard out of the broker; only the phase that certifies that guard runs, and the run passes when that phase finds the
violation and nothing else went wrong. Its result carries `negative_control`.

| `RETENTION_MUTATION` | What is missing | Phase that must notice |
|---|---|---|
| `no_orphan_sweep` | the sweep of directories without a segment | `kill` |
| `unconditional_delete` | the control plane's refusal keeping the replicas | `young` |
| `no_pin` | the wait for the groups a policy lists | `slow-group` |
| `no_zero_length_guard` | reads going past a segment sealed empty | `race` |

The result lists, for each topic, the segments expired and purged and the largest gap between the policy's age and the
delete, and for the run the orphan directories found and removed, what each node counted (the records skipped for
consumers among it), and the clocks measured on each node.

## Rolling upgrade and rollback

```bash
scripts/docker-upgrade-chaos.sh
OLD_REF=v0.14.2 scripts/docker-upgrade-chaos.sh
```

The one operation a release has to survive before anyone relies on it: replacing the binary node by
node under load, and then putting the old one back. The drill builds two images. **OLD** is a release,
built from its own tree: `OLD_REF`, or by default the release an operator would be upgrading from. Every
merge is tagged, so when your tree's code (`lib`, `config`, `mix.lock`) is the newest release's, as it is
on `main`, that is the newest release whose code differs (a release that only changed the docs is
skipped); when your tree changes the code, it is the newest release. OLD must serve the stream keys, which
the checker and the traffic speak and nothing else, and no client speaks both them and the keys before them,
so a roll under traffic from a release that predates them cannot be measured at all. (`fetch_range` changed its key and
page format in 0.30.0. The checker, and no other client, falls back to the older key on a node that does not know the
new one, so the drill can roll from the releases before it.) When the release chosen
by default predates them, OLD is your working tree itself, and that release becomes **DATA**, built from its
own tree too, whose data phase 0 (below) carries over; an `OLD_REF` that predates them is refused. A cluster
that starts on OLD has the stream keys switched on, as in every drill, and they stay on through every roll
and the rollback. The oldest release it accepts, as OLD or as DATA, is 0.14.2
for an unsharded run (the first release with every gate the canary exercises and every control-plane
group this tree starts) and 0.16.1 for a sharded one (see below), although no release runs sharded before
the first one that carries the fix for [#136](https://github.com/malachi-hq/malachi/issues/136). The run prints which release it took and why, and records it.

**NEW** is your working tree with `test/support/upgrade_canary.patch` applied, which gives it what no release has yet: a capability and a cluster flag (`upgrade_canary`), a metadata
command at the next machine version, a replication message older builds do not know, and a data format
the flag raises the directories to. Nothing of the canary ships; on every pull request the patch is applied
to the tree and the result compiled, so it never falls behind the code it patches.

Three phases, four when there is a DATA release, each with its own checker window and topic, and every
node keeping its volume across every swap:

- **carry the release's data over** (only with DATA): the cluster starts on DATA under its machine version
  pin, and DATA's own checker, from DATA's tree and speaking the keys DATA serves, writes for
  `PHASE0_WINDOW_S` seconds. Every node then goes from DATA to your tree with no traffic, the pin moves to
  your tree's machine version node by node, and the control plane must follow it. This tree's checker must
  then read, on the stream keys, every write DATA acknowledged, and every Raft group must hold the same
  state on every member: the control plane's log replayed by the newer code, and the data directories the
  release left behind, which is what an upgrade from it has to keep. The three phases below then run on the
  same cluster, with your tree as OLD.

- **roll forward under the pin**: `MALACHI_RA_MACHINE_VERSION` holds the control plane at OLD's version,
  as the [operations guide](operations.md#the-control-plane-machine-version) tells an operator to, and
  each node goes from OLD to NEW. Halfway through, with node 3 on NEW and the others on OLD, the flag
  must be refused naming the OLD nodes, the canary command must be refused and leave the topic metadata
  identical on all three replicas and out of the NEW node's own metadata cache, and an OLD node must have
  counted the unknown replication message instead of crashing on it. On a sharded run (below), with all
  three on NEW the metadata ring is split from four vnodes to five.
- **roll back before the flip**: every node goes back to OLD, which on a sharded run has to bring up the
  vnode the split created. This must succeed.
- **roll forward, finalize, flip, refused rollback**: forward again under the pin, then the pin is
  removed node by node, which moves the control plane to the new machine version, where the canary
  command applies. The flag is switched on, which raises every data directory to format 4, and then
  `verbatim_replication`, under the traffic of the phase. Node 3 is then started on OLD: it must exit 78 with the format marker's refusal, its data directory (the segment
  files and the control plane's state beside them) must be byte for byte what it was, and the other two
  must keep serving. It then goes back to NEW.

The control plane is sharded (four vnodes, split to five) only when OLD itself brings a restarted node's
vnode members back, which releases before the fix for
[#136](https://github.com/malachi-hq/malachi/issues/136) do not: rolled back onto such a release, a sharded
cluster loses each vnode's quorum at its second node, whatever the drill does. On an older OLD the drill runs
unsharded and splits nothing. The run prints which one it chose and why, and records it.

Every swap is certified three ways: acks kept flowing while the node was down (the node is stopped first,
and the count is polled while it stays stopped, before it is recreated), acks kept flowing once it was
back, and a produce through that node alone was clean. Every phase ends with the acked-durability
check and a comparison of every Raft group across its members at equal applied indexes. The run ends by
searching the saved log of every container it replaced for a crash report, and any crash fails the run.
The one exception is a crash an OLD build is known to have, listed in the drill's `OLD_KNOWN_CRASHES` with
the change that fixed it: certifying NEW cannot wait on fixing a release already shipped, but only a crash
someone has read and named is excused, and it is still printed. The same saved logs are searched for a
segment a node fenced in its store while the control plane still called it active: a heal pass that
reconciled one, or could not record its seal, means that segment's range refused every write until then.
Either fails the run when a build of this tree logged it, once for the run with the number of distinct
segments. A roll whose seal failed to record is only reported, since the fence is sent again, and so is
anything a release logged.

Every outage window prints which build each surviving node runs (`survivors: malachi1=NEW malachi2=OLD`),
how long the stop took (`stopped in`), and how long the cluster went without an ack it could see, counted
from the stop, with that wait in epoch seconds (`after 4s wait_start=... wait_end=...`). Each phase prints
how much of its window it used.

`OLD_PATCH` and `NEW_PATCH` apply one more patch to either tree. They exist for the runs that show the
drill catches what it claims (revert a guard and watch it fail); a result recorded with either is marked
`negative_control`, so it can never be mistaken for a certification.

A run takes 40 to 55 minutes: the three checker windows alone are 29 (each phase waits out its window),
on top of three image builds and fourteen node swaps. `PHASE1_WINDOW_S`, `PHASE2_WINDOW_S` and
`PHASE3_WINDOW_S` size the windows; a phase that outlasts its window fails and names the one to raise.
The workflow's `phase3_window_s` input raises the third for a batch of runs dispatched by hand, up to
1080 seconds; such a run is not published.
A run that cannot start (a patch that no longer applies, an image that does not build, another cluster
already running) still writes its result, as failed, and removes the images it built.

## Recording a result

Set `CHAOS_RESULT_FILE` and the harness writes the whole run as JSON alongside its console output:
the certification name, the verdict, the replication factor, every fault injected, the measured
invariants, and the failures if any.

```bash
CHAOS_RESULT_FILE=/tmp/chaos.json scripts/docker-chaos-test.sh
```

The file is written **before** the harness exits, including when it failed, because a failed drill is
exactly the run whose record is worth keeping. Unset the variable and nothing is written.

The [Chaos certification results](../generated/chaos-results.md) page renders exactly this document,
from `benchmark/published/chaos-node.json`, and the [benchmark dashboard](https://malachi-hq.github.io/malachi/benchmarks/) shows
the same run beside the two load tests.

CI keeps that file current: the Publish results workflow runs the node-fault drill on every push to
main and commits its record, failures included. The Rolling upgrade certification workflow runs the
upgrade drill every night and on demand, and publishes the nightly record the same way to
`benchmark/published/chaos-upgrade.json`, rendered as the
[Rolling upgrade certification results](../generated/chaos-upgrade-results.md) page. A second job of it runs the batch
format activation drill and publishes `benchmark/published/chaos-format.json`, rendered as the
[Batch format activation certification results](../generated/chaos-format-results.md) page. No other drill is
published. The storage-corruption
drill also runs in CI (the Storage chaos certification workflow: on demand, weekly, and on pull requests
that touch storage, replication, repair or the drill). It is not a required check, and it publishes
nothing: its JSON and any evidence are uploaded as the `chaos-storage` artifact. The config-deployment
and reshard drills run in CI too (the Config deploy certification and Reshard restart certification
workflows: on demand, and on pull requests that change `mix.lock`, the drill or the harness). Neither
is a required check or publishes anything:
their JSON and any evidence are uploaded as the `chaos-config` and `chaos-reshard` artifacts. The retention drill runs
in CI on pull requests that touch retention, the orphan sweep, purges, the time roll, the read path around a missing
segment or the drill, weekly, and on demand (the Retention chaos certification workflow, artifact `chaos-retention`). Its
four negative controls run only when the drill itself changes (the Retention chaos negative controls workflow). Neither is
a required check or publishes anything.

## Reading a failure

On failure the harness dumps each node's recent error and warning lines **before** tearing the
cluster down. That ordering is deliberate: `docker compose down` removes the containers, and losing
the postmortem to the teardown once cost a full diagnosis round.

Every check reports through `fail` rather than exiting, so a run always reaches its summary and you
see every broken invariant in one pass instead of only the first.

A failed run keeps what only its scratch directory held under `tmp/chaos/evidence/<time>-<commit>/`: the
whole log of each of the three nodes, taken before the teardown, a cluster that never converged included, and the
saved log of every container it replaced (`NN-node-logs`, with `index.txt` naming each step and
`images.txt` its image) and the log of each checker window (`NN-checker-logs`). Set
`CHAOS_KEEP_EVIDENCE=always` to keep them on a passing run too; the upgrade workflow does, and keeps the
artifact 30 days, so a failure can be read against the passing runs before it. Never the run's cookie or
distribution certificates. In CI the node-fault drill uploads them as the `chaos-node-evidence` artifact, on a
failure only and for 14 days, apart from the `chaos-results` that are published.

When an outage wait goes 25 seconds (`OUTAGE_SNAPSHOT_AFTER_S`) without an ack, the upgrade drill asks every
node, in the background, what it sees: its membership live set, each vnode's ra members, the vnodes it runs
coordinators for, its healers' mailboxes and stacks, the checker topic's routes and active segments. The answers
go to `snapshots.log`, kept as `NN-outage-snapshots`. The wait's own verdict does not depend on them. While a
broker is missing, each node's healer also logs one line per pass saying what it saw and sealed.

A checker log has a `PRODUCE` line every ten seconds: values handed out and acknowledged, what routing did
(`routing=`, with `redirects_by` counting each redirect under the refusal that caused it, `sealed` and
`not_primary` included, which the producer otherwise resends silently), the records refused since the line
before by reason (`refused=`) and in all, and the time in epoch seconds (`at_epoch=`). The last line adds
when the window began and was due to end (`started_epoch=`, `deadline_epoch=`). Lined up against an
outage's `wait_start` and `wait_end`, they say whether the checker was producing for the whole wait and
what it was told while it waited.
