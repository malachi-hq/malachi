# Clustering and re-sharding

A single node is the default and needs no configuration. This guide covers running several, and growing
the shard count while they serve traffic.

## Two independent axes

Confusing these is the main source of configuration mistakes:

- **Node discovery** decides which BEAM nodes can see each other. That is libcluster, and it is
  connectivity only.
- **Cluster membership** decides which nodes hold data. That is `MALACHI_LOG_NODES`, an explicit list,
  because Raft membership must be explicit.

Discovery never adds a node to the data plane. A node that joins the Erlang cluster but is absent from
`MALACHI_LOG_NODES` stores nothing.

```mermaid
flowchart LR
  Disc["node discovery (libcluster): can nodes see each other?"]
  Mem["cluster membership (MALACHI_LOG_NODES): which nodes hold data?"]
  Disc -. "connected but not in LOG_NODES stores nothing" .-> Mem
```

> **Analogy.** Discovery is being in the building; membership is being on the payroll. Walking in the door
> (joining the Erlang cluster) does not put you to work, only the roster (`MALACHI_LOG_NODES`) does.

```bash
MALACHI_CLUSTER_STRATEGY=epmd       # or kubernetes, gossip. Absent = single node
MALACHI_LOG_CLUSTER=true
MALACHI_LOG_NODES=malachi@10.0.0.1,malachi@10.0.0.2,malachi@10.0.0.3
MALACHI_LOG_REPLICATION_FACTOR=3
MALACHI_ADVERTISED_HOST=10.0.0.1    # this node as clients reach it: required with peers, not loopback or 0.0.0.0
```

| strategy | for |
|---|---|
| `gossip` | UDP multicast, trusted network only: see the [gossip trust model](../../README.md#gossip-trust-model) |
| `kubernetes` | queries the API for pods matching a selector |
| `epmd` | a fixed list of known hosts |

Give every node the same `MALACHI_LOG_NODES`. On a new cluster the node whose name sorts first forms the control
plane, once every node answers and lists the same nodes, and the others wait for it. What each node logs
meanwhile, and what happens when a node goes down in the middle, is in
[The first formation of a cluster](operations.md#the-first-formation-of-a-cluster).

For Kubernetes use a **StatefulSet**, not a Deployment: each pod needs a stable name so
`MALACHI_LOG_NODES` stays meaningful across restarts.

### Securing distribution

The nodes talk to each other over Erlang distribution, and a clustered node refuses to start unless that is safe:

```bash
RELEASE_COOKIE_FILE=/etc/malachi/secrets/cookie    # the same on every node: openssl rand -hex 32, kept secret
MALACHI_DIST_TLS=true                              # mutual TLS between the nodes
MALACHI_DIST_TLS_OPTFILE=/etc/malachi/dist/dist_tls.conf
MALACHI_DIST_INTERFACE=10.0.0.1                    # optional: epmd and distribution on the private address only
```

The certificate of each node must name the host the others dial it by (here `10.0.0.1`, or a DNS name):
`DIST_CERT_HOSTS=10.0.0.1,10.0.0.2,10.0.0.3 scripts/generate-dist-certs.sh` writes one certificate for all three.
Give distribution a CA of its own. `MALACHI_DIST_TLS=false` accepts plaintext distribution explicitly, with a
warning on every boot; moving a cluster from plaintext to TLS takes a full stop and start, since the two cannot talk.
The README's Inter-node TLS section lists every check. `RELEASE_COOKIE` takes the cookie itself instead of a file. Where
the node keeps it is in [Secrets and the cluster cookie](operations.md#secrets-and-the-cluster-cookie).

## What gets replicated, and how

Two planes, replicated by different mechanisms, which is the design's central decision:

- **Metadata** (topics, ranges, segment placement) rides on `ra`, one Raft group per vnode.
- **Records** are replicated by a purpose-built quorum: the primary ships a batch to its followers and
  acknowledges once a majority of the segment's replicas has **fsynced** it, tolerating ⌊(N-1)/2⌋ slow
  or unreachable replicas ([what an acknowledgement covers](../ARCHITECTURE.md#what-an-acknowledgement-covers)).

Metadata is small, changes rarely and needs linearizability, which is what Raft is good at. Records are
high-volume and sequential, where routing every batch through a consensus log would pay for a second
durable write to no benefit: the segment already *is* the log.

A record's [expiry](produce-and-consume.md#messages-that-expire) is stamped once, by the broker that takes the
append, and replicated with the record, so every replica holds the same one and a failover does not change it.
What differs is the clock each broker compares it with, so keep the brokers' clocks synchronized.

> **Analogy.** Same split as the town-hall minutes versus the warehouse: the minutes (metadata) change
> rarely and everyone must agree; the warehouse (records) takes constant shipments and only needs a majority
> of shelves to confirm storage. See the [two planes diagram](../ARCHITECTURE.md#replication-two-planes).

## Durability and group commit

The baseline is simple and strict: **every produce is fsynced before its ack**. On a single node (rf=1)
that is one fsync on one disk; replicated (rf>1) it is a majority of the segment's replicas each fsyncing
before the ack. You never get an ack for data that only lives in memory.

The cost of that strictness is one fsync per produce, and at high concurrency the disk serializes on
them. **Group commit** is the classic fix: park the concurrent produces briefly, fsync once, then ack
them all; NorthGuard runs this way in production, fsyncing on all replicas every 10ms, 20k records, or
10MB. Malachi implements it as **two independent knobs, one per path**, because the two paths have
different economics:

```bash
# rf=1 (single node): broker-level group commit. Recommended for throughput workloads.
MALACHI_GROUP_COMMIT=true
MALACHI_GROUP_COMMIT_INTERVAL_MS=5        # flush period; also the ~latency each produce pays

# rf>1 (replicated): replication-level group commit. Default OFF; read below before enabling.
MALACHI_REPLICATION_GROUP_COMMIT=true
MALACHI_REPLICATION_GROUP_COMMIT_INTERVAL_MS=10   # its own flush period, decoupled from the rf=1 one
```

The two intervals are deliberately separate knobs: tuning the single-node flush period never silently
retunes every replica's fsync cadence, and vice versa.

With `MALACHI_GROUP_COMMIT=true` on rf=1, concurrent produces coalesce into one fsync per interval and
the reply still only comes after their batch is durable. Measured on a saturated node it multiplies
small-batch throughput several times over for ~the interval of added latency. Turn it on unless your
workload is latency-critical single-digit-milliseconds.

With `MALACHI_REPLICATION_GROUP_COMMIT=true` on rf>1, the same coalescing happens on **every replica**:
the primary buffers and pushes immediately, each follower buffers too, and on each flush tick every
replica does one fsync covering all batches since the last tick, then acks cumulatively; the produce
ack still waits for a durable majority. These are the coalescing triggers NorthGuard uses, and whether it
helps **depends on the shape of your load**, which is why it defaults to off:

- **Turn it ON when many producers hammer the same ranges on fsync-bound disks.** Example: hundreds of
  producers writing to a handful of hot topics, storage where fsync costs milliseconds (HDDs, network
  volumes, dense SSDs under queue pressure). Dozens of batches land on each range per tick, so each
  replica pays one fsync for all of them instead of one each: that multiplication is the win, and it is
  the fleet regime NorthGuard built for.
- **Leave it OFF when load spreads thin across many ranges.** Example: a microservices fleet writing to
  hundreds of topics with a few producers each on NVMe. Each range sees ~1 batch per tick, so there is
  nothing to coalesce: every produce just waits for the tick and throughput drops. Measured on exactly
  that shape: a 3-node rf=3 cluster went from 114k rec/s (per-batch fsync) to 65k with coalescing on.

Rule of thumb: enable it when **batches per range per interval is well above 1** and fsync latency is a
real cost on your disks; verify by watching produce p50 against throughput after flipping it. The two
knobs are deliberately decoupled so the rf=1 win never drags the replicated path along with it.

## Sharding the control plane

With one Raft group for all metadata, that group is a bottleneck. Vnodes shard it:

```bash
MALACHI_LOG_VNODES=8
MALACHI_LOG_VNODE_REPLICATION_FACTOR=3
```

Each vnode owns an arc of the hash ring and runs its own Raft group. A topic's metadata lives in exactly
one vnode, chosen by hashing.

Set it when the cluster is formed. A control plane that already ran unsharded is not converted in place:
a node whose unsharded metadata ran refuses to start sharded (exit 78), because the topics' metadata
would no longer be read and the orphan sweep would delete their segments. To shard, form a new cluster
and move the data with a client; see *Recovering a single node* in the operations guide, which lists
every refusal.

```mermaid
flowchart LR
  One["one Raft group for all metadata (a bottleneck)"] --> Many["vnodes: many Raft groups, each owns an arc of the ring"]
```

> **Analogy.** One clerk stamping every form is a queue that only grows. Vnodes are many clerks, each owning
> a drawer of the filing cabinet, so requests for different topics are handled in parallel.

## Growing the shard count

When 8 vnodes are no longer enough, grow while running:

```bash
mix malachi.reshard --to 16
```

Each added vnode is created by **one split**: the vnode owning the largest arc is split at its midpoint,
a new Raft cluster starts, and the displaced topics' metadata migrates to it, fenced and copy-first. The
new ring is then published and gossiped so every node routes to the new shard.

```mermaid
flowchart LR
  R["one full range (a full shelf)"] --> R1["range 1 (first half)"]
  R --> R2["range 2 (second half)"]
```

> **Analogy.** Splitting a range is like splitting a full shelf into two: you relabel the catalog so half
> the keys point to a new shelf. No book is moved or recopied, only the catalog (the metadata) changes.

Three properties worth knowing:

- **No existing token moves.** Growth only subdivides, so no topic is relocated except those displaced by
  the one split that covers them.
- **Splits run one at a time**, driven only by the node holding the cluster lease. (The lease is the single
  key to a room: only its holder may start a split or write the ring.) Every ring write carries the
  lease's fencing token, and the store refuses a token older than one it has already seen, so a node that
  lost the lease in the middle of a split is refused as soon as the next holder has written the ring.
  The topic moves themselves are not written through that store, so a split also stops on its own once
  its lease's renew deadline has passed. It undoes nothing then: the split stays pending, and the next
  holder completes it. A split that fails for another reason rolls itself back, one step at a time and
  only while the lease has room for that step's requests (five seconds each, so ten for moving a topic
  back, whose insert must be followed by its fence). With less left, or when a topic cannot be moved
  back or a fence lifted, the split stays pending instead, and the split coordinator keeps retrying to
  complete it while its node holds the lease. A new split is refused while another one is pending,
  re-running a reshard included, until that one completes. What remains is the tail of the last move
  sent before the deadline, which can still land after it; the margin between the lease's duration and
  its renew deadline is what covers it.
- **It is resumable.** The plan is a pure function of the live ring and the target, so if a reshard is
  interrupted, re-run the same `--to` and it continues from where the ring actually is.

Only **growing** is supported. A target below the current count is rejected; draining a vnode into its
successor is a separate, unimplemented operation.

### While a reshard runs

Clients see `:migrating` on metadata writes touching a topic that is being moved, and on any for a topic of the
new vnode's arc (a create, a group's join, a position commit) sent through a node that does not have the new
ring yet. Such a node also answers `:migrating` to a request for the routes of a topic the split took, so a
consumer that starts or reconnects during the reshard waits for them instead of being told the topic does not
exist. Appends and reads of the topic go on through the brokers that hold its segments. This is transient and the
correct response is retry. The bundled clients wait up to five seconds for the routes. The Node consumers retry a join, and leave a
refused commit to the next one, so a run that ends on a refused commit has its last records read again by the
group. No bundled client retries a create: it reports the refusal, and is run again. See
[Produce and consume](produce-and-consume.md#errors-a-correct-client-retries).

### A reshard survives a restart

The ring is **durable**. It is recorded in its own Raft group, written by the same lease holder that
performs a split, and always **before** the change is gossiped: gossip stays the fast dissemination
channel, but it is no longer the only copy. So a reshard is effective for good, not only while the
cluster happens to be up.

At boot each node reads that record, and the precedence rule has no room to guess:

| what the store says | what the node does |
|---|---|
| a ring is recorded | **it wins**, unconditionally, over the environment; a sharded ring over this node's control plane that already ran unsharded **refuses to boot** |
| never held a ring (an affirmative answer) | seed from `MALACHI_LOG_VNODES`, as a fresh cluster, unless this node's control plane already ran unsharded, or its log directory holds segments the operator did not adopt (`MALACHI_ADOPT_ORPHANED_LOG_DIR`): then **refuse to boot** |
| cannot answer yet | wait, then **refuse to boot** |

The third row is why the store is a Raft group rather than a file per node: a missing file cannot tell
"fresh cluster" from "I lost the record", and only the first may fall back to the environment. A node
that cannot read the ring does not know which vnode owns which arc, so it refuses to serve rather than
guess. The wait before refusing is `MALACHI_LOG_RING_BOOT_TIMEOUT_MS` (default 60s), sized for the
ordinary full-cluster restart where the first node up has no quorum until a second joins.

> **The environment never wins.** If you lower `MALACHI_LOG_VNODES` after re-sharding, the recorded ring
> is used anyway and the divergence is logged at warning level with both counts. Editing that variable
> describes a cluster that no longer exists; honouring it is exactly what would orphan the migrated
> metadata.

To see what a node is actually routing by:

```bash
mix malachi.ring --show
```

It prints the recorded version, each vnode with its token and placement, and any split still pending.

There is no bootstrap circularity here, though it looks like there could be: the ring says where the
**metadata** vnodes live, while the group that stores the ring takes its membership from the static
`MALACHI_LOG_NODES`. The layering is `MALACHI_LOG_NODES` → the ring store → the metadata vnodes, and
only the first boot of a brand-new cluster seeds from `MALACHI_LOG_VNODES`.

## Growing a single node

A single node grows into a cluster in place: start the new nodes with the full `MALACHI_LOG_NODES`, restart
the single node with the same list, and its control plane adds them. The steps, what each store does, and
what to watch are in [Growing a single node into a cluster](operations.md#growing-a-single-node-into-a-cluster).

## Rebalancing

On a sharded control plane (`MALACHI_LOG_VNODES` above 1), placement is rendezvous (HRW) hashing, so
adding or removing a node changes the desired placement of some vnodes' Raft members. Two things happen without anyone asking: a node that joins can be chosen for new
segments from their next roll on, and the leader of each vnode replaces a lost **segment** replica on
another live broker. What does not happen by itself is moving a vnode's **members**, including replacing
one that a dead node held: that is planned and committed by the lease holder, and it is **manual by
default** (the reasons and the cost are in the
[architecture notes](../ARCHITECTURE.md#known-divergence-who-replenishes-the-replicas-of-a-vnode)):

```bash
MALACHI_AUTO_REBALANCE=true
MALACHI_AUTO_REBALANCE_INTERVAL_MS=30000
MALACHI_AUTO_REBALANCE_STABILIZATION=3
```

With auto-rebalancing on, the lease holder computes a plan each tick and commits it only after the plan is
**non-empty and identical for `STABILIZATION` consecutive ticks** (default 3: the third tick that sees it,
so 60 seconds after the plan first appears). A node that flaps, briefly suspected then alive again,
therefore never moves data: the plan changes, the counter resets, nothing commits.

> **Analogy.** Placement is a seating rule everyone computes the same way, so when a guest arrives or leaves
> only a few seats change, not the whole room. And before moving anyone's belongings, the host waits to be
> sure the guest really left (the stabilization ticks), so a quick trip to the restroom does not get their
> seat cleared.

## Next

For the dashboard, metrics and TLS, see [Operations](operations.md).
