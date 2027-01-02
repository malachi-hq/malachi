# Architecture

Malachi is a CP (consistent, partition-tolerant), horizontally scalable **log broker**, written entirely
in Elixir on the BEAM. It follows the public design of LinkedIn's NorthGuard log storage, implemented independently and with no
affiliation with LinkedIn: clients speak topics, keys, and
positions in a range's history, never a fixed partition count, so the broker can split, merge, and
restripe its storage underneath without breaking them. The control plane (metadata) is replicated by quorum through Raft (the
`ra` library); the data plane (records) uses its own quorum replication; cluster membership uses SWIM.

This document describes how the system is built and the reasons behind the load-bearing choices. For how to
use it, see the guides; for the auth design, see the [auth ADR](AUTH_USER_MANAGEMENT.md).

## The log model

```
Topic   ── a named collection of Ranges covering the whole keyspace
 └ Range  ── a log for a contiguous band of keys (active | sealed)
    └ Segment ── the unit of replication: a sequence of records (seals at 1 GB / 1 h / on failure)
       └ Record ── key + value + headers (bytes), at a logical offset within the segment
```

A record's key hashes to a position in the topic's keyspace, and that position falls in exactly one range.
Records with the same key land in the same range and are ordered relative to each other.

**Range split and merge are purely logical metadata operations.** Segments are never physically combined or
copied; a merge happens only between buddy ranges (buddy-allocator style). Total ordering is preserved
through happens-before on splits and merges. A consumer holds its position as an opaque token
(`Malachi.Position`) that names `{source_index, offset}`: an offset in one source of the range's history,
which lists the range's ancestors oldest first and then the range. A split only extends that history, so a
token read in a parent is taken by its children and names the same record there; a merge lists both
buddies, so a token read in one is refused on the merged range. Either
way a consumer of the new ranges starts from the start of their history, so it reads its share of the
ancestors' records again: at least once, never lost (decision 4).

This is the departure from partition-and-offset systems like Kafka, where the client-visible partition is
`hash(key) mod partitions`, so raising the partition count relocates a key and breaks its per-key ordering.
Here **same-key ordering survives resharding**. The key hashes to a fixed range whose single primary
serializes appends; a split applies a **seal-first fence** in two layers, the parent range sealed in the
metadata (atomic, inside the split command) and the parent's write head closed in the **data plane** before
either child accepts a write, so a node that has not yet seen the split is refused rather than writing into
a range that is already history; and a read of a child chains **cross-epoch**, draining the parent's sealed slice of the
keyspace oldest-first before the child's own records. So a key stays in one child and its history reads in
order straight through the split, with no partition count for a client to have frozen into its assumptions.

```mermaid
flowchart LR
  P["parent range (active)"] --> S["seal-first: parent sealed before children write"]
  S --> C["child range (new writes)"]
  C --> R["cross-epoch read: parent's sealed slice oldest-first, then the child"]
```

## Storage layer

Storage is a pluggable behaviour, `Malachi.Storage.SegmentStore`, so the on-disk format is decoupled from
any one implementation. A store opens or recovers a segment, appends batches of records, `sync`s (fsync)
before the write is acked, `read`s a range of records, `seal`s a segment to make it immutable, and decides
when to seal (by size, age, or on failure). See the module for the full callback set.

The shipped implementation is pure Elixir: `:file` in `[:raw, :binary]` mode, batching by roughly 10 ms / N
records / N bytes, an `fsync` before every ack, and a sparse index. A native store (a Rust NIF with
`O_DIRECT`, aligned buffers, and an application-level cache) is a possible future optimization; it is
justified by the latency tail and page-cache behaviour under many concurrent segments, not by throughput.
On the storage critical path the pure BEAM sustains hundreds of MB/s with durable fsync, well above the
tens of MB/s per broker the workload calls for, so throughput is not the bottleneck. Reproduce the
measurement with `mix run benchmark/storage_viability.exs`.

```mermaid
flowchart LR
  A["active segment (taking appends)"] -->|"full: by size, age, or failure"| S["sealed segment (immutable)"]
  A -->|"a new one rolls"| A2["new active segment"]
```

A segment frames its records in one of two formats, decided once when the control plane registers it and
never mixed inside it (`Malachi.Log.Frames`):

- **record**: one frame per record, each with a CRC32 of its payload (`Malachi.Log.Record`);
- **batch**: one frame per batch, with one CRC32 over the batch (`Malachi.Log.BatchFrame`). The payload is
  the same entries a producer sends on the wire (`Malachi.BatchCodec`), uncompressed or zstd, so a batch can
  be stored, replicated and served as it came. The base offset sits outside the CRC so the primary stamps it
  without computing the checksum again, and every scan checks that each batch starts where the previous one
  ended, which is what catches a flipped bit there.

Which one a new segment gets is the cluster flag `batch_format` (see the
[operations guide](guides/operations.md#the-batch-storage-format)), read once when the segment is registered. A change of
the flag reaches a range when its next segment opens.

The format travels with every write: the frontend that registers a segment records its format in the control
plane, passes it to the primary, and the primary's push carries it to the followers, so every replica writes
the frames the control plane named. A reader takes the format from the magic of a file's first frame.

What replicas are compared by is the **logical** size: what the records weigh in the record frame, whatever
format stores them. Two copies that hold the same records answer the same number however each stores them,
which is what lets a compressed copy be checked against the size recorded at seal time. The bytes a segment
takes on disk are recorded beside it at seal time for a batch segment, and that stored size is what a
retention size limit counts, since the limit exists to bound the disk. When a segment seals, its store writes
a manifest beside it (`Malachi.Log.Manifest`): record count, logical size, logical hash and stored size, so a
sealed file answers its logical numbers without a scan. A copy whose own store never sealed it (a follower's,
since a roll fences the primary) is scanned the first time it is measured, and the scan's numbers are kept as
its manifest, so the next measure is a stat again. The manifest is believed only while the file still
has the size it describes; the scrub always rescans and rewrites a manifest that disagrees with its file.

Every frame carries a CRC32, which the store checks whenever it decodes a frame. That is only a *passive*
guarantee: a sealed segment is immutable and nothing re-reads it, so
corruption at rest stays invisible until a consumer happens to need that exact record, and then it does
not surface as an error but as a short read (the read bound comes from the control plane's record count,
so the damaged copy simply stops producing records). `Malachi.Cluster.Scrubber` closes that: on every
node, on a slow cadence, it re-verifies the checksums of the sealed segments it stores
(`Malachi.Log.verify/2`, a read-only scan that never repairs or truncates) and rebuilds a damaged copy
from a replica that still verifies, moving itself out of the read path first when it is the primary. A
copy that will not decode is a lost replica, so the same re-replication clock applies to it. The one
rule the repair never breaks: the local copy is not deleted until a peer has confirmed a copy that is
both intact and *complete* against what the control plane recorded at seal time, because a partially
readable copy beats no copy, and beats a shorter one. A rebuilt copy is written back piece by piece (as
records, or as the source's own frames, see [Records or frames](#records-or-frames)), so it comes back without a seal marker, as any replica copy whose own log never rolled does. The repair then
seals it again at the length the control plane recorded, so the copy is fenced like the copies it was rebuilt
from; if that seal cannot be made, the copy is latched as failed and healing replaces it. A failed catch-up or
verify after the delete latches it the same way. If the latch itself does not answer in time, the copy is removed instead. If that removal does not answer
either, the copy stays in place, unfenced, until a later scrub pass retries the latch, and a restart loses that retry. The scrub does not copy a missing replica back: the heal pass does, once every replica of the segment is live. See the operations
guide for the knobs and cadence.

A copy can also hold more bytes than its seal allows, for example a replica that kept a preallocated tail
or a write past the seal. The settling pass brings such a copy down to the length the control plane recorded
and fences it there. A copy that holds fewer records than its seal names is handled differently: the pass
fences it at the length it holds, which the control plane never recorded, and reports it as not settled. The
integrity pass fills in place a copy whose bytes are below the recorded size, when every replica of the
segment is live, the segment is not under-replicated, and a copy at or above the recorded size exists to copy
from, and no replica's latch state is unread this tick, the copy is not latched as failed (a latched copy is replaced
instead, or, with no spare broker, kept
behind the healthy replicas), and its durable end is short of the recorded end. A copy whose records are all
present but whose bytes are short is reported as integrity suspect and left to the scrubber, which
revisits each sealed copy about weekly on a node with 10k sealed segments (see the operations guide).
This fence at a length the metadata does not carry is a divergence from NorthGuard,
where the seal the control plane records is the only one a copy carries. A copy whose bytes stay above the
recorded size, holding exactly its seal's records, is returned in the probe's unsettled list until it is
confirmed, on every pass in which its segment is fully live, not under-replicated and the copy is not latched,
unless its segment's latch state is unreadable or its own probe times out on that tick, because a sealed size is
immutable, so no pass corrects it; the confirmation records that the copy is settled and it is not selected
again.

> **Analogy.** A segment is a notebook: you keep writing on the current page until it is full, then you
> close that notebook for good (seal it, never edited again) and open a fresh one. Because closed notebooks
> never change, copying them to another node is safe.

## Metadata: DS-RSM over `ra`

Metadata (topics, ranges, segments) lives in a **directory of sharded replicated state machines**:

- A **vnode** is a Raft group (an `ra` cluster) holding one shard of the metadata.
- A **coordinator** is the vnode's leader; it carries the business logic: sealing or deleting a topic,
  splitting or merging a range, choosing segment replica sets, and healing under-replicated segments.
- **Consumer groups** are coordinated on the same leader (`Malachi.Consumer.GroupCoordinator`): it
  assigns a topic's ranges across a group's members and checks their commits, and the checkpoints with
  the fence that orders them (each group's epoch and each range's last committed generation) live in the
  vnode's Raft state. NorthGuard gives this to a separate client management layer, its Conductor, with
  checkpoints in their own store; Malachi keeps it with the topic's metadata, so a checkpoint and the
  fence that guards it are written in one Raft log.
- vnodes sit on a hash ring (consistent hashing) keyed by topic name. NorthGuard also places a range by
  the hash of the range itself; Malachi keeps a topic's ranges and segments on the topic's vnode for now
  (`Malachi.Cluster.DSRSM`, and `Malachi.Metadata.segment_routing_topic/1`, the one function that decides
  a segment's owner). A vnode's position on the ring is stable even as its Raft replicas join and leave,
  and a vnode can **split**, breaking its state into two Raft groups.
- A topic's name is a label, not its identity. A topic created under the name of a deleted one is another
  topic: the delete takes the old topic's ranges, segments and consumer group positions, and the vnode
  remembers the highest range number and group epoch any deleted topic used, two numbers that only go up and
  travel with a split. The new topic is numbered above them, so a segment file, a read position or a
  checkpoint of the old one names nothing in the new one. This holds for a topic deleted at machine version 14
  or later; one deleted by an earlier build left its groups' positions, and its range numbers are used again.
  ACLs are granted by name and apply to both.

```mermaid
flowchart TB
  subgraph ring["Hash ring (metadata sharded by topic)"]
    V1["vnode A (a Raft group)"]
    V2["vnode B (a Raft group)"]
    V3["vnode C (a Raft group)"]
  end
  V1 --> L1["coordinator = leader, does the work"]
  V2 --> L2["coordinator = leader"]
  V3 --> L3["coordinator = leader"]
```

> **Analogy.** Each vnode is a small committee that votes on its own slice of the metadata. The chair (the
> leader, called the coordinator) carries out what the committee agrees on. Sharding means many small
> committees instead of one giant meeting that everything has to wait on.

Because that position is stable while the replicas move, a node decides what to coordinate from **two**
sources, and never from one: the gossiped ring says which vnodes exist, and `ra` says which of them this
node holds a member of and leads. `Malachi.Cluster.VnodeCoordinatorManager` re-reads both every few
seconds, so a vnode this node gains after boot, whether a rebalance added it as a member or a split
created it, starts coordinating without the node restarting. A ring it cannot read leaves the
coordinators it already runs alone, because stopping them all is worse than waiting for the next read.

### A vnode refuses the arc it gave away

In NorthGuard the vnode that owns a region of the ring is the one responsible for its metadata. A vnode
split enforces that on the vnode it takes an arc from: before any topic is listed to move, the arc is
recorded in that vnode's own Raft log (`{:cede_arc, arc}` in `Malachi.Metadata`), and from then on the vnode
answers `{:error, :migrating}` to a command on a topic of the arc that it does not hold. A broker whose
gossiped ring lags behind the split therefore cannot create a topic there, open a group or commit a
position: the client retries until the broker has the new ring. A split that is undone gives the arc back.

The recorded arcs also tell that broker what its own reads mean. The vnode it asks no longer holds the moved topics,
which looks the same as their having been deleted, so a request for the routes of one is answered `:migrating`
(`Malachi.Routing.read_topic_metadata/1`), and the broker's metadata cache keeps what it had of them until the new
ring arrives (`Malachi.Cluster.DSRSM.retain_ceded/2`), when they move to their new vnode in the cache as well. Without
that, appends to a healthy topic are refused for as long as the broker's ring is behind.

Two things it does not cover. A vnode knows only the arcs it ceded, not the one it owns, so a command sent to
a vnode that never owned the topic is still applied. And a vnode ceded nothing in a split made before
machine version 13, or while an upgrade to it was not finalized (the split logs a warning then).

The destructive consumer is guarded against what is left. Before the orphan
sweep (`Malachi.Retention.OrphanSweeper`) removes a directory whose segment the owner does not list, it
asks every vnode on the ring (`Malachi.Cluster.ReplicatedDSRSM.known_segments/3`); a segment another
vnode lists is held, never removed. That read can only prevent a removal, never cause one, and it costs
liveness: while any vnode is silent, a pass with a real orphan to decide is skipped. It is what keeps the
acknowledged data of a topic misrouted in one of those two ways on disk.

The metadata state machine is `Malachi.Cluster.MetadataMachine` (`@behaviour :ra_machine`). It is a pure
function of its input: it never reads the wall clock, configuration, or `node()`. Anything time- or
config-dependent travels inside the command, and the machine reads the `meta.system_time` its server feeds
it. This keeps every replica deterministic, which is what Raft requires.

## Membership: SWIM

Broker membership uses SWIM: random probing for failure detection plus infection-style dissemination. It
spreads only **minimal global state**: each broker's host, port, and attributes, plus vnode boundaries,
leader, and term for routing. Everything larger stays in the per-vnode Raft groups.

## Replication: two planes

Replication is split deliberately, because metadata and records have opposite shapes:

- The **control plane** (metadata) runs over `ra`. Metadata is small, changes rarely, and needs
  linearizability, which is exactly Raft's strength.
- The **data plane** (records in segments) does **not** go through `ra`. `Malachi.Cluster.ReplicationServer`
  ships each batch from the primary to the followers as pipelined, windowed replica-appends and
  acknowledges the write only once a majority has `fsync`ed it, tolerating up to ⌊(N-1)/2⌋ slow or
  unreachable followers and returning `{:error, :no_quorum}` beyond that. Routing high-volume sequential
  records through a consensus log would pay for a second durable write and gain nothing, because the
  segment already **is** the log. Fsyncs can be coalesced (group commit, the NorthGuard triggers of
  10ms/20k records/10MB) at two independent levels: broker-level for rf=1 (`MALACHI_GROUP_COMMIT`) and
  replication-level for rf>1 (`MALACHI_REPLICATION_GROUP_COMMIT`, default off because it only pays when
  many producers share hot ranges on fsync-bound disks; see the
  [clustering guide](guides/clustering-and-resharding.md#durability-and-group-commit) for the decision
  rule with examples).

```mermaid
flowchart LR
  subgraph control["Control plane: metadata (over ra)"]
    M["small, changes rarely, everyone must agree (linearizable)"]
  end
  subgraph data["Data plane: records (own quorum)"]
    D["huge, constant, ack once a majority has fsynced it"]
  end
```

> **Analogy.** The control plane is the town-hall minutes: they change rarely and every council member has
> to agree before a line is written. The data plane is the warehouse: shipments arrive constantly, and one
> only needs a majority of the shelves to confirm they stored it before signing off. Different jobs, so
> different rules.

### Records or frames

The primary encodes a batch once, for its own disk. What it then sends each follower has two shapes. A batch segment
always goes as frames. For a record segment the cluster flag `verbatim_replication` chooses (see the
[operations guide](guides/operations.md#cluster-flags)):

- **Flag off: records.** The push carries the records, uncompressed, and every follower encodes them again.
  This is the shape every release knows.
- **Flag on: frames.** The push carries a *run* (`Malachi.Log.FrameRun`): one or more whole, contiguous frames
  of the segment's format, as one binary, with their first and last offsets and record count. A follower
  encodes nothing. It checks the run and writes the bytes it was sent. The one
  case that decompresses is counting the expiry stamps of a compressed batch, when the primary did not say the run
  has none; batches are stored uncompressed today.

Catch-up, healing's backfill and the scrub's repair follow the same rule through `Malachi.Cluster.Catchup`: for
frames they read the source's committed frames (`Malachi.Cluster.ReplicationServer.read_frames/5`, at most 256 KiB and always at
least one frame) and write those bytes on the target. What a consumer is sent does not depend on the flag
([serving consumers](#serving-consumers)).

What makes it safe to write bytes another node encoded:

- **The receiver checks before it writes.** Every frame's CRC32, that the frames follow one another from the
  offset the run claims (which also covers a batch's base offset, outside its CRC), that the last offset and the
  count match, and that nothing is left over. A run that fails any of it is answered `:bad_frames`: nothing is
  written, the copy stays in service, a warning is logged, and catch-up fetches the range again.
- **The source checks what it reads from disk**, so damage there is reported, not copied. It does not take the
  source's copy out of service: a follower that lags behind a damaged primary on a segment still active recovers
  once that segment is sealed and the scrub repairs it, as it does with records.
- **A push is never cut to fit.** One the follower already holds in full is acknowledged and writes nothing; one it
  holds only in part writes nothing and goes through catch-up.
  A copy whose end falls inside one of the source's batches (one made from records can) takes the rest of that
  batch as records and continues with frames.

With the flag on from a segment's first record, its committed frames are the same bytes on every replica. Files
can still differ: each node preallocates and rolls its own. A repair bounded by a sealed end that falls inside a
batch encodes that last batch again, and then the records are the same on every copy while the compressed bytes
are only as equal as the zstd of the two nodes.

Every node accepts both shapes always, whatever the flag says, so a node that sees the flag earlier than another
and the pushes already in flight when it is switched on need no coordination.

### What an acknowledgement covers

A produce is acknowledged once a strict majority of the segment's replicas has fsynced the batch:
`Malachi.Cluster.ReplicaTracker.quorum_size/1` is `div(n, 2) + 1`, and `Malachi.Cluster.ReplicationServer`
replies to the producer as soon as `Malachi.Cluster.ReplicaTracker.committed?/2` covers the batch's last
offset. Producer streams follow the same rule. With three replicas an ack means at least two copies are on
disk; the third keeps up through the next pushes or through catch-up. A follower that was down for the last
pushes of a segment nothing writes to any more has no next push: the healing pass finds its copy behind the
primary's at the same place twice in a row and asks it to catch up (`Malachi.Cluster.StalledFollower`).

- **What it guarantees.** An acknowledged record survives the loss of up to ⌊(N-1)/2⌋ replicas, so with
  three replicas any one node. When a primary fails, its segment is sealed at the highest durable end among
  `n - q + 1` answering replicas, and that set always includes one holding every acknowledged record (the
  argument is in the [log model guide](guides/log-model.md#what-the-guarantee-does-not-cover)).
- **Under replication group commit** (`MALACHI_REPLICATION_GROUP_COMMIT`, off by default), a batch is
  acknowledged once a majority holds it durably AND the primary's own flush tick has made it durable there,
  so the primary has on disk everything it acknowledged. The followers can still flush first; their acks
  then wait for that tick. If the primary's flush fails, the batches it has not answered get the storage
  error, and its copy is taken out of service.
- **A storage error on a parked batch is indeterminate**, in either mode. When a primary's copy fails for
  any reason (for example a later write in durable mode, or the flush tick under group commit), every batch
  still waiting for its quorum gets the storage error. A batch already pushed may be on a follower, and the
  heal pass's seal, at the furthest end a surviving replica reports, keeps it even when only one replica
  holds it, so a producer that retries may store it twice. A batch still queued behind the replication
  window was never pushed, and its error is definite.

NorthGuard waits for every replica's fsync before it acknowledges; Malachi acknowledges on a majority, and
its seal rule is built on that quorum. Acknowledging on every replica is tracked in #360.

## Client protocol

The wire protocol is length-framed binary, owned by `Malachi.Wire`: `<<len::32, body>>` carrying
`<<api_key::16, correlation_id::32, payload>>`. The `correlation_id` matches each response to its request,
so a connection pipelines without a session layer. The protocol covers routing, the log, consumer groups,
authentication (password, mTLS, token), and per-topic ACLs across its api_keys.

```mermaid
flowchart LR
  L["len (32 bits): how long the frame is"] --> K["api_key (16): which operation"]
  K --> C["correlation_id (32): the request's number"]
  C --> P["payload: the operation's arguments"]
```

> **Analogy.** The `correlation_id` is the number you take at a bakery counter. You can place several orders
> without waiting, and each tray comes back tagged with your number, so replies match requests even when
> they arrive out of order.

- **Metadata operations are unary** (one request, one response): create, delete, topic metadata, segment
  metadata. Any broker can act as a proxy and route to the vnode leader using the gossiped state.
- **Clients route themselves.** A client reads the cluster's minimal state from any node (`cluster_state`:
  every broker with the address it advertises, `MALACHI_ADVERTISED_HOST`), resolves a topic to its ranges
  and each range's active segment and primary (`topic_routes`), and then writes and reads each range at
  the broker that leads it. No node forwards records for another: a stream opened elsewhere is answered
  `moved`, and an append that reaches a broker that does not lead the segment is refused `not_primary`
  with nothing stored, so the client reads the routes again and sends it where they say.
- **Data operations are streaming** (produce, consume, replication) with pipelining and windowing for flow
  control: a producer stream per range with a window in appends and inflated bytes that the broker
  grants and adjusts on every ack, a consume stream per range with a credit window in records, and group
  membership on unary keys beside them (`join_group`, `group_heartbeat`, `commit_offsets`).

### Serving consumers

The connection process of a consumer builds its pages; the server that takes a node's writes
(`Malachi.Cluster.ReplicationServer`) only hands it stored bytes, and for sealed history often not even that. How a
page is served is this project's own design, with what it guarantees, and not something taken from a description of
NorthGuard.

**What goes out.** Where every record of a stored batch is the reader's to read, the page carries the batch as it is on
disk, unopened, with the offset of its first record beside it and, for a reader that starts inside the first batch, how
many of its records to skip. Nothing is decoded per record, so the cost of a page does not grow with the records in
it. A batch never leaves whole when part of it must not be read. `Malachi.Broker.ServePath` decides, and answers "build
it" for anything it does not know:

| What it looks at | Leaves as stored |
|---|---|
| the history the batch is from | the range itself, or an ancestor whose keys are all the range's (a merge's halves, never a split's parent) |
| the segment's format | `batch`: a record segment has an offset in each frame |
| lost offsets | none declared in the segment |
| expiry | the segment holds no record with a TTL, by its seal or by the count its primary keeps |
| a purge, the durable end, the sealed end | none of them falls inside the batch |
| the batch's codec | one the reader accepts |
| its size | within the bytes the reader asked for |

Otherwise the connection opens the batches it needs, leaves out what is not the reader's, and sends one batch in which
every record carries its position. `malachi_consume_pages_total` counts pages by which of the two they were and why.

**Where it is read.** A sealed segment never changes, so the connection reads it from this node's own files when they
can be vouched for: the copy is in the segment's replica set, it carries the seal marker, and its manifests add up to
exactly the records and bytes the control plane recorded at the seal (`Malachi.Log.SealedReader`). Offsets are looked up
in the index at every read and no place in a file is kept between two pages. Anything that does not add up sends that
stream back to the server for that segment, which asks each copy in turn; a failure is never taken for the end of the
data. An active segment is always read through its primary's server.

The frames are followed by their headers when they are read, and their CRCs are checked once, by the connection, before
anything of them is used or sent.

**What bounds it.** A node keeps a limited number of files open for consumers and reserves memory for batches above
1 MiB (`Malachi.ConsumeLimits`); past the first limit reads go through the server, past the second they wait. The
memory is reserved while a batch is read and opened, not while its page is written to the socket. A stream
keeps one file open, for up to 30 seconds. The bytes still pass through the BEAM: sending a file's pages straight to a
socket (`:file.sendfile`) is not implemented.

## Placement and policies

A storage policy is a name plus a retention rule plus placement constraints. A constraint is an expression
over **attributes**: opaque key/value pairs that operators attach to brokers. This generalizes rack and
data-center awareness without the core needing to understand what a "rack" is; the same mechanism decides
segment replica sets and vnode replicas.

The **definitions** are an administrative object of the cluster, replicated in their own Raft group beside
the user, lockout and ACL stores, because an administrator defines them once for the cluster rather than
for a vnode. What a topic keeps is the **name** it points at, in its own metadata, so the binding travels
with the topic when a vnode split moves it while the definition stays put. A topic pointing at a name no
definition backs is **not** the same as a topic with no policy: the second uses the cluster defaults,
while the first never expires under them at all. Falling back would delete, on every replica and with no
way back, exactly the data a more permissive policy was written to keep. So an unresolved name holds disk
until an operator fixes the binding, and by default it holds all of it: the cluster limits do not apply
and nothing else replaces them. A setting of its own adds an optional age backstop, left unset on purpose
because that bound is a retention decision, and a metric of its own names the topic on every sweep. The
operations guide covers both.

A policy can also list **consumer groups**. Retention then works out, from the positions those groups
committed and the ranges each one descends from (`Malachi.RangeHistory`, `Malachi.Retention.ConsumerMarks`),
which sealed segments they have not read, reports how far behind they are, and, when the policy sets both of
the pin's caps, keeps those segments past the age, size and record count rules until a cap releases them.
The pin only ever takes away from what the rules picked, so a sweep with it expires a subset of what it would
without it. A quota on the same backlog refuses appends: each node measures the topics under one from its own
view of the control plane (`Malachi.Retention.BacklogQuota`) and the append path makes one table lookup, so
no append asks the control plane anything. Both are off until a policy sets them. They rest on checkpoints
held inside the cluster; the NorthGuard talk describes retention by the administrator's policies alone and
keeps consumer checkpoints outside the cluster, so this is Malachi's own.

A **message TTL** is the one rule that looks at a record. The broker that takes an append stamps each message
with the time it expires (`Malachi.Log.Expiry`), from a reserved header or the topic's policy, and the stamp
is stored as a header, so the record and batch formats do not change. A consumer read drops what has expired
beside the filter by key slice, and walks a bounded number of records per page. Stores count the stamps as
they write, the fence reports them, and the seal records the segment's expiry in the control plane: `:none`,
`:some`, or `{:all, latest}` when every record has one. Only the last lets retention remove the segment,
whole, and whatever could not be measured is `:some`. A restart counts the segment it goes on writing only up
to the first record without a stamp, so a topic without TTL does not pay for a search of its records; that
segment then seals `:some` and not `:none`. Retention loses nothing by it, since one such record already keeps
the segment from expiring whole; its reads keep going through the filter. The policy is read in a task beside
the broker's loop, and an append waits for it only when the value held is missing or 30 seconds old. A policy
the local replica does not hold is confirmed with the leader of the policy group, one Raft group for the whole
cluster and not the topic's vnode: a replica that is behind would otherwise pass for a policy that sets no TTL,
and a record stored without its lifetime never gets one. While that group has no leader, a broker that holds no
value for such a policy refuses the appends of the topics bound to it, however healthy their vnode is. A topic
without TTL pays a check of its records' headers. The TTL a producer asks for can so remove a segment before
the topic's `max_age_ms`, and past the pin of consumer groups: no reader could be given its messages any more.
A legal hold still keeps it. **Rule for a read path that serves stored
bytes as they are**: it may do so for a sealed segment only when its seal says `:none`, and for an active one only
when the copy that supplied those bytes reports, with that same read, that it holds no record with a TTL. Anything
else goes through the filter: `:some`, `{:all, _}`, a seal with no expiry in it, and a read that came with no count.
The public NorthGuard material describes retention by policy over whole segments and says nothing of a TTL, so the
headers, the filter and this removal are Malachi's own.

Placement is **deterministic** (raft-safe: every replica computes the same result, with no randomized
tie-break). It honors a maximum skew across domains, a minimum number of distinct domains, and a hard
versus soft distinction for unsatisfiable constraints. Healing prefers surviving replicas, which keeps
churn low.

> **Analogy.** Placement is seating guests at a wedding: spread each family across different tables (fault
> domains) so one mishap does not take them all out, and keep the tables evenly filled (max skew) rather
> than crowding one. The seating rule is fixed, so every planner drawing the chart lands on the same seats.

### Known divergence: who replenishes the replicas of a vnode

In NorthGuard, replenishing a replication factor needs no external balancer: the vnode coordinators choose
the replacement replica themselves, under the placement policies. Malachi does the same for **segment
replicas**, and does it differently for the **members of a vnode's own Raft group**. Everything below describes a sharded control plane
(`MALACHI_LOG_VNODES` above 1, in a cluster); with a single metadata group there is no lease and no
rebalancing, and one healing and one retention coordinator run for the whole cluster on the membership
leader. The worker that measures consumer group lag runs on the leader of the metadata's Raft group in both.

Segment replicas are replenished where NorthGuard replenishes them. The leader of the vnode that owns a
segment re-replicates it when a replica is lost (`Malachi.Cluster.HealCoordinator`, one per vnode this node
leads, running `Malachi.Cluster.SelfHealing`), choosing the replacement with `Malachi.Cluster.Placement`.
The choice follows the same rule as a new segment's: the attribute the topic's policy spreads over, or the
cluster-wide one (`MALACHI_LOG_SPREAD_BY`) when the policy does not say. The surviving replicas stay where
they are and only the lost ones are replaced, each in the domain the survivors cover least, so a segment
placed before its topic's policy changed keeps its old replicas and only its replacements follow the new
rule; nothing else moves a placed segment. The choice is best effort: healing never refuses a replacement
for domain diversity (a lost replica costs durability), and a healed set that spans fewer domains than
`MALACHI_LOG_MIN_DOMAINS` is reported in a warning. Every new segment picks its replica set over the
brokers alive at that moment, so
a broker that joins can be chosen for new segments from the next roll on, without any existing data
moving.

A vnode's own members are not. Which nodes hold a vnode's Raft members, including replacing a member that
was lost, is planned and committed by one process on the node holding the cluster-wide lease
(`Malachi.Cluster.RebalanceCoordinator`, gated on `Malachi.Cluster.LeaseHolder`). Nothing moves until an
operator calls `Malachi.Cluster.RebalanceCoordinator.commit/1` on the lease holder's node (any other node
answers `{:error, :not_leader}`), unless `MALACHI_AUTO_REBALANCE` turns on
`Malachi.Cluster.AutoRebalancer`, which commits a plan once it has stayed the same for several ticks. The
NorthGuard talk says only that vnode replicas are chosen in a balanced way, not which component moves
them, so this half is recorded as a decision rather than as a measured gap.

What the single coordinator gives: only the lease holder commits, and its commit applies one change at a
time, fail-fast, adding a vnode's new members before removing the leaving ones (`Malachi.Cluster.Rebalance`).
Any node can compute a plan; only the commit is gated. Three limits apply, each tracked:

- **The lease bounds a change in flight in time, without fencing it in the store.** Unlike the ring writes
  of a split, a member change cannot carry the lease's fencing token into a store that refuses a stale one:
  `ra` orders two holders' membership changes, one per group at a time, but refuses neither. So a commit
  runs its plan under the token it was computed under, and before every step, and every request a step
  sends (each role read, the start, each join or leave, each retry, the barrier), it reads the lease again and
  gives the request what remains until the renew deadline as its timeout. A holder whose lease was lost,
  taken back under a new token, or past its renew deadline stops at the next step with `{:lost_lease, step}`
  and undoes nothing, so a change cut short leaves its vnode with an extra member that the next holder's
  plan removes. What stays open is the tail of the last request sent: `ra` follows a redirect to the leader
  with a fresh timeout and appends a request whose caller already timed out, so one join or leave sent
  before the deadline can still commit after it. The margin for that tail is the gap between the lease's
  duration and its renew deadline (five seconds by default). A node with a sharded control plane refuses
  to start unless `duration > renew deadline > retry period > 0`, and warns when that gap is shorter than
  one membership request (`Malachi.Cluster.Rebalance.membership_timeout_ms/0`). A holder stopped by its
  supervisor hands the lease back at once rather than letting it expire, but only when no rebalance commit,
  member repair or split of its node is running and the last one ended more than two request timeouts ago
  (`Malachi.Cluster.LeaseWork`); otherwise the lease expires, and the expiry still covers the tail. A repair
  pass that finds nothing to repair is not counted: listing the members reads, and sends nothing.
- **Add-before-remove leaves one entry's window.** The new member's server starts first, and it joins as a
  promotable non-voter: `ra` counts only voters in the quorum, so while it catches up on the vnode's
  snapshot and log the quorum stays with the members there were, and a new member that dies in that window
  costs the vnode nothing. The group's leader promotes it once its log reaches the join, and the add answers
  only once a settled read (a barrier and a second read, both from the same leader) shows it as a voter,
  within what is left of the lease; only then is the leaving member removed. What stays open is the window
  of that removal: replacing a member on a dead node, from the promotion until the dead member's leave
  commits, the vnode needs three of its four members, one of them the member just caught up, so the window
  lasts as long as committing one entry. A server the group no longer counts that is still registered on
  the new member's node (a member removed while that node was down or cut off) is deleted and created anew
  once a settled read confirms it is not counted, never restarted. A member the group counts as a voter
  with no server on its node, or with a server under another uid, is refused by the plan, and repaired
  outside it (below).
- **It is one process.** The cost is below.

**Members the group counts but whose server is gone.** A node that lost its data keeps being counted by
every group it was a member of, and a counted member with no server takes each of those groups' quorum
down by one. It is never brought back as an empty voter: a server created empty starts at term 0 with no
vote cast and grants its vote to any candidate, since every log is at least as complete as an empty one,
so it could vote twice in a term it voted in before its data was lost and elect a candidate missing
entries the group acknowledged through it. No reading of the group's commit state rules that out, since
the vote it cast is not part of it. The repair (`Malachi.Cluster.VnodeMemberRepair`, on the lease holder,
every `MALACHI_VNODE_MEMBER_REPAIR_INTERVAL_MS`, 10 s by default) goes through the group's commit instead:
it demotes the member with a promotable join under a fresh uid, an entry that commits only with a quorum of
the remaining voters, then creates its server as promotable under that uid, and the group's leader
promotes it once its log reaches the join (`Malachi.Cluster.VnodeMember.repair_member/4`). Without a quorum
of the remaining voters nothing settles and nothing is created, which is the case where no recreation
would be safe either. A counted voter whose server runs under another uid (it acknowledges entries but
never votes) is announced under its own uid the same way. Every member node is asked once per pass which
uids its vnode servers are registered under, a local read there. The repairs run in the rebalance
coordinator's process, under the lease and its fence, so a repair never runs while a plan is committed,
and the member's role is read again, settled, right before the join, so a member a rebalance removed is
never joined back.

**Servers and directories left outside their group.** A member removed while its node was down keeps its
server there, calling elections nobody grants. Every node sweeps its own vnode servers
(`Malachi.Cluster.VnodeStraySweeper`, every `MALACHI_VNODE_STRAY_SWEEP_INTERVAL_MS`, 60 s by default):
one that ra's counters show electing, or promotable, on two sweeps in a row is stopped, the group is read
again, settled, and it is deleted only if the group still does not count its uid
(`Malachi.Cluster.VnodeMember.remove_uncounted/4`). The same sweep looks at the data directory of a uid ra
replaced, one whose vnode name is registered under another uid and under which no server runs, once it has
not changed for `MALACHI_VNODE_STRAY_DIR_MIN_AGE_MS` (10 minutes). ra replaces a name in two cases only the
group can tell apart: after a repair, whose demotion the group committed, the old log is needed by nobody;
after a start that formed the group over a stopped member (a restart that reached the group before the
member was resumed), the group counts this node as it did and the old directory may hold the only copy of
what it acknowledged. So the directory is removed only when a settled read of the group shows this node not
counted, or counted under the uid its name is registered under now
(`Malachi.Cluster.VnodeMember.remove_replaced_dir/5`); otherwise it is kept and reported, for the
operator. A directory whose name is registered under no uid at all is only reported too, since a lost
directory of names looks the same. `MALACHI_VNODE_STRAY_SWEEP_ENABLED=false` turns the sweep off;
the repair of counted members stays on.

During a rolling upgrade, a node still on an older release cannot answer the repair's probe, which is
warned about once and lists nothing for that node until it is upgraded.

What it costs: the plan reads every vnode's membership one vnode at a time on the lease holder, and the
commit applies one member change at a time, each add waiting until its member has caught up and been
promoted, so both grow with the vnode count rather than spreading across the vnode leaders. The repair of
counted members costs the same read on every pass, every 10 s by default and whether automatic rebalancing
is on or not, plus one probe per member node; a vnode with no leader adds up to one membership timeout
(5 s) per node asked. Its repairs run in the rebalance coordinator's process, so a commit waits behind a
pass that is repairing, and the automatic rebalancer skips a tick whose plan does not answer in time
rather than failing. An add whose
member does not catch up within what is left of the lease stops the commit (`:promotion_timeout`); the
leader keeps catching the member up meanwhile, and the next plan orders that vnode last. With automatic rebalancing off, the default, a vnode that lost a member stays one member
short until an operator commits; a member whose node is back but lost its data is repaired without one.

What would reopen it, with the per-vnode decision of NorthGuard or with per-vnode proposals admitted by one
fenced gate: a measurement on Linux, on the lease holder, at 128, 512 and 2048 vnodes, in which any of

- the 99th percentile wall time of one plan exceeds 10% of the automatic rebalancing interval (3 s at the
  30 s default), or
- after a node is killed with automatic rebalancing on, the serial commit that brings every vnode back to
  its replication factor takes longer than the stabilization wait before it (two intervals after the plan
  first appears, 60 s at the defaults), so that the single coordinator, rather than the protection against
  membership flaps, dominates the time to repair, or
- the 99th percentile wall time of one repair pass that finds nothing to repair exceeds 10% of the repair
  interval (1 s at the 10 s default), or a node that comes back without its data is not fully repaired
  within three repair intervals.

These bounds are design choices, written down so the measurement has something to be compared against.
Nothing measures any of them today.

### One node forms the static stores

The stores whose membership is the configured nodes (the users, the lockouts, the ACLs, the storage policies, the
cluster flags, the ring, and the unsharded metadata or the lease) are formed by one node, the lowest name of
`MALACHI_LOG_NODES` (`Malachi.Cluster.ControlPlaneGrowth.former/1`), and only when every configured node answers,
none registers the store and all list the same nodes. `:ra.start_cluster/4` creates a member on every node and
deletes them when no leader comes, so two nodes forming at once undid each other's members, and one that went
down in between could leave a single member with no quorum while the others waited for it to add them.

A formation cut short is completed by the same node (`Malachi.Cluster.GroupRecovery`): it reads the log of every
member and, only when no command was ever accepted by any of them, creates the missing members as voters and calls
the election. That is the one place where an empty voter is created in a group that exists, and what allows it is
that the group has nothing to forget. Nothing is deleted. The process that watches for it ends once every store
has a leader and something committed, so a formed cluster does not carry it.

The transcript describes each vnode as a Raft group and says nothing of how the first groups are formed, so this
is a choice of this project. Vnodes are formed by the lease holder and follow the rules below instead.

### The ring's placements are a seed

The ring records, for each vnode, the nodes it was first formed on (`Malachi.Cluster.RingTopology`, field
`placements`). That list changes only when a split adds a vnode. A rebalance, the repair of counted
members and the orphan sweeper all change a vnode's membership in `ra` without touching the ring, so after
the first of them the list names nodes that may host nothing of the vnode and misses the ones that do.
`ra` is the authority on who hosts a vnode; the list is a **seed**, and it decides three things only:

1. on which nodes the boot path forms a vnode that is not marked as formed and that no node registers;
2. on which nodes a split forms its new vnode;
3. the order in which addressing tries nodes, as a hint.

Addressing resolves a vnode on every call (`Malachi.Cluster.VnodeLocation`): the members this node's `ra`
lists for it, then the live seed nodes, then every other live node of the membership, then the seed nodes
the membership does not count alive. Consumer-group routing, metadata commands, the reads asked before a
destructive act and topic routes all go through it. `Malachi.Consumer.CoordinatorRouter.owns?/1` answers
from this node's own `ra` view alone: only the vnode's leader owns its coordination.

Forming is where a stale seed did harm: a group formed over its seed after the members moved away would
stand empty in front of the data. So the ring also carries a durable mark per vnode, `formed_vnodes`,
written by the lease holder's split coordinator once the vnode answers ready (and by a split for the
vnode it formed). A ring written by a release before the marks has no such field and counts every vnode
on it as marked, since that release formed them all at boot; the first mark written over it keeps them
so. The boot path of this release never forms a marked vnode. An unmarked one is formed only when every
node that could hold it (its seed, the configured nodes and every node of the membership view, whatever
its status) answered the registration probe (`Malachi.Cluster.VnodeRegistrations`) and none registers a
member of it; silence or any registration forms nothing. A rebalance leaves unmarked vnodes where they
are, so no member leaves its seed before the mark records that it exists, and a split's reconcile goes
through the same probe before it forms the new vnode, restarting registered members where they are
instead.

The seed and the marks live in the global ring. That is a divergence from NorthGuard's minimal global
state (the meetup transcript, 610-613: vnodes, brokers alive and dead, hosts and ports): a vnode's
members are not global state there, and they are not here either, but the seed and the one mark bit per
vnode are.

What this accepts, written down because each is a case where nothing is formed rather than the wrong
thing:

- a vnode whose members are all gone for good stays unavailable rather than being formed again empty, and
  a marked one only comes back through an operator;
- a vnode never formed, with a registration left behind by a `start_cluster` that timed out, stays
  unavailable;
- an unmarked vnode is not formed while any node that could hold it is silent, a dead node still in the
  view included. On a **new** cluster nothing is formed until every configured node answers;
- a vnode on a ring written before the marks that was never formed stays unavailable, as a marked one
  does;
- during a rolling upgrade a split completed by an old node builds a ring without the field, which then
  counts every vnode on it as marked, the new one included: that split formed it;
- during a rolling upgrade the boot pass of a node still on the old release forms every vnode that does
  not answer ready over its seed, marked or not. Until every node runs this release no rebalance and no
  split may run, so no marked vnode has left its seed while an old node can orchestrate the boot;
- after a full restart, an unmarked vnode whose members sit on a node outside the configured list can be
  formed empty until gossip brings that node into the view. Only a vnode that left its seed without a mark
  can be there, which only the rule above being broken can cause;
- a pending split stays pending, and new splits are refused, when a registered member of its new vnode
  does not restart, when the registrations a cut `start_cluster` left are a minority, when a
  registration survived an aborted split whose vnode id is reused, or when a seed node of the new vnode
  stays silent while none registers it (a silent node may hold a member that topics already moved to).
  The split coordinator logs it.

There is no way out of the second and third cases, nor of a split left pending, in this release. The probe's log lines name the vnode,
the node and the registration. Deleting a registration by hand (`force_delete_server`) is not supported:
a registration can be a real member with data.

## Key design decisions

Four choices shape everything above. Each is stated with its reason and the code that implements it.

1. **Replicate metadata over `ra`, but records over our own quorum.** Two planes, as described above.
   Metadata (`Malachi.Cluster.MetadataMachine`) needs linearizability and changes rarely; records
   (`Malachi.Cluster.ReplicationServer`) are high volume and sequential, where a second consensus write
   would cost more than it is worth.

2. **A sidecar `.idx` file for the sparse index, not persisted ETS or DETS.** One index per segment
   (`Malachi.Log.Segment.index_path/1` returns `<id>.idx`), loaded into memory as an array sorted by offset
   for an O(log n) floor lookup, with one entry every few kilobytes. ETS and DETS were both rejected because
   either would couple the on-disk format to BEAM structures; the format must be one a native
   implementation can reopen without speaking BEAM.

   > **Analogy.** The on-disk format is written in plain handwriting any tool can read, not in a personal
   > shorthand only the BEAM understands, so a future native (Rust) store can reopen the same files.

   The sidecar carries no checksum of its own, and it does not need one, because nothing is allowed to
   depend on it being right: a read that starts where the index points and does not find what it asked
   for simply rescans the segment from the beginning, which is exactly what an absent index does. The
   scrub verifies the sidecar as well (every entry must land on a real frame carrying the offset it
   claims) and repairs it **locally**, by rebuilding it from the segment. That is the difference between
   derived data and the records themselves: a damaged segment has to be refetched from a replica, while a
   damaged index never left home.

3. **Keep and extend the binary protocol rather than sessionize it.** The `correlation_id` already provides
   the pipelining a session layer would have added, so the protocol stays `<<len::32, body>>` and grows by
   adding api_keys. See `Malachi.Wire`.

4. **A position is an offset in a range's history, never a partition.** A consumer's position in a range
   is `{source_index, offset}` inside the server, and an opaque token to a client, as NorthGuard hands its
   applications: a page's `next`, the start of a read and a group's checkpoint (`commit_offsets`, one per
   range) carry a token, which a client compares and hands back but never computes (`Malachi.Position`).
   The raw pair names every record a consume stream or `fetch_range` serves, beside the record or as its place in a
   stored batch whose first offset the page gives, and travels in `consume_ack` (`Malachi.Wire`).
   What keeps resharding safe is the order of a range's
   history, oldest source first, which a split only extends: a child's history starts with its parent's,
   so a position read before the split means the same record after it. A merge lists both buddies, so it
   does not carry a buddy's token over. A consumer of a range a split or merge just made starts from the start
   of its history and reads its share of the ancestors' records again (at least once, never lost).
   A token from a client is a fixed binary layout of at most 64 bytes, decoded by a plain binary match, so
   decoding one cannot mint an atom or an arbitrary term; a broker takes one only when it minted it for the
   range read or for an ancestor whose history the range's starts with and whose keys hold the range's,
   and answers any other `invalid_position`.

## What we do not replicate

NorthGuard leans on **deterministic simulation** (a single-threaded cluster and clients with swappable
time, network, disk, and RNG, replaying failures exactly) as a reliability pillar. That is essentially
unfeasible on the BEAM, whose scheduler is preemptive and multicore and outside our control. This is a real
downgrade in guarantees, and it is accepted explicitly. The substitutes, and their delivery status:

- **Property-based stateful testing** of the log model and the state machine (`stream_data`): delivered.
- **Fault injection with a Jepsen-style acked-durability check**: delivered as the chaos certification
  harness (`scripts/docker-chaos-test.sh` + `scripts/chaos_checker.exs`). A 3-node RF=3 cluster takes
  synthetic traffic while a node is SIGKILLed, partitioned, SIGSTOPped, and rolling-restarted; the
  harness certifies that no acknowledged write is ever lost, that the cluster reconverges after every
  event, and that availability recovers. See the operations guide.
- **Storage fault injection** (the "different types of corruption" scenarios): delivered as
  `scripts/docker-storage-chaos.sh`. Follower segment copies are corrupted mid-file, truncated, and
  deleted outright; the harness certifies the same invariants plus physical reconvergence
  (every copy holds the same records, byte for byte over its valid bytes), exercising CRC-clamped recovery, write-path catch-up,
  and the sealed-copy integrity probe in `Malachi.Cluster.SelfHealing`. **In-place corruption that
  keeps the byte size** is now caught by the integrity scrub (see the storage layer above); the
  harness gains that event with the scrub's certification. A **storage failure** on any copy, primary
  or follower (a full volume, a failing device), is sealed on failure the way NorthGuard does it: the
  node takes that copy out of service, `Malachi.Cluster.Failover` seals the segment on the intact copies
  once enough answer to cover every acknowledged write (at two replicas, the one left), and producers
  move to a new segment. Once sealed, the failed copy is a lost replica on a live
  node: `Malachi.Cluster.SelfHealing` backfills a replacement on another broker and the healing pass then
  deletes the broken copy, while the integrity scrub leaves it alone rather than refetching it onto the
  disk that failed. The drill's filled-volume event certifies that the node survives it. One deliberate limit remains, tracked as a roadmap item: **damage found by reading a
  primary copy** (corruption rather than a failed operation) does not take the copy out of service, so
  it still needs seal-on-failure of its own, and the corruption events always damage followers.
- **Retention certification**: delivered as `scripts/docker-retention-chaos.sh`. The deletes of a three-node cluster run
  with a broker killed between the two deletes of an expiry, a hold placed under one already decided, a consumer group
  behind the policy, a reshard, purges and a time roll at once, and one node's clock wrong. It certifies what retention
  still promises: what the policy owes and what the control plane lists is readable, no directory outlives its segment, no
  listed group is skipped, and no segment leaves before an older one of its range. That last one is a known failure while
  one node's clock is wrong, since a seal takes its time from the broker that records it. Mutations of the broker prove that each
  phase notices its guard missing.
- **Config-deployment certification** (the "deployments... and even config deployments" scenarios):
  delivered as `scripts/docker-config-chaos.sh`. A harmless config change is rolled node by node
  under traffic (availability must hold between steps and the new value must take effect), and a
  fail-fast bad config is pushed to one node and rolled back (the node must crash-loop without ever
  going healthy, the surviving two must keep serving quorum writes, and the rollback must restore
  3/3), on top of the acked-durability and reconvergence invariants.
- **Rolling-upgrade certification** (the "deploy the build, roll back the build" operations): delivered as
  `scripts/docker-upgrade-chaos.sh`. The cluster is rolled node by node from the release before this code to
  this tree and back under traffic, then forward again with a canary feature switched on and a rollback that
  must be refused. While the release before this code predates the stream keys, which no client speaks
  together with the keys before them, the roll starts from this tree, and a phase before it carries the
  release's data over: written by the release's own checker, every node moved to this tree, the control
  plane to its machine version, and every acknowledged write read back. The canary (a capability, a metadata command at the next machine version, an unknown
  replication message, a new data format) is a patch applied only to the drill's image, so the gates of
  the bridge release are certified before any real feature depends on them.
- **`Concuerror`** for systematic interleaving exploration: **attempted and blocked by the tool**,
  with the spike kept as the reproducible record (`scripts/concuerror-setup.sh`,
  `scripts/concuerror.sh`, `test/concuerror/replicate_race.ex`). What the spike established, in
  order: Concuerror builds and runs on our OTP (its own CI matrix stops at OTP 23, so this was not
  a given); it drives Elixir and OTP code, including a `GenServer` with the exact park, ack and
  `Process.send_after`/`cancel_timer` race we wanted to check; but it cannot run the scenario that
  matters, because `Malachi.Cluster.ReplicationServer` is disk-backed by design (its init creates
  the data directory, log recovery scans it) and Concuerror's `file_server_2` emulation does not
  implement `read_file_info`. `--non_racing_system file_server_2` does not help: the request type
  is simply unimplemented. Unblocking it needs either a Concuerror release that supports the
  request, or a filesystem-free seam through the storage layer (the `SegmentStore` behaviour is
  injectable, but directory creation and segment discovery still go straight to the filesystem),
  which is a production refactor driven purely by a verification tool and not worth it today. The
  invariant the scenario targets, that a parked batch is answered exactly once, is covered by unit
  tests for each path separately (ack cancels the timer; a fired timer finds the batch gone), just
  not by systematic interleaving.

## Prior art

Two mature systems informed the distribution design, as references rather than dependencies. Both converge
on the same pattern for coordinating shards: a single elected coordinator, fenced through consensus.

- **riak_core** (Apache 2.0) contributes its ring management: the staged → planned → committed model, where
  the plan computes a new ring without changing state and the commit validates that nothing diverged, plus
  placement that guarantees replicas on distinct nodes and distinct locations, uniform balancing, and
  rebalancing with minimal movement. riak_core is AP (gossip plus vector clocks); Malachi is CP, so it
  keeps the algorithms and swaps gossip for Raft. Its ring gossip, vector clocks, and preflist-over-vnodes
  are deliberately not adopted: Malachi shards metadata by topic rather than distributing data keys over
  the ring.

- **Kubernetes** contributes its leader election and reconcile patterns: a lease with the
  `duration > renew-deadline > retry-period` triangle over a linearizable CAS, proactively giving up
  leadership when a renewal fails (to avoid split brain), and level-triggered, idempotent controllers where
  only the leader acts. In Malachi the lease lives in an `ra` cluster; `ra`'s fencing-by-name already
  covers the single self-fencing bootstrap, and the lease is what gates the cluster-wide work: rebalancing a
  vnode's members, splitting a vnode, and resharding. Retention and healing are not under it: in a sharded
  control plane each vnode's leader runs them for its own vnode (see
  [who replenishes the replicas of a vnode](#known-divergence-who-replenishes-the-replicas-of-a-vnode)).
  A single etcd is Kubernetes's scale ceiling; Malachi shards precisely to scale past one quorum.

## Dependencies

### In use

The libraries the broker actually depends on (see `mix.exs` for the pinned versions):

| Library | Role |
|---|---|
| [`ra`](https://github.com/rabbitmq/ra) | Raft: the control plane and the replicated user, ACL, and lockout stores |
| [`libcluster`](https://github.com/bitwalker/libcluster) | node discovery for Erlang distribution, opt-in via `MALACHI_CLUSTER_STRATEGY` |
| [`jason`](https://github.com/michalmuskala/jason) | JSON, for the dashboard responses and the audit log |
| [`joken`](https://github.com/joken-elixir/joken) | JWT/JWS validation for the OIDC auth provider |
| [`argon2_elixir`](https://github.com/riverrun/argon2_elixir) | password hashing |
| [`inet_cidr`](https://github.com/Cobenian/inet_cidr) | CIDR parsing for trusted-proxy ranges |
| [`telemetry`](https://github.com/beam-telemetry/telemetry) | telemetry events on the hot paths |
| [`opentelemetry`](https://github.com/open-telemetry/opentelemetry-erlang) | tracing (exporter off by default) |
| [`stream_data`](https://github.com/whatyouhide/stream_data) | property-based stateful tests (dev/test only) |

### Candidate libraries (not dependencies today)

These are **not** in `mix.exs` and nothing uses them. They are the libraries a future increment would reach
for, recorded here so the design intent is not lost. Membership today is a home-grown SWIM
(`Malachi.Cluster.Membership`), and the segment store is pure Elixir.

| Library | Would be for |
|---|---|
| [`partisan`](https://github.com/lasp-lang/partisan) | replacing the home-grown SWIM membership layer |
| [`rustler`](https://github.com/rusterlium/rustler) | a native (Rust NIF) segment store, if profiling ever justifies one |
| [`erlang-rocksdb`](https://github.com/emqx/erlang-rocksdb) | the sparse index of that native store |
