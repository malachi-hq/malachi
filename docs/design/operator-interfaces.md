# Operator interfaces: web console, terminal UI, and workspace

Status: the read API, the mutations and the web console of sections 6 and 10 exist, except where a section says
otherwise, and so does the terminal UI of section 8; the keyspace map and the workspace do not. Section 14 records what
the console decided differently, and section 15 what the terminal UI did. Written against `main` at `edbba90` (v0.13.1), and the passages about "today" describe that commit.

This document specifies three operator interfaces for Malachi and the contract that keeps them one
product: a **web console**, a **terminal UI**, and a **workspace layout** of the web console that
also ships as a desktop application.

Every screen below names, per field, either a **SOURCE** (an endpoint that exists today, with its
real shape) or a **GAP** (an endpoint that has to be built, with the work it implies). Nothing in
this document assumes data the server does not have or cannot cheaply produce.

---

## 1. Context and audience

### 1.1 What existed

This is the page the web console replaced. Malachi served one hand written HTML page from `lib/malachi/dashboard.ex`, a 1469 line module of
which 420 lines are HTML, CSS and JavaScript inside Elixir string literals. There is no Phoenix, no
Plug, no `package.json` and no asset pipeline. HTTP is parsed by hand on `:gen_tcp` with
`packet: :http`.

The page renders exactly two fields, `system.process_count` and `system.memory.total_mb`
(`dashboard.ex:1281-1282`), plus a topic list. The SSE stream it already consumes carries roughly
one hundred fields every second, including the whole storage flush percentile block, twenty one
integrity and storage failure counters, the security and audit blocks, and twenty four unexpected
message counters. None of it is rendered. Separately, `Malachi.Metrics.get_history/1`
(`metrics.ex:717`) holds three hundred per second snapshots in ETS and no route reaches it.

### 1.2 Why this is worth building

Row 11 of the readiness table in issue #183 records that a console with per topic metrics and an
admin API is demanded by paying customers and **has no owner**. The audit behind this document found
**37 reads that exist as public functions on a running node and are reachable from no HTTP route, no
wire operation and no mix task**. Among them: the node list, the ring, the lease holder, the Raft
state machine versions, the list of damaged segments, the per copy replication state, the sessions,
and the locked accounts.

The operator tasks in `docs/guides/operations.md` make the same point from the other side. Of about
sixty documented tasks, nine have a command, roughly forty are "set an environment variable and
restart", and at least six are read only questions the product answers nowhere at all: which ranges
are blocked (#91), how many sealed segments this node holds, what the pending rebalance plan is,
what control plane version each member runs, which users would lose access if strict ACL mode were
enabled, and what retention is in force for a topic (#194).

### 1.3 The three audiences, and which interface serves each

| Interface | Reached from | Serves | Wins at |
|---|---|---|---|
| Web console | A browser, on the HTTP port | The operator investigating, and the developer exploring | Charts, dense tables, record inspection, sharing a link |
| Terminal UI | A shell on the host or a jump box | The operator on call, and anyone already in a terminal | No install, works over ssh, fast keyboard loop, no browser |
| Workspace | The same browser, or a desktop window | The operator working a long incident across several clusters | Persistent tree, tabs per object, always visible health log |

These are not three products. They are three renderings of one object model, one navigation
hierarchy, one keyboard model, one vocabulary, one set of design tokens and one translation
catalog. Section 9 makes that contract explicit and testable.

### 1.4 What this document is not

It does not design a Kafka console. Sections 3.7 and 3.8 list, with reasons, the screens and
concepts from Kpow, Conduktor, Kafbat UI and KafkIO that exist only because Kafka works the way it
does, and that would produce permanently misleading screens if ported.

---

## 2. Principles

Each principle below is followed by where it comes from, so a future reader can weigh it.

**P1. A panel that fails does not blank the page.** Render every panel that can be rendered, and let
the one that failed say which part it could not load, in place. This rule is already written in this
repository, in `benchmark/dashboard/README.md`: *a page that goes blank tells a reader less than one
that says which part it could not load*. Kafbat UI implements the same idea as an inline error
component with a vertical offset so the heading, the tabs and the metric band stay interactive.

**P2. A number never appears without a verdict.** Conduktor publishes its thresholds beside its
percentages (skew under 25 percent, 25 to 75, over 75) so a figure is never left to the reader to
interpret. Malachi does the same for replica counts, seal lag, skip rates and headroom.

**P3. A measurement that was not taken is absent, not zero.** The benchmark page in this repository
already refuses to plot an unmeasured percentile, because a curve that dives to the floor reads as a
measured latency of zero. PostgreSQL returns NULL rather than 0 for replication lag on an idle
replica for the same reason. A caught up consumer shows "up to date", never "0 ms".

**P4. A destructive action states what will be lost, not that it is dangerous.** Issue #91's own plan
requires that the confirmation for sealing a blocked range state **the number of records that will
be discarded**, and calls a generic warning insufficient. Conduktor's "Add partitions" dialog is the
reference for the opposite of a generic warning: it names the semantic consequence.

**P5. Deny with an explanation, do not hide.** Kafbat UI keeps a denied action visible but inert
with a tooltip naming the missing permission, and adds a sub line naming the domain reason. That
teaches the permission model. Conduktor hides nav items the user cannot use, which is the opposite
choice; Malachi follows Kafbat for actions and Conduktor for whole sections that would be empty.

Redpanda Console makes this a type rather than a habit, which is the version to build: one
`DisabledReason` enum, one message map, and one explicit allow list of the few cases that may hide
instead of grey out. The default is then a disabled control with a reason, and hiding is a decision
someone had to write down.

**P6. A section with nothing in it is not rendered.** Kpow only renders its under replicated
partition table when the count exceeds zero, and only shows the simple consumers tab when simple
consumers exist. An empty table is noise that the operator must learn to ignore.

**P7. The cost of a query is visible.** KafkIO prints "Showing: 60 | Received: 8,433 | Received size:
1.1M" under its result table, so the operator can see the filter scanned 8,433 records to find 60.
Conduktor splits the same idea into matching, scanned, consumed and elapsed, which makes a filter
that matches nothing visually different from a query that has stalled.

**P8. The interface never does arithmetic the system forbids.** Cursors compare but do not subtract.
There is no offset field, no "shift by", no record count derived from a difference of positions, and
a cursor renders as an opaque copyable chip, never as a number an operator could try to add to.

**P9. One artifact per shared fact.** Colors, key bindings, command names and translated strings each
live in exactly one versioned file, and every interface is generated from it or tested against it.
Kafbat UI is the counterexample: a 1664 line `theme.ts` of per component nested tokens
(`theme.acl.table.deleteIcon`) that no second interface could ever consume.

**P10. Restraint is the aesthetic.** Tabular numerals, right aligned numbers, left aligned everything
else (Kpow states this as a rule), no animation that is not communicating state, and density that
survives a ten column table. KafkIO's status bar showing "Mem used: 821.42 MB | Max: 14.45 GB" is
the tone: an honest instrument, not a marketing screenshot.

---

## 3. The object model

This section is the vocabulary. Every interface uses these nouns, in these words, in both languages.

### 3.1 Topic

`Malachi.Metadata`, `metadata.ex:37-44`.

| Field | Type | Meaning |
|---|---|---|
| `name` | string | Matches `~r/\A[A-Za-z0-9._-]+\z/`; becomes a directory path segment |
| `keyspace_size` | positive integer | `2^bits`, bits in 1..32. Today always 256, because `LogApi` forces 8 bits whatever a `create_topic` asks for (`log_api.ex:15,20`) |
| `state` | `active` or `sealed` | |
| `next_range_seq` | integer | The number the topic's next range takes. The first range takes 0, or the first number above every one a deleted topic of the vnode used, so it is not always 0, and this is one past it from the create on |
| `policy` | policy name or nil | Storage policy. Nil means the global policy applies |

SOURCE: `GET /api/v1/topics` (#230), paged by name, carries per topic `name`, `state`, `keyspace_size`,
`policy`, ranges and segments as active of total, `bytes` and `groups`, from the answering node's sampled
metadata, and `domain_violations`, `null` where nobody could count. `GET /metrics` (JSON) carries the same count.

A topic is deleted by `POST /api/v1/topics/:t/delete` (10.4), which `Malachi.Topics.delete/4` audits. It is refused
for a topic under a legal hold, and a topic created later under the same name is another topic that shares no range id
with the deleted one.

GAP: no wire key or CLI deletes a topic, and `{:seal_topic, name}` has no caller in `lib/`.

### 3.2 Range

`metadata.ex:46-54`. The unit of parallelism, and the concept with no Kafka equivalent.

| Field | Type | Meaning |
|---|---|---|
| `id` | `{topic, seq}` | Globally unique, survives a vnode migration |
| `key_start` | integer | Inclusive |
| `key_end` | integer | Exclusive |
| `keyspace_size` | positive integer | |
| `state` | `active` or `sealed` | A parent is sealed by a split |
| `parents` | list of range ids | The full ancestor lineage, oldest first |

Splits are buddy allocation: `Keyspace.buddies?/4` (`keyspace.ex:69`) is
`size_a == size_b and bxor(start_a, size_a) == start_b`, and a split takes the midpoint
(`keyspace.ex:61`). A split requires the range to be active, splittable, and to have **no active
segment**; a merge requires both to be active buddies with no write head.

**A child range restarts its offsets at zero.** This is the single most dangerous fact for an
interface to render carelessly, and section 6.4 specifies how it is made visible.

SOURCE: `GET /api/v1/topics/:topic/ranges` (#230) returns per range `range` (its sequence), `key_start`,
`key_end`, `state` and `parents`, the sequences of the ranges it was split or merged from, so lineage can
be drawn, and `logical_start` (#308), the offset below which a purge stopped serving its records (0 until
one does). The legacy `GET /topic?name=<t>` still reduces them to a count.

GAP: nothing exposes range size or load. Issue #29 states the harder problem plainly: **there is no
per range load signal anywhere**, because telemetry carries only `%{topic}` and the reporter drops
even that. `BrokerServer.split_range/2` and `merge_ranges/3` exist and are reachable from no
surface at all (#30).

### 3.3 Segment

The unit of replication, and a first class object. Three representations exist and the interface must
not conflate them.

**Control plane record**, `metadata.ex:56-69`, the authority:

| Field | Meaning |
|---|---|
| `id` | `{range_id, seq}` |
| `replica_set` | Ordered list; the **head is the primary** |
| `state` | `active` or `sealed` |
| `start_offset` | Range relative base |
| `length` | Record count; **nil while active** |
| `byte_size` | **nil while active**; set from the seal command |
| `sealed_at` | Epoch ms; nil while active |
| `lost` | Stretches a single-copy seal declared lost, `{from, count, exact or upper_bound}`; empty otherwise |

**On disk**, `Malachi.Log.Segment` (`log/segment.ex:23-45`): `byte_size` and `record_count` count
**flushed** bytes and records only. Files are `<base_offset>.log`, `.idx`, `.sealed`, with a
whole log `SEALED` marker written with fsync of the directory (`log.ex:186-199`).

**Per copy health**, from `Malachi.Storage.ElixirStore` and `Malachi.Cluster.ReplicationServer`:

| Condition | Where it lives today |
|---|---|
| Damaged tail, appends refused | `append_refusal: :damaged_tail`, `elixir_store.ex:281` |
| Integrity verdict | `%{reason, position, unreadable_bytes, sealed?}`, `elixir_store.ex:118-123` |
| Tail classification | `:clean`, `:blank`, `:torn`, `:rot` (`elixir_store.ex:316`) |
| Fenced | The write fence set by `seal/4`; reported by `fenced_segments/3` |
| Failed | The storage failure latch; reported by `failed_segments/3` |
| Short copy | Stored bytes below the sealed `byte_size` (`SelfHealing`) |
| Ahead of sealed end | #175, a copy holding a record past the sealed length |
| Declared hole | The readable stretches in the `.manifest` (version 2) beside a file with damaged frames, trusted on open |

SOURCE: `GET /api/v1/topics/:topic/segments` (#230) reports, per copy, `failed` (the failure latch) and
`damaged` (`Scrubber.damaged/1`), each node answering for its own copies, and per segment whether it is
under replicated (`Placement.under_replicated/3`).

GAP: the damaged tail, the integrity verdict, the tail classification, the short copy and the copy ahead
of the sealed end are still reachable only by cross node Erlang. `fenced_segments/3` can stat a marker or
fsync a directory, so it is not read on a GET. `ReplicaTracker` instances, which hold the commit offset
and each replica's match offset, live in a private field with no accessor at all, so a copy's `behind`
and `ahead` are not served.

### 3.4 Cursor

`Malachi.Position`: a cursor is a position token of one range, version 1 being 19 bytes,
`<<1, topic_tag::32, issuer_seq::32, source_index::16, offset::64>>`, at most 64 bytes on the wire. It
is the `next` of a page, the start of an `open_consume` or a `fetch_range`, and a group's checkpoint
(`commit_offsets`). Inside the server, and in the control plane's checkpoints, a position stays
`{source_index, source_offset}`.

`source_index` indexes the range's history sources: every sealed ancestor filtered to this range's
key slice, followed by the range itself. Decoding is a plain binary match that builds no term, and a
broker takes a token only when it minted it for the range read or for an ancestor whose history the
range's starts with and whose keys hold the range's (`Malachi.Broker.position_lineage/4`); any other is
`invalid_position`.

`Malachi.Position.compare/2` orders two tokens of one topic and issuer and answers `:incomparable` for
any other pair; nothing subtracts one from another. The interface therefore treats a cursor as an
opaque identity: copy it, paste it, compare it, seek to it, and show what is around it.

### 3.5 Consumer group

`Malachi.Consumer.GroupCoordinator`. Membership, assignment and generation live **only in one
process's memory on one node** (`group_coordinator.ex:16` says so: member state is soft, a restart
makes members re-join). Committed positions are the part that is replicated, stored as
`%{{group, topic} => %{range_id => position}}`.

Assignment is by range, via rendezvous hashing with replication factor 1
(`assignment.ex:28-41`). Generation increments only when the computed assignment actually changed.

**Lag is not a subtraction of two numbers.** The committed position is a `{source_index, source_offset}`
pair (handed to clients as a token) against a sources list whose shape changes on every split, so what is
left is counted source by source: `Malachi.Retention.ConsumerMarks.unread_records/3` adds the sealed
segments past the position, from the control plane, and the active segment up to its durable end, which only
the broker that leads it knows. `Malachi.Consumer.Lag` asks those brokers. This computation is Malachi's
own design: the NorthGuard talk describes the vnode leader coordinating its metadata, and says nothing of how a
consumer's lag is measured. The gauge is measured on that leader, or on the leader of the one group of a
control plane that is not sharded; the API measures on the node that serves the request, from its copy of the metadata.
Section 6.5 says what is served.

### 3.6 Cluster, ring and control plane

| Object | Module | Reachability today |
|---|---|---|
| Membership (SWIM) | `Malachi.Cluster.Membership` | `GET /api/v1/cluster` (#230): every member with status, incarnation, attributes, capabilities, advertised address |
| Ring topology | `RingTopology`, version plus placements plus pending split | `GET /api/v1/cluster` (version, fence, vnode count, pending split) and `GET /api/v1/ring/vnodes`; also `mix malachi.ring --show` |
| Lease | `Malachi.Cluster.Lease`, holder plus fence | `GET /api/v1/cluster` |
| Vnodes | `DSRSM`, `ReplicatedDSRSM` | `GET /api/v1/ring/vnodes`, with the seed of each (where it was first formed, not where its members are now) and whether it is marked as formed |
| Machine version | `MachineVersion`, eight machines | `GET /api/v1/cluster`, per member on every node (read from `ra`'s counters), and the Prometheus gauges `malachi_ra_machine_version{machine,kind}` and `malachi_ra_machine_version_stuck{machine}` |
| Format marker | `malachi.format`, `format=` / `written_by=` / `requires=` | `GET /api/v1/cluster`, per node |

The eight versioned Raft machines are metadata, ring, lease, storage policies, cluster flags, users,
lockouts and ACLs.

### 3.7 Kafka to Malachi, and what does not translate

| Kafka concept | Malachi | Transfers? |
|---|---|---|
| Partition | Range | Partly. A range has no stable integer identity: it splits and merges at runtime |
| Offset | Opaque cursor | **No.** No field, no column, no arithmetic, no seek by number |
| Consumer lag as a record count | Time lag plus records behind, both server computed | **No**, not as a subtraction |
| Log segment | Segment | **Upgraded.** In Kafka it is an incidental per broker storage statistic; here it is the replication unit with a lifecycle |
| Replication factor, ISR, URP | Segment replica count, sealed versus open, seal lag | **No.** Replication is a property of a segment's lifecycle, not an integer on a topic |
| Controller broker | Raft term, leader, quorum, commit index, machine version | **No.** Different screen entirely |
| Partition skew | Split activity | **Inverted.** Skew is the trigger for a split, not a misconfiguration |
| Increase partitions | Nothing | **Gone.** Splitting is automatic. There is a history, not a button |
| Truncate to an offset | Drop segments sealed before T, or below a cursor | Reshaped |
| Topic config keys | Per topic retention policy | Reshaped, and unreachable today (#194) |

### 3.8 Screens that are deleted outright

Schema Registry in its entirety, Kafka Connect in its entirety, ksqlDB in its entirety, Kafka Streams
topology and RocksDB metrics, producer transactions and idempotence, Kafka ACLs as a second
authorization system beside RBAC, client and IP quotas, tombstones and compaction as a cleanup
policy, preferred leader election, partition reassignment, static group membership, simple consumers,
internal topic hiding, per message serde selection as a required input, and every vendor flavour
adapter.

Four of those deletions carry a lesson worth keeping:

- **Auto serde inference ports and becomes more important, not less.** The problem the registry
  solves for the UI is "what shape is this data so I can render and filter it", and that problem
  survives.
- **Kpow's exact key search** reimplements Kafka's partitioner inside the UI, with a documented
  failure mode where a trailing space sends the search to the wrong partition. Malachi can look the
  key up in the range map. Keep the feature, delete the caveat.
- **Kpow's KRaft tab** is an optional mode specific view. Here it is the control plane screen, which
  is an upgrade rather than a port.
- **Conduktor's efficiency check** (is your partition count divisible by your broker count) would
  fire permanently and mean nothing. Importing it would be actively misleading.

---

## 4. Design system

### 4.1 The one artifact

`docs/design/design-tokens.json` is the single source of truth for every color, type, spacing,
size, radius, shadow, density, motion and easing value, and `mix malachi.tokens` generates every
consumer from it (`Malachi.UI.TokenGen`). Nothing hand mirrors a palette.

```
docs/design/design-tokens.json
        |
        +--> assets/src/styles/tokens.css      :root, .dark, .density-*, reduced motion, @theme inline
        +--> tui/crates/malachi-tui-core/src/theme/generated.rs
        |                                      Palette with TRUECOLOR / ANSI256 / ANSI16 / NONE, painted Surface
        +--> lib/malachi/ui/tokens.ex          Malachi.UI.Tokens, for any server rendered fallback
        +--> docs/design/tokens.snapshot.json  flat name -> {web, value, srgb8, alpha, ansi256, platforms}
```

The four outputs were generated and committed before their consumers existed, so the web console and the terminal
interface started from them rather than inventing a palette first. The Claude
Design design system is the visual reference; a value it shows that the token file lacks is added to
the token file, never hard coded in a component.

Colors are authored in **OKLCH**, which is what shadcn itself now emits, and the web stylesheet and
`Malachi.UI.Tokens` carry them as authored, since both are CSS a browser draws. The terminal palette,
the contrast and color vision checks and the snapshot's `srgb8` receive sRGB, clipped in linear light; a clip that moves a color more
than the tolerance in `$gamut` fails generation, because sRGB cannot show what was authored. The
256 color tier is quantised **at generation time** to the 6x6x6 cube and the gray ramp, nearest in
OKLab, never by naive sRGB distance. When two states land on one index the generator fails rather
than picking a second choice, and the exception is declared by hand in `$ansi256`: in the dark theme
`state.fenced` and `state.behind` both quantise to 214, so `state.behind` is declared at 221.

**The 16 color mapping is hand declared, never computed.** A nearest neighbour search collapses
`state.damaged` and `state.fenced` onto the same red, which is precisely the distinction an operator
needs at 3 a.m. Those mappings are written in `$ansi16` as explicit values; a terminal token without
one is an error, not a gap the generator fills, and every state must have its own code.

Four CI gates prove the sharing, and they are the reason this is one design system rather than three
that look similar. All four run in `mix malachi.tokens --check`, its own step in the CI lint job:

1. Generated files are committed, and the check fails on any output that differs from what the token
   file generates.
2. A scan of `assets/src` and `tui/crates` for raw color literals (a hex color where a color is written,
   `oklch(`, `rgb(`, `rgba(`, `hsl(`, `hsla(`, `Color::Rgb`, `Color::Indexed`, any named `Color::`)
   outside the generated files fails on any hit, on a scanned directory that does not exist, on a
   symbolic link it would not follow, and on a Sass or Less stylesheet, which it does not read.
   Redpanda Console runs the same idea as a CI job that audits drift from its own component registry,
   flagging locally modified components, off token colors and ad hoc utility classes, and posts an
   advisory comment rather than failing the build. Malachi fails the build, because there are three
   renderers here and a drifted color is a broken contract rather than a style lapse.
3. A cross language contract: `tokens.css`, `generated.rs` and `tokens.ex` are each read the way their
   own language reads them and compared with `tokens.snapshot.json` field by field in both
   directions, so a missing token and an extra token both fail. It runs in ExUnit and in the check,
   and the terminal interface holds its resolver to the same snapshot in a test of its own.
4. The generator fails below threshold on every pair in `$contrast`, in both themes, WCAG 2.2 on the
   bytes the screen shows. A pair names its role and the generator fixes the floor, so no pair can be
   given a weaker one: 4.5 for text (1.4.3), including muted foreground on muted and the sidebar
   pairs, and 3 for a graphic (1.4.11), which is every `state.*`, every `chart-*` series and the
   control border `input`, each on both `background` and `card`, and the focus ring on `background`,
   `card`, `muted` and `popover` (`sidebar-ring` on the sidebar background and accent). `border` is a divider rather than a
   control boundary and is not gated. A pair with alpha is refused rather than composited. The same step fails when two members of a `$cvd` set, simulated for deuteranopia,
   come closer than the distance it declares, and when a color in an `$apart` set (a cluster's
   identity) comes closer than its distance to one it must not be mistaken for (a state).

### 4.2 Tokens

The shadcn base set is adopted unchanged: `background`, `foreground`, `card`, `popover`, `primary`,
`secondary`, `muted`, `accent`, `destructive`, `border`, `input`, `ring`, `chart-1` through
`chart-5`, and the sidebar group.

**`--primary` is not redefined for branding.** It is bound to the default button, selected states and
badges, and a saturated primary fights the status colors that carry the actual meaning. Malachi adds
its own named tokens instead:

| Token | Meaning |
|---|---|
| `--state-active` | A segment taking writes, a range serving, a node alive |
| `--state-sealed` | Sealed and settled. Calm, not celebratory |
| `--state-fenced` | Write fenced. Neither healthy nor broken |
| `--state-damaged` | Rot, torn tail, bad CRC, bad magic |
| `--state-behind` | A copy short of the sealed length, a consumer behind |
| `--state-ahead` | A copy past the sealed length (#175). Rare and serious |
| `--state-blocked` | A range that cannot take writes (#91) |
| `--state-unknown` | The control plane cannot currently answer |

`--chart-1` through `--chart-5` stay reserved for time series, and are checked for deuteranopia
distinguishability by the same generator gate.

`--cluster-teal`, `--cluster-orange`, `--cluster-violet` and `--cluster-rose` are the identity color an
operator picks for a cluster, so two consoles open side by side are told apart at a glance. They are
never a state and never a time series, are checked for deuteranopia like the chart colors, are kept at
least 0.05 in OKLab from every state color in both themes (`$apart`), which is why there is an orange
and no amber, and carry their text in `--cluster-foreground`, which reaches 4.5 on each of them.

### 4.3 Themes

Three settings, following Kafbat UI rather than a binary toggle: **auto** (follows
`prefers-color-scheme`, the default), **light**, **dark**. The existing benchmark page in this
repository already uses exactly this token plus media query shape, with an amber accent, so the
console is continuous with the one page in the project that was designed on purpose.

The terminal adds a fourth consideration the web does not have: the default background token is the
sentinel `default`, which emits no color and inherits the terminal's own background. A TUI that
paints a dark background inside a configured light terminal reads as broken, and it destroys
transparency setups. k9s uses this sentinel for the same reason.

### 4.4 Typography and density

- Interface text: the system stack, as today.
- Every identifier, cursor, key, offset, byte size, hash and duration: a monospace stack, with
  `font-variant-numeric: tabular-nums`.
- Numeric columns and their headers are right aligned; everything else is left aligned. This is
  Kpow's published rule and it stops an id reading as a quantity.
- One density control, a three value switch (comfortable, default, compact) writing a single token
  block, because a ten column segment table and a two column signal list want different row heights.

### 4.5 Component inventory

shadcn/ui, with the **Base UI** primitive family, which is where upstream is heading. This is a one
way door and it is recorded here deliberately: Base UI uses `render={<Button/>}` where Radix uses
`asChild`, so most existing examples and most generated code will not compile unchanged for a while.

| Need | Component |
|---|---|
| Shell | A sidebar of its own that collapses to icons (section 14) |
| Tables | TanStack Table v9, with a table of its own over it (section 14) |
| Charts | Recharts, without the shadcn chart primitive, whose colors come in a `<style>` element the CSP refuses |
| Key visualizer | **Canvas, not Recharts.** See 6.4 |
| Any code editor | **CodeMirror, not Monaco.** Monaco needs `worker-src blob:`, which fights the CSP in section 11. Redpanda Console uses Monaco throughout and reached for CodeMirror on the one screen it added most recently |
| Command palette | `Command` over cmdk, bound to Cmd+K or Ctrl+K |
| Row inspector | `Sheet` |
| Ordinary create and edit | `Dialog` |
| Anything irreversible | `AlertDialog`, which has no outside click dismiss |
| Panels | `Resizable`, whose `autoSaveId` persists geometry |
| Notifications | The Base UI `Toast`, since `sonner` injects a `<style>` element |

`components/ui/*` is vendored code. It is edited only where the CSP, the contrast check of the tokens or the motion
limit require it, and each edited file says what changed in its second line, to be made again after a
`shadcn add --overwrite`. Every other Malachi specific change lives in `components/malachi/*` or in `tokens.css`.

---

## 5. Information architecture

One hierarchy, rendered three ways. The terminal binds the top level to number keys, the workspace
binds it to the activity rail, and the web renders it as the sidebar.

| # | Section | Sub views |
|---|---|---|
| 1 | **Overview** | Cluster health in one screen |
| 2 | **Topics** | List, Detail, Ranges, Segments, Groups, Retention, ACLs, Records, Produce |
| 3 | **Ranges** | Keyspace map, Lineage, Splits and merges, Blocked |
| 4 | **Segments** | Inventory, Copies, Scrub, Rebuilds |
| 5 | **Consumers** | Groups, Assignment, Positions, Skips |
| 6 | **Records** | Inspect, Produce |
| 7 | **Cluster** | Nodes, Producers, Ring and vnodes, Raft, Compatibility, Upgrade |
| 8 | **Signals** | Insights, Issues |
| 9 | **Access** | Users, ACLs, Sessions, Lockouts, Audit |
| 10 | **Settings** | Appearance, Language, Density, Keymap, About |

Three structural rules, all adopted from the research:

- **The screen grammar repeats.** Every list screen is a summary strip of large figures, then visual
  panels, then a filterable sortable table. Kpow's own demo shows broker, topic, group and connect
  as literally the same layout with different nouns, which is what makes a large product learnable.
- **The breadcrumb carries a live count.** `demo > Ranges (13/13)` becomes `(1/13)` when a filter is
  applied, and the filter shows as a removable chip inside the field.
- **A section that would be empty is not rendered.** No consumer groups means no Groups tab, not an
  empty one.

---

## 6. The web console

### 6.1 Shell

Left sidebar, icon collapsible, with the ten sections above. Top bar carries the breadcrumb with its
live count, the context filter, a live mode toggle, a refresh control, the theme switch, the language
switch and the user menu. Status of the cluster is a persistent chip in the top bar, not a page.

The cluster gets a user chosen **color and icon**, propagated to the chip, the favicon and the
workspace tab strip. Both Conduktor and KafkIO ship this, and KafkIO's release notes are explicit
that a strip of tabs across prod, staging and sandbox becomes parseable by color alone. It is a
two minute feature that prevents a whole class of incident.

The console shows it once someone signed in, not on the login page, so that a visitor without an account does not
learn which cluster the address belongs to.

SOURCE for identity: `GET /api/v1/me` (#228), returning username, console role, the capabilities it
implies, wire permissions, locale, and the cluster's display name, color and icon
(`MALACHI_CLUSTER_DISPLAY_NAME`, `MALACHI_CLUSTER_COLOR`, `MALACHI_CLUSTER_ICON`). It needs a session but
no role, so the SPA renders by role and can explain an account that holds none.

### 6.2 Overview

Summary strip: nodes alive of total, topics, ranges active of total, segments sealed of total, bytes
on disk, produce rate, consume rate, and a health score.

The health score follows Kpow's published arithmetic so nobody has to reverse engineer it: OK counts
1, warning 0.5, error 0, rolled up to a worst child badge at every level. It is also recorded as an
ordinary time series so a point in time checks engine still yields a trend.

Panels: produce and consume rate over the last hour; storage flush latency p50, p99 and p999 from
`system.storage_flush`, which are **the only precomputed latency numbers the server has**; disk by
topic as a treemap; and the signal summary.

SOURCE (#230): `GET /api/v1/cluster` gives the nodes alive of total; `GET /api/v1/topics` the topic,
range and segment totals and bytes; `GET /api/v1/metrics/history` the produce and consume counters and the
flush p50, p99 and p999 over the last five minutes per node, from which the rates are the differences
between points, with the flush count for the panel's footer; and `GET /api/v1/stream` the same series and
topic totals as deltas. GAP: the failure tolerance under the node count, the health score, the signal
summary, and the flush panel's maximum.

### 6.3 Topics

List: the standard three layer screen. Columns are name, state, ranges active of total, segments
sealed of total, bytes, groups, domain violations, and activity. The last column holds what can be done with
the topic, as icons named after it: send a record, see its records, bind a policy, delete it. The sheet has the
same four. One the account may not use stays in place, inert, and its tooltip says what is missing.

**There is no message count column.** KafkIO's `# Msgs` and Kafbat's "Number of messages" are both
`offsetMax - offsetMin`, arithmetic that requires dense integer offsets. Malachi has no cheap count.
The column is omitted rather than filled with an expensive scan or a wrong number.

Detail tabs: Overview, Ranges, Segments, Groups, Retention, ACLs, Records, Produce.

SOURCE (#230): `GET /api/v1/topics` for the list, `GET /api/v1/topics/:topic/ranges` and
`GET /api/v1/topics/:topic/segments` for the detail, every one paged by token. The legacy `/topic` has
**no paging** and returned nineteen segments in one response for a one gigabyte topic on the dev node.
The page size was measured on Linux over 5000 segments of three replicas: building and encoding a page
costs about 8.8 µs and 500 bytes per segment with no knee, about 1 ms and 50 KB for the default of 100,
and about 9 ms (p99 16.5 ms) and 500 KB for the maximum of 1000. GAP: the domain violations column on this
route (it is in the Prometheus series and the legacy JSON), and activity.

### 6.4 Ranges: the keyspace map

This is the screen with no prior art in any Kafka console, and the one where Malachi has an
advantage over every precedent studied.

**The drawing is a keyspace by time heatmap, not a ring.** The Y axis is the hashed keyspace, which
in Malachi is a fixed numeric interval of `keyspace_size`, so range boundaries are exactly plottable
on it. The X axis is time. Cell brightness encodes a chosen metric. This is TiDB's Key Visualizer
model, itself derived from Bigtable's, and the control set is copied deliberately: a metric dropdown,
a brightness slider that lowers the scale minimum rather than applying a filter, select and zoom,
rectangular zoom, backspace to go back one view, R to reset, and a hover tooltip that pins on click.

**The part no precedent can do:** because the Y axis is a real numeric keyspace, split and merge
history overlays directly on it. A horizontal line appears at a buddy midpoint at the instant of a
split, and two lines fuse at the instant of a merge. To the left, pixel aligned to the same Y axis,
an icicle rail draws the buddy tree. One widget delivers both the current map and the history.

Bigtable publishes five named patterns as in product help, and Malachi ships the same idea in its own
vocabulary: a bright horizontal band is one range taking all the traffic, a bright diagonal is a scan
walking the keyspace, and so on.

**Lineage** copies the Kinesis shard model exactly, because a merge has two parents and a tree cannot
express that: `parent_range_id`, `adjacent_parent_range_id`, an explicit `{key_start, key_end}`
object, and open versus closed expressed by the presence of an end marker rather than a status enum.
It renders as a DAG.

**The offset reset is annotated, always.** A child range restarts at zero. An operator who sees a
small number without that annotation reads "barely any data" instead of "new range". The lineage
rail marks the reset on every child edge.

Pixelation happens **server side**, in Elixir, and the browser receives a small matrix. TiDB splits
the work this way for the same reason.

SOURCE: `key_start`, `key_end`, `state` and the parent sequences (`GET /api/v1/topics/:topic/ranges`,
#230). GAP: everything else. The range size, and above all the per range load signal, which #29 records as not existing at all. The
heatmap is specified here and **cannot be built until that signal exists**; it is the largest single
item in the API gap list.

### 6.5 Consumers: position without subtraction

Four things shown side by side, never a single lag number:

1. **The cursor**, as a copyable monospace chip showing a short opaque prefix, with the decoded
   `{range, source_index, source_offset}` breakdown on hover. Never a number to add to.
2. **Time lag**, derived from a server published timestamp of the oldest unacknowledged record.
   Pulsar publishes exactly this as `earliestMsgPublishTimeInBacklog` for the same reason.
3. **Records and bytes behind**, server computed, explicitly labelled as an estimate.
4. **Headroom**, a four state ladder copied from PostgreSQL replication slots, which is the best
   existing answer to "how close is this consumer to losing its position": reserved, extended,
   unreserved, lost, rendered as a segmented badge, with a scalar of bytes remaining before loss and
   a machine readable reason when it is already lost.

A caught up consumer reads "up to date", not "0 ms", per P3.

The seek control is a five option radio group, copied from Kinesis shard iterator types and MongoDB
resume options: earliest, latest, at timestamp, at cursor, after cursor. **No free text numeric
field anywhere**, which enforces the cursor contract in the interface itself.

SOURCE (#230): `GET /api/v1/groups` lists every group its coordinator or the control plane knows, with
the coordinator's node, the generation, the member count, the committed range count and the fence epoch;
`GET /api/v1/groups/:group?topic=` adds each member with how long it has been silent and its ranges, and
each range's committed position (`GroupCoordinator.describe/2` and the metadata's committed offsets). The
position is served decomposed, as `start` or a source index and offset, and beside it as the cursor token of
3.4 (`cursor`, null at `start`), which the record routes of 6.7 open and a record search starts at. The same answer carries how long
ago the group last committed (`last_commit_age_ms`), and for each committed range how far its reader
is behind (`behind`) and its `headroom`: `reserved` while no retention rule reaches
what it has not read, `extended` while a rule does and the pin or a legal hold keeps it (`reason`),
`unreserved` when the next sweep removes some of it, and `lost`, with whether retention or a purge took it.
`behind` is two numbers, each with whether it is an estimate:
`{"records": {"count": 60, "estimate": false}, "sealed_bytes": {"count": 4096, "estimate": true}}`.

- **Records** count offsets, the active segment included, less what a seal declared lost, a purge removed or
  retention expired (`headroom` is what speaks of that). It is an upper bound, with `estimate` true, where
  the range split and some of what is left is in the range that split, whose other child reads a part of it,
  or where a lost stretch is itself an upper bound. What is left in ranges that merged is all the merged
  range's, so it is exact. A produce that failed can have used offsets up without
  leaving a record, which no count sees. It is null when the node that leads the range did not
  answer, has yet to learn where the range ends after a restart, or no longer leads it; only a node that did not
  answer is named, in `unanswered_nodes`, or in `unsupported_nodes` when its release cannot say.
- **A range with no commit has no row.** A group that has not committed since a split still has the row of
  the range that split, with what it left there.

`?time_lag=true` adds `time_lag_ms`: how long ago the first record the reader has not read was produced, by
the producer's clock, floored at 0. It is asked for and not always served because it reads stored records:
a read per range in the budget of the record searches, behind any search that waits for its turn, at most four per
node within two seconds, and at most once in ten seconds per group and topic on each node that serves the API. Null with `records.count` at 0 is caught
up; null otherwise is not known. In a range that split, the record can be one its other child reads, so the
time is then an upper bound.

**Every `viewer` sees `time_lag_ms`**, which is an exception to the rule of 6.7 that what is read from stored
records takes the editor role and leaves an audit event. What it shows is the timestamp of one record, never a
key, a header or a value, and the caller chooses neither the record nor the range.

A range whose segments all expired reads as `reserved` with nothing behind, whether the group had finished it
or not: the control plane keeps nothing that tells the two apart. The reader's own range reads as `lost` once
another segment opens in it; a range that split or merged gets no other, so it stays `reserved`. A purge is
told from the range's logical start, and reads as `lost` with no segment left too.
GAP: the bytes left before the state changes.

### 6.6 Segments and copies

The inventory table: segment id, range, base offset, records, bytes, state, replica count, primary,
age, and a composite health label.

**Health is a composite flag set, not an enum.** Druid's orthogonal booleans and Ceph's composite
rendering are the model: a copy can be sealed and behind, or fenced and damaged, and a combinatorial
enum would need dozens of names. The interface shows a resolved severity color, a short composite
label such as `sealed+behind`, and an expandable per condition breakdown. The condition vocabulary is
capped at what the control plane can actually distinguish: `active`, `sealed`, `fenced`, `damaged`,
`behind`, `ahead`, `failed`, `unknown`. Ceph's thirty plus names are a warning, not a model: a
vocabulary larger than the state machine becomes a lie in the docs and in the translation catalog.

**Per copy detail** shows each replica's recorded length and digest, the union of errors across
copies, and an explicit marker for which copy was selected as authoritative. `rados
list-inconsistent-obj` is the reference for showing all three levels at once, and it pairs with
exactly one remediation that names its target.

**Rebuild progress is three bars, never one**: bytes copied, records verified, CRC checked, with the
phase name above them and the source and target node named. Elasticsearch's `_cat/recovery` stage
vocabulary is the shape. A single percentage over an estimated denominator is dishonest, and Vitess
publicly warns its own copy percentage can be off by 50 to 60 percent.

**"Explain this placement"** is a button on every range and every segment copy. It returns the per
node list of named deciders, each with a yes, no or throttle and one sentence. Malachi's placement
decider already computes exactly this in `Malachi.Cluster.Placement`; surfacing it verbatim is the
highest leverage single feature in this document, and it is Elasticsearch's allocation explain API.

**The lifecycle timeline** follows Temporal's three coordinated views: a timeline where event groups
collapse create, seal and roll into one span per copy with points for discrete events, a compact
grouped list which is what people actually read, and a JSON view which is what people paste into a
bug report. Grafana's distinction decides the encoding per screen: a state timeline that merges equal
consecutive values answers "how long was this copy in this state", and a status history that never
merges answers "how did each scrub pass turn out". Both exist, on different screens.

SOURCE (#230): `GET /api/v1/topics/:topic/segments`, paged, with `range`, `segment`, `state`,
`start_offset`, `length`, `byte_size`, `lost`, `opened_at`, `sealed_at`, `primary` and `replica_set` **as node
names** (a single node's pid replicas included, which used to arrive as `"#PID<0.807.0>"`), each copy with
its conditions from the vocabulary above that the cluster can tell today (`active`, `sealed`, `failed`,
`damaged`, `unknown`), `under_replicated`, and a resolved `health` label and severity. GAP: `fenced`,
`behind` and `ahead` per copy (3.3), per copy length and digest, rebuild progress, explain placement and
the lifecycle timeline.

### 6.7 Records

The screen every reference product is built around. The console has it with the five seek modes, the result strip, the
seams and gaps, and a page for each record; live tail, decoders, saved views and Reproduce, below, do not exist yet.

The form: topic or topics, a seek mode from the five option group in 6.5, a limit, a key or key
prefix, and a filter. The result strip is always visible and always shows four numbers, following
Conduktor: **matching, scanned, consumed, elapsed**, so a filter that matches nothing is visually
distinct from a query that has stalled. A stop control sits adjacent to the moving rows, not in a
distant toolbar, which is KafkIO's placement.

**Exact key search** is a first class mode and it is trivially correct here: look the key up in the
range map, rather than reimplementing a partitioner in the browser.

**Live tail is not a mode.** It falls out of the limit control having no end bound, which is
Conduktor's design and KafkIO's seventh search type. The same form, filters and decoders serve
historical search and live tail.

Each record gets a URL and a standalone page, which is the only way to view one too large to inline,
and which turns sharing a bug into pasting a link.

**Reproduce** is one click from any record into a prefilled produce form.

Default safety, copied from yozefu, the Rust Kafka TUI: **the inspector never commits a position**,
so looking at data cannot alter cluster state.

#### The scan is streamed, stoppable, and resumable

AKHQ's search is the right shape for any expensive unbounded query, and it is cheap: SSE, no
WebSocket, no job queue, no result store. The server emits an event per poll carrying the partial
records and a **resumable cursor**, so rows appear as they are found, and Stop is not "cancel and
lose everything": the cursor for where the operator stopped is already in the client's hand, and Next
continues from there. The export endpoint loops over the same cursor rather than having a second code
path. The client throttles its own re-render so a fast scan does not melt the browser.

Two adaptations, both forced by the cursor contract:

- **There is no percentage.** AKHQ computes percent as the sum of `current - begin` over the sum of
  `end - begin` across partitions, which is offset arithmetic. Malachi cannot do that, which is
  exactly why the four numbers from Conduktor (matching, scanned, consumed, elapsed) are the progress
  display and not a bar. A bar over an unknowable denominator would be a lie.
- **Exhausted and timed out are different endings, and the interface says which.** AKHQ has a bug
  worth naming so it is not copied: an empty poll sets a flag and terminates the scan, so one slow
  poll silently ends the search and reports done at whatever point it reached. Malachi's scan
  terminates with an explicit reason, and "reached the end" never renders the same as "stopped
  early". This is principle P3 applied to a query.

#### The view is a saved object, not a URL the operator has to keep

Kadeck's single best idea, and Conduktor ships a version of it as shareable filters. A **view**
bundles everything about how an operator was looking at a stream (the seek mode, the filter, the
decoder choice, the promoted columns, the limit, and a free text description) into a named object
that hangs under the topic, is listed on the topic overview, is shareable as a link with private or
organization visibility, and is itself audited on create, update and delete.

That one primitive is what turns a one off debugging session into a durable team artifact: the DLQ
triage view, the stuck consumer view. It is cheap to build, because it is the query state serialised,
and it is the feature that makes the console multi player rather than a personal tool.

#### Decoding is remembered per topic

Offset Explorer persists the key and value decoder **as a property of the topic**, applied to both
reads and writes, so nobody re-picks a codec while debugging. Kpow reaches the same place from the
other direction with an Auto mode that infers the format and then remembers the choice per topic.
Malachi does both: infer by default, remember the override per topic and per user.

The extension point for a payload nobody anticipated stays deliberately small. Offset Explorer's is
one interface with two methods, bytes to string, no broker types in the signature, dropped into a
directory with a worked example shipped in the box. That is the bar; Kadeck's lifecycle heavy codec
interface is the counterexample.

One detail from AKHQ's client that is easy to get wrong and expensive to discover: record payloads
are parsed with a lossless JSON reader, because a standard JSON parse silently wrecks a 64 bit
integer. Malachi's offsets, sizes and timestamps are all 64 bit.

Two more from Redpanda Console, both about honesty when decoding fails or a record is too big:
each payload carries a **troubleshoot report** listing which decoders were tried and why each one
failed, rendered above the payload, and an `is_payload_too_large` flag with a per request override so
an operator can pull one oversized record on demand without raising the global cap. Live tail keeps a
**hard display window of 150 rows** plus a buffer cap and a throttled flush, rather than letting the
table grow until the tab dies.

#### If a filter language is added later

Not in the first version, but the shape is decided now so it is not improvised under pressure.

Redpanda's is the most complete implementation studied: the predicate is authored in a real editor
with a generated type declaration so the bindings get IntelliSense, transpiled by the browser's own
language worker, sent as the transpiled form, and run **server side** in an embedded JavaScript VM
with a watchdog that interrupts the VM after 400 milliseconds per record. Multiple saved filters are
combined by generating one function each and ANDing them.

What the research found in that implementation and what Malachi must not copy: the sandbox is
"the VM has no host bindings" plus that interrupt, with **no instruction counter, no memory cap, no
globals allow list, and no per record VM reset**, so state one record's script sets persists into the
next. Any Malachi equivalent declares its resource limits explicitly and resets between records, or
it uses a language that cannot carry state at all, which is what Kafbat UI chose with CEL.

SOURCE: the read API is served; the screen comes with the React console.

- `GET /api/v1/records?topic=` searches a topic and streams what it finds (10.5). It seeks by `earliest`,
  `latest` (the default; with a `limit`, the newest records, newest first), `timestamp` with `at` in
  RFC 3339, `at_cursor` or `after_cursor` with `cursor`; filters by an exact `key` or a `key_prefix`
  (`key_encoding=base64` for binary keys) and by one `range`; and takes a `limit` from 1 to 500 (100 by
  default) and `max_inline_bytes` up to 1 MiB (64 KiB by default). `next` resumes it, and `Last-Event-ID`
  wins over the URL, so a reconnect with the URL it started from still resumes. No field takes a number for
  an offset. An unknown, repeated, malformed or conflicting parameter is `400`.
- A record arrives with its range, its cursor, its timestamp (RFC 3339, or null with the milliseconds kept
  when no date holds them), its key, headers and value as `{encoding: utf8 | base64, data}`, and its size. A
  value above the inline limit, or past the 32 MiB a response carries inline, is `too_large` with a
  `value_url`.
- `GET /api/v1/topics/:topic/records/:cursor` answers one record as JSON, and `/value` its whole value as an
  attachment (`application/octet-stream`, `nosniff`, `no-store`). Only the record at that very offset is
  answered: one retention or a purge removed, or one in a stretch declared lost when its segment sealed, is
  `410` with the cause, a position where no record was ever
  written is `404`. A cursor still opens its record after the range split or merged.
- A range's history is what its consumers read: its slice of each ancestor, then its own records. A
  `range` search reads that, and a search from a cursor follows the history of the range that issued it,
  so a group's committed position on a child never reads the sibling's keys; resumed, its `next` carries
  that range. An exact key reads only the lineage of the range that owns it (`Malachi.Keyspace`). A search
  over more than 32 active ranges needs a `range` or a `key`, and one over more than 128 ranges is refused,
  since that many may be open at once and a `next` names each. A timestamp search
  picks its segments by the server's clock (`opened_at`, `sealed_at`) and refines by the records'
  timestamps, and says `approximate: true`.
- Who may read, what it costs and what is audited: `docs/guides/operations.md`, "Reading records back".

GAP: the screen itself, views, per topic decoders, a filter language and reproduce, all with the React
console. Live tail is specified in 10.5 and comes once its cost on the produce path is measured.

### 6.8 Cluster

Nodes: name, status from the SWIM view, attributes, vnodes held, segments held, disk, uptime, binary
version and per machine effective version.

**Mixed version state uses etcd's two number model**: the per node binary version and the cluster
effective state machine version are always shown as a pair, never one alone, plus an explicit
rollback floor sentence such as "rollback to 0.12.0 is still possible because two members remain on
version 1". The format marker's `requires` field is the disk side of the same sentence.

**Compatibility** is a page modelled directly on RabbitMQ's feature flags screen, with the same four
states (enabled, disabled, state changing, unsupported) and a stability column. This is not an
arbitrary choice: RabbitMQ runs on the same BEAM and the same `ra` library, so Malachi's audience
already knows the screen.

**The version table is inverted**, the way `nodetool describecluster` does it: group by version and
list the nodes, with a separate unreachable bucket, so divergence is a one glance count of groups.
Eight rows, one per state machine.

**Upgrade** follows Consul's autopilot model: a named status from a small ordered set, members
bucketed by version as a stacked segmented bar, and current failure tolerance as a first class number
beside it, so the operator sees the fault tolerance the upgrade is temporarily consuming.

SOURCE (#230): `GET /api/v1/cluster` gives each member's SWIM status, incarnation, attributes,
capabilities and advertised address, and for each alive node that answered its uptime, binary version,
format marker and the effective and supported machine version of every member it hosts; with the ring
(version, fence, vnode count, pending split) and the lease (holder, fence, renewal) on a sharded control
plane, each with the time it was sampled. `GET /api/v1/ring/vnodes` pages the vnodes with the seed of
each (`seed_nodes`: the nodes it was first formed on, which `ra` membership changes leave behind) and
whether the ring marks it as formed (`formed`). A node that does not answer, or runs a release without
the read, is named rather than left out. `GET /api/v1/flags` gives each cluster
flag its state (off, on, paused), the nodes that lack its capability and the nodes that act on it already, each node's
format marker, the segments of each storage format, and the rollback floor: the newest release that a finalized machine
version or a format marker requires, enabled flags not counted. GAP: segments held and disk per node (vnodes per node the client
counts from the `machine_versions` of `/api/v1/cluster` whose `member` is a vnode `/ring/vnodes` lists), the
leader, term, commit index and unreachable members of each state machine (the API serves only its
versions), the compatibility page's stability column, and the upgrade status and failure tolerance.

### 6.8.1 Producers

The producer streams open on a node: who writes where, and how far. One row per stream: topic, range,
segment, primary, label, client address, window (appends and bytes), next and acknowledged sequence,
appends and bytes in flight, and when it opened, with the summary strip showing the open count and the
streams opened, closed and moved since the node started. A stream that keeps moving, or one whose
acknowledged sequence stops while its next keeps climbing, is the row an operator wants.

The label is what the client named itself when it opened the stream (`Malachi.Wire` `open_stream`),
shown as printable ASCII only and at most 128 bytes, so a client cannot put control characters or an
unbounded string in front of an operator. NorthGuard keeps track of its clients in a separate client
management layer (its Conductor); here the node a producer is connected to answers for it, from the
connection that holds the stream (`Malachi.ProducerDirectory`).

SOURCE: `GET /api/v1/producers` (row 14 of table 10.3), the streams of every alive node (#230 gathers each
node's listing), paged with a page token, each naming the node its producer is connected to, with a total
that is a lower bound when a node or a connection did not answer within its bound and `complete: false`
on a walk that may have missed streams for that reason; and the Prometheus series
`malachi_producer_streams_total{event}` and `malachi_producer_streams_open`. GAP: per-stream rates, which
the connection would have to count; the stream's principal, codec and compression ratio; rejects by
reason; the granted window against the requested one and why it shrank; and the per node panel the
design system shows (group commit queue, parked records, replication lag).

### 6.9 Signals

The catalogue below replaces Kpow's, which is almost entirely about partition count and would fire
permanently and meaninglessly here.

| Signal | Severity | Derived from |
|---|---|---|
| Range blocked, no replica set majority | Error | `malachi_blocked_ranges`, `GET /api/v1/ranges/blocked` |
| Segment under replicated | Error | `Placement.under_replicated/3` |
| Orphaned fence, seal did not land | Error | `malachi_cluster_orphaned_fences_total` growing in the last five minutes, reconciled since or not |
| Copy damaged, rot or torn tail on a sealed segment | Error | `malachi_storage_integrity_failures_total{reason}` |
| Scrub found something unrepairable | Error | `malachi_storage_scrub_segments_total{result="unrepairable"}` |
| Storage failure | Error | `malachi_storage_failures_total{reason}` |
| Replicas in one failure domain | Warning | `malachi_domain_violations{topic}` |
| Consumer lost data to retention | Warning | `malachi_retention_skips_total{origin="cursor",cause="expired"}` |
| Retention sweep not running | Warning | `malachi_retention_sweep_duration_seconds_count` flat on every node |
| Control plane version stuck | Warning | `malachi_ra_machine_version_stuck{machine}` (#230) |
| Rollback floor above this binary | Warning | `rollback_floor` of `GET /api/v1/flags` |
| Vnode without coordinators | Warning | #217 |
| Unexpected messages rising | Info | `malachi_unexpected_messages_total{server,kind}` |
| Split not keeping up | Info | GAP, needs the per range load signal |

On a sharded control plane the leader of each vnode heals and sweeps for its own vnode, and no report says which
vnodes it covers. So a blocked range fires, and so does a sweep that ran nowhere, but neither signal is `ok` there:
it is `not_measured` until each vnode reports for itself. The two signals read from the answering node's metadata
(under replicated, one failure domain) are `ok` only once that node has read every vnode at least once.

Two rules from Kpow's Signals screen carry over. Each issue row's **first column is Actions**, a short
list of next best investigative steps specific to that check and that resource, so the row says what
to do and not only what is wrong. And the counters are recorded as ordinary time series, so trends
exist without keeping issue history.

Note the deliberate omission: a scrub failure counter alone reads zero both when all is well and when
nothing is looking, which `operations.md` already warns about. The signal therefore pairs the failure
counter with the liveness of `result="verified"`.

### 6.10 Access

Users with their permissions and ACL grants; ACLs with pattern scoping; sessions with the ability to
revoke one; lockouts with the ability to clear one; and the audit log.

The **Audit** tab, at `admin`, lists what `GET /api/v1/audit` answers: every preview and apply of a console
change, with when, which change, who, its outcome (and "may have been applied" when it may) and the reason in the
reader's language. Its filters (kind, outcome, change, who) are in the address, so the link a notice gives opens
the entry itself, in a sheet with the request, its details without credentials, and every outcome linked to it
from every node, the answer the client got told apart from what the change recorded. It refreshes every 15
seconds while it is open, and less often once more pages are loaded, since a refresh reads each of them again.

One screen answers a question the guides currently make an operator answer by hand, one user at a
time: **who would lose access if strict ACL mode were enabled now**. `per-topic-acls.md` describes
that rollout as a per user loop with no aggregate view.

The shape for that screen comes from Redpanda Console's Permissions view, which is a list of
collapsible **principal cards** rather than a flat table. Each card header carries the principal, a
deny count when there is one, and a summary line such as "3 direct grants, 2 via roles". Expanded, the
direct grants are editable and the inherited ones sit under a spanning sub header naming the role
they came from, read only. Reading a permission model by principal is what answers the question an
operator actually has, which is never "who can read this topic" but "what can this account do".

One default from that product is worth naming so it is not copied: deleting a role there always
deletes its ACLs as well. Malachi separates the two, and a delete that would orphan or remove grants
says so and counts them, per P4.

### 6.10.1 The console role is not a wire permission

This is the one place where the reference product found a real defect in Malachi's model rather than
a missing screen.

Malachi has exactly three permission atoms, `:admin`, `:produce` and `:consume`
(`auth.ex:229-241`). The last two are **wire protocol** permissions, and they incidentally confer
dashboard read access: a `:produce` account can read `/metrics`, `/topic` and `/rate_limits` today
(`dashboard.ex:292-316`). A data plane capability is leaking into the operator surface, and the only
alternative the model offers is `:admin`, which grants everything.

Redpanda Console keeps the two separate and says so in its documentation in as many words: a console
role does not grant access to the data APIs, and a console admin is not a cluster superuser by
default. Its console roles are exactly three, cluster wide, and strictly nested: **viewer** reads,
**editor** adds the mutations that are not security, **admin** adds users, ACLs and diagnostics.

Malachi adopts the same separation. The console gets its own three roles with the same nesting, the
existing atoms stay what they are, and being able to produce to a topic stops implying being able to
read the cluster's operational state. This landed with #228: `Malachi.Auth.ConsoleRole` holds the three
roles, `Malachi.Console.Access` holds the one route table, and `GET /api/v1/me`
reports the role and its capabilities.

SOURCE: `GET /users` (with each user's console role), `PUT /users/:u/role`, `GET /users/:u/acls`, the
counters, and, at the `admin` role (#230), `GET /api/v1/sessions` (every node's active sessions, each
named by its digest and never by any part of its token) and `GET /api/v1/lockouts` (the cluster's locked
accounts, each with when it ends and when it began, `locked_at`, which is `null` once the failed attempts behind it
have been idle for an hour and are forgotten). Three mutations act on them at the same role, under the contract of
10.4: revoking a session, revoking every session of a user, and clearing an account's lockouts. GAP:
a user's MFA state and last seen
time are not recorded, and a user's `created_at` and `updated_at` are never returned by any of the three
existing surfaces.

### 6.11 States

Every screen specifies four states, and they are not decoration.

- **Loading.** A skeleton of the layout, not a spinner, and a thin top progress bar for a refresh
  rather than a dimming overlay, so a fast refresh does not flash.
- **Empty.** The empty state contains the action. KafkIO's "Search to display messages" with a
  clickable Search link beneath it is the model, not a bare blank table.
- **Error.** Inline, in the panel that failed, with the page heading, tabs and metric band still
  interactive (P1). Toasts are deduplicated by request URL so a flapping endpoint produces one
  notification, not a stack.
- **Denied.** The control stays visible and inert, with a tooltip naming the missing permission and a
  sub line naming the domain reason (P5).

A fifth state is specific to this product: **stale**. Conduktor makes the freshness of its own view a
first class widget on the home page. Malachi's SSE stream can drop, and when it does the interface
says so, marks the gap honestly, and does not quietly render old numbers as current.

---

## 7. The workspace layout and the desktop application

### 7.1 What is bought, and what is not

Malachi buys the IDE layout **contract**: named regions, tabs keyed by a resource identity, a command
palette, and layout that survives a restart. It does not buy an IDE **host**. A VS Code extension is
specified in 7.6 and deliberately not built, for reasons recorded there.

The workspace is a second layout of the same React application, reachable in the browser and shipped
as a Tauri desktop application from the identical `dist/`.

### 7.2 The resource URI comes first

Every rule in this section derives from one decision, so it is made first:

```
malachi://<cluster>/topic/<t>/range/<id>?view=records#cursor=<opaque>
```

Same URI opens the same tab. A different `view=` opens a second tab of the same resource. Tab
deduplication, tree synchronisation, layout persistence and deep links are all consequences.

### 7.3 Regions

| Region | Holds | Cap |
|---|---|---|
| Activity rail | The ten sections of section 5, collapsed to icons | 6 visible, rest in an overflow |
| Side bar | The cluster tree, keyed by range id | 3 to 5 views per container |
| Document area | Tabs, splittable | Tabs are resource URIs |
| Bottom panel | Health log, Output, Query results, Problems | Tabs |
| Status bar | Left: cluster scope. Right: active document scope | 6 items |

The health log is the KafkIO idea worth copying outright: an ambient dock that polls **every
connected cluster** on a cycle and prints a labelled block per cluster, so degradation on a cluster
the operator is not currently looking at still reaches them. Its only control is an autoscroll
checkbox.

Panels get numeric addresses, `Alt+1` through `Alt+6`, following JetBrains rather than VS Code.
Skilled operators memorise that 4 is segments; hunting an icon rail is slower.

The status bar's warning slot carries the mixed version rolling upgrade state from 6.8, and only
`errorBackground` and `warningBackground` are used as colours.

### 7.4 The split and merge tombstone contract

This is the part of the layout no Kafka console can teach, because a Kafka partition never stops
existing.

When a range splits while a tab for it is open, the tab is **not closed**. It is marked tombstoned,
its actions are disabled, its cached cursor is invalidated **loudly**, and an inline action offers to
open the children. Merge is mirrored. This is VS Code's `closeOnFileDelete: false` posture, applied
to an object that genuinely ceased to be writable.

Silently re-anchoring a cached cursor after a split would show an operator the wrong records during
an incident, which is the worst possible moment. After a split the children take the parent's cursor and it
names the same record there (section 3.4), but only in the child whose keys hold it, which is for the operator to
choose; after a merge the merged range refuses it. An offset is another matter: a child restarts at zero, so an
offset of the parent means nothing in it.

The tree is keyed by range id and expansion state is an id set, so a split or merge storm cannot
destroy expansion and scroll position. Auto reveal is defeatable, for the same reason VS Code makes
explorer auto reveal optional.

### 7.5 Dirty state, and the one document that has it

**A read only inspector never shows a dirty indicator.** A dot on a segment inspector reads as
pending writes to a Raft sealed object, which is a lie.

Exactly one kind of document may go dirty, and it is borrowed from the `vscode-kafka` extension,
whose best idea beats every web console studied: **produce and consume are a file, not a dialog**. A
`.malachi` request document is versionable, diffable, shareable and reviewable. Config editors for
ACLs and retention are the only other dirty capable documents.

### 7.6 Command palette

`Cmd+K` or `Ctrl+K`, not `Cmd+B`, which `SIDEBAR_KEYBOARD_SHORTCUT` already owns. A prefix grammar,
which no reference console has, so it is a differentiator rather than a copy:

| Prefix | Selects |
|---|---|
| `>` | Commands |
| `@` | Ranges |
| `#` | Segments |
| `:` | Seek to cursor |

### 7.7 The desktop shell

Tauri 2, wrapping the identical web build. `single-instance` is registered first, which the plugin
documentation requires. The tray is menu only, because **Linux emits no tray click events at all**,
and Linux is Malachi's only production platform. The native menu is authored twice, because macOS
uses submenus where Windows and Linux use a window menu. File system permissions are scoped per
window label.

**The Tauri phase is gated on one measurement, taken before any certificate is bought.** Tailwind v4
requires Safari 16.4 with no documented fallbacks, WebKitGTK on Linux is whatever the distribution
ships, and Linux is the only platform that matters here. Build the console and open it in the oldest
WebKitGTK 4.1 Malachi supports. If it renders wrong, the desktop shell is not viable in this form and
the decision is revisited rather than worked around.

Linux distribution is planned around **AppImage**, because `.deb` and `.rpm` cannot self update
through the updater plugin. Shipping them anyway is a deliberate choice to be made in the open, not
a default.

Code signing is an organisational cost, not a configuration line: an Apple Developer ID certificate
plus mandatory notarisation, and a Windows certificate that has been hardware token or cloud HSM
bound since June 2023.

### 7.8 The VS Code extension, specified and not built

If it is ever demanded by name, it is built without a webview: a `TreeView`, a
`TextDocumentContentProvider` on a `malachi:` scheme so a detail opens as a plain read only editor
(which gives free theming, find, split, and diffing two segment copies as text, which is genuinely
useful), a `LogOutputChannel` per subsystem, one or two status bar items, and `QuickPick` commands.

It is not built now because shadcn theming and the VS Code theming API are mutually hostile: one is
eight tokens, the other is roughly a thousand `--vscode-*` variables from an arbitrary user theme
with no documented change event. Bridging them adds a fourth divergent styling target. Microsoft's
own `@vscode/webview-ui-toolkit` was archived in January 2025 with no supported successor, and
Microsoft retired Azure Data Studio rather than maintain a forked shell beside an extension.

---

## 8. The terminal UI

### 8.1 What ratatui is, and what it is not

ratatui is a **renderer, not a framework**. It gives no event loop, no focus manager, no view router,
no modal stack, no keymap registry and no theming. Choosing it means writing those. That is not a
reason to avoid it, but it is a scheduled deliverable rather than a discovery:

**`malachi-tui-core` is built first**, before a single screen is drawn: event loop, focus manager,
view router, modal stack, keymap registry, help generator, token resolver.

The decisive argument for Rust is not the library. It is that **Tauri's backend is Rust**, so a
shared `malachi-client` crate (API client, domain types, login, live stream, search, translation catalog, shared keys)
pays for two of the three surfaces. The workspace is `tui/`: `malachi-client` knows nothing of a terminal,
`malachi-tui-core` holds what ratatui does not give, and `malachi-tui` the screens.

The highest value pattern to port from elsewhere is Bubble Tea's `key` plus `help` pairing: key
bindings are declared as data and the help footer is **derived** from that data, so help cannot drift
from bindings. For a bilingual product this is worth more still, because the binding's description is
then the only thing that needs translating, in one place.

### 8.2 Prior art

The real prior art is **yozefu** (`MAIF/yozefu`), a Rust and ratatui Kafka explorer with a single
binary, an SQL like query language, user defined filters in WASM and a headless CLI mode; and
**kaskade**, in Textual, which publishes its whole keymap. Both are worth reading before writing
`malachi-tui-core`.

yozefu's default is adopted directly: **it does not commit offsets automatically, to avoid altering
cluster state**. The Malachi inspector does the same.

A claim that Kpow shipped a CLI and a terminal UI in September 2026 was investigated and **could not
be substantiated**: six primary source checks (the Kpow changelog, the Factor House changelog, the
`factorhouse/kpow` repository, the documentation navigation, the product page and a targeted search)
found no such release. It is recorded here so nobody repeats it.

### 8.3 Layout and keys

Three regions: a one line header carrying cluster, section and the live count; the body; and a two
line footer carrying the derived help and the status chip.

| Key | Action |
|---|---|
| `1` to `9`, `0` | Jump to the section of that number in section 5 |
| `[` / `]` | Previous and next sub view |
| `/` | Filter, on every list |
| `Enter` | Open detail |
| `Esc` | Dismiss, one level |
| `g` / `G` | Top and bottom |
| `p` / `r` | Pause and resume a live view, and read again, as in the web console |
| `:` | Command palette, same grammar as the web |
| `?` | Full help, generated from the keymap |
| `q` | Quit |

Section numbers match the web sidebar order exactly, so the two surfaces teach each other. The keys both have come from
`assets/src/keymap.json`, compiled in, and that file rules: a key it takes is given up by the terminal's own, and a test
fails so that the command gets another.

From 120 columns on, the ten sections are listed in a column of 14 at the left. The mouse is a shortcut and never the
only way: a click runs the command a key runs. The screens are drawn in [terminal-ui.md](terminal-ui.md), and the
[guide](../guides/terminal-ui.md) has every key.

### 8.4 Color, and the degradation that must be written by hand

ratatui's own documentation states that crossterm and termion **do not degrade** an RGB colour and
that the display will be unpredictable, naming macOS Terminal.app as a case that may show glitched
blinking text. A third party claim that ratatui degrades automatically is contradicted by the primary
documentation. Degradation is therefore a component Malachi writes:

truecolor, then the nearest entry in the 6x6x6 cube and grayscale ramp **matched in a perceptual
space**, then a **hand declared** 16 colour map, then no colour at all.

Detection order, following `terminfo.dev`:

1. An explicit application flag
2. `NO_COLOR`, present and non empty
3. `TERM=dumb`
4. stdout is not a tty
5. `COLORTERM` is `truecolor` or `24bit`, the only positive truecolor signal
6. `TERM` patterns. `xterm-256color` means an indexed palette, not 24 bit
7. OSC probes, in parallel, 100 to 200 ms timeout, degrade on no reply
8. ANSI 16

Every auto detected axis has an explicit override, as btop does, because auto detection will be wrong
for someone: `color_mode: auto|truecolor|256|16|none`, `theme: light|dark|auto`,
`glyphs: nerd|unicode|ascii`, and `theme_background: off|on` for an operator who wants the theme's
background painted rather than inherited.

**Colour depth and glyph richness are two orthogonal axes** with separate keys. Conflating them is
the most common design error in this category. Nerd Font glyphs are opt in, off by default, and
**versioned**, because codepoints moved between Nerd Fonts v2 and v3 and there is no reliable way to
detect glyph coverage.

The background token defaults to the sentinel `default`, emitting no colour and inheriting the
terminal's own background, which is k9s's choice. A TUI that paints its own dark background inside a
configured light terminal reads as broken and destroys transparency setups. The base foreground is
the same sentinel for the same reason: a fixed white foreground over an inherited light background
is unreadable, while the terminal's own foreground is chosen to contrast with its own background.
The two are inherited together or painted together: with `theme_background: on` both come from the
same theme, the theme's `background` and `foreground` tokens in truecolor and 256 colours, and in 16
colours ANSI 0 behind ANSI 15 for the dark theme and ANSI 15 behind ANSI 0 for the light one, because
an inherited foreground over a painted background can be dark on dark.

### 8.5 Widget mapping

Every screen maps to real widgets before it is designed, so the terminal is not an afterthought:
`Canvas` for the keyspace heatmap, `Table` for range and copy inventories, three stacked `Gauge` or
`LineGauge` for the three rebuild bars, `Sparkline` for rates, a hand rolled row of styled `Span`s
for the state timeline, `Tabs` for sub views, and `Clear` for the pinned tooltip popup.

### 8.6 Testing

`TestBackend` with snapshot assertions covers layout. Two gaps are known and planned around: it does
not cover the event loop, key handling or terminal setup and teardown, and **asserting with colour is
not supported**. Since colour token fidelity is the whole point of section 4, token tests are unit
tests over the palette resolution function, not snapshots over rendered frames. A real PTY harness
covers the integration layer: the binary runs against a node that is told what to answer, and a terminal emulator reads
what it drew. The image's own binary is then run against a real node, its login approved by the browser suite.

---

## 9. The consistency contract

Five artifacts, each with exactly one source of truth, each with a CI gate. This is what
makes three interfaces one product rather than three that resemble each other.

| Artifact | Source | Consumers | Gate |
|---|---|---|---|
| `docs/design/design-tokens.json` | Hand authored in OKLCH | `tokens.css`, `generated.rs`, `tokens.ex`, `tokens.snapshot.json` | `mix malachi.tokens --check`: stale output; no raw colour literals; cross language contract; contrast, deuteranopia, colors kept apart, gamut and terminal distinctness |
| `assets/src/keymap.json` | Hand authored | Web registry, kbd hints, cmdk entries, `?` overlay, ratatui dispatcher, native menu | Collision test per surface |
| `docs/design/commands.json` | Hand authored | Web palette, TUI palette, workspace context menus, native menu | Every command has both locales and a destructiveness flag |
| Translation catalog | `lib/malachi/i18n.ex` | Web (`assets/src/generated/i18n/`), TUI, desktop | `mix malachi.console.export --check` |
| `docs/api/openapi.json` | Hand authored | The web console's types and the terminal's (`malachi-client`), by one generator | `Malachi.Console.ApiContractTest`, and every answer the console's tests get: routes, roles, error types, bodies and stream events are the documented ones |

`commands.json` carries, per command: id, parameters, a **destructiveness flag**, and both locales.
That flag is not decoration: it picks `Dialog` versus `AlertDialog` on the web, the confirmation
prompt in the terminal, and the context menu treatment in the workspace. The same nouns and verbs
rendered three ways is what design consistency means here.

**One state vocabulary.** A damaged copy is the same word, the same severity rank and the same
explanation sentence in the browser, the terminal and the desktop.

---

## 10. The API contract

### 10.1 What exists today

Auth is the console role each route requires (#228, `Malachi.Console.Access.routes/0`); every error is
`application/problem+json` (section 10.3).

| Route | Auth | Shape |
|---|---|---|
| `GET /csrf` | Public | The login's `csrf_token`, and the cookie it is checked against |
| `POST /login` | Public, rate limited | The browser's login: JSON with that `csrf_token`, refused cross-site (`Malachi.HTTP.LoginGuard`); answers `{"s":"ok"}` and the `malachi_token` cookie |
| `POST /token` | Public, rate limited | The scripts' login: JSON in, `{"s":"ok","token":"<43 chars>"}` out, no cookie. **The CI Docker smoke test parses this `token` key; it must not change** |
| `POST /logout` | Public | Ends the session the request carries and clears the cookie |
| `GET /metrics` | Viewer | Content negotiated: `Accept: text/plain` gives Prometheus 0.0.4, anything else gives JSON |
| `GET /topic?name=` | Viewer | Ranges and segments, unpaged |
| `GET /rate_limits` | Viewer | |
| `GET /policies`, `GET /topics/:t/policy` | Viewer | |
| `GET /users`, `/users/:u/acls`, `PUT /users/:u/role` | Admin | Full CRUD |
| `GET /api/v1/users` | Admin | The accounts with their permissions, role and grants, paged (6.10) |
| `GET /api/v1/policies`, `/topics/:t/policy` | Viewer | Storage policies and the one a topic is bound to |
| `GET /api/v1/signals` | Viewer | What needs attention across the nodes, with next steps (6.9) |
| `GET /api/v1/records`, `/topics/:t/records/:c`, `/topics/:t/records/:c/value` | Editor, with `consume` on the topic | The record search (SSE), one record, its value as a file (6.7) |
| `GET /api/v1/me` | Any session | Role, capabilities, permissions, locale, cluster identity |
| `GET /api/v1/producers` | Viewer | The cluster's open producer streams, paged (6.8.1) |
| `GET /api/v1/cluster`, `/api/v1/ring/vnodes` | Viewer | Nodes, ring, lease, machine versions, format markers; the vnodes, paged (6.8) |
| `GET /api/v1/flags` | Viewer | Cluster flags, the rollback floor, segments per storage format (6.8) |
| `POST /api/v1/flags/:f/enable`, `/flags/:f/pause`, each also `.../dry_run` | Admin | The flag mutations, under the contract of 10.4; an API token is refused them all |
| `GET /api/v1/topics`, `/topics/:t/ranges`, `/topics/:t/segments` | Viewer | Topics, ranges and segments with per copy health, paged (6.3, 6.6) |
| `GET /api/v1/groups`, `/groups/:g?topic=` | Viewer | Consumer groups, members, assignment, committed positions (6.5) |
| `GET /api/v1/metrics/history` | Viewer | Per node per second series, as columns (6.2) |
| `GET /api/v1/stream` | Viewer | SSE: overview deltas with resumable ids (10.5) |
| `GET /api/v1/sessions`, `/api/v1/lockouts` | Admin | Active sessions by digest, locked accounts (6.10) |
| `POST /api/v1/sessions/:digest/revoke`, `/users/:u/sessions/revoke`, `/lockouts/:u/clear`, each also `.../dry_run` | Admin | End one session or all of a user's, lift an account's lockouts (6.10, 10.4) |
| `POST /api/v1/policies/:p/define`, `/policies/:p/delete`, `/topics/:t/policy/bind`, each also `.../dry_run` | Editor | The storage policy mutations, under the contract of 10.4; an API token is refused them all |
| `POST /api/v1/topics/:t/delete`, also `.../dry_run` | Admin | Delete a topic with its ranges, segments and committed positions (10.4) |
| `GET /health`, `/ready` | Public | |

Every Viewer route, and `GET /api/v1/me`, also takes an API token in `Authorization: Bearer`: a long lived, read
only credential for a machine, never above `viewer` whatever its owner's role (`Malachi.Auth.ApiToken`).

### 10.2 The rate limiter, which blocked everything else

This is what the split below fixed. The `:dashboard_auth` token bucket was consumed by **every authenticated request**, not only by
logins (`dashboard.ex:268-271`). Configured at 10 per 60 seconds with continuous refill, that is ten
requests then one every six seconds, **per IP**. Today's page survives only because it makes one long
lived SSE connection. Two operators behind one NAT already interfere.

The split is the first item of work in this whole document:

| Route class | Bucket |
|---|---|
| `POST /login`, `POST /token` | `:dashboard_auth`, unchanged, because brute force is real |
| `/api/v1/*` | `:dashboard_api`, keyed by session rather than IP |
| Any route, with an API token | `:api_token`, keyed by the token's digest |
| `/api/v1/stream` | One token when it opens. A user may have 8 open and a node 256; past that, 429 |

### 10.3 The API, and the gaps in priority order

`docs/api/openapi.json` (OpenAPI 3.1) describes every `/api/v1` route and the login's, with the role each one
takes (`x-required-role`), the events of each stream (`x-events`) and an example of every read. A test fails when a
route, a role, an error type or a member of an answer is not in it.

All new routes live under `/api/v1`. Errors are **RFC 9457 `application/problem+json`** with `type`
as a **translation key** and the data in extension members, because `Malachi.I18n.locale/0` is node
global: a phrase translated on the server comes out in the node's language, not the operator's.

Pagination follows AIP-158 literally: an opaque, non parseable page token, an empty
`next_page_token` only at the end, and a dedicated UI state for an expired token. Totals follow
Elasticsearch's contract, `{count, relation: "eq" | "gte"}`, rendered as `10,000+` when the relation
is `gte`. **No page numbers, no "N of M", and no scrollbar proportional to the dataset.**

Two more members recur, and the client renders both (#230):

- **A read that each node holds for itself is gathered from every alive node** (`Malachi.Console.Fanout`),
  the way NorthGuard's metadata layer gives "a unified view" of what is beneath it. A node that did not
  answer is named in `unanswered_nodes` and one whose release lacks the read (a rolling upgrade) in
  `unsupported_nodes`; either makes a total `gte` and a walk `complete: false`. So does a membership view
  that could not be read (`"membership": {"state": "unavailable"}`), since the nodes it would have named were
  not asked.
- **A read of a process that serves clients is sampled** (`Malachi.Console.Sampler`): the broker's
  metadata, the membership's gossip loop, the ring and lease leaders, the scrubber, the replication
  server's failure latch, the group coordinators and the lockout store are read at most once per
  `MALACHI_CONSOLE_SAMPLE_MS` (1000 by default) per node, however many operators look, and not at all
  while nobody does. A response from a sample carries `sampled_at`, and `stale: true` when a newer read
  failed and an older sample is all there is. The storage policy of one topic and the view a record search
  opens with are asked of the broker each time.
  One route is apart: the record a cursor names is found in the metadata read from the vnode that owns the topic, as
  a send finds its route, because the record may be younger than any sample. It is one read per record someone opens,
  and the sample answers when the vnode does not.

| # | Endpoint | Unblocks | Note |
|---|---|---|---|
| 1 | Split the rate limit buckets | Everything | Not an endpoint, a precondition |
| 2 | `GET /api/v1/me` | The whole shell | Role, permissions, locale, cluster identity. **Delivered (#228)** |
| 3 | `GET /api/v1/records` | 6.7, the largest gap | Seek by the five modes, filter, key lookup. **Delivered**, with the single record routes; live tail is a gap |
| 4 | `GET /api/v1/ranges/blocked`, `POST /api/v1/topics/:t/ranges/:r/seal` | 6.4, #91 | **Delivered**: the listing at `viewer`, a block of 100 ranges sampled once in 15 seconds so that anyone looking costs the replication servers nothing more, and the seal at `admin` as a mutation of 10.4 at an offset the **caller states explicitly**, so a stale view fails instead of discarding more than the operator saw |
| 5 | `GET /api/v1/cluster` | 6.8 entirely | Nodes, ring, vnodes, lease, eight machine versions, format marker. **Delivered (#230)**, with `GET /api/v1/ring/vnodes`; the flags and the rollback floor by `GET /api/v1/flags` |
| 6 | `GET /api/v1/groups` | 6.5 | Members, assignment, generation, committed positions. **Delivered (#230)**, with the records and bytes behind, the time lag and the headroom; the bytes left before the headroom changes are a gap |
| 7 | `GET/PUT /api/v1/topics/:t/retention` | #194 | Zero is a real budget; unset, inherited and zero stay distinct |
| 8 | `POST /api/v1/ranges/:id/split` | #30 | Plus the range map with sizes |
| 9 | `GET /api/v1/topics/:t/segments` | 6.6 | Damaged and failed copies, under replication. **Delivered (#230)** under the topic; `ReplicaTracker` state is a gap |
| 10 | `GET /api/v1/sessions`, `/lockouts` | 6.10 | **Delivered**: the listing (#230), and revoking and clearing as mutations (10.4) |
| 11 | `GET /api/v1/metrics/history` | Sparklines without waiting | **Delivered (#230)**: columns per node, a closed list of series |
| 12 | `GET /api/v1/i18n?locale=` | 12.2 | |
| 13 | Per range load signal | 6.4's heatmap | #29. The hardest one: the measurement does not exist |
| 14 | `GET /api/v1/producers` | 6.8.1 | The open producer streams. **Delivered (#275)**, across the cluster since #230 |
| 15 | `GET /api/v1/signals` | 6.9 | **Delivered**: every check, `firing`, `ok` or `not_measured`. Vnodes without coordinators and a split behind the load are never measured yet, nor is the absence of blocked ranges or of a stopped sweep on a sharded control plane |
| 16 | `GET /api/v1/users` | 6.10 | **Delivered**, with every ACL grant, at `admin` |
| 17 | `GET /api/v1/policies`, `GET /api/v1/topics/:t/policy` | 6.3 | **Delivered**: the policies, and what one topic resolves to field by field |

#### The design system's screens against the read API

Every field the console prototype in the design system shows (page Malachi Console Prototype) was checked
against the routes above. Left out are Records, the mutation dialogs, Settings and
the shell's controls, and Users, ACLs and Audit, which have their own routes. The console shows a GAP as
not measured or not at all, never as a value it made up. A field the client derives from what a route returns counts as served.

| Screen | Served | GAP |
|---|---|---|
| Shell | Cluster name, colour and icon, user, role, locale (`/me`); node count and release (`/cluster`); live state (`/api/v1/stream`) | |
| Overview | Nodes alive of total; topics, ranges, segments and bytes; produce and consume rates (from the counters); flush p50, p99, p999 and count; disk by topic | Failure tolerance, health score, flush maximum |
| Topics | Name, state, policy, ranges and segments active of total, bytes, groups, keyspace, domain violations | The activity sparkline, retention in force, its source and last sweep (#194) |
| Ranges | Key slice, state, lineage; blocked ranges with where each copy ends: a viewer sees the evidence, an admin seals (`GET /api/v1/ranges/blocked`) | Split and merge history, the keyspace map (#29) |
| Segments | Seg, range, records, bytes, copies, primary by node name, age (from `opened_at` and `sealed_at`), composite health, under replicated and damaged counts, scrub verified per hour (from its counter) | `behind`; per copy records, bytes, tail, digest and the authoritative copy; rebuild progress; explain placement |
| Consumers | Group, topic, members, generation, a restarted coordinator, positions per range and the cursor token the cursor chip shows, the age of the last commit, records and sealed bytes behind, the time lag and the headroom state | The bytes left before the headroom changes |
| Producers | Open streams; per stream label, topic, node, client address, opened at, sequences, window, in flight | Principal, codec, accepted rate, rejects by reason, shrunk and idle states, the per node window panel |
| Cluster | Members and SWIM status, attributes, uptime, binary and machine versions, vnodes per node (the `machine_versions` members that `/ring/vnodes` lists), lease, format marker, effective version; flag states, rollback floor and segments per storage format (`/flags`) | Failure tolerance, leader, term and commit per state machine, segments and disk per node, stability of each flag, upgrade status |
| Signals | Every check with its severity, count, resources and next steps (`/signals`) | Vnodes without coordinators, a split behind the load |
| Access (sessions, lockouts) | Principal, address, started, last request; locked principal, reason (from the attempt count), when it began, expiry | MFA and last seen; strict ACL impact |

### 10.4 Mutations

Every state changing route of `/api/v1` is a mutation, served by one executor
(`Malachi.Console.Mutation`) under one contract. A mutation is declared once in the route table
(`Malachi.Console.Access.mutations/0`), and that declaration adds both of its routes, so no mutation exists
without its dry run, and no other `/api/v1` row takes a method other than `GET`:

| Route | Body | Does |
|---|---|---|
| `POST <object>/<action>/dry_run` | The change, without `expected` | Answers the exact plan, changes nothing |
| `POST <object>/<action>` | The change, and the `expected` the dry run returned | Applies it, only against that state |

The storage policy mutations are the first: `POST /api/v1/policies/:p/define` (`{"fields": {...}}`),
`POST /api/v1/policies/:p/delete` (`{"force": bool}`) and `POST /api/v1/topics/:t/policy/bind`
(`{"policy": name | null}`), all at `editor`. The dashboard's `PUT` and `DELETE` writes on `/policies/:p`
and `/topics/:t/policy` are gone; its two reads stay. The CLI and the wire frames are unchanged.
`POST /api/v1/topics/:t/ranges/:r/seal` (`{"offset": N}`) seals a blocked range, at `admin`: it gives data up for good.

**The plan.** Every dry run answers the same members, whatever the mutation: `mutation`, `target`,
`expected`, `plan` (`state_machines`, `changes` field by field, `segments_sealed`, `copies_fenced`,
`cursors_moved`, `topics` as `{count, names}` with at most 100 names, `records` as `{count, relation}`)
and `audit_id`. `records` is a floor (`relation: "gte"`) when the copies that would say exactly are out of
reach, which is what the manual seal of a blocked range answers when a majority is gone. The policy
mutations add `records_kept` and `segments_expiring`, an estimate from this node's sampled metadata at
`sampled_at`; with no fresh sample they are `null` and the plan says `"estimate": "unavailable"`.

**Compare and set on the objects, not on an index.** `expected` is the state of the objects the change
depends on, in JSON the client sends back unchanged: a policy's definition, the topics bound to a policy a
deletion would leave without one (as a count and a SHA-256 digest), a topic's binding (its root range, which
tells a topic apart from one deleted and created again under its name, and its policy). Defining a policy
expects its definition alone: it touches the policy store only, so the vnodes holding the topics bound to it
are read to describe its effect and, when they do not answer, the plan says so instead of refusing. The apply plans again from fresh state, read
linearizably from the state machine that owns each object, never from a cache:

* no `expected`: `428 errors.mutations.expected_required`;
* a different one: `409 errors.mutations.state_changed`, with `changes: [{path, expected, actual}]` and
  no new `expected`, so a client previews again rather than applying blindly;
* the same: the change is submitted with the server's own expectation, which the owning state machine
  checks in the same command that changes it (machine version 17). A refusal there means the state moved
  between the check and the commit, answered with the same `409`, or with `changes: []` and
  `reason: "changed_and_restored"` when it has moved back since. It may also be the request's own command:
  `ra` sends it again to the next member of a vnode when the one it asked goes down, and the first may have
  committed it. So for a delete or a bind, whose commands go to a vnode, the answer is
  `503 errors.cluster.control_plane_unavailable` with `reason: "outcome_unknown"` instead when planning again finds
  what the request asked for (the topic it deleted gone, or another topic created under its name since; the topic
  bound to the policy asked for under the same root), and equally when planning again fails or crashes, since it
  then cannot tell;
* a refusal that may follow a commit (a timeout, a broker or a leader lost mid-call, its node down or shut down,
  directly or behind a vnode) keeps its own problem type and carries `reason: "outcome_unknown"` beside it. So does a
  member that was not running (`noproc`, `system_not_started`): that answer is only the last server tried, after the
  members before it, a leader that took the command and went down among them, were passed over;
* a crash of the apply itself (a raise, an exit or a throw) is `503 errors.cluster.control_plane_unavailable`
  with `reason: "outcome_unknown"` and the `audit_id`, since the change may have been made before it; the crash is
  logged with its trace;
* a raise while planning again after a refusal of any other change is `500 errors.http.internal` with the
  `audit_id`: its command is never sent again, so the refusal proves nothing was applied.

An index would refuse an apply for any change anywhere in the cluster; the object's own state refuses it
only for a change that matters to it, and a value that moved and came back leaves the plan exact. A
change that spans two state machines (binding a topic to a policy defined elsewhere) checks the second
before it submits to the first; the window between them is documented in `Malachi.Policies`.

**The seal of a blocked range** is the one mutation that acts outside the state machine, so three things differ.
What it depends on is on the replicas' disks as well as in the vnode: `expected` holds the topic's root, the
segment, the offset, where the next segment starts and what every replica answered, silent ones included, and
each fence compares its copy with that in the call that closes it. It runs on the node that leads the topic's
vnode, in a task a disconnected client does not stop. And a fence has no inverse: a seal that fails after its first
one answers `409 errors.ranges.seal_interrupted` with its `cause`, or `errors.cluster.control_plane_unavailable` when
the vnode did not answer, never `state_changed`, which says that nothing was applied. It leaves the range blocked with
fenced copies, which a new dry run shows and a new apply finishes. Its plan adds `acknowledged_loss` (`none` or
`unknown`), `offsets_declared_lost`, `silent_replicas`, `groups_ahead` and `groups_beyond`; an unknown loss and
each group of `groups_beyond` must be accepted in the body (`accept_unknown_loss`, `accept_groups_beyond`), or the
apply is `409 errors.ranges.loss_not_accepted` with nothing fenced.

**Deleting a topic** (`POST /api/v1/topics/:t/delete`, body `{}`, at `admin`) is one command to the topic's vnode, whose
plan is read on the node that leads it:

* `expected` is `{"root", "ranges", "segments", "sealed": {"records", "bytes"}, "groups": {"count", "digest"}}`. The
  root range is checked by the command itself (machine version 20), so a topic created again under the name survives
  with `409 state_changed`; the rest is compared before the command is submitted. What the active segments hold is
  left out, since every write changes it, but a segment that rolls or expires does change `expected`.
* The plan adds `ranges` and `segments` as `{active, total}`, `bytes` as `{count, relation}`, `groups` as
  `{count, names}` with at most 100 names, `silent_replicas`, and `acls_kept`, how many grants cover the name and stay
  (`null` when they could not be read). `records` is `eq` when every replica of every active segment said where its
  copy ends, and `gte` otherwise. `bytes` counts the sealed segments of one copy, so it is `gte` while one is active.
* `views_refresh_ms`, beside the plan and in the result, is how often a node renews its view: until it does it may
  acknowledge a write for the deleted topic, which goes with it. Nothing is sealed first.
* A held topic is `409 errors.topics.legal_hold` on both routes, a missing one `404 errors.topics.not_found`, one a
  split is moving `503 errors.cluster.control_plane_unavailable` with `migrating` or `split_in_progress`. A commit
  that failed without a refusal of the vnode's is the same `503` with `outcome_unknown`.

**Sending a record** (`POST /api/v1/topics/:t/records/send`, at `editor`) stores one record in the topic, for trying a
topic out or repairing it by hand. It is no producer: it has no stream, no sequence and no deduplication.

* The body is `key` (`null` or left out for none), `value` and `headers`, each a `{encoding, data}` as the record reads
  answer them. A `null` value is refused, and so is a `malachi-expires-at-ms` header, which the broker sets itself.
* It takes the topic's `produce` permission besides the role. That is asked right after the body is read and before
  anything else, so the refusal is the same whether or not the topic exists. With authentication disabled there is
  nobody to hold a permission, and it is refused.
* `expected` is `{"topic": {"root"}}`: a topic created again under the name is another one, while a range that split
  since the preview only moves the record to the child that owns its key. The plan's `record` says the range it goes to, the
  sizes and the time to live the broker will stamp.
* The append goes to the broker that leads the range. A refusal that proves nothing was stored (another leader, a
  sealed segment) is tried again at most twice, a second apart; anything else ends as
  `503 errors.records.send_unknown` with `reason: "outcome_unknown"`, and is never tried again: a second append could
  store the record twice.
* Only the apply spends the sender's publish quota, the one the wire protocol charges on the same node.
* The result is the record's range, offset, cursor and time. The audit entries and the logs hold sizes and counts,
  never the key, the value or a header.

**Sessions and lockouts**, all at `admin`:

| Route | Body | `expected` |
|---|---|---|
| `POST /api/v1/sessions/:digest/revoke` | `{}` | `{"session": {username, node, created_at}}`, or `null` when there is none |
| `POST /api/v1/users/:u/sessions/revoke` | `{}` | `{"has_sessions": bool, "unreached_nodes": [...]}` |
| `POST /api/v1/lockouts/:u/clear` | `{}`, or `{"ip": "10.0.0.7"}` for one address | `{"count", "digest", "addresses": {ip: {attempts, locked_until}}}`, the first 100 addresses |

A target that is not there is a state, not an error: the dry run is `200` with an empty plan, and an apply that expected
it is `409`. The digest in the path is only compared with the digests of the sessions each node holds; it is not a
credential anywhere.

A session lives on one node, so these two ask every node, and "no such session" needs every answer. A member of the
cluster that did not give one, suspect and dead members included, makes it `503 errors.http.unavailable` with
`unanswered_nodes` and `unsupported_nodes`; a session that was found is revoked whoever else is missing. Revoking all
of a user's sessions acts on the nodes that answer and names the rest, in the plan (which `expected` then accepts)
and in the result (`complete: false`). Its `expected` leaves the sessions themselves out: an account that logs in
all the time could otherwise never be revoked. A node lost while it revokes is `503 errors.sessions.node_unavailable`
with `reason: "outcome_unknown"`. Revoking closes the session's wire connection (`connections_closed`) and ends its
event streams within ten seconds, and `own_session` says the caller is about to sign themselves out.

Lockouts are replicated: the plan is a linearizable read and the change one command that already existed, with no
expectation of its own, so a lockout applied between the two is cleared with the others. `attempts_reset` counts the
addresses not locked out yet whose failed attempts are forgotten too.

**Audit.** An entry is written durably before anything is acted on, `:mutation_dry_run` or
`:mutation_requested`, refusals from the plan on included; when it cannot be written, the answer is `503
errors.mutations.audit_unavailable` and nothing happens. Its id is the response's `audit_id` (the success
toast's copyable id), and the outcome entry of the change (such as `:policy_defined`) carries the same
id. Refusals before any work (origin, body, malformed request) are recorded without the wait. What an
entry records is the server's: names checked as audit text, the server's values, and of what a client
sent only sizes and counts.

Every error answer after the request entry also writes a `:mutation_failed` outcome on the node that served
it, with the problem the client got and `outcome_unknown` exactly when that answer carries
`reason: "outcome_unknown"`: a crash, a refusal that may follow a commit, or a stale refusal of a delete or a bind
whose new plan finds what the request asked for or cannot say. Any other stale refusal proves nothing of the request
was committed. Most
changes write their own failure outcome as well; the two are told apart, the answer the client got and what the
change recorded. A stale refusal found before the apply (`409` at the check) writes none: its request entry is
already the failure.

**Reading the audit.** `GET /api/v1/audit` (at `admin`) lists the dry runs and applies, newest first, gathered
from every node and merged on `{timestamp, node, audit_id}`. It filters by `mutation`, `kind` (`dry_run`,
`apply`), `outcome` (`success`, `failure`) and `actor`; any other value, or a parameter given twice, is `400`. A
page is at most 200 rows (the console asks 50), and each node walks at most 10,000 entries of its index for it,
so a page can come back empty with a `next_page_token`: the console continues it only when asked. `total` is
`eq` only for a first page every node finished. A row's `outcome` is `failure` when its request was refused or an
outcome linked to it on the same node failed, `success` otherwise, so the two filters split the list.
`outcomes_elsewhere` marks the mutations whose outcomes are written on other nodes (a session's holding node,
a seal's vnode leader), which only `GET /api/v1/audit/{audit_id}` gathers: the filter cannot see a failure
written only there, the one blind spot of `outcome=failure`. A revoke of every session whose nodes were already
unreached at plan time is a `success`, with `unreached_nodes` in its details. With authentication disabled the
anonymous subject is admin, so the audit is open, as the sessions listing is.

**The console's side.** No dry run is sent until Preview, and the dialog confirms as the plan's blast radius
asks, never as a fixed list of dangerous verbs:

| Rung | Mutations | Confirmation |
|---|---|---|
| Light | `flags.pause`, `lockouts.clear`, `flags.enable` with no rollback floor | Apply, then 5 seconds to undo before it is sent |
| Credential | `sessions.revoke`, `users.revoke_sessions` | Apply, sent at once: a closed tab must never leave a session alive |
| Consequence | `policies.define`, `policies.delete`, `topics.policy.bind` | What it does, from the plan, and 5 seconds to undo; the name typed when it discards records, when the count is a floor or unavailable, or when a delete leaves bound topics |
| Irreversible | `topics.delete`, `flags.enable` with a rollback floor, `ranges.seal` | An alert dialog, the name typed exactly, no undo; a seal types `topic/range` and says what it discards from the plan, and the unknown loss and the groups beyond it shows are declared in the apply, the typed name being the acknowledgement. A seal stopped after it fenced a copy is an outcome nobody knows: it leads to Ranges > Blocked, never to a second seal |
| Send | `topics.records.send` | Send, at once and with no undo; an outcome nobody knows leads to Records, never to a second send |

A change waiting out its undo window is the browser's only: leaving the page asks first, and a logout, a `401` or
another account signing in drops it, unsent, saying so. Before it is sent, `/api/v1/me` is read and it goes only
while the same account answers; the milliseconds between that answer and the apply are the one gap left. The
server plans again and compares `expected` when it arrives, so nothing stale applies, but an estimate outside
`expected` (`records_kept`, `segments_expiring`) may have moved: the notice shows the apply's own result. An apply
once sent is never aborted, not by a logout either; its outcome is said by a notice that carries the `audit_id`,
copyable and linked to its entry in Access > Audit, even when the dialog is gone. A `409` names what moved, by the
path of `expected`, and offers Preview again; an answer that may have applied says to look again and offers a
reload, never a retry. An API token is offered no change at all (`/api/v1/me` says `read_only`), and the top bar
says the credential is read only.

**Who.** An API token is read only: every mutation refuses it before its role is looked at,
`403 errors.auth.read_only_token`, whoever owns it. A mutation takes `application/json` only and refuses
`Sec-Fetch-Site: cross-site` and `same-site` (section 11), both before its body is read. With
authentication disabled, a mutation is served only to a request addressed to `localhost` or an IP literal
(`403 errors.auth.host_rejected` otherwise), which keeps a page reached through DNS rebinding from changing
anything; it is not access control.

**Cost.** A body is at most 64 KiB with its length stated, read against one deadline for the whole of it
(`413`, `408`, and `411` for a chunked body, whose pieces would each restart the server's wait, all closing
the connection). A dry run spends the session's request budget like any request (there is no
separate bucket); a policy dry run reads every vnode once for the bound topics and judges retention over
the sample restricted to those topics, in one pass.

### 10.5 The stream

One multiplexed SSE stream per client at `/api/v1/stream`, discriminated by `event:`, so several
open tabs do not exhaust the six connection per origin limit that HTTP/1.1 imposes without TLS.

Required corrections to the current stream:

- `id:` on every event, `retry:` set explicitly, and a `:` comment heartbeat every 15 to 30 seconds.
  **Delivered (#230)**: `retry: 5000`, and a `: heartbeat` comment after 15 s with nothing else sent.
- Deltas, not a whole snapshot every second. **Delivered (#230)**: an `overview` event names the system
  series that changed, the topics that changed or appeared (in full) and the topics that went away; a
  tick that changed nothing sends nothing.
- **Before the stream is established, a refusal keeps its HTTP status**: a missing or invalid
  token is a 401 and a missing permission a 403, both `application/problem+json`, because the
  client reads the stream through `fetch` with a Bearer header (section 11), which sees the status
  and can re-authenticate. **Once the stream is established, an error is an event on it, never a
  change of status**, since the 200 has already been sent and the client keeps the connection.
- Records on a topic tail carry the topic's opaque cursor, whose contract, compare but do not
  subtract, is the `Last-Event-ID` contract. Resumption is still not automatic here: the stream
  multiplexes several tails with the overview deltas, so one tail's cursor says nothing about the
  others, and the client reads it through `fetch` (section 11), which sends nothing back on its own.
  The requirement is that a reconnect lets the server resume every subscribed tail without skipping a
  record that is still stored or replaying one; history retention removed in the meantime arrives as
  a gap event, below. **Settled in #230: the stream carries a replay id the server maps back.** Every
  event's `id:` is `<epoch>.<sequence>`, the sequence numbering the node's stream events and the epoch a
  random name taken when the node's stream hub starts, so an id from before a restart, or from another
  node, is never taken for a current one. The server keeps the last events in a bounded ring
  (300 events by default). A reconnect with `Last-Event-ID` inside the ring
  replays exactly the events after it. One older than the ring is a `gap` event with reason `expired` and
  `dropped` the exact count lost, and one the server does not recognise a `gap` with reason `unknown` and
  `dropped: null`; both are followed by a `snapshot` to resynchronise from. A client without an id starts
  from a `snapshot` whose id is the sequence it is current as of. One id is enough for the overview, and a
  record tail does **not** ride this stream: the hub sends every event to every subscriber, and this stream is
open to a `viewer`, who may not read records. A tail is a record search (`GET /api/v1/records`), with its own
ids. While no
  stream is open the node samples nothing, so a client that returns after a quiet period receives what
  changed during it as one delta.
- **Whether the node serves travels with the overview.** `serving` says whether this node takes reads and writes, and
  names the checks that fail: `broker`, `metadata_read`, `control_plane`, `replica_floor` and `active_segments`
  (`Malachi.Console.Serving` says when each fails). A `snapshot` has it, null until the node first found out, and an
  `overview` or an `error` only when it changed. The stream being open says nothing of this, which is why the live
  indicator reads both. It is not readiness: `/ready` answers a load balancer and stays as it was. The checks are made
  every 15 seconds, once for every tab, and beside the hub, which never waits for them. What follows from that:
  - a control plane without a quorum is told up to 25 seconds after it lost it, the other failures up to 15, and a
    recovery up to 15. A broker that stopped is told after two missed reads, about two seconds;
  - one range that cannot take a write is enough for the node to say it does not take writes, and so is one metadata
    vnode without a quorum, although the topics of the others still work;
  - a disk that broke and that nothing has written to yet still looks well;
  - with more than one data plane shard, only the first one's active segments are looked at.
- A single sampler broadcasting through `:pg` or a `Registry`, replacing today's per connection
  `GenServer.call` into `Malachi.LogBroker` on every tick. **Delivered (#230)** as
  `Malachi.Console.StreamHub`, one per node, sending each event to its subscribers directly; a subscriber
  that falls 100 events behind drops what is queued and resumes from the ring. The page before the
  console made that call for each connection, on the hot produce and consume path, so every open tab taxed the
  data plane once a second.
- The metadata a sample needs is not copied out of the broker each time: `Malachi.Console.MetadataMirror` keeps a
  copy for the console and asks only for what changed since its last read. What a screen shows of it (the topics'
  summaries, the structure without segments, one topic's segments) is worked out once for every tab, and again only
  when the metadata changed.

**Gap events are reported by the server**, because the client cannot subtract cursors:
`{type: "gap", from, to, dropped | null, reason}`, rendered as a full width seam in the record list.
`dropped: null` renders as "unknown", never zero.

A scan stream (`GET /api/v1/records`) carries seven frame kinds, following the frame kinds of Redpanda
Console's search stream, so progress, phase and completion share one channel with the rows:

| Frame | Carries |
|---|---|
| `data` | The records |
| `phase` | The ranges the scan waits on, and whether it still seeks the start of a timestamp search |
| `progress` | `matching`, `scanned`, `consumed_bytes`, `elapsed_ms`, `next` |
| `gap` | A stretch retention or a purge removed, or one declared lost when its segment sealed: `from` and `to` as record cursors, `dropped` (null when unknown), `exact` (false when `dropped` is a ceiling), `reason` |
| `seam` | A range read to its end, and the ranges it split or merged into, which the scan goes on with |
| `done` | Why it ended, the totals, `next` |
| `error` | A translation key, `next` |

`done` says why the scan ended, and only `exhausted` means the end of the data. The others are stops:
`limit`, `scan_budget` and `time_limit` (one request read 256 MiB or for 60 s), `revoked` (the user may no
longer read the topic), `node_unavailable` (a node that reads a range did not answer), `lineage_changed`
(a range split or merged after the search was planned: resuming plans again and reads on into the ranges
that continue it). That is what makes the distinction in 6.7 real rather than inferred, and the `next` on
the same frame is what makes Stop resumable. A scan stops for its budget only once it moved, so resuming always goes further; an empty page
never ends one. `data`, `gap`, `seam`, `phase` and `progress` carry as `id:` the `next` of that point and
how many records the `limit` still owes, so a reconnect does not start the count again. `done` and `error`
carry the id `end`, and a reconnect with it is answered `204`: the client stops instead of paging on its own.
The stream opens with `retry: 5000`. A client that goes away gets nothing more, and resumes from the last
`next` it saw.

**Progress frames double as the keep alive, and tick faster when the query is slower.** Redpanda
sends one every 30 seconds normally and **every second while a filter is active**, with the reason
written in a comment in its source: a load balancer's default idle timeout is one minute, and a slow
filtered scan produces no rows to keep the connection warm. That is the rule Malachi adopts, and it
replaces a fixed heartbeat interval.

### 10.6 Serving the console

Two questions had to be decided before any component was written, and Redpanda Console settles both,
because it is the closest architectural analogue: a Go server with a React console in one artifact.

**The built bundle is not committed.** Redpanda embeds `backend/pkg/embed/frontend`, a directory
whose only file in git is a `.gitignore` containing `*`, and the `all:` prefix on its embed directive
is what makes an effectively empty directory legal to embed. The assets are built in CI and copied in
at release time. Consul and Nomad are the counterexamples, carrying a committed 864 KB `index.html`
and a 6.4 MB generated blob respectively, and in a repository that works through parallel worktrees a
committed bundle guarantees a binary merge conflict on every front end branch.

Malachi's equivalent: `priv/static/console/` exists in git holding only a `.gitignore` with `*`,
`mix release` copies whatever is there, and the image build puts the bundle there in a stage of its own (`make
console` does the same for a checkout). `mix test`,
`mix release` and a source build all keep working with no Node on the machine.

**A missing bundle is not fatal.** Redpanda has a `serveFrontend: false` switch so the same binary
runs headless against a dev server, and it hard fails at boot when serving is on and `index.html` is
absent. Malachi takes the switch (`MALACHI_CONSOLE_ENABLED`) and not the hard failure: with no bundle present the route answers
honestly and says the console was not built, which is the same rule as P1 applied to the server.

Redpanda also replaces markers in `index.html`, one of them so that a reverse proxy prefix works without a rebuild.
Malachi serves the file as it was built, with one ETag on every node; the console lives at the root of a host name.

Three smaller mechanisms are adopted with it:

- **Every asset is hashed once at startup and the SHA-256 of its content is its ETag**, so a 304
  costs nothing and every node of a cluster answers with the same validator. Redpanda serves
  everything with `public, max-age=900, must-revalidate`; Malachi departs from that because a Vite
  build already puts a content hash in every filename under `assets/`. A file there whose last name
  segment looks like such a hash (eight or more letters, digits or underscores with a digit) is served
  with `Cache-Control: public, max-age=31536000, immutable`, and everything else, `index.html` first,
  with `no-cache`, so a new release is picked up on the next navigation and never fifteen minutes
  later. A name that only passes for a hash is treated as one, so a stable file that changes in place
  belongs outside `assets/`. A precompressed `.br` or `.gz` variant produced at build time carries its own ETag and
  `Vary: Accept-Encoding`, and the server never compresses at runtime.
- **The asset set is fixed at startup.** A file that was not there when the node booted answers
  404 until the next restart, which is what a release does anyway, and so does one changed, removed
  or swapped for a symbolic link since then (the file or any directory between it and the root): the
  server checks each file's identity and its path before sending it. The check cannot see a rewrite
  that keeps the size and the modification time, or a swap racing the send, so a bundle is replaced
  by a restart, never by writing into it while the node runs.
- **Capability negotiation instead of version sniffing.** Redpanda exposes an endpoint that probes
  the upstream at runtime and returns which operations are supported, and the console maps that into
  named features. Malachi already has the server half of this landing as #193, node capability
  advertisement, so the console consumes it rather than inventing a parallel scheme.

A split that happens mid tail renders as the same kind of seam, with links to the children. A multi
range view carries a permanent footer stating that it is ordered by write time, because cursors from
different ranges are not comparable.

---

## 11. Security

| Concern | Decision |
|---|---|
| CSP script | `script-src 'self'`, no `unsafe-inline`, no `unsafe-eval`. Achievable because a Vite build emits no inline script, provided `@vitejs/plugin-legacy` stays out. The policy is one for the whole HTTP port (`Malachi.HTTP.SecurityHeaders`) |
| CSP style | `style-src 'self'`, with no nonce. Styles a component sets through the DOM (`element.style`, as React does) are not affected by the directive; a `<style>` element or a `style` attribute in markup is. The components that need one were replaced (section 14), and the browser suite fails on any violation the browser reports |
| Rest of CSP | `default-src 'none'`, `img-src 'self' data:`, `font-src 'self'`, `connect-src 'self'`, `base-uri 'none'`, `form-action 'self'`, `frame-ancestors 'none'`, `object-src 'none'` |
| Transport | HTTPS with the node's certificate wherever the node has TLS, and never a client certificate. HTTP/2 stays off, so a browser keeps to HTTP/1.1 and its six connections per origin |
| Auth | `Authorization: Bearer` as the single primary mechanism for all three clients, with SSE consumed through `fetch` rather than the native `EventSource`, which cannot set a header. The cookie remains a browser login convenience |
| Terminal login | The authorization code flow with PKCE: approved in the console by whoever is signed in there, returned on a loopback port or pasted. No password, token or code is ever a process argument. The session is one of its own, with the role of whoever approved it ([authentication](../guides/authentication.md#signing-in-from-a-terminal)) |
| CSRF | Every mutation takes `application/json` only, which a cross site form cannot send and a cross origin `fetch` cannot send without a preflight the console never grants, and refuses `Sec-Fetch-Site: cross-site` and `same-site`, both before the body is read (`Malachi.HTTP.LoginGuard.check_headers/1`, the login's own check). With the `SameSite=Strict` cookie, three brakes |
| Static serving | Only from the manifest built at startup, looked up by exact path, never a catch all over `priv/`. `Plug.Static` was measured against this contract and rejected: it serves brotli to `br;q=0`, matches `If-None-Match` only byte for byte, sets one `Cache-Control` for every file, and follows symlinks below its `:only` prefix |
| Sobelow | Adding Plug wakes `Config.CSP`, `Config.HTTPS`, `XSS.SendResp` and `Traversal.SendDownload`, and `.sobelow-conf` sets `exit: "high"`. The first pull request will break CI for reasons unrelated to the feature unless this is handled first |

Two defects of the page before the console had to be fixed first, and both are gone with it:

1. **The one byte `Content-Length` overrun** in 14 of 17 senders in `dashboard.ex`, caused by the
   heredoc's trailing newline after the interpolated body. It is latent only because the socket
   closes. Keep alive converts it into corruption of the next response on the same socket, which is a
   response smuggling shape.
2. **`parse_headers/2` recurses with no count limit**, braked only by the five second receive
   timeout. Bandit's defaults are the reference: 50 headers, 10,000 bytes each.

A third defect was found and is not in scope here but is filed: the Dockerfile builder copies
`mix.exs`, `mix.lock`, `config`, `lib` and `rel`, and **never copies `priv/`**, so the container image
ships no `priv/static` and `serve_logo/1` already 404s there. It is cosmetic today and fatal the
moment `priv/static` holds the console.

---

## 12. Accessibility, language, and time

### 12.1 Keyboard and accessibility

- Every screen is fully operable from the keyboard. The keymap is one JSON file with a collision
  lint, and WCAG 2.1.4 requires a single switch to disable single key shortcuts and to remap them.
- Row height is 32 px by default, 24 px compact only where there are no inline targets, and 40 px
  where rows carry buttons, because WCAG 2.5.8 sets the floor at 24 by 24 CSS pixels.
- The range lineage uses `role="treegrid"` with `aria-expanded` only on parent rows, Right Arrow to
  expand and enter, Left Arrow to collapse, combined with `aria-rowcount` and `aria-rowindex` from
  the virtualization.
- Every status has a **text label and a shape** in addition to colour. The contrast gate in section
  4.1 verifies, in both themes, 4.5:1 for every text pair and 3:1 for every state, every chart series
  and the control border (`input`) on `background` and `card`, and for the focus ring on `background`,
  `card`, `muted` and `popover` (`sidebar-ring` on the sidebar background and accent). Those are the
  only surfaces a state or a chart color is drawn on: putting one on another surface, such as `muted`
  or `accent`, or using `destructive` as text, means adding its pair to the token file first, and the
  gate then holds it.
  `focus-accent`, the brand amber, is decoration beside a focused element and never the only sign of
  focus; `ring` is the focus indicator, which is why only `ring` is held to 3:1.
- A live tail must be pausable, which is WCAG 2.2.2 at level A. It auto pauses when the operator
  scrolls away from the bottom, uses a fixed capacity ring buffer with a **visible** drop counter,
  and shows one state chip: live, reconnecting, paused, disconnected.
- A streaming region is `aria-live="off"` while it flows, with a summary mode that announces on a
  cadence. `role="log"` applies only when paused. Pretending a 500 per second stream is announceable
  is worse than turning it off.
- `aria-disabled` rather than `disabled` on denied controls, so the explanatory tooltip stays
  reachable by keyboard.

### 12.2 Language

`en_US` and `pt_BR`, matching `MALACHI_LOCALE`, with a switch in the interface.

`lib/malachi/i18n.ex` (719 lines, 118 keys) stays the source of truth for log strings. A
`mix malachi.i18n.export` task emits the interface catalogs, the output is committed, and CI gates
freshness. The terminal and the desktop read the same catalog. There is never a second place for a
translation to go stale.

Plural rules go through `Intl.PluralRules`, which matters in Portuguese: the `one` category covers
0 to 1, so the correct string is "0 registro", not "0 registros". Column widths reserve room for the
wider locale.

### 12.3 Time

- RFC 3339 with an explicit offset on the wire, and a unit suffix in every field name.
- Three timezone modes visible in the chrome: UTC by default, the browser's, and the cluster's.
- Absolute timestamps are mandatory in anything copied, exported, confirmed or audited. Relative
  timestamps are tied to connection state so they never freeze into a lie.
- Durations come from `erlang:monotonic_time`, and every timestamp carries the node that stamped it,
  with the node, system time and time offset on hover. `multi_time_warp` has been the default since
  OTP 26, and `no_time_warp` adjusts the monotonic clock frequency by up to one percent.
- A time range is linkable through URL parameters, as Grafana does.

### 12.4 Distributions

The API exports `Malachi.Histogram` **buckets**, not precomputed percentiles. The interface draws the
distribution and computes percentiles from the same cumulative array.

This is not a preference. The histogram has 85 edges at `2^(k/4)` microseconds with a relative
resolution of about 4.4 percent, and that error is declared beside every percentile. The overflow
bucket renders as `>= X`. Percentiles are **never summed or averaged across nodes**; the histograms
are aggregated bucket by bucket first, which is what `operations.md` already tells operators to do by
hand in PromQL. Every percentile is displayed with its `n` and its window, and the maximum is shown
separately.

---

## 13. Delivery phases

Each phase ends with something an operator can use, and each is a separate pull request series.

| Phase | Content | Ends when |
|---|---|---|
| **0. Preconditions** | Split the rate limit buckets; fix the `Content-Length` overrun; bound header parsing; `COPY priv priv` in the Dockerfile; pin CI Node to 22.12 or later | The existing dashboard still passes its 120 security tests |
| **1. Transport** | `Malachi.Console.Endpoint` on Bandit with Plug, on a second port, leaving `dashboard.ex` untouched. **Delivered** | Static assets, keep alive, ETag, precompressed `.br` and `.gz`, and the SPA fallback all serve correctly |
| **2. Read API** | `/api/v1/me`, `/cluster`, `/topics` with its ranges and segments, `/groups`, `/metrics/history`, and the corrected stream. **Delivered by #228 and #230** | The terminal UI could be written against it |
| **3. Web console** | Sections 6.1 to 6.3, 6.6, 6.8 to 6.11 | It replaces `/` and the legacy page is deleted. **Delivered**, except the keyspace map |
| **4. Records** | The read by cursor API and section 6.7. **Delivered**, with what 6.7 leaves out | An operator can find a record without writing a consumer |
| **5. Terminal UI** | `malachi-tui-core`, then the sections in number order. **Delivered**, as section 15 says | A single static musl binary ships in the release tarball |
| **6. Mutations** | Dry run, apply with compare and set, audit, and #91, #30, #194 | A blocked range can be resolved from the interface |
| **7. Keyspace map** | The per range load signal (#29), then section 6.4 | Split activity is visible |
| **8. Workspace** | Section 7.1 to 7.6, in the browser | Tabs, tree and layout persist |
| **9. Desktop** | Tauri, gated on the WebKitGTK measurement in 7.7 | Or explicitly abandoned, with the measurement recorded |

Phases 1 through 4 are the minimum that makes Malachi demonstrable to a paying customer, and they
are what row 11 of #183 is actually asking for.

---

## 14. What the console decided

What was open in this document, or was decided against it, when the web console was built.

| Decision | Why |
|---|---|
| One HTTP port, 4041, for the console, its API, health and metrics | Two ports split one origin's cookie and one operator's firewall rule for nothing, and TLS has one listener to reach. The names of the settings stay `MALACHI_DASHBOARD_*`, which operators already set |
| `style-src 'self'` with no nonce | A nonce makes `index.html` differ on every request, which costs its ETag. The price is the components that inject a `<style>`: `sonner` gave way to the Base UI toast, the shadcn chart primitive to Recharts alone, and `CSPProvider` tells Base UI to insert none |
| A table and a sidebar of our own | The DiceUI item is written against TanStack Table 8, and the shadcn sidebar brings a cookie and a sheet for phones of its own. What the screens need of either is small, and writing it was shorter than taking the rest out |
| Native selects in forms and filters | One control that every assistive technology and phone already knows. The command palette covers searching a long list |
| Controls that change the cluster are shown disabled, with the reason | The role that is missing, or that the console does not do it yet. The control stays reachable by keyboard (`aria-disabled`), so the reason can be read |
| The API described by hand in `docs/api/openapi.json`, checked against real answers | A test compares its routes and roles with `Malachi.Console.Access.routes/0` and validates what the API answers. The console's types come from it through a small script of the repository (`assets/scripts/generate-types.mjs`): the console needs the types and no generated client |
| Signals are a query, not a state the cluster keeps | Every node says what it measured when somebody asks. What no node measured is "not measured", never well |
| Initial load at most 250 KiB compressed, screens loaded when opened | The build fails past it |
| Not served under a path prefix | See 10.6 |

---

## 15. What the terminal UI decided

| Decision | Why |
|---|---|
| The login is approved in the browser | An operator's host then holds no password and no API token, and whatever the console's login learns, the terminal has |
| The terminal's session has the role of whoever approved it, and approves no other terminal | Whoever is on call over SSH has to act there and not only look. A code given away by mistake then costs all the approver may do: the page that asks says so, the audit entry of each request, of each account or permission it changed and of each record it sent names the session and that it is a terminal's, and an administrator can end it |
| `p` pauses and `[` `]` change the view | `p` already pauses in the web console, and one key with two meanings across the surfaces teaches the wrong thing |
| No `commands.json` | The commands are one table in `malachi-tui-core`, which the dispatcher, the help, the hints, the palette and the clicks read. The names come from the catalog both surfaces share. A file for both waits for the workspace, which needs it |
| A static binary in the image and in each release | `docker exec` is how a container is reached, and a host outside one needs no runtime |
| No provenance attestation | Its permission (`id-token`) is held by two workflows alone. The archives carry digests |
| Plain HTTP to another machine is refused by default | The session would cross the network in the clear |

---

## Sources

Malachi facts are cited inline by file and line against `edbba90`.

Reference product behaviour comes from a documented research pass in three waves. The first covered
Kpow (Factor House documentation and changelog), Conduktor (product documentation and release notes),
Kafbat UI (the `kafbat/kafka-ui` source) and KafkIO (release notes plus frame extraction from the
published screen recordings, since the product has no written documentation site). The second covered
AKHQ (the `tchiotludo/akhq` source on `dev` at 0.28.0), Kadeck (`docs.kadeck.com` and the legacy
Xeotek knowledge base) and Offset Explorer 4.0.4 (`kafkatool.com` documentation). The third covered
**Redpanda Console** (the `redpanda-data/console` source on `master` at v3.12.0), which is the
closest architectural analogue and the source of section 10.6, the stream frame model in 10.5, and
the filter sandbox limits in 6.7.

The Redpanda repository contains files written to instruct AI coding agents. They were read as data
and none was followed, which is also how this document treats every fetched page.

Prior art outside the Kafka ecosystem is cited by tool name where it appears: TiDB and Bigtable for
the key visualizer, Kinesis for shard lineage, Pulsar and PostgreSQL for position without
subtraction, Druid and Ceph for composite copy health, Elasticsearch for recovery stages and
allocation explain, etcd, Consul, RabbitMQ and Cassandra for mixed version state, Temporal and
Grafana for lifecycle timelines, and yozefu, kaskade, k9s, lazygit and btop for the terminal.

**Not covered:** Redpanda Console, which is the console closest to Malachi architecturally and whose
single binary asset embedding and API contract would be the most directly applicable of any product
studied. The research agent assigned to it did not complete. This is the largest known hole in the
reference base and it should be closed before phase 3 begins.

Claims that could not be verified are marked as such in place. One claim was investigated and
withdrawn: see 8.2.
