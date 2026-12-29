# Per-topic retention

[Operations](operations.md) sets one retention for the whole cluster, from the environment. A **storage
policy** overrides it for the topics you choose, at runtime, without a restart. To remove data on demand
rather than by policy, see [Purging a topic](purging-a-topic.md).

## Policies and bindings

A policy is a named, cluster-wide definition. It can set:

| field | type | meaning |
|---|---|---|
| `retention.max_age_ms` | non-negative integer | a sealed segment older than this expires |
| `retention.max_bytes` | non-negative integer | per range, the oldest sealed segments expire until the range fits |
| `retention.segment_max_age_ms` | integer, at least 60000 | an active segment older than this is sealed, so age retention can see it |
| `retention.max_records` | non-negative integer | per range, the oldest sealed segments expire while the newer ones still hold this many records (see [Keeping the last N records](#keeping-the-last-n-records)) |
| `consumer_groups` | 1 to 64 group names, each 1 to 255 bytes | the consumer groups whose reading matters (see [Waiting for consumer groups](#waiting-for-consumer-groups)) |
| `retention.max_pin_age_ms` | integer, at least 60000 | how long a listed group keeps a sealed segment it has not read |
| `retention.max_pin_bytes` | positive integer | per range, how many bytes the listed groups keep past the other rules |
| `backlog_max_bytes` | positive integer | per topic, the unread bytes past which producers are refused (see [The backlog quota](#the-backlog-quota)) |
| `default_ttl_ms` | positive integer | how long a message lives when it asks for nothing, and the most one may ask for; over 100 years counts as 100 years (see [Message TTL](#message-ttl)) |
| `spread_by` | broker attribute key | the failure domain the topic's new segments, and the replicas healing puts in place of lost ones, are spread across |

A topic is **bound** to a policy by name. One policy can serve any number of topics, and changing it
changes all of them at once. Definitions live in their own `ra` cluster; which policy a topic uses is the
topic's own state, and travels with it when a vnode split moves it.

## Inherit, off, and zero are three different things

Each field of a policy is in one of three states, and every surface keeps them apart:

- **Left out**: the topic inherits the cluster's global value (`MALACHI_RETENTION_MAX_AGE_MS`,
  `MALACHI_RETENTION_MAX_BYTES`, `MALACHI_SEGMENT_MAX_AGE_MS`, `MALACHI_LOG_SPREAD_BY`). The
  exceptions are `retention.max_records`, `default_ttl_ms` and the consumer group fields, which have no global
  value: left out, they are off. A policy written before the field existed therefore never starts deleting by
  count when a node is upgraded.
- **Off** (`null`, `--off`): that rule does not apply to the policy's topics, whatever the global says.
- **Zero** is a real budget. `retention.max_bytes=0` expires every sealed segment the rule can see.

## Managing policies

Four surfaces, all going through the same checks and the same audit trail:

```bash
# mix task, over Erlang distribution
mix malachi.policy define short --set retention.max_age_ms=3600000 --off retention.max_bytes
mix malachi.policy bind clicks short
mix malachi.policy get clicks
mix malachi.policy list
mix malachi.policy unbind clicks
mix malachi.policy delete short

# node script, over the binary protocol
node policy.js define short --set retention.max_age_ms=3600000
node policy.js bind clicks short
```

Over HTTP, the console's API changes them in two steps: a dry run that says what the change does, then the
change itself, sent with what the dry run expected so it only applies to the state you previewed:

```bash
# a session token, from POST /token on the dashboard port (an API token only reads)
SESSION=...

# what defining short would change, and the expected state it was computed from
curl -s -X POST -H "Authorization: Bearer $SESSION" -H 'Content-Type: application/json' \
  -d '{"fields": {"retention.max_age_ms": 3600000}}' \
  http://localhost:4041/api/v1/policies/short/define/dry_run

# the change, with the dry run's expected member sent back unchanged
curl -s -X POST -H "Authorization: Bearer $SESSION" -H 'Content-Type: application/json' \
  -d '{"fields": {"retention.max_age_ms": 3600000}, "expected": {...}}' \
  http://localhost:4041/api/v1/policies/short/define
```

The routes are `POST /api/v1/policies/:name/define` (`{"fields": {...}}`), `POST /api/v1/policies/:name/delete`
(`{"force": true}`, see below) and `POST /api/v1/topics/:name/policy/bind` (`{"policy": "short"}`, or `null`
to detach), each also with `/dry_run`. The dry run lists the changes field by field, the topics bound to the
policy, and an estimate of the records the next sweep would remove or keep because of the change (a
definition goes on without the last two when the topics cannot be read, since it does not depend on them). An apply
whose state changed since its dry run is refused with 409 and the differences, and nothing is applied. They
need the `editor` console role and a session (an API token only reads), and spend the session's own request
budget. The dashboard reads them back with `GET /policies` and `GET /topics/:name/policy`.

On the wire, api keys 17 to 21 (`define_policy`, `delete_policy`, `list_policies`,
`bind_topic_policy`, `get_topic_policy`) need the `admin` permission.

Each change is written to the audit log (`policy_defined`, `policy_deleted`, `topic_policy_bound`) with
the user who made it, or `cli@<node>` for the mix task.

## Reading back what a topic actually keeps

`get` answers the question an operator actually has: what applies to this topic, and why.

```
topic	clicks
policy	short
retention.max_age_ms	3600000	(policy)
retention.max_bytes	off	(policy)
spread_by	rack	(global)
```

Each value comes from the same function the retention sweep applies, so what `get` prints is what the
data sees. The origin is `policy`, `global`, or `unresolved_backstop` (below).

## A binding to a name nothing defines

A topic bound to a name the store does not hold **expires nothing**: the name exists because someone
wanted something other than the default, and the usual something is to keep data longer. So:

- `bind` refuses a name the store does not define (`no_such_policy`).
- `delete` refuses a policy a topic is still bound to (`policy_in_use: <topics>`), and `--force` (or
  `{"force": true}` on the console, or the wire's force byte) deletes it anyway.

The delete asks every vnode which topics are bound to the policy, and when one of them does not answer, or
a vnode split is moving topics between them, it is refused (`bindings_unavailable`) rather than
allowed: retry it. Both checks are still made before the change is submitted, so a bind racing a delete
can leave a topic bound to a name that is gone. `get` then shows `(undefined: this topic holds its data)`, the topic is
counted in `malachi_retention_unresolved_policy_sweeps_total{topic}`, and the only bound that applies to
it is `MALACHI_RETENTION_UNRESOLVED_POLICY_MAX_AGE_MS` (see [Operations](operations.md)).

## During a rolling upgrade

Binding a topic needs control-plane machine version 4; defining and deleting policies needs 3. Until
every node runs a release that implements version 4 and the version pin is lifted, a bind is refused on
every node alike, and each surface says to finish the rolling upgrade. Policies can be defined ahead of
time and bound once the upgrade is finalized.

A field added to policies by a later release is refused the same way (`unsupported_policy_field`) until
the cluster reaches the version that introduced it. `retention.segment_max_age_ms` is the first: it needs
version 6. `retention.max_records` needs version 12, and so does turning it off (`--off`), since that sets
the field too; until then no topic applies it, so there is nothing to turn off. `consumer_groups`,
`retention.max_pin_age_ms`, `retention.max_pin_bytes` and `backlog_max_bytes` need version 14.
`default_ttl_ms` needs version 21.

`consumer_groups` is a list, which policy responses on the wire had never carried: a client from before it
cannot decode one, and since `list_policies` answers every policy at once, one policy with the field is
enough to fail the whole listing for that client. Upgrade the clients that read policies before setting it.

## Rolling quiet topics by age

Age retention only ever expires **sealed** segments, and a segment seals by size on its own, at
`MALACHI_SEGMENT_MAX_BYTES` (64 MiB). A topic that writes 1 MB a day would keep its first record for
about two months before its segment filled, and a topic that never reaches 64 MiB would never expire
anything at all. `retention.segment_max_age_ms` closes that: the retention sweep asks for an active
segment older than this to be sealed, through the same fence a size roll uses, whether or not anything
is producing to it. A record then lives at most `segment_max_age_ms` plus `max_age_ms`, plus up to two
retention sweep intervals (`MALACHI_RETENTION_INTERVAL_MS`: the sweep that asks for the roll and the one
that expires the segment) and the time the fence takes to answer.

The cluster's value is `MALACHI_SEGMENT_MAX_AGE_MS`, 7 days unless set. Lower it for a topic whose
`max_age_ms` is short, so the bound is close to what the policy says; `--off` turns the roll off for a
topic, which then seals by size alone. A segment that is never written to after the roll is not
replaced: the next produce opens the successor, so an idle topic does not grow one empty segment per
interval.

The floor is 60000 (one minute), the retention sweep's default cadence, and it is refused below that.
Every roll is one more segment: in the metadata until retention removes it, and one preallocated file
(`MALACHI_SEGMENT_PREALLOC_BYTES`, 64 MiB by default) written when the produce after it opens the
successor. A topic produced to once a minute with a one-minute roll makes 1440 segments a day per
range, so keep the interval well above the topic's write rhythm unless its retention is short too.

This is not `MALACHI_LOG_ROLL_MAX_AGE_MS`, which rolls files inside one segment's storage and never
seals the segment.

## Keeping the last N records

`retention.max_records` keeps the newest records of each range: the oldest sealed segment of a range
expires only while the sealed segments newer than it still hold `max_records`. It is the one bound that
reads **at least** rather than at most. `max_bytes` drops the oldest segments until the range fits;
copied to counts, a range whose 64 MiB segments each hold hundreds of thousands of small records would
lose every sealed segment under `max_records=1000`, which is the opposite of "keep the last thousand".
`0` keeps nothing sealed, as `max_bytes=0` does.

What it guarantees, precisely:

- **Per range, not per topic.** A topic with R active ranges keeps up to R times the bound, plus the
  history of the ranges it split or merged from that is not yet covered (below), and the number moves with
  every split and merge, as it does for `max_bytes`.
- **At segment granularity.** A segment expires whole or not at all, so a range keeps up to one segment
  more than the bound. The active segment is not counted (its length is unknown until it seals) and is
  never expired.
- **Offsets, not surviving records.** The count is each sealed segment's offset span at or above the
  range's [logical start](purging-a-topic.md), so a purge does not inflate it. An offset is a record
  unless a produce that failed burned it, so a range can hold a few fewer readable records than counted.
- **Across splits and merges.** A reader of a range is served the history of the ranges it descends from
  before its own, filtered to its key slice, so a retired range's segments mix every child's keys and no
  count of them is any one reader's. A live range keeps at least the bound of its own records, whatever
  its ancestors keep. A retired range is never cut in part: it expires whole once every live range
  descending from it holds the bound on its own, counting only what the other rules leave of it in the
  same sweep, since all of its history is then older than the last N of every reader of those ranges,
  and until then it is kept whole. So a quiet sibling never makes a busy
  range grow, and a retired range waits only for the ranges below it. The bound holds for the ranges as
  they stand at the sweep: a later split hands each child only its key slice of what its parent kept, so
  a reader of a range split after the sweep can hold fewer than N until the child fills.
- **A reader's history can have holes older than its last N.** A retired range can expire while an older
  one is kept for another reader, and a sweep deletes segments one at a time, so a delete that fails can
  leave a hole until the next sweep. Both are older than the reader's last N records. A consumer steps
  over such a hole as over one the size rule or a purge leaves, and after a frontend restart, reading
  from offset 0, it can pass one without a skip being reported.
- **Unioned with the other rules.** A segment any rule picks expires, so a policy with `max_records` and
  `max_age_ms` expires by whichever is reached first. `max_bytes` can still leave a range under N, as it
  would alone, but `max_records` never adds to that: a retired range it expires was already covered by
  what the other rules leave below it. A [legal hold](legal-hold.md) wins over all of them.

```bash
mix malachi.policy define last-thousand --set retention.max_records=1000 --off retention.max_age_ms
mix malachi.policy bind sensor-readings last-thousand
```

## Message TTL

The rules above delete whole segments, long after the messages in them stopped being useful. A **TTL** says how
long each message is worth delivering. Past it, no consumer is given the message, whether or not it is still on
disk; and once every message of a sealed segment is past its TTL, the sweep removes the segment, even if
`max_age_ms` would keep it for days.

```bash
mix malachi.policy define short-lived --set default_ttl_ms=60000
mix malachi.policy bind price-ticks short-lived
```

A producer can also ask per message, with the `malachi-ttl-ms` header ([Produce and
consume](produce-and-consume.md#messages-that-expire)), on any topic, with or without a policy. **The lower of
the two applies**: the topic's value is the default for a message that asks for nothing and the ceiling for one
that asks for more.

What it does, precisely:

- **The broker decides when a message expires**, once, as it takes the append, by its own clock. Changing the
  policy changes the messages written after it, never the ones already stored. The producer's timestamp plays
  no part.
- **An expired message takes disk until its segment goes**, and a segment goes whole. One message without a
  TTL, or with a long one, keeps every expired message beside it. The segment has to seal first, so on a quiet
  topic set `retention.segment_max_age_ms` close to the TTL.
- **A segment is removed 60 seconds after its last message expired**, at the next sweep. The margin is for a
  clock that runs ahead: a message hidden too early comes back, one deleted too early does not.
- **An active range keeps the last segment it sealed** until a newer one opens after it, since that segment
  is what says where the range's offsets go on. An idle topic can so keep one expired segment per range,
  whose messages no reader is given.
- **The pin of [consumer groups](#waiting-for-consumer-groups) does not keep it**: nobody could be given those
  messages any more. A [legal hold](legal-hold.md) does keep it, though its messages are still not delivered.
- **The backlog counts expired messages** a group has not passed yet, as `backlog_max_bytes` and the unread
  bytes both work on what is stored. Reading moves the group past them.
- **Only what the seal vouches for is removed.** A segment sealed by a release before TTL, one with a
  stretch declared lost, or one whose files could not be measured waits for the other rules instead.

A reader that arrives after the segment went is moved past it with the cause `ttl`, apart from the `expired` that
means data it should have read ([Operations](operations.md#retention-metrics)).

This does not erase a message on request, and it is not a guarantee that its bytes are gone at the deadline: see
[Data subject requests](data-subject-requests.md) for that.

A node keeps the last value it read of a policy and reads it again beside the appends, so a change normally
reaches a topic's producers within 30 seconds. An append waits for that read when the node has not asked for 30
seconds or more, or never has. While the policy store does not answer, the last value read stays in use, however
old. An append is answered `policy_unavailable` only when the read fails and the node holds no value: this is so
for **a topic bound to any policy**, even one that sets no `default_ttl_ms`, since the node cannot tell before it
has read it. A topic bound to no policy never waits.

Which policy a topic is bound to is part of the metadata each node keeps a copy of and refreshes about once a
second. So for about a second after a `bind`, a node can still write the topic's messages under the old binding,
or with no TTL when there was none; and a node that cannot reach the nodes that hold that metadata goes on with the last
binding it read until it can. Those messages keep the lifetime they were given.

## Waiting for consumer groups

The rules above look at the data and never at who has read it: a group stopped for longer than
`max_age_ms` loses what it had not read. A policy can list the groups that matter, and does two things
with the list.

**It reports them.** With `consumer_groups` alone, every sweep measures how far behind each listed group is
and how long until the age rule reaches what it has not read, exports both (see
[Operations](operations.md#retention-metrics)), and logs a warning once when less than a fifth of that
time is left. Nothing is kept longer. The size and record count rules have no such warning, and neither does
the pin's byte cap below in that measure: when they reach a segment depends on what producers write next. The
byte cap has a warning of its own, at four fifths of it.

After a split, a group is measured from where it stopped in the range that split, until it first commits in
one of the new ones, whatever it commits in the topic's other ranges meanwhile. From then on a new range it has not committed in counts its own records only, so what it
had left of the old range for that one no longer shows as unread, though the pin still keeps it.

**It keeps what they have not read**, once the policy also sets both caps, `retention.max_pin_age_ms` and
`retention.max_pin_bytes`. Neither has a default and one is refused without the other, so how much disk a
stopped consumer can take is always a number somebody chose.

```bash
mix malachi.policy define billing-events \
  --set retention.max_age_ms=86400000 \
  --set consumer_groups=billing --set consumer_groups=audit \
  --set retention.max_pin_age_ms=604800000 \
  --set retention.max_pin_bytes=10737418240
mix malachi.policy bind orders billing-events
```

`orders` keeps a day of data, and up to a week or 10 GiB per range of what `billing` or `audit` has not
read. The slowest listed group decides.

What it does, precisely:

- **A group counts on a topic once it has joined or committed there.** A listed name the topic does not
  know holds nothing, and `mix malachi.policy get <topic>` prints it as an `unknown group`, which is how a
  typo shows. A group that keeps its positions somewhere else and never commits them to Malachi is never
  seen, and gets no protection.
- **The age cap runs per segment**, from whichever came last: the segment's seal, or the last time the
  group was seen on the topic (its last commit on any of the topic's ranges, or its first join while it has
  never committed). Joining again without committing does not renew it. A group that commits on one range
  therefore keeps what it has not read of every other one, up to the byte cap.
- **The byte cap is per range** and releases the oldest first. The disk the pin can take is
  `max_pin_bytes`, times the topic's ranges (the ones retired by a split or a merge included), times the
  replication factor.
- **After a split**, a new range nobody has committed in holds its whole history, since its reader is
  served the history of the range it came from first.
- **A [legal hold](legal-hold.md) still wins over everything**, and a [purge](purging-a-topic.md) still
  removes what nobody read: the pin only holds back the age, size and record count rules.
- **On a sealed topic** no group can commit any more, so what it had not read stays until a cap releases it.

### A group that died

A listed group that stopped for good keeps holding a window: each new segment stays `max_pin_age_ms` from its
own seal, up to `max_pin_bytes`. In practice the topic's age retention goes from `max_age_ms` to
`max_pin_age_ms` until somebody acts. Redefine the policy without the group, or bind the topic to another
policy; the next sweep expires what it held.

`define` replaces the whole definition. Redefining a policy to change one bound and leaving out
`consumer_groups` or the caps turns the pin and the quota off.

### The backlog quota

`backlog_max_bytes` refuses producers once the slowest listed group is more than that many bytes behind on
the topic. It needs the list and both caps, and it exists to act before they do: producers slow down while
the data is still there, instead of a cap deleting what a group had not read. Set it below what the caps
allow.

An append to a topic over the quota is answered `backlog_full` at its sequence, with the stream left open
([what a client should do](../RATE_LIMITING.md#what-a-client-sees)). The topic takes appends again once the
group has committed far enough.

- **It is per topic**, the sum over its ranges, while `max_pin_bytes` is per range.
- **It counts sealed segments only**, and a segment read in part in proportion to the offsets left. Each
  node measures every 5 seconds (`MALACHI_BACKLOG_INTERVAL_MS`), so producers can go past the quota by
  what they write in about that long plus one active segment per range. It bounds a backlog; it is not a
  hard limit on disk.
- **Each node answers from its own measurement**, so for a few seconds one can refuse while another, leading
  another range of the topic, still takes appends.
- **A split does not by itself refuse producers**: a group that had read everything has nothing more to read
  after it. One that was behind stays as far behind, as measured above.
- **A dead group leaves it by itself**, `max_pin_age_ms` after it was last seen. To open the topic sooner,
  redefine the policy without the group or bind the topic to another.
- **When in doubt it takes the write**: a node that has no measurement, or whose last read of the topic's
  metadata is over a minute old (or three intervals, when those are longer), refuses nothing.

### Who can move these limits

Group names are not authenticated. Anyone allowed to `consume` a topic can join a listed group there, and so
can hold its data up to the caps by not reading, keep its producers refused for as long as they go on
committing a low position, or release data the real group has not read by committing a high one. A commit
far past the end of a range counts as having read everything in it, segments still to be written
included, until a lower one replaces it. Give `consume` on a topic whose policy lists groups only to who
you would trust with that ([Per-topic ACLs](per-topic-acls.md)).
