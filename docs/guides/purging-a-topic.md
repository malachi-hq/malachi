# Purging a topic

[Per-topic retention](per-topic-retention.md) removes data by policy, on a schedule. A **purge** removes it
on demand: up to a point you name, now. Use it to drop a poison batch, a record produced by mistake, or
everything a decommissioned consumer group already processed, without deleting the topic and every group's
position with it.

## What a purge is

A purge is a **logical purge**. It moves each range's **logical start** forward, and no reader is served an
offset below it: every consume and history read is clamped there, and a reader positioned below it is moved
past and told so. The start only ever moves forward.

The records themselves stay where they are:

- They stay on disk, **on every replica** of their segment, until retention removes the whole segment.
  The next retention sweep removes every sealed segment that lies wholly below the start, whatever its age
  and size; the segment that holds the start stays until the start passes its end.
- Copy repair, the scrubber and replication still read those bytes, because they keep segments whole.

So a purge is not erasure. A secret produced by mistake is unreadable to consumers once the purge answers,
and stays on the disks of the segment's replicas until that segment expires.

To answer a person's request that their records be removed, purge with the request attached and read
[Data subject requests](data-subject-requests.md) first: it states what such a purge does and does not do,
what the audit trail keeps, and what must stay out of it.

## The point

Clients never see offsets, so a purge is up to one of three points:

| point | what is purged |
|---|---|
| a time | every record in a segment the control plane sealed at or before that time |
| an opaque position | the records before a position a read handed out, on the range that issued it |
| a consumer group | everything the group has read |

**A time rounds down to a segment boundary.** Record timestamps are set by the producer, so the only time
the cluster can vouch for is when it sealed a segment. Each range moves to the end of its oldest segments
that were all sealed by then. The active segment is never purged by time: to drop records that are still in
it, purge by position or by group.

**A position is purged only on the range that issued it.** A position still inside a range a split retired
is refused (`cursor_in_ancestor`), because that range's history is read by its other children too.

**A group's commit is resolved through the split lineage.** A range's own records are purged up to the
group's position in it. A range a split retired is purged only up to the least that any of its children has
read, so nothing a sibling's consumers have not read yet is removed. A child the group never committed on
has read nothing, and keeps the retired range whole.

## Running a purge

```bash
# mix task, over Erlang distribution
mix malachi.purge clicks --before 2026-11-13T10:00:00Z
mix malachi.purge clicks --before 1763028000000
mix malachi.purge clicks --cursor 01a3c5...      # a position token, in hex
mix malachi.purge clicks --group billing
```

The task prints each range whose start moved, with the start before and after. A point that moves nothing
(a time before any seal, a group that has read nothing, a point at or below the current start) answers that
there was nothing to purge.

On the wire it is api key 35 (`purge_topic`), `admin` only. Every purge, and every refusal, is written to
the audit log as `topic_purged`, with the user who made it (`cli@<node>` for the mix task), the point, and
each range's logical start before and after. A purge that moves something also writes
`topic_purge_planned` just before its command is sent, with the starts it is about to set: if the purge
answers `timeout` after it was sent, it may still commit, and the plan is then the record of what it set
out to move; a purge still waiting on the node when its caller gave up is dropped there, unplanned. Each
range's current `logical_start` is listed by the console's `GET /api/v1/topics/<topic>/ranges`. Every
purge is also counted on `/metrics` as `malachi_purges_total{result, kind, request}` and
`malachi_purged_offsets_total`, from the telemetry event `[:malachi, :purge, :done]`.

## When it takes effect

The purge answers after the control plane committed it and the node that ran it applied it, so that node
clamps every read it serves from then on. Every other node applies it on its next metadata refresh, one
second by default. A consume stream already holding a read view serves at most the page it is reading.

A reader moved past purged data reports it as a skip with cause `purged`, logged apart from the skips
retention causes. The cause is decided by position: everything below the logical start is `purged`, even
where retention had already deleted it, since the purge removed it from every reader anyway. At or above
the start the cause is `ttl` where every message had passed its [TTL](per-topic-retention.md#message-ttl)
before its segment went, `lost` where a seal declared the data lost or no copy that answered could read a parent range's data, and `expired` for what retention deleted.
So a consumer that lost data to retention above the start can still be told from one an operator purged. The
retention skip metrics carry the cause as a label ([Operations](operations.md#retention-metrics)), and the
`expired` count a consume stream carries on the wire leaves purged stretches out, so a client alerting on it
does not page on a purge.

## Refusals

| reason | meaning |
|---|---|
| `no_such_topic` | the topic does not exist |
| `invalid_purge_point` | a negative time, a position token that is empty or over 1024 bytes, a group name that is empty, over 255 bytes or holds a control, format, line separator or paragraph separator character, or no point at all; a group with such a name can still be purged by time or by position |
| `invalid_topic` | a topic name the control plane would never accept (`[A-Za-z0-9._-]`, at most 255 bytes) |
| `invalid_request` | a data subject request whose id or reason is missing or out of bounds ([Data subject requests](data-subject-requests.md)) |
| `audit_unavailable` | the audit log could not write a data subject request's entry, so the purge was not sent; check the audit log and retry |
| `invalid_position` | the token does not decode, names another topic, or a range or source the topic does not have |
| `cursor_in_ancestor` | the position is inside a range a split retired; purge by time or by group instead |
| `start_past_end` | the point is past what the node knows of the range's end; retry once it has caught up |
| `metadata_unavailable` | the node has not heard from the topic's control plane yet; retry |
| `migrating` | a vnode split is moving the topic; retry |
| `unsupported_command` | the cluster has not finished upgrading to a release that knows the purge |
| `legal_hold` | the topic is under a [legal hold](legal-hold.md); even a purge that would move nothing is refused |

## Upgrades

The `purge_topic` request on the wire (api key 35) changed after its first release: it now ends with the
two fields of a data subject request (both absent when the purge answers none). A node and a client on
different sides of that change do not understand each other's request: an older client sending to an
upgraded node, or an upgraded client sending to an older node, is answered `malformed_request`, not the
upgrade message below. No order keeps both working, so a wire client that purges is upgraded together with
the nodes, and does not purge in between. `mix malachi.purge` calls the node over Erlang distribution and is
not affected.

Purging needs control-plane machine version 9. During a rolling upgrade it is refused, identically on every
member, until every node runs a release that implements it and the version pin is lifted. A topic with a
purged range can only be moved by a vnode split to a vnode at version 9 or later, since an older one would
keep the start without clamping its readers.
