# Operating topics

The web console and [the terminal interface](terminal-ui.md) work on a topic in the same way: send a record to it, see
its records, bind it to a storage policy and delete it. This page says what each one does, who may do it, and what the
header means by `Live` and `Down`.

| | In the web console | In the terminal | Takes |
|---|---|---|---|
| Send a record | the row of the topic, or its page | `n` | the `editor` role and the topic's `produce` permission |
| See its records | the same | `v` | the `editor` role and the topic's `consume` permission |
| Bind a policy | the same | `b` | the `editor` role |
| Delete the topic | the same | `d` | the `admin` role |

The console shows what a role may not do as unavailable, with the role it takes. The terminal leaves it out of its keys
and of its palette. A topic's permission is known only once it is asked for: without `produce`, the preview says so.

Every change is made in two steps. The preview asks the node what would happen and changes nothing. The second step
applies what was previewed, and is refused when what the preview was based on changed in between. A sent record is
refused only when the topic was deleted, or created again under its name: it goes to the range that owns its key, with
the lifetime the topic's policy gives, at the moment it is stored.

## Sending a record

A record has a key, a value and headers, each written as text or in Base64. It is for trying a topic out or putting one
message through by hand. For anything more, use [a producer](produce-and-consume.md).

- **No key** and an empty key are different things. Every record sent without a key goes to the same range,
  the one that owns the absence of a key.
- **The value keeps its line breaks and tabs** when it is written as text, with every line end as a line feed. The key
  and the headers are one line each. For exact bytes, a carriage return among them, use Base64.
- `malachi-ttl-ms` sets a [time to live](produce-and-consume.md#messages-that-expire), as for a producer. The preview
  shows the one that will apply, the topic's policy considered.
- The whole request fits in 64 KiB.
- It cannot be undone. The record is stored as soon as you send it, and there is no undo window.

The record counts against your [publish quotas](../RATE_LIMITING.md) on that node and the topic's backlog quota, as if
you had produced it.

**When it says the record may have been stored**, no answer came that settles it: the node that leads the range was lost
with the record on its way, or the replicas did not confirm it in time. Neither interface sends it again. Look for it in
Records first, since a second send could store it twice.

The audit log keeps who sent it, to which topic, from where, and its sizes. It never holds the key, the value or a
header, and neither does the node's own log.

### From a script

```bash
TOPIC=http://localhost:4041/api/v1/topics/orders/records/send
RECORD='{"key": {"encoding": "utf8", "data": "order-10"}, "value": {"encoding": "utf8", "data": "{}"}, "headers": []}'
EXPECTED="$(curl -s -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d "$RECORD" "$TOPIC/dry_run" | jq .expected)"
jq -n --argjson record "$RECORD" --argjson expected "$EXPECTED" '$record + {expected: $expected}' |
  curl -s -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" -d @- "$TOPIC"
```

`$TOKEN` is [a session](authentication.md#console-roles): an API token only reads. A `503` with `"reason":
"outcome_unknown"` is the case above, so a script must not retry it.

## Binding a policy and deleting a topic

The preview of a policy counts the records and the segments that would expire under it. When it discards something, or
cannot count what it would discard, you type the topic's name to go on. See
[Per-topic retention](per-topic-retention.md).

Deleting a topic takes its records, its ranges and the positions of its consumer groups, and always asks for its name.
Permissions granted on that name stay, and would apply to a new topic created under it. A topic under
[legal hold](legal-hold.md) is refused.

## Live and Down

The header tells whether the node you are connected to takes reads and writes, not only whether the page is connected
to it. `Live` pulses while it does. `Down` means that reads, writes or both do not work, and its description says which
and why:

| Reason | What stopped |
|---|---|
| The broker of the node does not answer | reads and writes |
| The node has not read all its metadata since it started | reads and writes |
| The node cannot reach a quorum of part of the control plane | writes that need it, such as opening a segment |
| Too few nodes are alive to open a segment | the same |
| A segment the node leads cannot take a write: its storage failed, or most of its replicas are not alive | writes to that range |

One range that cannot take writes is enough for `Down`, since some of what producers send is not being stored. So is one
part of a [sharded control plane](../ARCHITECTURE.md) that does not answer, although the topics of the others still
work. The other words are about the page's own connection: `Paused`, `Connecting`, `Reconnecting` and `Disconnected`.

What it does not tell:

- It is about one node. Ask another by connecting to it.
- It takes up to 15 seconds to notice most of these, 10 more for the control plane, and as long to go back to `Live`. A
  broker that does not answer shows in a few seconds.
- A disk that broke and that nothing has written to since still shows as `Live`.

It is not a health check. `GET /health` and `GET /ready` answer orchestrators and load balancers and did not change:
`/ready` stays `200` in some of the cases above, so that a load balancer does not empty itself while every node still
serves. See [Operations](operations.md#the-http-endpoint).
