# Operations

Running Malachi: the ports it opens, how to scrape it, what to watch, and the settings that must not be
left at their development values.

## Ports

| port | env | serves |
|---|---|---|
| 4040 | `MALACHI_TCP_PORT` | the binary log protocol, all client traffic |
| 4041 | `MALACHI_DASHBOARD_PORT` | everything over HTTP: the web console and its API, health checks, metrics |

Only 4040 needs to be reachable by clients. Treat 4041 as an internal port: it exposes
operational detail and user management, and its API changes the cluster.

Each node gossips the address clients reach it at, so any node can tell a client where every broker is:
set `MALACHI_ADVERTISED_HOST` to a host clients can resolve (and `MALACHI_ADVERTISED_PORT` when it differs
from `MALACHI_TCP_PORT`). A node with peers in its control plane refuses to start, with exit status 78,
when the host is unset, a loopback name or address, or the unspecified address a listener binds (`0.0.0.0`,
`::`); a single node defaults to its node name's host.

## The HTTP endpoint

One listener serves everything the node has over HTTP, on `MALACHI_DASHBOARD_PORT` (the name is older than the
console): the web console and its API under `/api/v1`, the logins, `/health` and `/ready`, `/metrics`, and the JSON
routes scripts use (`/topic`, `/rate_limits`, `/users`, `/policies`).

- **The console comes with the image.** Its pages are built from `assets/` into `priv/static/console/`, which is
  never committed. The Docker image carries them. A release you build yourself carries them if `make console` ran
  before `mix release` (it needs Node 22.18 or later); without them the node runs the same, and the console's pages answer
  `503` saying they were not built into the release.
- **Switch the console off** with `MALACHI_CONSOLE_ENABLED=false`: no pages, no `/api/v1` and no browser login
  (`/csrf`, `/login`), each a `404`. Health, metrics, `/token`, `/logout` and the JSON routes above stay,
  the `/users` writes included, so this is no replacement for closing the port.
- **Reads of costly state are sampled.** The read API under `/api/v1` takes what it reads from processes
  that serve clients (the broker's metadata, the membership's gossip loop, the ring and lease leaders) at
  most once per `MALACHI_CONSOLE_SAMPLE_MS` (1000 by default) on each node, however many operators are
  looking, and nothing at all while nobody is. An answer made of a sample carries `sampled_at` and says when it is a
  stale one, so a slow read shows as an old value rather than a hung page. Two reads ask the broker each time instead:
  the storage policy of one topic (`/api/v1/topics/<topic>/policy`), a lookup that waits up to 5 seconds for each
  answer, and opening a record search.
- **A port it cannot open stops the boot.** A node nobody can ask for its health would pass for a dead one.
- **HTTPS when the node has TLS**, which production requires, with the same certificate, protocol versions and ciphers
  as 4040. The certificate has to name the host a browser dials. The port never asks for a client certificate, and it
  closes a plain HTTP connection: one from another machine is logged, at most once a minute. Probes, scrapers and
  proxies in front all have to speak HTTPS to it. See [TLS on the HTTP port](#tls-on-the-http-port).
- **At the root of a host name**, not under a path prefix. Browsers open six connections to one origin over HTTP/1.1, and every visible tab holds one for its live
  stream; a hidden tab gives its own back.
- **Sessions live on the node that opened them**, so a load balancer in front of several nodes has to keep a browser
  on one of them, by its address or by a cookie of its own; otherwise requests that land on another node answer `401`. An
  [API token](authentication.md#api-tokens) works on every node. The Kubernetes example has a Service for the console
  with `sessionAffinity: ClientIP`.
- **Caching.** Every file is hashed at startup and served with that hash as its ETag. Files under
  `assets/` whose last name segment looks like a build hash (eight or more letters, digits or
  underscores with a digit, as Vite writes them) are cached for a year as immutable; `index.html` and
  everything else are revalidated on every use, which costs a `304`. A stable file that must change in
  place belongs outside `assets/`, or under a name that cannot pass for a hash. A new bundle is picked
  up at restart. Until then a file changed or removed while the node runs, or swapped for a symbolic
  link (the file or a directory above it), answers `404` rather than new bytes under the old ETag. The
  check looks for links on every level below the root and compares each file's device, inode, size and
  modification time before sending it, so it does not see a rewrite that keeps the size and the
  modification time, nor a swap made between the check and the send. Replace a bundle by restarting the
  node, not by writing into it.
- **Limits.** `MALACHI_DASHBOARD_MAX_HEADER_*` bound the headers, which have 5 seconds to arrive,
  and an idle keep alive connection is closed after that deadline. One address may hold 128 connections
  (`MALACHI_CONSOLE_MAX_CONN_PER_IP`), and one past that is closed unanswered. Behind a proxy or a load balancer
  that hides the client's address, name its addresses in `MALACHI_CONSOLE_PROXY_ADDRESSES`, or all its clients
  share the bound of one. A user may have 8 live streams open (one per console tab) and a node 256
  (`MALACHI_CONSOLE_MAX_STREAMS_PER_USER`, `MALACHI_CONSOLE_MAX_STREAMS`).
  The whole port takes 1024 connections, so several addresses together can
  still fill it: keep it internal.
- **Who may read what.** The pages hold no data and need no login; the `/api/v1` routes do, with
  `Authorization: Bearer` or the `malachi_token` cookie a login sets. Each route requires a console role
  ([console roles](authentication.md#console-roles)), and `GET /api/v1/me` says who the session is.
- **Live and Down.** The header of the console says whether the node takes reads and writes, which is more than
  `/ready` asks of it: see [Operating topics](operating-topics.md#live-and-down).
- **What the console changed.** `GET /api/v1/audit`, at the `admin` role, lists every dry run and apply of a
  console change across the cluster, newest first, refused ones included, filtered by `mutation`, `kind`,
  `outcome` and `actor`, at most 200 a page. `GET /api/v1/audit/<audit_id>` is one of them with what it did on
  every node; the `audit_id` is the one every answer of a change carries. A refused apply is listed as a
  `failure` with the problem it was answered with, and `outcome_unknown: true` when it may have been applied all
  the same: look at the object before you try again. Each node keeps its own 30 days, in memory, so a node that
  restarted lists nothing older; an audit file, when one is configured, keeps every entry. With authentication disabled anyone who
  reaches the port reads it, as the sessions list.
- **Two answers every change can give.** A change whose code fails while it is applied answers
  `503 errors.cluster.control_plane_unavailable` with `reason: outcome_unknown`, since it may have been applied
  first: look at the object again. One whose code fails while it works out what changed after a refusal answers
  `500 errors.http.internal`, and nothing was applied. Both carry the `audit_id`, and the node's log has the error.
- **Producers.** `GET /api/v1/producers`, at the `viewer` role, lists the producer streams open on the
  node that answers, oldest first: each stream's topic, range, segment and primary, the label the client
  opened it with, the client's address, its window, its next and acknowledged sequences and what it has
  in flight. It pages with `page_size` (100 by default, at most 1000) and `page_token`; a connection that
  does not answer in time is counted in `unanswered_connections` and makes the listing `complete: false`.
  It lists one node's streams, so ask every node for the whole cluster's. The same streams are counted by
  `malachi_producer_streams_open` and `malachi_producer_streams_total{event}`.

### TLS on the HTTP port

The port follows the node (`MALACHI_ENABLE_TLS`, or `MALACHI_REQUIRE_TLS` in production). What changes that:

| your deployment | set |
|---|---|
| browsers reach the node itself | nothing |
| a proxy in front speaks HTTPS to the node | nothing |
| a proxy in front ends TLS and speaks plain HTTP to the node | `MALACHI_DASHBOARD_TLS=false` and `MALACHI_DASHBOARD_SECURE_COOKIE=true` |
| nothing in front, and plain HTTP all the same | `MALACHI_DASHBOARD_TLS=false`: passwords and sessions cross the network in the clear |

`MALACHI_DASHBOARD_TLS=false` warns on every boot of a node with TLS. `true` on a node without TLS, or any other value,
stops the boot.

- **HSTS lasts.** Over HTTPS, or with `MALACHI_DASHBOARD_SECURE_COOKIE=true`, every answer carries
  `Strict-Transport-Security`. For a year (`MALACHI_HSTS_MAX_AGE`) a browser that saw it uses HTTPS alone for **every port
  of that host name**, and nothing served over plain HTTP undoes it. Before you turn the console's TLS off, serve
  `MALACHI_HSTS_MAX_AGE=0` over HTTPS until the browsers have been back. Subdomains are left out unless
  `MALACHI_HSTS_INCLUDE_SUBDOMAINS=true`.
- **Renewing the certificate** takes a restart of the node, one node at a time.
- **Turning it on in a running cluster.** No node calls another's HTTP port, so nodes with and without TLS on it live
  together. Start each upgraded node with `MALACHI_DASHBOARD_TLS=false`, which leaves the port as it was. When all are
  upgraded, take the variable out of one node at a time and move its probes, scrape job and proxy to HTTPS with it.

## Secrets and the cluster cookie

Every secret can come from a file instead of a variable: add `_FILE` to its name, as in
`MALACHI_ADMIN_PASS_FILE=/run/secrets/admin-pass` or `RELEASE_COOKIE_FILE`. A variable shows in `docker inspect` and in
the environment of the node's process; the file shows in neither. The node refuses to start when both forms have a value
and when the file is missing, cannot be read or is empty. The README has the
[list of them](../../README.md#secrets-from-files). In a rolling upgrade, move to files only when every node runs a
release that reads them, and go back to variables before a rollback to one that does not.

However it is given, the cookie is no argument of any process and leaves the environment of the node. The release writes
it to `home-<node name>/.erlang.cookie`, of mode 0600, in `MALACHI_COOKIE_DIR` (by default `malachi-cookie-<uid>` in the
temporary directory), where the VM reads it.

`bin/malachi rpc`, `remote`, `stop`, `restart` and `pid` need the cookie too, and do not take it from that file: run them
with the same `RELEASE_COOKIE` or `RELEASE_COOKIE_FILE` as the node, and the same `MALACHI_DIST_TLS` and
`MALACHI_DIST_TLS_OPTFILE` when its distribution runs over TLS, or they fail with `:noconnection`. In a container they
have them already. Only for a single node that drew its own cookie do they find it alone, in `COOKIE-<node name>` in the
same directory.

- **Outside a container set `MALACHI_COOKIE_DIR`** to a directory of the node's account with mode 0700 exactly, or to a
  path that account can create. The node refuses any other mode, 0755 included. In a shared `/tmp` another account of the
  machine can create that path first, and the node then refuses to start.
- **With a read-only root filesystem** give the node a writable `/tmp`, or point `MALACHI_COOKIE_DIR` at a writable path.
- **In Kubernetes leave `MALACHI_COOKIE_DIR` unset** and mount an in-memory `emptyDir` at `/tmp`, as the
  [example](../../deploy/kubernetes/README.md) does. What lasts is the Secret the cookie comes from; this directory holds
  a working copy, written again at every start. If you do set it, name a path the node can create inside
  another in-memory `emptyDir`: `/cookie/malachi` for one mounted at `/cookie`. The mount point itself belongs to root,
  and the node refuses it. Never use the data volume: with an `fsGroup`, Kubernetes opens the directory to the group when
  the next pod mounts the volume, and that pod refuses to start.
- **The file stays on disk** after the node stops. Where `/tmp` is in memory it goes with the container.
- **To change the cookie**, stop the node, change the cookie where you set it, then start the node; the nodes of a cluster
  change together. In that order: with the new cookie `bin/malachi stop` cannot reach a node that runs on the old one.
- **In daemon mode with `heart`**, use `RELEASE_COOKIE_FILE`. `heart` starts the node again from the environment of the
  node, which no longer has `RELEASE_COOKIE`.

## Health checks

Two endpoints, and the difference matters for orchestrators:

```
GET /health   the process is up
GET /ready    it is ready to serve
```

On a node with TLS both are HTTPS: a Kubernetes probe takes `scheme: HTTPS`, and does not check the certificate. The
image's own health check tries both.

Use `/health` for a liveness probe and `/ready` for readiness. Wiring readiness to `/health` means traffic
arrives before the node can serve it.

## Metrics

`/metrics` does content negotiation. Ask for `text/plain` and you get the **Prometheus text exposition
format**, every series namespaced `malachi_`:

```bash
curl -H 'Accept: text/plain' http://localhost:4041/metrics
```

With TLS on the node that address is `https`, and the scrape job says so:

```yaml
scheme: https
tls_config:
  ca_file: /etc/prometheus/malachi-ca.crt   # when the certificate comes from a CA of your own
```

Without that header the same endpoint returns JSON. Either way it needs a
credential that may read as a console `viewer`: for a scraper, a read-only
[API token](authentication.md#api-tokens), which every node accepts and which does not end with a session. A
session works too, for as long as it lasts, if its account holds the `viewer` role or above (or the `admin`
permission); one with only `produce` or `consume` is refused with a 403.

Worth alerting on:

- **`malachi_domain_violations`**: segments that cover fewer failure domains than `MALACHI_LOG_MIN_DOMAINS`, by
  the attribute the topic's storage policy spreads over, or else the cluster's. Non-zero
  means replicas are concentrating where they should not be, which is a real availability risk that is
  otherwise silent. It is absent while a node cannot count, as when it cannot read its storage policies, so
  alert on its absence too: an alert on the value alone would clear then.
- **`malachi_segments_refused_insufficient_replicas_total`**: new segments a node refused to open because
  its membership view held fewer brokers than the acknowledgement quorum of the effective replication
  factor (`min(replication factor, configured brokers)`, from 3 up: 2 of 3, 3 of 5). Placed on what such a
  view holds, a segment could end up on a single broker, and the next stop of that broker would leave its
  range with no replica to seal it on. Each refusal stored nothing and is answered `insufficient_replicas`,
  which the load generators send again after a short backoff. A few during a node stop are the window a
  view takes to catch up; a count that keeps growing means a node's view is stuck below the floor, which
  the `membership view ... holds fewer brokers than a new segment's floor` warning names. With an
  effective factor of 1 or 2 there is no floor and a smaller set stays allowed.
- **`malachi_segments{format,state}`**: how many segments the cluster has in each storage format (`record`, `batch`)
  and state (`active`, `sealed`). Not an alert: it is how you follow a [change of storage format](#the-batch-storage-format)
  through the cluster. Every node reports the same segments, so read one node and never the sum.
- **`malachi_storage_integrity_failures_total{reason}`**: a stored segment failed checksum verification.
  Non-zero means data at rest is damaged on that node, and the condition is otherwise invisible: a
  damaged copy serves short reads with no error, so a consumer either stalls at the damaged offset or
  silently skips the rest of that segment. `reason="incomplete"` on an active segment is ordinary crash
  recovery (a partial tail that was never acked); on a sealed segment any reason means corruption at
  rest, and that copy needs to be rebuilt from an intact replica. The matching log line names the
  segment and the byte position.
- **`malachi_storage_flush_duration_seconds`**: the group-commit flush latency, as a histogram
  (`_bucket{le}` four per octave from 8us to about 16.8s, plus `_sum` and `_count`). This is the write
  plus sync every acknowledged produce waits behind, so it is the first place to look when produce
  throughput drops without CPU rising: an fsync-bound disk shows up here as a rising p99 before anything
  else moves. Read it windowed, `histogram_quantile(0.99, rate(malachi_storage_flush_duration_seconds_bucket[5m]))`,
  and sum the buckets across nodes before taking the quantile for a cluster-wide view. Only flushes that
  wrote records and succeeded are counted; a failed one is in `malachi_storage_failures_total`.
  `malachi_storage_flushed_records_total` divided by `malachi_storage_flush_duration_seconds_count` is
  records per sync, which is how well group commit is coalescing (near 1 means it is not), and
  `malachi_storage_flushed_bytes_total` over that same count is the average flush size.
  `malachi_storage_flush_duration_seconds_created` is the Unix time the histogram began: it changes only
  when the node restarts, so a tool subtracting two scrapes can tell a restart from counters that simply
  kept growing.
- Session and auth counters. Note that `:session_expired` and `:session_hijack_attempt` are **not
  disjoint**: one validation can emit both, so summing them does not count failed validations. The hijack
  counter means "a token arrived from an unexpected IP", which ordinary NAT rotation can also trigger, so
  set thresholds against that broader meaning. See `Malachi.Auth.SessionManager`.

### Blocked ranges

- **`malachi_blocked_ranges`**: ranges that refuse writes because so few replicas of their active segment are left
  that the cluster cannot tell where its acknowledged records end, so it does not seal the segment on its own. The
  node that heals a range counts it at each heal pass (its vnode's leader, or the membership leader of a control
  plane that is not sharded): add the nodes up. **Alert on it staying over 0.**

**No series is not zero.** A node that heals nothing, or that could not read the segments it heals, reports none. A
vnode whose Raft group lost its own majority has no node to count its ranges, and `GET /ready` says so.

`GET /api/v1/ranges/blocked` (role `admin`) names the ranges, with where each surviving copy ends. See
[Sealing a blocked range](#sealing-a-blocked-range).

### Consumer group lag

Every consumer group that committed an offset is measured, whether or not a policy lists it, every 15 seconds:

- **`malachi_group_records_behind{topic,reader,group}`**: records of the topic the group has not read, the
  active segments included. The node that leads the Raft group of the topic's metadata reports it (its vnode, or
  the one group of a control plane that is not sharded), so each group comes from one node: add the nodes up. A
  leader that the network cuts off from the others keeps its last count until its next pass.
- **`malachi_group_lag_unmeasured`**: groups with no count in the latest pass. Either the node that leads one of
  the ranges they read did not say where it ends (it did not answer, it has yet to recover the range after a
  restart, or the range has just moved), or the metadata could not be read. Their series above is absent meanwhile, rather than short of those ranges.
  **Alert on it staying over 0.**

**Alert on a series that goes missing too.** Metadata whose Raft group has no leader has no node to measure it, so its
groups are in neither metric until one is elected.

Each record counts once, however many ranges the topic split into. Two things make the number differ from
what the group will read:

- **After a split it can be short for a while.** The first commit in one of the new ranges replaces the
  group's position in the range that split. What the readers of the others had left there is then in no count
  until they commit too.
- It counts offsets. A stretch declared lost or purged is left out, but a produce that failed can have used
  offsets up without leaving a record.

```bash
MALACHI_GROUP_LAG_INTERVAL_MS=15000      # default; how often the groups are measured
MALACHI_GROUP_METRICS_MAX_GROUPS=1000    # default; topic and group pairs with a series of their own, per node
```

**A shorter interval can cost the producers and consumers of the node.** A pass copies the metadata out of its Raft
group, on the node that leads it, and asks the brokers that append where their ranges end. With 4,000 sealed segments
that took about 3.6 ms and 0.8 ms. Measured every second, 15 times as often as the default, over that many segments
and 100 group and topic pairs, against no measuring at all (one node, replication factor 1, medians of 7 runs per arm):

| | Not measured | Every second | Difference (95% interval) | Two sets of runs without it |
|---|---|---|---|---|
| Produce, time per 1,000 records | 14.75 ms | 16.67 ms | +13.0% (+3.2% to +20.9%) | 6.7% apart |
| Produce p50 | 4.07 ms | 4.08 ms | +0.3% (-0.5% to +1.6%) | 0.02% apart |
| Produce p99 | 14.12 ms | 21.34 ms | +51% (-13% to +98%) | 38% apart |
| Consume p50 | 0.134 ms | 0.129 ms | -3.7% (-21% to +2.2%) | 0.7% apart |
| Consume p99 | 3.19 ms | 4.24 ms | +33% (-13% to +47%) | 12% apart |

The limit set beforehand, an interval that ends at 5% at most, was passed at the throughput. The last column says how
much the machine moved by itself, so these runs do not settle the size of the cost, nor rule one out at the p99. The
default of 15 seconds was not measured. Raise the interval if throughput or the tail matters more than a fresh
count. The case is `group_lag` in `benchmark/record_scan_ab.sh`.

**With a sharded control plane each vnode is measured on its own timer**, by the node that leads it, which was not
measured. An answer about where ranges end serves every vnode that asks within a second, so at worst, with many
vnodes whose timers have drifted apart, a broker is asked about once a second at the default interval.

`group` is a name a client chooses. Past the limit, groups are added up per topic in `reader="other"` with no
name, so the sum over a topic stays exact. The room is this metric's own, apart from
`MALACHI_RETENTION_METRICS_MAX_GROUPS`, and a group gives its place back once it has no commit or its topic is gone.

For one group, `GET /api/v1/groups/:group?topic=` breaks the count down by range, and with `&time_lag=true`
says how old the first unread record of each range is.

## Durability tuning (group commit)

Every produce is fsynced before its ack (with rf>1, on a majority of the segment's replicas); group
commit coalesces those fsyncs. Two independent knobs, one per path (the
[clustering guide](clustering-and-resharding.md#durability-and-group-commit) explains the decision rule
with examples):

```bash
# rf=1, broker-level. Recommended on for throughput workloads. It writes a segment's primary alone, so it
# applies only with a configured replication factor of 1: a single node runs a one-member cluster with the
# default factor of 3, and sets MALACHI_LOG_REPLICATION_FACTOR=1 to use it (the node warns at boot
# otherwise). The replication-level knob below batches the fsync on every replica instead.
MALACHI_LOG_REPLICATION_FACTOR=1
MALACHI_GROUP_COMMIT=true
MALACHI_GROUP_COMMIT_INTERVAL_MS=5           # flush period; ~the latency each produce pays
MALACHI_GROUP_COMMIT_FLUSH_MAX_RECORDS=8000  # eager flush: bound each fsync even on slow disks
MALACHI_GROUP_COMMIT_MAX_INFLIGHT=200000     # backpressure valve: shed with :overloaded past this

# The produce path has FOUR refusals, and a client is meant to tell them apart. :overloaded is the valve
# above, the broker saying it is saturated right now; :rate_limited is the OPT-IN publish quotas below,
# this user saying it is over its own allowance for this window; :quota_too_small is one batch costing
# more than a whole window, which no retry fixes. Those quotas are off by default (0 = no limit). The fourth,
# :backlog_full, is a topic over its storage policy's backlog_max_bytes. See docs/RATE_LIMITING.md.
MALACHI_PUBLISH_RATE_LIMIT=0                 # produced records per window, per user, PER NODE
MALACHI_PUBLISH_RATE_WINDOW_MS=1000
MALACHI_PUBLISH_BYTES_RATE_LIMIT=0           # produced bytes per window, per user, PER NODE (a stream append's inflated)
MALACHI_PUBLISH_BYTES_RATE_WINDOW_MS=1000

# rf>1 (replicated), replication-level. Default OFF: enable only for hot-range, fsync-bound
# workloads (many producers per range); on thin-spread loads it lowers throughput.
MALACHI_REPLICATION_GROUP_COMMIT=false
MALACHI_REPLICATION_GROUP_COMMIT_INTERVAL_MS=10  # its own flush period, decoupled from the rf=1 one

# The replication server's minimum heap (words). Every produce batch is encoded and written in that one
# process, and at the VM's default heap it garbage-collects several times per batch; 256K words (2MB per
# node) halves that. Raise it only if a profile shows the server collecting per batch again, e.g. with much
# larger batches; 0 restores the VM default.
MALACHI_REPLICATION_MIN_HEAP_WORDS=256000

# Active-segment roll size (bytes); unset keeps the 64MB default. Smaller segments seal (and become
# independently replicable/repairable units) sooner, at the cost of more metadata churn.
MALACHI_SEGMENT_MAX_BYTES=67108864

# Heal pacing: the most under-replicated sealed segments one heal pass copies, the fewest live copies first,
# and the milliseconds past which a pass starts no new copy or integrity repair (below the 5 s heal interval,
# since the failover plan runs after the heal in the same pass). The rest is the next pass's. A value below
# 1 takes the default. See "Growing a single node into a cluster".
MALACHI_HEAL_MAX_SEGMENTS_PER_PASS=128
MALACHI_HEAL_PASS_BUDGET_MS=4000
```

## Reading records back

The console API reads records back: `GET /api/v1/records` searches a topic and streams what it finds, and
`GET /api/v1/topics/:topic/records/:cursor` (with `/value` for the whole value) opens one record. The
parameters, events and answers are in `docs/design/operator-interfaces.md`, sections 6.7 and 10.5.

- **Who may read.** An `editor` or an `admin` who also holds the topic's consume permission, under the same
  rules as the wire protocol (strict ACLs included). A console admin without it is refused. With
  authentication off, the record routes answer `403`: there is nobody to check or to audit.
- **Every read is audited, durably.** `records_inspected` is written before the first read, and a search
  that cannot write it answers `503` and reads nothing; `records_inspection_ended` follows with the totals
  and why the search ended. Neither names a key or a record. The audit file is 1 MB by default
  (`MALACHI_AUDIT_LOG_MAX_SIZE_MB`) and its oldest lines go first: size it for how much reading you keep.
- **The key is in the URL.** A search by key sends it as a query parameter, so a proxy in front of the
  console may log it. Over HTTPS when the node has TLS, like the rest of the console; with a proxy in front, keep
  its access log in mind.
- **What a search costs, and its limits.** Searches read on the node that serves each range, outside the
  broker's loop but through the process that appends to it, so they are rationed per node: one read at a
  time, then a pause four times as long as the read took (at most 5 s), within
  `MALACHI_RECORD_SCAN_READ_BYTES_PER_SEC` (1 MiB/s) for every search together. A node runs at most 8
  readers and receives at most 8 searches, 2 per user; single record reads have 4
  slots of their own, 2 per user. Over a limit, the request is answered `429` before anything is read. One
  request reads at most 256 MiB or for 60 s, then ends with `done` and a `next` to resume from.
- **What a search does not limit.** The budget bounds the average, not one read: a page of records far
  larger than those before it, one compressed batch (inflated whole, up to `MALACHI_MAX_INFLATED_BATCH_BYTES`),
  and the first read of a segment after a restart (which scans its file) each run in one go. Right after a
  restart, a search across many ranges is slow: search by `key`, `range` or time instead. A key search
  without a time over a large topic takes many requests; each ends at its budget and `next` goes on.
  Searches received by different nodes can add up on the node that holds a sealed segment.
  Each read holds the process that appends to the range for a few milliseconds, so while a search reads, a
  node's produce and consume p99 rise: measured on Linux at 2 MiB/s, by 1 to 14% from one run to another,
  with throughput and p50 unchanged. The default is half that rate. Raise it only where a faster search is
  worth a slower tail.
- **Nothing a search reads is consumption.** No group, no commit, no consumer metric.

## The distribution buffer

Nodes talk to each other over Erlang distribution, and the VM buffers what it has not yet sent to each peer.
When one peer's buffer passes the busy limit (`+zdbbl`), the VM suspends a process that sends to that peer until
the buffer drains. The membership server and Raft send with `nosuspend` instead: on a full buffer their message is
dropped, not delayed, and the membership server logs how many it dropped in each protocol period.

```bash
MALACHI_DIST_BUF_BUSY_LIMIT_KB=1024   # per peer, in KB; 1024 (the default) to 1048576
```

- **What the buffer costs.** Up to the limit in memory for each peer that stops reading, plus the last message
  each sender had in hand. A node with two stalled peers and a limit of 32768 (32 MB) can hold about 64 MB more in
  its buffers. It is held until the peer reads again or the connection is dropped, which takes about a minute by
  default.
- **What a stopped peer costs beyond it.** The node's replication server is one process for every segment. Once it
  is suspended on one peer's buffer, it stops on all of them: produces led by this node wait, and time out, on
  segments that peer does not even hold, and so do the acknowledgements of the peers still reading. The produces
  sent to it meanwhile queue in its mailbox, and the limit does not bound them: they grow with the load the clients
  keep sending until the peer reads again or the connection drops. `SCENARIO=stalled` in the cluster benchmark
  measures how much the two other nodes grow while one is frozen.
- **It is read at start only.** Changing it takes a restart of the node, so roll it one node at a time.
- **An invalid value refuses the start**, with exit status 78: a unit (`8M`), an empty value, a leading zero or
  a number outside the range. The VM itself would take `8M` as 8 KB without a warning.
- **A `+zdbbl` of your own wins**, when passed in `ELIXIR_ERL_OPTIONS`, `ERL_FLAGS` or `ERL_ZFLAGS`: it overrides
  the variable. One in `ERL_AFLAGS` does not, since the VM reads that one before the command line, where the start
  script always puts the variable's value or its default. `malachi_dist_buffer_busy_limit_bytes` is the limit the VM
  applies, wherever it came from.
- **When it is too small.** `malachi_dist_busy_total{peer,sender}` counts every process suspended on a full
  buffer. `peer` is a node of `MALACHI_LOG_NODES`, or `other`; `sender` is `replication`, `membership`, `broker`
  or `other`. A `membership` count stays near zero even when its messages are dropped, since they are not
  suspended: the membership server's log says how many it dropped. Growth tells that a peer reads slower than this
  node sends, not why: under load it can be backpressure that a larger limit relieves, and from a peer that
  stopped reading a larger limit only delays it. Which one it is, the peer's own state says.

## Integrity scrub

Every node continuously re-verifies the data it stores. A sealed segment is immutable and nothing
re-reads it, so a checksum is otherwise only confirmed when a consumer happens to read that exact
record: bit rot there is silent, and silent in the worst way, because a damaged copy answers reads
with the records *before* the damage and nothing after, with no error. A consumer then stalls at
that offset or skips the rest of the range.

The scrub walks the node's own sealed segments, checks every record's checksum, and repairs a
damaged copy from a replica that still verifies:

```bash
MALACHI_SCRUB_ENABLED=true           # default; set to false to turn the scrub off entirely
MALACHI_SCRUB_INTERVAL_MS=60000      # time between passes
MALACHI_SCRUB_SEGMENTS_PER_TICK=1    # segments verified per pass
```

A full cycle takes `sealed segments on the node x interval / segments per tick`. With the defaults
and 64MB segments a node verifies about 90GB a day, so 10k sealed segments are revisited roughly
weekly, the usual period for disk scrubbing. Raise the interval on a slow or busy disk; lower it
(or raise the per-tick count) to cover a large dataset more often.

**What it costs.** The scan itself was measured directly at 740 MB/s (64-byte records) to 2.7 GB/s
(1KB records) on one core, so a 64MB segment costs 24 to 86ms of a core, and the shipped cadence
works out to under 0.15% of one core and about 1 MB/s of reads. End to end the effect is smaller
than a benchmark can resolve: on the 3-node Docker cluster (`benchmark/docker-scrub.sh`, which
interleaves the cases so ordering cannot bias them) both the default cadence and one three thousand
times faster landed inside the machine's run-to-run spread of roughly 15%. Re-run that sweep on
real hardware before raising the rate a lot, and note the honest caveat: those runs had the whole
dataset in page cache, so the scrub was reading RAM. On a node whose data dwarfs its memory the
scan is real disk I/O and competes with the write path.

**On detection**, the node asks the segment's other replicas to verify their own copies. Only when
one of them confirms a copy that is both intact **and** complete does the repair proceed: if this
node is the segment's primary it first moves itself to the end of the replica set, so reads go to an
intact replica immediately, and only then is the local copy deleted and refetched, then verified
again. Complete matters as much as intact, because a replica whose checksums all pass can still be
missing whole records at the end, and repairing from one would delete this copy to refetch less than
it held. So a replica qualifies only when its scan matches the record and byte counts the control
plane recorded when the segment was sealed. If **no** replica qualifies, nothing is deleted and the
failure is logged loudly: a partially readable copy is worth more than no copy. A repair is traced
as `malachi.scrub.repair`.

Two series to watch, and they answer different questions.
`malachi_storage_integrity_failures_total{reason}` says whether anything is damaged, and
`malachi_storage_scrub_segments_total{result}` says whether the scrub is even running: a `verified`
total that stops advancing means the checking stopped, which the failure counter alone can never
tell you, since it reads zero both when all is well and when nothing is looking. Within that second
series, `result="unrepairable"` is the one worth paging on: it counts damage the cluster could not
heal by itself, so unlike `result="repaired"` it does not go away on its own.

Note what the failure counter deliberately does **not** include: a torn frame at the end of an
active segment after a crash. Those bytes were never acknowledged, so recovering past them is
routine, and counting it would make an ordinary restart look like corruption at rest. It is still
logged. Rot in an active segment, and anything at all in a sealed one, is counted.

The scrub also seals on disk the copies nobody sealed. A segment is sealed on its primary, and the followers' copies
stay open until something closes them, so consumers connected to those nodes cannot read them from the files. Every
minute a light pass, which reads no segment, seals the copies the node still has open, two a second at most; the
others are sealed as the scrub verifies them, one per pass at most. With `MALACHI_SCRUB_ENABLED=false` neither
happens, and those consumers go on being served by the replication servers
(`malachi_consume_sealed_reads_total{path="server"}`).

A single-node deployment scrubs too, and there the distinction matters more: with no replica there
is nothing to repair from, so every finding lands in the unrepairable path with a loud log. That is
still the difference between knowing and not knowing that data at rest went bad, and because
recovery never truncates a copy damaged by rot (a bad checksum or a mangled frame header), the
frames after the damage are still on disk for a manual salvage.

Be precise about which damage that covers, because the two shapes are not treated alike. Rot is left
alone whatever the file's state. A torn tail is dropped unless the file carries its own seal marker,
and a replica usually does not: that marker is written when the segment's log rolls locally, not
when the control plane seals the segment. That asymmetry is deliberate rather than an oversight,
since a torn tail has nothing valid after it by construction, so there is nothing to salvage. Rot is
the case where the bytes past the damage are still worth keeping.

That holds for an **active** segment too. A node that restarts onto rot in the segment it is still
writing keeps the damaged frame and everything behind it, and never appends over them: the copy is
taken out of service as a storage failure (`malachi_storage_failures_total{reason="other"}`, and a
`failed in storage` log line naming the segment and `damaged_tail`). What happens next depends on the
replication factor:

- **RF 2 or more.** The heal pass seals the segment on the intact copies at the furthest end they hold,
  and writing rolls to a new segment, which is what NorthGuard does when a replica of a segment fails.
  Producers see nothing. The damaged copy is replaced by self-healing. At RF 2 one intact copy is
  enough: an acknowledgement needed both copies, so the intact one holds every acknowledged record.
- **RF 1.** There is no other copy to seal on, so the heal pass seals the segment from the damaged
  copy itself, at a point above every offset the segment ever assigned, and writing rolls to a new
  segment. No offset is issued twice, and no byte of the `.log` file is changed. What the damage
  destroyed is declared lost in the seal, and readers step over it. The next section says how.

A torn tail is still dropped on restart, as before, because those bytes were never acknowledged. What
changed is how a tail earns that label. A frame whose checksum matches the length its header declares,
a valid frame starting where a damaged one says it ends, or a last frame that is complete apart from one
bad byte is rot, and is kept. Some damage cannot be told apart from an interrupted write on a single
copy, and is still dropped as one: a last frame whose written bytes end in zeros past the four a record
with no headers ends in (a value, a timestamp or a compressed payload ending in zero), damage that zeroes
the end of the file, and a damaged value length paired with a value built to look like headers. In
the other direction, a power cut that writes pages out of order can leave a tail that reads as rot. On a
single copy that costs a seal declaring offsets that were never acknowledged; at RF 2 or more the copy
is replaced instead of cut, and if a power cut damages enough copies to deny the seal quorum (two of
three at RF 3), the range waits for an operator where it used to cut and move on.

### A segment sealed with lost offsets

The single-copy seal reads the damaged copy once, outside the replication server's loop, and walks it
frame by frame. At a damaged frame it jumps to the end that frame's header declares, or to an end its
checksum proves, and goes on only if a valid frame with the expected offset starts there. Every stretch
reached that way is readable, so the holes are only the damaged frames themselves, each counted exactly.
When the last frame is damaged, or a jump lands nowhere valid, everything from there to the end of the
file is lost and counted as a **ceiling**: the bytes left divided by the smallest frame of the format,
39 bytes for a record and 62 for a batch, times the most records a batch can hold. A ceiling is never
below the offsets actually written, which is what lets the next segment start above all of them, and it
can be large: a jump that fails costs from 10^5 to 1.7 x 10^6 offsets in record format and from 10^12
to 1.6 x 10^13 in batch format. Clients see offsets as 64 bit integers.

What the seal records, and where to find it:

- **The control plane.** The segment's `length` still spans the whole segment, holes included, so the
  next segment starts exactly where it ends. The stretches go into the seal as `lost`, each with its
  `from`, its `count` and whether that count is `exact` or an `upper_bound`. At most 64 per seal: past
  that, the nearest stretches are joined, and the log line says how many readable records the joins
  hid. The stretches never change after the seal.
- **The log.** An error line, `sealing single-copy segment ... past its damaged tail`, naming the
  segment, the offsets lost exactly, the ceiling and the number of stretches. Never record contents.
- **Metrics.** `malachi_segments_sealed_with_loss_total` counts the seals, and
  `malachi_offsets_declared_lost_total{bound}` the offsets they declared, `bound="exact"` or
  `bound="upper"`. Both count **offsets, not records**. Either one moving is worth a page: it is data
  the cluster could not keep.
- **The API.** `GET /api/v1/topics/:topic/segments` carries `lost` on each segment.

What readers see: the records on both sides of every hole, with their original offsets. A consumer
stepping over a hole is handed a skip with `cause="lost"`, counted in `malachi_retention_skips_total`
like the other causes, and on the wire it adds to the page's `expired` count, with `expired_exact` off
when the stretch is a ceiling. A group's lag, its unread bytes and retention by record count all count
the records a segment holds, never the stretches declared lost, so a hole neither pins a segment nor
trips `backlog_full`.

The copy itself stays on disk as it was, damaged frames included. A `.manifest` beside each internal
file records the readable stretches, checked on open, so a restart serves both sides of the hole
without waiting for the control plane. A new replica, when the replication factor is raised later,
copies only the readable stretches. Scrub, heal and settle treat the declared stretches as expected and
still report damage anywhere else.

Two limits worth knowing. A frame that is readable but whose offset field rotted (a batch's
`base_offset`, which the checksum does not cover) or whose length field rotted is declared lost with
the damaged frames, because nothing proves its offset. And at RF 2 or more, when no copy is intact, the
range still waits for an operator.

To recover a blocked range by hand, on the node that reported the damage, when the heal pass cannot
seal it (no intact copy at RF 2 or more; or damage that is not rot, such as a newer frame format or an
I/O error, which the log line names):

1. Stop the node and copy the segment's `.log` file somewhere safe. The frames after the damage are
   still in it.
2. Either truncate the file at the `position` the integrity log line reported, accepting the loss of
   everything from there on and that the offsets past it are issued again to new records, or, with a
   replica elsewhere, remove this node's copy of the segment directory and let the cluster
   re-replicate it.
3. Start the node again.

## Sealing a blocked range

A range takes writes while a majority of its active segment's replicas answer. When fewer are left, a heal pass
seals the segment and a new one opens on other nodes, as long as enough of its replicas answer that at least one of
them holds every acknowledged record (two of three at replication factor 3). Below that the range stays blocked, and
`malachi_blocked_ranges` counts it, until a replica returns or an operator seals it. The one case a heal pass finishes
by itself is a segment whose primary is already fenced and proves that nothing acknowledged is lost.

`GET /api/v1/ranges/blocked` lists those ranges:

- `replicas` says what each one answered. `down` means that this node's membership view does not count its node
  alive, **which is not proof that it stopped**: on the other side of a partition it may still be acknowledging
  writes.
- `state` is `recovering` when enough copies answer again. Nothing is left to do: the next heal pass seals the
  segment.
- `reason` is `no_answer` when the nodes count as alive and still too few replicas answered the last heal pass, as when
  a server hangs. A heal pass asks only about a segment that something else already put in doubt: a dead primary, a
  failed or fenced copy, or too few live replicas. A server that hangs with nothing else wrong is not listed: the
  answer only reads `"complete": false`, and the producers of the ranges it leads fail. A seal of a `no_answer` range is
  refused as `errors.ranges.not_blocked`, because the cluster still counts on those replicas. Restart the nodes whose
  replicas read `unanswered`: that usually unblocks the range. If one does not come back, stop it, and once the
  membership counts it out the seal is taken.
- `accept_offset` is the furthest end a surviving copy holds.
- `acknowledged_loss` is `none` when the segment's primary is alive and is still the process the segment was opened
  with, which its registration names: an acknowledgement always waits for the primary's own disk, so its copy holds
  every acknowledged record. A primary that restarted does not have that proof, and neither has a segment opened before
  the cluster was finalized on machine version 18. In every other case it is `unknown`, and `records` is only a floor,
  taken from the consumer groups that read past the surviving copies.

**Bring a replica back if you can.** One more copy is usually all the cluster needs, and nothing is lost.

When the replicas are gone for good, an administrator can seal the range at `accept_offset`. Producers then move to
a new segment on live nodes, and whatever only the missing replicas held is given up:

1. `POST /api/v1/topics/<topic>/ranges/<range>/seal/dry_run` with `{"offset": <accept_offset>}`. It changes nothing
   and answers the plan. Read `silent_replicas` first: each of those is a node you are declaring dead. If one is
   alive behind a partition, stop it before you go on, or it may acknowledge more writes that the seal discards.
2. `POST /api/v1/topics/<topic>/ranges/<range>/seal` with the same offset and the `expected` member of the answer,
   unchanged. When the plan says `"acknowledged_loss": "unknown"`, add `"accept_unknown_loss": true`. If anything
   moved since the dry run, the answer is a `409` and nothing is done: start again from step 1. The one `409` that does
   not mean that is `errors.ranges.seal_interrupted`, below.

From a node's own shell the same two steps are `mix malachi.range` (see the task's help). It shows the plan, and
seals only when given back the number of records and the code the plan reported. The code changes whenever a copy, a
silent replica or the offset does, so a plan that no longer holds is refused:

```bash
mix malachi.range blocked
mix malachi.range seal orders 0 --offset 5
mix malachi.range seal orders 0 --offset 5 --discard 3 --plan 9f2c41d07ab3 --accept-unknown-loss
```

What the plan says is given up:

- `records` is what is known to be lost: how far past the seal some consumer group had read. With `"gte"` it is a
  floor, since only the missing replicas know the real number.
- `offsets_declared_lost` is the ceiling. The next segment starts past every offset the sealed one could have
  issued, so an offset that was acknowledged once never names another record. Consumers cross the stretch and are
  told of it as lost. The number is always 1099511627776 (2^40), whatever the configuration, and is not a count of
  records.
- `groups_beyond` names consumer groups whose committed position is past even that. A group can commit any offset,
  so this is usually a client's mistake. Each has to be accepted by name in `accept_groups_beyond`.

A missing replica that returns while it is still in the segment's replica set is cut back to the seal by the heal
pass. One that returns after the heal pass replaced it is not cut, but its copy is no longer read.

The seal is refused, with nothing fenced, when:

- the vnode's own Raft group has no majority (`errors.cluster.control_plane_unavailable`). **On three nodes with
  replication factor 3, losing two always ends here**: bring one node back;
- no replica answered with an intact copy (`errors.ranges.no_survivor`). A copy whose files are gone is not one;
- too few nodes are alive to open the next segment (`errors.ranges.insufficient_replicas`), or, with
  `MALACHI_LOG_PLACEMENT_POLICY=hard`, they cover fewer failure domains than `MALACHI_LOG_MIN_DOMAINS`
  (`errors.ranges.insufficient_domains`);
- the topic is under a legal hold (`errors.topics.legal_hold`);
- the cluster is not finalized on machine version 18 (`errors.cluster.upgrade_pending`).

A seal that fails after it fenced a copy leaves the range blocked and listed as `fenced`, and a fenced copy takes no more
writes. The answer is then `errors.ranges.seal_interrupted`, whose `cause` says what stopped it (`copy_changed`,
`segment_changed` or `legal_hold`, which has to be released first), or `errors.cluster.control_plane_unavailable` with
the reason `outcome_unknown` or `no_answer`, when the seal may also have been recorded after all. In every case list the
blocked ranges again. If the range is still there, repeat both steps, or bring a replica back: either finishes it. The
heal pass also finishes it by itself when the fenced copy is a primary that proves nothing acknowledged is lost
(`"acknowledged_loss": "none"`). With replication factor 5 or more, a primary without proof (`unknown`) and a
follower that both survive, a producer that keeps retrying can move the follower between the two steps every time.
Stop that producer first.

The audit log of the node that leads the vnode holds the seal's intent (`range_seal_started`) and outcome
(`range_sealed`), both with the `audit_id` of the request: who, where, what was given up and which replicas were
silent.

Malachi acknowledges a write once a majority of the replicas has it on disk, which is why losing a majority can lose
acknowledged records. NorthGuard's public material describes sealing a segment and moving its producers to a new one,
and an acknowledgement after every replica has synced. The manual seal, the declared stretch and the cut of a
returning copy are this project's own rules.

## Chaos certification

`scripts/docker-chaos-test.sh` runs the certification drill on a local 3-node RF=3 Docker cluster:
synthetic traffic flows while a node is power-pulled (SIGKILL), partitioned off the network, stalled
(SIGSTOP, sockets open but mute), and finally every node is rolling-restarted. Three invariants must
hold or the script exits nonzero:

1. **No acknowledged write is ever lost.** A checker produces sequential values through the whole
   window, retrying through the faults, and records only the confirmed ones; at the end every one of
   them must read back (rf=3 quorum durability).
2. **The cluster reconverges** to 3/3 healthy after every event.
3. **Availability recovers**: errors during an event are expected, and a clean produce+fetch must
   pass once the chaos ends.

Run it before releases or after touching replication, failover, or membership code.

`scripts/docker-storage-chaos.sh` extends the drill to storage faults, injected with the target
node stopped: a follower's segment copy suffers a torn write (cut short with a garbage partial
frame appended: recovery clamps at the last CRC-valid frame and catch-up or the healing pass
repairs the tail), a gross truncation to half, and a sealed-segment directory deleted outright.
The deletion exercises the self-healing **integrity probe**: metadata still says the segment has
all its replicas, so only a physical check (on-disk bytes vs the sealed byte size, run each healing
pass) can spot the silent under-replication and re-backfill the copy. On top of the three
invariants above, the storage run requires **physical reconvergence**: every node's copy of every
chaos-topic segment must be readable and hold the same records, byte for byte over the valid part of
its files, and a sealed segment exactly its sealed length. The files themselves need not match: only
a fenced copy has its preallocated tail trimmed, and each node rolls its internal files at its own
sync points. Corruption in the RF 3 phases always targets follower copies;
corruption of a primary copy is seal-on-failure territory (roadmap). A storage FAILURE is not: when a
write or read fails on a node (a full volume, a failing device), that node stops using the segment's
copy, answers `{:error, {:storage, reason}}` for it, counts it in `malachi_storage_failures_total`, and
the healing pass seals the segment on its other replicas so producers move to a new one. From then on
the failed copy counts as a lost replica: the healing pass backfills a replacement on another broker and
deletes the broken copy (which lets that node use the segment id again), and the scrub skips it meanwhile
instead of refetching it onto the disk that failed. With no spare broker the copy stays, behind the
healthy replicas, and the pass reports the segment as `{:no_spare_broker, copies}`. The drill's
last event fills a node's volume to certify it. In-place corruption that keeps the byte size
(bit rot) and a rotted sparse index are covered too, by the integrity scrub described above. The run
sets `MALACHI_SEGMENT_MAX_BYTES` and `MALACHI_LOG_ROLL_MAX_BYTES` low so segments seal and roll
within the window; both knobs are available to any deployment that wants smaller roll sizes.

A last phase runs a fresh cluster at RF 1. With the node that holds an active segment stopped, it
writes down what that only copy holds, inverts a byte in the middle of its records and starts the node
again. The phase passes when the segment is sealed with the rotted stretch declared lost and a new
segment follows it in its range, produce comes back, the node logged the seal, the copy still serves
every record it held outside the declared stretches with the same value and nothing inside them, and a
full read misses no acknowledged write except those the seal declared lost.

`scripts/docker-retention-chaos.sh` certifies the deletes: a broker killed between the two deletes of an expiry leaves no
directory behind, a delete the control plane refuses costs no record, a consumer group the policy waits for is never
skipped, and expiry racing purges, a time roll and a reshard leaves every listed segment readable. It also runs a node
with a wrong clock, which today makes age retention delete segments of a range out of order: keep the brokers' clocks
synchronized. Run it after touching retention, the orphan sweep, purges or the time roll. See
[Running the chaos drills](running-chaos-drills.md#retention).

`scripts/docker-config-chaos.sh` certifies config deployments, the way this repo deploys them (one
image, config via env): a harmless setting is rolled across the nodes one at a time, requiring the
checker's acks to keep flowing between every step and the new value to be effective on all three
nodes at the end; then a config that fails fast at boot is pushed to a single node, which must
crash-loop and never go healthy while the other two keep serving quorum writes, and rolling the
env back must bring it home to 3/3. The same closing invariants apply: no acknowledged write lost,
full reconvergence, clean produce+fetch after the chaos.

Every drill's closing reconvergence check also compares the control plane across members: every Raft
group must hold the same state on every node at equal applied indexes, since members that diverged
still answer health checks.

`scripts/docker-upgrade-chaos.sh` certifies the procedure in
[Upgrades and the rollback floor](#upgrades-and-the-rollback-floor): a cluster rolled from the release
before this code to this code under the machine version pin, back again, then forward, finalized, with a canary
feature switched on and a rollback that must be refused with exit 78. While that release predates the stream
keys, which no client speaks together with the keys before them, the roll is certified from this code to the
canary build, and the release's data first: written by the release, carried over to this code with the pin
moved to its machine version, and read back whole.

## Retention

Segments are reclaimed by age or total size:

```bash
MALACHI_RETENTION_MAX_AGE_MS=604800000     # 7 days
MALACHI_RETENTION_MAX_BYTES=10737418240    # 10 GiB per range
MALACHI_RETENTION_INTERVAL_MS=60000
```

**Leave a limit unset to disable it.** With both unset, segments are kept forever unless a topic's own
storage policy says otherwise: the sweep runs either way, and with no bound anywhere it expires nothing,
though it still rolls active segments older than `MALACHI_SEGMENT_MAX_AGE_MS` (below). Do
not write `0` meaning "unlimited": `0` is a valid budget of zero bytes, and it expires every sealed
segment it can. A bound must be a whole number from 0 through 2^64 - 1: a negative one, or one past
that, stops the node at boot.

Only **sealed** segments are eligible, so the active segment is never deleted. The byte budget is **per
range**, not per topic or per node. With both limits set a segment goes if either says so.

There is no global record count. Keeping the last N records of a topic is a storage policy's
`retention.max_records`, set per topic ([Per-topic retention](per-topic-retention.md#keeping-the-last-n-records)),
so no environment variable can make every topic start deleting by count.

A segment seals by size (`MALACHI_SEGMENT_MAX_BYTES`) or by age: the sweep also asks for every active
segment older than `MALACHI_SEGMENT_MAX_AGE_MS` (7 days unless set, at least 60000) to be sealed, so a
topic too quiet to fill a segment still expires on time. A record lives at most that plus
`MALACHI_RETENTION_MAX_AGE_MS`, plus up to two `MALACHI_RETENTION_INTERVAL_MS` (the sweep that asks for
the roll and the one that expires it) and the time the fence takes to answer. See [Per-topic retention](per-topic-retention.md#rolling-quiet-topics-by-age)
for the per-topic override and what each roll costs.

These are the cluster's defaults. A topic bound to a storage policy takes the bounds the policy sets and
inherits the rest; see [Per-topic retention](per-topic-retention.md) for `mix malachi.policy`, the wire
keys and the HTTP routes, and `mix malachi.policy get <topic>` to see which value applies and why.

A topic under a [legal hold](legal-hold.md) expires nothing whatever these bounds say, and cannot be deleted
or purged, until the hold is released.

### Retention metrics

Retention is observable from both sides: what the sweep deleted, and which readers were moved past data
that was no longer there.

The sweep (only the node that leads a vnode sweeps it, so read these summed across nodes):

- **`malachi_retention_sweep_duration_seconds`**: a histogram of sweep durations, with the same buckets as
  the flush histogram. Its `_count` is the number of sweeps this node ran. **A `_count` that stops
  advancing on every node means no sweep is running**, the question an operator cannot answer otherwise.
- **`malachi_retention_segments_expired_total{topic}`** and **`malachi_retention_bytes_expired_total{topic}`**:
  what the sweep deleted, except for an expired TTL, which has its own series below.
- **`malachi_retention_expire_failures_total{reply}`**: deletes the control plane refused, by reply:
  `migrating` (the topic was moving between vnodes), `segment_active` (still the write head), `legal_hold`
  (a hold landed after the sweep read the metadata), `last_segment` (an expired-TTL segment that the range still
  needs to know where its offsets go on) or `other` (anything else, a Raft timeout included). A segment the sweep found already gone is neither expired
  again nor a failure.
- **`malachi_retention_held_segments{topic}`** and **`malachi_retention_held_bytes{topic}`**: gauges of what
  a [legal hold](legal-hold.md) kept from the latest completed sweep, per held topic. A topic leaves them at
  the first sweep after its hold is released, and a node that stops leading a vnode stops reporting its
  topics. A sweep skipped because the policies or the metadata could not be read changes nothing, so
  during such an outage the gauges show the last completed sweep.

Messages with a [TTL](per-topic-retention.md#message-ttl):

- **`malachi_ttl_segments_reclaimed_total{topic}`** and **`malachi_ttl_bytes_reclaimed_total{topic}`**: sealed
  segments the sweep removed because every message in them was past its TTL. On a topic where every message has
  one, a counter that stands still while the disk grows usually means segments do not seal: see
  `retention.segment_max_age_ms`.
- **`malachi_ttl_offsets_filtered_total{topic}`**: offsets that reads for consumers passed over because their
  messages had expired and were still stored, counted by the node that served the read. A stretch read again
  counts again, and a segment of a split range's ancestor passed over whole counts in full, whatever share of it
  was the reader's. A steady rate means consumers spend reads on expired data: they run behind the TTL, or
  start over a history that is mostly expired.

How consumers are served:

- **`malachi_consume_pages_total{mode,reason}`**: pages with records. `stored` ones carry batches as they are on
  disk, which costs the node no work per record. `inflated` ones were opened and built record by record, and
  `reason` says why: `record_format` (the segment was written with the batch format off), `ttl` (some record of it
  expires, or the copy cannot tell), `foreign_keys` (history of the range before a split), `boundary` (a purge or the
  end of what is durable falls inside a batch), `lost`, `codec` (the client does not accept the batch's), `budget` (a
  batch larger than the client's `max_bytes`), `rewrite` or `unknown` (the copy's server is of an older release, or
  the batch did not read).
- **`malachi_consume_sealed_reads_total{path}`**: `local` is a read of this node's own copy, made by the
  consumer's connection from the files; `server` is one a replication server answered, on this node or another,
  in the process that also takes the writes. A share of `server` that stays high means the node serving the
  consumers often holds no copy of what they read, or holds copies not sealed on its own disk yet.

Each consume stream keeps at most one sealed segment open, for up to 30 seconds, so a segment that retention removed
can hold its disk space, and still be read by a consumer already inside it, for that long. A purge does not wait for
that: the node that ran it serves nothing below the new start from then on, and every other node from its next metadata
refresh, one second by default ([Purging a topic](purging-a-topic.md)).

The consumer groups a policy lists ([Per-topic retention](per-topic-retention.md#waiting-for-consumer-groups)),
from the latest completed sweep of the same node:

- **`malachi_retention_group_unread_bytes{topic,reader,group}`**: sealed bytes the group has not read. An
  estimate: a segment read in part counts in proportion, and the active segment is not counted.
- **`malachi_retention_group_headroom_seconds{topic,reader,group}`**: how long until the age rule removes the
  oldest of them, `max_pin_age_ms` included when the pin is on. No series while nothing unread can expire
  by age. **Alert on this one for the loss by age**; the node also logs a warning once when less than a
  fifth of the time is left. It does not see `max_pin_bytes` coming: that depends on what producers write
  next, so it can read days and drop to 0 only in a sweep where the cap releases unread data, then rise
  again. With the pin on, alert on the next one as well.
- **`malachi_retention_segments_pinned{topic,reader,group}`** and
  **`malachi_retention_pinned_bytes{topic,reader,group}`**: what the group kept that a rule would have
  removed. A segment two groups keep counts for both, so the sum over groups is not disk. **Alert on the
  bytes as they near `max_pin_bytes` for the loss by size**. The cap is per range and the gauge is the
  topic's, so on a topic with several ranges it crosses early; the node logs a warning once when one range
  is over four fifths of the cap.
- **`malachi_retention_pin_overrides_total{topic,cap}`**: segments released although a listed group had not
  read them, because the pin reached `max_pin_age_ms` (`cap="age"`) or `max_pin_bytes` (`cap="bytes"`).
  Any increase is unread data deleted by the caps the policy set: a segment counts when the control
  plane confirms its delete, not while it refuses it. A delete whose answer was lost, a timeout that committed
  all the same, is not counted here: it is in `malachi_retention_expire_failures_total{reply="other"}`.

The backlog quota (`backlog_max_bytes`), measured by **every** node of the same topics, so take the maximum
across nodes and not the sum:

- **`malachi_backlog_bytes{topic}`** and **`malachi_backlog_limit_bytes{topic}`**: how far behind the
  slowest counted group is, and the quota. Producers are refused while the first is over the second. Both
  come only from topics under a quota.
- **`malachi_backlog_refused_total{topic}`**: appends this node answered `backlog_full`. This one does sum.

```bash
MALACHI_BACKLOG_INTERVAL_MS=5000   # default; how often each node measures
```

A refusal, or its end, trails the groups by up to that interval plus the node's metadata refresh (a second by
default). Nodes do not measure at the same moment, so for that long two of them can answer differently for
the ranges of one topic. A pass costs in proportion to the sealed segments of the topics under a quota; it was
measured with 16,000 of them and one listed group, not beyond.

The readers:

- **`malachi_retention_skips_total{topic,reader,group,origin,span,cause}`**: how many times a reader was
  moved past data no longer served. `cause="expired"` is data retention expired or an operator deleted;
  `cause="purged"` is a stretch below the range's logical start, which an operator's purge removed from
  every reader on purpose (see [Purging a topic](purging-a-topic.md)); `cause="lost"` is a stretch a
  single-copy seal declared lost (see [A segment sealed with lost offsets](#a-segment-sealed-with-lost-offsets)), or
  the rest of a segment of a parent range, read by a range a split or a merge made of it, from a record on that no copy
  that answered could read. A replica on a node that is down or disconnected is not asked, so its copy may hold those
  records whole: the reader is moved past them all the same, and does not come back when the node does;
  `cause="ttl"` is messages the sweep removed after their TTL, which no reader would have been given. Each range
  remembers its latest such stretch: an older one can be reported as `expired`, never the other way around.
  Each distinct skip is counted once, however often a group re-reads it before committing. `reader` says which kind of reader
  it was: `group` names it in `group`, `none` is a fetch outside a group and `other` a group folded by
  the label cap, both with an empty `group`. Nothing reserves a group name, so `reader` is what keeps a
  group that calls itself `__other__` apart from those two buckets. **`origin="cursor"` is the
  one to alert on**: a group that held a position and fell behind retention. `origin="start"` is a
  reader that had no position, a new group or a range's children after a split, which start over the
  range's history; retention reaching them is expected.
- **`malachi_retention_offsets_skipped_total{topic,reader,group,origin,span,cause}`**: how many offsets those skips
  stepped over. `span="exact"` is exact. `span="upper_bound"` is a skip over the ancestor of a split
  range: the count covers the ancestor's whole range, of which this reader would only have received its
  own key slice. `span="unknown"` is an ancestor with nothing left stored whose end this node could not
  recover after a restart, so only the fact of the skip is known and the offsets are 0. It counts
  **offsets, not records lost**.

A suggested alert: `increase(malachi_retention_skips_total{origin="cursor",cause="expired"}[15m]) > 0`,
which names the group that lost data. Without `cause="expired"` it also fires on every purge. The first skip of a reader is also logged, then at most once per reader per
`MALACHI_RETENTION_SKIP_LOG_WINDOW_MS` (10 minutes), with the count of skips held back since the last
line.

`group` is a label a client chooses, so it is capped: past `MALACHI_RETENTION_METRICS_MAX_GROUPS` (1000)
topic and group pairs on a node, new groups are folded into `reader="other"` with no name, and the log
line still names them. The gauges of the groups a policy lists (above) take their names from the same
allowance, first come, so policies that list many groups on many topics leave less of it to the groups
that skip: raise it past the pairs the policies make. The sum over readers per topic stays exact. The
skip reporter's memory is bounded the same way by `MALACHI_RETENTION_SKIP_LEDGER_MAX` (10000 skips
remembered); a forgotten skip read again is counted again.

### The orphan sweep

A replica that does not answer its delete keeps the segment's directory, and no later sweep can ask for
it again: a segment gone from the control plane never comes back. A separate worker per node reclaims
those directories, and other leaks of the same shape (a catch-up that failed after creating the
directory, a copy healing moved elsewhere).

```bash
MALACHI_RETENTION_ORPHAN_SWEEP=delete         # delete | report | off
MALACHI_RETENTION_ORPHAN_SWEEP_INTERVAL_MS=300000
MALACHI_RETENTION_ORPHAN_MIN_AGE_MS=600000
MALACHI_RETENTION_ORPHAN_SIGHTINGS=2
MALACHI_RETENTION_ORPHAN_MAX_PER_PASS=50
MALACHI_RETENTION_ORPHAN_MAX_TRACKED=10000
```

It runs on **every node**, not only the one that sweeps retention: only a node can read its own disk.
A single node is no exception: it runs its control plane as a one-member `ra` cluster and asks it the
same way. Before a directory can go, the sweep asks the metadata vnode that **owns** its segment, routed by the
segment's topic like any other command for it, and read linearizably. It does not use this node's
cached copy of the metadata: that copy is refreshed by a reconcile that can fall behind without failing
(a control plane slow enough that every refresh outlives its tick), and a view that aged in silence is
missing exactly the segments whose replicas have just arrived here. A registration commits on its owner
before any replica creates the directory, so the owner's answer has no lag.

The pass is skipped whole when an owner does not answer, when the topology changed while it asked, when
there is no ring yet, or when the whole question took longer than its deadline (15 seconds by default;
ra follows a leader redirect with a fresh timeout, so the deadline is on the question, not each read).
On a sharded cluster the topology comes from the durable ring store, which a vnode split writes its
pending intent to before it moves anything, so a node whose gossip lags cannot ask only an owner the
topic already left.

A directory whose owner does not list its segment is asked of **every** vnode before it can go, because a
broker routing by a stale ring can write a topic to a vnode that does not own it (see
`docs/ARCHITECTURE.md`, "a vnode refuses the arc it gave away"). So while any vnode is silent, a pass
with a real orphan to decide is skipped, even when the silent vnode owns none of this node's directories.

Some directories are held without counting a sighting: one whose segment id carries no topic (no owner
to ask, held for good), one whose topic a vnode split is moving and that neither the old nor the new
owner lists at the moment each is read, and one a vnode that does not own it still lists. The log names
them when that set changes.

On top of that answer, a directory is removed only after it has been unexplained on `SIGHTINGS`
consecutive passes **and** is older than `MIN_AGE_MS`. Only the `MAX_TRACKED` oldest candidates are
asked about in one pass, which bounds the work on this node and how many owners are asked; each owner
answers with its whole segment map whatever the count. Candidates left out for a later pass are logged
on every pass that leaves some out; a held pass is logged once, when holding starts; directories kept
as undecided are named when that set changes.

**The log data directory belongs to Malachi alone.** Do not nest `MALACHI_RA_DATA_DIR` inside it, and do
not keep backups or hand-made copies there. The sweep only ever considers a directory whose name the
storage layout could have written, so anything else is out of its reach by construction, but that is a
check on the name and not a promise about what may share the directory.

`report` does everything except the removal, which is how to see the list before trusting it on a
cluster for the first time. `off` does not even list. A value that is none of the three **stops the
node at boot** rather than falling back, because the fallback is the mode that deletes and a typo
would have chosen it in silence.

- **`malachi_retention_orphan_directories_left_total{topic}`**: directories an expire left behind
  because the replica did not answer. It moves whether or not the sweep is on.
- **`malachi_retention_orphan_directories_removed_total`**: directories the sweep reclaimed. Read
  against the one above: a gap that keeps growing means the sweep is off, is being held back by a
  guard, or is not keeping up with `MAX_PER_PASS`.

### Deleting a topic

Deleting a topic removes it with its ranges, its segments and the positions of its consumer groups. It cannot be
undone. To empty a topic and keep it, [purge it](purging-a-topic.md) instead.

It takes two requests, both from a console session of an `admin` (an [API token](authentication.md#api-tokens) is read
only and is refused). The dry run shows what would go and changes nothing in the control plane:

```bash
curl -X POST http://localhost:4041/api/v1/topics/orders/delete/dry_run \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" -d '{}'
```

The apply sends back the `expected` member of that answer, unchanged:

```bash
curl -X POST http://localhost:4041/api/v1/topics/orders/delete \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"expected": {"root": 3, "ranges": 4, "segments": 9, "sealed": {"records": 1200, "bytes": 98304}, "groups": {"count": 2, "digest": "..."}}}'
```

**What the numbers mean.** `plan.records` counts the sealed segments and, for each active one, where its furthest copy
ends. It is exact (`"relation": "eq"`) when every replica answered, as of up to a second earlier, and a floor (`"gte"`)
when one did not: `silent_replicas` names it. `plan.bytes` is the size of one copy of the sealed segments, not the disk
the replicas use together, and is a floor while a segment is active. The answer to the apply gives the records as a
floor too when the topic had an active segment, because writes may land up to the delete.

**What the dry run costs.** Each replication server that holds a copy of an active segment is asked where it ends, and
appends nothing while it answers: up to 200 ms and one copy more, for every topic it serves. It takes longest right
after a node restarts. The apply asks again.

**When the apply is refused.**

| Answer | Meaning |
|---|---|
| `409 errors.mutations.state_changed` | The topic is not what the dry run showed. `changes` names each difference. Run the dry run again |
| `404 errors.topics.not_found` | There is no such topic, or it is already gone. After an apply, this same request may have deleted it: the command is sent again when the control-plane member that took it goes down |
| `409 errors.topics.legal_hold` | The topic is under a [legal hold](legal-hold.md) |
| `409 errors.cluster.upgrade_pending` | The topic's control-plane group has not reached version 20: finish the rolling upgrade |
| `503 errors.cluster.control_plane_unavailable` | The topic's group did not answer, or a vnode split is moving it (`migrating`, `split_in_progress`). With the reason `outcome_unknown` the topic may be gone: run the dry run again |

A topic deleted and created again between the two requests is refused with `state_changed`: `root` tells the two apart,
and it is checked in the same command that deletes. A topic with traffic can be refused with `state_changed` again and
again, because each segment that rolls or expires changes `expected`. Stop its producers, then preview and apply.

**The window for writes.** The delete takes effect in the control plane at once. Every other node answers from its
cached view until it next reads the topic's vnode (1 s by default, `views_refresh_ms` in the answer, longer while the
vnode does not answer). Until then it can still accept and acknowledge a write for the deleted topic, and that write
goes with the topic. Active segments are not sealed first. Stop the producers before deleting if an acknowledged write
must not be lost.

**What stays.** Permissions are granted by name, so they outlive the topic and cover one created later under the same
name: `plan.acls_kept` counts those that cover it, by its name or by a prefix, and is `null` when they could not be
read. Revoke them if the name should not be reused.

**Disk space does not come back at once.** The segments leave the control plane, and [the orphan
sweep](#the-orphan-sweep) reclaims their directories on each node: after two passes have seen them, once they are older
than 10 minutes, and up to 50 directories per pass, one pass every 5 minutes. A node that held 1,000 segments of the
topic needs about 1 hour and 45 minutes. Raise `MALACHI_RETENTION_ORPHAN_MAX_PER_PASS` to go faster. The sweep removes
only in its default mode, `delete`: with `report` or `off` the directories stay.

Both requests are in the audit log (`mutation_dry_run`, `mutation_requested`), refusals included, under the `audit_id`
of the answer, and the outcome is `topic_deleted` with the same id.

### Recovering a single node

A single node keeps its metadata in a one-member `ra` cluster, named `malachi_log` unless
`MALACHI_LOG_CLUSTER` says otherwise. `ra` keys that cluster by the node's name: its log lives under
`MALACHI_RA_DATA_DIR/<node name>`, and the member is recorded under that name. So a single node keeps
what it acknowledged across a restart as long as three things survive it: `MALACHI_LOG_DATA_DIR`,
`MALACHI_RA_DATA_DIR`, and the node name. A release names the node after its host, so a container needs a
fixed `--hostname` (or `RELEASE_NODE`); `iex -S mix` without `--name` always runs as `nonode@nohost`.

Before the broker starts, every node checks that its log directory and its control plane describe the
same data, and refuses to start (exit status 78, one `REFUSING TO START` line) in these cases:

- **A log directory of another control plane.** A start records the control plane name in the log
  directory (`malachi.cluster`) once it passes every check, or just before it writes a seed, and
  `MALACHI_LOG_CLUSTER` now names another one. A start refused before its seed is written records
  nothing. One that fails after the seed check passed (the seed write failed, or the membership check
  refused) keeps the name: the seed's vnodes carry it, and a write that timed out may
  have landed. Removing `malachi.cluster` is safe only when that seed is known not to have landed (on
  a cluster, `mix malachi.ring --show` against a running peer says whether a ring is recorded). The
  ring store and the `ra` members are keyed by node name, not by cluster name, so the two control planes
  would mix over the same `ra` directory and the sweep could delete the first one's segments, even on a
  member that holds none of them. Adoption does not apply. Set `MALACHI_LOG_CLUSTER` back, or form the
  new cluster with another `MALACHI_LOG_DATA_DIR` and another `MALACHI_RA_DATA_DIR`. A directory written
  before the marker existed gets one on its next start that passes, so a rename made at the same time
  as that upgrade is not caught by this check (the other checks still apply).
- **Segments nobody knows.** The log directory already holds segment directories, and the control plane
  that would describe them is about to be formed instead of resumed: the ring store was never started
  on this node (sharded or not), or the unsharded metadata member of `MALACHI_LOG_CLUSTER` was never
  started here, or a sharded ring is about to be seeded (every vnode formed now, knowing none of them),
  or, on a sharded node configured alone, one of its vnodes was never started here. A
  cluster is not held to the vnode check: a vnode with other replicas keeps its history on them, and a
  rebalance moves vnodes off a node without republishing the ring. A vnode whose only replica is this
  node (`MALACHI_LOG_VNODE_REPLICATION_FACTOR=1` on a cluster) has no such protection. The ring store is
  checked before the boot starts it and the seed before it is written, so those refusals leave nothing
  behind; the vnode and member checks run after the ring store is resumed or seeded. The ring store is
  one per `ra` directory and node name, whatever the cluster is called, so a new `MALACHI_LOG_CLUSTER`
  needs a new `MALACHI_RA_DATA_DIR` as well. A control plane formed now would be empty, the orphan sweep would delete every one of
  those directories, and a topic created again under an old name would read the old bytes as its own.
  The causes are a changed node name, a lost `ra` directory, a renamed `MALACHI_LOG_CLUSTER` over a
  directory with no marker yet, or
  segments written by a release that kept a single node's metadata in memory (those are unreachable:
  the metadata that described them is gone). Bring back the node name, the `ra` directory or the cluster
  name. If the directories are not wanted, set `MALACHI_ADOPT_ORPHANED_LOG_DIR=true`: the node starts,
  logs the names it adopted, and the orphan sweep removes them on its usual schedule. A cluster member is
  refused too, since it would come back as a voter with no history; when its peers still hold the
  control plane (only its own `ra` directory was lost), adopting is the normal way back: the sweep asks
  the owners and removes only what none of them lists. A node that joins for the first time has nothing
  on disk to refuse.
- **A cluster told it is a single node.** The control plane on this node records other members, and
  `MALACHI_LOG_NODES` now lists this node alone. Shrinking a cluster to one node in place is not
  supported: this node would come back with groups that reach no quorum without the others. Put the
  other nodes back into `MALACHI_LOG_NODES`; for a single node, form a new control plane under another
  `MALACHI_LOG_CLUSTER`, another `MALACHI_LOG_DATA_DIR` and another `MALACHI_RA_DATA_DIR`, and move the
  data with a client. Dropping one node from a list of several is not this case, and is not refused.
- **Two control planes formed apart.** The control plane on this node records this node alone,
  `MALACHI_LOG_NODES` lists peers, and a peer runs a control plane under the same names that does not
  count this node: each was formed on its own, as a single node or as a cluster of its own. Growing one
  over the other would delete one side's replicas, so both sides refuse, each naming the other. Wipe
  `MALACHI_LOG_DATA_DIR` and `MALACHI_RA_DATA_DIR` on the nodes that should join the other's cluster,
  and start them again. A peer that does not answer is not counted against this node, since the single
  node of a growth must be able to start before its new peers do.
- **A switch to sharding.** The control plane already ran unsharded on this node, and
  `MALACHI_LOG_VNODES` now asks for vnodes. Converting it in place is not supported: the sharded ring
  would outrank the environment from then on and the topics' current metadata would never be read again,
  so the orphan sweep would delete their segments. The node refuses before it writes the sharded ring,
  so removing `MALACHI_LOG_VNODES` starts it unsharded again. To shard, form a new cluster under another
  `MALACHI_LOG_CLUSTER` with another `MALACHI_LOG_DATA_DIR` and another `MALACHI_RA_DATA_DIR` (there is
  one ring store per `ra` directory and node name, whatever the cluster is called), and move the data
  with a client.
- **A sharded ring over an unsharded control plane.** The control plane ran unsharded on this node,
  and a sharded ring is already recorded for it: written by a peer that never ran unsharded (one listed
  but never started), by an earlier release, which converted a control plane in place when
  `MALACHI_LOG_VNODES` was set, or by an earlier release on this node under another
  `MALACHI_LOG_CLUSTER` over the same `ra` directory. That ring outranks any setting, so the node refuses on every start and
  there is no way back in place. A cluster converted that way by an earlier release has to be formed
  again under another `MALACHI_LOG_CLUSTER`, `MALACHI_LOG_DATA_DIR` and `MALACHI_RA_DATA_DIR`; its
  unsharded topics were most likely swept already, and keeping the old directories until the data is
  no longer wanted costs nothing.
- **A membership that cannot be read.** The same check needs the ring store member's recorded
  membership, and the member did not report it within `MALACHI_LOG_RING_BOOT_TIMEOUT_MS` (a long log replay, or a member that
  cannot come back). A check that cannot be made does not read as passed. Look at the node's `ra` log, or
  raise the timeout.

`MALACHI_DATA_SHARDS` above 1 with no `MALACHI_LOG_CLUSTER` is a throughput measurement mode, not a
deployment: each shard keeps its metadata in memory, nothing written survives a restart, and it runs no
orphan sweep. The node logs a warning saying so at boot.

### The first formation of a cluster

Start every node of a new cluster with the same `MALACHI_LOG_NODES`, in any order or all together. **One node
forms every control-plane store**: the one whose name sorts first in the list. It creates a member on each
node and asks for an election; the others wait for it (`this node waits for ..., the first node of the
configured list, to form the control-plane store ...`). It forms a store only when every configured node
answered, none already runs the store, and all of them were given the same list, whatever its order. So:

- **a node that does not answer holds the formation.** Nobody else takes over from the first node either: a
  node that cannot see it cannot tell whether it already formed something. Start the missing node;
- **a list that differs from the first node's holds it too**, and the first node logs both lists, its own and
  the other node's. Compare them: the wrong one may be either. Correct `MALACHI_LOG_NODES` where it is wrong and
  restart that node. Another line names a node that could not be asked, such as one on a release that does not
  answer this question: a new cluster is formed on one release;
- **a node that lists only itself, or has no `MALACHI_LOG_NODES`, is not detected.** It asks nobody: it forms
  every store alone and serves as a cluster of one. The others then log that they wait to be admitted by it, and
  nothing about lists. When a new node waits for an admission that does not come, check that node's list;
- **if the first node goes down when only some stores are formed**, the others wait for it, and a node that was
  already past the first stores stops after `MALACHI_LOG_RING_BOOT_TIMEOUT_MS` (60 seconds by default) and
  has to be started again, which a supervisor does until the first node is back.

A formation can be cut short by a node going down in the middle, which leaves a store with members and no
leader. While the stores form, the first node looks at each of them every five seconds and **completes** such a
group: it creates the members that lack and asks for the election (`the first formation of the control-plane
store ... had stopped halfway, with nothing written to it: it was completed`). It does that only with proof that
the store never held anything: every configured node answered, the log of every member was read whole and holds
no command, and no node holds segment directories. A store that owns no segments (users, lockouts, ACLs, storage
policies, cluster flags) and has a member on every node lacks only the election, so it gets one even when there
are segments. It never deletes a member. Once every store has a leader this stops for good, until the node's
next start. When a store stays without a leader and it cannot act, it says why, once:

| log line | what it means | what to do |
|---|---|---|
| `... has no quorum and holds data on ...` | a member holds commands, and its group lacks the members that would give it a quorum | Bring back the nodes the line says it needs, with their `MALACHI_RA_DATA_DIR`. If they are not in `MALACHI_LOG_NODES`, the list changed: put them back in it on every node. If those directories are lost for good, what the member holds cannot be served again by this cluster: form a new one under another `MALACHI_LOG_CLUSTER`, `MALACHI_LOG_DATA_DIR` and `MALACHI_RA_DATA_DIR`, and keep the old directories |
| `... never elected a leader ..., but ... hold segment directories` | the store is empty and the cluster holds records; the line names the nodes that hold them | **Do not delete the segments.** See below the table |
| `... because these nodes do not answer` | the nodes named are down, unreachable, or on a release without this check | Start them, or finish the upgrade |
| `... do not vote yet` | the members named were still being added to a group that has no leader among the configured nodes | Bring back the nodes that ran the store, with their `MALACHI_RA_DATA_DIR` |
| `... could not be read` | a member or a data directory did not answer or failed to be read | The reason names the node. `:enoent` on a member that is registered means its directory is gone: on a cluster that never served, stop that node, empty its `MALACHI_RA_DATA_DIR` and start it again |
| `... its members count other nodes than the configured ones` | the store was formed over another list | Give every node the list the store was formed with |

When the line about segment directories appears, what it means depends on the store it names:

- **users, lockouts, ACLs, storage policies or cluster flags** (`Malachi.LogUsers`, `Malachi.LogLockouts`,
  `Malachi.LogAcls`, `Malachi.LogPolicies`, `Malachi.LogClusterFlags`): that store never worked, and the records
  do not depend on it: the segments are live data. A node that has a member of the store goes on serving without
  it; one that has none (the line names them after `none on`) waits to be added, and nothing adds it by itself.
  Keep every directory as it is and open an issue with the line;
- **the lease** (`Malachi.LogLease`, only on a cluster with sharded metadata): it holds only which node leads the
  rebalancing, so the segments are live data and the cluster serves without it. What does not run until it has a
  leader is the rebalancing, the splits and the repair of the metadata shards' members. Keep every directory as it
  is and open an issue with the line;
- **the ring (`Malachi.LogRing`) or the metadata (the name in `MALACHI_LOG_CLUSTER`)**: the control plane that
  knew these segments is not the one starting. Look for the `ra` directory or the node name that changed, and
  bring it back. If it is lost for good, form a new cluster under another `MALACHI_LOG_CLUSTER`,
  `MALACHI_LOG_DATA_DIR` and `MALACHI_RA_DATA_DIR`, and keep the old directories.

On its first start, a node whose member of a store never heard from a leader does not serve yet (`this node's member
of the control-plane store ... never received anything from a leader`). A node that has served before is not held
for the users, the lockouts, the ACLs, the storage policies or the cluster flags. The broker waits for the
metadata's leader for up to `MALACHI_LOG_RING_BOOT_TIMEOUT_MS`, then stops naming the store and the reason. On Kubernetes, a
liveness probe that gives up sooner restarts the pod before that line is logged; read the previous container's
log (`kubectl logs --previous`), where the waiting lines are.

Two limits:

- if every node that held a store's data lost its disk, and the only member left never received any of it, the
  group is completed empty: no node that was asked holds anything to protect. Segments on any node prevent it,
  except for a store that owns none and has a member on every node. `MALACHI_ADOPT_ORPHANED_LOG_DIR=true` does not lift
  that: it adopts the directory for the boot's own checks, not for this one;
- the vnodes of a sharded control plane are not covered. One whose formation, at first boot or in a split, was
  cut short can stay without a leader, and the lease holder logs that it is registered and not formed.

### Growing a single node into a cluster

A single node grows into a cluster in place: no migration, no new cluster name, no client moving the
data. Every node runs this release or a later one before the growth starts.

1. Start the new nodes with the full list in `MALACHI_LOG_NODES` (the single node and every new one) and
   the same `MALACHI_LOG_CLUSTER`, over empty `MALACHI_LOG_DATA_DIR` and `MALACHI_RA_DATA_DIR`. They ask
   every configured node whether it runs the control plane, find the single node does, and wait to be
   added (`this node waits to be admitted into the control-plane store ...`, once per store). A waiting
   node serves no client: no broker, no client listener, no dashboard, no console, so its health check
   fails and a load balancer leaves it out. It does gossip and run its replication server, advertised as
   neither serving nor taking replicas.
2. Restart the single node with the same list. On its next reconcile pass, at once when a waiting node
   asks for it and otherwise within 30 seconds, the leader of every control-plane store (the users, the
   lockouts, the ACLs, the storage policies, the cluster flags, the ring, and the metadata, or the
   rebalancing lease of a sharded control plane) adds each new node as a non-voting member, which raises
   no quorum, and promotes it once it has caught up (`node ... admitted into the control-plane store
   ...`). Once a new node holds a member of the ring and of the metadata (or the lease), the stores a
   segment directory belongs to, it takes replicas (`This node is now advertised as target`): the other
   brokers place new segments' followers on it and the heal starts copying the sealed segments to it,
   before it serves. A new node starts serving once it is a voter in every store (`this node is a member
   of every control-plane store and starts serving`, then `advertised as serving`). Until then it never
   leads a new segment, the broker producers are sent to, and the cluster state clients route by leaves
   it out.

The order can be reversed: the single node restarted with the list first starts and serves at once,
alone, and adds each new node when it comes up. A new node is admitted only if it is in the admitting
node's own `MALACHI_LOG_NODES` and advertises the capability of every cluster flag switched on (an older
release cannot be asked and is not admitted; the refusal is logged once per store, node and reason). A
new node that finds the single node's stores under the same names never forms its own over them, and a
new node that does not hear from some configured node does not form anything either: silence never
forms, since the node that did not answer may be the one holding the control plane. The cost is that
[the first formation of a brand new cluster](#the-first-formation-of-a-cluster) needs every configured node up.

A restart in the middle is safe, on any node: the single node resumes as it always does, a new node not
yet added waits again, and one added as a non-voter is reused rather than added a second time. A
new node whose `ra` directory was lost after it was added is still counted by the stores: it is
repaired by a member (demoted and added again under a new identity), never started empty as a voter.

What to watch: the log lines above, `:ra.members/1` of each store on any node, and the replication
factor coming back (the console's topics view marks a segment under-replicated until it has its copies).

- **While two of three are voters.** Between the first new node's promotion and the second's, each store
  has two voters: losing either of them stalls the control plane until it returns. Nothing is lost, and
  writes resume once it is back. Start the new nodes together, and promptly.
- **The replica floor.** Once three nodes are configured, a new segment needs two live brokers
  (`Malachi.Broker.replica_floor/1`), so the single node alone stops opening segments until a new node
  serves. Restart the single node last, or start the new nodes promptly after it.
- **The replication factor.** A single node holds one copy of each segment. Once the new nodes serve,
  new segments are placed on them at once, and the heal pass copies every sealed segment until it has
  `MALACHI_LOG_REPLICATION_FACTOR` copies (three by default), the fewest live copies first, at most
  `MALACHI_HEAL_MAX_SEGMENTS_PER_PASS` segments (default 128) and `MALACHI_HEAL_PASS_BUDGET_MS`
  milliseconds (default 4000) per pass, a pass every 5 seconds. This is not a rebalance: no segment
  moves off the single node. The grow drill (`scripts/docker-grow-chaos.sh`) records how long the copies
  took on its data.
- **A replication factor of 1.** A single node run with `MALACHI_LOG_REPLICATION_FACTOR=1` for group
  commit keeps one copy of each segment after the growth too, and the boot warns about it. To get
  replicas, set `MALACHI_LOG_REPLICATION_FACTOR=3` on every node in a rolling restart, and either
  `MALACHI_GROUP_COMMIT=false` or `MALACHI_REPLICATION_GROUP_COMMIT=true` (group commit at the broker
  level applies only with a factor of 1).
- **A sharded single node.** The static stores, the rebalancing lease among them, grow as above. Each
  vnode's own replicas grow through the rebalance, manual by default, or on its own with
  `MALACHI_AUTO_REBALANCE=true` (see [Rebalancing](clustering-and-resharding.md#rebalancing)).
- **Shrinking back** to one node is not supported, and refuses at boot (see "A cluster told it is a
  single node" above).

### When a topic's policy cannot be read

Retention resolves a topic's policy against the cluster's policy store on every sweep. Two cases stop
it expiring, both on purpose, because expiring under the cluster-wide limits instead would delete
exactly the data a more permissive policy exists to keep, on every replica, with no way back.

- **The store did not answer.** The whole sweep is skipped and one line says so. Nothing else is
  needed to notice: `malachi_retention_sweep_duration_seconds`'s `_count` stops advancing, which is
  the signal this guide already tells you to alert on.
- **The topic points at a policy name the store does not define**, because it was deleted with
  `--force` or a bind raced a delete (both refused without it). That topic expires nothing, and
  **`malachi_retention_unresolved_policy_sweeps_total{topic}`** names it on every sweep.

The second case holds disk until someone fixes the binding. Bound how much with:

```bash
MALACHI_RETENTION_UNRESOLVED_POLICY_MAX_AGE_MS=604800000   # 7 days; unset means keep everything
```

Unset by default on purpose: that bound is a retention decision, and the only person who can make it
is the one who wrote the policy the binding points at.

This name is reserved for later retention work and not emitted yet: `malachi_segment_rolls_total{reason}`
(time-based rolls).

## TLS

```bash
MALACHI_ENABLE_TLS=true
MALACHI_REQUIRE_TLS=true
MALACHI_TLS_CERTFILE=/etc/malachi/server.pem
MALACHI_TLS_KEYFILE=/etc/malachi/server-key.pem
MALACHI_TLS_CACERTFILE=/etc/malachi/ca.pem
MALACHI_TLS_VERIFY=verify_peer
MALACHI_TLS_VERSIONS=tlsv1.3,tlsv1.2
```

`MALACHI_ENABLE_TLS` offers TLS; `MALACHI_REQUIRE_TLS` refuses plaintext.

**In production both are on unless you turn them off.** `REQUIRE_TLS` defaults to true under
`MIX_ENV=prod`, and `ENABLE_TLS` simply follows it. So the risk here is not forgetting to enable TLS, it
is the opposite: setting `MALACHI_REQUIRE_TLS=false` to get past a certificate problem and leaving it
that way, which disables both at once. Outside production both default to off.

Invalid TLS configuration **raises at boot** in production rather than starting insecurely; in dev and
test it only warns.

## Upgrades and the rollback floor

An upgrade has two floors, and a rollback has to clear both: the **on-disk format** below, and the
**control-plane machine version** further down. They move independently, so check them separately
before rolling a release back.

Every node with peers needs `MALACHI_ADVERTISED_HOST` set before it starts: without it the node exits 78,
so set it on every node before rolling any of them.

**Consumers of 0.30.0 are not consumers of the releases before it.** `open_consume` and `fetch_range` changed their page
and their keys (39 and 40; 29 and 31 are retired). A client of an older release is answered `unknown_api_key` by a node of
0.30.0, and a client of 0.30.0 by an older node, so while an upgrade rolls each consumer reads only from the nodes of its
own release. Producers and groups are not affected, and no position changes meaning: update the consumers with the
cluster, and they go on from their checkpoints. Plan for consumption to pause, and size
[retention](#retention) so that what waits is not deleted meanwhile.

### The on-disk format

The root of the log data directory (`MALACHI_LOG_DATA_DIR`) holds a small text file, `malachi.format`:

```
format=1
written_by=0.12.0
requires=0.12.0
```

`format` is the on-disk format the directory holds, `written_by` the release that wrote the file, and
`requires` the oldest release that can read that format. With several data-plane shards, the one file at
the root covers every `shard_<n>` subdirectory.

**The rule: a release starts on a data directory only when `format` is at or below the highest format it
understands.** Otherwise it refuses to start before opening anything, because an older release does not
know a newer frame, would read it as damage, and could write over records that were acknowledged.

What that means for a rollback:

- A directory without the file (a fresh node, or one last written by a release older than 0.12.0) gets
  one at baseline format 1 on the first start. Starting a newer release does **not** raise it, whatever
  format that release can read.
- The format rises only when a format-changing feature is switched on for the cluster. Until then this file
  refuses no release from 0.12.0 on. The [control-plane machine version](#the-control-plane-machine-version) has a
  floor of its own, which may be higher.
- After a format-changing feature is switched on, the floor is the release named in `requires`. Rolling
  back below it is refused.
- **Nothing lowers it again**, neither pausing the feature nor retention deleting every segment it wrote.
- **Never roll back below 0.12.0 once any format above 1 exists.** Releases before 0.12.0 do not read the
  file at all, so nothing stops them from opening newer data, and that is exactly the overwrite this file
  exists to prevent.
- **Do not delete or edit the file to get a node to start.** It is the only thing between an older
  release and data it cannot read.

| `format` | `requires` | raised by |
|---|---|---|
| 1 | 0.12.0 | the first start |
| 2 | 0.26.0 | the first batch segment a node writes, when nothing raised the format before it |
| 3 | 0.30.0 | the `batch_format` cluster flag, on each node as it adopts it. The layout is that of 2: what it adds is the floor, because the releases from 0.26.0 to 0.29.3 read the segments but not the control plane's log once the flag is in it |

A refused start exits with status **78** and logs one line that begins with `REFUSING TO START (exit 78):`
and names the directory, both format levels and the release to start instead. The same line is printed
on stderr, so it reaches container logs even when the logger has not flushed. The same status covers a
marker that cannot be parsed (restore it from a backup or another node) and one that cannot be read or
written (fix the volume or its permissions), a node whose build cannot honour a cluster flag that is
already on (see [Cluster flags](#cluster-flags)), and a node with peers that has no address to advertise
to clients, or a loopback or unspecified one (set `MALACHI_ADVERTISED_HOST`, see [Ports](#ports)).

A service manager that restarts on failure will restart a refused node again and again. Tell it not to:

- **systemd:** `RestartPreventExitStatus=78`.
- **Docker Compose:** `restart: on-failure` restarts on any non-zero status, so bound it
  (`restart: on-failure:5`) and alert on exit code 78 (`docker inspect -f '{{.State.ExitCode}}'`).
- **Kubernetes:** the pod goes to `CrashLoopBackOff`; the last terminated state shows exit code 78 and
  the log line above.

### The control-plane machine version

The control plane (topic metadata, the lease, the ring, users, lockouts, ACLs, cluster flags and storage
policies) lives in Raft groups whose state machines carry a version. A group moves to a new version only
once **every** member runs code that supports it, and a command a release introduces is refused, the same
way on every member, until then. So a cluster in the middle of a rolling upgrade cannot end up with
members that disagree about its state.

The version switch happens on its own when the last node has been upgraded. From that moment, a node started
on the previous build stops applying the control-plane log instead of diverging from it: it stays up, but it
falls behind, and it logs `stopped applying entries` and emits the `[:malachi, :ra, :machine_version]`
telemetry event with `stuck: true` until it is upgraded again. That is this floor: it moves with the
machine version, not with the on-disk format above.

To keep rolling back possible until you are satisfied with a release, hold the version with a pin:

1. Set `MALACHI_RA_MACHINE_VERSION` on every node to the version the cluster runs now, and roll the new build
   out node by node. The group stays at the pinned version, and any node can go back to the previous build.
2. When the release is proven, **finalize**: remove `MALACHI_RA_MACHINE_VERSION` and restart the nodes one at
   a time. The groups switch to the new version once the last node is back, and the rollback floor moves up.

The first release that versions these machines is version 1, and every earlier build counts as version 0.

Version **2** adds the cluster flag store's `enable_flag` command. Version **3** adds the storage policy
store's `define_policy` and `delete_policy`. Version **4** adds the metadata command that binds a topic to
a storage policy (`bind_topic_policy`), so `mix malachi.policy bind` is refused, with a message saying to
finish the rolling upgrade, until every node runs a release with version 4 and the pin is lifted. Version
**5** adds the console roles to the user store (`set_role`, creating a user with a role, and importing users
with roles): until the cluster reaches 5, assigning a role is refused on every surface, as HTTP 409
`errors.cluster.upgrade_pending` over HTTP and as the same "finish the rolling
upgrade" message over the wire and in `mix malachi.user`. A default user that carries a role is not created,
while creating a user without one keeps working. `node scripts/user.js create --role` creates the user and
then sets the role in a second request, so on such a cluster it leaves the user created without a role. Finalizing it gives up rolling back below the release that
introduced the roles. Version **9** adds the manual purge (`set_range_starts`, [Purging a topic](purging-a-topic.md)):
until the cluster reaches 9, `mix malachi.purge` and api key 35 are refused with the same "finish the rolling
upgrade" message (a wire client whose api key 35 request is from the other side of the data subject request
fields gets `malformed_request` instead, see [Purging a topic](purging-a-topic.md#upgrades)), and a vnode split
cannot move a purged topic to a vnode below 9. Version **11** adds the legal hold
(`set_topic_hold`, [Legal hold](legal-hold.md)): until the cluster reaches 11, `mix malachi.hold` and api keys
36 and 37 are refused the same way, and a vnode split cannot move a held topic to a vnode below 11. Version
**13** adds the arc a vnode cedes in a split (`cede_arc`): until the cluster reaches 13 a split still completes,
with a warning in the log, but a position commit or a new topic sent by a node that does not have the new ring
yet may be acknowledged and lost, so finalize the upgrade before resharding. Version **16** adds the
[API tokens](authentication.md#api-tokens) to the user store (`put_api_token`, `revoke_api_token`): until the
cluster reaches 16, creating one is refused the same way, so a compose stack being upgraded runs
`deploy/prometheus/create-token.sh` after the last node, and finalizing it gives up rolling back below the release
that introduced them. Version **19** adds what the `batch_format` flag needs (switching a flag on or pausing it only
from the state the operator saw): until every control-plane group reaches 19, switching that flag on is refused with
the same "finish the rolling upgrade" message. Version **20** adds the delete of a topic only while it is the one the
operator saw (`retire_topic` with the root range): until a topic's group reaches 20, [deleting it](#deleting-a-topic)
and its dry run are refused as HTTP 409 `errors.cluster.upgrade_pending`. Version **21** adds what a seal records of
[message TTLs](per-topic-retention.md#message-ttl), the delete of a segment for that reason, and the policy field
`default_ttl_ms`: until the cluster reaches 21, setting the field is refused the same way, while a
`malachi-ttl-ms` header is honoured by each upgraded node, and segments go on sealing without the expiry, so those wait
for the other retention rules. Each time, the machines
that gained nothing move with it at no cost, and a member on the older build refuses the new command until
the whole group has moved.

The same rule applies at every step: to keep a rollback to the previous build possible while you roll
out, upgrade with `MALACHI_RA_MACHINE_VERSION` set to the version the cluster runs now, and finalize
afterwards.

A malformed value (anything but a non-negative integer) stops the node at boot. Silently dropping the pin would
finalize the upgrade, so it is treated as an error. A pin above the version a build implements has no effect.

### Cluster flags

Finishing a rolling upgrade and committing to a new behaviour are two different moments. A **cluster
flag** is the second one: an operator switches a feature on, once, for the whole cluster, after every
node runs a build that can handle it. Until a flag is on, every node keeps to the old behaviour and a
rollback stays free.

```
mix malachi.flag --list
mix malachi.flag enable <flag>
mix malachi.flag enable <flag> --accept-floor <release>
mix malachi.flag pause <flag>
```

`--list` prints the state of each flag (`off`, `on` or `paused`), the rollback floor, and how many segments each storage
format has. The floor is the oldest release that the on-disk format and the finalized machine version allow. It does not
count the flags: a release that does not support a flag that is on refuses to run, even when it is at or above the floor.
With `verbatim_replication` or `batch_format` on, that rules out every release before 0.30.0.

The console API serves the same: `GET /api/v1/flags` for a `viewer`, and `POST /api/v1/flags/<flag>/enable` and
`/pause`, each with a `/dry_run`, for an `admin`. Every change is written to the audit log before it is made, whichever
way it comes, and one that cannot be audited is refused.

The commands run against a **running** node over Erlang distribution, the same way `mix malachi.ring` and
`mix malachi.reshard` do (`--node`, `--cookie`).

Each node advertises the set of flags its build can honour, through the same SWIM gossip that carries
liveness. Switching a flag on is **refused** unless every node listed in `MALACHI_LOG_NODES` is alive and
advertises that flag, and the refusal names the ones that are not:

```
these nodes are not alive or do not support that flag: malachi@node3. Upgrade them, or take them
out of MALACHI_LOG_NODES, then run this again
```

A node that is down counts as not supporting it. Upgrade it, or take it out of `MALACHI_LOG_NODES` on
every node, before switching the flag on.

The flags this build knows:

| flag | switches on |
|---|---|
| `batch_format` | new segments are written in batches, one frame and one CRC per batch instead of per record, and every copy of them is replicated as frames. It can be paused, and it ends rollback below 0.30.0: see [The batch storage format](#the-batch-storage-format). Off until you switch it on |
| `producer_streams` | nothing: retired. It switched on the routing, stream and group keys (`Malachi.Wire` 25 to 34) in the releases before they were always served. This build serves them whether it is on or not, and still advertises it, so a cluster that switched it on keeps booting this build. The group keys answer `unsupported` until the control plane reaches machine version 8, which removing `MALACHI_RA_MACHINE_VERSION` finalizes |
| `verbatim_replication` | replicas take the primary's own frames: a push, a catch-up, a healing copy and a scrub repair carry the bytes the source has on disk instead of records each replica encodes again (see [Records or frames](../ARCHITECTURE.md#records-or-frames)). It decides for record segments: batch segments always replicate as frames. Off until you switch it on |

Before switching `verbatim_replication` or `batch_format` on, **list every broker in `MALACHI_LOG_NODES`.** The check
above covers the nodes listed there, while segments are placed on every broker that is alive. A broker of an older
release that is not listed would drop the pushes of frames, so nothing is acknowledged on its behalf: a segment it
follows has one acknowledging replica fewer until it is upgraded. A segment left without a majority (one such follower at
replication factor 2, two at 3) answers `no_quorum` to every produce. The same goes for a broker added later: give it
this cluster's release, and list it.

Before switching `verbatim_replication` on:

- **Finish the upgrade and decide you are keeping it.** A release that predates the flag does not advertise it, so
  once it is on no such release can serve in this cluster: a node put back on one exits with status 78. Until then a
  rollback is unaffected.
- **Expect up to half a minute of both shapes.** Each node learns of the flag on its own next refresh. Nothing has
  to be stopped or drained, since every node that advertises the flag takes both.

A follower that logs `frames <first>..<last> of <segment> refused` was sent bytes that do not verify. It wrote none of them and
copies the range again. The source verifies what it reads from disk before sending it, so a line that keeps coming
back means the bytes changed afterwards, on the path between the two nodes or in the memory of one of them. A frame
damaged on the source's disk shows as `catch-up for <segment> ... failed`, with `:damaged` or `:offset_gap` in the
reason.

Two things follow from a flag being permanent:

- **There is no command to switch one off.** Once a feature is on, peers and stored data may already be
  in the new shape, and going back is a migration, not a toggle. Decide before you enable, not after.
  `batch_format` can be **paused**, which stops new segments from using it. It is still on, for everything else said
  here.
- **A node that cannot honour an enabled flag refuses to start**, with exit status 78 and a line naming
  the flag and what the build advertises. In practice that means a node brought back on a build from
  before the feature: upgrade it rather than trying to start it again.

### The batch storage format

A segment holds its records in one of two formats, fixed when it is opened: `record`, one frame per record, or `batch`,
one frame per batch (see [the architecture guide](../ARCHITECTURE.md#records-or-frames)). A cluster writes `record`
until you switch `batch_format` on. Both are read at all times, so nothing is converted and nothing has to be drained.

1. **Finish the rolling upgrade.** Every broker runs 0.30.0 or later and is listed in `MALACHI_LOG_NODES`, and
   `MALACHI_RA_MACHINE_VERSION` is gone from all of them. Finalizing is already what ends a rollback below this release;
   while the pin is there, or a node is behind, the flag is refused.
2. **Read what it costs.** `mix malachi.flag enable batch_format` prints it and changes nothing:

   ```
   Switching batch_format on makes release 0.30.0 this cluster's rollback floor, for good.
   Finalizing the machine version of this release already ended rollback below it. Switching the
   flag on also records the floor on disk, on each node as it adopts the flag (within about 30
   seconds on a running node). From then on, releases 0.12.0 and later that are older than 0.30.0
   refuse that data directory at boot. Releases before 0.12.0 do not check it and must not be
   started on it.
   Pausing the flag only stops new batch segments. It does not lower the floor, and neither does
   retention removing the batch segments already written.
   Existing segments keep their format; each range changes when its next segment opens.
   Batches are stored uncompressed. A batch holding a single record takes about 45 more bytes on
   disk than a record frame (about 15% for a 256 byte value).
   ```

   Throughput and latency are not a reason to wait or to hurry at small batches: with 1 and with 10 records per
   request, on one node, no difference between the formats was measured beyond the spread of the runs
   (`batch_format_ab.sh` in `benchmark/README.md`).

3. **Accept the floor:** `mix malachi.flag enable batch_format --accept-floor 0.30.0`. Over the API the body carries
   `"accept_floor": "0.30.0"` and the state you saw, `"expected": {"state": "off"}`.
4. **Watch it arrive.** The node that took the command acts on it at once, and the answer says so (`adopted`, or `pending`
   when it could not yet). The others follow within about 30 seconds. The batch count of `mix malachi.flag --list` and
   `malachi_segments{format="batch"}` grow as segments roll. An idle range keeps its record segment until that one
   seals, by size or by age.

What can answer instead of a change:

| Answer | HTTP | Why, and what to do |
|---|---|---|
| nodes are not alive or do not support the flag | 409 `errors.flags.unsupported_nodes` | the nodes it names, which includes one that did not answer or runs no flag store. Bring them back, upgrade them, or take them out of `MALACHI_LOG_NODES` |
| finish the rolling upgrade | 409 `errors.cluster.upgrade_pending` | a control-plane group is below machine version 19. Remove the pin and restart node by node |
| the flag store did not answer, or a metadata group has no running member | 503 `errors.cluster.control_plane_unavailable` | bring a quorum of nodes back. When the answer says the change was not confirmed, it may have been recorded: look at the flag before repeating the command |
| the floor was not accepted | 409 `errors.flags.floor_not_accepted` | the accepted release is missing or is not the floor. The answer names it |
| the flag is no longer in the state you saw | 409 `errors.mutations.state_changed` | someone else changed it. Look again before repeating the command |
| the change cannot be audited | 503 `errors.mutations.audit_unavailable` | the audit file cannot be written. Fix it (`MALACHI_AUDIT_LOG_FILE`) |
| the server failed while it checked what changed | 500 `errors.http.internal` | nothing was applied. The node's log has the error, with the `audit_id` of the answer |

A metadata group that is behind, such as one a split has just created, gets record segments until it catches up, and no
produce stops for it.

**A node that cannot write its own `malachi.format`** (a data directory it may not write to, a full volume) logs it, opens
record segments itself, and tries again on its next pass. That covers only the segments it opens. Another node that has
adopted the flag can place a batch segment on it, and it refuses to write one until its marker rises. Where it is a
follower, the segment has one acknowledging replica fewer. Where it is the primary, the produce fails, and so does every
later one to that segment until the heal pass seals it. Fix the volume when the log line appears.

Only batch segments can be sent to consumers as they are stored
([serving consumers](../ARCHITECTURE.md#serving-consumers)); a record segment is decoded and encoded again for each one.

**To stop writing batches**, `mix malachi.flag pause batch_format`. New segments are record segments again within about
30 seconds; the batch segments stay, and are read as before. The floor stays too. `enable`, with the same acceptance,
resumes it.

**If you ran with `MALACHI_SEGMENT_FORMAT=batch`**, which was there for development and the drills and never supported
in production: the variable is gone, and a node of 0.30.0 or later that finds it set to `batch` refuses to start and
names the flag. Before upgrading, set it back to `record` on every node and let every active batch segment roll, since
from 0.30.0 on a batch segment replicates as frames, which a node still on the older release may not accept. Then
upgrade, and switch the flag on. Left at `record`, the variable is ignored.

### Why a node remembers its own incarnation

Each node keeps one number in `malachi.incarnation`, at the root of the log data directory beside
`malachi.format`. It is how a restarted node outranks what its peers still remember about it.

Membership gossip resolves conflicting news about a member by that number, and a member is the only one
who raises its own. A node that came back counting from scratch would announce itself below what its
peers hold, every peer would ignore the announcement, and they would keep the **attributes** they had,
including the capability list. A node brought back on an older build would then still be counted as
supporting a feature it no longer does.

Nothing is asked of you for this, including on the upgrade that introduces the file. A node coming from
a build that never wrote one has no record to read, while its peers may remember it well above zero,
because the old build raised its incarnation in memory on every refutation and every attribute change.
So the first reservation starts above the **current second** rather than at 1. An incarnation counts
refutations, which reaches tens or hundreds; seconds since 1970 do not, so the upgraded node outranks
anything the old build could have reached. There is no procedure here, and that is deliberate: the
number it would have to be given is whatever the peers happen to remember, which is not visible from the
node being started.

The clock is only a floor. A recorded ceiling higher than it still wins, so a clock moving backwards
cannot lower a node.

It matters only when it goes wrong: **a node whose incarnation cannot be reserved does not start**, and
one that later cannot record a new ceiling stops itself so it can reserve a fresh one on the way back
up. Both say so on one line. Starting anyway would be worse than not starting, because the node would be
ignored by its peers with no way back: they would keep the record they have, and since the node answers
their pings they never suspect it, so nothing ever provokes the refutation that would lift it.

Do not delete the file while the node is stopped, and copy it along with the data directory if you ever
move one. The clock floor makes a lost file survivable rather than fatal, which is not the same as a
licence to remove one: a node restarted within minutes of losing it can still come back below where it
already was.

### What a node does with the flags at boot

A node always starts, and it always serves. Nothing about the flags holds it back or takes it out of
rotation. What the flags decide is when it stops:

| At boot | What the node does | What to do |
| --- | --- | --- |
| The flags are readable and this build supports every one that is on | serves, with the enabled features | nothing |
| The flags are readable and one names something this build does not support | exits **78**, naming the flag | upgrade that node; restarting the old build will not help |
| The flags cannot be read yet | serves with the previous behaviour, and reads again on the next tick | nothing, if a rolling upgrade or a cluster restart is in progress; otherwise look at why the flag store has no quorum |

The third row is the one worth understanding. Waiting there, either by refusing to start or by reporting
itself unready, sounds safer and is not: the flag store cannot reach a quorum until enough nodes run a
build that has it, so the first node of a rolling upgrade would be waiting for a cluster that is waiting
for it, and the upgrade would stall on its first step. Serving the previous behaviour is safe in the
meantime because a flag is only ever switched on once every node already supports it, so the previous
behaviour is one every node in the cluster still understands.

Nothing is given up by that. A node that cannot honour an enabled flag still exits 78 the moment it reads
one, and a node whose **data directory** was written in a format this binary cannot read is stopped
earlier and synchronously by the format marker above, which needs no quorum and no peers.

Switching `batch_format` on is also what raises the on-disk format to 3, so the rollback floor described under
[The on-disk format](#the-on-disk-format) moves on each node when it adopts that flag. The other flags do not move it.

## Before you go to production

The checks that catch the common mistakes:

- [ ] **Passwords set explicitly.** Production requires `MALACHI_ADMIN_PASS` and friends via environment;
      no credentials ship in the base config. The dev defaults (`admin123`) exist only in `dev.exs` and
      `test.exs`.
- [ ] **`MALACHI_REQUIRE_TLS` not set to `false`.** It defaults to true in production, so the check is
      that nobody disabled it while debugging certificates.
- [ ] **`MALACHI_DASHBOARD_TLS` not set to `false`**, unless a proxy that ends TLS is in front of the console.
- [ ] **Secrets in files** (`MALACHI_ADMIN_PASS_FILE` and the others), and **no Linux capability** left to the container
      (`--cap-drop ALL`): the node needs none.
- [ ] **Port 4041 not publicly reachable**, and every operator account holding the least console role it
      needs (`viewer` to read). See [console roles](authentication.md#console-roles).
- [ ] **`MALACHI_LOG_REPLICATION_FACTOR` at least 3** if you want to survive a node loss. With 2, quorum
      is 2, so losing either replica stalls writes.
- [ ] **Retention configured.** The default keeps everything, and the disk fills quietly.
- [ ] **Readiness probe on `/ready`**, not `/health`.
- [ ] **You know your rollback floor.** Read [Upgrades and the rollback floor](#upgrades-and-the-rollback-floor)
      before the first upgrade, and make your service manager stop restarting on exit status 78.
- [ ] **The upgrade you are about to make was certified.** Releases are published on every merge users act on
      and are not held back for it, so check it yourself: the
      [Rolling upgrade certification results](../generated/chaos-upgrade-results.md) page shows the last
      nightly run, which rolls a cluster from the newest release whose code differs from main's to main's code and back under
      load, following the procedure in [Upgrades and the rollback floor](#upgrades-and-the-rollback-floor).
      Its record names both releases and the commit it measured. For another pair, run the workflow by hand
      with `old_ref` (see [Running the chaos drills](running-chaos-drills.md#rolling-upgrade-and-rollback)).
- [ ] **`MALACHI_LOG_NODES` lists exactly the nodes you run.** A node left in the list that is not running
      blocks every cluster flag, and one missing from it is not counted when a flag is switched on.
- [ ] **`MALACHI_ADVERTISED_HOST` names each node as clients reach it.** A node with peers refuses to
      start without it, or with a loopback or unspecified address. See [Ports](#ports).
- [ ] **Your service manager treats exit 78 differently from an ordinary failure.** Exit 78 means the
      node cannot run with what it was given, its binary or its configuration, so restarting it only
      hides that; the line it logs says which to fix. systemd can stop outright (`RestartPreventExitStatus=78`); Compose cannot tell the two
      apart, so bound the retries (`restart: on-failure:5`) and alert on exit code 78.
- [ ] **`malachi_domain_violations` alerted on.**
- [ ] If you use ACLs, **`MALACHI_ACL_STRICT=true`**. Without it grants are inert and global permissions
      still allow everything. See [Per-topic ACLs](per-topic-acls.md).

## Docker

Images are published multi-arch. See [Running with Docker](../DOCKER_README.md) for compose files and
the environment matrix.

## Next

For growing the cluster, see [Clustering and re-sharding](clustering-and-resharding.md).
