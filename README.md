<p align="center">
  <img src="docs/logo.svg" alt="Malachi" width="280"/>
</p>

# Malachi

An open-source, 100% Elixir log broker: an independent implementation inspired by the public design of LinkedIn's
**NorthGuard** log storage, a CP
(consistent, partition-tolerant), horizontally-scalable **log broker**. Clients speak topics, keys, and positions in a range's history,
never a fixed partition count, so the broker can split, merge, and restripe its storage underneath
without breaking clients. Metadata is replicated by Raft (`ra`), and a produce is acknowledged once a
majority of its segment's replicas has fsynced it
([what an acknowledgement covers](docs/ARCHITECTURE.md#what-an-acknowledgement-covers)). It uses SWIM
membership, self-healing, and rack-aware placement.

> [!WARNING]
> **Active development, not production-ready.** Malachi is a work in progress: interfaces and on-disk
> formats can change, it has not been battle-tested at scale, and there is no stability or durability
> guarantee yet. Use it to learn and experiment, not to run production workloads.

[![CI](https://github.com/malachi-hq/malachi/actions/workflows/ci.yml/badge.svg)](https://github.com/malachi-hq/malachi/actions/workflows/ci.yml)
[![Release](https://github.com/malachi-hq/malachi/actions/workflows/release.yml/badge.svg)](https://github.com/malachi-hq/malachi/actions/workflows/release.yml)
[![Docker Image](https://img.shields.io/docker/v/hectorcardoso/malachi?sort=semver&label=Docker%20Hub)](https://hub.docker.com/r/hectorcardoso/malachi)
[![Docker Pulls](https://img.shields.io/docker/pulls/hectorcardoso/malachi.svg)](https://hub.docker.com/r/hectorcardoso/malachi)
[![Security](https://github.com/malachi-hq/malachi/actions/workflows/security.yml/badge.svg)](https://github.com/malachi-hq/malachi/actions/workflows/security.yml)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/malachi-hq/malachi/badge)](https://scorecard.dev/viewer/?uri=github.com/malachi-hq/malachi)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Sponsor](https://img.shields.io/badge/sponsor-❤-ff69b4)](https://github.com/sponsors/HectorIFC)
[![LinkedIn](https://img.shields.io/badge/LinkedIn-Malachi-0A66C2)](https://www.linkedin.com/company/malachi-hq)

## 💖 Sponsors

Become a sponsor and get your logo on our README on GitHub with a link to your site. [[Become a sponsor](https://github.com/sponsors/HectorIFC)]

<!-- sponsors -->
<!-- Add sponsor logos here as they join -->
<!-- Example: <a href="https://sponsor-site.com"><img src="https://sponsor-logo.png" width="64"></a> -->
<!-- sponsors -->

### Backers

Support us with a monthly donation and help us continue our activities. [[Become a backer](https://github.com/sponsors/HectorIFC)]

<!-- backers -->
<!-- Add backer avatars here as they join -->
<!-- backers -->

---

## Introduction

[![Malachi demo](https://img.youtube.com/vi/u1a_Kxs1yeE/0.jpg)](https://youtu.be/u1a_Kxs1yeE)


## 🧭 The model (a log, not a queue)

A client deals in three things and nothing else:

- **topic**: a named, ordered, replicated log.
- **key**: on produce, routes each record to a range of the topic's keyspace (ordering is per key).
- **position**: on consume, each page of a range says where the next one starts as an **opaque token**,
  and a consumer group checkpoints those tokens per range. A client compares two tokens and hands one back
  to resume, and never computes one (`Malachi.Position`). Inside, a token names an offset in the range's
  **history** (its ancestors oldest first, then the range itself). A split only extends a history, so a
  token read in a parent is taken by its children and names the same record there, and the broker can
  split/merge/restripe ranges underneath without breaking the client. After a split, a consumer reads its
  share of the parent's records again from the new ranges (at least once, never lost). This is the core
  difference from Kafka, whose client-visible partition count is fixed into every key's placement.

Under the hood a topic is a set of **ranges** (slices of the keyspace that an operator splits and merges),
each a series of **segments** replicated by quorum across nodes. See
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the full architecture.

## ⚡ Getting started (local)

Requires Elixir `~> 1.19` / OTP 28+.

```bash
git clone https://github.com/malachi-hq/malachi.git
cd malachi
mix deps.get
make console      # optional, needs Node 22.18 or later: the web console's pages on http://localhost:4041
iex -S mix        # starts the broker: TCP on 4040, HTTP on 4041
```

The quickest way to see the model is a client in that `iex` session. `Malachi.Loadtest.Client` speaks the
wire protocol as any client does: it reads the cluster state and the topic's routes, and writes and reads
each range at the broker that leads it. The `app` user is seeded in development only:

```elixir
alias Malachi.Loadtest.Client
alias Malachi.Log.Record

{:ok, client} =
  Client.connect(host: "127.0.0.1", port: Malachi.TCPAcceptorPool.port(), user: "app", pass: "app123")

# the keyspace size is the server's to choose: it ignores the 8 asked for here
:ok = Client.create_topic(client, "events", 8)

# produce by key: no partitions, the key picks the range
{:ok, 2} =
  Client.produce(client, "events", [Record.new("hello", key: "user-1"), Record.new("world", key: "user-2")], 5_000)

# consume from the start of every range: the values, and where each range's next page starts
{:ok, %{values: values}} = Client.read(client, "events")
values        #=> ["hello", "world"]

# a consumer group checkpoints those positions on the server, so a reader resumes where it left off
{:ok, %{generation: generation, ranges: ranges}} = Client.join(client, "events", "readers", "m1")
{:ok, %{positions: positions}} = Client.read(client, "events", start_from: {:committed, "readers"}, ranges: ranges)
:ok = Client.commit(client, "events", "readers", "m1", generation, positions)
{:ok, %{values: []}} = Client.read(client, "events", start_from: {:committed, "readers"}, ranges: ranges)
:ok = Client.leave(client, "events", "readers", "m1")
```

A single node runs its control plane in `ra`, the same Raft-backed metadata a cluster uses, as a cluster of
one member. Its topics, segments, consumer group positions, users, ACLs and policies survive a restart as
long as three things survive with them: the log directory (`MALACHI_LOG_DATA_DIR`), the `ra` directory
(`MALACHI_RA_DATA_DIR`) and the node name. Both directories default to a temp path, so point them at a real
volume, and in Docker give the container a fixed `--hostname`, because the release names the node after it.
A node that finds segments on disk with no control plane that knows them (a changed node name, a lost `ra`
directory, or data a single node wrote before this release) refuses to start instead of deleting them; see
*Recovering a single node* in the [operations guide](docs/guides/operations.md). Set `MALACHI_LOG_CLUSTER` /
`MALACHI_LOG_NODES` for a replicated, HA control plane across several nodes. Over the network, external
clients speak the [binary protocol](#client-protocol) on port 4040.

### Node discovery (libcluster)

For a multi-node deploy, set `MALACHI_CLUSTER_STRATEGY` to have [libcluster](https://github.com/bitwalker/libcluster)
discover and connect peers over Erlang distribution automatically (run each node distributed, e.g.
`--sname`/`--name`). This is connectivity-only: SWIM and the `ra` control plane still take their initial
member set from `MALACHI_LOG_NODES`, and membership changes ride on the rebalancing coordinator. Absent
the variable, nothing changes (single-node, no distribution required). A clustered node, one with a strategy here
or more than one `MALACHI_LOG_NODES`, needs its own `RELEASE_COOKIE` and TLS distribution: see
[Inter-node TLS](#inter-node-tls-erlang-distribution).

- `gossip`: UDP multicast, near-zero config, **trusted network only**. Tune with `MALACHI_CLUSTER_GOSSIP_PORT`,
  `MALACHI_CLUSTER_GOSSIP_SECRET`, `MALACHI_CLUSTER_GOSSIP_MULTICAST_ADDR`. Read the
  [gossip trust model](#gossip-trust-model) before using it anywhere other hosts can reach.
- `kubernetes`: pod discovery via the Kubernetes API. Requires `MALACHI_CLUSTER_KUBERNETES_SELECTOR`
  and `MALACHI_CLUSTER_KUBERNETES_NODE_BASENAME`; optional `MALACHI_CLUSTER_KUBERNETES_NAMESPACE` and
  `MALACHI_CLUSTER_KUBERNETES_MODE` (`hostname`/`ip`/`dns`).
- `epmd`: a static host list, reusing `MALACHI_LOG_NODES`, that libcluster keeps connected.

### Gossip trust model

The `gossip` strategy discovers peers from UDP datagrams, so whoever can send to its port takes part in
discovery. What it does and does not protect:

- The port listens on every IPv4 interface; `MALACHI_DIST_INTERFACE` does not apply to it. The multicast TTL only
  limits what the node sends: the port accepts unicast datagrams from any sender that can route to it. Block
  `MALACHI_CLUSTER_GOSSIP_PORT` at the firewall for every host outside the cluster.
- Without `MALACHI_CLUSTER_GOSSIP_SECRET`, anyone who reaches the port can announce node names. The node dials each
  announced `name@host`, resolving the host, and anyone who reaches the port can spend the allowance of 10,000
  new names, after which names the node has not seen before are ignored until discovery restarts.
- `MALACHI_CLUSTER_GOSSIP_SECRET` encrypts heartbeats but does not authenticate them: AES-256-CBC with no MAC and a
  key that is one unsalted SHA-256 of the secret. One captured packet is enough to test guesses offline, so use a
  long random secret. Recorded heartbeats can be replayed, which only announces a real node again, but a captured
  heartbeat can also be altered without the key: some altered copies decode to new node names, so a secret makes
  forging harder without preventing it, and anyone who reaches the port can still spend the 10,000 allowance and
  make the node dial hosts that do not exist.
- What refuses a node that should not join is the Erlang cookie, and mutual TLS when `MALACHI_DIST_TLS=true`.
  With `MALACHI_DIST_TLS=false` only the cookie does, and dialing an announced host hands that host a response
  to the cookie challenge.

Where hosts you do not control can reach the network, use `epmd` (a fixed host list) or `kubernetes` instead.

For a full multi-node deploy, [`deploy/kubernetes/`](deploy/kubernetes/README.md) ships a worked example: a 3-node
CP cluster as a StatefulSet with stable Raft identities, zone-aware placement (`min_domains`), and the
health/readiness probes wired up.

## 🚀 Quick Start with Docker

**Multi-Architecture Support**: Works on AMD64 (Intel/AMD) and ARM64 (Apple Silicon, AWS Graviton)

### Pull and Run

```bash
docker pull hectorcardoso/malachi:latest

docker run \
  --cap-drop ALL \
  --name malachi \
  -p 127.0.0.1:4040:4040 \
  -p 127.0.0.1:4041:4041 \
  -e MALACHI_ADMIN_PASS=your_secure_password \
  -e MALACHI_REQUIRE_TLS=false \
  -e MALACHI_ADVERTISED_HOST=127.0.0.1 \
  hectorcardoso/malachi:latest
```

The image runs the production release, which requires TLS unless told otherwise, so without
`MALACHI_REQUIRE_TLS=false` the container exits at boot with `TLS certificate file not configured`.
It is then serving plaintext, which is why the ports are bound to `127.0.0.1` rather than published
on every interface. To serve real traffic, configure TLS instead of widening the binding.
`MALACHI_ADVERTISED_HOST` is the address the node tells clients to reach it at, in the routes they read
before every write and read; left unset, a single node advertises its node name's host, the container's
hostname, which a client on your machine cannot resolve.

### Using Docker Compose

```bash
git clone https://github.com/malachi-hq/malachi.git
cd malachi
docker-compose up -d
```

Open the web console at: http://localhost:4041, or the same console in a terminal with
`docker compose exec malachi malachi-tui http://127.0.0.1:4041 --login-url http://localhost:4041`
([guide](docs/guides/terminal-ui.md)).

Every host port the stack publishes can be moved, so two stacks (two checkouts) can run side by side:
`MALACHI_TCP_PORT` (4040), `MALACHI_DASHBOARD_PORT` (4041), `JAEGER_UI_PORT` (16686), `OTLP_PORT` (4318) and `PROMETHEUS_PORT` (9090), each defaulting to the value in parentheses, plus a `COMPOSE_PROJECT_NAME`
of its own. They change only the ports on your machine; inside the containers nothing moves.

### Build Locally (All Platforms)

```bash
# Build for your current architecture
make docker-build

# Build for multiple architectures (requires Docker Buildx)
make docker-buildx-setup
make docker-buildx

# Build and push to Docker Hub (multi-arch)
make docker-buildx-push
```

See [Multi-Architecture Build Guide](docs/MULTI_ARCH_BUILD.md) for detailed instructions.

## 🛡️ Security Features

Malachi ships with security hardening on by default:

- **TLS 1.2/1.3 Enforcement** - Required by default in production with certificate validation at startup
- **Argon2 Password Hashing** - Industry-standard password hashing replacing SHA-256
- **Rate Limiting** - Token bucket limiting on authentication (TCP and HTTP login), keyed by IP
- **Connection Controls** - Per-IP and global connection limits to prevent DoS
- **Input Validation** - Topic name allowlist (path-traversal safe), a configurable frame-size cap, and malformed-frame handling at the connection boundary
- **Streaming Backpressure** - credit-window flow control on push subscriptions (a slow consumer applies backpressure instead of overflowing)
- **Web Console Security** - TLS with the node's certificate, CSP, HSTS, CORS, X-Frame-Options, authentication required by default
- **Audit Logging** - JSON-formatted security event logging with automatic rotation
- **Account Lockout** - Progressive lockout after failed authentication attempts
- **Atom Exhaustion Prevention** - BEAM atom table monitoring with configurable thresholds
- **Memory Monitoring** - Automatic GC triggers and memory usage alerts
- **Security CI/CD** - Automated scanning with Gitleaks, Trivy, Sobelow, and CodeQL

For complete configuration, see [SECURITY.md](SECURITY.md) and the [Security Hardening](#security-hardening) section below.

## 📦 Ports

| Port | Description |
|------|-------------|
| 4040 | TCP log protocol (binary) |
| 4041 | HTTP, or HTTPS when the node has TLS: the web console and its API, health checks and metrics (see [Operations](docs/guides/operations.md#the-http-endpoint)) |

## 📈 Observability

Unauthenticated HTTP endpoints on port 4041 (for load balancers and k8s probes):

| Endpoint | Purpose | Returns |
|----------|---------|---------|
| `GET /health` | Liveness | `200 {"status":"ok"}` while the node is up |
| `GET /ready` | Readiness | `200 {"status":"ready"}` once the log broker is running, else `503 {"status":"not_ready"}` |

Example k8s probes:

```yaml
livenessProbe:  { httpGet: { path: /health, port: 4041 } }
readinessProbe: { httpGet: { path: /ready,  port: 4041 } }
```

On a node with TLS the port serves HTTPS, so the probes say `scheme: HTTPS` inside `httpGet`.

### Prometheus metrics

`GET /metrics` serves the **Prometheus text exposition** (v0.0.4) when the scraper asks for it
(`Accept: text/plain`), and JSON otherwise, same path, content-negotiated. Series
are namespaced `malachi_`: BEAM health (`malachi_process_count`, `malachi_memory_bytes`,
`malachi_uptime_seconds`, …), security counters (`malachi_rate_limit_blocked_total`,
`malachi_failed_auth_total`, `malachi_tls_handshakes_total`, …), operation totals fed by the telemetry
events (`malachi_records_produced_total`, `malachi_bytes_produced_total`, `malachi_records_consumed_total`,
`malachi_auth_attempts_total{result}`, `malachi_replication_commits_total{result}`,
`malachi_storage_integrity_failures_total{reason}`: segments that failed checksum verification,
`malachi_storage_scrub_segments_total{result}`: segments the integrity scrub processed,
`malachi_producer_streams_total{event}`: producer streams opened, closed and moved on the node), the
producer streams open on the node (`malachi_producer_streams_open`), and
per-topic gauges
(`malachi_topic_ranges`, `malachi_topic_segments`, `malachi_topic_bytes`,
`malachi_domain_violations`: segments spanning fewer than `min_domains` failure domains, …), and how many
records each consumer group is behind (`malachi_group_records_behind{topic,reader,group}`, see
[Consumer group lag](docs/guides/operations.md#consumer-group-lag)).

`/metrics` requires a credential. For a scraper that is a read-only API token, which every node accepts and
which does not expire unless you ask it to (`mix malachi.user token create ops prometheus`, see
[API tokens](docs/guides/authentication.md#api-tokens)):

```yaml
scrape_configs:
  - job_name: malachi
    scheme: http
    authorization: { credentials_file: /etc/prometheus/malachi.token }
    static_configs: [{ targets: ["malachi-host:4041"] }]
```

On a node with TLS that is `scheme: https`, with `tls_config: { ca_file: /etc/prometheus/malachi-ca.pem }` when its
certificate comes from a CA of your own.

### Telemetry events

Malachi emits `:telemetry` events on its hot paths: attach a handler to feed metrics, logs, or traces
(see `Malachi.Telemetry`):

| Event | Measurements | Metadata |
|-------|--------------|----------|
| `[:malachi, :produce]` | `%{count, bytes}` | `%{topic}` |
| `[:malachi, :consume]` | `%{count}` | `%{topic}` |
| `[:malachi, :auth]` | `%{count: 1}` | `%{result: :ok \| :error}` |
| `[:malachi, :replication, :commit]` | `%{count}` | `%{result: :ok \| :no_quorum}` |
| `[:malachi, :producer_stream, :opened \| :closed \| :moved]` | `%{count: 1}` | `%{topic}` |
| `[:malachi, :storage, :integrity]` | `%{position, unreadable_bytes}` | `%{result, sealed, source, segment}` |
| `[:malachi, :storage, :scrub]` | `%{verified, damaged, repaired, unrepairable}` | `%{}` |

```elixir
:telemetry.attach("my-handler", [:malachi, :produce], fn _e, m, meta, _ ->
  IO.inspect({meta.topic, m.count, m.bytes})
end, nil)
```

### Tracing (OpenTelemetry)

Client operations are traced with OpenTelemetry: `malachi.produce` and `malachi.consume` spans carry
`malachi.topic`, `malachi.records`, and `malachi.bytes` attributes. A produce is a **distributed trace**:
its context propagates across processes and nodes into child spans `malachi.broker.produce` and
`malachi.replication.commit` (the quorum commit on the primary). Tracing is **off by default**, the
sampler drops every span, so there is no per-operation cost until you opt in. To trace, turn the sampler
on, add `{:opentelemetry_exporter, "~> 1.8"}`, and point it at your collector:

```elixir
config :opentelemetry, sampler: :always_on, span_processor: :batch, traces_exporter: :otlp

config :opentelemetry_exporter,
  otlp_protocol: :http_protobuf,
  otlp_endpoint: "http://collector:4318"
```

## 🔐 Authentication

Malachi requires authentication for all producers and consumers. Users and permissions are **replicated across the cluster** via a dedicated Raft (`ra`) group, so a user created on one node exists on every node. They survive a restart only when the `ra` log is on a persistent volume and the node keeps its name: point `MALACHI_RA_DATA_DIR` at one, otherwise it defaults to a temp directory and the users are lost whenever that directory does not survive (a recreated container or a reboot); `ra` keeps them under the node name, so a container also needs a fixed `--hostname`.


### Default Users (development)

In **dev/test** these convenience users are seeded:

| Username | Password | Permissions |
|----------|----------|-------------|
| admin | admin123 | Full access |
| producer | producer123 | Produce only |
| consumer | consumer123 | Consume only |
| app | app123 | Produce & Consume |

> ⚠️ These weak defaults exist **only** in dev/test and are never shipped to production.

### First boot in production

No default credentials ship. If you have not set `MALACHI_ADMIN_PASS`, Malachi **generates a random admin password and logs it**: save it from the logs (it cannot be recovered). This is a one-time event only when `MALACHI_RA_DATA_DIR` points at a persistent volume; on the temp default the store is ephemeral, so a new password is generated and logged whenever that directory does not survive (a recreated container or a reboot). Provide your own with `MALACHI_ADMIN_PASS` (and `MALACHI_PRODUCER_PASS` / `MALACHI_CONSUMER_PASS` / `MALACHI_APP_PASS` for the other service accounts), or set `MALACHI_DISABLE_DEFAULT_USERS=true` to seed nothing and manage users yourself.

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `MALACHI_TCP_PORT` | 4040 | TCP server port |
| `MALACHI_ADVERTISED_HOST` | node name's host (single node) | Host clients reach this node at, gossiped to every node; required on a node with peers, and neither loopback nor unspecified (`0.0.0.0`, `::`) |
| `MALACHI_ADVERTISED_PORT` | `MALACHI_TCP_PORT` | Port clients reach this node at |
| `MALACHI_STREAM_MAX_WINDOW_APPENDS` | 64 | Most appends a producer stream's window grants |
| `MALACHI_STREAM_MAX_WINDOW_BYTES` | 16777216 | Most inflated bytes a producer stream's window grants |
| `MALACHI_STREAM_INFLIGHT_SOFT` / `_HARD` | 50000 / 200000 | Records a range may have in flight before its streams' windows shrink, and where they reach 0 |
| `MALACHI_MAX_INFLATED_BATCH_BYTES` | 16777216 | Most one append's batch may inflate to |
| `MALACHI_CONSUME_SEALED_FILES` | 1024 | Sealed segment files a node keeps open for its consumers, never more than an eighth of the file descriptors it may open |
| `MALACHI_CONSUME_LARGE_FRAME_BYTES` | 268435456 | Memory a node gives to reading and opening the frames above 1 MiB for its consumers; at least 4 times `MALACHI_MAX_INFLATED_BATCH_BYTES`, which the default follows |
| `MALACHI_GROUP_SESSION_MS` | 30000 | How long a group member may go without a heartbeat or a commit before it is evicted, within a third of the session more (at most 10 s); a positive count below 2^32 |
| `MALACHI_DASHBOARD_PORT` | 4041 | HTTP port: the web console and its API, health checks and metrics |
| `MALACHI_DASHBOARD_TLS` | _(follows the node's TLS)_ | `false` keeps plain HTTP on that port of a node with TLS, with a warning on every boot; see [Web Console Security](#web-console-security) |
| `MALACHI_CONSOLE_ENABLED` | true | `false` serves no console pages, no `/api/v1` and no browser login; the rest of the HTTP port stays |
| `MALACHI_CONSOLE_SAMPLE_MS` | 1000 | How old a sample of costly state the console API reads may be before it is taken again |
| `MALACHI_CONSOLE_MAX_CONN_PER_IP` | 128 | Connections one address may hold on the HTTP port (an IPv6 client counts by its /64) |
| `MALACHI_CONSOLE_PROXY_ADDRESSES` | (none) | Proxies in front of the console, separated by commas: each may hold all the port takes but one address's share |
| `MALACHI_CONSOLE_MAX_STREAMS_PER_USER` / `MALACHI_CONSOLE_MAX_STREAMS` | 8 / 256 | Live streams one user, and one node, may have open; past it the console answers 429 |
| `MALACHI_RECORD_SCAN_READ_BYTES_PER_SEC` | 1048576 | What record searches may read on a node, all of them together, in charged bytes a second |
| `MALACHI_RECORD_SCAN_READERS` | 8 | Search readers a node runs at once |
| `MALACHI_RECORD_SCAN_SEARCHES` / `_SEARCHES_PER_USER` | 8 / 2 | Searches a node receives at once, in all and from one user |
| `MALACHI_RECORD_SCAN_RECORD_READS` / `_RECORD_READS_PER_USER` | 4 / 2 | Single record reads a node runs at once, in all and for one user |
| `MALACHI_RECORD_SCAN_REQUEST_BYTES` / `_REQUEST_MS` | 268435456 / 60000 | What one search request may read, and for how long, before it stops with a `next` to resume from |
| `MALACHI_LOCALE` | en_US | Language (en_US, pt_BR) |
| `MALACHI_ADMIN_PASS` | admin123 | Admin password |
| `MALACHI_PRODUCER_PASS` | producer123 | Producer password |
| `MALACHI_CONSUMER_PASS` | consumer123 | Consumer password |
| `MALACHI_APP_PASS` | app123 | App password |
| `MALACHI_ADMIN_PASS_FILE`, and `_FILE` after any other secret | _(unset)_ | The file to read the secret from, see [Secrets from files](#secrets-from-files) |
| `MALACHI_SESSION_TIMEOUT_SEC` | 3600 | Session timeout (1h) |
| `MALACHI_ISOLATED_NODE_CUTOFF_MS` | 0 (off) | After this long without the cluster's majority, a node refuses logins and closes its clients' connections until the majority is back; see [Authentication](docs/guides/authentication.md#a-node-cut-off-from-the-cluster) |
| `MALACHI_ENABLE_TLS` | false | Enable TLS encryption |
| `MALACHI_TLS_CERTFILE` | - | TLS certificate file path |
| `MALACHI_TLS_KEYFILE` | - | TLS private key file path |
| `MALACHI_TLS_CACERTFILE` | - | TLS CA certificate (optional) |
| `MALACHI_REQUIRE_TLS` | true (prod) | Require TLS in production |
| `MALACHI_TLS_VERSIONS` | tlsv1.3,tlsv1.2 | Allowed TLS versions |
| `MALACHI_RATE_LIMIT_ENABLED` | true | Enable rate limiting |
| `MALACHI_AUTH_RATE_LIMIT` | 10 | Auth attempts per window |
| `MALACHI_AUTH_RATE_WINDOW_MS` | 60000 | Auth rate limit window (ms) |
| `MALACHI_PUBLISH_RATE_LIMIT` | 0 | Produced records per window per user, per node; 0 = no limit |
| `MALACHI_PUBLISH_RATE_WINDOW_MS` | 1000 | Publish rate limit window (ms) |
| `MALACHI_PUBLISH_BYTES_RATE_LIMIT` | 0 | Produced bytes per window per user, per node (a stream append counts its inflated bytes); 0 = no limit |
| `MALACHI_PUBLISH_BYTES_RATE_WINDOW_MS` | 1000 | Publish bytes rate limit window (ms) |
| `MALACHI_SUBSCRIBE_RATE_LIMIT` | 0 | Subscribe requests per window per user, per node; 0 = no limit |
| `MALACHI_SUBSCRIBE_RATE_WINDOW_MS` | 60000 | Subscribe rate limit window (ms) |
| `MALACHI_MAX_CONN_PER_IP` | 100 | Max connections per IP |
| `MALACHI_MAX_TOTAL_CONN` | 10000 | Max total connections |
| `MALACHI_CONNECTION_LIMIT_ENABLED` | true | Enable connection limiting |
| `MALACHI_MAX_AUTH_ATTEMPTS` | 5 | Failed auth attempts before lockout |
| `MALACHI_LOCKOUT_DURATION_MS` | 300000 | Initial lockout duration (5 min) |
| `MALACHI_PROGRESSIVE_LOCKOUT` | true | Enable progressive lockout |
| `MALACHI_SESSION_IP_BINDING` | true | Bind sessions to source IP |
| `MALACHI_MIN_PASSWORD_LEN` | 12 | Minimum password length |
| `MALACHI_ATOM_WARNING_THRESHOLD` | 0.7 | Atom table warning at 70% |
| `MALACHI_ATOM_CRITICAL_THRESHOLD` | 0.9 | Atom table critical at 90% |
| `MALACHI_GC_THRESHOLD_MB` | 500 | Auto-GC memory threshold (MB) |
| `MALACHI_LOG_CLUSTER` | `malachi_log` | Control plane cluster name; a single node runs it with one member |
| `MALACHI_ADOPT_ORPHANED_LOG_DIR` | false | Start a single node over segment directories its control plane does not know, and let the orphan sweep remove them, instead of refusing to start |
| `MALACHI_LOG_NODES` | _(unset)_ | Peer node names for the replicated log |
| `MALACHI_LOG_RING_BOOT_TIMEOUT_MS` | 60000 | How long a clustered node waits at boot for the durable vnode ring before refusing to start |
| `MALACHI_LOG_REPLICATION_FACTOR` | 3 | Segment replicas (clamped to node count) |
| `MALACHI_LOG_SPREAD_BY` | _(unset)_ | Broker attribute to spread replicas over (e.g. `rack`), rack/DC-aware placement |
| `MALACHI_LOG_MIN_DOMAINS` | _(unset)_ | Min distinct failure domains a segment's replicas must span, by the `spread_by` of the topic's storage policy or else the cluster's; distinct brokers with neither |
| `MALACHI_LOG_PLACEMENT_POLICY` | soft | `hard` fails a produce that cannot meet `min_domains`; `soft` places best-effort |
| `MALACHI_AUTO_REBALANCE` | false | Auto-commit vnode rebalancing on membership change (else operator-driven) |
| `MALACHI_AUTO_REBALANCE_INTERVAL_MS` | 30000 | Reconcile interval for auto-rebalancing |
| `MALACHI_AUTO_REBALANCE_STABILIZATION` | 3 | Consecutive stable reconciles before an auto-commit (absorbs flaps) |
| `MALACHI_VNODE_MEMBER_REPAIR_INTERVAL_MS` | 10000 | How often the lease holder repairs vnode members their group counts but whose server is gone |
| `MALACHI_VNODE_STRAY_SWEEP_ENABLED` | true | Sweep, on every node, vnode servers running outside their group and directories of uids ra replaced |
| `MALACHI_VNODE_STRAY_SWEEP_INTERVAL_MS` | 60000 | Interval of that sweep |
| `MALACHI_VNODE_STRAY_DIR_MIN_AGE_MS` | 600000 | How long a replaced uid's directory must be unchanged before the sweep removes it |
| `MALACHI_GROUP_LAG_INTERVAL_MS` | 15000 | How often the records each consumer group is behind are measured for `/metrics` |
| `MALACHI_GROUP_METRICS_MAX_GROUPS` | 1000 | Topic and group pairs with a lag series of their own on a node; the rest are added up per topic |
| `MALACHI_LEASE_DURATION_MS` | 15000 | How long the rebalancing lease lasts once granted (sharded control plane only). Must be greater than `MALACHI_LEASE_RENEW_DEADLINE_MS`, or a node with a sharded control plane refuses to start; a node warns when the gap between the two is under 5000 ms, the time a member change sent just before the deadline has to land |
| `MALACHI_LEASE_RENEW_DEADLINE_MS` | 10000 | How long a leader that cannot renew keeps the lease before giving it up. Must be less than `MALACHI_LEASE_DURATION_MS` and greater than `MALACHI_LEASE_RETRY_PERIOD_MS` |
| `MALACHI_LEASE_RETRY_PERIOD_MS` | 2000 | How often a node tries to acquire or renew the lease. Must be greater than 0 and less than `MALACHI_LEASE_RENEW_DEADLINE_MS` |
| `MALACHI_SHUTDOWN_GRACE_MS` | 5000 | Drain window on shutdown after the acceptor quiesces, before closing connections |
| `MALACHI_CLUSTER_STRATEGY` | _(unset)_ | Node discovery: `gossip`, `kubernetes`, or `epmd` (see below) |
| `RELEASE_COOKIE` | _(drawn once per node on a single node)_ | Erlang distribution cookie; required on a clustered node, a random secret of at least 20 bytes |
| `MALACHI_DIST_TLS` | _(unset)_ | `true` runs Erlang distribution over mutual TLS (required on a clustered node); `false` accepts plaintext explicitly |
| `MALACHI_DIST_TLS_OPTFILE` | _(unset)_ | The `ssl_dist` options file TLS distribution reads ([example](rel/dist_tls.conf.example)) |
| `MALACHI_DIST_INTERFACE` | _(unset)_ | IPv4 address epmd and the distribution port bind to (loopback stays open for epmd) |
| `MALACHI_DIST_BUF_BUSY_LIMIT_KB` | 1024 | How much the VM buffers for one peer before it suspends a sender, in KB (1024 to 1048576). A node can hold this much per peer that stops reading in its buffers alone; see [the operations guide](docs/guides/operations.md#the-distribution-buffer) |
| `MALACHI_COOKIE_DIR` | `${TMPDIR:-/tmp}/malachi-cookie-<uid>` | The private directory of the file the VM reads the cookie from. Outside a container set it to a directory of the node's account with mode 0700 exactly, or to a path that account can create. A single node also keeps there the cookie it drew on its first start (`COOKIE-<node name>`); delete that file to draw a new one |
| `MALACHI_CLUSTER_KUBERNETES_SELECTOR` | _(unset)_ | k8s pod selector, e.g. `app=malachi` (kubernetes strategy) |
| `MALACHI_CLUSTER_KUBERNETES_NODE_BASENAME` | _(unset)_ | k8s node basename, e.g. `malachi` (kubernetes strategy) |
| `MALACHI_MAX_FRAME_SIZE` | 16777216 | Max request frame bytes (also `:max_frame_size` app env) |
| `MALACHI_MAX_AUTH_FRAME_SIZE` | 65536 | Max bytes of the first frame, before the client has authenticated; never more than `MALACHI_MAX_FRAME_SIZE` |
| `MALACHI_AUTH_TIMEOUT_MS` | 10000 | Budget of the whole auth handshake, however the client splits its frame |
| `MALACHI_AUDIT_LOG_OUTPUT` | both (`stdout` in the Docker image) | Audit log output (file/stdout/both/ets_only) |
| `MALACHI_AUDIT_LOG_FILE` | /var/log/malachi/audit.log | Audit log file path |
| `MALACHI_AUDIT_LOG_MAX_SIZE_MB` | 1 | Max audit log file size (MB) |

### Custom Users

```bash
docker run \
  --cap-drop ALL \
  -e MALACHI_ADMIN_PASS="your_admin_password" \
  -e MALACHI_DEFAULT_USERS="user1:pass1:produce,consume;user2:pass2:admin" \
  hectorcardoso/malachi:latest
```

Format: `username:password:permission1,permission2;...`

Permissions: `admin`, `produce`, `consume`

### Secrets from files

A variable shows in `docker inspect` and in the environment of the process. Each secret can come from a file instead, as
Docker and Kubernetes mount them, named by the same variable with `_FILE` after it: `MALACHI_ADMIN_PASS_FILE`,
`MALACHI_PRODUCER_PASS_FILE`, `MALACHI_CONSUMER_PASS_FILE`, `MALACHI_APP_PASS_FILE`, `MALACHI_DEFAULT_USERS_FILE`,
`MALACHI_CLUSTER_GOSSIP_SECRET_FILE` and `RELEASE_COOKIE_FILE`.

```bash
docker run \
  --cap-drop ALL \
  -v /etc/malachi/secrets:/run/secrets:ro \
  -v /etc/malachi/certs:/certs:ro \
  -e MALACHI_TLS_CERTFILE=/certs/server.pem \
  -e MALACHI_TLS_KEYFILE=/certs/server-key.pem \
  -e MALACHI_ADMIN_PASS_FILE=/run/secrets/admin-pass \
  hectorcardoso/malachi:latest
```

The line breaks at the end of the file are left out. The node refuses to start when both forms of a secret have a value,
and when the file is missing, cannot be read or is empty. In the image the node runs as uid 1000, which has to be able to
read it, the certificate and its key.

## 🔒 TLS/SSL Encryption

**⚠️ IMPORTANT**: For production deployments, always enable TLS to encrypt credentials and messages.

### Quick Start with TLS

#### 1. Generate Development Certificates

```bash
./scripts/generate-dev-certs.sh
```

#### 2. Run with TLS Enabled

```bash
docker run \
  --cap-drop ALL \
  -p 4040:4040 \
  -v $(pwd)/priv/cert:/certs \
  -e MALACHI_ADMIN_PASS="your_secure_password" \
  -e MALACHI_ENABLE_TLS=true \
  -e MALACHI_TLS_CERTFILE=/certs/server.crt \
  -e MALACHI_TLS_KEYFILE=/certs/server.key \
  hectorcardoso/malachi:latest
```

#### 3. Connect with TLS Client (Node.js)

The reference Node client (`scripts/`) verifies the server's certificate and host name, and sends
nothing, credentials included, before that verification succeeds. Name the CA that signed the server's
certificate, or leave it out to trust Node's bundled CAs:

```bash
cd scripts
MALACHI_CLIENT_TLS=true MALACHI_CLIENT_TLS_CACERT=/certs/ca.crt node producer.js
```

From code, resolve the same settings and pass them to the client:

```javascript
const { MalachiClient } = require('./lib/client');
const { resolveTls } = require('./lib/tls');

async function main() {
  const tls = resolveTls({ tls: true, cacert: '/certs/ca.crt' });
  const client = await new MalachiClient({ host: 'localhost', port: 4040, tls }).connect('producer', 'producer123');
  // ... use the client, then:
  client.close();
}

main();
```

`MALACHI_CLIENT_TLS_CERT` and `MALACHI_CLIENT_TLS_KEY` (`--cert`/`--key` in `loadtest.js`) present a client
certificate, which then authenticates the connection by mTLS in place of the password.
`MALACHI_CLIENT_TLS_INSECURE=true` skips verifying the server: for a development server only, since the
connection is then encrypted but anyone on the path can read and rewrite it.

### Production TLS Setup

For production, use certificates from:
- **Let's Encrypt** (free, automated)
- **DigiCert**, **GlobalSign** (commercial CAs)
- **Internal PKI** (corporate environments)


### TLS Features

- ✅ TLS 1.2 and 1.3 support
- ✅ Strong cipher suites (ECDHE, AES-GCM)
- ✅ Perfect Forward Secrecy
- ✅ Mutual TLS (mTLS) support
- ✅ Backward compatible (TLS is optional)

### Inter-node TLS (Erlang distribution)

The sections above secure the **client** connection (port 4040). In a multi-node cluster the nodes also
talk to each other over **Erlang distribution** (the `ra` control plane and segment replication). A clustered
node runs it over **mutual TLS** by default, and refuses to start otherwise: each node presents a certificate the
cluster's CA signed, verifies its peers against that CA and against the host it dialled, and needs a cookie of its
own deployment.

```sh
# a CA, a node certificate for the hosts the nodes reach each other by, and a ready ssl_dist options file
DIST_CERT_HOSTS=malachi1,malachi2,malachi3 bash scripts/generate-dist-certs.sh

# run a release with inter-node TLS (the script prints this line with real paths)
RELEASE_COOKIE="$(openssl rand -hex 32)" \
MALACHI_DIST_TLS=true \
MALACHI_DIST_TLS_OPTFILE=$PWD/priv/dist_cert/dist_tls.conf \
  bin/malachi start
```

`MALACHI_DIST_TLS_OPTFILE` points at an [`ssl_dist` options file](rel/dist_tls.conf.example) (server + client
cert/key/CA, `verify_peer` both ways, `fail_if_no_peer_cert` on the server); the release's `rel/env.sh.eex`
translates the flag into `-proto_dist inet_tls`. What a clustered node checks before it starts:

- `RELEASE_COOKIE` is set, is not a value committed to this repository, is not the release's baked one (the
  published image ships none), and has at least 20 bytes. All the nodes of a cluster share it.
- Distribution runs over TLS with an options file that verifies the peers both ways, and the distribution CA is
  not `MALACHI_TLS_CACERTFILE`: give distribution a CA of its own, since any certificate it signs can join.
- `MALACHI_DIST_TLS=false` is the only way to run plaintext distribution, and every boot warns about it.

The release checks the cookie, that TLS is on and the terms of the options file before its VM starts, so those
refusals happen before the node listens. Reading the options file whole and comparing its CA with
`MALACHI_TLS_CACERTFILE` happen once the VM runs, after its distribution port has opened, and refuse the node then.

A refused node exits with status 78 and one line saying what to set; under systemd, `RestartPreventExitStatus=78`
keeps it from restarting into the same refusal.

The cookie is never an argument of a process. The release writes it to a file of mode 0600 under `MALACHI_COOKIE_DIR`,
where the VM reads it, and takes it out of the environment of the node. The file stays when the node stops. Run
`bin/malachi rpc`, `remote` and `stop` with the same `RELEASE_COOKIE` or `RELEASE_COOKIE_FILE` as the node, and the same
`MALACHI_DIST_TLS` and `MALACHI_DIST_TLS_OPTFILE` when its distribution runs over TLS. To change the
cookie, stop the node, change it where you set it, then start the node.

A single node needs none of this: without `RELEASE_COOKIE` it draws a random cookie on its first start and keeps it
where `bin/malachi rpc`, `remote` and `stop` read it (`MALACHI_COOKIE_DIR`, one file per node name); delete that file
to draw a new one. In the image `/tmp` is a tmpfs, so a recreated container draws a new one anyway. `MALACHI_DIST_INTERFACE` binds epmd and the
distribution port to one IPv4 address, for a host whose other interfaces are public; the
[Kubernetes example](deploy/kubernetes/README.md) binds them to the pod IP and lets only its own pods reach them.

The operator tasks (`mix malachi.user`, `acl`, `ring`, `reshard`, ...) reach a TLS node from a VM started with TLS
distribution too: run them with `MALACHI_DIST_TLS=true` and
`ELIXIR_ERL_OPTIONS="-proto_dist inet_tls -ssl_dist_optfile <options file>"`.

**Upgrading a plaintext cluster.** A node without TLS cannot join a TLS cluster, nor the reverse, so the move takes
a full stop and start: stop every node, set the same `RELEASE_COOKIE`, `MALACHI_DIST_TLS=true` and options file on each,
and start them all. In that order, since `bin/malachi stop` reaches a node only with the settings it runs on. `MALACHI_DIST_TLS=false` keeps a cluster on plaintext meanwhile.

**Changing a refused cookie.** A cluster running on a cookie this release refuses (the Kubernetes example's
placeholder, a value from this repository, or one under 20 bytes) has to change it on every node at once, since
nodes on different cookies cannot talk: stop them all, set the new `RELEASE_COOKIE` everywhere, and start them all.
Stop them before you install this release, whose `bin/malachi stop` refuses the old cookie too, or stop them with a
signal, as `systemctl stop`, `docker stop` and the deletion of a pod do.
That holds whether the cluster moves to TLS at the same time or stays on plaintext with `MALACHI_DIST_TLS=false`.

<a id="web-console-security"></a>

## 🔐 Web Console Security

The web console and its API (port 4041) require authentication in production: without a session only the page
itself loads, which holds no data. Set `MALACHI_DASHBOARD_AUTH_ENABLED=false` only for local development.

With TLS on the node, which production requires, the port serves HTTPS with the node's certificate, marks the session
cookie `Secure` and sends HSTS. It never asks a browser for a certificate, and it closes a plain HTTP connection. The
examples below are of a node on your own machine without TLS; with it they say `https`, and `curl` takes `--cacert` for a
CA of your own.

Two settings are for a proxy that ends TLS in front of the node. `MALACHI_DASHBOARD_TLS=false` keeps plain HTTP on the
port of a node with TLS, and warns on every boot. `MALACHI_DASHBOARD_SECURE_COOKIE=true` says the browser reaches that
proxy over HTTPS, which the node cannot see.

### Required Configuration

You **MUST** configure credentials when deploying to production:

```bash
docker run \
  --cap-drop ALL \
  -e MALACHI_DEFAULT_USERS="admin:your_strong_password:admin" \
  hectorcardoso/malachi:latest
```

That account is an administrator of the console and of the wire protocol alike. For whoever only looks at the
cluster, create an account with a console role and no wire permission, with the administrator's token
([below](#api-access-with-bearer-token)):

```bash
curl -X POST http://localhost:4041/users \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"username": "operator", "password": "another_strong_password", "permissions": [], "role": "viewer"}'
```

### Accessing the Console

#### Browser Access

1. Open `http://localhost:4041` and sign in
2. The session is kept in an `HttpOnly` cookie, which no script on the page can read
3. A session that ends sends you to the login, and back to where you were after it

`POST /login` is the browser's login only. It takes a JSON body carrying the `csrf_token` that `GET /csrf`
answered, checks it against the cookie that came with it, refuses a browser that says the request came from another site
(`Sec-Fetch-Site`), and answers with the session cookie alone. Scripts and API clients log in on `POST /token`.

#### In a Terminal

`malachi-tui` shows the same sections over SSH, in a single static binary: it is in the image and in each release. Its
login is approved in the browser, and its session can do what the console role of whoever approved it can. It sends
records, binds policies and deletes topics, each after a preview. See [the guide](docs/guides/terminal-ui.md),
and [Operating topics](docs/guides/operating-topics.md) for the same from the browser.

#### API Access with Bearer Token

```bash
# Get a Bearer token from the scripts' login endpoint (JSON only; it sets no cookie)
TOKEN=$(curl -X POST http://localhost:4041/token \
  -H "Content-Type: application/json" \
  -d '{"username":"admin","password":"your_password"}' \
  | jq -r '.token')

# Read with the token
curl -H "Authorization: Bearer $TOKEN" http://localhost:4041/metrics

# SSE stream with token
curl -H "Authorization: Bearer $TOKEN" http://localhost:4041/api/v1/stream
```

The API under `/api/v1`, with the logins, is described in [`docs/api/openapi.json`](docs/api/openapi.json) (OpenAPI 3.1).

#### Using Existing Session Tokens

Malachi session tokens (from TCP authentication) can be used over HTTP if the user holds a console role (`viewer`, `editor` or `admin`), or the `:admin` permission, which implies the console `admin` role. See [console roles](docs/guides/authentication.md#console-roles):

```bash
# Authenticate via TCP to get token
TOKEN="your_tcp_session_token"

# Use it over HTTP
curl -H "Authorization: Bearer $TOKEN" http://localhost:4041/api/v1/me
```

### Configuration Options

| Environment Variable | Default | Description |
|---------------------|---------|-------------|
| `MALACHI_DASHBOARD_AUTH_ENABLED` | `true` (prod) | Enable/disable authentication over HTTP |
| `MALACHI_CLUSTER_DISPLAY_NAME` | (none) | The cluster's name in the console (`GET /api/v1/me`); set the same on every node |
| `MALACHI_CLUSTER_COLOR` | (none) | The cluster's color in the console, `#RRGGBB` |
| `MALACHI_CLUSTER_ICON` | (none) | The cluster's icon in the console: `box` (the default), `building`, `cloud`, `database`, `flask`, `globe`, `leaf`, `rocket`, `server`, `shield`, `star`, `wrench` or `zap` |
| `MALACHI_DASHBOARD_AUTH_RATE_LIMIT` | `10` | Max auth attempts per window |
| `MALACHI_DASHBOARD_AUTH_RATE_WINDOW_MS` | `60000` | Rate limit window (1 minute) |
| `MALACHI_DASHBOARD_API_RATE_LIMIT` | `300` | Max authenticated requests per window, per session (`0` = no limit) |
| `MALACHI_DASHBOARD_API_RATE_WINDOW_MS` | `60000` | Rate limit window of authenticated requests (1 minute) |
| `MALACHI_API_TOKEN_RATE_LIMIT` | `300` | Max HTTP requests per window, per API token and node (`0` = no limit) |
| `MALACHI_API_TOKEN_RATE_WINDOW_MS` | `60000` | API token rate limit window (1 minute) |
| `MALACHI_DASHBOARD_CORS_ENABLED` | `false` | Enable CORS for `/metrics` |
| `MALACHI_DASHBOARD_CORS_ORIGINS` | `*` | Allowed CORS origins (comma-separated) |
| `MALACHI_DASHBOARD_TLS` | _(follows the node's TLS)_ | `false` keeps plain HTTP on the port of a node with TLS. `true` on a node without TLS stops the boot |
| `MALACHI_DASHBOARD_SECURE_COOKIE` | `false` | Say that a proxy in front serves the console over HTTPS: the session cookie is marked `Secure` and HSTS is sent although the port serves plain HTTP. Not needed when the port has TLS. A browser that reaches the port over plain HTTP refuses to store such a cookie, and its login fails |
| `MALACHI_DASHBOARD_CSP` | (strict default, see [CSP](#content-security-policy-csp)) | Replaces the Content-Security-Policy of the HTTP port. Unset or blank keeps the default; a policy with `'unsafe-inline'`, `'unsafe-eval'` or `'unsafe-hashes'` is honored but warned about at boot |
| `MALACHI_DASHBOARD_MAX_HEADER_COUNT` | `50` | Max header lines in one request; past it the node answers 431 |
| `MALACHI_DASHBOARD_MAX_HEADER_LINE_SIZE` | `10000` | Max bytes in one request or header line; past it the node answers 414 or 431. At most 1048576; a larger value falls back to the default with a warning |
| `MALACHI_DASHBOARD_MAX_HEADER_SIZE` | `32768` | Max bytes across all header names and values; past it the node answers 431. The three header limits are read when the node starts, and zero or a negative value falls back to its default with a warning |
| `MALACHI_HSTS_ENABLED` | `true` | Send HTTP Strict Transport Security where the console is reached over HTTPS |
| `MALACHI_HSTS_MAX_AGE` | `31536000` | HSTS max-age (1 year). A browser that saw it uses HTTPS alone for every port of that host name until then; serve `0` over HTTPS before turning TLS off |
| `MALACHI_HSTS_INCLUDE_SUBDOMAINS` | `false` | `true` extends HSTS to every subdomain of the console's host name |

### Disabling Authentication (NOT RECOMMENDED)

For development environments only:

```bash
docker run \
  --cap-drop ALL \
  -e MALACHI_DASHBOARD_AUTH_ENABLED=false \
  hectorcardoso/malachi:latest
```

**⚠️ WARNING**: Never disable authentication in production or internet-facing deployments.

### Permission Model

Access is by **console role** (`viewer` reads, `editor` adds storage policy changes, `admin` adds users
and ACLs), independent of the wire permissions: `produce` and `consume` grant none, and the wire `admin` is
a console `admin`. See [console roles](docs/guides/authentication.md#console-roles).

- **`/api/v1`**, **`/metrics`**, **`/topic`** and **`/rate_limits`**: `viewer` to read, except
  - **the records** of a topic (`/api/v1/records`, `/api/v1/topics/:topic/records/:cursor`): `editor`, with the topic's
    consume permission
  - **sessions, accounts, lockouts and blocked ranges**: `admin`
- **Storage policy writes**: `editor`
- **Users and ACLs**: `admin`
- **`/csrf`**, **`/login`**, **`/token`**, **`/cli/token`**, **`/logout`**, **`/health`**, **`/ready`** and the console's pages: public

### Security Headers

All HTTP responses include comprehensive security headers:

- **Content-Security-Policy (CSP)**: Prevents XSS attacks
- **X-Frame-Options**: Prevents clickjacking
- **X-Content-Type-Options**: Prevents MIME-sniffing
- **X-XSS-Protection**: Legacy XSS protection
- **Referrer-Policy**: Controls referrer information
- **Permissions-Policy**: Denies every powerful browser feature (camera, microphone, geolocation, USB, payment and the rest), none of which the console uses
- **Strict-Transport-Security (HSTS)**: Enforces HTTPS, where the console is reached over it

### CORS Configuration

For web applications accessing metrics:

```bash
docker run \
  --cap-drop ALL \
  -e MALACHI_DASHBOARD_CORS_ENABLED=true \
  -e MALACHI_DASHBOARD_CORS_ORIGINS="https://app.example.com,https://admin.example.com" \
  hectorcardoso/malachi:latest
```

With an explicit list, the request's own `Origin` is echoed back when it is on the list, and nothing is sent
when it is not: `Access-Control-Allow-Origin` carries a single origin, never the whole list. The default `*`
answers every origin. The `OPTIONS` preflight applies the same rules, so it never advertises access the real
request would be denied, and it carries the same security headers as every other response.

Only `/metrics` is a cross-origin endpoint, and a preflight for any other path is refused. Note
what that does and does not buy: CORS decides whether a browser lets a page **read** a response, not what
reaches the server. Refusing the preflight blocks the cross-origin requests that need one (a custom header, a
JSON content type), but a CORS-simple request still arrives and is processed, with its response unreadable to
the caller. What keeps such a request unprivileged is the session cookie being `SameSite=Strict`, so it is not
sent cross-origin at all.

Credentials are never part of a cross-origin exchange here: no `Access-Control-Allow-Credentials` is sent, so
a cross-origin caller authenticates with a `Bearer` token.

## 🔍 Audit Logging

Malachi includes comprehensive audit logging for security-relevant events.

### Configuration

| Environment Variable | Default | Description |
|---------------------|---------|-------------|
| `MALACHI_AUDIT_LOG_OUTPUT` | `both` (`stdout` in the Docker image) | Output mode: `file`, `stdout`, `both`, `ets_only` |
| `MALACHI_AUDIT_LOG_FILE` | `/var/log/malachi/audit.log` | Audit log file path |
| `MALACHI_AUDIT_LOG_MAX_SIZE_MB` | `1` | Max file size in MB (auto-rotation) |

### Output Modes

```bash
# File only (traditional deployments)
-e MALACHI_AUDIT_LOG_OUTPUT=file \
-e MALACHI_AUDIT_LOG_FILE=/var/log/malachi/audit.log

# Stdout only (container/cloud environments)
-e MALACHI_AUDIT_LOG_OUTPUT=stdout

# Both file and stdout
-e MALACHI_AUDIT_LOG_OUTPUT=both

# ETS only (no file/stdout, in-memory only)
-e MALACHI_AUDIT_LOG_OUTPUT=ets_only
```

### Logged Events

All events are logged in JSON format with full context:

- **Authentication**: `auth_success`, `auth_failure`, `auth_lockout`
- **Sessions**: `session_created`, `session_revoked`, `session_expired`, `session_hijack_attempt`
- **API tokens**: `api_token_created`, `api_token_revoked`
- **Dashboard**: `dashboard_access`, `dashboard_login_success`, `dashboard_auth_failure`, `dashboard_api_rate_limited`
- **Administrative**: `account_unlocked`, `user_removed`, `config_validation_failed` (an unlock or a session revocation made by an operator is recorded under the operator, with the account in `metadata.target`)

### Example Audit Log Entry

```json
{
  "timestamp": "2026-02-09T15:30:45.123Z",
  "event_id": "a1b2c3d4e5f6",
  "event_type": "dashboard_access",
  "actor": {
    "username": "admin",
    "ip": "192.168.1.100"
  },
  "action": "http_GET_/metrics",
  "result": "success",
  "metadata": {
    "path": "/metrics",
    "method": "GET"
  },
  "hostname": "malachi-prod-01",
  "node": "malachi@localhost"
}
```

### File Rotation

Audit logs automatically rotate when exceeding `AUDIT_LOG_MAX_SIZE_MB`:
- Only the most recent events are kept
- Rotation maintains valid JSON lines
- No external tools required (logrotate not needed)

### Querying Audit Logs

Via Elixir API:

```elixir
# Get recent events
Malachi.AuditLog.get_events(100)

# Get events by type
Malachi.AuditLog.get_events_by_type(:dashboard_access, 50)

# Get events by user
Malachi.AuditLog.get_events_by_user("admin", 50)

# Get statistics
Malachi.AuditLog.get_stats()
```

<a id="security-hardening"></a>

## 🛡️ Security Hardening

### Production Checklist

- [ ] **Enable TLS encryption** (`MALACHI_ENABLE_TLS=true`)
- [ ] **Use strong passwords** (min 16 characters, mix of letters/numbers/symbols)
- [ ] **Configure HTTP authentication** (never disable in production)
- [ ] **Leave TLS on for the console** (`MALACHI_DASHBOARD_TLS` unset), or put a proxy that ends TLS in front of it
- [ ] **Give secrets in files** ([Secrets from files](#secrets-from-files)), not in variables
- [ ] **Drop the Linux capabilities** of the container (`--cap-drop ALL`)
- [ ] **Restrict CORS origins** (whitelist specific domains)
- [ ] **Enable audit logging** (`MALACHI_AUDIT_LOG_OUTPUT=both`)
- [ ] **Monitor audit logs** for suspicious activity
- [ ] **Use firewall rules** to restrict access to ports 4040/4041
- [ ] **Run as non-root user** in containers
- [ ] **Keep software updated** (latest Docker image)
- [ ] **Configure rate limiting** (`MALACHI_RATE_LIMIT_ENABLED=true`)
- [ ] **Set connection limits** (adjust `MALACHI_MAX_CONN_PER_IP` and `MALACHI_MAX_TOTAL_CONN`)
- [ ] **Set the frame-size cap** for your workload (`MALACHI_MAX_FRAME_SIZE`, default 16 MiB)
- [ ] **Enable session IP binding** (`MALACHI_SESSION_IP_BINDING=true`)
- [ ] **Set memory monitoring** (`MALACHI_GC_THRESHOLD_MB` appropriate for your environment)
- [ ] **Review atom table thresholds** (adjust `MALACHI_ATOM_WARNING_THRESHOLD`)

### Content Security Policy (CSP)

The default policy allows no inline script or style, no framing, no form posting elsewhere, no `<base>` and no
plugins:

```
default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; font-src 'self'; connect-src 'self'; frame-ancestors 'none'; form-action 'self'; base-uri 'none'; object-src 'none'
```

The console carries no inline script, style or event handler: everything it loads is a file of its own, and every
file under `/assets` is named by a hash of its content, so it is cached for a year while the page itself is
revalidated on every load.

`MALACHI_DASHBOARD_CSP` replaces the policy. A value that brings back
`'unsafe-inline'`, `'unsafe-eval'` or `'unsafe-hashes'` is honored, and the node logs a warning at boot,
since it reopens the console to injected script. An empty value counts as unset.

### Rate Limiting

Logging in over HTTP is rate-limited to prevent brute-force attacks:
- Default: 10 attempts per 60 seconds per IP
- Failed attempts trigger account lockout (configurable)
- The limit applies to the `/login` and `/token` endpoints and to tokens (cookie or Bearer) that do not validate

Requests with a valid session spend a separate budget, 300 per 60 seconds per session by default, so
operators behind one address do not share a limit and a busy console never locks anyone out of logging
in. See [Rate Limiting](docs/RATE_LIMITING.md).

### Security Metrics

Monitor security metrics via `/metrics` endpoint:

```bash
curl -H "Authorization: Bearer $TOKEN" http://localhost:4041/metrics | jq '.system.security'
```

Returns:
```json
{
  "failed_auth_attempts": 5,
  "account_lockouts": 1,
  "active_sessions": 12,
  "dashboard": {
    "auth_success": 150,
    "auth_failed": 5,
    "auth_blocked": 2
  }
}
```

<a id="client-protocol"></a>

## 📡 Client protocol

External clients connect to port 4040 and speak a compact **binary protocol** (`Malachi.Wire`). Every
message is a length-prefixed frame:

```
Frame:     <<len::32, body>>
Request:   <<api_key::16, correlation_id::32, payload>>
Response:  <<correlation_id::32, error_code::16, payload>>   # error_code 0 = ok, 1 = error (reason string)
```

`correlation_id` lets a client pipeline (match each response to its request). `api_key` selects the
operation:

| api_key | operation               | notes                                                                       |
|--------:|-------------------------|-----------------------------------------------------------------------------|
| 0       | `auth`                  | **a required first frame**: `username`/`password` → session token           |
| 1       | `create_topic`          | topic name + keyspace bits (the server ignores the bits and picks the size) |
| 2 to 6  | retired                 | the legacy data keys, answered `unknown_api_key`; never reused              |
| 7       | `leave_group`           | remove a member from its group (fast rebalance on clean shutdown)           |
| 8       | `create_user`           | admin                                                                       |
| 9       | `delete_user`           | admin                                                                       |
| 10      | `change_password`       | admin                                                                       |
| 11      | `list_users`            | admin                                                                       |
| 12      | `mtls_auth`             | first frame, authenticates from the verified client certificate             |
| 13      | `token_auth`            | first frame, authenticates with a signed JWT (OIDC)                         |
| 14      | `grant_acl`             | admin, per-topic ACLs                                                       |
| 15      | `revoke_acl`            | admin                                                                       |
| 16      | `list_acls`             | admin                                                                       |
| 17      | `define_policy`         | admin, storage policies                                                     |
| 18      | `delete_policy`         | admin                                                                       |
| 19      | `list_policies`         | admin                                                                       |
| 20      | `bind_topic_policy`     | admin                                                                       |
| 21      | `get_topic_policy`      | admin                                                                       |
| 22      | `set_role`              | admin, console roles                                                        |
| 23      | `list_users_with_roles` | admin                                                                       |
| 24      | `cluster_state`         | every broker with its status and advertised address, and the vnodes         |
| 25      | `topic_routes`          | a topic's ranges, each with its active segment and primary                  |
| 26      | `open_stream`           | a producer stream on one range, with a window the broker grants             |
| 27      | `append`                | one sequenced batch on a producer stream; answered by `append_ack` pushes   |
| 28      | `close_stream`          | ends a producer or consume stream                                           |
| 29      | retired                 | the former `open_consume`, answered `unknown_api_key`; never reused         |
| 30      | `consume_ack`           | the raw position a consume stream read up to; returns credit                |
| 31      | retired                 | the former `fetch_range`, answered `unknown_api_key`; never reused          |
| 32      | `join_group`            | a member's ranges, generation and session                                   |
| 33      | `group_heartbeat`       | keeps a member alive within its session, reports a rebalance                |
| 34      | `commit_offsets`        | checkpoints a member's position token in each of its ranges                 |
| 35      | `purge_topic`           | admin, moves a topic's logical start up to a time, position or group commit |
| 39      | `open_consume`          | a consume stream on one range, with a credit window in records              |
| 40      | `fetch_range`           | one page of one range, waiting up to `wait_ms` for records                  |

The server pushes three kinds of frame on an open stream, in the response envelope with the correlation id
of the request that opened it: `append_ack`, `moved` and `records`.

The admin api_keys (users 8 to 11, per-topic ACLs 14 to 16, storage policies 17 to 21, console roles 22
and 23, the manual purge 35, the legal hold 36 to 38) require the `:admin` permission; see the
[per-topic ACLs](docs/guides/per-topic-acls.md), [per-topic retention](docs/guides/per-topic-retention.md),
[purging a topic](docs/guides/purging-a-topic.md) and [legal hold](docs/guides/legal-hold.md) guides.

Keys 24 to 34, 39 and 40 are the NorthGuard data path, the only keys that write and read records: routing (`cluster_state`, `topic_routes`),
producer streams with a broker-defined window (`open_stream`, `append`, `close_stream`), per-range consume
streams that carry each record's offset (`open_consume`, `consume_ack`, `fetch_range`), and group
membership beside the data path (`join_group`, `group_heartbeat`, `commit_offsets`), with records in
batches (`Malachi.Wire`, `Malachi.Wire.Batch`, `scripts/lib/wire.js`). An append's batch is zstd compressed
or not (codec `none`), and the server refuses one whose records inflate past
`MALACHI_MAX_INFLATED_BATCH_BYTES` (16 MiB by default). A page carries stored batches as they are on disk where it can,
in a codec the reader said it accepts, and otherwise a batch the server built, with codec `none`. Any
authenticated session gets `cluster_state`: every broker with its status and the address it advertises
(`MALACHI_ADVERTISED_HOST`), the vnodes, and that the stream keys are served (always, on this release; a node of a release before
it says whether its `producer_streams` cluster flag is on). `topic_routes` answers anyone holding `:produce` or
`:consume` on the topic; `open_stream`, `append` and `close_stream` serve producer streams to anyone holding
`:produce` on it, opened on the node that leads the range's active segment (another node answers `moved`,
and routes that differ from the vnode's `stale_routes`), with a window in appends and inflated bytes that
the broker grants at the handshake (capped by `MALACHI_STREAM_MAX_WINDOW_APPENDS` and
`MALACHI_STREAM_MAX_WINDOW_BYTES`) and adjusts on every ack, and a `moved` push when the segment seals,
fails over or the range splits. Only the segment's leader answers an append: one refused `not_primary` or
`sealed` stored nothing, and a client sends it again where the routes now say, as both load generators
do. `open_consume`,
`consume_ack` and `fetch_range` serve a range's records to anyone holding `:consume` on the topic, from
the same node: a consume stream pushes pages of records a replication quorum acknowledged (those written
through this node's producer streams as their appends are acknowledged, those another node wrote once their
segment seals; after the node restarts, an active segment's records once the next append there is
acknowledged or it seals, while a position read before the restart is still taken and waits), each with its position in the range's history (ancestors first), within a credit window in records that `consume_ack`
returns, and gets `moved` when the range splits or merges or its next segment opens on another node; `fetch_range` answers one page, waiting up to
`wait_ms` for records. One connection can hold producer and consume streams at once. `join_group`,
`group_heartbeat` and `commit_offsets` answer anyone holding `:consume` on the topic, from the topic's group
coordinator on any node: a member's ranges, its generation and the session it must heartbeat within
(`MALACHI_GROUP_SESSION_MS`); a heartbeat reports a rebalance. A commit is fenced per range: a member may
commit a range it holds at any generation from the one it was handed that range at, so a rebalance that
moves other members' ranges leaves its checkpoints alone (`not_assigned` for a range it does not hold,
`stale_generation` for a generation older than its hand-over, `unknown_member` for one evicted). The
control plane, which orders every commit, refuses one below a generation the range was already committed
at through these keys, so an owner's commit that reaches it after the range's next owner committed is
refused too. A generation carries the group's epoch, which the control
plane raises each time a coordinator opens the group; a commit at an epoch another coordinator has since
superseded is refused, and that coordinator opens the group again, so its members learn a new generation
on their next heartbeat. A connection's commits land in the order it sent them. The group keys need the control
plane at machine version 8 and answer `unsupported` below it. `leave_group` (7) takes a member out;
closing a consume stream does not.

Every record on the stream keys has a raw position, `{source_index, offset}` in its range's history: in a page of
stored batches it is the batch's first offset plus the record's place in it, and in a page the server built it travels
with the record. Every page has an opaque token for where the next one starts: `consume_ack` takes the raw
position, while the start of a read and `commit_offsets` take a token, which a broker refuses
`invalid_position` when it is not one it minted for that range or for an ancestor whose keys hold the
range's (see `Malachi.Wire` and `Malachi.Position`). Permissions (`:produce`/`:consume`) are enforced per operation against the
authenticated session. A group member reads its ranges on `fetch_range` or on consume streams, which carry
no group: it stays alive by `group_heartbeat` within its session, not by reading, and a consume stream
that closes or drops leaves it in the group. A member's coordination is owned by one node (the leader of
the topic's vnode); during a leadership failover a member request may briefly get `not_owner`, which is
transient: the reference client backs off and retries (the server re-resolves the new leader).

### Reference client (Node.js)

`scripts/` ships a dependency-free Node.js reference client that speaks the protocol above:

- `scripts/lib/wire.js`: the binary codec, a direct port of `Malachi.Wire` (framing, envelope, records).
- `scripts/lib/client.js`: a connection that multiplexes requests by `correlation_id` and routes the
  frames of an open stream (producer or consume) to its handlers.
- `scripts/lib/router.js`, `producer.js`, `fetcher.js`, `consumer.js`, `group_member.js`: the routing
  client, which reads the cluster state and the topic's routes and talks to the broker that leads each
  range, and a consumer group member over the group keys.
- `scripts/producer.js` / `consumer.js` / `subscriber.js`, CLIs for append, pull, and server-push.

```bash
# append 100 records to a topic (creating it first)
node scripts/producer.js orders 100 --create

# pull as a member of a consumer group, from its checkpoint, long-polling for new records
node scripts/consumer.js orders --group workers --follow

# parallel consumption: several members of one group each get a disjoint share of the ranges
node scripts/consumer.js orders --group workers --member c1 &
node scripts/consumer.js orders --group workers --member c2 &

# server-push streaming (one consume stream per range, credit-windowed acks)
node scripts/subscriber.js orders --group live

# parallel server-push: several members of one group, each streaming a disjoint share
node scripts/subscriber.js orders --group live --member s1 &
node scripts/subscriber.js orders --group live --member s2 &

# end-to-end demo (append, then stream while producing)
bash scripts/streaming-demo.sh
```

Default credentials: `producer`/`producer123` (produce + create-topic), `consumer`/`consumer123`
(consume), `app`/`app123` (both). Override with `MALACHI_USER`/`MALACHI_PASS`; point at another server
with `MALACHI_HOST`/`MALACHI_PORT`. The same flow is exercised in-VM by `Malachi.Test.TCPHelper`
(`test/support/tcp_helper.ex`).

### Load test

`scripts/loadtest.js` is a load generator built on the same client, in two modes. **Closed-loop**
(default) runs N connections in a tight `op → await` loop to find the ceiling and the latency at
saturation. **Open-loop** (`--rate <rps>`) fires requests at a fixed arrival rate and measures latency
from each request's *scheduled* time: correcting coordinated omission, so a stall shows up as latency on
the requests that queued behind it. Both report throughput (ops/s, records/s, MB/s) and latency
percentiles (p50/p90/p95/p99).

```bash
# closed-loop: max produce throughput, 20 connections for 10s
node scripts/loadtest.js --scenario produce --connections 20 --duration 10

# open-loop: hold 1500 req/s and see the coordinated-omission-corrected latency
node scripts/loadtest.js --scenario produce --rate 1500 --duration 10

# fetch a 50k-record backlog, 200 records/pull
node scripts/loadtest.js --scenario fetch --prepopulate 50000 --max 200

# server-push streaming throughput
node scripts/loadtest.js --scenario stream --connections 4 --window 500

# mixed produce+fetch under contention, 512-byte records
node scripts/loadtest.js --scenario mixed --connections 20 --record-size 512 --json

# seeded, realistic JSON values instead of one repeated byte (also: --payload random)
node scripts/loadtest.js --scenario produce --batch 100 --payload json --payload-seed 7
```

Latency is stored in a bounded reservoir (percentiles stay representative on long runs while min/max
remain exact). `--help` lists every flag.

> **Note on zero-copy:** all throughput numbers published for Malachi so far were measured WITHOUT
> the zero-copy consume optimization (`:file.sendfile` on the fetch path is a planned future
> optimization, not yet implemented; it would first require aligning the wire fetch encoding with the
> on-disk frame, see `benchmark/README.md`). Produce numbers are unaffected; read-side numbers have
> headroom once it lands.

## 🛠️ Development

### Prerequisites

- Elixir 1.19+
- Erlang/OTP 28+

**Note**: `mix.exs` requires `~> 1.19`, so earlier Elixir versions do not compile. OTP 28 is what CI and the
Docker image build against; older OTP releases are not tested or supported.

### Initial Setup

After cloning the repository, run the setup script to install git hooks:

```bash
./scripts/setup-dev.sh
```

This will:
- Download a pinned [Lefthook](https://github.com/evilmartians/lefthook) release into `.lefthook/bin/`
  (gitignored) and verify its SHA-256 before running it, with no `sudo` and no package manager
- Configure a pre-commit hook that runs `mix format`
- Ensure all developers have consistent git hooks

Prefer to manage Lefthook yourself? Skip the script and run `lefthook install` from the repository root. See
[docs/HOOKS.md](docs/HOOKS.md) for how the install is verified and how to bump the pinned version.

The pre-commit hook runs `mix format` and re-stages any `.ex`/`.exs` files it reformats. To skip: `git commit --no-verify`

### Run Locally

```bash
mix deps.get
mix run --no-halt
```

### Run Tests

```bash
mix test
```

### Build Docker Image Locally

```bash
make docker-build
make docker-run
```

### Available Make Commands

```bash
make build          # Install deps and compile
make run            # Run locally
make test           # Run tests
make release        # Build production release
make docker-build   # Build Docker image
make docker-run     # Run Docker container
make docker-stop    # Stop Docker container
make docker-push    # Push to Docker Hub
make compose-up     # Start with docker-compose
make compose-down   # Stop docker-compose
make clean          # Clean build artifacts
```

### Code Quality Checks

```bash
# Format code
mix format

# Check formatting
mix format --check-formatted

# Run static analysis
mix credo --strict

# Check for security issues
mix deps.audit

# Check for unused dependencies
mix deps.unlock --check-unused
```

### CI/CD

The project uses GitHub Actions for continuous integration:

- ✅ **Automated Tests** - Run on every commit
- ✅ **Elixir/OTP Version** - Tested on Elixir 1.19 / OTP 28
- ✅ **Code Quality** - Credo, formatting, security checks
- ✅ **Docker Build** - Verified on every PR
- ✅ **Automatic Releases** - On a merge users act on (feat, fix, perf, dependencies), with grouped notes
- ✅ **Security Scanning** - Gitleaks, Trivy, Sobelow on every PR
- ✅ **Performance Benchmarks** - Automated regression detection on PRs
- ✅ **Daily Security Scans** - Scheduled vulnerability scanning (2 AM UTC)

See [the CI workflow](.github/workflows/ci.yml) for details.

## 🌍 Internationalization (i18n)

Malachi supports **Brazilian Portuguese (pt_BR)** and **American English (en_US)**.

### Configuration

```elixir
config :malachi, locale: "pt_BR"
```

### Runtime Change

```elixir
Malachi.I18n.set_locale("en_US")
Malachi.I18n.locale()
```

## 📊 User Management (Elixir)

```elixir
Malachi.Auth.list_users()
Malachi.Auth.add_user("myuser", "mypass", [:produce, :consume])
Malachi.Auth.remove_user("myuser")
Malachi.Auth.change_password("myuser", "newpass")
```

## 🏗️ Architecture

Malachi follows the public design of LinkedIn's NorthGuard log storage, implemented independently in Elixir/OTP.
Malachi is not affiliated with or endorsed by LinkedIn.

- **Control plane**: topic/range/segment metadata as a deterministic state machine, replicated per vnode by Raft (`ra`) and sharded across vnodes by topic.
- **Data plane**: a `Log` of `segments` per range, replicated across nodes and acknowledged once a majority of a segment's replicas has fsynced the batch ([what an acknowledgement covers](docs/ARCHITECTURE.md#what-an-acknowledgement-covers)); placement is HRW/rendezvous and rack-aware.
- **Membership**: SWIM (gossip with suspicion) for failure detection; self-healing re-replicates segments and promotes primaries on node loss.
- **Client**: a compact binary protocol over TCP; a routing client reads the cluster state and the topic's routes, then writes and reads each range at the broker that leads it.

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the full design.

## 📄 License

MIT License

## 🤝 Contributing

We welcome contributions! Please follow these guidelines:

### Before You Start

1. Check existing issues and PRs
2. Discuss major changes in an issue first
3. Read [the CI workflow](.github/workflows/ci.yml)

### Development Process

1. **Fork** the repository
2. **Create** a feature branch from the release branch of the issue's milestone
   (`git checkout -b feat/amazing-feature origin/release/vX.Y.Z`), or from `main` for a hotfix
3. **Make** your changes with tests
4. **Run** quality checks:
   ```bash
   mix format
   mix test
   mix credo --strict
   ```
5. **Commit** using [Conventional Commits](https://www.conventionalcommits.org/):
   ```bash
   git commit -m "feat: add amazing feature"
   ```
6. **Push** to your fork (`git push origin feat/amazing-feature`)
7. **Open** a Pull Request into that release branch (or `main` for a hotfix); see
   [Releases](https://github.com/malachi-hq/malachi/blob/main/CONTRIBUTING.md#releases)

### PR Requirements

- ✅ **Tests** - All new features must include tests
- ✅ **Documentation** - Update relevant docs
- ✅ **CI Passing** - All checks must pass
- ✅ **Conventional Commits** - Follow commit format
- ✅ **Code Review** - Address review feedback

### Commit Message Format

```
<type>: <description>

Examples:
- feat: add TLS support
- fix: resolve authentication bug
- docs: update README
- test: add unit tests for Auth module
- chore: update dependencies
```

**Types:**
- `feat:` - New feature (→ minor release)
- `fix:` - Bug fix (→ patch release)
- `perf:` - Performance (→ patch release)
- `docs:` - Documentation (no release)
- `test:` - Tests (no release)
- `refactor:` - Code refactoring (no release)
- `chore:` - Maintenance (no release; `chore(deps):` and `chore(docker):`, what the image ships, → patch release)

**Breaking Changes:**
- Add `!` after the type (`feat!: ...`) or the `major` label

## 📋 Input validation

Malachi validates untrusted input at the connection boundary: a malformed frame is answered with an
error, never a crash.

**Topic names**: an allowlist that is path-traversal safe (a topic name becomes an on-disk directory
name): allowed characters `A-Z a-z 0-9 . _ -`, non-empty, and never `.` or `..`. Enforced
deterministically in the control plane (`Malachi.Metadata`), so it holds identically on every replica.
`create_topic` also refuses a new topic whose name is over 200 bytes, which leaves room in the directory
name for the range and the segment; for one that exists it answers `already_exists`, as for any other, up to
255 bytes. No topic can hold a record under a longer name, and it is refused without asking the control plane.

```
valid:    orders   user.events   app-logs_v2   api.v1.payments
invalid:  "my topic" (space)   api/v1/events (slash)   user:session (colon)   ""   .   ..
```

**Names of users, groups and members**: 1 to 255 bytes of UTF-8 text with no control, format, line separator
or paragraph separator character (spaces are fine). `create_user` answers `invalid_request` to any other, and
`join_group` answers `invalid_group` or `invalid_member`. A group that already exists under another name goes
on joining and committing under it; while a vnode split moves its topic, a join may answer `invalid_group`
until the node has the new ring. In a path of the HTTP API a name is percent-encoded
(`/users/billing%20team`).

**Frame size**. The binary protocol rejects a frame whose declared length exceeds `:max_frame_size`
(application config, default 16 MiB) **at the 4-byte length prefix**, before the body is buffered, so a
hostile length prefix cannot exhaust memory.

**Records**: a record's value is arbitrary bytes (non-UTF-8 survives the round trip); headers are
key/value byte-string pairs. Both are bounded by the frame cap, and records carry no client-visible offset.
Two header names are reserved: `malachi-ttl-ms`, how long the message is worth delivering, and
`malachi-expires-at-ms`, the expiry the broker stamps from it (see
[Messages that expire](docs/guides/produce-and-consume.md#messages-that-expire)).

The underlying security infra: authentication (Argon2), rate limiting, connection limits, account
lockout, audit logging, is covered above and in [SECURITY.md](SECURITY.md).

## 🔖 Versioning

This project uses [SEMVER](https://semver.org/) with automated releases.

A release gathers the issues of a milestone `vX.Y.Z` on the branch `release/vX.Y.Z`, and its merge into
`main` publishes exactly `X.Y.Z`; a hotfix (labelled `bug`) publishes a patch, and no other merge publishes
anything (see [Releases](https://github.com/malachi-hq/malachi/blob/main/CONTRIBUTING.md#releases)). The
version must be at least what the changes it holds need, from each pull request's title:

- **Patch**: `fix:`, `perf:`, `revert:`, `chore(deps):`, `chore(docker):`
- **Minor**: `feat:`
- **Major**: `!` after the type (`feat!:`) or the `major` label

Documentation, CI, test and refactoring changes need no version of their own and are listed in the
release's notes, grouped by type, one entry per pull request. The `main` and `sha-<commit>` image tags follow every
merge into `main`.

See [CHANGELOG.md](CHANGELOG.md) or the [GitHub Releases](https://github.com/malachi-hq/malachi/releases) for
the per-version change history, with upgrade notes where a release needs them.