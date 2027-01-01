# Malachi

[![GitHub](https://img.shields.io/github/v/release/HectorIFC/malachi?label=GitHub)](https://github.com/malachi-hq/malachi)
[![Docker Pulls](https://img.shields.io/docker/pulls/hectorcardoso/malachi)](https://hub.docker.com/r/hectorcardoso/malachi)
[![Docker Image Size](https://img.shields.io/docker/image-size/hectorcardoso/malachi/latest)](https://hub.docker.com/r/hectorcardoso/malachi)
[![License](https://img.shields.io/github/license/HectorIFC/malachi)](https://github.com/malachi-hq/malachi/blob/main/LICENSE)

**Malachi** is an open-source, 100% Elixir independent implementation inspired by the public design of LinkedIn's **NorthGuard** log storage: a CP, horizontally-scalable **log broker**. Malachi is not affiliated with or endorsed by LinkedIn. Clients speak topics, keys, and positions in a range's history, never a fixed partition count, so the broker can split and restripe its storage underneath without breaking them. The control plane is replicated by quorum (Raft via `ra`).

## Features

- 🚀 **Append-only log on disk** - CRC-checked segments, sharded into ranges the broker restripes online
- 🔐 **TLS/SSL Support** - Secure connections with certificate-based auth
- 📊 **Web Console** - Topics, ranges, segments, consumers, records and signals in the browser
- ⌨️ **Terminal Interface** - The same sections over SSH, with `malachi-tui`, which the image carries
- 🔄 **Consumer groups and streaming** - Server-committed positions, plus server-push with credit-based flow control
- 🌐 **Multi-language Support** - i18n support (en_US, pt_BR)
- 🐳 **Production Ready** - Alpine-based image for minimal attack surface
- 🏗️ **Multi-Architecture** - Supports AMD64 and ARM64 (Apple Silicon, AWS Graviton)

---

## Quick Start

### Pull the image

```bash
docker pull hectorcardoso/malachi:latest
```

### Run with default settings

```bash
docker run \
  --cap-drop ALL \
  --name malachi \
  -p 127.0.0.1:4040:4040 \
  -p 127.0.0.1:4041:4041 \
  -e MALACHI_ADMIN_PASS="your_secure_password" \
  -e MALACHI_REQUIRE_TLS=false \
  -e MALACHI_ADVERTISED_HOST=127.0.0.1 \
  hectorcardoso/malachi:latest
```

Three parts of that command are not decoration. The image runs the production release, and production
requires TLS unless told otherwise, so without `MALACHI_REQUIRE_TLS=false` the container exits at
once with `TLS certificate file not configured`. And because it is then serving plaintext, the ports
are bound to `127.0.0.1`: a bare `-p 4040:4040` publishes on every interface your machine has, which
on a shared network hands out an unencrypted broker. Change the prefix deliberately, with TLS and
real credentials, rather than by deleting it. See [TLS Configuration](#tls-configuration). And a client
reads the cluster's routes first and then connects to the address each broker advertises
(`MALACHI_ADVERTISED_HOST`, with `MALACHI_ADVERTISED_PORT` when it differs from the listener's port):
left unset, a single node advertises its node name's host, the container's hostname, which a client on
your machine cannot resolve.

**Note**: The image automatically detects your platform (AMD64 or ARM64) and uses the appropriate build.

### Open the web console

Open [http://localhost:4041](http://localhost:4041) in your browser.

Or stay in the terminal. This shows an address to approve the login at, and takes the code the page gives:

```bash
docker exec -it malachi malachi-tui http://127.0.0.1:4041 --login-url http://localhost:4041
```

On a node with TLS both addresses are `https`, with a host the certificate names, and `--ca-file` takes the CA when it is
your own: see [the terminal interface](guides/terminal-ui.md#over-https).

---

## Supported Platforms

| Architecture | Status | Notes |
|--------------|--------|-------|
| `linux/amd64` | ✅ Supported | x86_64 (Intel/AMD) |
| `linux/arm64` | ✅ Supported | Apple Silicon (M1/M2/M3), AWS Graviton |

---

## Supported Tags

| Tag | Description |
|-----|-------------|
| `latest` | Latest release |
| `X.Y.Z` | Specific version (e.g., `0.2.0`) |
| `X.Y` | Latest patch of minor version (e.g., `0.2`) |
| `X` | Latest minor of major version (e.g., `0`) |
| `alpine` | Alpine Linux base |
| `main` | The tip of the main branch, released or not |
| `sha-<commit>` | The main branch at that commit |

---

## Configuration

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `MALACHI_TCP_PORT` | `4040` | TCP server port for clients |
| `MALACHI_DASHBOARD_PORT` | `4041` | HTTP port: web console, health and metrics |
| `MALACHI_LOCALE` | `en_US` | Language (`en_US`, `pt_BR`) |
| `MALACHI_REQUIRE_TLS` | `true` | TLS on both ports, the broker's and the console's. `false` serves plaintext. The image runs the production release, which ignores `MALACHI_ENABLE_TLS`. |
| `MALACHI_DASHBOARD_TLS` | *(follows the node's TLS)* | `false` keeps plain HTTP on the HTTP port of a node with TLS, for a proxy that ends TLS in front of it. |
| `MALACHI_DASHBOARD_SECURE_COOKIE` | `false` | Say that a proxy in front serves the console over HTTPS; see the note on proxies below. |
| `MALACHI_ADMIN_PASS` | *(generated)* | Admin password; if unset, a random one is generated and logged on first boot. Without a persistent ra volume, this happens again on every restart. See Users and credentials. |
| `MALACHI_ADMIN_PASS_FILE` | *(none)* | A file to read the password from instead. Every secret has this form; see Users and credentials. |
| `MALACHI_LOG_DATA_DIR` | *(tmp)* | Directory for the durable log segments. Must be an absolute path on a volume; see Data Persistence. |
| `MALACHI_RA_DATA_DIR` | *(tmp)* | Directory for the ra log (users, ACLs, lockouts). Must be an absolute path on a volume; see Data Persistence. |

### Data Persistence

The broker keeps its log segments and its ra log (which holds the control plane: topics, segments,
consumer group positions, user credentials, ACLs, and lockouts) on disk. **With no volume, both default to
a path under `/tmp` and are lost on every restart.** Point the two directories at a persistent volume
mounted at `/app/data`, which the image already owns, and give the container a fixed hostname: the release
names the node after it, and `ra` keeps the control plane under the node name, so a container recreated
with a new hostname would come back with no control plane for the segments on its volume (it refuses to
start rather than delete them; see *Recovering a single node* in the operations guide):

```bash
docker run \
  --cap-drop ALL \
  --name malachi \
  --hostname malachi \
  -p 127.0.0.1:4040:4040 \
  -p 127.0.0.1:4041:4041 \
  -e MALACHI_ADMIN_PASS="your_secure_password" \
  -e MALACHI_REQUIRE_TLS=false \
  -e MALACHI_ADVERTISED_HOST=127.0.0.1 \
  -e MALACHI_LOG_DATA_DIR=/app/data/log \
  -e MALACHI_RA_DATA_DIR=/app/data/ra \
  -v malachi-data:/app/data \
  hectorcardoso/malachi:latest
```

In production these must be absolute paths: a relative value is rejected at boot, because it would resolve
against the working directory and put durable data back on ephemeral storage. The bundled
[`docker-compose.yml`](https://github.com/malachi-hq/malachi/blob/main/docker-compose.yml) and the
Kubernetes manifest use these same paths.

### TLS Configuration

```bash
docker run \
  --cap-drop ALL \
  --name malachi \
  -p 4040:4040 \
  -p 127.0.0.1:4041:4041 \
  -e MALACHI_ADMIN_PASS_FILE=/run/secrets/admin-pass \
  -e MALACHI_TLS_CERTFILE=/app/priv/cert/server.crt \
  -e MALACHI_TLS_KEYFILE=/app/priv/cert/server.key \
  -e MALACHI_ADVERTISED_HOST=broker.example.com \
  -v /path/to/secrets:/run/secrets:ro \
  -v /path/to/certs:/app/priv/cert:ro \
  hectorcardoso/malachi:latest
```

The paths are given explicitly because there is no default for them: mounting the files somewhere the
server might look is not enough, and a run that only mounts them exits at boot with `TLS certificate
file not configured`. `MALACHI_TLS_CACERTFILE` is the optional third, for verifying client
certificates.

Both ports serve TLS with that certificate, so the console is at `https://broker.example.com:4041` and answers nothing
over plain HTTP. Name in the certificate every host a client or a browser dials. The console never asks a browser for a
certificate, whatever 4040 asks of its clients.

The two ports are bound differently on purpose all the same: 4040 is for every client, while 4041 carries the operator
console and an API that changes the cluster. Widen its binding only as far as the people who operate it.

**Behind a proxy that ends TLS.** The proxy may speak HTTPS to 4041, and then there is nothing to set. If it speaks plain
HTTP to it, set `MALACHI_DASHBOARD_TLS=false`, which every boot warns about, and `MALACHI_DASHBOARD_SECURE_COOKIE=true`.
The second says what the node cannot see, that the browser reaches the proxy over HTTPS: with it the session cookie is
`Secure` and HSTS is sent. Leave it off for a console reached directly over plain HTTP, because a browser refuses to
store a `Secure` cookie served that way: the login page's CSRF cookie is dropped with the session one, and every login is
refused with "This login did not come from the console's login page", however often the page is reloaded. The boot log
states which of the two is in effect, and a proxy that forwards `X-Forwarded-Proto: http` gets a warning on each such
login.

**HSTS lasts.** A browser that saw the header uses HTTPS alone, for a year, for every port of that host name, and there is
no way back from its side. Before you turn the console's TLS off, serve `MALACHI_HSTS_MAX_AGE=0` over HTTPS until the
browsers have been back.

The mounted files are read at boot and validated then, so a certificate that is expired or unreadable
stops the container rather than being discovered by a client later.

---

## Docker Compose

```yaml
version: '3.8'

services:
  malachi:
    image: hectorcardoso/malachi:latest
    container_name: malachi
    ports:
      - "4040:4040"  # TCP server
      - "4041:4041"  # Web console, health, metrics
    environment:
      - MALACHI_LOCALE=en_US
      - MALACHI_LOG_DATA_DIR=/app/data/log
      - MALACHI_RA_DATA_DIR=/app/data/ra
    volumes:
      - malachi-data:/app/data
    restart: unless-stopped

volumes:
  malachi-data:
```

The image ships its own `HEALTHCHECK` (probing `/health` on `127.0.0.1:4041`, over HTTP and then HTTPS), so the
service needs no `healthcheck:` block. To change only its timings, give `interval`, `timeout`, `retries` or `start_period`
without a `test`, and Docker keeps the image's probe.

> These compose defaults are fine for test and development; tune them conservatively for production.

Two ready-made stacks live in the repository, and both go further than the snippet above.

### Single node, observable

```bash
docker compose up -d
deploy/prometheus/create-token.sh   # once: gives Prometheus the credential it scrapes with
```

A broker plus **Jaeger** and **Prometheus**, so the thing you just started is one you can watch:

| What | Where |
|------|-------|
| Broker (binary protocol) | `localhost:4040` |
| Web console | http://localhost:4041 |
| Traces | http://localhost:16686 |
| Metrics | http://localhost:9090 |

Produce a little traffic and a produce shows up in Jaeger as a **distributed trace**: `malachi.produce`
at the root, `malachi.broker.produce` under it, and `malachi.replication.commit` under that, carrying
the topic, the record count and the byte count. Tracing is off by default everywhere else, because the
sampler dropping every span is what makes `Tracer.with_span` free on the produce path; this stack sets
`MALACHI_TRACING_ENABLED=true` and samples everything, which is right for watching a trickle and wrong
for a busy node (use `MALACHI_TRACING_SAMPLE_RATIO` there).

The metrics side needs that second command because `/metrics` takes a credential. The script creates a
read-only [API token](guides/authentication.md#api-tokens) inside the node and writes it to a volume that
only Prometheus keeps mounted, and reads through `credentials_file`. **Until it has run, the Malachi target is down**
on http://localhost:9090/targets. Token and volume outlive restarts, so it is needed again only after
`down -v`; running it again replaces the token, and Prometheus picks the new one up on its next scrape.

An earlier release did this with a `metrics-token` sidecar that held the admin password and logged in again
every half hour. The script removes its container if it is still running; until it has, that sidecar keeps
overwriting the file.

### Durable cluster, observable

```bash
. scripts/cluster_dist_lib.sh   # in bash
cluster_dist_setup "$PWD/tmp/dist/durable"          # a cookie and TLS certificates for this cluster
cluster_secrets_setup "$PWD/tmp/secrets/durable"    # the cookie and the users' passwords, in files
docker compose -f docker-compose.cluster-durable.yml up -d
deploy/prometheus/create-token.sh --cluster   # once, in the same shell
```

The nodes refuse a committed cookie and plaintext distribution, so `cluster_dist_setup` makes a random cookie and
the distribution certificates the compose file mounts at `/dist`. `cluster_secrets_setup` writes the cookie and a
password for each user to `tmp/secrets/durable/files`, which the nodes read through the `_FILE` variables: the
admin's is in `admin-pass`. It keeps the files that are already there, so the accounts of the volumes stay valid; set
`MALACHI_ADMIN_PASS` before the first call to choose the password. Every setup makes new certificates: keep the shell
that set them up for the cluster's `docker compose` commands, or set up again and recreate all three nodes together
(`up -d --force-recreate`).

Volumes made by an earlier release keep their accounts and passwords, so the random ones of the first
`cluster_secrets_setup` would not log in. Before that first call, export the passwords in use in `MALACHI_ADMIN_PASS`,
`MALACHI_PRODUCER_PASS`, `MALACHI_CONSUMER_PASS` and `MALACHI_APP_PASS`. If you never set them, they are the old defaults:
`malachi-local-only-admin`, `-producer`, `-consumer` and `-app`. Change them afterwards: they are public.

Three brokers forming one replicated control plane at replication factor 3, each on its own named
volume, plus the same Jaeger and Prometheus. Restart the whole thing and the data is still there,
which is the difference between this and `docker-compose.cluster.yml`: that one exists for benchmarks
and keeps its data on tmpfs so fsync cost stays uniform across runs, and tmpfs is remounted empty on
every restart.

Only node 1 publishes to the host. A client bootstraps from any node and then connects to the broker
that leads each range, at the address that broker advertises: here `malachi1`, `malachi2` and
`malachi3` (`MALACHI_ADVERTISED_HOST`), names only the compose network resolves. So run clients on that
network; one on your machine can read the routes through node 1 but cannot reach the brokers they name.
To drive the cluster from outside, publish every node's port and advertise addresses your machine
resolves (`MALACHI_ADVERTISED_HOST`, and `MALACHI_ADVERTISED_PORT` for a port published under another
number). Every write is quorum-replicated across all three. Prometheus scrapes all three,
because most Malachi series are per-node facts (BEAM memory, connections, the integrity scrub's
progress over *that* node's disk) and scraping one would report a third of the cluster while looking
complete. One API token serves the three, since tokens are replicated with the users, and the three targets
share one job: `job` is `malachi` on each and `node` tells them apart. Releases that scraped with sessions had
one job per node (`malachi1` to `malachi3`), so a saved query that selects by `job` there selects by `node` now.

The single-node stack ships with placeholder credentials in a public file, and both set `MALACHI_REQUIRE_TLS=false`
and run Jaeger and Prometheus with no authentication of their own. Every port they publish is bound
to `127.0.0.1` because of that combination rather than in spite of it: on `0.0.0.0` these files would
hand anyone who can route to the host a plaintext broker whose password is on GitHub, plus every trace
it has recorded.

Undoing that takes three separate things, and the middle one is easy to miss:

```bash
MALACHI_ADMIN_PASS="$(openssl rand -base64 32)" \
MALACHI_REQUIRE_TLS=true \
  docker compose -f docker-compose.yml -f docker-compose.tls.yml up -d
```

Real passwords in the environment. `MALACHI_REQUIRE_TLS=true`, which is **not** implied by setting the
certificate paths: with the flag left at `false` the broker reads those files and still serves
plaintext, a security setting failing in the shape that looks configured. And the certificates, which are in a
`docker-compose.tls.yml` of your own, because their paths resolve inside the container and because Prometheus has to
follow: with TLS on, port 4041 answers HTTPS alone.

```yaml
services:
  malachi:
    environment:
      - MALACHI_TLS_CERTFILE=/certs/server.crt
      - MALACHI_TLS_KEYFILE=/certs/server.key
    volumes:
      - /etc/malachi/certs:/certs:ro
  prometheus:
    volumes:
      - ./prometheus-tls.yml:/etc/prometheus/prometheus.yml:ro
      - /etc/malachi/certs/ca.crt:/etc/prometheus/malachi-ca.crt:ro
```

`prometheus-tls.yml` is a copy of `deploy/prometheus/single-node.yml` whose `malachi` job has this in place of
`scheme: http`:

```yaml
    scheme: https
    tls_config:
      ca_file: /etc/prometheus/malachi-ca.crt
      server_name: broker.example.com   # a name the certificate carries
```

Only then widen the broker's bindings, and widen only the broker's. Jaeger and Prometheus have no
authentication to turn on, so they stay on `127.0.0.1` until you have put something in front of them
that does.

---

## Client protocol

Malachi speaks a length-framed **binary** protocol on the TCP port: a connection authenticates first,
reads the cluster state and a topic's routes, and then writes and reads each range at the broker that
leads it, on producer streams, consume streams and `fetch_range`, with consumer groups on keys of their
own. Every record read comes with its position in its range's history. Clients do not hand-write frames.

Use one of the supported clients instead:

- the reference **Node CLI** in [`scripts/`](https://github.com/malachi-hq/malachi/tree/main/scripts)
  (`producer.js`, `consumer.js`, `subscriber.js`), which reads `MALACHI_HOST`, `MALACHI_PORT`,
  `MALACHI_USER`, `MALACHI_PASS`, `MALACHI_TOPIC`;
- `Malachi.Loadtest.Client`, a small Elixir client of the same keys, which `bin/malachi rpc` can drive
  inside the container (connect, create a topic, produce, read, join, commit, leave), as
  `scripts/docker-regression-test.sh` does.

See the [guides](https://malachi-hq.github.io/malachi) for producing, consuming, consumer groups, and
streaming with backpressure.

---

## Users and credentials

The image runs in production mode, which ships **no hardcoded passwords**. On first boot, when
`MALACHI_ADMIN_PASS` is not set, the broker generates a random `admin` password and logs it once, so read
the container logs to retrieve it. The generated user lives in the `ra` store, so without a persistent
`MALACHI_RA_DATA_DIR` volume (see Data Persistence) the `admin` user is gone on the next restart and a new
random password is generated and logged again. Set credentials explicitly with either:

- per-user env vars: `MALACHI_ADMIN_PASS`, `MALACHI_PRODUCER_PASS`, `MALACHI_CONSUMER_PASS`,
  `MALACHI_APP_PASS`. A user is seeded only when its password is set; `producer` gets `produce`, `consumer`
  gets `consume`, and `app` gets both.
- or a full list via `MALACHI_DEFAULT_USERS` in the form `user:pass:perm,perm;user2:...`.

Any of them can come from a file instead of a variable, which `docker inspect` shows: add `_FILE` to the name and give a
path inside the container, as in `MALACHI_ADMIN_PASS_FILE=/run/secrets/admin-pass`. `RELEASE_COOKIE_FILE` and
`MALACHI_CLUSTER_GOSSIP_SECRET_FILE` are the same for those two. The node runs as uid 1000 and has to be able to read the
file. It refuses to start when both forms have a value, and when the file is missing or empty.

Set `MALACHI_DISABLE_DEFAULT_USERS=true` to seed no users and manage them entirely through the API.

> ⚠️ The `admin123` / `producer123` / `consumer123` credentials exist only in the dev and test configs,
> never in this production image.

---

## Health Check

Port 4041 has two public probe endpoints (no authentication, so a probe never sends credentials):

- `/health` - liveness: returns `200 {"status":"ok"}` once the HTTP server is up.
- `/ready` - readiness: returns `200 {"status":"ready"}` when the log broker is running, else `503`.

```bash
wget -q -O - http://localhost:4041/health    # https on a node with TLS
```

The bundled image health check probes `/health` with `wget`; `/metrics` is authenticated and not a health
endpoint.

---

## Image Details

| Property | Value |
|----------|-------|
| **Base Image** | `alpine`, release and digest pinned in the [Dockerfile](https://github.com/malachi-hq/malachi/blob/main/Dockerfile) |
| **Runtime** | Erlang/OTP 28, Elixir 1.19 |
| **Architecture** | `linux/amd64`, `linux/arm64` |
| **User** | `malachi` (UID 1000) |
| **Workdir** | `/app` |
| **JIT Compilation** | Enabled (`+JPperf true`) |
| **Runtime Dependencies** | `libssl3` and `libcrypto3` (copied from the builder), `zlib`, `busybox`, `busybox-binsh`, `ssl_client`, `libstdc++`, `libgcc`, `ncurses-libs`; the minimum versions live in the [Dockerfile](https://github.com/malachi-hq/malachi/blob/main/Dockerfile) |

---

## Testing & Validation

The Docker image includes comprehensive testing scripts:

### Build Validation

```bash
# Validates runtime dependencies, JIT configuration, and performance benchmarks
make docker-validate
```

Checks:
- ✅ Runtime dependencies (argon2 NIF, crypto NIF loading libcrypto)
- ✅ ERL_FLAGS configuration with JIT
- ✅ Service availability (TCP + HTTP)
- ✅ Performance benchmarks with throughput metrics
- ✅ Memory usage validation

### Regression Testing

```bash
# Runs comprehensive regression tests
make docker-regression-test
```

Tests include:
- HTTP/SSE endpoints functionality
- TCP server availability
- Queue publish/consume workflows
- High-volume message throughput (10K+ messages)
- Memory stability under load
- Concurrent multi-queue operations
- JIT compilation verification

### Full Test Suite

```bash
# Build + Validate + Regression tests
make docker-test-all
```

---

## Source Code

- **GitHub**: [https://github.com/malachi-hq/malachi](https://github.com/malachi-hq/malachi)
- **Issues**: [https://github.com/malachi-hq/malachi/issues](https://github.com/malachi-hq/malachi/issues)
- **Documentation**: [https://malachi-hq.github.io/malachi](https://malachi-hq.github.io/malachi)

---

## License

MIT License - see [LICENSE](https://github.com/malachi-hq/malachi/blob/main/LICENSE) for details.
