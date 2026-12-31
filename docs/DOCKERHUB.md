# Malachi

**An open-source, 100% Elixir log broker, inspired by the public design of LinkedIn's NorthGuard: a CP,
horizontally scalable log broker.** Malachi is not affiliated with or endorsed by LinkedIn.

Clients speak topics, keys and positions in a range's history, never a fixed partition count. That is
the point: the broker can split a topic's storage and restripe it across nodes underneath a running
client without breaking it, because a split only extends a range's history and a position read before
it names the same record after it. The
control plane is replicated by quorum (Raft, via `ra`).

[Documentation](https://malachi-hq.github.io/malachi/) &middot;
[Source](https://github.com/malachi-hq/malachi) &middot;
[Benchmarks and chaos results](https://malachi-hq.github.io/malachi/loadtest-node-results.html)

## Introduction

[![Malachi Introduction](https://img.youtube.com/vi/u1a_Kxs1yeE/0.jpg)](https://youtu.be/u1a_Kxs1yeE)

---

## Quick start

```bash
docker run -d --name malachi \
  --cap-drop ALL \
  -p 127.0.0.1:4040:4040 -p 127.0.0.1:4041:4041 \
  -e MALACHI_ADMIN_PASS="a-long-local-only-password" \
  -e MALACHI_REQUIRE_TLS=false \
  -e MALACHI_ADVERTISED_HOST=127.0.0.1 \
  hectorcardoso/malachi:latest
```

Then open the web console at [http://localhost:4041](http://localhost:4041), and check
`http://localhost:4041/health`, which should answer with an ok status.

Three things in that command are load-bearing, so it is worth saying why rather than leaving you to
find out from a crash loop.

The image runs a **production** release, and a production release refuses to start on a weak or
default password (`admin123` and friends are rejected outright, and anything under 12 characters is
too short). It also requires TLS unless told otherwise, which is why `MALACHI_REQUIRE_TLS=false` is
there.

And the ports are bound to `127.0.0.1` rather than published on every interface, because the other two
choices make that one matter: with TLS off and a password copied from a public page, `-p 4040:4040`
would hand a plaintext broker to anyone who can route to your host. The loopback prefix is what keeps
this a local example. Do not delete it to reach the container from another machine; make the
deployment a real one instead.

`MALACHI_ADVERTISED_HOST` is the address the node tells clients to connect to: a client reads the
cluster's routes first and then writes and reads at the address each broker advertises. Left unset, a
single node advertises its node name's host, the container's hostname, which a client on your machine
cannot resolve.

### Running it for real

Drop `MALACHI_REQUIRE_TLS=false`, mount certificates, and point at their **container** paths. Host
paths in those variables resolve inside the container, where they do not exist, so a bind mount is not
optional:

```bash
docker run -d --name malachi \
  --cap-drop ALL \
  -p 4040:4040 -p 4041:4041 \
  -v /etc/malachi/certs:/certs:ro \
  -v /etc/malachi/secrets:/run/secrets:ro \
  -e MALACHI_TLS_CERTFILE=/certs/server.pem \
  -e MALACHI_TLS_KEYFILE=/certs/server-key.pem \
  -e MALACHI_ADVERTISED_HOST=broker.example.com \
  -e MALACHI_ADMIN_PASS_FILE=/run/secrets/admin-pass \
  hectorcardoso/malachi:latest
```

Both ports then serve TLS with that certificate: the console is at `https://broker.example.com:4041`, and plain HTTP is
refused there. The password comes from a file, so `docker inspect` does not show it. The node runs as uid 1000, which has
to be able to read the three files.

## Ports

| Port | What |
|------|------|
| `4040` | Binary wire protocol: produce, consume, stream |
| `4041` | Web console (`MALACHI_CONSOLE_ENABLED=false` turns it off), `/health`, `/ready` and Prometheus `/metrics`. HTTPS when the node has TLS |

## Tags

| Tag | Meaning |
|-----|---------|
| `latest` | Latest stable release |
| `X.Y.Z` | An exact version, for example `0.8.1` |
| `X.Y` | Latest patch of a minor line |
| `X` | Latest minor of a major line |
| `alpine` | Same image, named for its base |

Built for `linux/amd64` and `linux/arm64`, so Apple Silicon and Graviton pull a native image rather
than emulating one.

## Persistence

Nothing survives the container being **recreated** unless you mount a volume and point the two data
directories at it. Left unset, they land under `/tmp` inside the container's writable layer, which is
where the benchmark setups deliberately put them.

The distinction matters more than it looks. A `docker restart` keeps that writable layer, so data
written under `/tmp` is still there afterward and the setup appears to persist. It is `docker rm`
followed by a fresh `run`, or a `docker compose up` that recreates the container, that takes it, and
that is the operation an upgrade performs.

```bash
docker run -d --name malachi \
  --cap-drop ALL \
  -p 127.0.0.1:4040:4040 -p 127.0.0.1:4041:4041 \
  -v malachi-data:/app/data \
  -e MALACHI_LOG_DATA_DIR=/app/data/log \
  -e MALACHI_RA_DATA_DIR=/app/data/ra \
  -e MALACHI_ADMIN_PASS="a-long-local-only-password" \
  -e MALACHI_REQUIRE_TLS=false \
  -e MALACHI_ADVERTISED_HOST=127.0.0.1 \
  hectorcardoso/malachi:latest
```

Both directories matter, and for different reasons. `MALACHI_LOG_DATA_DIR` holds the log segments,
the records themselves. `MALACHI_RA_DATA_DIR` holds the replicated control plane: topics, ranges,
and the user accounts, ACLs and lockouts. Persist only the first and the data survives while the
users who could read it do not.

Mount at `/app/data` specifically. A named volume is created owned by root, and Docker only hands it
the mount point's ownership when that directory already exists in the image. `/app/data` does; a
fresh `/data` would leave the broker unable to write into its own volume.

## Configuration

The full list is in the [documentation](https://malachi-hq.github.io/malachi/). These are the ones
worth knowing before the first run:

| Variable | Default | What it does |
|----------|---------|--------------|
| `MALACHI_TCP_PORT` | `4040` | Wire protocol port |
| `MALACHI_DASHBOARD_PORT` | `4041` | HTTP port: web console, health and metrics |
| `MALACHI_ADMIN_PASS` | none | Admin password. Required; weak and default values are refused |
| `MALACHI_ADMIN_PASS_FILE` | none | A file to read it from instead. Every secret has this form |
| `MALACHI_REQUIRE_TLS` | `true` in prod | Set `false` only for a local container |
| `MALACHI_TLS_CERTFILE` / `MALACHI_TLS_KEYFILE` | none | Certificate and key of both ports, required when TLS is on |
| `MALACHI_DASHBOARD_TLS` | follows TLS | `false` keeps plain HTTP on 4041, for a proxy that ends TLS in front of it |
| `MALACHI_LOG_DATA_DIR` | under `/tmp` | Where log segments live |
| `MALACHI_RA_DATA_DIR` | under `/tmp` | Where the replicated control plane lives |
| `MALACHI_TRACING_ENABLED` | `false` | Turn OpenTelemetry sampling on |
| `MALACHI_OTLP_ENDPOINT` | `http://localhost:4318` | Where to ship spans |
| `MALACHI_LOCALE` | `en_US` | `en_US` or `pt_BR` |
| `MALACHI_AUDIT_LOG_OUTPUT` | `stdout` | Audit events go to the container's logs. `both` or `file` also writes `MALACHI_AUDIT_LOG_FILE`, which must sit on a writable volume |

## The console in a terminal

The image also carries `malachi-tui`, the web console's sections for a host with no browser:

```bash
docker exec -it malachi malachi-tui http://127.0.0.1:4041 --login-url http://localhost:4041
```

It shows an address to approve the login at, takes the code the page gives, and can then do what the
account that approved it can. See
[the guide](https://github.com/malachi-hq/malachi/blob/main/docs/guides/terminal-ui.md).

## Watching it work

Malachi exports both halves of its own observability natively, and the repository ships a compose
stack that wires them up for you:

```bash
git clone https://github.com/malachi-hq/malachi.git && cd malachi
docker compose up -d
deploy/prometheus/create-token.sh   # once: gives Prometheus the credential it scrapes with
```

That gives you the broker plus **Jaeger** on port 16686 and **Prometheus** on 9090. A single produce
shows up in Jaeger as a distributed trace, `malachi.produce` at the root with the broker's append and
the quorum commit nested under it, and Prometheus carries around thirty `malachi_` series covering
throughput, authentication, replication and the integrity scrub.

For three nodes at replication factor 3 on durable volumes, with the same two:

```bash
. scripts/cluster_dist_lib.sh   # in bash
cluster_dist_setup "$PWD/tmp/dist/durable"          # a cookie and TLS certificates for this cluster
cluster_secrets_setup "$PWD/tmp/secrets/durable"    # the cookie and the users' passwords, in files
docker compose -f docker-compose.cluster-durable.yml up -d
deploy/prometheus/create-token.sh --cluster   # once, in the same shell
```

The nodes refuse a committed cookie and plaintext distribution between them, so the setup makes a random cookie and
the certificates the compose file mounts, new ones on every call, for all three nodes at once. The cookie and the
users' passwords go to files the nodes read, under `tmp/secrets/durable/files`, and the ones already there are kept.

Both stacks are local examples in the same sense as the quick start above, and for the same reasons:
the single-node one carries placeholder credentials that anyone can read in the repository, they set
`MALACHI_REQUIRE_TLS=false`, and Jaeger and Prometheus have no authentication at all. Every port they
publish is therefore bound to `127.0.0.1`. Override the credentials of the single-node one through the environment
before it goes anywhere:

```bash
MALACHI_ADMIN_PASS="$(openssl rand -base64 32)" \
MALACHI_PRODUCER_PASS="$(openssl rand -base64 32)" \
MALACHI_CONSUMER_PASS="$(openssl rand -base64 32)" \
MALACHI_APP_PASS="$(openssl rand -base64 32)" \
  docker compose up -d
```

The cluster reads its passwords from the files, random ones unless the same variables are set before the first
`cluster_secrets_setup`; it ignores them at `docker compose up`.

Tracing is off by default in every other setup, and deliberately: the sampler drops every span, so
the instrumentation on the produce path costs a function call that declines to record. Turn it on
when you need it, and use `MALACHI_TRACING_SAMPLE_RATIO` on anything busy.

## Metrics

`GET /metrics` on port 4041 content-negotiates: ask for `text/plain` and you get the
Prometheus text exposition, ask for anything else and you get JSON. It requires a
credential. For a scraper that is a read-only API token, which every node of a cluster accepts and which lives
until it expires or is revoked:

```bash
docker exec malachi bin/malachi rpc \
  'IO.inspect(Malachi.Auth.create_api_token("admin", "prometheus", nil, "your name"))'
```

The `secret` in the answer is shown once. Put it in a file and name that file in the scrape config's
`authorization.credentials_file`. The repository's `deploy/prometheus/create-token.sh` does both for its compose
stacks.

## Health

| Endpoint | Meaning |
|----------|---------|
| `/health` | The process is answering. Always `200`, unauthenticated |
| `/ready` | Ready to serve traffic. Unauthenticated |

```yaml
livenessProbe:  { httpGet: { path: /health, port: 4041 } }
readinessProbe: { httpGet: { path: /ready,  port: 4041 } }
```

With TLS on, add `scheme: HTTPS` to each `httpGet`.

Note that `/metrics` is authenticated and is not a health probe.

## License

MIT. Source, issues and the full documentation live at
[github.com/malachi-hq/malachi](https://github.com/malachi-hq/malachi).
