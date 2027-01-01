# Changelog

Every release of Malachi, newest first. The release workflow writes each section from
`scripts/release-notes.sh --changes-only` in the commit that bumps the version.

## v0.30.0 (2027-01-01)

### Highlights

A single-node or RF 1 deployment whose active segment rots no longer stops taking writes: the segment is sealed above every offset it assigned, producers move to a new segment, and consumers read both sides of the damage with a skip that says what was lost.

(#481)

Malachi has a web console. Open port 4041 and sign in to see the cluster's topics, ranges, segments, consumer groups, records, signals and access, live, in English or Portuguese, in light or dark. It ships in the Docker image and needs no other system.

(#506)

### Upgrading

Nothing to do to upgrade. Once every node runs this release and you do not intend to roll back, `mix malachi.flag enable verbatim_replication` makes replicas take the primary's encoded bytes instead of encoding each batch again. It cannot be switched off afterwards, and a node put back on an older build then refuses to start. List every broker in `MALACHI_LOG_NODES` first.

(#477)

The fields `consumer_groups`, `retention.max_pin_age_ms`, `retention.max_pin_bytes` and `backlog_max_bytes` need control plane machine version 14: they are refused until every node runs this release and the version pin is lifted. Nothing changes for a policy that does not set them.

Deleting a topic (`Malachi.Topics.delete/2`, which no wire key, CLI or route calls) needs version 14 too, and is refused until then.

Upgrade the clients that read policies before setting `consumer_groups`: a client from an earlier release cannot decode a `list_policies` answer that carries it.

(#475)

The single-copy seal needs every member on machine version 15. Until a rolling upgrade finalizes it, an RF 1 range with a rotted active tail stays blocked as before. Alert on `malachi_segments_sealed_with_loss_total`: it counts data the cluster could not keep.

(#481)

- **`GET /api/v1/ring/vnodes` no longer returns `nodes`** on each vnode, deprecated since v0.29.2. The same list
  is in `seed_nodes`: the nodes the vnode was first formed on, not the ones that host it now. For the current
  members, read `GET /api/v1/cluster`: a node reports a member of the vnode when its `machine_versions` has an
  entry with `machine` equal to `metadata` and `member` equal to the vnode's name. This is each node's own view:
  a stopped member, or one removed while its node was unreachable, can still be listed, and one not resumed since
  its node restarted is missing. `null` means the node was not asked or did not answer, so what it hosts is
  unknown. That route asks every alive node on each call, so read it when you need the answer rather than in a
  tight loop. The `nodes` of a pending split in `GET /api/v1/cluster` is unchanged.

(#486)

API tokens are stored at machine version 16: creating one is refused until every node runs this release and `MALACHI_RA_MACHINE_VERSION`, if set, is lifted.

The compose stacks no longer run the `metrics-token` login sidecar. After `docker compose up -d`, run `deploy/prometheus/create-token.sh` once (`--cluster` for `docker-compose.cluster-durable.yml`, in the shell that ran `cluster_dist_setup`). It gives Prometheus its credential and removes the old sidecar's container. In the cluster stack the scrape `job` label becomes `malachi` on the three nodes instead of `malachi1` to `malachi3`: select by `node` in saved queries.

(#487)

Sealing a blocked range needs control-plane machine version 18, so it is refused until every node runs this release and the upgrade is finalized. A segment whose primary is fenced while too few replicas answer is still sealed by the heal pass when the primary proves that no acknowledged record is lost. A primary restarted since the segment opened, or a segment opened before the upgrade was finalized, cannot prove it, and that segment now stays blocked, and listed as `fenced`, until a replica returns or an administrator seals it.

Until the upgrade is finalized, a produce that loses the race to open a segment may fail with `segment_exists` until the node refreshes its metadata, about a second later. Retry it.

(#498)

An event stream (`/stream`, `/api/v1/stream`) opened with a session now ends within 10 seconds of that session expiring or being revoked, or of its user losing the role. It used to run until the client disconnected. A client that follows a stream for longer than `MALACHI_SESSION_TIMEOUT_SEC` should log in again when it ends, or use an API token.

Removing a user now closes their open wire connections. An administrator who removes their own account over the wire reads the answer, and then loses the connection. During a rolling upgrade, point `mix malachi.user delete` at a node already on this release: an older one refuses it and deletes nothing.

(#499)

`MALACHI_SEGMENT_FORMAT` is gone. A node that finds it set to `batch` refuses to start; `record` is ignored. A cluster that ran with `batch` sets it back to `record` on every node and lets the active batch segments roll before upgrading, then switches the format on with `mix malachi.flag enable batch_format --accept-floor 0.30.0`.

The batch format stays off until an operator switches it on. Doing so makes 0.30.0 the oldest release that can run on the cluster's data, for good: see The batch storage format in the operations guide.

(#500)

- Deleting a topic through `/api/v1` needs control-plane machine version 20. Until the rolling upgrade is finalized the route answers `409 errors.cluster.upgrade_pending`.
- The session entries of the audit log (`session_created`, `session_expired`, `session_revoked`, `session_hijack_attempt`) carry `session`, a digest, instead of `token_prefix`. Change any query or alert that reads the old field. Entries already written keep it.

(#501)

Finish the rolling upgrade before relying on message TTL. While some nodes still run the older release, they deliver expired messages, and until the control plane reaches machine version 21 (`MALACHI_RA_MACHINE_VERSION` removed on every node), setting `default_ttl_ms` is refused and expired segments wait for the other retention rules. Finalizing gives up rolling back below this release.

The header names `malachi-ttl-ms` and `malachi-expires-at-ms` are now reserved: an append whose `malachi-ttl-ms` is not a number of milliseconds is refused, and stored messages that already carry a readable `malachi-expires-at-ms` are treated as expiring then. Keep the brokers' clocks synchronized.

A client of its own that takes an empty page as the end of a range must compare the page's `next` with where it asked from: an empty page that moved is not the end.

(#507)

- **Port 4042 and `MALACHI_CONSOLE_PORT` are gone.** Everything over HTTP is on 4041 (`MALACHI_DASHBOARD_PORT`).
- **Review who reaches port 4041.** It now also serves `/api/v1`, whose routes change the cluster. With `MALACHI_DASHBOARD_AUTH_ENABLED=false`, anyone who reaches it is an admin.
- **`GET /stream` is gone.** Use `GET /api/v1/stream`, whose events have another shape.
- **Logging out is `POST /logout`**, with `Content-Type: application/json`; `GET /logout` is gone.
- **Writes under `/users` need `Content-Type: application/json`**, a `DELETE` with no body included, or they answer 415.
- **`MALACHI_CONSOLE_ENABLED=false` also turns off the browser login** (`/login`, `/csrf`) and `/api/v1`. `/token`, health and metrics stay.
- **One address may hold 128 connections to the HTTP port** (`MALACHI_CONSOLE_MAX_CONN_PER_IP`). Behind a proxy, name it in `MALACHI_CONSOLE_PROXY_ADDRESSES`.
- **`malachi_domain_violations` may change.** It counts by the attribute each topic's storage policy spreads over, or else the cluster's, and by distinct brokers when neither is set. With `MALACHI_LOG_MIN_DOMAINS` set and no `spread_by`, it used to stay at 0.
- **The default Content-Security-Policy starts from `default-src 'none'`.**
- **Behind a load balancer, keep a browser on one node**: sessions live on the node that opened them.
- **Kubernetes example:** 4041 moves from the Service `malachi` to `malachi-console`, and the NetworkPolicy admits only the `monitoring` namespace and pods labelled `malachi-console-client: "true"`.
- **A release you build yourself** needs `make console` (Node 22.18 or later) before `mix release` to carry the console. Without it the node runs, and the console's pages answer 503.

(#506)

- `open_consume` and `fetch_range` have new keys (39 and 40) and a new page. Update consumers together with the cluster: a consumer of an older release cannot read from a node of this one, nor the other way around. Producers, groups and stored positions are not affected.
- A client must acknowledge every page as it reads it. One that waits for its window to fill can stall when the next stored batch does not fit in the credit left.
- Batches are only sent as stored from segments in the batch format, which the `batch_format` cluster flag turns on.

(#510)

**The console port follows the node's TLS.** On a node with TLS, which production requires, 4041 now serves HTTPS and closes plain HTTP connections. For a rolling upgrade:

1. Start each upgraded node with `MALACHI_DASHBOARD_TLS=false`: nothing changes on 4041.
2. When every node runs the new version, take the variable out of one node at a time and move its probes (`scheme: HTTPS`), scrape job and proxy to HTTPS with it.
3. HSTS then takes effect: for a year, a browser that saw it uses HTTPS alone for every port of that host name. Before turning the console's TLS off again, serve `MALACHI_HSTS_MAX_AGE=0` over HTTPS. HSTS no longer includes subdomains unless `MALACHI_HSTS_INCLUDE_SUBDOMAINS=true`.
4. Behind a proxy, two cases change. A node with TLS whose console stays on plain HTTP, without `MALACHI_DASHBOARD_SECURE_COOKIE`, no longer sends HSTS. A node without TLS that sets that variable now does.

**The cluster cookie is written to a private file** instead of being a process argument, so a clustered node needs a writable `/tmp` or `MALACHI_COOKIE_DIR`. Outside a container set `MALACHI_COOKIE_DIR` to a directory only the node's account can write.

**Secrets can come from files** (`MALACHI_ADMIN_PASS_FILE`, `RELEASE_COOKIE_FILE` and so on). Move to them only when every node runs the new version, and go back to the variables before a rollback. In daemon mode with `heart`, use `RELEASE_COOKIE_FILE`.

**Kubernetes.** The example needs a new Secret, `malachi-tls`, with the certificate both ports serve, and mounts the others as files. The Oracle Cloud example was removed from the repository.

(#519)

### Features

- replicate opaque batches (#477)
- consumer-aware retention (#475)
- record inspection API (#479)
- seal and roll a single-copy segment with a rotted tail (#481)
- ring vnodes drop nodes field (#486)
- read only api tokens (#487)
- consumer group lag (#488)
- api mutation contract (#495)
- blocked range manual recovery (#498)
- api revoke session clear lockout (#499)
- storage format activation (#500)
- api delete topic (#501)
- grow single node into cluster (#505)
- per message ttl (#507)
- web console on a single http port (#506)
- console mutation screens (#509)
- serve stored batches (#510)
- terminal ui (#511)
- operate topics from interfaces (#516)
- close pentest known weaknesses (#519)

### Fixes

- sharded metadata writes after cold restart (#474)
- control plane formation deadlock (#521)

### Performance

- dist buffer busy limit (#476)

## v0.29.3 (2026-12-18)

### Fixes

- busybox wget ftp cve (#483)

### Documentation

- **blog:** v0.29.2 release post (#467)

## v0.29.2 (2026-12-13)

### Upgrading

A node with a sharded control plane now refuses to start (exit 78) when `MALACHI_LEASE_DURATION_MS`, `MALACHI_LEASE_RENEW_DEADLINE_MS` and `MALACHI_LEASE_RETRY_PERIOD_MS` do not satisfy duration > renew deadline > retry period > 0, and warns when the gap between the duration and the renew deadline is under 5000 ms. The defaults (15000, 10000, 2000) pass. Stopping a node can take up to 8 s longer while the lease holder finishes a renewal and hands the lease back; keep the termination grace period above the drain window plus that.

(#437)

A script that logged in with `POST /login` and read the token from the body moves to `POST /token`, same JSON body (`{"username": ..., "password": ...}`), same answer. The repository's scripts (the Prometheus token sidecar, metrics scrape, chaos checker, upgrade drill, dashboard benchmark) already did, and the drills fall back to `/login` against an older node.

A client whose first frame is over 64 KiB (a very large JWT, say) gets `frame_too_large` at the handshake; raise `MALACHI_MAX_AUTH_FRAME_SIZE` for it. A client that took longer than `MALACHI_AUTH_TIMEOUT_MS` to send its whole auth frame, in however many reads, is now disconnected.

(#452)

- **`GET /api/v1/ring/vnodes`** gains `seed_nodes` (the nodes each vnode was first formed on) and `formed`
  (whether the ring marks it as formed). `nodes` stays as a copy of `seed_nodes` and is deprecated: read
  `seed_nodes` instead. `mix malachi.ring` and the console label the list as the seed and show the mark.
- **Durable per-vnode marks.** The ring now records which vnodes are known to be formed. The lease
  holder's split coordinator writes them on its own tick (no shorter than a broker's reconcile deadline),
  in one ring publication per batch, and a split marks the vnode it forms. A ring written by an earlier
  release has no marks at all and counts **every** vnode on it as formed (that release formed them all at
  boot), so a full restart after the upgrade never forms a vnode an earlier rebalance moved off its seed.
  The cost: a vnode on such a ring that was never formed stays unavailable, as a marked one does.
- **The rebalance skips unmarked vnodes.** The plan (operator commit and `AutoRebalancer`) leaves out every
  vnode the ring does not mark yet, and moves nothing at all when the marks cannot be read. With
  `max_skew`, the plan still assumes the skipped vnode moved, so the real load can exceed the skew until it
  is marked.
- **A new cluster waits for every configured node.** A vnode not marked yet is formed only when every node
  that could hold it (its seed, the configured nodes and every node of the membership view, in any status)
  answered the registration probe and none registers a member of it. A new cluster therefore forms nothing
  until all configured nodes answer; before, the lowest live node formed at once.
- **A dead node left in the view blocks unmarked vnodes** the same way: its silence never counts as "no
  member". A marked vnode is never formed again by the boot pass.
- **`CoordinatorRouter.owns?/1` is local**: in sharded mode a node owns a topic's coordination only when its
  own ra leaderboard says it leads the vnode. Unchanged with no topology (always true) and for the single
  Raft group control plane.
- **With `MALACHI_AUTO_REBALANCE=true`**, upgrade in this order (it is only read at boot, and an old lease
  holder moves vnodes when a node stays out for 3 x 30 s):
  1. Rolling restart **on the old release** with `MALACHI_AUTO_REBALANCE=false`, each node back in under
     90 s (`MALACHI_AUTO_REBALANCE_STABILIZATION` x interval).
  2. Rolling upgrade, with no split and no manual rebalance.
  3. Wait until `mix malachi.ring` shows the marks.
  4. Rolling restart with `MALACHI_AUTO_REBALANCE=true`.
  5. Check the marks before any full restart.

  With auto-rebalance off (the default), only steps 2, 3 and 5 apply.
- **Nodes still on v0.29.1 count as silent** during the rolling upgrade: they lack the registration read, so
  until every node runs this release no unmarked vnode is formed and no pending split forms its new vnode.
  This is the safe side. **No split or rebalance until every node runs this release**: a node still on
  the old release that orchestrates the boot pass forms every vnode that does not answer ready over its
  seed, marked or not, so no marked vnode may have left its seed while such a node can run it.
- **Known limitation**: a never-formed vnode stuck behind an orphan registration (left by a timed-out
  `start_cluster`), and a new cluster with a configured node that never answers, have no way out in this
  release. The probe logs name the vnode, the node and the registration. Deleting a registration by hand
  (`force_delete_server`) is not supported: a registration may belong to a real member with data. A
  guarded operator command is a follow-up. The same holds for a pending split whose new vnode cannot come up
  (a registered member that does not restart, registrations left in a minority, or a seed node of the new
  vnode that stays silent while none registers it, since a silent node may hold a member topics already
  moved to): it stays pending with a warning, and new splits are refused until it is resolved. The
  guarded way out is tracked in #460.
- **Measurement pending**: the number of hops a node that hosts no member of a vnode pays to reach it
  (live seed, then every alive node in order, each non-member a `noproc` round trip) is not measured yet.

(#458)

- `create_user` answers `invalid_request`, and `join_group` answers `invalid_group` or `invalid_member`, to a name that is not 1 to 255 bytes of UTF-8 text with no control, format or separator character. A group that already exists keeps its name; a member under such a name picks another.
- `create_topic` answers `invalid_topic_name` to a new topic with a name over 200 bytes; one that exists answers `already_exists`. A name over 255 bytes is refused without asking the control plane, even if an empty topic has it.
- The control plane's machine version goes from 12 to 13. After an upgrade to it is finalized, a node cannot go back to v0.29.1 or earlier. Pin `MALACHI_RA_MACHINE_VERSION=12` while rolling out, as the operations guide says, and finalize before resharding: until then a vnode split completes as it did before, with a warning.
- During a vnode split, a create, a group join or a position commit for a topic of the moving arc answers `migrating` on a node that does not have the new ring yet. Retry it. The Node consumers retry a join and leave a refused commit to the next one; no bundled client retries a create.
- `delete_user`, `grant_acl`, `revoke_acl` and `list_acls` answer `malformed_request` to an absent username.
- The dashboard's `/users/:username` routes percent-decode the username: a name with a literal `%` is sent as `%25`.
- The generated and example options files for TLS distribution offer TLS 1.3 only. Nodes with the old file and the new one connect to each other, so your own file can change at any time.

(#463)

### Fixes

- close socket on failed hand off (#435)
- lease holder release and timing check (#437)
- rebalance join as promotable voter (#438)
- dashboard curl broken pipe (#443)
- flush window property first bucket (#447)
- preflight security headers (#446)
- start counted members and clean orphans (#449)
- split stops when its lease is lost (#455)
- **cluster:** ring placements as seed (#458)
- upgrade unpin node3 outage (#457)
- record header fields are never null (#463)

### Documentation

- **blog:** v0.29.1 release post (#424)
- **kit:** center the LinkedIn cover (#426)
- **release:** Elixir Forum releases go to News & Updates (#427)

### Other

- release: v0.29.2 (#462)
- deps npm site checks 2026 12 05 (#434)
- deps hex 2026 12 05 (#436)
- deps terraform oci 2026 12 05 (#444)
- deps actions 2026 12 05 (#445)
- deps hex auth 2026 12 05 (#448)
- deps ra 2026 12 05 (#451)
- cluster container pentest (#452)
- deps docker alpine 2026 12 09 (#454)

## v0.29.1 (2026-12-04)

### Fixes

- heal honors topic placement policy (#414)
- **cluster:** start a rebalanced vnode member before announcing it (#412)
- grouped reply waits for primary durability (#411)
- segment already exists on ensure active (#416)
- fence rebalance member changes (#419)
- heal tick survives membership timeout (#418)

### Dependencies

- **deps:** bump yaml_elixir to 2.13.0

### Other

- release branch flow (#408)

## v0.29.0 (2026-12-02)

### Features

- retention by record count (#374)

## v0.28.5 (2026-12-01)

### Upgrading

- A clustered node (one with `MALACHI_CLUSTER_STRATEGY` set, or more than one `MALACHI_LOG_NODES`) now refuses to start unless two conditions hold:
  - `RELEASE_COOKIE` is a random secret of the deployment: at least 20 bytes, not a value committed to the repository, and not the release's baked cookie. Set the same value on every node, for example `openssl rand -hex 32`.
  - Erlang distribution runs over mutual TLS: `MALACHI_DIST_TLS=true` with `MALACHI_DIST_TLS_OPTFILE` pointing at an options file that verifies the peers both ways (`{verify, verify_peer}` on each side and `{fail_if_no_peer_cert, true}` on the server). See `rel/dist_tls.conf.example` and `scripts/generate-dist-certs.sh`. The certificate must name each host a node is dialled by, one by one: OTP checks host names exactly, so the script refuses wildcard names.

  `MALACHI_DIST_TLS=false` keeps plaintext distribution explicitly, with a warning on every boot.
- A refused node exits with status 78, from the release before its VM starts and from the VM itself. Under systemd, `RestartPreventExitStatus=78` stops it from restarting in a loop; under Docker Compose, bound the restarts and alert on 78.
- Moving a plaintext cluster to TLS takes a full stop and start, because TLS and plaintext nodes cannot talk to each other:
  1. Set the cookie, `MALACHI_DIST_TLS=true` and the options file on every node.
  2. Stop every node.
  3. Start them all again.
- A cluster running on a cookie this release refuses (a committed placeholder, a short one, or the baked one) moves the same way, since nodes with different cookies cannot connect: set the new cookie on every node, stop them all, then start them all.
- The image no longer ships `releases/COOKIE`. A single node without `RELEASE_COOKIE` draws a random cookie on its first start and keeps it for `bin/malachi rpc`, `remote` and `stop`, in `COOKIE-<node name>` under `MALACHI_COOKIE_DIR` (default `${TMPDIR:-/tmp}/malachi-cookie-<uid>`). Delete that file to draw a new one; in the image `/tmp` is a tmpfs, so a recreated container draws a new one anyway. If the file is gone while the node runs, `rpc`, `remote` and `stop` refuse and name it: pass the node's cookie in `RELEASE_COOKIE`.
- Operator tasks (`mix malachi.user`, `acl`, `ring`, `reshard`, ...) against a TLS node run with `MALACHI_DIST_TLS=true` and `ELIXIR_ERL_OPTIONS="-proto_dist inet_tls -ssl_dist_optfile <options file>"`.
- `docker-compose.cluster.yml` and `docker-compose.cluster-durable.yml` hold no cookie anymore. The harnesses set the cookie and the certificates up per run. To run the durable cluster by hand, first run `. scripts/cluster_dist_lib.sh && cluster_dist_setup "$PWD/tmp/dist/durable"`; Compose reads a relative path there as a named volume.
- `MALACHI_DIST_INTERFACE` (an IPv4 address) binds epmd and the distribution port to one interface. The Kubernetes example sets it to the pod IP and adds a NetworkPolicy for ports 4369 and 9100.
- The Node.js client and its CLIs take `MALACHI_CLIENT_TLS`, `MALACHI_CLIENT_TLS_CACERT`, `MALACHI_CLIENT_TLS_CERT`, `MALACHI_CLIENT_TLS_KEY` and `MALACHI_CLIENT_TLS_INSECURE`; flags win over the variables.

(#393)

### Fixes

- security alerts and advisories (#393)

### Documentation

- **site:** set the default hashtags of the linkedin templates (#386)
- describe malachi as an independent implementation inspired by northguard (#388)
- **blog:** introduce malachi (#389)

### Other

- release communication (#375)
- **site:** add the LinkedIn Page kit and link the Page (#381)
- **site:** stage the social preview as the og:image (#382)
- **site:** add a tracking free newsletter form (#383)
- **site:** show blog charts as images in the feed, and publish to dev.to from its import (#392)
- faster test suite (#396)

## v0.28.4 (2026-11-17)

### Performance

- batch the sealed copy integrity probe (#372)

## v0.28.3 (2026-11-16)

### Performance

- restart recovery blocks broker loop (#371)

### Other

- release only user facing changes (#370)

## v0.28.2 (2026-11-16)

### Documentation

- record replenishment coordinator divergence (#365)

## v0.28.1 (2026-11-16)

### Documentation

- state majority ack durability (#361)

## v0.28.0 (2026-11-14)

### Features

- data subject purge requests (#348)

## v0.27.0 (2026-11-14)

### Features

- legal hold retention (#349)

## v0.26.2 (2026-11-14)

### Fixes

- dashboard csp without unsafe inline (#347)

## v0.26.1 (2026-11-14)

### Fixes

- oci sweep settles after destroy (#346)

## v0.26.0 (2026-11-14)

### Features

- batch native storage (#344)

## v0.25.0 (2026-11-14)

### Features

- purge range to point (#343)

## v0.24.0 (2026-11-14)

### Features

- console read api (#342)

## v0.23.6 (2026-11-13)

### Other

- credentials off process argv (#340)

## v0.23.5 (2026-11-13)

### Dependencies

- **deps:** bump ra to 3.2.0 (#338)

## v0.23.4 (2026-11-13)

### Other

- deps toolchain otp29 2026 11 12 (#339)

## v0.23.3 (2026-11-13)

### Other

- deps hex 2026 11 12 (#335)

## v0.23.2 (2026-11-12)

### Other

- deps docker alpine 2026 11 12 (#336)
- deps actions 2026 11 12 (#337)

## v0.23.1 (2026-11-12)

### Other

- deps hex auth 2026 11 12 (#334)

## v0.23.0 (2026-11-12)

### Features

- northguard produce streams (#310)

## v0.22.9 (2026-11-11)

### Fixes

- publish results through the release App, retry on no capacity, and replace the orchestrator safely (#326)

## v0.22.8 (2026-11-11)

### Fixes

- fit the OCI orchestrator user_data in 32 KB and release through a GitHub App (#320)

### Other

- **deploy:** add an OCI Always Free ephemeral cluster example (#316)

## v0.22.7 (2026-11-04)

### Other

- **hex:** prepare package metadata and pin codecov action (#305)

## v0.22.6 (2026-10-31)

### Other

- funding and oss programs (#304)

## v0.22.5 (2026-10-28)

### Other

- landing page (#301)

## v0.22.4 (2026-10-28)

### Other

- pin settling convergence on recorded seals (#296)

## v0.22.3 (2026-10-27)

### Other

- bounded adversarial review (#300)

## v0.22.2 (2026-10-22)

### Other

- remove unreachable metadata policy commands (#297)

## v0.22.1 (2026-10-21)

### Fixes

- seal marker trust fsync (#295)

## v0.22.0 (2026-10-07)

### Features

- time based segment roll (#291)

## v0.21.1 (2026-10-07)

### Fixes

- image healthcheck probes ipv6 localhost (#289)

## v0.21.0 (2026-10-06)

### Features

- console roles (#288)

## v0.20.0 (2026-10-06)

### Features

- design token pipeline (#280)

## v0.19.5 (2026-10-06)

### Fixes

- single node restart deletes acknowledged data (#281)

## v0.19.4 (2026-10-05)

### Other

- dependency updates skill (#279)

## v0.19.3 (2026-10-01)

### Other

- realistic loadtest payloads (#277)

## v0.19.2 (2026-10-01)

### Other

- multi topic subscriber teardown (#276)

## v0.19.1 (2026-10-01)

### Other

- **chaos:** certify a rolling upgrade and its rollback, and fix what the drill found (#274)

## v0.19.0 (2026-10-01)

### Features

- pr agent review skill (#272)

## v0.18.0 (2026-09-30)

### Features

- console http endpoint (#265)

## v0.17.2 (2026-09-29)

### Fixes

- **loadtest:** close a connection whose authentication was refused (#271)

## v0.17.1 (2026-09-29)

### Fixes

- loadtest stream subscribe drop (#267)

## v0.17.0 (2026-09-29)

### Features

- per topic retention api (#266)

## v0.16.5 (2026-09-29)

### Fixes

- dockerfile copy priv (#264)

## v0.16.4 (2026-09-28)

### Fixes

- dashboard header count bound (#260)

## v0.16.3 (2026-09-28)

### Fixes

- dashboard content length overrun (#259)

## v0.16.2 (2026-09-28)

### Fixes

- separate dashboard api rate limit (#261)

## v0.16.1 (2026-09-28)

### Fixes

- broker live bootstrap vnodes (#262)

## v0.16.0 (2026-09-28)

### Features

- broker metadata view staleness (#258)

## v0.15.0 (2026-09-27)

### Other

- dev environment isolation (#257)

## v0.14.4 (2026-09-26)

### Fixes

- vnode manager live placement (#246)

## v0.14.3 (2026-09-26)

### Fixes

- replica record past sealed end (#245)

## v0.14.2 (2026-09-26)

### Fixes

- retention delete ignores control plane (#247)

## v0.14.1 (2026-09-26)

### Fixes

- broker reconcile off loop (#238)

## v0.14.0 (2026-09-24)

### Features

- node capability advertisement (#236)

## v0.13.2 (2026-09-22)

### Fixes

- one canonical ip formatter (#221)

## v0.13.1 (2026-09-22)

### Fixes

- loadtest fanout error reasons (#214)

## v0.13.0 (2026-09-21)

### Features

- retention metrics and expiry signal (#216)

## v0.12.2 (2026-09-21)

### Fixes

- metadata machine versioning (#215)

## v0.12.1 (2026-09-20)

### Fixes

- replication server unknown cast (#213)

## v0.12.0 (2026-09-20)

### Features

- data format marker (#211)

## v0.11.2 (2026-09-19)

### Fixes

- **rate_limiter:** stop the publish quota admitting over its limit (#151) (#176)

## v0.11.1 (2026-09-18)

### Other

- **chaos:** diagnose and fix the storage drill's physical convergence invariant (#172)

## v0.11.0 (2026-09-18)

### Other

- **storage:** record group-commit flush latency and scrape it in the benchmarks (#174)

## v0.10.1 (2026-09-17)

### Other

- **bench:** add a real-disk mode to the docker cluster benchmark. (#163)

## v0.10.0 (2026-09-16)

### Other

- **bench:** declare the flush regime the Elixir benchmarks run at (#162)

## v0.9.7 (2026-09-16)

### Performance

- **bench:** sweep the flush size so the ceiling is a curve. (#160)

## v0.9.6 (2026-09-15)

### Documentation

- **contributing:** the fdatasync example left out the question it opened (#159)

## v0.9.5 (2026-09-15)

### Documentation

- **template:** the Risks and open questions section is required, not optional (#158)

## v0.9.4 (2026-09-15)

### Other

- **repo:** write down the procedure for starting work, and the bar for finishing it (#155)

## v0.9.3 (2026-09-14)

### Fixes

- storage io error propagation (#153)

## v0.9.2 (2026-09-12)

### Fixes

- size the blank-tail check by what it costs on Linux (#150)

## v0.9.1 (2026-09-11)

### Performance

- segment preallocation (#146)

## v0.9.0 (2026-09-09)

### Features

- enforce publish and subscribe rate limits (#137)

## v0.8.27 (2026-09-09)

### Fixes

- durable vnode ring across restart (#138)

## v0.8.26 (2026-09-09)

### Fixes

- **cluster:** reconcile a fenced store with metadata that still calls it active (#121) (#139)

## v0.8.25 (2026-09-08)

### Fixes

- **scripts:** install lefthook from a checksum-verified release instead of piping curl into bash (#69) (#132)

## v0.8.24 (2026-09-07)

### Fixes

- **cluster:** fence the parent's write head from the control plane, not the cache (#122)

## v0.8.23 (2026-09-07)

### Fixes

- **dashboard:** add a deny-all Permissions-Policy header (#68) (#123)

## v0.8.22 (2026-09-07)

### Fixes

- **cluster:** seal a segment whose primary died instead of promoting a replica (#93)

## v0.8.21 (2026-09-05)

### Fixes

- **chaos:** stop the durability checker from reading a visibility lag as a lost write (#92)

## v0.8.20 (2026-09-04)

### Fixes

- **client:** verify the server certificate and hostname when TLS is on (#90)

## v0.8.19 (2026-09-04)

### Other

- stop linked processes quietly in teardown so the shutdown race cannot fail a green suite (#89)

## v0.8.18 (2026-09-04)

### Fixes

- restart coordinators for led vnodes (#79)

## v0.8.17 (2026-09-03)

### Other

- **cluster:** widen the no-quorum timer budget so a healthy commit cannot lose the race (#78)

## v0.8.16 (2026-09-03)

### Fixes

- **cluster:** reject a control-plane command that targets another topic's range (#77)

## v0.8.15 (2026-09-02)

### Fixes

- node client cap server frame length (#76)

## v0.8.14 (2026-09-02)

### Documentation

- **auth:** correct the durability claims about the generated admin and warn at boot (#74)

## v0.8.13 (2026-08-28)

### Fixes

- **security:** take the dashboard cookie Secure flag off the broker TLS setting (#58)

## v0.8.12 (2026-08-28)

### Fixes

- security make sobelow gate enforce and bound consume cursor (#57)

## v0.8.11 (2026-08-27)

### Dependencies

- **deps:** bump ra from 2.17.3 to 3.1.10 (#6)

## v0.8.10 (2026-08-27)

### Fixes

- **cluster:** consistent queries as an MFA, unblocking the ra 3 bump (#55)

## v0.8.9 (2026-08-27)

### Other

- **ci:** bump github/codeql-action to v4 for the SARIF uploads (#54)

## v0.8.8 (2026-08-27)

### Other

- **ci:** bump actions/configure-pages from 5 to 6 (#4)

## v0.8.7 (2026-08-27)

### Other

- **ci:** bump gitleaks/gitleaks-action from 2 to 3 (#24)

## v0.8.6 (2026-08-27)

### Other

- **ci:** bump actions/dependency-review-action from 3 to 5 (#23)

## v0.8.5 (2026-08-27)

### Other

- **ci:** bump actions/upload-artifact from 4 to 7 (#7)

## v0.8.4 (2026-08-27)

### Other

- **docs:** the benchmark page reads the pipeline that already updat… (#53)

## v0.8.3 (2026-08-26)

### Other

- two steps that only run after a merge, and so only failed after one (#52)

## v0.8.2 (2026-08-26)

### Other

- bench, chaos, docs and impl (#48)

## v0.8.1 (2026-08-21)

### Fixes

- survive node restarts over persisted state (#44)

## v0.8.0 (2026-08-17)

### Features

- group commit produce path (#28)

## v0.7.10 (2026-08-11)

### Documentation

- **site:** link the benchmark dashboard from the ExDoc sidebar (#27)

## v0.7.9 (2026-08-10)

### Other

- docs and benchmark (#26)

## v0.7.8 (2026-08-05)

### Dependencies

- **deps:** bump ex_doc, benchee, stream_data and three CI actions (#22)

## v0.7.7 (2026-08-05)

### Other

- session user agent binding (#21)

## v0.7.6 (2026-07-31)

### Documentation

- **security:** record a VEX not-affected assessment for CVE-2025-60876 (#20)

## v0.7.5 (2026-07-30)

### Fixes

- **docker:** drop curl from the runtime image to clear its CVEs (#19)

## v0.7.4 (2026-07-30)

### Fixes

- **docs:** version the changelog to match the published releases (#18)

## v0.7.3 (2026-07-29)

### Fixes

- **docs:** use a monotonic counter for mermaid render ids (#17)

## v0.7.2 (2026-07-29)

### Documentation

- render mermaid on ExDoc swup navigation, not just full loads (#16)

## v0.7.1 (2026-07-29)

### Fixes

- mermaid node labels rendering as "Unsupported markdown: list" (#15)

## v0.7.0 (2026-07-29)

### Other

- unify benchmarks under benchmark/ (drop the separate bench/ dir) (#14)

## v0.6.2 (2026-07-29)

### Other

- retry mix deps.get to tolerate transient Hex failures (#13)

## v0.6.1 (2026-07-29)

### Fixes

- **ci:** use the real Docker Hub credentials in the release workflow (#12)

## v0.6.0 (2026-07-28)

### Features

- reimplementation of LinkedIn NorthGuard (#1)

### Other

- just a commit
