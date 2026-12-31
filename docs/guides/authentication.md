# Authentication

Malachi separates **who you are** from **what you may do**. Three mechanisms answer the first question;
all three then look up permissions in the same place.

That split is deliberate and follows Kafka and Pulsar: authentication is pluggable because organisations
already have an identity system, while authorization stays internal because the broker is the only thing
that knows what a topic is.

## The three mechanisms

| mechanism | credential | enable with |
|---|---|---|
| password | username + password | on by default |
| mTLS identity | a client certificate | `MALACHI_MTLS_AUTH=true` + `verify_peer` |
| OIDC / JWT | a signed bearer token | `MALACHI_OIDC_AUTH=true` + issuer, audience, key |

Whichever one runs, it produces a **username**, and permissions come from the user store. A certificate or
a token never carries permissions of its own. This means you provision a user once and can change how it
authenticates without touching what it can do.

```mermaid
flowchart LR
  Cred["credential (password / certificate / token)"] --> Prov["a provider checks it: who are you?"]
  Prov --> User["username"]
  User --> Store["user store: what may this user do?"]
  Store --> Sess["session with permissions"]
```

> **Analogy.** Authentication is the ID check at the door: it only decides who you are. Authorization is the
> guest list: it decides what you are allowed to do once inside. Malachi lets you swap the door (password,
> certificate, or token) without touching the guest list.

## Password

The default. Users live in a replicated store backed by `ra`, and passwords are hashed with **Argon2**.

```bash
mix malachi.user create alice s3cret --perms produce,consume
mix malachi.user list
mix malachi.user passwd alice newsecret
mix malachi.user delete alice
```

The permissions are `admin`, `produce`, `consume`. `admin` is a superuser and bypasses every later check.
They are **wire** permissions: what a client may do over the binary protocol. What an operator may do
over HTTP is a separate thing, the console role below.

Repeated failures trigger a **progressive lockout**. After `MALACHI_MAX_AUTH_ATTEMPTS` failures the
pair is locked for the base duration, and each further multiple of that attempt count escalates the
multiplier: **base → ×3 → ×9 → ×24 → ×72**, then capped. A guessing loop slows to uselessness within a few
rounds, while a legitimate user who mistypes once waits only the base duration.

Lockouts are keyed on **user *and* client IP**, not user alone, so one attacker cannot lock a real user out
of their own account by failing logins from elsewhere. The state is replicated over `ra`, so an attacker
gains nothing by reconnecting to a different node.

An operator can lift a lockout before it ends:

```bash
mix malachi.lockout list                          # account, address, attempts, since when, until when
mix malachi.lockout clear alice                   # from every address
mix malachi.lockout clear alice --ip 10.0.0.7     # from one
```

`POST /api/v1/lockouts/alice/clear` does the same for a console `admin`, after its `/dry_run`. Clearing also forgets
the failed attempts, so the next lockout starts again from the base duration. A lockout applied while you clear is
cleared with the rest. Two things it does not touch: the per-IP limit on login attempts below, which refills by
itself, and the HTTP login, which lockouts never applied to. The start of a lockout is shown while its failed
attempts are remembered, one hour after the last of them; after that it is `unknown` (`null` in the API).

```
MALACHI_MAX_AUTH_ATTEMPTS      attempts before the first lock
MALACHI_LOCKOUT_DURATION_MS    base lock duration
MALACHI_PROGRESSIVE_LOCKOUT    escalate on repeat (default true)
MALACHI_MIN_PASSWORD_LEN       minimum length
MALACHI_REQUIRE_STRONG_PASSWORDS
MALACHI_AUTH_RATE_LIMIT        per-IP attempts per window
```

## mTLS identity

The client presents a certificate during the TLS handshake and the broker derives the username from it. No
password crosses the wire.

```bash
MALACHI_ENABLE_TLS=true
MALACHI_TLS_VERIFY=verify_peer
MALACHI_TLS_CACERTFILE=/etc/malachi/ca.pem
MALACHI_MTLS_AUTH=true
MALACHI_MTLS_POLICY=cn            # or san:uri, san:dns, san:email
```

`MALACHI_MTLS_POLICY` selects which field names the user: `cn` (default) uses the subject Common Name,
and the `san:` forms use the first Subject Alternative Name of that kind. `san:uri` is the one to reach for
with SPIFFE identities (`spiffe://malachi/svc-producer`).

### The safety gate that matters

mTLS auth is honoured **only** when the listener actually verifies peer certificates. With
`MALACHI_TLS_VERIFY=verify_none` a client could present any certificate it liked, so the broker refuses
the mechanism outright rather than trusting an unverified name:

| answer | meaning |
|---|---|
| `mtls_auth_disabled` | the feature is off |
| `mtls_auth_unavailable` | enabled, but the listener is not `verify_peer`, so the identity is untrustworthy |
| `no_peer_certificate` | verified listener, but the client sent no certificate |

The middle one is the interesting case: enabling `MALACHI_MTLS_AUTH` alone does nothing. Both switches
must be on.

## OIDC / JWT

The client presents a bearer token from your identity provider. The broker verifies the signature against
a public key you configure, then maps a claim to a username.

```bash
MALACHI_OIDC_AUTH=true
MALACHI_OIDC_PUBLIC_KEY_FILE=/etc/malachi/idp-public.pem
MALACHI_OIDC_ISSUER=https://idp.example.com
MALACHI_OIDC_AUDIENCE=malachi
MALACHI_OIDC_IDENTITY_CLAIM=sub     # default
MALACHI_OIDC_ALGORITHM=RS256        # default
```

Validation is deliberately strict, because the classic JWT failures are all "the library accepted
something it should not have":

- The **algorithm is pinned** by the configured signer, so a token claiming `alg: none`, or an HS256 token
  crafted to be verified with the RSA public key as an HMAC secret, is rejected.
- **Expiry is required.** A token with no `exp` is refused rather than treated as never expiring.
- Issuer and audience must both match.
- The config **fails closed**: if the key, issuer or audience is missing, the broker answers
  `oidc_misconfigured` instead of falling back to accepting tokens.

Send bearer tokens over TLS. A token is a bearer credential: whoever holds it is the user.

### Identities must still exist

A perfectly valid token for a subject with no corresponding user is rejected as `invalid_credentials`,
the same answer a wrong password gets. That is intentional: distinguishing "no such user" from "wrong
credential" tells an attacker which usernames are real.

## Console roles

HTTP decides by **console role**, not by wire permission. There are three, cluster
wide and strictly nested, the model Redpanda Console uses:

| role | adds | capabilities (`GET /api/v1/me`) |
|---|---|---|
| `viewer` | every read of the cluster's operational state: the reads of `/api/v1` except those below, `/metrics`, `/topic`, `/rate_limits`, the storage policies | `read_cluster` |
| `editor` | the mutations that are not security: defining, deleting and binding storage policies; reading a topic's records, with the topic's consume permission as well; and [sending one](operating-topics.md#sending-a-record), with its produce permission | `manage_policies`, `inspect_records` |
| `admin` | users, ACLs and diagnostics: the sessions, accounts, lockouts and blocked ranges of `/api/v1` among them | `manage_users`, `manage_acls`, `diagnostics` |

The two are orthogonal. `produce` and `consume` grant **no** console role, so an account that publishes
records cannot read the cluster's state over HTTP; and a console role grants nothing on the wire, so a
`viewer` with no wire permission cannot produce. The one bridge is the superuser: the wire `admin` is also
a console `admin`. A user with no role and no `admin` can still log in, and `GET /api/v1/me` answers it with
`role: null`, so the console can say why it shows nothing.

Assign a role on any of the four surfaces:

```bash
mix malachi.user create ops s3cret --perms "" --role viewer   # a read only operator, no wire permission
mix malachi.user role alice editor
mix malachi.user role alice none                               # remove it
node scripts/user.js role alice viewer
curl -X PUT -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"role":"viewer"}' http://localhost:4041/users/alice/role
MALACHI_DEFAULT_USERS="admin:pw:admin;ops:pw2::viewer"         # user:password:permissions[:role]
```

Managing roles is user management, so it takes the console `admin` role over HTTP and the wire `admin`
permission over the binary protocol. Every change is audited as `user_role_changed`, with who made it, and so are the
others: `user_created`, `password_changed`, `user_removed`, `acl_granted` and `acl_revoked`. No entry has a password.

A role change takes effect on the user's **next request** on each node, as soon as that node's replica of
the user store has applied it: the session only proves who the user is, and the role is read on each
request from the replica on the node that received it. That read is eventually consistent. A follower
behind the leader answers with the old role for the replication lag, and a node cut off from the leader by
a partition keeps the old role, and still accepts logins under it, until it rejoins, unless a
[cutoff](#a-node-cut-off-from-the-cluster) is set (off by default). An open stream
(`/api/v1/stream`) is checked again every 10 seconds, whether a session or an
[API token](#api-tokens) opened it, so a role taken away, or a session that expired or was
[revoked](#revoking-sessions), ends it. If a node's replica is not running, that node answers 503 (`errors.auth.unavailable`)
rather than falling back to the session.

Which route needs which role is one table, `Malachi.Console.Access.routes/0`. A
refusal is an `application/problem+json` body naming what is missing:

```json
{"type": "errors.auth.missing_role", "status": 403, "required_role": "viewer", "role": null}
```

### Writing over HTTP

Every write takes `Content-Type: application/json`, a `DELETE` with no body included, and is refused with 415
without it. A write a browser says comes from another site is refused with 403. `POST /logout` ends the session the
request carries.

With `MALACHI_DASHBOARD_AUTH_ENABLED=false` every request is an anonymous `admin`, as before roles existed;
it is for local work only.

### Upgrading to console roles

This is a deliberate break, announced here and in the release notes:

- An account with `admin` keeps everything, unchanged.
- An account with only `produce` and/or `consume` **loses** dashboard reads (`/metrics`, `/topic`,
  `/rate_limits`), which it only had as a side effect. Give it `viewer` if it needs them. A Prometheus
  scraper that logs in with such an account needs `viewer`, or, better, an [API token](#api-tokens).
- `MALACHI_DASHBOARD_REQUIRE_ADMIN` is gone: every read takes `viewer`. The console's pages are public and hold no
  data, and the event stream is `/api/v1/stream`.
- Every HTTP error, on the dashboard as on the console, is now `application/problem+json` with `type` as a
  translation key; the old `{"s": "err", "reason": ...}` body is gone. A failed login and an invalid or
  expired session are a 401 rather than a 403.
- Roles are stored at machine version 5. While the cluster is still rolling (a member on the previous
  release, or `MALACHI_RA_MACHINE_VERSION` pinned below 5), setting a role is refused on every surface: as
  HTTP 409 `errors.cluster.upgrade_pending`, naming the version it waits for, on the dashboard and the
  console, and as the same "finish the rolling upgrade" message over the wire and in `mix malachi.user`.
  Creating a user without a role keeps working; `node scripts/user.js create --role` creates the user first
  and sets the role second, so there it leaves the user without a role. A default user that carries a role is not created at all on such a cluster, and the boot
  log says why.

## Sessions

Authentication returns a session token used for the rest of the connection.

```
MALACHI_SESSION_TIMEOUT_SEC   session TTL in seconds (default 3600)
MALACHI_SESSION_IP_BINDING    bind a session to its origin IP (default true)
```

With IP binding on, a session presented from a different address is refused and the mismatch is audited as
a hijack attempt. If your clients sit behind NAT or a proxy whose address rotates, configure
`trusted_proxy_ranges` (see `Malachi.Auth.SessionManager`) rather than turning binding off. The default is
an empty list, meaning **nothing** is trusted and binding applies to every session.

Expired sessions are reaped lazily, on the next use of the token, not by a background sweeper.

Session audit entries name a session by `session`, the digest `GET /api/v1/sessions` shows. Entries written before
v0.30.0 carry `token_prefix`, the first eight characters of the token, and keep it: the audit log is append only.
During a rolling upgrade both fields appear. The digest is not a credential and is refused wherever a token is
accepted. A rule or a query that reads `token_prefix` has to read `session` instead.

### Revoking sessions

```bash
mix malachi.session list                   # each session by its digest, which is not a credential
mix malachi.session revoke <digest>        # one, on whichever node holds it
mix malachi.session revoke-user alice      # every one of a user, on every node
```

Over HTTP these are `POST /api/v1/sessions/:digest/revoke` and `POST /api/v1/users/:username/sessions/revoke`, for a
console `admin`, each after its `/dry_run`. The token stops working at once, the wire connection it opened is closed,
and its event streams end within 10 seconds. Each is audited as `session_revoked`, with who asked and never the
token.

**Revoking does not stop anyone from logging in again.** When a credential has leaked:

1. Close the way in first. For a password, change it. A client that authenticates by mTLS or OIDC reconnects by
   itself, so revoke its certificate or token at the issuer, or delete the user.
2. Revoke all of the user's sessions.
3. Repeat until it finds none (`has_sessions` is false in the dry run). A login already under way with the old
   password can finish just after the first pass.
4. Revoke the user's [API tokens](#rotating-and-revoking) if they may have leaked too. They are separate credentials.

What to know about its reach:

- A wire connection goes on working after its session expires or logs out, and is no longer listed then.
  `revoke-user` still closes it, and so does `revoke` with the digest, if you have it.
- Deleting a user ends their sessions and closes their connections on every node: at once on the node that deletes
  and on those it reaches, and within 10 seconds of hearing of the deletion on any other. A
  [node cut off](#a-node-cut-off-from-the-cluster) has not heard.
- A node that does not answer is named, never skipped in silence. One session that no other node has is then refused
  with a 503, because the silent node may hold it; for a user, the nodes that answer are done and the result says it
  is incomplete. A node taken out of service that the cluster still remembers as dead is named the same way.

A session is for a person: one hour, one node, one address. A machine that reads over HTTP wants an API token.

### Signing in from a terminal

The [terminal interface](terminal-ui.md) takes no password. It shows the web console an address, you approve it there,
and the node gives it a session of its own in exchange for a code (the authorization code flow of OAuth, with PKCE):

- The code works once, for 120 seconds, on the node that gave it, and only with the secret of the program that asked.
- The session **does what the account may do** over HTTP: whoever holds it reads and changes everything you can. It
  has no use on the wire protocol, and it cannot approve another login, which is refused with
  `errors.auth.terminal_cannot_approve`.
- It is not given if the browser session that approved it has ended by then, or the account was removed or created
  again. Once given it is a session of its own: signing out in the browser does not end it, revoking the user's does.
- An API token cannot approve a login.

So approve only a terminal you opened yourself. If you approved another's, revoke its session in Access > Sessions,
where `Opened by` says which are terminals', and read in the audit log what it did. The session's digest and `via` are
in the entry of every request made with it, on every route, and in the entry of each account or permission it changed,
of each record it sent and of what it read of a topic. The entry of any other change has the `audit_id` of its request.
Revoking ends the session and undoes nothing. A terminal of an administrator can create accounts, change passwords and
grant permissions like the administrator, and whoever made an account with it can sign in with that account, and approve
a terminal from there. So that a terminal approves no other one limits a session that leaked, and does not contain an
administrator's.

It is audited as `cli_login_approved`, `cli_login_success` and `cli_login_failure`, with the digests of both sessions
and both addresses, never the code. The routes are `POST /cli/authorize` and `POST /cli/token`; the second one spends
the same attempts per address as `POST /login`.

### A node cut off from the cluster

A node admits users by its own replica of the user store. Cut off from the majority, it hears of no removal and no
new password, and goes on admitting whoever it knew until it is back. By default that is what it does, so an
outage of the majority does not disconnect every client.

```
MALACHI_ISOLATED_NODE_CUTOFF_MS=30000   stop admitting anyone after 30 s without the majority (default 0, off)
```

Set, a node past that time refuses logins (`node_isolated` over the wire), answers HTTP logins, sessions and API tokens
with a 503, ends its event streams and closes every authenticated wire connection, since it cannot tell whose are still
good. The price is that a cluster that has lost its majority serves nobody, so set it when a removed user keeping
access for the length of an outage is worse than the outage. A value of a few seconds would also cut clients off
during an ordinary leader election: 30000 leaves room for one.

It admits again once it reaches the majority. Until its replica has caught up, a moment later, a login is still
checked against what the node knew. A password changed during the outage may pass then, and the session it opens
lasts: [revoke that user's sessions](#sessions) once the node is back if it matters.

### With authentication disabled

`MALACHI_DASHBOARD_AUTH_ENABLED=false` serves the whole HTTP port to anyone who reaches it,
as an `admin` recorded as `dashboard`. One rule still applies to the mutations (`POST /api/v1/...` and the
writes under `/users`): they are served only to a request whose `Host` is `localhost`
or an IP address, and refused with 403 `errors.auth.host_rejected` otherwise. A web page a browser opened
can make the browser send requests to a name that resolves to your node (DNS rebinding), and those carry
the page's own name as their `Host`; this keeps such a page from changing anything. It is not access
control: anyone who reaches the port can send any `Host`. Reaching the node by a name of yours means
turning authentication on.

## API tokens

An API token is a read-only credential for a machine: a Prometheus scraper, a CI job, an agent. It is sent
like a session's, as `Authorization: Bearer <token>`, over HTTP. Unlike a
session it is known to every node, survives restarts, is bound to no address, and lives until it expires or is
revoked.

```bash
mix malachi.user token create ops prometheus                # never expires
mix malachi.user token create ops nightly-ci --expires 90d  # 30m, 12h, 90d; at most 3650d
mix malachi.user token list                                 # owner, name, digest, dates; never the token
mix malachi.user token revoke ops nightly-ci
```

`create` prints the token once. Only its SHA-256 is stored, so it cannot be read again: lose it and you make
another. It looks like `mlc_` followed by 43 characters, a shape secret scanners can be taught. Prefer an
expiry for anything outside your own infrastructure. The image ships no `mix`: there, call the same function
through the release, which answers `{:ok, %{secret: ..., digest: ...}}`:

```bash
bin/malachi rpc 'IO.inspect(Malachi.Auth.create_api_token("ops", "prometheus", nil, "your name"))'
```

### What a token can do

It reads what a [`viewer`](#console-roles) reads, whoever owns it, and changes nothing: a token of an `admin`
is refused sessions, lockouts, users and every mutation with a 403. It is not a login either, and the binary
protocol does not take it. Its owner must hold a console role, and the role is read on each request: take the
role away and the owner's tokens read nothing but `GET /api/v1/me` (403 elsewhere), give it back and they work
again. **Changing the owner's
password does not revoke them.** Deleting the owner does, for good.

| the token is | answer |
|---|---|
| unknown or revoked | 401 `errors.auth.token_invalid` |
| expired | 401 `errors.auth.token_expired` |
| good, but the route is a mutation (`POST /api/v1/.../dry_run` included), whatever the owner's role | 403 `errors.auth.read_only_token` |
| good, but the route takes more than `viewer`, or the owner has no role | 403 `errors.auth.missing_role` |
| over its rate limit | 429 |

### Rotating and revoking

A user may hold several tokens, so rotating one interrupts nothing: create a second under another name, switch
the client to it, revoke the first.

A revocation is effective on each node as soon as its replica has applied it, normally at once, and an open
stream ends within 10 seconds. **A node cut off from the rest of the cluster keeps admitting a revoked token
until it rejoins**, because it reads its own copy. Only an expiry, or a
[cutoff](#a-node-cut-off-from-the-cluster) if you set one, bounds that. Each node checks
an expiry against its own clock.

An expired token is refused but not removed: it stays in `token list`, marked expired, and keeps its name until
you revoke it. Something that creates a token per run, such as a CI job, should revoke it at the end of the run
rather than leave it to expire.

### Limits and audit

Each token has a budget of its own on each node, `MALACHI_API_TOKEN_RATE_LIMIT` (300 requests per
`MALACHI_API_TOKEN_RATE_WINDOW_MS`, 60 seconds; `0` turns it off), so a busy scraper spends nobody else's. A
token that does not validate spends the login budget of its address instead. On a node whose replica cannot be
read, no token can be judged: each still spends its own budget and is answered 503. See
[Rate limiting](../RATE_LIMITING.md).

Creating and revoking are audited as `api_token_created` and `api_token_revoked`, whether the cluster accepted
them or not (a malformed name or expiry is turned down before that, unaudited). A request made with a token is
audited with its digest, and with its name too once it is admitted. The creation and the requests, `token list` and `/rate_limits` name a
token by the same digest, and a revocation by its owner and name; none of them holds the token or the hash it is looked up by.

### Send it over TLS

Whoever holds a token is its reader, for as long as it lives. With TLS on the node the HTTP port
serves HTTPS; without it, or with `MALACHI_DASHBOARD_TLS=false`, put a proxy that ends TLS in front of the port outside a
private network ([TLS on the HTTP port](operations.md#tls-on-the-http-port)).

### Upgrading to API tokens

Tokens are stored at machine version 16. While the cluster is still rolling, or
`MALACHI_RA_MACHINE_VERSION` pins it below 16, creating one is refused with the same "finish the rolling
upgrade" message as a role; everything else keeps working.

## Next

Permissions so far are global: `produce` means produce to *any* topic. To scope them per topic, see
[Per-topic ACLs](per-topic-acls.md).
