# Security Policy

## Reporting a Vulnerability

**Please DO NOT file public GitHub issues for security vulnerabilities.**

### Reporting Process

1. **Private report (preferred):** Use [GitHub private vulnerability reporting](https://github.com/malachi-hq/malachi/security/advisories/new), which keeps the report private until a fix is ready
2. **Email:** Send details to `hectorwilliancardoso@gmail.com`
3. **Response Time:** We aim to respond within 48 hours
4. **Disclosure:** We follow coordinated disclosure practices

### What to Include

- Description of the vulnerability
- Steps to reproduce
- Potential impact
- Suggested fix (if available)
- Your contact information

### Security Bug Bounty

We currently do not offer a bug bounty program, but we publicly acknowledge security researchers who responsibly disclose vulnerabilities.

## Security Update Process

### For Critical Vulnerabilities (CVSS 9.0-10.0)

- **Response:** Within 4 hours
- **Patch:** Within 24 hours
- **Release:** Emergency release
- **Notification:** Email to all known production users

### For High Severity (CVSS 7.0-8.9)

- **Response:** Within 24 hours
- **Patch:** Within 1 week
- **Release:** Next scheduled release or patch release
- **Notification:** Security advisory on GitHub

### For Medium/Low Severity

- **Response:** Within 1 week
- **Patch:** Included in next minor release
- **Release:** Regular release cycle

## Security Best Practices

### Production Deployment

```bash
# REQUIRED: Set strong passwords. From files, so that none is in the environment of the node; the same
# names without _FILE take the value itself
export MALACHI_ADMIN_PASS_FILE=/run/secrets/admin-pass
export MALACHI_PRODUCER_PASS_FILE=/run/secrets/producer-pass
export MALACHI_CONSUMER_PASS_FILE=/run/secrets/consumer-pass

# REQUIRED: Configure TLS, for the client protocol and the web console alike
export MALACHI_TLS_CERTFILE=/path/to/cert.pem
export MALACHI_TLS_KEYFILE=/path/to/key.pem

# HTTP and the web console: authentication is on by default. It reuses the system users above; what each
# may see and change is its console role (viewer, editor, admin), and the wire permissions
# produce and consume grant none. See docs/guides/authentication.md#console-roles. Keep it
# enabled in production.
export MALACHI_DASHBOARD_AUTH_ENABLED=true

# RECOMMENDED: Enable all security features
export MALACHI_RATE_LIMIT_ENABLED=true
export MALACHI_SESSION_IP_BINDING=true
export MALACHI_AUDIT_LOG_OUTPUT=both
export MALACHI_HSTS_ENABLED=true

# OPTIONAL: also pin each session to the User-Agent seen at login. Off by default: a UA is
# spoofable and changes on browser updates, so it is a weaker signal than the IP and can invalidate
# legitimate sessions. Enable only where clients have a stable User-Agent. Note it only protects sessions
# whose login carried a non-empty User-Agent (browsers always send one); a session created without the
# header binds to "", so an attacker who also omits the header is not blocked by this check.
export MALACHI_SESSION_UA_BINDING=true

# RECOMMENDED: Configure connection and memory limits
export MALACHI_MAX_CONN_PER_IP=50
export MALACHI_MAX_TOTAL_CONN=5000
export MALACHI_GC_THRESHOLD_MB=500
```

### Network Security

- **Firewall:** Restrict access to ports 4040 (message), 4041 (HTTP: the web console, its API and metrics)
- **TLS:** Always use TLS in production
- **VPC:** Deploy within private network when possible
- **Reverse Proxy:** Use nginx/HAProxy for additional protection

### Monitoring

- **Audit Logs:** Review regularly for suspicious activity
- **Metrics:** Monitor failed authentication attempts
- **Alerts:** Set up alerts for security events

## Security Features

- TLS 1.2+ enforcement with certificate validation at startup
- TLS version enforcement (TLS 1.2 and 1.3 only, weak versions rejected)
- Certificate expiry monitoring with configurable warnings (30-day/7-day thresholds)
- RSA key size validation (minimum 2048 bits)
- Argon2 password hashing (timing-safe, replaces SHA-256)
- Token bucket rate limiting (auth, publish, subscribe, per-IP and per-user)
- Per-IP and global connection limiting
- Progressive account lockout after failed attempts
- Session IP binding for hijack prevention
- Session User-Agent binding for hijack prevention (opt-in)
- Trusted proxy support with configurable CIDR ranges
- Password strength requirements (configurable minimum length)
- Configuration validation at startup
- Input validation and sanitization (topic names, payloads, headers)
- XSS, SQL injection, path traversal, command injection, CRLF injection protection
- Message size limits (10MB max payload)
- Credit-window flow control (backpressure) on streaming reads
- Comprehensive audit logging (JSON format, file rotation, multiple output modes)
- Security headers (CSP, HSTS, X-Frame-Options, X-Content-Type-Options, Referrer-Policy, Permissions-Policy)
- CORS with origin whitelisting
- Memory monitoring with automatic GC triggers
- Atom exhaustion prevention (BEAM atom table monitoring)
- Automated security CI/CD pipeline (Gitleaks, Trivy, Sobelow)
- Comprehensive security test suite (attack simulation, fuzzing, OWASP alignment)
- Pre-commit hooks (Gitleaks secret detection, private key detection)

## Known Security Limitations

- **Inter-node authentication:** A clustered node requires a cookie of its own deployment (`$RELEASE_COOKIE`) and mutual-TLS Erlang distribution that verifies its peers, and refuses to start without them; `MALACHI_DIST_TLS=false` opts out explicitly and warns on every boot. Any certificate the distribution CA signs can join the cluster, so give distribution a CA of its own and keep its key off the nodes. The cookie is kept out of the process arguments and of the node's environment, in a file only the node's account reads, which stays on disk when the node stops. See the README's Inter-node TLS section.
- **User storage:** User credentials (Argon2 password hashes) are stored in the Raft (`ra`) log on disk. They persist across restarts only when `MALACHI_RA_DATA_DIR` points at a durable volume; the default is a temp directory that is lost when it does not survive a restart (a recreated container or a reboot). Set it to a persistent path and secure that directory with restricted file permissions (e.g., `chmod 700`).
- **No at-rest encryption:** Records are protected in transit by TLS, but the on-disk log is stored in plaintext (the record CRC guards integrity, not confidentiality). Add application-level encryption if you need encryption at rest.

## Container Image Vulnerabilities

Scanners (Docker Scout, Trivy) report vulnerabilities in the base image packages, not only in Malachi's own
code. The assessment of a reported CVE, not exploitable in this image or fixed by a package update, is recorded
as a machine-readable [OpenVEX statement](.vex/malachi.openvex.json) so scanners and auditors can see why, rather
than the image being degraded to silence the alert.

Current assessments:

- **CVE-2025-60876** (BusyBox `wget`, HTTP header injection through an attacker-controlled URL) and
  **CVE-2026-124747** (BusyBox `wget`, heap overflow when it resumes an FTP download): **fixed** in the
  `linux/amd64` image, which requires busybox 1.38.0-r13 or newer. The `linux/arm64` image, and images published
  before the fix, carry both flaws but are **not affected**: they run busybox `wget` only in the Docker
  `HEALTHCHECK`, against the fixed literal URLs `http://127.0.0.1:4041/health` and
  `https://127.0.0.1:4041/health`, so no attacker-controlled URL reaches it and it never speaks FTP.
- **CVE-2026-38753** (BusyBox `awk`) and **CVE-2026-38755** (BusyBox `ash`): **fixed** in the `linux/amd64`
  image, **open** in the `linux/arm64` image.

The `linux/arm64` image stays on busybox 1.38.0-r9 because Alpine's ARM build host has been unreachable since
2026-12-15 and its aarch64 repository holds no newer package. The image scan in CI covers `linux/amd64` only, so it
does not report this. The exception is written in the
[Dockerfile](https://github.com/malachi-hq/malachi/blob/main/Dockerfile) and goes away once Alpine publishes the
fixed package for aarch64.

Docker Scout can consume the VEX file with `docker scout cves --vex-location .vex hectorcardoso/malachi:latest`.
The VEX product PURL is qualified with the `latest` tag, which Scout matches against; for reliable matching across
every published tag or a specific digest, attach this VEX to the image as an in-toto attestation during the release
build.

## Pentest of a Running Cluster

Every release pull request runs a grey-box pentest of a three-node cluster of the release image, in its default and hardened configurations, with a canary that proves the probes see a breach; see [docs/SECURITY_DEVELOPMENT.md](docs/SECURITY_DEVELOPMENT.md#grey-box-pentest-of-a-running-cluster).

## Security Advisories

Security advisories are published at:

- **GitHub Security Advisories:** [https://github.com/malachi-hq/malachi/security/advisories](https://github.com/malachi-hq/malachi/security/advisories)
- **OSV.dev:** advisories published as GitHub Security Advisories are indexed by [OSV.dev](https://osv.dev/), the open vulnerability database that dependency scanners read

## Compliance

Malachi implements controls aligned with:

- OWASP Top 10 (2021)
- CWE Top 25

## Contact

- **Security:** hectorwilliancardoso@gmail.com
- **GitHub:** [https://github.com/malachi-hq/malachi](https://github.com/malachi-hq/malachi)
