# Security Development Guide

Guide for maintaining security practices during Malachi development.

## Running Security Audits Locally

```bash
# Check for vulnerable dependencies
mix deps.audit

# Run Sobelow security analyzer
mix sobelow --config

# Check code quality
mix credo --strict

# Check for outdated dependencies
mix hex.outdated

# Check for unused dependencies
mix deps.unlock --check-unused
```

## Running Security Tests

```bash
# Run all security tests
mix test test/security_xss_test.exs test/comprehensive_security_test.exs test/attack_simulation_test.exs test/injection_attack_test.exs test/input_fuzzing_test.exs test/protocol_fuzzing_test.exs test/dependency_security_test.exs test/security_performance_regression_test.exs

# Run attack simulation tests only
mix test test/attack_simulation_test.exs

# Run fuzzing tests only
mix test test/input_fuzzing_test.exs test/protocol_fuzzing_test.exs

# Run injection prevention tests
mix test test/injection_attack_test.exs

# Run security performance regression tests
mix test test/security_performance_regression_test.exs

# Run dependency security tests
mix test test/dependency_security_test.exs

# Run TLS-related tests
mix test test/tls_config_test.exs test/tls_validator_test.exs test/tls_enforcement_test.exs test/tls_metrics_test.exs

# Run OWASP Top 10 alignment tests
mix test test/comprehensive_security_test.exs
```

## Running Performance Benchmarks

```bash
# Storage viability against NorthGuard's targets (standalone)
mix run benchmark/storage_viability.exs

# Dashboard security overhead (needs a running server: mix run --no-halt)
mix run benchmark/dashboard_security_benchmark.exs
```

See [benchmark/README.md](https://github.com/malachi-hq/malachi/blob/main/benchmark/README.md) for details.

## Pre-Commit Hooks Setup

```bash
# Install pre-commit (macOS)
brew install pre-commit

# Or with pip
pip install pre-commit

# Install hooks in the repository
pre-commit install

# Run hooks manually on all files
pre-commit run --all-files
```

### What the hooks check:

- **gitleaks** - Prevents committing secrets/credentials
- **large files** - Warns on files > 500KB
- **merge conflicts** - Detects unresolved merge conflict markers
- **private keys** - Detects private key files
- **mix format** - Ensures Elixir code is formatted (pre-commit)
- **mix credo** - Runs static analysis (pre-push)

## Updating Dependencies

```bash
# Update a specific dependency
mix deps.update jason

# Update all dependencies
mix deps.update --all

# Verify no vulnerabilities
mix deps.audit

# Run tests
mix test
```

## Responding to Vulnerabilities

### If a vulnerability is found in a dependency:

1. Check severity (CVSS score)
2. Update the affected dependency: `mix deps.update <package>`
3. Run `mix deps.audit` to verify no new vulnerabilities
4. Run full test suite: `mix test`
5. Create a PR with the fix

### If a vulnerability is reported in Malachi:

1. Assess severity and impact
2. Create a fix on a private branch
3. Write tests to prevent regression
4. Release a patch version
5. Publish a GitHub Security Advisory

## PR Security Checklist

Before submitting a PR, verify:

- [ ] No hardcoded secrets or credentials
- [ ] Input validation for any new user-facing inputs
- [ ] No new dependencies with known vulnerabilities (`mix deps.audit`)
- [ ] Security tests pass (`mix test test/security_*.exs test/tls_*.exs`)
- [ ] Code passes Sobelow scan (`mix sobelow --config`)
- [ ] No GPL-licensed dependencies added
- [ ] TLS configurations use secure defaults
- [ ] Rate limiting tested for new endpoints
- [ ] Backpressure behavior verified under load
- [ ] No atom creation from untrusted input
- [ ] Benchmark suite passes without regressions (< 5% degradation)

## Security Tools Reference

| Tool | Purpose | Command |
|------|---------|---------|
| mix_audit | Dependency vulnerability scanning | `mix deps.audit` |
| Sobelow | Elixir/Phoenix security analysis | `mix sobelow --config` |
| Credo | Code quality and safety checks | `mix credo --strict` |
| Gitleaks | Secret detection in git history | `gitleaks detect` |
| Trivy | Container and filesystem scanning | `trivy fs .` |
| CodeQL | Advanced code analysis | GitHub Actions |
| Dependabot | Automated dependency updates | Configured in `.github/dependabot.yml` |
| Benchee | Performance benchmarking | `mix run benchmark/*.exs` |

A passing Sobelow scan is not a scan with no output. It prints 29 low-confidence findings, all of
them file paths taken from configuration or atoms taken from environment variables and CLI flags,
and `.sobelow-conf` explains why those are accepted rather than hidden. What fails the build is a
high-confidence finding. Do not add `--exit` to that command: a bare `--exit` means `low` and takes
precedence over the config file, which turns every one of those 29 into a build failure.

## CI/CD Security Pipeline

The security pipeline runs automatically via GitHub Actions (`security.yml`):

- **On every PR to main:** Sobelow, dependency audit, secret scanning, Trivy filesystem scan
- **On push to main:** All of the above + Docker image scan
- **Daily at 2 AM UTC:** Full security scan (catches newly disclosed vulnerabilities)

Results are visible in:
- GitHub Actions workflow runs
- GitHub Security tab (Trivy SARIF uploads)
- PR comments (dependency review)

## Grey-box Pentest of a Running Cluster

The pentest workflow (`.github/workflows/pentest.yml`) attacks a three-node cluster of the release image from
containers on the cluster's own network, which has no route out. It runs **only on a release pull request**
(`release/*` into `main`, from this repository): never on a feature pull request, a path filter or by hand.

### What it covers

| Job | What it runs |
|---|---|
| `cluster` | The default configuration (`docker-compose.pentest.yml`), then the hardened one (`docker-compose.pentest-hardened.yml`): container posture, ports (nmap), TLS protocols, ciphers and vulnerability verdicts (testssl.sh), a passive ZAP baseline of the dashboard and the console, and the Elixir probes (`scripts/pentest_probes.exs`) of the distribution, client protocol and HTTP boundaries, sending records and terminal sessions included |
| `canary` | A cluster weakened on purpose (`docker-compose.pentest-canary.yml`: dashboard authentication off on two nodes, a huge frame cap, a password in a variable, a leaked cookie, and probes of the console that hold credentials which may do what they try). Its probes must report those breaches, or they are blind and the run is red |
| `fuzz` | The frame decoder fuzzer (`test/malachi/wire_fuzz_test.exs`) at 250,000 cases a property in each of four shards, each with its own seed |

Every check, its surface, whether it is sensitive, and what each configuration must answer are in
`test/fixtures/pentest/expected.json`. A result that differs from it, a check that never answered, or a check the
matrix does not list makes the run red.

### Reading the comment

The workflow keeps one comment of `github-actions[bot]` on the release pull request up to date. Per job it shows:

- a table of the public checks (hardening: posture, ports, protocols, headers, ZAP's low and informational
  counts), with each cell's status and, when it differs, what was expected;
- **one** line for every sensitive check of the job: `N sensitive boundary checks: held`, or
  `N sensitive boundary checks: deviation, handle privately`. It never says which check;
- the public detail, marked where it changed from `test/fixtures/pentest/baselines.json`;
- the fuzzer's verdict and seed per shard. A fuzzer failure is public like any failing test: replay it with
  `MALACHI_FUZZ_RUNS=250000 mix test test/malachi/wire_fuzz_test.exs --seed <seed>`.

Statuses: `held` (the control resisted), `weak (known)` (a documented default the matrix accepts), `info`, `n/a`,
`BREACHED` and `ERROR` (the probe could not decide). A check has to show, in the same run, that it can see what it looks
for: one that finds nothing because it could not look answers `ERROR`, never `held`.

### Decrypting the private record

The detail of every sensitive check, held or not, is uploaded as `pentest-private-cluster` and
`pentest-private-canary`, encrypted with [age](https://age-encryption.org) to the public key in the repository
variable `PENTEST_AGE_RECIPIENT`, always the same size, kept 30 days. Without a valid key the jobs fail before any
probe. Set the key up once, on your own machine (the private key never goes to GitHub):

```bash
age-keygen -pq=false -o ~/.config/malachi/pentest.key   # prints the public key: age1...
gh variable set PENTEST_AGE_RECIPIENT --body 'age1...'
```

The key is a classic X25519 one (`-pq=false`, which age 1.3 and later need: they make a post-quantum key by
default). The runner decrypts nothing, but it encrypts with the age of its Ubuntu archive, which reads only
X25519 recipients, and `scripts/pentest_seal.sh` refuses any other form before a probe runs.

Then, for a run:

```bash
gh run download <run id> -n pentest-private-cluster -D pentest-cluster
age -d -i ~/.config/malachi/pentest.key pentest-cluster/pentest-private.age | jq .
```

### When a sensitive check deviates

Treat it as a vulnerability report: open a private security advisory, and keep the reproduction out of the
repository, its commits, its tests and its pull requests until the fix is released. The fix ships its regression
test.

### Updating the matrix and the baselines

A change that alters what a configuration answers (a new default, a new probe) updates `expected.json` in the same
pull request; `test/scripts/pentest_report_test.exs` fails when a check the harness runs is missing from it. A public
detail that changes on purpose (a port, a cipher suite) updates its value in `baselines.json`. Neither file may
hold a sensitive check's detail.
