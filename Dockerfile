# The web console's bundle. Its output is the same on every platform, so it is built once, on the builder's own.
# Nothing of Node reaches the image: only the files under dist do.
FROM --platform=$BUILDPLATFORM node:22.24.0-alpine3.25@sha256:83d923b3c7447fd998cbada9d918d67f64efc7375a104f4ce681f0e8cd496400 AS console

WORKDIR /console

COPY assets/package.json assets/package-lock.json assets/.npmrc ./
RUN npm ci --no-audit --no-fund

COPY assets ./
RUN npm run build

# The terminal interface, one static binary. It is compiled on the builder's own platform for the image's, so neither
# architecture is built under emulation. The toolchain is the one tui/rust-toolchain.toml names.
FROM --platform=$BUILDPLATFORM rust:1.101.0-alpine3.25@sha256:8d4d01b8a90fa378730b35ca7a07c6dae02c95a3b4ca5e4905807206f26ae997 AS tui

RUN apk add --no-cache clang23 lld23 llvm23 musl-dev
ENV PATH="${PATH}:/usr/lib/llvm23/bin"

# Writes the list of crates into the binary, where image scanners read it.
COPY tui/tools.sha256 /tools/
RUN set -eu; cd /tools; \
    grep "/cargo-auditable-$(apk --print-arch)-" tools.sha256 | { read -r digest url; \
      wget -q -O archive "$url"; \
      echo "$digest  archive" | sha256sum -c -; }; \
    tar -xf archive; \
    find . -type f -name cargo-auditable -exec mv {} /usr/local/bin/ \;; \
    rm -rf /tools

ARG TARGETARCH
RUN set -eu; \
    case "$TARGETARCH" in \
      amd64) target=x86_64-unknown-linux-musl ;; \
      arm64) target=aarch64-unknown-linux-musl ;; \
      *) echo "malachi-tui is not built for '$TARGETARCH'" >&2; exit 1 ;; \
    esac; \
    rustup target add "$target"; \
    echo "$target" > /target

WORKDIR /src/tui

# The crates it depends on, from the manifests alone and around empty sources, so a change to a screen or a text
# compiles only this project's own.
COPY tui/Cargo.toml tui/Cargo.lock ./
COPY tui/.cargo .cargo
COPY tui/crates/malachi-client/Cargo.toml crates/malachi-client/
COPY tui/crates/malachi-tui-core/Cargo.toml crates/malachi-tui-core/
COPY tui/crates/malachi-tui/Cargo.toml crates/malachi-tui/
RUN set -eu; \
    mkdir crates/malachi-client/src crates/malachi-tui-core/src crates/malachi-tui/src; \
    touch crates/malachi-client/src/lib.rs crates/malachi-tui-core/src/lib.rs; \
    echo 'fn main() {}' > crates/malachi-tui/src/main.rs; \
    cargo auditable build --release --locked --package malachi-tui --target "$(cat /target)"

COPY tui/licenses.sh ./
RUN ./licenses.sh "$(cat /target)" > /THIRD-PARTY-LICENSES.txt

# What the sources read at compile time: the keys and the texts are the web console's.
COPY assets/src/keymap.json /src/assets/src/
COPY assets/src/generated/i18n /src/assets/src/generated/i18n
COPY tui/crates crates
ARG APP_VERSION
# cargo compares times, and a copied file may be older than the empty one it replaces.
RUN find crates -name '*.rs' -exec touch {} + && \
    MALACHI_TUI_VERSION="$APP_VERSION" \
      cargo auditable build --release --locked --package malachi-tui --target "$(cat /target)" && \
    mv "target/$(cat /target)/release/malachi-tui" /malachi-tui

FROM elixir:1.19-otp-28-alpine@sha256:ae6fe457b11a76dfe8cb182d4414002352ba7371b1d45dfc6ddd56b1fc55ad4b AS builder

WORKDIR /app

RUN apk add --no-cache git build-base ca-certificates

# Patched OpenSSL, as explicit minimum versions. The runner copies libssl.so.3 and libcrypto.so.3 from
# this stage (see below), and that copy is what OTP's crypto NIF loads, so the fix has to land here. The
# base image predates the patched packages, so a digest bump alone does not bring them. Each future CVE
# in these packages moves these minimums; apk fails the build if the repository no longer has them.
RUN apk add --no-cache 'libssl3>=3.5.10-r0' 'libcrypto3>=3.5.10-r0'

ENV MIX_ENV=prod
ENV ERL_FLAGS="+JPperf true"

COPY mix.exs mix.lock ./
RUN mix local.hex --force && \
    mix local.rebar --force && \
    mix deps.get --only prod && \
    mix deps.compile

COPY config config
COPY lib lib
COPY rel rel
# Only priv/static, never priv as a whole: a local checkout keeps gitignored development keys
# (priv/dist_cert, priv/cert) and dialyzer PLTs under priv, and none of them belong in the image.
COPY priv/static priv/static

# The release bakes a cookie into releases/COOKIE when it is built without one: every container of the published image
# would share it, and anyone who pulls the image could read it. The image ships none; rel/env.sh.eex gives a single
# node a random one per start, and a clustered node refuses to start without its own RELEASE_COOKIE.
# The console comes after the compile, so a change to it alone does not compile the broker again.
RUN mix compile
COPY --from=console /console/dist priv/static/console
RUN mix release && \
    rm _build/prod/rel/malachi/releases/COOKIE

FROM alpine:3.25@sha256:69447917796609cfd4bc55d0e4989e311549510ca3c5ee4eb768e25dce5f78bc AS runner

ARG APP_VERSION

LABEL org.opencontainers.image.title="Malachi" \
      org.opencontainers.image.description="High-performance message system" \
      org.opencontainers.image.version="${APP_VERSION}" \
      org.opencontainers.image.source="https://github.com/malachi-hq/malachi" \
      org.opencontainers.image.licenses="MIT" \
      org.opencontainers.image.vendor="HectorIFC"

# zlib, libssl3, libcrypto3 and the busybox packages carry explicit minimum versions, each the release
# of this Alpine branch that carries the latest security fix. The pinned base image already ships zlib and
# OpenSSL at their minimums; its busybox is older, so the second step upgrades the busybox packages. A fix
# Alpine releases after the pinned digest reaches the image only when a minimum names it: apk add
# does not upgrade an installed package that already satisfies its constraint, and it fails the build
# if the repository no longer has the version. The OpenSSL
# libraries are overwritten by the builder's copy below; pinning them here keeps the apk database, which
# image scanners read, honest about what ships. Each future CVE in these packages moves these minimums.
RUN apk add --no-cache \
        libstdc++ \
        libgcc \
        ncurses-libs \
        ca-certificates \
        'zlib>=1.4-r0' \
        'libssl3>=3.5.10-r0' \
        'libcrypto3>=3.5.10-r0'

# busybox, busybox-binsh and ssl_client are built from one source and are patched together, so they share
# one minimum per architecture. The busybox versions named in .vex/malachi.openvex.json are these minimums,
# not what a newer base digest may install: a digest bump that brings a newer busybox moves them with it.
# The aarch64 branch is a temporary exception: Alpine's ARM build host has been unreachable since 2026-12-15,
# so its aarch64 repository holds nothing newer than 1.38.0-r9, and requiring the fixed release there would
# fail the linux/arm64 build. SECURITY.md lists what that leaves open. Once the aarch64 repository has the
# other branch's version, delete the exception and go back to one minimum. apk --print-arch rather than
# TARGETARCH, which a build without BuildKit leaves empty.
RUN case "$(apk --print-arch)" in \
      aarch64) apk add --no-cache 'busybox>=1.38.0-r9' 'busybox-binsh>=1.38.0-r9' 'ssl_client>=1.38.0-r9' ;; \
      *) apk add --no-cache 'busybox>=1.38.0-r13' 'busybox-binsh>=1.38.0-r13' 'ssl_client>=1.38.0-r13' ;; \
    esac

# Copy OpenSSL libraries from builder to ensure binary compatibility with crypto.so. The
# elixir:1.19-otp-28-alpine image has crypto.so compiled against its own Alpine release's OpenSSL, and the
# two base images are bumped separately, so the runner's package can drift from it even when, as today,
# both stages install the same OpenSSL release. The builder's Alpine release is older than the runner's;
# musl is backward compatible, so libraries built against the older one load on the newer.
COPY --from=builder /usr/lib/libssl.so.3 /usr/lib/
COPY --from=builder /usr/lib/libcrypto.so.3 /usr/lib/

ENV LANG=C.UTF-8
ENV LC_ALL=C.UTF-8

WORKDIR /app

RUN addgroup -g 1000 malachi && \
    adduser -u 1000 -G malachi -s /bin/sh -D malachi

# Create and own /app/data so a persistent volume mounted here inherits uid 1000 rather than root,
# which the non-root user below needs to write the log segments and the ra state stored under it.
RUN mkdir -p /app/data && \
    chown -R malachi:malachi /app/data

# The terminal interface: `docker exec -it <container> malachi-tui http://127.0.0.1:4041`.
COPY --from=tui /malachi-tui /usr/local/bin/malachi-tui
COPY --from=tui /THIRD-PARTY-LICENSES.txt /usr/share/licenses/malachi-tui/THIRD-PARTY-LICENSES.txt

COPY --from=builder --chown=malachi:malachi /app/_build/prod/rel/malachi ./

USER malachi

ENV MALACHI_TCP_PORT=4040
ENV MALACHI_DASHBOARD_PORT=4041
ENV MALACHI_LOCALE=en_US
# Audit events go to stdout, where a container's logs are collected, instead of the release default of
# stdout plus /var/log/malachi/audit.log: that directory is not writable by the non-root user, and a file
# inside the container would be lost on every recreate. Mount a writable volume and set
# MALACHI_AUDIT_LOG_OUTPUT=both (or file) with MALACHI_AUDIT_LOG_FILE under it to keep a file as well.
ENV MALACHI_AUDIT_LOG_OUTPUT=stdout

# 4040 is the wire protocol and 4041 everything the node serves over HTTP: the operator console, its API, health and
# metrics.
EXPOSE 4040 4041

# Uses busybox wget (already in the image) instead of curl, so the image does not ship the curl
# package and its CVEs just for a liveness probe. -q silences output, -O /dev/null discards the body, and a
# non-2xx response or a refused connection makes wget exit non-zero, which marks the container unhealthy.
# 127.0.0.1 rather than localhost: inside the container localhost resolves to ::1 first, and the endpoint
# listens on IPv4 only, so probing localhost is refused while the node serves fine.
# HTTP first, then HTTPS, which is what the port serves on a node with TLS (MALACHI_DASHBOARD_TLS). The certificate
# names the host clients use and not 127.0.0.1, so it is not checked: the probe sends nothing, to this container only.
# scripts/docker-image-health-check.sh holds CI to this probe.
HEALTHCHECK --interval=30s --timeout=10s --start-period=30s --retries=3 \
  CMD wget -q -O /dev/null http://127.0.0.1:4041/health || wget -q --no-check-certificate -O /dev/null https://127.0.0.1:4041/health || exit 1

# Security hardening recommendations:
#   docker run --security-opt=no-new-privileges:true \
#     --read-only --tmpfs /tmp:rw,noexec,nosuid \
#     hectorcardoso/malachi:0.5.0

CMD ["bin/malachi", "start"]
