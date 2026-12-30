# Where the terminal interface is checked, by CI and by `make tui-check` alike: the toolchain, the C compiler and linker
# both static targets need, and the cargo tools, each at one version and checked against its digest. Nothing here
# ships: the image's own Dockerfile builds the binary.
#
# The toolchain is the one rust-toolchain.toml names, and test/scripts/tui_workspace_test.exs holds the two together.
FROM rust:1.101.0-alpine3.25@sha256:8d4d01b8a90fa378730b35ca7a07c6dae02c95a3b4ca5e4905807206f26ae997

RUN apk add --no-cache clang23 file git lld23 llvm23 musl-dev
ENV PATH="${PATH}:/usr/lib/llvm23/bin"

WORKDIR /tools
COPY tools.sha256 ./
RUN set -eu; \
    arch="$(apk --print-arch)"; \
    grep -F "${arch}-" tools.sha256 | while read -r digest url; do \
      wget -q -O archive "$url"; \
      echo "$digest  archive" | sha256sum -c -; \
      tar -xf archive -C /tools; \
      rm archive; \
    done; \
    for tool in cargo-auditable cargo-deny cargo-llvm-cov cargo-machete; do \
      find /tools -type f -name "$tool" -perm -u+x -exec mv {} /usr/local/bin/ \; ; \
      test -x "/usr/local/bin/$tool"; \
    done; \
    rm -rf /tools/*

RUN rustup component add clippy llvm-tools rustfmt && \
    rustup target add aarch64-unknown-linux-musl x86_64-unknown-linux-musl

WORKDIR /src/tui
