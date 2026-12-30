#!/usr/bin/env bash
# Runs the terminal interface's toolchain in its container (tui/Dockerfile), which is the only place it runs: CI and a
# laptop check the same thing with the same versions, and a host needs Docker and no Rust.
#
#   scripts/tui.sh check           format, lints, tests with coverage, docs, unused and unwanted dependencies
#   scripts/tui.sh build [target]  the static binary and the licenses of what it is built from, into tui/dist/<target>/
#   scripts/tui.sh run <command>   any command, in tui/
#
# TUI_CACHE is where cargo keeps what it downloads and compiles: a volume name, or a directory (CI caches one).
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cache="${TUI_CACHE:-malachi-tui-cache}"
image="malachi-tui-toolchain"
channel="$(sed -n 's/^channel = "\(.*\)"$/\1/p' "$root/tui/rust-toolchain.toml")"
# Named even when it is the container's own: the static target's flags would otherwise apply to the procedural macros
# as well, which cannot be static.
native="$(uname -m | sed 's/arm64/aarch64/')-unknown-linux-musl"
# The least of the lines the tests must cover. The aim is all of them.
coverage=85

usage() {
  sed -n '2,8p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//' >&2
  exit 64
}

toolchain() {
  docker build --quiet --tag "$image" "$root/tui" >/dev/null
  local terminal=()
  if [ -t 0 ] && [ -t 1 ]; then terminal=(--interactive --tty); fi
  # rustup would otherwise read rust-toolchain.toml as a toolchain to install, beside the one the image has.
  docker run --rm ${terminal[@]+"${terminal[@]}"} \
    --volume "$root:/src" --volume "$cache:/cache" \
    --env CARGO_BUILD_TARGET="$native" --env CARGO_HOME=/cache/cargo --env CARGO_TARGET_DIR=/cache/target --env CARGO_TERM_COLOR=always \
    --env RUSTUP_TOOLCHAIN="$channel" --env MALACHI_TUI_VERSION --env INSTA_UPDATE="${INSTA_UPDATE:-no}" \
    "$image" "$@"
}

case "${1:-}" in
  check)
    toolchain sh -euc "
      cargo fmt --all --check
      cargo clippy --workspace --all-targets --locked -- -D warnings
      cargo llvm-cov --workspace --locked --fail-under-lines $coverage --show-missing-lines
      cargo test --workspace --doc --locked
      RUSTDOCFLAGS='-D warnings' cargo doc --workspace --no-deps --locked
      cargo machete
      cargo deny --workspace --locked check
    "
    ;;
  build)
    target="${2:-$native}"
    toolchain sh -euc "
      cargo auditable build --release --locked --package malachi-tui --target '$target'
      mkdir -p 'dist/$target'
      cp '/cache/target/$target/release/malachi-tui' 'dist/$target/malachi-tui'
      file 'dist/$target/malachi-tui' | grep -E 'statically linked|static-pie linked'
      ./licenses.sh '$target' >'dist/$target/THIRD-PARTY-LICENSES.txt'
      chown -R '$(id -u):$(id -g)' dist
    "
    ;;
  run)
    shift
    [ "$#" -gt 0 ] || usage
    toolchain "$@"
    ;;
  *) usage ;;
esac
