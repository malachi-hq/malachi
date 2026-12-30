#!/usr/bin/env bash
# Proves a malachi-tui binary needs nothing of its host: it runs in a container that holds no other file, and gets
# there as far as asking for a terminal, which is past reading its options and making its client of the API.
#
#   scripts/tui-static-check.sh <platform> <binary>     e.g. linux/arm64 tui/dist/aarch64-unknown-linux-musl/malachi-tui
set -euo pipefail

[ "$#" -eq 2 ] || { sed -n '2,5p' "$0" | sed 's/^# \{0,1\}//' >&2; exit 64; }
platform="$1"
binary="$2"
work="$(mktemp -d)"
image="malachi-tui-static-check:${platform##*/}"
trap 'rm -rf "$work"; docker image rm --force "$image" >/dev/null 2>&1 || true' EXIT

cp "$binary" "$work/malachi-tui"
printf 'FROM scratch\nCOPY malachi-tui /malachi-tui\n' >"$work/Dockerfile"
docker build --quiet --platform "$platform" --tag "$image" "$work" >/dev/null

answer="$(docker run --rm --network none --platform "$platform" "$image" /malachi-tui --version)"
case "$answer" in
  "malachi-tui "*) echo "$platform: $answer" ;;
  *)
    echo "$platform: malachi-tui --version answered: $answer" >&2
    exit 1
    ;;
esac

# an http address, since https needs the certificates of a host
if refusal="$(docker run --rm --network none --platform "$platform" "$image" /malachi-tui http://localhost:4041 2>&1)"; then
  echo "$platform: malachi-tui started without a terminal" >&2
  exit 1
fi
case "$refusal" in
  *"not a terminal"*) echo "$platform: it starts" ;;
  *)
    echo "$platform: malachi-tui did not get to its terminal: $refusal" >&2
    exit 1
    ;;
esac
