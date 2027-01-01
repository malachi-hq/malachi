#!/usr/bin/env bash
# Packs a malachi-tui binary that scripts/tui.sh built, with this project's license and those of what it is built from,
# the way a release carries it: malachi-tui-<version>-<arch>-linux-musl.tar.gz.
#
#   scripts/tui-package.sh <version> <arch> <directory>     e.g. 0.30.0 aarch64 tui/release
set -euo pipefail

[ "$#" -eq 3 ] || { sed -n '2,5p' "$0" | sed 's/^# \{0,1\}//' >&2; exit 64; }
version="$1"
arch="$2"
out="$3"
[[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "not a version: $version" >&2; exit 64; }
case "$arch" in x86_64 | aarch64) ;; *) echo "not an architecture that ships: $arch" >&2; exit 64 ;; esac

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
built="${TUI_DIST:-$root/tui/dist}/$arch-unknown-linux-musl"
name="malachi-tui-$version-$arch-linux-musl"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

mkdir -p "$work/$name" "$out"
cp "$built/malachi-tui" "$built/THIRD-PARTY-LICENSES.txt" "$root/LICENSE" "$work/$name/"
chmod 755 "$work/$name/malachi-tui"
chmod 644 "$work/$name/THIRD-PARTY-LICENSES.txt" "$work/$name/LICENSE"
tar -czf "$out/$name.tar.gz" -C "$work" "$name"
echo "$out/$name.tar.gz"
