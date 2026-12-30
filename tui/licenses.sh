#!/bin/sh
# The licences of what the malachi-tui binary for a target is built from, each text once. Whoever receives the binary has
# to receive them too, so the image and the release carry what this prints.
#
#   ./licenses.sh <target>        where the toolchain is, with the crates already downloaded
set -eu

[ "$#" -eq 1 ] || { sed -n '2,5p' "$0" | sed 's/^# \{0,1\}//' >&2; exit 64; }
sources="${CARGO_HOME:-/usr/local/cargo}/registry/src"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

cargo tree --locked --package malachi-tui --target "$1" --edges normal,no-proc-macro --prefix none --format '{p}|{l}' \
  >"$work/tree"
# neither the marks of what was listed before nor this workspace's own crates, which have a path
sed 's/ (\*)$//' "$work/tree" | grep -v ' (/' | sort -u >"$work/crates"
[ -s "$work/crates" ]

mkdir "$work/texts"
while IFS='|' read -r crate licence; do
  package="${crate% v*}-${crate##* v}"
  find "$sources" -mindepth 3 -maxdepth 3 -type f -path "*/$package/*" \
    \( -iname 'licen[cs]e*' -o -iname 'copying*' -o -iname 'copyright*' -o -iname 'notice*' -o -iname 'unlicense*' \) \
    >"$work/found"
  if [ ! -s "$work/found" ]; then
    echo "$package ($licence) holds no licence text" >&2
    exit 1
  fi
  sort "$work/found" | while read -r file; do
    text="$work/texts/$(sha256sum "$file" | cut -d ' ' -f 1)"
    [ -e "$text" ] || cp "$file" "$text"
    echo "$crate ($licence)" >>"$text.of"
  done
done <"$work/crates"

rule="$(printf '%080d' 0 | tr 0 =)"
echo "malachi-tui is built with Rust's standard library (Copyright (c) The Rust Project Contributors) and with the C"
echo "library musl (Copyright (c) 2005-2020 Rich Felker, et al.), both under the MIT licence:"
echo
cat "$(rustc --print sysroot)/share/doc/rust/licenses/MIT.txt"
echo
echo "It is built from these crates as well, each group under the text that follows it."
for crates in "$work"/texts/*.of; do
  echo "$(head -n 1 "$crates" | tr ' ' '_') $crates"
done | sort | cut -d ' ' -f 2 >"$work/order"
while read -r of; do
  printf '\n%s\n' "$rule"
  sort -u "$of"
  printf '%s\n\n' "$rule"
  cat "${of%.of}"
done <"$work/order"
