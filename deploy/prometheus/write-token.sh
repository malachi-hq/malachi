#!/bin/sh
# Puts the scrape token on the volume Prometheus reads it from. Runs once, inside the metrics-token service
# (deploy/prometheus/metrics-token.yml), with the token on standard input: never as an argument or in the
# environment, where a process listing or `docker inspect` would show it. Started by create-token.sh.
#
# Environment:
#   TOKEN_DIR    the mounted volume (default /token)
#   TOKEN_OWNER  who may read the file (default 65534:65534, the user the Prometheus image runs as)
set -eu

TOKEN_DIR="${TOKEN_DIR:-/token}"
TOKEN_OWNER="${TOKEN_OWNER:-65534:65534}"
new="$TOKEN_DIR/malachi.token.new"

umask 077
trap 'rm -f "$new"' EXIT
cat > "$new"
[ -s "$new" ] || { echo "write-token: no token on standard input" >&2; exit 1; }
chmod 0400 "$new"
chown "$TOKEN_OWNER" "$new"

# Moved into place: Prometheus reads this file on a timer of its own, and a partially written token is a 401
# that looks like a credentials problem rather than a race.
mv -f "$new" "$TOKEN_DIR/malachi.token"

# What the login sidecar of earlier releases left here: one session per node, all expired by now.
rm -f "$TOKEN_DIR/malachi1.token" "$TOKEN_DIR/malachi2.token" "$TOKEN_DIR/malachi3.token"
