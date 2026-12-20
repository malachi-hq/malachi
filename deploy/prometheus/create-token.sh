#!/usr/bin/env bash
# Gives the compose stack's Prometheus its credential: a read-only API token, created inside the running node
# and written to the volume Prometheus reads it from.
#
#   deploy/prometheus/create-token.sh [--cluster]
#
# Run it once, after `docker compose up -d`; until then the Malachi target is down. Both the token and the
# volume survive a restart and a recreate, so it is only needed again after `down -v`, or to replace the token:
# a second run creates a new one, writes it, and only then revokes the ones earlier runs created, so whichever of
# them a failed run leaves on the volume still works, and the next run revokes the other. Prometheus reads the file again on every scrape; nothing is restarted.
#
# Run one at a time: nothing serializes two runs, and each revokes the other's token as one it replaces, which
# can leave a revoked one on the volume (the target is down with a 401). Running it once more repairs that.
#
# --cluster is docker-compose.cluster-durable.yml, whose three nodes take the same token. That file needs the
# variables scripts/cluster_dist_lib.sh set, so run this in the shell that started it. The compose project is
# COMPOSE_PROJECT_NAME, or compose's own default, as for `docker compose up`.
#
# The token belongs to `admin`, reads what a viewer reads and no more, and never expires. It goes from the node
# to the volume over pipes: never an argument, never printed, never in the working tree.
#
# Exits 0 when Prometheus has the new token and no older one is left, 1 when a step failed, 2 on a usage error.
set -uo pipefail

file=docker-compose.yml
service=malachi
case "$#:${1:-}" in
  0:) ;;
  1:--cluster)
    file=docker-compose.cluster-durable.yml
    service=malachi1
    ;;
  *)
    echo "usage: deploy/prometheus/create-token.sh [--cluster]" >&2
    exit 2
    ;;
esac
cd "$(cd "$(dirname "$0")/../.." && pwd)" || exit 1

compose=(docker compose -f "$file")
owner="admin"
actor="deploy/prometheus/create-token.sh"
prefix="compose-prometheus"
# Seconds and the shell's own pid, so two runs in one second do not ask for the same name. Digits and a hyphen
# only: the name is written into the expression the node evaluates.
name="$prefix-$(date +%s)-$$"

say() { echo "create-token: $*"; }
fail() {
  say "$*" >&2
  exit 1
}

# Evaluates an Elixir expression inside the running node. Nothing secret is ever part of the expression.
node_rpc() { "${compose[@]}" exec -T "$service" bin/malachi rpc "$1"; }

# A token nobody is left holding: created, and then not written. Revoked on every way out until the write
# starts, an interrupt included. A creation that timed out may have left one as well.
abandoned=0
cleanup() {
  [ "$abandoned" -eq 1 ] || return 0
  # A refused revocation is an answer, not a failed command, so it is the answer that is checked.
  node_rpc "IO.inspect(Malachi.Auth.revoke_api_token(\"$owner\", \"$name\", \"$actor\"))" 2> /dev/null |
    grep -qE '^(:ok|\{:error, :token_not_found\})' ||
    say "if a token named $name was created, no one holds it: revoke it once the node answers" >&2
}
trap cleanup EXIT
trap 'exit 1' INT TERM

abandoned=1
answer=$(node_rpc "case Malachi.Auth.create_api_token(\"$owner\", \"$name\", nil, \"$actor\") do
  {:ok, created} -> IO.puts(created.secret)
  {:error, reason} -> IO.puts(\"refused: \" <> inspect(reason))
end") || fail "could not reach the node: is the stack up? ($file, service $service)"

# A whole line and nothing else, so a warning printed beside it is never taken for a token. Matched by the shell
# itself, as printf writes it below: no process is given it, and no here-string puts it in a temporary file.
whole_line=$'\n(mlc_[A-Za-z0-9_-]{43})\r?\n'
if [[ $'\n'"$answer"$'\n' =~ $whole_line ]]; then
  token=${BASH_REMATCH[1]}
else
  refusal=$(grep '^refused: ' <<< "$answer" | head -n 1)
  fail "the node created no token (${refusal:-no answer})"
fi

# The login sidecar of earlier releases restarts unless it is stopped, and would write its sessions over this
# token. Moving the service to a profile does not stop a container that is already running.
"${compose[@]}" rm --stop --force metrics-token > /dev/null 2>&1 ||
  fail "could not remove the metrics-token container of an earlier release"

# From here on the volume may already hold the new token: an interrupt, or a compose that fails while it takes
# the container down, says nothing about whether the file was moved into place. Revoking it would then stop a
# scrape that works, so both stay valid and the next run revokes whichever it replaces.
abandoned=0
printf '%s' "$token" | "${compose[@]}" run --rm --no-deps -T metrics-token ||
  fail "could not confirm that the token was written to Prometheus's volume: run this again ($name stays valid" \
    "until then, and so do the older ones)"

revoked=$(node_rpc "{:ok, tokens} = Malachi.Auth.list_api_tokens()
old = for t <- tokens, t.owner == \"$owner\", t.name != \"$name\", t.name =~ ~r/\\A$prefix-\\d+-\\d+\\z/, do: t.name
results = for old_name <- old, do: Malachi.Auth.revoke_api_token(\"$owner\", old_name, \"$actor\")
IO.puts(if Enum.all?(results, &(&1 == :ok)), do: \"revoked: #{length(results)}\", else: \"failed\")")
count=$(sed -n 's/^revoked: \([0-9][0-9]*\).*$/\1/p' <<< "$revoked")
[ -n "$count" ] ||
  fail "Prometheus has its new token ($name), but older $prefix-* tokens could not be revoked: run this again"

say "Prometheus now scrapes with the API token $name of $owner: read-only, never expires ($count older revoked)"
