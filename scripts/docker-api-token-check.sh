#!/usr/bin/env bash
# Asserts that an API token works against a running Malachi container the way a scraper uses one.
#
#   scripts/docker-api-token-check.sh <container> <dashboard_url>
#
# Creates a token through `bin/malachi rpc`, the only door an image without mix has, scrapes /metrics with it,
# checks that it is refused an administrator's route although an administrator owns it, revokes it, and checks
# that the next scrape is refused. The unit tests cover each rule; this covers the release: that the functions
# the compose stacks call by name exist in it and answer on standard output.
#
# The token is never printed and never an argument. Exits 0 when every check passes, 1 on the first failed
# check, 2 on a usage error.
set -uo pipefail

if [ "$#" -ne 2 ] || [ -z "$1" ] || [ -z "$2" ]; then
  echo "usage: $0 <container> <dashboard_url>" >&2
  exit 2
fi
container=$1
DASHBOARD_URL="${2%/}"
script_dir=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=scripts/lib/dashboard_curl.sh
source "$script_dir/lib/dashboard_curl.sh"

name="image-check-$$"
fail() {
  echo "api token check failed: $*" >&2
  exit 1
}
node_rpc() { docker exec "$container" bin/malachi rpc "$1"; }

answer=$(node_rpc "case Malachi.Auth.create_api_token(\"admin\", \"$name\", nil, \"image check\") do
  {:ok, created} -> IO.puts(created.secret)
  {:error, reason} -> IO.puts(\"refused: \" <> inspect(reason))
end") || fail "bin/malachi rpc could not create a token"
whole_line=$'\n(mlc_[A-Za-z0-9_-]{43})\r?\n'
[[ $'\n'"$answer"$'\n' =~ $whole_line ]] ||
  fail "the node answered no token: $(grep '^refused: ' <<< "$answer" | head -n 1)"
token=${BASH_REMATCH[1]}

# expect <status> <path>: the status GET <path> answers with the token. Anything but a 2xx is one line,
# `HTTP <status>`, from dashboard_request.
expect() {
  local body status=200
  body=$(ms_http_get "$2" "$token") || status=${body#HTTP }
  [ "$status" = "$1" ] || fail "GET $2 answered $status, not $1"
}

expect 200 /metrics
grep -q '^malachi_' <<< "$(ms_http_get /metrics "$token")" || fail "/metrics carried no malachi_ series"
expect 403 /users

node_rpc "IO.inspect(Malachi.Auth.revoke_api_token(\"admin\", \"$name\", \"image check\"))" | grep -qx ':ok' ||
  fail "could not revoke the token"
expect 401 /metrics

echo "API token created, read /metrics, was refused /users, and stopped working once revoked"
