# Erlang distribution for the Docker cluster harnesses (docker-compose.cluster.yml and the release image's
# docker-compose.cluster-durable.yml), sourced by scripts/chaos_lib.sh and the cluster benchmarks (#385).
#
# A clustered node refuses a committed cookie and plaintext distribution it did not opt into
# (Malachi.Cluster.DistGuard), so every run gets its own: `cluster_dist_setup <dir>` writes a CA and a node
# certificate for malachi1..3 into <dir> (scripts/generate-dist-certs.sh, the CA key not kept), and exports
#
#   MALACHI_COOKIE            a random cookie for this run
#   MALACHI_DIST_DIR          <dir>, which the compose files mount read-only at /dist on every node
#   MALACHI_DIST_TLS          true, or false with DIST_TLS=0
#   MALACHI_DIST_ERL_OPTIONS  the VM options of distribution: the buffer busy limit (+zdbbl), and TLS unless DIST_TLS=0
#
# With DIST_WIRE_DIR set, the client protocol's certificates go there too (a CA of their own, see
# scripts/generate-dist-certs.sh), their keys readable as the node keys are, and MALACHI_WIRE_DIR is exported.
# Unset, nothing changes. It needs DIST_TLS=1.
#
# `cluster_secrets_setup <dir>`, after it, writes the cookie and the four users' passwords to files, for the clusters of
# the release image, which read them through the _FILE variables: cookie, admin-pass, producer-pass, consumer-pass and
# app-pass, under <dir>/files, and exports MALACHI_SECRETS_DIR, which the compose files mount at /run/secrets. A password
# comes from MALACHI_<USER>_PASS when that is set, and is random otherwise. A file already there is kept, the cookie's
# too, which MALACHI_COOKIE then follows: the accounts of a volume that already exists do not change with a new
# password, and a running node keeps its cookie. <dir> is private to this user (0700); the files under it are readable
# by any, because the node reads them as uid 1000 through a mount that starts below <dir>.
#
# DIST_TLS=0 runs plaintext distribution, explicitly: the baseline of the A/B in benchmark/docker-cluster.sh.
# The release image runs as uid 1000, so the files are readable by any user: they are throwaway material for one
# run, in a directory the caller removes when it exits. <dir> must be on a path the Docker host shares (under the
# repository, as the callers put it). In docker-compose.cluster.yml, whose nodes run `mix run`, the cookie shows in the
# process arguments, which is acceptable for a cookie that lives for one run; the release image's nodes never show it.
#
# MALACHI_DIST_BUF_BUSY_LIMIT_KB sets the buffer busy limit, as it does for a release. The nodes of
# docker-compose.cluster.yml run `mix run`, which never reads rel/env.sh.eex, so the same rules are applied here.

# The host names the node certificate carries: the compose services, which are the nodes' host names. A harness that
# starts another node names them all before sourcing this.
CLUSTER_DIST_HOSTS="${CLUSTER_DIST_HOSTS:-malachi1,malachi2,malachi3}"

# The default and the range of the buffer busy limit, in KB: Malachi.Cluster.DistBuffer's, repeated because the hosts
# that source this have no Elixir. test/scripts/cluster_dist_lib_test.exs fails when the two differ.
CLUSTER_DIST_BUF_DEFAULT_KB=1024
CLUSTER_DIST_BUF_MIN_KB=1024
CLUSTER_DIST_BUF_MAX_KB=1048576

# The +zdbbl option of this run, or a refusal. The length is checked before the comparisons, as in rel/env.sh.eex.
cluster_dist_buf_option() {
  local kb="${MALACHI_DIST_BUF_BUSY_LIMIT_KB-$CLUSTER_DIST_BUF_DEFAULT_KB}" ok=1
  case "$kb" in
    "" | *[!0-9]* | 0*) ok=0 ;;
  esac
  if [ "$ok" = 0 ] || [ "${#kb}" -gt 7 ] || [ "$kb" -lt "$CLUSTER_DIST_BUF_MIN_KB" ] || [ "$kb" -gt "$CLUSTER_DIST_BUF_MAX_KB" ]; then
    echo "MALACHI_DIST_BUF_BUSY_LIMIT_KB must be a whole number of KB from $CLUSTER_DIST_BUF_MIN_KB to $CLUSTER_DIST_BUF_MAX_KB, or unset" >&2
    return 1
  fi
  echo "+zdbbl $kb"
}

cluster_dist_setup() {
  local dir="$1" buf_option
  [ -n "$dir" ] || { echo "cluster_dist_setup: no directory given" >&2; return 1; }
  buf_option="$(cluster_dist_buf_option)" || return 1
  mkdir -p "$dir" && chmod 755 "$dir" || { echo "cluster_dist_setup: cannot create $dir" >&2; return 1; }

  case "${DIST_TLS:-1}" in
    1)
      DIST_CERT_DIR="$dir" DIST_CERT_HOSTS="$CLUSTER_DIST_HOSTS" DIST_CONF_PREFIX=/dist \
        bash scripts/generate-dist-certs.sh >/dev/null || { echo "cluster_dist_setup: certificates failed" >&2; return 1; }
      chmod 644 "$dir/node.key"
      if [ -n "${DIST_WIRE_DIR:-}" ]; then
        if ! chmod 755 "$DIST_WIRE_DIR" || ! chmod 644 "$DIST_WIRE_DIR/server.key" "$DIST_WIRE_DIR/client.key"; then
          echo "cluster_dist_setup: cannot open the wire certificates to the node user" >&2
          return 1
        fi
        export MALACHI_WIRE_DIR="$DIST_WIRE_DIR"
      fi
      export MALACHI_DIST_TLS=true
      export MALACHI_DIST_ERL_OPTIONS="$buf_option -proto_dist inet_tls -ssl_dist_optfile /dist/dist_tls.conf"
      ;;
    0)
      [ -z "${DIST_WIRE_DIR:-}" ] || { echo "cluster_dist_setup: DIST_WIRE_DIR needs DIST_TLS=1" >&2; return 1; }
      export MALACHI_DIST_TLS=false
      export MALACHI_DIST_ERL_OPTIONS="$buf_option"
      ;;
    *)
      echo "cluster_dist_setup: DIST_TLS must be 1 (TLS distribution) or 0 (plaintext baseline)" >&2
      return 1
      ;;
  esac

  MALACHI_COOKIE="$(openssl rand -hex 32)" && [ "${#MALACHI_COOKIE}" -eq 64 ] ||
    { echo "cluster_dist_setup: cannot generate a cookie" >&2; return 1; }
  export MALACHI_COOKIE
  export MALACHI_DIST_DIR="$dir"
}

# Writes $2 to the file $1 unless it is there already, whole or not at all.
cluster_secret_file() {
  [ ! -e "$1" ] || return 0
  printf '%s\n' "$2" >"$1.new" && chmod 644 "$1.new" && mv "$1.new" "$1"
}

cluster_secrets_setup() {
  local dir="$1" files user var given
  [ -n "$dir" ] || { echo "cluster_secrets_setup: no directory given" >&2; return 1; }
  [ -n "${MALACHI_COOKIE:-}" ] || { echo "cluster_secrets_setup: run cluster_dist_setup first" >&2; return 1; }
  files="$dir/files"
  mkdir -p "$files" && chmod 700 "$dir" && chmod 755 "$files" ||
    { echo "cluster_secrets_setup: cannot create $dir" >&2; return 1; }

  cluster_secret_file "$files/cookie" "$MALACHI_COOKIE" ||
    { echo "cluster_secrets_setup: cannot write in $files" >&2; return 1; }
  MALACHI_COOKIE="$(cat "$files/cookie")" && [ -n "$MALACHI_COOKIE" ] ||
    { echo "cluster_secrets_setup: $files/cookie is empty" >&2; return 1; }
  export MALACHI_COOKIE

  for user in ADMIN PRODUCER CONSUMER APP; do
    var="MALACHI_${user}_PASS"
    given="${!var:-}"
    [ -n "$given" ] || given="$(openssl rand -hex 16)" && [ -n "$given" ] ||
      { echo "cluster_secrets_setup: cannot generate a password" >&2; return 1; }
    cluster_secret_file "$files/$(echo "$user" | tr 'A-Z' 'a-z')-pass" "$given" ||
      { echo "cluster_secrets_setup: cannot write in $files" >&2; return 1; }
  done
  export MALACHI_SECRETS_DIR="$files"
}
