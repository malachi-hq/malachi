# shellcheck shell=bash
# The curl transport for scripts/metrics_scrape_lib.sh: reaches a dashboard from the host and defines the
# two hooks that library asks for. Shared by every harness that logs in to a dashboard with curl
# (scripts/loadtest-ceiling.sh, scripts/validate-docker-build.sh, scripts/docker-regression-test.sh and
# the image smoke step of .github/workflows/ci.yml).
#
# Before calling anything here, set:
#
#   DASHBOARD_URL   the dashboard's base URL, such as http://127.0.0.1:4041
#   CURL            the curl to run (default curl)
#
# No secret ever reaches curl's argv, where `/proc/<pid>/cmdline` shows it to every local user while the
# request runs (#180). The login body goes on stdin through `--data-binary @-`, and the bearer header goes
# on stdin as a curl config line through `-K -`. The hooks hand the secret to dashboard_request as a shell
# function argument, which is never a process argument, and dashboard_request writes it with the shell's
# `printf` builtin, which runs no process of its own, so nothing is written to disk either.

# dashboard_request STDIN CURL_ARGS...: the body on a 2xx, else one line saying what went wrong (the
# contract metrics_scrape_lib.sh states). The status comes on the last line of the output, so a body is
# never mistaken for it.
#
# STDIN is required and is what curl reads on its stdin; CURL_ARGS must make curl read it (`-K -` or
# `--data-binary @-`). The pipe into curl is only opened once curl is known to exist, so a missing curl
# never leaves the writer facing a reader that is gone. The writer's stderr is dropped: writing into the
# pipe can only fail when curl exited without reading it, and curl's own exit status already reports
# that. Real curl reads `-K -` and `@-` while it parses its options, before any network I/O. Under
# pipefail the status of the pipeline is curl's whenever curl fails, so the message keeps curl's exit
# code; a curl that ignored its stdin and still exited 0 can turn the writer's status (1 with SIGPIPE
# ignored, 141 otherwise) into a failure, when curl exits before the write lands, which is why every
# caller must make curl read it.
dashboard_request() {
  local stdin="$1"
  shift
  local curl="${CURL:-curl}"
  command -v "$curl" > /dev/null 2>&1 || { echo "curl not found"; return 1; }
  local response code
  response="$(printf '%s' "$stdin" 2> /dev/null | "$curl" -sS --max-time 5 -w '\n%{http_code}' "$@" 2> /dev/null)"
  code=$?
  if [ "$code" -ne 0 ]; then
    echo "curl could not reach $DASHBOARD_URL (exit $code)"
    return 1
  fi
  case "${response##*$'\n'}" in
    2??) printf '%s\n' "${response%$'\n'*}" ;;
    *) echo "HTTP ${response##*$'\n'}"; return 1 ;;
  esac
}

# POSTs JSON to PATH, the JSON on curl's stdin.
ms_http_post() { # ms_http_post <path> <json>
  dashboard_request "$2" -X POST -H 'Content-Type: application/json' --data-binary @- "$DASHBOARD_URL$1"
}

# POSTs JSON to URL, a full one since the console listens on a port of its own, as the session TOKEN. curl has one stdin
# and the token takes it, so the JSON is an argument: never put a secret in it.
ms_http_post_as() { # ms_http_post_as <url> <json> <token>
  local config
  printf -v config 'header = "Authorization: Bearer %s"\n' "$3"
  dashboard_request "$config" -K - -X POST -H 'Content-Type: application/json' --data "$2" "$1"
}

# GETs PATH as the session TOKEN, the Authorization header on curl's stdin as a curl config line. The token
# is written unescaped: ms_login only hands out base64url tokens, which hold no quote, backslash or newline.
# `printf -v` is a builtin and keeps the trailing newline a command substitution would strip.
ms_http_get() { # ms_http_get <path> <token> [accept]
  local config
  printf -v config 'header = "Authorization: Bearer %s"\n' "$2"
  dashboard_request "$config" -K - -H "Accept: ${3:-text/plain}" "$DASHBOARD_URL$1"
}
