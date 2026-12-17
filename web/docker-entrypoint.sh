#!/bin/sh
# Loads the dashboard's API token into an nginx include so the browser never
# sees a credential, then runs nginx in the foreground.
set -eu

token_file=${AEGIS_DASHBOARD_TOKEN_FILE:-/secrets/dashboard.token}
token=$(tr -d '\r\n' < "$token_file")
case "$token" in
  "" | *[!A-Za-z0-9_-]*)
    echo "dashboard: $token_file does not contain a valid AegisKV token" >&2
    exit 1
    ;;
esac

umask 077
printf 'proxy_set_header Authorization "Bearer %s";\n' "$token" > /tmp/aegis-auth.conf
unset token

# Host names the console may be reached as (the gateway rejects any other
# Host header, which defeats DNS rebinding). Add yours if you publish the
# dashboard beyond 127.0.0.1, e.g. AEGIS_DASHBOARD_HOSTS="localhost kv.example.com".
hosts=${AEGIS_DASHBOARD_HOSTS:-localhost 127.0.0.1 [::1]}
set -f # split on spaces only; "[::1]" must not be treated as a glob
: > /tmp/aegis-hosts.conf
for h in $hosts; do
  case "$h" in
    *[!]A-Za-z0-9.:[-]*)
      echo "dashboard: invalid host name in AEGIS_DASHBOARD_HOSTS: $h" >&2
      exit 1
      ;;
  esac
  printf '"%s" 1;\n' "$(printf '%s' "$h" | tr 'A-Z' 'a-z')" >> /tmp/aegis-hosts.conf
done

exec nginx -g 'daemon off;'
