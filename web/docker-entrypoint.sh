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

exec nginx -g 'daemon off;'
