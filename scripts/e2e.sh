#!/usr/bin/env bash
# End-to-end smoke test of the Docker deployment, run by CI and runnable
# locally. It starts the stack if needed and leaves it running.
#
#   scripts/e2e.sh
#   COMPOSE="docker compose -f docker-compose.yml -f my.override.yml" scripts/e2e.sh
#
# Checks: all five nodes and the dashboard become healthy; a write is
# readable through another node; exactly one leader; a short benchmark
# completes without errors; the cluster elects a new leader after the
# leader crashes and heals afterwards; the dashboard gateway refuses
# cross-site and DNS-rebinding requests; Prometheus scrapes every node over
# mTLS; Grafana is up.
set -euo pipefail

COMPOSE=${COMPOSE:-docker compose}
HEALTH_TIMEOUT=${HEALTH_TIMEOUT:-300}

step() { printf '\n\033[1;36m==> %s\033[0m\n' "$*"; }
fail() { printf '\033[1;31mFAIL: %s\033[0m\n' "$*" >&2; exit 1; }
cli()  { $COMPOSE run --rm -T cli "$@" 2>/dev/null; }

# json EXPR: evaluates a Python expression over the JSON document on stdin (as d).
json() { python3 -c "import json,sys; d=json.load(sys.stdin); print($1)"; }

leader_of() { # prints the leader id agreed by every reachable node, or 0
  # (protobuf JSON omits zero values, so a missing leader_id means "none")
  cli -o json status | json '(lambda ls: ls.pop() if len(ls) == 1 else 0)({(n.get("status") or {}).get("leader_id", 0) for n in d} - {0})'
}

active_nodes() { # nodes that are running as leader or follower
  cli -o json status | json 'sum(1 for n in d if (n.get("status") or {}).get("role") in ("leader", "follower"))'
}

wait_for_leader() { # wait_for_leader [EXCLUDED_ID]
  local deadline=$((SECONDS + 60)) id
  while ((SECONDS < deadline)); do
    id=$(leader_of || echo 0)
    if [[ $id != 0 && $id != "${1:-}" ]]; then
      echo "$id"
      return 0
    fi
    sleep 1
  done
  return 1
}

step "Starting the stack"
$COMPOSE up --build -d

step "Waiting for five healthy nodes and the dashboard (up to ${HEALTH_TIMEOUT}s)"
deadline=$((SECONDS + HEALTH_TIMEOUT))
while :; do
  healthy=$($COMPOSE ps --format '{{.Service}} {{.Health}}' | awk '$2 == "healthy" && ($1 ~ /^aegis-[1-5]$/ || $1 == "dashboard")' | wc -l)
  ((healthy == 6)) && break
  ((SECONDS < deadline)) || { $COMPOSE ps; $COMPOSE logs --tail 50; fail "only $healthy of 6 services healthy"; }
  sleep 3
done
$COMPOSE ps

step "Leader election"
leader=$(wait_for_leader) || fail "no leader agreed by all nodes"
echo "leader: node $leader"

step "Write through one node, read through another"
value="hello, raft $(date +%s%N)"
$COMPOSE run --rm -T -e AEGIS_ENDPOINTS=aegis-2:7000 cli put e2e/greeting "$value" >/dev/null 2>&1 || fail "put"
got=$($COMPOSE run --rm -T -e AEGIS_ENDPOINTS=aegis-4:7000 cli get e2e/greeting 2>/dev/null) || fail "get"
[[ $got == "$value" ]] || fail "read back '$got', want '$value'"
stale=$($COMPOSE run --rm -T -e AEGIS_ENDPOINTS=aegis-5:7000 cli get --stale e2e/greeting 2>/dev/null) || fail "stale get"
echo "linearizable read: ok; stale read: '${stale}'"

step "Benchmark (5 s, mixed)"
report=$(cli -o json bench --duration 5s --warmup 1s -c 16 --keys 2000 --read-ratio 0.5) || fail "bench"
total=$(json 'd["total"]["count"]' <<<"$report")
errors=$(json 'd["total"]["errors"]' <<<"$report")
echo "$(json '"%d ops, %d ops/s, p99 %.2f ms, %d errors" % (d["total"]["count"], d["total"]["throughput_ops_per_sec"], d["total"]["p99_ms"], d["total"]["errors"])' <<<"$report")"
((total > 0)) || fail "benchmark completed no operations"
((errors == 0)) || fail "benchmark reported $errors errors"

step "Leader crash and failover"
cli chaos crash --node "$leader" --down 6s >/dev/null || fail "chaos crash"
new_leader=$(wait_for_leader "$leader") || fail "no new leader after crashing node $leader"
echo "node $leader crashed; node $new_leader leads"
$COMPOSE run --rm -T -e AEGIS_ENDPOINTS=aegis-$new_leader:7000 cli put e2e/after-failover ok >/dev/null 2>&1 || fail "write after failover"
cli chaos heal >/dev/null || fail "chaos heal"
deadline=$((SECONDS + 60))
until [[ $(active_nodes 2>/dev/null || echo 0) == 5 ]]; do
  ((SECONDS < deadline)) || fail "cluster did not heal to five active nodes"
  sleep 1
done
echo "healed: five nodes active again"

step "Dashboard gateway guards"
api=http://localhost:3000/api/nodes/1/v1/cluster/status
code() { curl -s -o /dev/null -w '%{http_code}' "$@"; }
expect() { # expect WANT DESCRIPTION CURL_ARGS...
  local want=$1 what=$2 got
  shift 2
  got=$(code "$@")
  [[ $got == "$want" ]] || fail "$what: HTTP $got, want $want"
  echo "$what: $got"
}
expect 200 "console request" -H 'X-Aegis-Console: 1' "$api"
expect 403 "request without the console header" "$api"
expect 421 "DNS rebinding (foreign Host)" -H 'X-Aegis-Console: 1' -H 'Host: attacker.example:3000' "$api"
expect 403 "CORS preflight" -X OPTIONS -H 'Origin: https://attacker.example' -H 'Access-Control-Request-Method: POST' http://localhost:3000/api/nodes/1/v1/chaos/crash
expect 403 "cross-site form POST" -X POST -H 'Content-Type: application/x-www-form-urlencoded' --data '' http://localhost:3000/api/nodes/1/v1/chaos/crash
expect 415 "non-JSON chaos call" -X POST -H 'X-Aegis-Console: 1' -H 'Content-Type: text/plain' --data '{}' http://localhost:3000/api/nodes/1/v1/chaos/recover
expect 404 "key-value API through the gateway" -H 'X-Aegis-Console: 1' http://localhost:3000/api/nodes/1/v1/kv/e2e/greeting

step "Prometheus and Grafana"
deadline=$((SECONDS + 90))
until [[ $(curl -s 'http://localhost:9090/api/v1/query?query=sum(up%7Bjob%3D%22aegiskv%22%7D)' | json 'int(float(d["data"]["result"][0]["value"][1])) if d["data"]["result"] else 0' 2>/dev/null || echo 0) == 5 ]]; do
  ((SECONDS < deadline)) || fail "Prometheus does not see five healthy targets"
  sleep 3
done
echo "Prometheus: 5/5 nodes scraped over mTLS"
expect 200 "Grafana health" http://localhost:3001/api/health

printf '\n\033[1;32mEnd-to-end checks passed.\033[0m\n'
