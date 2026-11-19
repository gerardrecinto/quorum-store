#!/usr/bin/env bash
# Three real containers: quorum behavior with a stopped node, hinted handoff on restart,
# and a real network partition made with iptables inside the container.
set -euo pipefail
cd "$(dirname "$0")/.."
N1=http://localhost:18081
say() { printf '\n== %s\n' "$*"; }
req() { curl -s -m 5 -w ' [HTTP %{http_code}]\n' "$@"; }
wait_up() { for _ in $(seq 60); do curl -sf "$1/health" >/dev/null && return 0; sleep 0.5; done; echo "node $1 did not start" >&2; exit 1; }

docker compose up -d --build >/dev/null 2>&1
trap 'docker compose down -v >/dev/null 2>&1' EXIT
for p in 18081 18082 18083; do wait_up http://localhost:$p; done

say "All nodes up: write and read at quorum"
req -X PUT -d v1 "$N1/kv/user:1?w=quorum"
req "$N1/kv/user:1?r=quorum"

say "Stop n3. Quorum still works, ALL fails"
docker compose stop n3 >/dev/null 2>&1
req -X PUT -d v2 "$N1/kv/user:1?w=quorum"
req -X PUT -d v3 "$N1/kv/user:1?w=all"

say "Hints held by n1 for the stopped node"
req "$N1/health"

say "Restart n3. n1 delivers the hint, n3 serves the newest value locally"
docker compose start n3 >/dev/null 2>&1
wait_up http://localhost:18083
for _ in $(seq 20); do
  out=$(curl -s "$N1/health"); case "$out" in *'"hints":0'*) break;; esac; sleep 0.5
done
req "$N1/health"
req "http://localhost:18083/kv/user:1?r=one"

say "Partition n3 from n1 and n2 with iptables (drop packets from n1 and n2)"
IP1=$(docker compose exec -T n1 hostname -i | tr -d '\r'); IP2=$(docker compose exec -T n2 hostname -i | tr -d '\r')
docker compose exec -T n3 iptables -A INPUT -s "$IP1" -j DROP
docker compose exec -T n3 iptables -A INPUT -s "$IP2" -j DROP
req -X PUT -d v4 "$N1/kv/user:1?w=quorum"
req -X PUT -d v5 "$N1/kv/user:1?w=all"

say "Heal the partition. The hint drains and n3 catches up"
docker compose exec -T n3 iptables -F INPUT
for _ in $(seq 40); do
  out=$(curl -s "$N1/health"); case "$out" in *'"hints":0'*) break;; esac; sleep 0.5
done
req "$N1/health"
req "http://localhost:18083/kv/user:1?r=one"
