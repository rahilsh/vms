#!/usr/bin/env bash
# Shared helpers for the CDC harness scripts.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

if docker compose version >/dev/null 2>&1; then
  COMPOSE="docker compose -f docker/docker-compose.yml"
else
  COMPOSE="docker-compose -f docker/docker-compose.yml"
fi
CONNECT_URL="http://localhost:8083"

red()   { printf "\033[31m%s\033[0m\n" "$1"; }
green() { printf "\033[32m%s\033[0m\n" "$1"; }
info()  { printf "\033[36m==> %s\033[0m\n" "$1"; }

# SQL helpers (‑N ‑s = tab-separated, no headers).
src_sql() { $COMPOSE exec -T -e MYSQL_PWD=root source-mysql mysql -N -s -uroot ordersdb -e "$1"; }
tgt_sql() { $COMPOSE exec -T target-postgres psql -U postgres -d analytics -tAc "$1"; }

now() { python3 -c 'import time; print(time.time())'; }

wait_for_connect() {
  info "Waiting for Kafka Connect REST API"
  for i in $(seq 1 60); do
    curl -sf "$CONNECT_URL/" >/dev/null 2>&1 && { green "  Connect is up"; return 0; }
    sleep 3
  done
  red "Connect REST never came up"; exit 1
}

register_connectors() {
  info "Registering connectors"
  for f in "$@"; do
    local name
    name=$(grep -o '"name"[^,]*' "$f" | head -1 | cut -d'"' -f4)
    curl -sf -X DELETE "$CONNECT_URL/connectors/$name" >/dev/null 2>&1 || true
    local code
    code=$(curl -s -o /tmp/connresp -w "%{http_code}" -X POST -H "Content-Type: application/json" \
            --data @"$f" "$CONNECT_URL/connectors")
    [[ "$code" =~ ^20 ]] && green "  registered $name" || { red "  failed $name ($code): $(cat /tmp/connresp)"; exit 1; }
  done
}

wait_running() {
  info "Waiting for connectors to reach RUNNING"
  for name in "$@"; do
    for i in $(seq 1 40); do
      local state
      state=$(curl -sf "$CONNECT_URL/connectors/$name/status" | grep -o '"state":"[A-Z]*"' | head -2 | tail -1 | cut -d'"' -f4 || true)
      [[ "$state" == "RUNNING" ]] && { green "  $name RUNNING"; break; }
      [[ "$state" == "FAILED" ]] && { red "  $name FAILED"; curl -s "$CONNECT_URL/connectors/$name/status"; exit 1; }
      sleep 3
      (( i == 40 )) && { red "  $name never reached RUNNING"; curl -s "$CONNECT_URL/connectors/$name/status"; exit 1; }
    done
  done
}
