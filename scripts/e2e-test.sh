#!/usr/bin/env bash
#
# End-to-end test for the Postgres -> Debezium -> Kafka -> JDBC sink -> Postgres
# CDC pipeline. Brings the stack up clean, registers both connectors, then
# verifies snapshot + insert + update + DELETE propagation from source to target.
#
# Usage:
#   scripts/e2e-test.sh          # run the full E2E (leaves the stack running)
#   scripts/e2e-test.sh --down   # tear the stack down and exit
#
set -euo pipefail

cd "$(dirname "$0")/.."

# Support both the `docker compose` plugin and the standalone `docker-compose`.
if docker compose version >/dev/null 2>&1; then
  COMPOSE="docker compose -f docker/docker-compose.yml"
else
  COMPOSE="docker-compose -f docker/docker-compose.yml"
fi
CONNECT_URL="http://localhost:8083"

red()   { printf "\033[31m%s\033[0m\n" "$1"; }
green() { printf "\033[32m%s\033[0m\n" "$1"; }
info()  { printf "\033[36m==> %s\033[0m\n" "$1"; }

src_sql() { $COMPOSE exec -T source-postgres psql -U postgres -d ordersdb  -tAc "$1"; }
tgt_sql() { $COMPOSE exec -T target-postgres psql -U postgres -d analytics -tAc "$1"; }

if [[ "${1:-}" == "--down" ]]; then
  info "Tearing down stack"
  $COMPOSE down -v
  exit 0
fi

FAILURES=0
pass() { green "  PASS: $1"; }
fail() { red   "  FAIL: $1"; FAILURES=$((FAILURES+1)); }

# Poll a target query until it equals the expected value (or time out).
wait_until() {
  local desc="$1" sql="$2" expected="$3" timeout="${4:-60}"
  local start actual
  start=$(date +%s)
  while true; do
    actual="$(tgt_sql "$sql" 2>/dev/null | tr -d '[:space:]' || true)"
    if [[ "$actual" == "$expected" ]]; then
      pass "$desc (got '$actual')"
      return 0
    fi
    if (( $(date +%s) - start > timeout )); then
      fail "$desc — expected '$expected', got '$actual' after ${timeout}s"
      return 1
    fi
    sleep 2
  done
}

# ---------------------------------------------------------------------------
info "1/6  Starting a clean stack"
$COMPOSE down -v >/dev/null 2>&1 || true
$COMPOSE up -d

info "2/6  Waiting for Kafka Connect REST API"
for i in $(seq 1 60); do
  if curl -sf "$CONNECT_URL/" >/dev/null 2>&1; then break; fi
  sleep 3
  if (( i == 60 )); then red "Connect REST never came up"; exit 1; fi
done
green "  Connect is up"

info "3/6  Registering connectors"
for f in connectors/source-postgres.json connectors/sink-postgres.json; do
  name=$(grep -o '"name"[^,]*' "$f" | head -1 | cut -d'"' -f4)
  curl -sf -X DELETE "$CONNECT_URL/connectors/$name" >/dev/null 2>&1 || true
  code=$(curl -s -o /tmp/connresp -w "%{http_code}" -X POST -H "Content-Type: application/json" \
          --data @"$f" "$CONNECT_URL/connectors")
  if [[ "$code" =~ ^20 ]]; then green "  registered $name"; else red "  failed $name ($code): $(cat /tmp/connresp)"; exit 1; fi
done

info "4/6  Waiting for both connectors to reach RUNNING"
for name in orders-source order-summary-sink; do
  for i in $(seq 1 40); do
    state=$(curl -sf "$CONNECT_URL/connectors/$name/status" | grep -o '"state":"[A-Z]*"' | head -2 | tail -1 | cut -d'"' -f4 || true)
    [[ "$state" == "RUNNING" ]] && { green "  $name RUNNING"; break; }
    [[ "$state" == "FAILED" ]] && { red "  $name FAILED"; curl -s "$CONNECT_URL/connectors/$name/status"; exit 1; }
    sleep 3
    (( i == 40 )) && { red "  $name never reached RUNNING"; curl -s "$CONNECT_URL/connectors/$name/status"; exit 1; }
  done
done

# ---------------------------------------------------------------------------
info "5/6  Verifying propagation"

# (a) SNAPSHOT: the 3 seeded rows should land in the target.
wait_until "snapshot copied 3 seed rows" "SELECT count(*) FROM order_summary;" "3"

# (b) INSERT: a brand new order streams through.
src_sql "INSERT INTO orders (order_id,user_id,vendor_id,order_created_at,status)
         VALUES ('ORD-100','USR-9','VENDOR-C','2026-02-01 09:00:00','CREATED');" >/dev/null
wait_until "insert propagated" \
  "SELECT status FROM order_summary WHERE order_id='ORD-100';" "CREATED"

# (c) UPDATE: status change on an existing order.
src_sql "UPDATE orders SET status='SHIPPED' WHERE order_id='ORD-1';" >/dev/null
wait_until "update propagated" \
  "SELECT status FROM order_summary WHERE order_id='ORD-1';" "SHIPPED"

# (d) DELETE: a hard delete in source must remove the row in target.
src_sql "DELETE FROM orders WHERE order_id='ORD-2';" >/dev/null
wait_until "delete propagated (row removed)" \
  "SELECT count(*) FROM order_summary WHERE order_id='ORD-2';" "0"

# ---------------------------------------------------------------------------
info "6/6  Result"
echo
info "Target order_summary:"
$COMPOSE exec -T target-postgres psql -U postgres -d analytics \
  -c "SELECT order_id,user_id,vendor_id,status FROM order_summary ORDER BY order_id;"

echo
if (( FAILURES == 0 )); then
  green "E2E PASSED — insert, update and delete all replicated source -> target."
  echo "(stack left running; tear down with: scripts/e2e-test.sh --down)"
  exit 0
else
  red "E2E FAILED with $FAILURES failing assertion(s)."
  exit 1
fi
