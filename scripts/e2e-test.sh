#!/usr/bin/env bash
#
# Functional end-to-end test for MySQL -> Debezium -> Kafka -> JDBC sink -> Postgres.
# Verifies snapshot + insert + update + DELETE propagation from source to target.
#
# Usage:
#   scripts/e2e-test.sh          # run the full E2E (leaves the stack running)
#   scripts/e2e-test.sh --down   # tear the stack down and exit
#
source "$(dirname "$0")/lib.sh"

if [[ "${1:-}" == "--down" ]]; then
  info "Tearing down stack"; $COMPOSE down -v; exit 0
fi

FAILURES=0
pass() { green "  PASS: $1"; }
fail() { red   "  FAIL: $1"; FAILURES=$((FAILURES+1)); }

wait_until() {
  local desc="$1" sql="$2" expected="$3" timeout="${4:-60}" start actual
  start=$(date +%s)
  while true; do
    actual="$(tgt_sql "$sql" 2>/dev/null | tr -d '[:space:]' || true)"
    [[ "$actual" == "$expected" ]] && { pass "$desc (got '$actual')"; return 0; }
    (( $(date +%s) - start > timeout )) && { fail "$desc — expected '$expected', got '$actual'"; return 1; }
    sleep 2
  done
}

info "1/5  Starting a clean stack"
$COMPOSE down -v >/dev/null 2>&1 || true
$COMPOSE up -d

wait_for_connect
register_connectors connectors/source-mysql.json connectors/sink-postgres.json
wait_running orders-source order-summary-sink

info "4/5  Verifying propagation"
wait_until "snapshot copied 3 seed rows" "SELECT count(*) FROM order_summary;" "3"

src_sql "INSERT INTO orders (order_id,user_id,vendor_id,order_created_at,status)
         VALUES ('ORD-100','USR-9','VENDOR-C','2026-02-01 09:00:00','CREATED');"
wait_until "insert propagated" "SELECT status FROM order_summary WHERE order_id='ORD-100';" "CREATED"

src_sql "UPDATE orders SET status='SHIPPED' WHERE order_id='ORD-1';"
wait_until "update propagated" "SELECT status FROM order_summary WHERE order_id='ORD-1';" "SHIPPED"

src_sql "DELETE FROM orders WHERE order_id='ORD-2';"
wait_until "delete propagated (row removed)" "SELECT count(*) FROM order_summary WHERE order_id='ORD-2';" "0"

info "5/5  Result"
echo
$COMPOSE exec -T target-postgres psql -U postgres -d analytics \
  -c "SELECT order_id,user_id,vendor_id,status FROM order_summary ORDER BY order_id;"
echo
if (( FAILURES == 0 )); then
  green "E2E PASSED — snapshot, insert, update and delete all replicated MySQL -> Postgres."
  echo "(stack left running; next: scripts/loadtest.sh   then   scripts/reconcile.sh)"
  exit 0
else
  red "E2E FAILED with $FAILURES failing assertion(s)."; exit 1
fi
