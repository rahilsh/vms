#!/usr/bin/env bash
#
# Load test: generate N rows in MySQL and measure real-time replication to
# Postgres via CDC. Prints source insert rate, end-to-end catch-up time,
# effective replication throughput, tail lag, and a projection to 1B rows.
#
# Usage:
#   scripts/loadtest.sh [N] [BATCH]     # defaults: N=1000000  BATCH=10000
#
source "$(dirname "$0")/lib.sh"

N="${1:-1000000}"
BATCH="${2:-10000}"
POLL_TIMEOUT=3600

info "Load test: N=$N rows, batch=$BATCH"

info "1/4  Starting a clean stack"
$COMPOSE down -v >/dev/null 2>&1 || true
$COMPOSE up -d
wait_for_connect
register_connectors connectors/source-mysql.json connectors/sink-postgres.json
wait_running orders-source order-summary-sink

info "2/4  Waiting for snapshot to settle (seed rows)"
seed=$(src_sql "SELECT count(*) FROM orders;")
for i in $(seq 1 60); do
  [[ "$(tgt_sql "SELECT count(*) FROM order_summary;")" == "$seed" ]] && break
  sleep 2
done
green "  snapshot settled ($seed seed rows in target)"

info "3/4  Generating $N rows in MySQL (streaming through CDC concurrently)"
gen_start=$(now)
src_sql "CALL gen_orders($N, $BATCH);"
gen_end=$(now)
src_total=$(src_sql "SELECT count(*) FROM orders;")
green "  generation done; source now has $src_total rows"

info "4/4  Waiting for Postgres target to catch up to $src_total"
start_wait=$(date +%s)
while true; do
  tcount=$(tgt_sql "SELECT count(*) FROM order_summary;" | tr -d '[:space:]')
  (( tcount >= src_total )) && break
  (( $(date +%s) - start_wait > POLL_TIMEOUT )) && { red "  timed out; target at $tcount / $src_total"; break; }
  sleep 2
done
t_done=$(now)

# Best-effort: sink consumer-group lag (should be ~0 once caught up).
lag=$($COMPOSE exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
        --bootstrap-server localhost:9092 --describe --group connect-order-summary-sink 2>/dev/null \
        | awk 'NR>1 && $6 ~ /^[0-9]+$/ {s+=$6} END{print s+0}')

echo
info "===== STATS ====="
N="$N" GEN_START="$gen_start" GEN_END="$gen_end" T_DONE="$t_done" \
SRC_TOTAL="$src_total" TCOUNT="$tcount" LAG="${lag:-n/a}" python3 - <<'PY'
import os
N        = int(os.environ["N"])
gen      = float(os.environ["GEN_END"]) - float(os.environ["GEN_START"])
e2e      = float(os.environ["T_DONE"])  - float(os.environ["GEN_START"])
tail     = float(os.environ["T_DONE"])  - float(os.environ["GEN_END"])
src_rate = N / gen if gen  > 0 else 0
e2e_rate = N / e2e if e2e  > 0 else 0
def hms(s): return f"{int(s//3600)}h {int(s%3600//60)}m {s%60:4.1f}s"
print(f"  rows generated (N)          : {N:,}")
print(f"  source rows total           : {os.environ['SRC_TOTAL']}")
print(f"  target rows replicated      : {os.environ['TCOUNT']}")
print(f"  sink consumer lag (end)     : {os.environ['LAG']}")
print( "  ----")
print(f"  source insert time          : {hms(gen)}")
print(f"  source insert rate          : {src_rate:,.0f} rows/s")
print( "  ----")
print(f"  end-to-end catch-up time    : {hms(e2e)}   (first insert -> target fully caught up)")
print(f"  effective replication rate  : {e2e_rate:,.0f} rows/s")
print(f"  tail lag after last insert  : {tail:5.1f}s")
print( "  ----")
if e2e_rate > 0:
    proj = 1_000_000_000 / e2e_rate
    print(f"  projection: 1,000,000,000 rows @ {e2e_rate:,.0f} rows/s  ~=  {hms(proj)}")
    print( "  (linear projection; real 1B needs adequate CPU/disk/partitions — see README)")
PY
echo
green "Load test complete. Run scripts/reconcile.sh to verify no rows are missing."
