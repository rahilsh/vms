#!/usr/bin/env bash
#
# Reconciliation: prove no rows are missing (or find the ones that are).
#   1. row-count check (source vs target)
#   2. exact key-set diff  -> lists any missing / extra order_ids
#   3. dead-letter-queue check -> any rows the sink rejected (never silently lost)
#
# Run against a settled pipeline (after loadtest.sh, once the target has caught up).
#
# Usage: scripts/reconcile.sh
#
source "$(dirname "$0")/lib.sh"

SRC_KEYS=/tmp/recon_src_keys
TGT_KEYS=/tmp/recon_tgt_keys

info "1/3  Row counts"
src=$(src_sql "SELECT count(*) FROM orders;" | tr -d '[:space:]')
tgt=$(tgt_sql "SELECT count(*) FROM order_summary;" | tr -d '[:space:]')
printf "  source (MySQL)      : %s\n" "$src"
printf "  target (Postgres)   : %s\n" "$tgt"
[[ "$src" == "$tgt" ]] && green "  counts match" || red "  counts DIFFER by $((src - tgt))"

info "2/3  Exact key-set diff"
src_sql "SELECT order_id FROM orders;"          | LC_ALL=C sort > "$SRC_KEYS"
tgt_sql "SELECT order_id FROM order_summary;"   | LC_ALL=C sort > "$TGT_KEYS"
missing=$(comm -23 "$SRC_KEYS" "$TGT_KEYS"); nmissing=$(printf "%s" "$missing" | grep -c . || true)
extra=$(comm -13 "$SRC_KEYS" "$TGT_KEYS");   nextra=$(printf "%s" "$extra"   | grep -c . || true)
printf "  missing in target   : %s\n" "$nmissing"
printf "  extra in target     : %s\n" "$nextra"
if (( nmissing > 0 )); then red "  first missing keys:"; printf "%s\n" "$missing" | head -10; fi
if (( nextra   > 0 )); then red "  first extra keys:";   printf "%s\n" "$extra"   | head -10; fi

info "3/3  Dead-letter queue (rejected rows)"
dlq=$($COMPOSE exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh \
        --bootstrap-server localhost:9092 --topic dlq.order_summary 2>/dev/null \
        | awk -F: '{s+=$3} END{print s+0}')
printf "  dlq.order_summary   : %s message(s)\n" "${dlq:-0}"
(( ${dlq:-0} > 0 )) && red "  -> inspect the DLQ topic; these rows were rejected, not silently dropped."

echo
if [[ "$src" == "$tgt" && "$nmissing" == "0" && "$nextra" == "0" && "${dlq:-0}" == "0" ]]; then
  green "RECONCILED — source and target are identical, no missing rows, empty DLQ."
  exit 0
else
  red "RECONCILIATION MISMATCH — see details above."
  exit 1
fi
