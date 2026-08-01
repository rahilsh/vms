# Order CDC — real-time Postgres → Postgres replication

Streams **inserts, updates and deletes** from a source Postgres `orders` table into a
target Postgres `order_summary` table in near-real-time, using **log-based CDC**.

```
SOURCE Postgres ──WAL──► Debezium PG source ──► Kafka topic ──► Debezium JDBC sink ──upsert/DELETE──► TARGET Postgres
     (orders)              (logical decoding)     (src.public.orders)                                   (order_summary)
```

This is a **config-only** pipeline (no application code): two Kafka Connect connectors
running on the Debezium image.

## Why this design

- **Log-based CDC (Debezium)** reads the source WAL, so it captures **deletes** and is
  correct by construction — no `updated_at` polling, no boundary/commit-skew hazards.
- **Kafka** decouples capture from load: the WAL is decoded **once**, then fan-out/scale
  happens on the consumer side (topic partitions + sink tasks).
- **Debezium JDBC sink** consumes Debezium change events natively: `upsert` on the primary
  key, and `DELETE` on tombstones (`delete.enabled=true`, `primary.key.mode=record_key`).
- **Idempotent** by key (`order_id`) → replays after a restart are no-ops (effectively-once
  persistence on top of at-least-once delivery).

## Components (`docker/docker-compose.yml`)

| Service | Purpose | Port |
|---|---|---|
| `source-postgres` | System of record (`orders`), `wal_level=logical` | 5433 |
| `target-postgres` | Replicated store (`order_summary`) | 5434 |
| `kafka` | KRaft single-node broker (the backbone) | 9092 |
| `connect` | Kafka Connect w/ Debezium source **and** JDBC sink | 8083 |

## Run the end-to-end test

Requires Docker (Colima works). One command brings up a clean stack, registers both
connectors, and asserts snapshot + insert + update + **delete** propagation:

```bash
scripts/e2e-test.sh
```

Tear it down:

```bash
scripts/e2e-test.sh --down
```

## What the test proves

1. **Snapshot** — 3 seeded source rows appear in `order_summary`.
2. **Insert** — a new `orders` row streams through.
3. **Update** — a `status` change is applied to the target row.
4. **Delete** — a hard delete in source removes the target row (tombstone → `DELETE`).

## Connector configs

- [`connectors/source-postgres.json`](connectors/source-postgres.json) — Debezium Postgres source
  (`pgoutput`, slot `debezium_slot`, publication `dbz_publication`, `tombstones.on.delete=true`).
- [`connectors/sink-postgres.json`](connectors/sink-postgres.json) — Debezium JDBC sink
  (`insert.mode=upsert`, `delete.enabled=true`, `primary.key.mode=record_key`, `table.name.format=order_summary`).

## Manual poking

```bash
# source
docker compose -f docker/docker-compose.yml exec source-postgres \
  psql -U postgres -d ordersdb -c "UPDATE orders SET status='DELIVERED' WHERE order_id='ORD-1';"

# target (watch it change)
docker compose -f docker/docker-compose.yml exec target-postgres \
  psql -U postgres -d analytics -c "SELECT * FROM order_summary ORDER BY order_id;"

# connector status
curl -s localhost:8083/connectors/orders-source/status | jq
```

## Transformation

`orders → order_summary` is 1:1 here. For light shaping use **SMTs** on the sink
(rename/drop/cast/route); for derived fields or joins insert a **ksqlDB/Kafka Streams**
stage between the source topic and the sink.

## Production notes

- **Deletes** require `REPLICA IDENTITY FULL` (or key in the identity) on the source table — set in the init SQL.
- Monitor **replication-slot lag** (`pg_replication_slots`) — a stalled sink pins WAL and can fill the source disk.
- **Source failover**: logical slots aren't replicated to standbys pre-PG16; use failover slots or re-snapshot.
- Scale throughput with more topic **partitions** + sink **tasks.max**; keys route by `order_id` so per-row order is preserved.
