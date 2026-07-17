# VMS — Vehicle Management System

Synchronizes vehicle **service** information from **Snowflake** into a **Postgres** data store
using **Spring Batch**. Supports full/backfill and nightly incremental syncs, and scales
horizontally: multiple pods process **disjoint** slices of the same run in parallel.

## What it does

For each service record from Snowflake it:
- upserts a **service event** row into `vehicle_service` (keyed by `service_id`), and
- updates the owning **vehicle**'s current-state rollup columns (`customer_number`,
  `last_service_date`, `last_inspection_date`).

The vehicle is resolved by **VIN** (the source's business key) to a `vehicle_id`. Vehicles are
assumed to pre-exist; VIN is not duplicated on the service row (reachable via the FK).

## Data flow

```
Snowflake (VEHICLE_SERVICE_VW, abstracted query)
        │   WHERE source_last_modified > :watermark          (incremental delta)
        │   AND   MOD(ABS(HASH(VIN)), :N) = :partitionIndex  (disjoint hash slice)
        ▼
  JdbcCursorItemReader  →  Processor (validate + resolve VIN→vehicle)
                        →  Upsert Writer (vehicle_service + vehicle rollup)
        ▼
  watermark advanced (only after ALL partitions of the run succeed)
```

## Guarantees

| Guarantee | What it means | How it's enforced |
|---|---|---|
| **At-least-once delivery** | Every source change is processed at least once; a crash/failure causes reprocessing, never a silent skip. | Watermark advances **only** after all partitions of a run succeed; otherwise the delta is re-pulled next run. |
| **Effectively-once persistence** | Despite at-least-once processing, the final DB state is correct — reprocessing a record is a no-op. | Idempotent upsert on `service_id` + `source_last_modified` guard. |
| **No data loss / no gaps** | No source record in the watermark window is ever missed. | Global watermark only moves forward when every partition of the run COMPLETED (MAX of per-partition maxima). |
| **No duplicates** | One row per `service_id` in the destination. | `UNIQUE (service_id)` + `ON CONFLICT DO UPDATE`. |
| **No cross-pod overlap** | Two pods never process the same row, even at scale. | VIN-hash partitioning + `SELECT ... FOR UPDATE SKIP LOCKED` claim. |
| **Bad-row tolerance** | One malformed/rejected row never blocks the rest; it's skipped (up to a bounded limit), not fatal. | Step skip list (validation *and* write-time integrity errors) + Spring Batch's per-item skip scan. |
| **Single seeder per trigger** | A scheduled run is created exactly once, even with many pods. | ShedLock around run creation. |
| **Order-independent rollup** | Vehicle rollup is correct regardless of the order records are processed. | `GREATEST` for date columns; source-recency guard for ownership. |
| **Monotonic watermark** | The sync bookmark never moves backward. | `advanceWatermark` only accepts a strictly greater value. |
| **Crash / restart safety** | A dead pod's in-flight work is recovered without duplication. | Restartable Spring Batch + partition lease/heartbeat reclaim; transactional chunks. |

> **Not guaranteed:** exactly-once *processing* (a record may be read/processed more than once —
> persistence is what's effectively-once), and strict global ordering of writes (order-independence
> is provided instead, which is stronger for correctness here).

## Key design decisions

| Concern | Approach |
|---|---|
| **Incremental sync** | `sync_watermark` bookmark = max `source_last_modified` processed. Incremental runs pull only rows after it. FULL ignores it (scans from epoch). |
| **Parallelism across pods** | A run is split into N **partitions** (hash of VIN). Pods claim partitions atomically via `SELECT ... FOR UPDATE SKIP LOCKED`, so no two pods ever process the same rows. |
| **One seeder per run** | **ShedLock** guards run *creation* only — exactly one pod seeds the partitions per trigger; all pods then drain in parallel. |
| **Watermark advance** | Global watermark advances to the **MAX** of per-partition maxima, and **only** when every partition COMPLETED. A failed partition leaves it untouched → next run reprocesses the delta. |
| **Duplicate handling** | `INSERT ... ON CONFLICT (service_id) DO UPDATE`, guarded by `source_last_modified` so stale records don't overwrite fresher ones. Idempotent → safe to reprocess. |
| **Order-independent rollup** | `last_service_date`/`last_inspection_date` use `GREATEST` (max date wins); `customer_number` uses a source-recency guard (latest source record wins). Correct regardless of processing order. |
| **Bad-row isolation** | The writer uses **bulk `batchUpdate`** for throughput. On a write failure, Spring Batch's fault-tolerant **skip scan** re-drives the chunk one item at a time, so one bad row — validation *or* write-time DB error — is skipped and logged while the rest of the chunk commits. |
| **Crash recovery** | Restartable Spring Batch (JobRepository in Postgres) + partition lease/heartbeat: a dead pod's partition is reclaimed by another after the lease expires. |
| **Graceful shutdown** | `server.shutdown: graceful` + transactional chunks — in-flight chunk commits on SIGTERM; the job is restartable. |

### Why the partition-launch retry exists

Partition claiming (`SKIP LOCKED`) prevents collisions on **business** data, but every partition
job still writes to Spring Batch's **shared** metadata tables (`BATCH_JOB_EXECUTION_CONTEXT`,
etc.). When several pods launch jobs simultaneously, Postgres can abort one transaction with a
**transient** lock/serialization error (e.g. `CannotAcquireLockException`) to protect
consistency. These are momentary, not corruption.

`PartitionWorkerRunner.launchWithRetry(...)` retries the launch up to 5 times with a
**randomized backoff** (jitter de-synchronizes the pods so they don't re-collide). Only
transient exceptions are retried — genuine errors fail fast. If retries are exhausted the
partition fails, the run fails, and the delta is reprocessed on the next run (idempotent, safe).
This was added after a 3-pod test surfaced the contention; it is covered by
`PartitionWorkerRunnerTest`.

### Failure handling — what happens when a row fails

Behavior depends on the failure type:

| Failure | Handling | Outcome |
|---|---|---|
| **Transient chunk error** (deadlock, lock timeout, connection blip) | Chunk retried up to `retry-limit` (3) | Usually succeeds on retry; no duplicates (idempotent). |
| **Bad data** (unknown VIN, invalid record) — caught in the processor | Skipped (`VehicleNotFoundException`, `IllegalArgumentException`) | Row skipped + logged; `skip_count`++; other rows persist. |
| **Write-time integrity error** (constraint/FK violation at insert) | Skipped (`DataIntegrityViolationException`); Spring Batch's skip scan isolates the row (re-drives the chunk item-by-item) | The one bad row is skipped + logged; the rest of the chunk commits. |
| **Skips exceed `skip-limit`** (default 100) | Step fails | Partition → run FAILED; watermark held; delta reprocessed next run. |
| **Non-retryable, non-skippable error** | Chunk rolls back, step fails | Partition → run FAILED; watermark held; delta reprocessed next run (idempotent). |

In every case: **no data loss and no duplicates.** A bad row is either skipped-and-logged (visible
in `skip_count` / the `SyncValidationReport`), or the run fails and the unchanged watermark causes
the delta to be safely reprocessed. Writes use bulk `batchUpdate` for throughput; on a chunk
failure Spring Batch's skip scan re-drives the chunk item-by-item so a single poison row is skipped
rather than failing the whole chunk (idempotent upserts make the scan's re-writes no-ops). Covered
by `ServiceUpsertWriterTest` and the
`ServiceSyncEndToEndIT.writeTimeFailure_onOneRow_isSkipped_othersPersist` E2E test.

## Tech stack

Java 17 · Spring Boot 3.1.x · Spring Batch 5 · PostgreSQL · Snowflake JDBC · Liquibase ·
ShedLock · Micrometer/Actuator.

## Database schema

Single consolidated Liquibase changelog:
`src/main/resources/db/changelog/changes/V1__vms_service_sync_schema.sql`
(core tables, sync bookkeeping, ShedLock, partition work tables, Spring Batch metadata, and
`context:local` test fixtures). See the file header for notes on dropping it into another service.

## Run it locally

Requires Docker (Postgres) — Snowflake is *not* needed locally; the `local` profile points the
"Snowflake" reader at the same Postgres and seeds a `VEHICLE_SERVICE_VW` source table.

```bash
docker-compose -f docker/docker-compose.yml up -d
SPRING_PROFILES_ACTIVE=local mvn spring-boot:run
```

Trigger a sync:
```bash
curl -X POST "http://localhost:8080/api/v1/sync/service?mode=FULL"          # backfill
curl -X POST "http://localhost:8080/api/v1/sync/service?mode=INCREMENTAL"    # delta
```

Full details, verification queries, and scenario recipes: **[docs/local-testing.md](docs/local-testing.md)**.

## Configuration (key properties)

| Property | Default | Purpose |
|---|---|---|
| `vms.sync.partition-count` | 16 | Disjoint hash slices per run |
| `vms.sync.chunk-size` | 500 | Rows per transactional chunk |
| `vms.sync.partition-hash-expr` | `MOD(ABS(HASH(VIN)), ?)` | Dialect hash (Snowflake vs Postgres) |
| `vms.sync.partition-lease-seconds` | 900 | Dead-pod reclaim threshold |
| `vms.sync.incremental-cron` | `0 0 1 * * *` | Nightly seed schedule |
| `vms.sync.scheduler-enabled` | true | Enable the cron seeder + worker loop |

## Testing

```bash
mvn test      # fast unit + slice tests
mvn verify    # + Testcontainers end-to-end tests against real Postgres (requires Docker)
```

Test cases: **[docs/e2e-test-cases.csv](docs/e2e-test-cases.csv)**.

## Monitoring

- Health: `GET /actuator/health`
- Metrics (Prometheus): `GET /actuator/prometheus`
- Batch jobs/steps: `GET /actuator/batch`
- Each sync returns a `SyncValidationReport` (read/write/skip counts, partitions, watermark, healthy flag).
