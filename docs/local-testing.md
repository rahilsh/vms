# Testing the End-to-End Flow Locally

The source system is **Snowflake**, which cannot run locally. To exercise the full
Snowflake → VMS flow on your machine, the `local` Spring profile points the "Snowflake"
reader datasource at the **same local Postgres** and seeds a `VEHICLE_SERVICE_VW` table that
mimics the Snowflake source view. Everything else (reader → processor → upsert writer →
partitioning → watermark → validation) runs unchanged.

```
 ┌─────────────────────────────────────────────────────────────┐
 │                    Local Postgres (docker)                   │
 │                                                              │
 │  VEHICLE_SERVICE_VW  ←── "Snowflake" reader (partitioned)    │
 │        │                                                     │
 │        ▼ (batch job per partition)                           │
 │  vehicle / vehicle_service / sync_run / sync_partition /     │
 │  sync_watermark / shedlock / BATCH_* (VMS + metadata)        │
 └─────────────────────────────────────────────────────────────┘
```

## Prerequisites
- Java 17, Maven
- Docker (for Postgres)

## 1. Start Postgres
```bash
docker-compose -f docker/docker-compose.yml up -d
# wait until healthy
docker-compose -f docker/docker-compose.yml ps
```
> Uses the standalone `docker-compose` binary. If your Docker has the Compose V2 plugin,
> `docker compose` (with a space) works too.

## 2. Run the app with the `local` profile
The `local` profile:
- runs Liquibase with `contexts: local`, which creates schema **and** seeds
  `VEHICLE_SERVICE_VW`, sample vehicles, and sample source rows (the `local-*` changesets in
  `V1__vms_service_sync_schema.sql`);
- points the Snowflake datasource at local Postgres and uses the Postgres hash
  (`MOD(ABS(hashtextextended(VIN, 0)), ?)`) for partitioning;
- uses `partition-count: 4` and a fast worker poll.

```bash
SPRING_PROFILES_ACTIVE=local mvn spring-boot:run
```

## 3. Trigger a sync

**Full backfill:**
```bash
curl -X POST "http://localhost:8080/api/v1/sync/service?mode=FULL"
```

**Incremental:**
```bash
curl -X POST "http://localhost:8080/api/v1/sync/service?mode=INCREMENTAL"
```

The response is the `SyncValidationReport` (counts, partitions completed, watermark, healthy).

## 4. Verify results (psql)
```bash
docker exec -it vms-postgres psql -U vms -d vms
```
```sql
-- service events landed
SELECT vs.service_id, v.vin, vs.service_date, vs.servicing_dealership
  FROM vehicle_service vs JOIN vehicle v ON v.id = vs.vehicle_id ORDER BY vs.service_id;

-- vehicle rollup columns updated
SELECT vin, customer_number, last_service_date, last_inspection_date FROM vehicle ORDER BY vin;

-- run + partitions (disjoint slices, one claimer each)
SELECT id, mode, status, total_partitions FROM sync_run ORDER BY id DESC LIMIT 1;
SELECT partition_index, status, claimed_by, read_count, write_count, partition_watermark
  FROM sync_partition WHERE run_id = (SELECT max(id) FROM sync_run) ORDER BY partition_index;

-- global watermark (advances only after all partitions complete)
SELECT * FROM sync_watermark;
```

## 5. Exercise specific scenarios (maps to docs/e2e-test-cases.csv)

### Incremental delta (E2E-003)
Insert a new source row with a newer timestamp, then run incremental:
```sql
INSERT INTO VEHICLE_SERVICE_VW
 (SERVICE_ID,VIN,SERVICE_DATE,SERVICING_DEALERSHIP,CUSTOMER_NUMBER,LAST_SERVICE_DATE,LAST_INSPECTION_DATE,SOURCE_LAST_MODIFIED)
VALUES ('SVC-2001','1HGCM82633A004352','2026-03-01','Downtown Motors','CUST-001','2026-03-01','2026-02-01', now());
```
```bash
curl -X POST "http://localhost:8080/api/v1/sync/service?mode=INCREMENTAL"
```
Expect only 1 row read.

### Duplicate / update handling (E2E-005, E2E-006)
Re-run FULL — row count stays the same (upsert on `service_id`). Change a dealership + bump
`SOURCE_LAST_MODIFIED`, run incremental — the existing row is updated in place, not duplicated.

### Skip / bad row (E2E-014, E2E-015)
```sql
-- unknown VIN (skipped: VehicleNotFoundException) -- the source VIN has no vehicle row
INSERT INTO VEHICLE_SERVICE_VW (SERVICE_ID,VIN,SERVICE_DATE,SOURCE_LAST_MODIFIED)
VALUES ('SVC-BAD','UNKNOWNVIN0000001','2026-03-02', now());
```
Run incremental; check `sync_partition.skip_count > 0` and that good rows still persisted.
(A row that fails bean validation — e.g. null SERVICE_ID — is also skipped, but you cannot
insert one here because SERVICE_ID is the source table's primary key.)

### Multi-pod: no overlap (E2E-009, E2E-011)
Run a second instance on another port sharing the same DB:
```bash
SPRING_PROFILES_ACTIVE=local SERVER_PORT=8081 mvn spring-boot:run
```
Trigger a run; then:
```sql
SELECT partition_index, claimed_by, status FROM sync_partition
 WHERE run_id=(SELECT max(id) FROM sync_run);
```
Expect partitions spread across two distinct `claimed_by` values, each partition claimed once.

### Crash reclaim (E2E-017)
Simulate a dead owner by ageing a partition's heartbeat, then let a worker reclaim it:
```sql
UPDATE sync_partition SET status='IN_PROGRESS', claimed_by='dead-pod',
   heartbeat_at = now() - interval '1 hour'
 WHERE run_id=(SELECT max(id) FROM sync_run) AND partition_index=0;
```
On the next worker poll it is reclaimed (`attempts` increments) and completes. Idempotent
upserts guarantee no duplicate data.

### Failed partition blocks watermark (E2E-013)
Force a failure (e.g. temporarily set a tiny `vms.sync.skip-limit` and seed several bad rows).
The run ends `FAILED` and `sync_watermark` does not advance.

## 6. Reset local state
```sql
-- Business + sync-work tables.
TRUNCATE vehicle_service, sync_partition, sync_run RESTART IDENTITY CASCADE;
-- Spring Batch metadata MUST be cleared too. Otherwise, because sync_run.id restarts at 1,
-- a new run reuses identical batch job parameters {runId=1, partitionIndex, ...} and Spring
-- Batch fails with JobInstanceAlreadyCompleteException.
TRUNCATE batch_step_execution_context, batch_step_execution, batch_job_execution_context,
         batch_job_execution_params, batch_job_execution, batch_job_instance RESTART IDENTITY CASCADE;
UPDATE sync_watermark SET last_watermark = TIMESTAMPTZ '1970-01-01 00:00:00+00';
```
> Tip: this only bites when you `RESTART IDENTITY` on `sync_run`. If you let `sync_run.id`
> keep incrementing instead, each run gets a fresh `runId` and no batch-metadata collision.

Or nuke everything:
```bash
docker-compose -f docker/docker-compose.yml down -v && docker-compose -f docker/docker-compose.yml up -d
```

## 7. Automated end-to-end test
`ServiceSyncEndToEndIT` runs the **entire** flow against a real PostgreSQL spun up by
Testcontainers — real Liquibase migrations, real `FOR UPDATE SKIP LOCKED`, real hash
partitioning — with the "Snowflake" reader pointed at the same container. Covers backfill +
field mapping, idempotent re-run (no dups), and incremental delta with in-place update.

```bash
mvn -Dtest=ServiceSyncEndToEndIT test
```

Requires Docker. The test auto-skips when Docker is unavailable.

**Colima users:** Testcontainers does not auto-detect the Colima socket, so export these first
(adjust the path to your Colima profile — find it via `docker context inspect colima`):
```bash
export DOCKER_HOST="unix://$HOME/.colima/default/docker.sock"
export TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE="/var/run/docker.sock"
mvn -Dtest=ServiceSyncEndToEndIT test
```
On Docker Desktop / Linux the default socket is used and no extra config is needed.

See `src/test/java/.../ServiceSyncEndToEndIT.java`.

## Monitoring while testing
- Health: `curl http://localhost:8080/actuator/health`
- Metrics: `curl http://localhost:8080/actuator/prometheus`
- Batch: `curl http://localhost:8080/actuator/batch` (job/step executions)
