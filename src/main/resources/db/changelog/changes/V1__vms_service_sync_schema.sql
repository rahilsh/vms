--liquibase formatted sql

-- =====================================================================
-- VMS service-sync feature: consolidated schema (single-file changelog).
--
-- Represents the FINAL schema state for the Snowflake -> service-DB sync
-- feature, collapsed from the original incremental migrations. Drop this one
-- file into an existing service's Liquibase changelog to add the feature.
--
-- Sections:
--   1. Core business tables (vehicle rollup columns + vehicle_service)
--   2. Sync bookkeeping (sync_watermark)
--   3. Distributed locking (shedlock)
--   4. Parallel partition work tables (sync_run, sync_partition)
--   5. Spring Batch 5 metadata tables (PostgreSQL)
--   6. Local-only test fixtures (context:local; NEVER runs in prod)
--
-- Notes for integrating into an EXISTING service:
--   * The `vehicle` table is assumed to pre-exist; its create is guarded by a
--     precondition and only its rollup columns are added when it already exists.
--   * If Spring Batch metadata tables already exist in the target service, delete
--     section 5 (or its changesets) to avoid duplicates.
--   * Change the changeset author prefix `vms:` if your service uses a convention.
-- =====================================================================


-- =====================================================================
-- 1. CORE BUSINESS TABLES
-- =====================================================================

-- vehicle table.
-- Assumed to already exist in a real environment. The precondition skips
-- creation (marking the changeset as ran) when the table is already there,
-- so this is safe in envs where vehicle is managed elsewhere.
-- vin is the unique business key.
--changeset vms:1-create-vehicle
--preconditions onFail:MARK_RAN onError:MARK_RAN
--precondition-sql-check expectedResult:0 SELECT count(*) FROM information_schema.tables WHERE table_name = 'vehicle'
CREATE TABLE vehicle (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    vin             VARCHAR(17) NOT NULL,
    CONSTRAINT uk_vehicle_vin UNIQUE (vin)
);

-- Current-state / rollup columns owned by the vehicle (not a service event):
--   customer_number      - current ownership
--   last_service_date    - max service date seen (order-independent via GREATEST in writer)
--   last_inspection_date - max inspection date seen
--   rollup_source_last_modified - source_last_modified of the record that last set
--                          the ownership fields; guards "latest source record wins".
--changeset vms:2-vehicle-rollup-columns
ALTER TABLE vehicle ADD COLUMN IF NOT EXISTS customer_number             VARCHAR(64);
ALTER TABLE vehicle ADD COLUMN IF NOT EXISTS last_service_date           DATE;
ALTER TABLE vehicle ADD COLUMN IF NOT EXISTS last_inspection_date        DATE;
ALTER TABLE vehicle ADD COLUMN IF NOT EXISTS rollup_source_last_modified TIMESTAMPTZ;
ALTER TABLE vehicle ADD COLUMN IF NOT EXISTS updated_at                  TIMESTAMPTZ;

-- vehicle_service table: one row per service event.
-- service_id is the unique business key from Snowflake, used for idempotent
-- upserts (duplicate handling). VIN is NOT stored here (normalized): it is
-- reachable via vehicle_id -> vehicle.vin.
--changeset vms:3-create-vehicle-service
CREATE TABLE vehicle_service (
    id                    BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    service_id            VARCHAR(64) NOT NULL,
    vehicle_id            BIGINT      NOT NULL,
    service_date          DATE,
    servicing_dealership  VARCHAR(255),
    source_last_modified  TIMESTAMPTZ,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uk_vehicle_service_service_id UNIQUE (service_id),
    CONSTRAINT fk_vehicle_service_vehicle
        FOREIGN KEY (vehicle_id) REFERENCES vehicle (id)
);
CREATE INDEX idx_vehicle_service_vehicle_id ON vehicle_service (vehicle_id);


-- =====================================================================
-- 2. SYNC BOOKKEEPING
-- =====================================================================

-- sync_watermark: high-water mark of the last SUCCESSFUL incremental run so the
-- next run only pulls records changed since then.
--changeset vms:4-create-sync-watermark
CREATE TABLE sync_watermark (
    sync_name          VARCHAR(100) PRIMARY KEY,
    last_watermark     TIMESTAMPTZ NOT NULL,
    last_run_finished  TIMESTAMPTZ,             -- observability: when the last successful sync finished
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Seed at epoch so the first incremental run behaves like a backfill if a full
-- run has not been executed yet.
--changeset vms:5-seed-sync-watermark
INSERT INTO sync_watermark (sync_name, last_watermark)
VALUES ('vehicle-service-sync', TIMESTAMPTZ '1970-01-01 00:00:00+00');


-- =====================================================================
-- 3. DISTRIBUTED LOCKING (ShedLock)
-- =====================================================================

-- Ensures only ONE pod seeds a scheduled run at a time.
--changeset vms:6-create-shedlock
CREATE TABLE shedlock (
    name       VARCHAR(64)  NOT NULL,
    lock_until TIMESTAMP    NOT NULL,
    locked_at  TIMESTAMP    NOT NULL,
    locked_by  VARCHAR(255) NOT NULL,
    PRIMARY KEY (name)
);


-- =====================================================================
-- 4. PARALLEL PARTITION WORK TABLES
--
-- Enables MULTIPLE pods to process DISJOINT slices of the same run in parallel.
-- A run is split into N partitions (hash of VIN). Pods claim unclaimed
-- partitions atomically via SELECT ... FOR UPDATE SKIP LOCKED, so no two pods
-- ever process the same partition.
-- =====================================================================

--changeset vms:7-create-sync-run
CREATE TABLE sync_run (
    id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sync_name          VARCHAR(100) NOT NULL,
    mode               VARCHAR(20)  NOT NULL,          -- FULL | INCREMENTAL
    total_partitions   INT          NOT NULL,
    run_watermark      TIMESTAMPTZ,                    -- lower-bound watermark used for this run's delta
    status             VARCHAR(20)  NOT NULL DEFAULT 'RUNNING', -- RUNNING | COMPLETED | FAILED
    created_at         TIMESTAMPTZ  NOT NULL DEFAULT now(),
    finished_at        TIMESTAMPTZ
);
CREATE INDEX idx_sync_run_status ON sync_run (sync_name, status);

--changeset vms:8-create-sync-partition
CREATE TABLE sync_partition (
    id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id             BIGINT NOT NULL,
    partition_index    INT    NOT NULL,
    status             VARCHAR(20) NOT NULL DEFAULT 'PENDING', -- PENDING | IN_PROGRESS | COMPLETED | FAILED
    claimed_by         VARCHAR(255),                  -- pod / instance id that owns it
    claimed_at         TIMESTAMPTZ,
    heartbeat_at       TIMESTAMPTZ,                    -- updated while processing; drives dead-pod reclaim
    attempts           INT NOT NULL DEFAULT 0,
    partition_watermark TIMESTAMPTZ,                   -- max source_last_modified processed in THIS partition
    read_count         BIGINT,
    write_count        BIGINT,
    skip_count         BIGINT,
    error_message      VARCHAR(2000),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uk_sync_partition UNIQUE (run_id, partition_index),
    CONSTRAINT fk_sync_partition_run FOREIGN KEY (run_id) REFERENCES sync_run (id)
);
CREATE INDEX idx_sync_partition_claim ON sync_partition (run_id, status);


-- =====================================================================
-- 5. SPRING BATCH 5 METADATA TABLES (PostgreSQL)
--
-- Managed via Liquibase (spring.batch.jdbc.initialize-schema=never) so the batch
-- job repository is restartable and shared across pods.
-- DELETE this section if the target service already provisions these tables.
-- =====================================================================

--changeset vms:batch-1-job-instance
CREATE TABLE BATCH_JOB_INSTANCE (
    JOB_INSTANCE_ID BIGINT NOT NULL PRIMARY KEY,
    VERSION BIGINT,
    JOB_NAME VARCHAR(100) NOT NULL,
    JOB_KEY VARCHAR(32) NOT NULL,
    CONSTRAINT JOB_INST_UN UNIQUE (JOB_NAME, JOB_KEY)
);

--changeset vms:batch-2-job-execution
CREATE TABLE BATCH_JOB_EXECUTION (
    JOB_EXECUTION_ID BIGINT NOT NULL PRIMARY KEY,
    VERSION BIGINT,
    JOB_INSTANCE_ID BIGINT NOT NULL,
    CREATE_TIME TIMESTAMP NOT NULL,
    START_TIME TIMESTAMP DEFAULT NULL,
    END_TIME TIMESTAMP DEFAULT NULL,
    STATUS VARCHAR(10),
    EXIT_CODE VARCHAR(2500),
    EXIT_MESSAGE VARCHAR(2500),
    LAST_UPDATED TIMESTAMP,
    CONSTRAINT JOB_INST_EXEC_FK FOREIGN KEY (JOB_INSTANCE_ID)
        REFERENCES BATCH_JOB_INSTANCE (JOB_INSTANCE_ID)
);

--changeset vms:batch-3-job-execution-params
CREATE TABLE BATCH_JOB_EXECUTION_PARAMS (
    JOB_EXECUTION_ID BIGINT NOT NULL,
    PARAMETER_NAME VARCHAR(100) NOT NULL,
    PARAMETER_TYPE VARCHAR(100) NOT NULL,
    PARAMETER_VALUE VARCHAR(2500),
    IDENTIFYING CHAR(1) NOT NULL,
    CONSTRAINT JOB_EXEC_PARAMS_FK FOREIGN KEY (JOB_EXECUTION_ID)
        REFERENCES BATCH_JOB_EXECUTION (JOB_EXECUTION_ID)
);

--changeset vms:batch-4-step-execution
CREATE TABLE BATCH_STEP_EXECUTION (
    STEP_EXECUTION_ID BIGINT NOT NULL PRIMARY KEY,
    VERSION BIGINT NOT NULL,
    STEP_NAME VARCHAR(100) NOT NULL,
    JOB_EXECUTION_ID BIGINT NOT NULL,
    CREATE_TIME TIMESTAMP NOT NULL,
    START_TIME TIMESTAMP DEFAULT NULL,
    END_TIME TIMESTAMP DEFAULT NULL,
    STATUS VARCHAR(10),
    COMMIT_COUNT BIGINT,
    READ_COUNT BIGINT,
    FILTER_COUNT BIGINT,
    WRITE_COUNT BIGINT,
    READ_SKIP_COUNT BIGINT,
    WRITE_SKIP_COUNT BIGINT,
    PROCESS_SKIP_COUNT BIGINT,
    ROLLBACK_COUNT BIGINT,
    EXIT_CODE VARCHAR(2500),
    EXIT_MESSAGE VARCHAR(2500),
    LAST_UPDATED TIMESTAMP,
    CONSTRAINT JOB_EXEC_STEP_FK FOREIGN KEY (JOB_EXECUTION_ID)
        REFERENCES BATCH_JOB_EXECUTION (JOB_EXECUTION_ID)
);

--changeset vms:batch-5-step-execution-context
CREATE TABLE BATCH_STEP_EXECUTION_CONTEXT (
    STEP_EXECUTION_ID BIGINT NOT NULL PRIMARY KEY,
    SHORT_CONTEXT VARCHAR(2500) NOT NULL,
    SERIALIZED_CONTEXT TEXT,
    CONSTRAINT STEP_EXEC_CTX_FK FOREIGN KEY (STEP_EXECUTION_ID)
        REFERENCES BATCH_STEP_EXECUTION (STEP_EXECUTION_ID)
);

--changeset vms:batch-6-job-execution-context
CREATE TABLE BATCH_JOB_EXECUTION_CONTEXT (
    JOB_EXECUTION_ID BIGINT NOT NULL PRIMARY KEY,
    SHORT_CONTEXT VARCHAR(2500) NOT NULL,
    SERIALIZED_CONTEXT TEXT,
    CONSTRAINT JOB_EXEC_CTX_FK FOREIGN KEY (JOB_EXECUTION_ID)
        REFERENCES BATCH_JOB_EXECUTION (JOB_EXECUTION_ID)
);

--changeset vms:batch-7-sequences
CREATE SEQUENCE BATCH_STEP_EXECUTION_SEQ MAXVALUE 9223372036854775807 NO CYCLE;
CREATE SEQUENCE BATCH_JOB_EXECUTION_SEQ MAXVALUE 9223372036854775807 NO CYCLE;
CREATE SEQUENCE BATCH_JOB_SEQ MAXVALUE 9223372036854775807 NO CYCLE;


-- =====================================================================
-- 6. LOCAL-ONLY TEST FIXTURES (context:local)
--
-- Creates VEHICLE_SERVICE_VW as a real table to mimic the Snowflake source view,
-- seeds vehicles, and seeds sample source rows so the full flow can be exercised
-- end-to-end locally. NEVER runs in prod (guarded by context=local).
-- =====================================================================

--changeset vms:local-1-source-view context:local
CREATE TABLE IF NOT EXISTS VEHICLE_SERVICE_VW (
    SERVICE_ID            VARCHAR(64) PRIMARY KEY,
    VIN                   VARCHAR(17) NOT NULL,
    SERVICE_DATE          DATE,
    SERVICING_DEALERSHIP  VARCHAR(255),
    CUSTOMER_NUMBER       VARCHAR(64),
    LAST_SERVICE_DATE     DATE,
    LAST_INSPECTION_DATE  DATE,
    SOURCE_LAST_MODIFIED  TIMESTAMPTZ NOT NULL
);

--changeset vms:local-2-seed-vehicles context:local
INSERT INTO vehicle (vin) VALUES
  ('1HGCM82633A004352'),
  ('1FTFW1ET5DFC10312'),
  ('5YJ3E1EA7KF317460'),
  ('WBA8E9G50GNT12345'),
  ('JH4KA7660MC012345')
ON CONFLICT (vin) DO NOTHING;

--changeset vms:local-3-seed-source-rows context:local
INSERT INTO VEHICLE_SERVICE_VW
  (SERVICE_ID, VIN, SERVICE_DATE, SERVICING_DEALERSHIP, CUSTOMER_NUMBER, LAST_SERVICE_DATE, LAST_INSPECTION_DATE, SOURCE_LAST_MODIFIED)
VALUES
  ('SVC-1001','1HGCM82633A004352','2026-01-05','Downtown Motors','CUST-001','2026-01-05','2025-12-01','2026-01-05 10:00:00+00'),
  ('SVC-1002','1FTFW1ET5DFC10312','2026-01-06','Uptown Auto',    'CUST-002','2026-01-06','2025-11-15','2026-01-06 11:00:00+00'),
  ('SVC-1003','5YJ3E1EA7KF317460','2026-01-07','EV Center',      'CUST-003','2026-01-07','2025-12-20','2026-01-07 09:30:00+00'),
  ('SVC-1004','WBA8E9G50GNT12345','2026-01-08','Bavarian Works', 'CUST-004','2026-01-08','2025-10-10','2026-01-08 14:15:00+00'),
  ('SVC-1005','JH4KA7660MC012345','2026-01-09','Prestige Cars',  'CUST-005','2026-01-09','2025-12-05','2026-01-09 16:45:00+00')
ON CONFLICT (SERVICE_ID) DO NOTHING;
