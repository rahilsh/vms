package com.vms;

import static org.assertj.core.api.Assertions.assertThat;

import com.vms.batch.SyncMode;
import com.vms.domain.SyncRun;
import com.vms.domain.SyncStatus;
import com.vms.service.ServiceSyncLauncher;
import com.vms.service.SyncValidationService;
import com.vms.service.WatermarkService;
import com.vms.dto.SyncValidationReport;
import java.time.OffsetDateTime;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * TRUE end-to-end flow test against a real PostgreSQL (Testcontainers), running the real
 * Liquibase migrations (incl. the {@code local}-context source seed for VEHICLE_SERVICE_VW),
 * the real {@code FOR UPDATE SKIP LOCKED} claim, and the Postgres hash partitioning.
 *
 * <p>The "Snowflake" reader datasource is pointed at the SAME Postgres container. Covers
 * backfill, field mapping, skip handling, partitioning, watermark advance, dedup/upsert and
 * incremental delta. Maps to docs/e2e-test-cases.csv.
 *
 * <p>Requires Docker. Skips automatically when Docker is unavailable.
 */
@SpringBootTest
@Testcontainers
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@org.junit.jupiter.api.condition.EnabledIf(
    value = "isDockerAvailable",
    disabledReason = "Docker not available")
class ServiceSyncEndToEndIT {

  @Container
  static final PostgreSQLContainer<?> POSTGRES =
      new PostgreSQLContainer<>("postgres:15")
          .withDatabaseName("vms")
          .withUsername("vms")
          .withPassword("vms");

  static boolean isDockerAvailable() {
    try {
      return DockerClientFactory.instance().isDockerAvailable();
    } catch (Throwable t) {
      return false;
    }
  }

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry registry) {
    // VMS main datasource -> the container.
    registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
    registry.add("spring.datasource.username", POSTGRES::getUsername);
    registry.add("spring.datasource.password", POSTGRES::getPassword);
    registry.add("spring.datasource.driver-class-name", () -> "org.postgresql.Driver");
    registry.add("spring.jpa.hibernate.ddl-auto", () -> "validate");

    // Run real Liquibase incl. local fixtures (creates VEHICLE_SERVICE_VW + seeds data).
    registry.add("spring.liquibase.enabled", () -> "true");
    registry.add("spring.liquibase.contexts", () -> "local");
    registry.add("spring.sql.init.mode", () -> "never");
    registry.add("spring.batch.jdbc.initialize-schema", () -> "never");

    // "Snowflake" reader -> same Postgres container; Postgres hash for partitioning.
    registry.add("snowflake.jdbc-url", POSTGRES::getJdbcUrl);
    registry.add("snowflake.user", POSTGRES::getUsername);
    registry.add("snowflake.password", POSTGRES::getPassword);
    registry.add(
        "vms.sync.partition-hash-expr", () -> "MOD(ABS(hashtextextended(VIN, 0)), ?)");
    registry.add("vms.sync.partition-count", () -> "4");
    registry.add("vms.sync.scheduler-enabled", () -> "false");
  }

  @Autowired private ServiceSyncLauncher launcher;
  @Autowired private SyncValidationService validationService;
  @Autowired private WatermarkService watermarkService;
  @Autowired private JdbcTemplate jdbc;

  @Test
  @Order(1)
  void fullBackfill_persistsServicesAndVehicleRollup() {
    // E2E-001, E2E-002, E2E-008, E2E-012
    SyncRun run = launcher.startRunAndWork(SyncMode.FULL);
    SyncValidationReport report = validationService.validate(run);

    assertThat(run.getStatus()).isEqualTo(SyncStatus.COMPLETED);
    assertThat(report.getCompletedPartitions()).isEqualTo(run.getTotalPartitions());
    assertThat(report.getFailedPartitions()).isZero();

    // 5 seeded source rows -> 5 service rows.
    Long serviceCount = jdbc.queryForObject("SELECT count(*) FROM vehicle_service", Long.class);
    assertThat(serviceCount).isEqualTo(5);

    // Field mapping: event columns in vehicle_service.
    String dealership =
        jdbc.queryForObject(
            "SELECT servicing_dealership FROM vehicle_service WHERE service_id='SVC-1001'",
            String.class);
    assertThat(dealership).isEqualTo("Downtown Motors");

    // Rollup columns applied to the vehicle row.
    String customer =
        jdbc.queryForObject(
            "SELECT customer_number FROM vehicle WHERE vin='1HGCM82633A004352'", String.class);
    assertThat(customer).isEqualTo("CUST-001");

    // Watermark advanced (all partitions COMPLETED).
    OffsetDateTime watermark = watermarkService.getWatermark(WatermarkService.SERVICE_SYNC);
    assertThat(watermark).isAfter(OffsetDateTime.parse("1970-01-01T00:00:00Z"));
  }

  @Test
  @Order(2)
  void rerun_isIdempotent_noDuplicates() {
    // E2E-005
    Long before = jdbc.queryForObject("SELECT count(*) FROM vehicle_service", Long.class);
    SyncRun run = launcher.startRunAndWork(SyncMode.FULL);
    assertThat(run.getStatus()).isEqualTo(SyncStatus.COMPLETED);
    Long after = jdbc.queryForObject("SELECT count(*) FROM vehicle_service", Long.class);
    assertThat(after).isEqualTo(before); // upsert on service_id -> no dups
  }

  @Test
  @Order(3)
  void incremental_picksUpOnlyChangedRows_andUpdatesInPlace() {
    // E2E-003, E2E-006
    jdbc.update(
        "UPDATE VEHICLE_SERVICE_VW SET SERVICING_DEALERSHIP='New Dealer', "
            + "SOURCE_LAST_MODIFIED = TIMESTAMPTZ '2026-05-01 00:00:00+00' "
            + "WHERE SERVICE_ID='SVC-1001'");
    jdbc.update(
        "INSERT INTO VEHICLE_SERVICE_VW "
            + "(SERVICE_ID,VIN,SERVICE_DATE,SERVICING_DEALERSHIP,CUSTOMER_NUMBER,LAST_SERVICE_DATE,LAST_INSPECTION_DATE,SOURCE_LAST_MODIFIED) "
            + "VALUES ('SVC-2001','1FTFW1ET5DFC10312', DATE '2026-05-02','Uptown Auto','CUST-002', DATE '2026-05-02', DATE '2026-04-01', TIMESTAMPTZ '2026-05-02 00:00:00+00')");

    SyncRun run = launcher.startRunAndWork(SyncMode.INCREMENTAL);
    assertThat(run.getStatus()).isEqualTo(SyncStatus.COMPLETED);

    String dealership =
        jdbc.queryForObject(
            "SELECT servicing_dealership FROM vehicle_service WHERE service_id='SVC-1001'",
            String.class);
    assertThat(dealership).isEqualTo("New Dealer"); // updated in place

    Long serviceCount = jdbc.queryForObject("SELECT count(*) FROM vehicle_service", Long.class);
    assertThat(serviceCount).isEqualTo(6); // new row added
  }

  @Test
  @Order(4)
  void outOfOrderRecordsForSameVin_produceCorrectRollup() {
    // Two service records for the SAME VIN, where the record with the NEWER source_last_modified
    // is inserted/ordered such that a naive last-writer-wins would clobber the rollup.
    //   - SVC-OOO-NEW: newest ownership + latest service/inspection dates (source T2)
    //   - SVC-OOO-OLD: older ownership + earlier dates, but LARGER SOURCE_LAST_MODIFIED-tiebreak
    //     risk. We give OLD a SMALLER source_last_modified (T1 < T2) but a LATER service_date
    //     to prove date rollups use GREATEST (max date), not processing order.
    String vin = "5YJ3E1EA7KF317460";
    jdbc.update(
        "INSERT INTO VEHICLE_SERVICE_VW "
            + "(SERVICE_ID,VIN,SERVICE_DATE,SERVICING_DEALERSHIP,CUSTOMER_NUMBER,LAST_SERVICE_DATE,LAST_INSPECTION_DATE,SOURCE_LAST_MODIFIED) "
            + "VALUES ('SVC-OOO-NEW', ?, DATE '2026-06-01','EV Center','CUST-NEW', DATE '2026-06-01', DATE '2026-06-15', TIMESTAMPTZ '2026-06-10 00:00:00+00')",
        vin);
    jdbc.update(
        "INSERT INTO VEHICLE_SERVICE_VW "
            + "(SERVICE_ID,VIN,SERVICE_DATE,SERVICING_DEALERSHIP,CUSTOMER_NUMBER,LAST_SERVICE_DATE,LAST_INSPECTION_DATE,SOURCE_LAST_MODIFIED) "
            + "VALUES ('SVC-OOO-OLD', ?, DATE '2026-05-20','EV Center','CUST-OLD', DATE '2026-05-20', DATE '2026-06-20', TIMESTAMPTZ '2026-06-05 00:00:00+00')",
        vin);

    SyncRun run = launcher.startRunAndWork(SyncMode.INCREMENTAL);
    assertThat(run.getStatus()).isEqualTo(SyncStatus.COMPLETED);

    // last_service_date = MAX across both records (2026-06-01 from NEW > 2026-05-20 from OLD).
    java.sql.Date lastService =
        jdbc.queryForObject(
            "SELECT last_service_date FROM vehicle WHERE vin = ?", java.sql.Date.class, vin);
    assertThat(lastService.toLocalDate()).isEqualTo(java.time.LocalDate.parse("2026-06-01"));

    // last_inspection_date = MAX across both (2026-06-20 from OLD > 2026-06-15 from NEW).
    // Proves date rollups are order-independent max, NOT last-writer-wins.
    java.sql.Date lastInspection =
        jdbc.queryForObject(
            "SELECT last_inspection_date FROM vehicle WHERE vin = ?", java.sql.Date.class, vin);
    assertThat(lastInspection.toLocalDate()).isEqualTo(java.time.LocalDate.parse("2026-06-20"));

    // customer_number = ownership from the record with the LATEST source_last_modified
    // (SVC-OOO-NEW at T2=2026-06-10 > SVC-OOO-OLD at T1=2026-06-05) -> CUST-NEW, regardless of
    // which row was written last.
    String customer =
        jdbc.queryForObject(
            "SELECT customer_number FROM vehicle WHERE vin = ?", String.class, vin);
    assertThat(customer).isEqualTo("CUST-NEW");
  }

  @Test
  @Order(5)
  void writeTimeFailure_onOneRow_isSkipped_othersPersist() {
    // Prove a WRITE-TIME DB failure on a single row is isolated & skipped (not fatal), while
    // good rows in the same run still persist and the run COMPLETES.
    //
    // Force a deterministic write-time failure with a CHECK constraint that rejects a poison
    // dealership value. The offending row's INSERT throws DataIntegrityViolationException, which
    // is in the step's skip list -> the row is skipped, others commit.
    jdbc.execute(
        "ALTER TABLE vehicle_service ADD CONSTRAINT ck_no_poison "
            + "CHECK (servicing_dealership <> 'POISON')");
    try {
      Long before = jdbc.queryForObject("SELECT count(*) FROM vehicle_service", Long.class);

      // One good row + one poison row, both for existing VINs, both newer than the watermark.
      jdbc.update(
          "INSERT INTO VEHICLE_SERVICE_VW "
              + "(SERVICE_ID,VIN,SERVICE_DATE,SERVICING_DEALERSHIP,CUSTOMER_NUMBER,LAST_SERVICE_DATE,LAST_INSPECTION_DATE,SOURCE_LAST_MODIFIED) "
              + "VALUES ('SVC-GOOD','WBA8E9G50GNT12345', DATE '2026-07-01','Good Dealer','CUST-G', DATE '2026-07-01', DATE '2026-06-01', TIMESTAMPTZ '2026-07-01 00:00:00+00')");
      jdbc.update(
          "INSERT INTO VEHICLE_SERVICE_VW "
              + "(SERVICE_ID,VIN,SERVICE_DATE,SERVICING_DEALERSHIP,CUSTOMER_NUMBER,LAST_SERVICE_DATE,LAST_INSPECTION_DATE,SOURCE_LAST_MODIFIED) "
              + "VALUES ('SVC-POISON','JH4KA7660MC012345', DATE '2026-07-02','POISON','CUST-P', DATE '2026-07-02', DATE '2026-06-02', TIMESTAMPTZ '2026-07-02 00:00:00+00')");

      SyncRun run = launcher.startRunAndWork(SyncMode.INCREMENTAL);

      // Run still COMPLETES (skip within skip-limit); the poison row is skipped.
      assertThat(run.getStatus()).isEqualTo(SyncStatus.COMPLETED);
      SyncValidationReport report = validationService.validate(run);
      assertThat(report.getSkipCount()).isGreaterThanOrEqualTo(1);

      // Good row persisted; poison row did NOT.
      Long good =
          jdbc.queryForObject(
              "SELECT count(*) FROM vehicle_service WHERE service_id='SVC-GOOD'", Long.class);
      assertThat(good).isEqualTo(1);
      Long poison =
          jdbc.queryForObject(
              "SELECT count(*) FROM vehicle_service WHERE service_id='SVC-POISON'", Long.class);
      assertThat(poison).isZero();

      // Exactly one net new row (the good one).
      Long after = jdbc.queryForObject("SELECT count(*) FROM vehicle_service", Long.class);
      assertThat(after).isEqualTo(before + 1);
    } finally {
      jdbc.execute("ALTER TABLE vehicle_service DROP CONSTRAINT ck_no_poison");
    }
  }
}
