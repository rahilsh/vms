package com.vms.batch;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.vms.domain.VehicleService;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.batch.item.Chunk;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.core.namedparam.SqlParameterSource;

/**
 * Writer uses bulk {@code batchUpdate} for throughput on the happy path. When Spring Batch's
 * fault-tolerant scan re-drives a failed chunk one item at a time, it calls {@code write()} with
 * a size-1 chunk; the offending row's DB error then surfaces for that single item and is skipped
 * (the exception is in the step's skip list).
 */
class ServiceUpsertWriterTest {

  private NamedParameterJdbcTemplate jdbc;
  private ServiceUpsertWriter writer;

  @BeforeEach
  void setUp() {
    jdbc = Mockito.mock(NamedParameterJdbcTemplate.class);
    writer = new ServiceUpsertWriter(jdbc);
  }

  private ServiceSyncItem item(String serviceId, long vehicleId) {
    VehicleService svc = new VehicleService();
    svc.setServiceId(serviceId);
    svc.setVehicleId(vehicleId);
    svc.setServiceDate(LocalDate.of(2026, 1, 1));
    svc.setServicingDealership("Dealer");
    svc.setSourceLastModified(OffsetDateTime.parse("2026-01-01T00:00:00Z"));
    return new ServiceSyncItem(
        vehicleId,
        svc,
        "CUST-1",
        LocalDate.of(2026, 1, 1),
        LocalDate.of(2025, 12, 1),
        OffsetDateTime.parse("2026-01-01T00:00:00Z"));
  }

  @Test
  void writesChunkAsTwoBulkBatches() {
    writer.write(new Chunk<>(List.of(item("SVC-1", 1L), item("SVC-2", 2L), item("SVC-3", 3L))));

    // One batchUpdate for the service upsert + one for the vehicle rollup (bulk, for throughput),
    // regardless of chunk size.
    verify(jdbc, times(2)).batchUpdate(any(String.class), any(SqlParameterSource[].class));
  }

  @Test
  void sizeOneChunkFailure_propagates_forSkipping() {
    // Simulate the scan phase: a size-1 chunk whose single row violates a DB constraint.
    when(jdbc.batchUpdate(any(String.class), any(SqlParameterSource[].class)))
        .thenThrow(new DataIntegrityViolationException("constraint violation on SVC-BAD"));

    Chunk<ServiceSyncItem> singleBadRow = new Chunk<>(List.of(item("SVC-BAD", 99L)));

    // The exception surfaces for THIS item -> Spring Batch skips it (it's in the skip list).
    assertThatThrownBy(() -> writer.write(singleBadRow))
        .isInstanceOf(DataIntegrityViolationException.class);
  }

  @Test
  void emptyChunkIsNoOp() {
    writer.write(new Chunk<>(List.of()));
    verify(jdbc, times(0)).batchUpdate(any(String.class), any(SqlParameterSource[].class));
  }
}
