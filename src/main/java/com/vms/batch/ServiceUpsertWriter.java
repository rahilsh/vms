package com.vms.batch;

import java.time.OffsetDateTime;
import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.StepExecution;
import org.springframework.batch.core.annotation.BeforeStep;
import org.springframework.batch.item.Chunk;
import org.springframework.batch.item.ItemWriter;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.core.namedparam.SqlParameterSource;

/**
 * Persists a chunk of {@link ServiceSyncItem} into VMS:
 *
 * <ol>
 *   <li>UPSERT into {@code vehicle_service} keyed by {@code service_id} (idempotent /
 *       duplicate handling; existing rows are UPDATED, new rows INSERTED).
 *   <li>UPDATE the owning {@code vehicle} row's current-state columns (ownership + last
 *       service / inspection dates).
 * </ol>
 *
 * The max {@code source_last_modified} seen in the chunk is stashed in the step execution
 * context; this is committed transactionally with the chunk so it survives crashes.
 */
@Slf4j
public class ServiceUpsertWriter implements ItemWriter<ServiceSyncItem> {

  public static final String MAX_WATERMARK_KEY = "max.source.last.modified";

  private static final String UPSERT_SERVICE =
      """
      INSERT INTO vehicle_service
          (service_id, vehicle_id, service_date, servicing_dealership,
           source_last_modified, created_at, updated_at)
      VALUES
          (:serviceId, :vehicleId, :serviceDate, :servicingDealership,
           :sourceLastModified, now(), now())
      ON CONFLICT (service_id) DO UPDATE SET
          vehicle_id           = EXCLUDED.vehicle_id,
          service_date         = EXCLUDED.service_date,
          servicing_dealership = EXCLUDED.servicing_dealership,
          source_last_modified = EXCLUDED.source_last_modified,
          updated_at           = now()
      WHERE vehicle_service.source_last_modified IS NULL
         OR EXCLUDED.source_last_modified >= vehicle_service.source_last_modified
      """;

  private static final String UPDATE_VEHICLE =
      """
      UPDATE vehicle SET
          -- Date rollups are order-independent: only ever advance to the max date seen.
          last_service_date    = CASE
                                   WHEN last_service_date IS NULL THEN :lastServiceDate
                                   WHEN :lastServiceDate IS NULL THEN last_service_date
                                   ELSE GREATEST(last_service_date, :lastServiceDate)
                                 END,
          last_inspection_date = CASE
                                   WHEN last_inspection_date IS NULL THEN :lastInspectionDate
                                   WHEN :lastInspectionDate IS NULL THEN last_inspection_date
                                   ELSE GREATEST(last_inspection_date, :lastInspectionDate)
                                 END,
          -- Ownership is "latest source record wins": only overwrite when THIS record is at
          -- least as fresh (by source_last_modified) as the one that last set it. This makes
          -- the result independent of processing order within/across chunks and runs.
          customer_number      = CASE
                                   WHEN rollup_source_last_modified IS NULL
                                        OR :sourceLastModified >= rollup_source_last_modified
                                     THEN :customerNumber
                                   ELSE customer_number
                                 END,
          rollup_source_last_modified = CASE
                                   WHEN rollup_source_last_modified IS NULL
                                        OR :sourceLastModified >= rollup_source_last_modified
                                     THEN :sourceLastModified
                                   ELSE rollup_source_last_modified
                                 END,
          updated_at           = now()
      WHERE id = :vehicleId
      """;

  private final NamedParameterJdbcTemplate jdbc;
  private StepExecution stepExecution;

  public ServiceUpsertWriter(NamedParameterJdbcTemplate jdbc) {
    this.jdbc = jdbc;
  }

  @BeforeStep
  public void beforeStep(StepExecution stepExecution) {
    this.stepExecution = stepExecution;
  }

  @Override
  public void write(Chunk<? extends ServiceSyncItem> chunk) {
    List<? extends ServiceSyncItem> items = chunk.getItems();
    if (items.isEmpty()) {
      return;
    }

    // Bulk batchUpdate for throughput on the happy path. On a write failure, Spring Batch's
    // fault-tolerant scan re-drives the chunk one item at a time (write() is called with size-1
    // chunks), at which point a single offending row's DataIntegrityViolationException surfaces
    // for that item and is skipped (see the step's skip list). Idempotent upserts make the
    // scan's re-write of already-written rows a no-op.
    SqlParameterSource[] serviceParams = new SqlParameterSource[items.size()];
    SqlParameterSource[] vehicleParams = new SqlParameterSource[items.size()];
    OffsetDateTime chunkMax = null;

    for (int i = 0; i < items.size(); i++) {
      ServiceSyncItem item = items.get(i);
      var svc = item.getService();

      serviceParams[i] =
          new MapSqlParameterSource()
              .addValue("serviceId", svc.getServiceId())
              .addValue("vehicleId", svc.getVehicleId())
              .addValue("serviceDate", svc.getServiceDate())
              .addValue("servicingDealership", svc.getServicingDealership())
              .addValue("sourceLastModified", svc.getSourceLastModified());

      vehicleParams[i] =
          new MapSqlParameterSource()
              .addValue("vehicleId", item.getVehicleId())
              .addValue("customerNumber", item.getCustomerNumber())
              .addValue("lastServiceDate", item.getLastServiceDate())
              .addValue("lastInspectionDate", item.getLastInspectionDate())
              .addValue("sourceLastModified", item.getSourceLastModified());

      OffsetDateTime slm = item.getSourceLastModified();
      if (slm != null && (chunkMax == null || slm.isAfter(chunkMax))) {
        chunkMax = slm;
      }
    }

    jdbc.batchUpdate(UPSERT_SERVICE, serviceParams);
    jdbc.batchUpdate(UPDATE_VEHICLE, vehicleParams);

    recordWatermark(chunkMax);
    log.debug("Wrote chunk of {} service records; chunk max watermark={}", items.size(), chunkMax);
  }

  /** Track the running max watermark in the step context (committed with the chunk). */
  private void recordWatermark(OffsetDateTime chunkMax) {
    if (chunkMax == null || stepExecution == null) {
      return;
    }
    var ctx = stepExecution.getExecutionContext();
    String current = ctx.getString(MAX_WATERMARK_KEY, null);
    if (current == null || chunkMax.isAfter(OffsetDateTime.parse(current))) {
      ctx.putString(MAX_WATERMARK_KEY, chunkMax.toString());
    }
  }
}
