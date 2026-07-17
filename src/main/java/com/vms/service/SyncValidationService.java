package com.vms.service;

import com.vms.batch.SyncMode;
import com.vms.domain.SyncPartition;
import com.vms.domain.SyncRun;
import com.vms.domain.SyncStatus;
import com.vms.repository.SyncPartitionRepository;
import com.vms.dto.SyncValidationReport;
import java.time.OffsetDateTime;
import java.util.List;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

/**
 * Post-run validation: aggregates per-partition results of a run, reconciles against persisted
 * rows, and flags anomalies (failed partitions, orphaned service rows, excessive skips).
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class SyncValidationService {

  private final JdbcTemplate jdbcTemplate;
  private final WatermarkService watermarkService;
  private final SyncPartitionRepository partitionRepository;

  public SyncValidationReport validate(SyncRun run) {
    List<SyncPartition> partitions = partitionRepository.findByRunId(run.getId());

    long read = sum(partitions, SyncPartition::getReadCount);
    long written = sum(partitions, SyncPartition::getWriteCount);
    long skipped = sum(partitions, SyncPartition::getSkipCount);
    long failedPartitions =
        partitions.stream().filter(p -> p.getStatus() == SyncStatus.FAILED).count();
    long completedPartitions =
        partitions.stream().filter(p -> p.getStatus() == SyncStatus.COMPLETED).count();

    Long totalServices =
        jdbcTemplate.queryForObject("SELECT count(*) FROM vehicle_service", Long.class);
    Long orphaned =
        jdbcTemplate.queryForObject(
            "SELECT count(*) FROM vehicle_service vs "
                + "LEFT JOIN vehicle v ON v.id = vs.vehicle_id WHERE v.id IS NULL",
            Long.class);

    OffsetDateTime watermark = watermarkService.getWatermark(WatermarkService.SERVICE_SYNC);

    boolean healthy =
        failedPartitions == 0
            && completedPartitions == run.getTotalPartitions()
            && (orphaned == null || orphaned == 0)
            && skipped <= Math.max(1, read) * 0.05; // <=5% skip rate

    SyncValidationReport report =
        SyncValidationReport.builder()
            .runId(run.getId())
            .mode(SyncMode.valueOf(run.getMode()))
            .status(run.getStatus().name())
            .totalPartitions(run.getTotalPartitions())
            .completedPartitions(completedPartitions)
            .failedPartitions(failedPartitions)
            .readCount(read)
            .writeCount(written)
            .skipCount(skipped)
            .totalServiceRows(totalServices == null ? 0 : totalServices)
            .orphanedServiceRows(orphaned == null ? 0 : orphaned)
            .watermark(watermark)
            .healthy(healthy)
            .build();

    if (!healthy) {
      log.warn("Sync validation FLAGGED anomalies: {}", report);
    } else {
      log.info("Sync validation OK: {}", report);
    }
    return report;
  }

  private static long sum(
      List<SyncPartition> partitions,
      java.util.function.Function<SyncPartition, Long> getter) {
    return partitions.stream().map(getter).filter(java.util.Objects::nonNull).mapToLong(Long::longValue).sum();
  }
}
