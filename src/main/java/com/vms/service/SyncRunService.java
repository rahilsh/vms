package com.vms.service;

import com.vms.batch.SyncMode;
import com.vms.domain.SyncPartition;
import com.vms.domain.SyncRun;
import com.vms.domain.SyncStatus;
import com.vms.repository.SyncPartitionRepository;
import com.vms.repository.SyncRunRepository;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Owns the lifecycle of a partitioned sync run: seeding the run + its partitions (done once,
 * under ShedLock) and finalizing it (advancing the GLOBAL watermark once every partition has
 * COMPLETED).
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class SyncRunService {

  private static final OffsetDateTime EPOCH =
      OffsetDateTime.of(1970, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC);

  private final SyncRunRepository runRepository;
  private final SyncPartitionRepository partitionRepository;
  private final WatermarkService watermarkService;

  @Value("${vms.sync.partition-count:16}")
  private int partitionCount;

  /**
   * Creates a run and its PENDING partitions. Called under ShedLock so exactly one pod seeds a
   * given nightly run; the other pods skip straight to claiming partitions.
   *
   * @return the created run (RUNNING)
   */
  @Transactional
  public SyncRun createRun(SyncMode mode) {
    // Incremental starts from the last successful GLOBAL watermark; FULL scans from epoch.
    OffsetDateTime runWatermark =
        mode == SyncMode.FULL
            ? EPOCH
            : watermarkService.getWatermark(WatermarkService.SERVICE_SYNC);

    SyncRun run = new SyncRun();
    run.setSyncName(WatermarkService.SERVICE_SYNC);
    run.setMode(mode.name());
    run.setTotalPartitions(partitionCount);
    run.setRunWatermark(runWatermark);
    run.setStatus(SyncStatus.RUNNING);
    run.setCreatedAt(OffsetDateTime.now());
    run = runRepository.save(run);

    for (int i = 0; i < partitionCount; i++) {
      SyncPartition p = new SyncPartition();
      p.setRunId(run.getId());
      p.setPartitionIndex(i);
      p.setStatus(SyncStatus.PENDING);
      p.setUpdatedAt(OffsetDateTime.now());
      partitionRepository.save(p);
    }

    log.info(
        "Seeded run id={} mode={} partitions={} runWatermark={}",
        run.getId(),
        mode,
        partitionCount,
        runWatermark);
    return run;
  }

  /** @return the currently RUNNING run for the service sync, if any. */
  @Transactional(readOnly = true)
  public Optional<SyncRun> findActiveRun() {
    return runRepository.findAll().stream()
        .filter(
            r ->
                r.getSyncName().equals(WatermarkService.SERVICE_SYNC)
                    && r.getStatus() == SyncStatus.RUNNING)
        .max((a, b) -> a.getId().compareTo(b.getId()));
  }

  /** Re-read a run by id (used to return the final status after draining). */
  @Transactional(readOnly = true)
  public SyncRun getRun(Long runId) {
    return runRepository.findById(runId).orElseThrow();
  }

  /**
   * Attempt to finalize the run: if EVERY partition is terminal, mark the run COMPLETED/FAILED
   * and (only if all COMPLETED) advance the global watermark to the safe point = the MAX of
   * per-partition maxima.
   *
   * <p>Why MAX (not min): partitions are disjoint VIN slices that ALL scan the same time window
   * ({@code source_last_modified > runWatermark}). Once every partition has COMPLETED, the
   * ENTIRE window up to the largest observed timestamp has been processed, so the max is the
   * safe high-water mark. (Empty partitions contribute null and are ignored; they cover no
   * additional time range beyond what siblings already covered.)
   *
   * <p>Idempotent and safe to call from any pod after it finishes a partition.
   */
  @Transactional
  public boolean tryFinalizeRun(Long runId) {
    SyncRun run = runRepository.findById(runId).orElse(null);
    if (run == null || run.getStatus() != SyncStatus.RUNNING) {
      return false; // already finalized by another pod
    }

    List<SyncPartition> partitions = partitionRepository.findByRunId(runId);
    boolean allTerminal =
        partitions.stream()
            .allMatch(
                p ->
                    p.getStatus() == SyncStatus.COMPLETED
                        || p.getStatus() == SyncStatus.FAILED);
    if (!allTerminal) {
      return false;
    }

    boolean anyFailed = partitions.stream().anyMatch(p -> p.getStatus() == SyncStatus.FAILED);
    run.setFinishedAt(OffsetDateTime.now());

    if (anyFailed) {
      run.setStatus(SyncStatus.FAILED);
      runRepository.save(run);
      log.warn("Run id={} FAILED (a partition failed); global watermark NOT advanced", runId);
      return true;
    }

    // All COMPLETED -> advance global watermark to MAX of per-partition maxima.
    OffsetDateTime safeWatermark =
        partitions.stream()
            .map(SyncPartition::getPartitionWatermark)
            .filter(java.util.Objects::nonNull)
            .max(OffsetDateTime::compareTo)
            .orElse(null);

    run.setStatus(SyncStatus.COMPLETED);
    runRepository.save(run);

    if (safeWatermark != null) {
      watermarkService.advanceWatermark(WatermarkService.SERVICE_SYNC, safeWatermark);
    }
    log.info("Run id={} COMPLETED; global watermark advanced to {}", runId, safeWatermark);
    return true;
  }
}
