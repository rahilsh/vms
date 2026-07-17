package com.vms.service;

import com.vms.batch.ServiceUpsertWriter;
import com.vms.config.ServiceSyncJobConfig;
import com.vms.domain.SyncPartition;
import com.vms.domain.SyncRun;
import java.time.OffsetDateTime;
import java.util.Optional;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobParametersBuilder;
import org.springframework.batch.core.StepExecution;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.stereotype.Service;

/**
 * The per-pod work loop. Every pod runs this concurrently: it keeps CLAIMING partitions of the
 * active run (via {@code FOR UPDATE SKIP LOCKED}) and processing each in a Spring Batch job,
 * until no partitions remain. This is what spreads one run's work across all pods with each pod
 * touching a DISJOINT set of rows.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class PartitionWorkerRunner {

  private final PartitionClaimService claimService;
  private final SyncRunService syncRunService;
  private final JobLauncher jobLauncher;
  private final Job vehicleServicePartitionJob;

  /** Drains all workable partitions of the given run that this pod can claim. */
  public void drainRun(SyncRun run) {
    int processed = 0;
    Optional<SyncPartition> next;
    while ((next = claimService.claimNext(run.getId())).isPresent()) {
      SyncPartition partition = next.get();
      processPartition(run, partition);
      processed++;
      // After each partition, try to finalize the run (advances global watermark when done).
      syncRunService.tryFinalizeRun(run.getId());
    }
    log.info(
        "Pod {} drained {} partitions for run {}",
        claimService.getInstanceId(),
        processed,
        run.getId());
    // Final attempt in case this pod finished last.
    syncRunService.tryFinalizeRun(run.getId());
  }

  private void processPartition(SyncRun run, SyncPartition partition) {
    Long partitionId = partition.getId();
    try {
      claimService.heartbeat(partitionId);

      var params =
          new JobParametersBuilder()
              .addLong(ServiceSyncJobConfig.PARAM_RUN_ID, run.getId())
              .addLong(
                  ServiceSyncJobConfig.PARAM_PARTITION_INDEX,
                  (long) partition.getPartitionIndex())
              .addLong(
                  ServiceSyncJobConfig.PARAM_TOTAL_PARTITIONS, (long) run.getTotalPartitions())
              .addString(
                  ServiceSyncJobConfig.PARAM_RUN_WATERMARK, run.getRunWatermark().toString())
              // Attempt makes each (re)claim a distinct, restartable JobInstance.
              .addLong("attempt", (long) partition.getAttempts())
              .toJobParameters();

      JobExecution exec = launchWithRetry(params, run, partition);

      if (exec.getStatus() == BatchStatus.COMPLETED) {
        StepExecution step = exec.getStepExecutions().iterator().next();
        OffsetDateTime partitionWatermark = extractPartitionWatermark(run, step);
        long skip =
            step.getReadSkipCount() + step.getProcessSkipCount() + step.getWriteSkipCount();
        claimService.markCompleted(
            partitionId,
            partitionWatermark,
            step.getReadCount(),
            step.getWriteCount(),
            skip);
        log.info(
            "Partition run={} index={} COMPLETED read={} write={} skip={} watermark={}",
            run.getId(),
            partition.getPartitionIndex(),
            step.getReadCount(),
            step.getWriteCount(),
            skip,
            partitionWatermark);
      } else {
        claimService.markFailed(
            partitionId, "Batch status=" + exec.getStatus() + " " + exec.getAllFailureExceptions());
      }
    } catch (Exception e) {
      log.error(
          "Partition run={} index={} processing error",
          run.getId(),
          partition.getPartitionIndex(),
          e);
      claimService.markFailed(partitionId, e.toString());
    }
  }

  /**
   * Launches the partition job, retrying on TRANSIENT database contention. With many pods
   * launching Spring Batch jobs at once, concurrent writes to the shared BATCH_* metadata tables
   * can hit lock-acquisition / serialization failures (e.g. CannotAcquireLockException). These
   * are transient — a short randomized backoff and retry lets the partition succeed instead of
   * failing the whole run. Randomized backoff also de-synchronizes the pods.
   */
  private JobExecution launchWithRetry(
      org.springframework.batch.core.JobParameters params, SyncRun run, SyncPartition partition)
      throws Exception {
    int maxAttempts = 5;
    Exception last = null;
    for (int attempt = 1; attempt <= maxAttempts; attempt++) {
      try {
        return jobLauncher.run(vehicleServicePartitionJob, params);
      } catch (org.springframework.dao.TransientDataAccessException
          | org.springframework.orm.jpa.JpaSystemException e) {
        last = e;
        long backoffMs = (long) (100L * attempt + Math.random() * 200L);
        log.warn(
            "Transient DB contention launching partition run={} index={} (attempt {}/{}); "
                + "retrying in {}ms: {}",
            run.getId(),
            partition.getPartitionIndex(),
            attempt,
            maxAttempts,
            backoffMs,
            e.getMessage());
        Thread.sleep(backoffMs);
      }
    }
    throw last;
  }

  /**
   * The partition's max watermark = max source_last_modified written in this partition. Empty
   * partitions return {@code null} (they contribute no ceiling). All partitions scan the SAME
   * time window ({@code > runWatermark}) but disjoint VIN slices, so the run-wide safe point is
   * the MAX across partitions — an empty partition must not drag it down.
   */
  private OffsetDateTime extractPartitionWatermark(SyncRun run, StepExecution step) {
    String max = step.getExecutionContext().getString(ServiceUpsertWriter.MAX_WATERMARK_KEY, null);
    return max != null ? OffsetDateTime.parse(max) : null;
  }
}
