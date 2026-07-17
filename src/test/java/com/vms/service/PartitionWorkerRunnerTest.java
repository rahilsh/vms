package com.vms.service;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.vms.domain.SyncPartition;
import com.vms.domain.SyncRun;
import java.time.OffsetDateTime;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobParameters;
import org.springframework.batch.core.StepExecution;
import org.springframework.batch.item.ExecutionContext;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.batch.core.launch.JobLauncher;

/**
 * Verifies that transient DB contention when launching a partition's Spring Batch job (e.g.
 * lock/serialization failures on the shared BATCH_* metadata tables under multi-pod load) is
 * retried, and only marks the partition FAILED once retries are exhausted.
 */
class PartitionWorkerRunnerTest {

  private PartitionClaimService claimService;
  private SyncRunService syncRunService;
  private JobLauncher jobLauncher;
  private Job job;
  private PartitionWorkerRunner runner;

  @BeforeEach
  void setUp() {
    claimService = Mockito.mock(PartitionClaimService.class);
    syncRunService = Mockito.mock(SyncRunService.class);
    jobLauncher = Mockito.mock(JobLauncher.class);
    job = Mockito.mock(Job.class);
    runner = new PartitionWorkerRunner(claimService, syncRunService, jobLauncher, job);
    when(claimService.getInstanceId()).thenReturn("test-pod");
  }

  private SyncRun run() {
    SyncRun run = new SyncRun();
    run.setId(1L);
    run.setTotalPartitions(1);
    run.setRunWatermark(OffsetDateTime.parse("2026-01-01T00:00:00Z"));
    return run;
  }

  private SyncPartition partition() {
    SyncPartition p = new SyncPartition();
    p.setId(10L);
    p.setRunId(1L);
    p.setPartitionIndex(0);
    p.setAttempts(1);
    return p;
  }

  /** Claim the partition once, then no more work. */
  private void claimOnce(SyncPartition p) {
    when(claimService.claimNext(1L)).thenReturn(Optional.of(p)).thenReturn(Optional.empty());
  }

  private JobExecution completedExecution() {
    JobExecution exec = new JobExecution(1L);
    exec.setStatus(BatchStatus.COMPLETED);
    StepExecution step = new StepExecution("step", exec);
    step.setReadCount(100);
    step.setWriteCount(100);
    // no MAX_WATERMARK_KEY -> extractPartitionWatermark returns null (empty ceiling); fine.
    step.setExecutionContext(new ExecutionContext());
    exec.addStepExecutions(java.util.List.of(step));
    return exec;
  }

  @Test
  void retriesTransientLockFailure_thenCompletes() throws Exception {
    SyncPartition p = partition();
    claimOnce(p);
    // Fail twice with a transient lock error, then succeed.
    when(jobLauncher.run(eq(job), any(JobParameters.class)))
        .thenThrow(new CannotAcquireLockException("deadlock on BATCH_JOB_EXECUTION_CONTEXT"))
        .thenThrow(new CannotAcquireLockException("deadlock on BATCH_JOB_EXECUTION_CONTEXT"))
        .thenReturn(completedExecution());

    runner.drainRun(run());

    // Launch attempted 3 times (2 failures + 1 success), partition COMPLETED, never FAILED.
    verify(jobLauncher, times(3)).run(eq(job), any(JobParameters.class));
    verify(claimService).markCompleted(eq(10L), any(), eq(100L), eq(100L), eq(0L));
    verify(claimService, never()).markFailed(anyLong(), any());
  }

  @Test
  void marksFailed_whenRetriesExhausted() throws Exception {
    SyncPartition p = partition();
    claimOnce(p);
    // Always throw transient -> exhaust the 5 attempts.
    when(jobLauncher.run(eq(job), any(JobParameters.class)))
        .thenThrow(new CannotAcquireLockException("persistent contention"));

    runner.drainRun(run());

    verify(jobLauncher, times(5)).run(eq(job), any(JobParameters.class));
    verify(claimService).markFailed(eq(10L), contains("CannotAcquireLockException"));
    verify(claimService, never()).markCompleted(anyLong(), any(), anyLong(), anyLong(), anyLong());
  }
}
