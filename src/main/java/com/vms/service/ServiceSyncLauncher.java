package com.vms.service;

import com.vms.batch.SyncMode;
import com.vms.domain.SyncRun;
import java.util.Optional;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * Entry point for launching / joining a partitioned sync.
 *
 * <ul>
 *   <li>{@link #startRun} — creates a new run + partitions. MUST be called under ShedLock so
 *       exactly one pod seeds a given run.
 *   <li>{@link #work} — drains claimable partitions of the active run. Every pod calls this to
 *       contribute compute in parallel.
 * </ul>
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class ServiceSyncLauncher {

  private final SyncRunService syncRunService;
  private final PartitionWorkerRunner workerRunner;

  /** Create a run (seed partitions). Call under ShedLock. Returns the new run. */
  public SyncRun startRun(SyncMode mode) {
    return syncRunService.createRun(mode);
  }

  /** Process claimable partitions of the currently active run, if any. */
  public void work() {
    Optional<SyncRun> active = syncRunService.findActiveRun();
    if (active.isEmpty()) {
      log.debug("No active run to work on");
      return;
    }
    workerRunner.drainRun(active.get());
  }

  /** Convenience for manual/backfill trigger: create the run then immediately work it. */
  public SyncRun startRunAndWork(SyncMode mode) {
    SyncRun run = startRun(mode);
    workerRunner.drainRun(run);
    // Re-read so the caller sees the final status (COMPLETED/FAILED), not the seed-time state.
    return syncRunService.getRun(run.getId());
  }
}
