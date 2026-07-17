package com.vms.scheduler;

import com.vms.batch.SyncMode;
import com.vms.service.ServiceSyncLauncher;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Drives the nightly partitioned sync across MULTIPLE pods.
 *
 * <p>Two responsibilities, deliberately split:
 *
 * <ol>
 *   <li>{@link #seedNightlyRun()} — creates the run + partitions. Guarded by ShedLock so
 *       EXACTLY ONE pod seeds it (a short lock, just for creation — not the whole job).
 *   <li>{@link #workPartitions()} — runs on EVERY pod, frequently. Each pod claims and
 *       processes disjoint partitions in parallel until the run is drained. No lock here: the
 *       {@code FOR UPDATE SKIP LOCKED} claim is the mutual-exclusion mechanism, so all pods
 *       contribute compute without stepping on each other.
 * </ol>
 */
@Component
@RequiredArgsConstructor
@Slf4j
@ConditionalOnProperty(
    value = "vms.sync.scheduler-enabled",
    havingValue = "true",
    matchIfMissing = true)
public class ServiceSyncScheduler {

  private final ServiceSyncLauncher launcher;

  /** One pod seeds the nightly incremental run. Short ShedLock covers only run creation. */
  @Scheduled(cron = "${vms.sync.incremental-cron}")
  @SchedulerLock(
      name = "vehicle-service-seed-run",
      lockAtMostFor = "PT5M",
      lockAtLeastFor = "PT10S")
  public void seedNightlyRun() {
    try {
      log.info("Seeding nightly incremental run");
      launcher.startRun(SyncMode.INCREMENTAL);
    } catch (Exception e) {
      log.error("Failed to seed nightly incremental run", e);
    }
  }

  /**
   * Every pod repeatedly picks up claimable partitions of the active run. Runs on all pods so
   * work is spread across the cluster. Uses fixedDelay so a pod finishes its current batch of
   * partitions before looking for more.
   */
  @Scheduled(
      fixedDelayString = "${vms.sync.work-poll-ms:30000}",
      initialDelayString = "${vms.sync.work-initial-delay-ms:15000}")
  public void workPartitions() {
    try {
      launcher.work();
    } catch (Exception e) {
      log.error("Partition worker loop error", e);
    }
  }
}
