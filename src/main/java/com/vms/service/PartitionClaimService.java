package com.vms.service;

import com.vms.domain.SyncPartition;
import com.vms.domain.SyncStatus;
import com.vms.repository.SyncPartitionRepository;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Optional;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Claims and updates sync partitions. The claim runs in its own short transaction so the
 * {@code FOR UPDATE SKIP LOCKED} row lock is released immediately after the status flips to
 * IN_PROGRESS — pods only briefly contend on the claim, then process independently.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class PartitionClaimService {

  private final SyncPartitionRepository partitionRepository;

  @Value("${vms.sync.partition-lease-seconds:900}")
  private long leaseSeconds;

  /** Stable-per-process owner id (pod name in K8s via HOSTNAME, else a random id). */
  private final String instanceId = resolveInstanceId();

  /**
   * Atomically claim the next workable partition for a run. Returns empty when none remain.
   * REQUIRES_NEW keeps the claim transaction independent of the (long) processing transaction.
   */
  @Transactional(propagation = Propagation.REQUIRES_NEW)
  public Optional<SyncPartition> claimNext(Long runId) {
    OffsetDateTime leaseCutoff = OffsetDateTime.now().minus(Duration.ofSeconds(leaseSeconds));
    Optional<SyncPartition> claimed = partitionRepository.claimNext(runId, leaseCutoff);
    claimed.ifPresent(
        p -> {
          boolean reclaim = p.getStatus() == SyncStatus.IN_PROGRESS;
          p.setStatus(SyncStatus.IN_PROGRESS);
          p.setClaimedBy(instanceId);
          p.setClaimedAt(OffsetDateTime.now());
          p.setHeartbeatAt(OffsetDateTime.now());
          p.setAttempts(p.getAttempts() + 1);
          p.setUpdatedAt(OffsetDateTime.now());
          partitionRepository.save(p);
          log.info(
              "{} partition run={} index={} (attempt {}) by {}",
              reclaim ? "RECLAIMED" : "CLAIMED",
              runId,
              p.getPartitionIndex(),
              p.getAttempts(),
              instanceId);
        });
    return claimed;
  }

  /** Extend the lease while processing so healthy owners are not reclaimed. */
  @Transactional(propagation = Propagation.REQUIRES_NEW)
  public void heartbeat(Long partitionId) {
    partitionRepository
        .findById(partitionId)
        .ifPresent(
            p -> {
              p.setHeartbeatAt(OffsetDateTime.now());
              partitionRepository.save(p);
            });
  }

  @Transactional(propagation = Propagation.REQUIRES_NEW)
  public void markCompleted(
      Long partitionId,
      OffsetDateTime partitionWatermark,
      long read,
      long write,
      long skip) {
    partitionRepository
        .findById(partitionId)
        .ifPresent(
            p -> {
              p.setStatus(SyncStatus.COMPLETED);
              p.setPartitionWatermark(partitionWatermark);
              p.setReadCount(read);
              p.setWriteCount(write);
              p.setSkipCount(skip);
              p.setHeartbeatAt(OffsetDateTime.now());
              p.setUpdatedAt(OffsetDateTime.now());
              partitionRepository.save(p);
            });
  }

  @Transactional(propagation = Propagation.REQUIRES_NEW)
  public void markFailed(Long partitionId, String error) {
    partitionRepository
        .findById(partitionId)
        .ifPresent(
            p -> {
              p.setStatus(SyncStatus.FAILED);
              p.setErrorMessage(truncate(error));
              p.setUpdatedAt(OffsetDateTime.now());
              partitionRepository.save(p);
            });
  }

  public String getInstanceId() {
    return instanceId;
  }

  private static String truncate(String s) {
    if (s == null) return null;
    return s.length() > 2000 ? s.substring(0, 2000) : s;
  }

  private static String resolveInstanceId() {
    String host = System.getenv("HOSTNAME");
    if (host != null && !host.isBlank()) {
      return host;
    }
    return "pod-" + java.util.UUID.randomUUID();
  }
}
