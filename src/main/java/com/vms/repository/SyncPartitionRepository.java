package com.vms.repository;

import com.vms.domain.SyncPartition;
import com.vms.domain.SyncStatus;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SyncPartitionRepository extends JpaRepository<SyncPartition, Long> {

  /**
   * Atomically claim ONE workable partition for the given run. {@code FOR UPDATE SKIP LOCKED}
   * makes concurrent pods each get a DIFFERENT row (or none) without blocking — this is what
   * guarantees two pods never process the same partition.
   *
   * <p>Workable = still PENDING, OR a stale IN_PROGRESS whose owner is presumed dead
   * (heartbeat older than the lease cutoff -> reclaim).
   */
  @Query(
      value =
          """
          SELECT * FROM sync_partition
          WHERE run_id = :runId
            AND (
                  status = 'PENDING'
               OR (status = 'IN_PROGRESS' AND heartbeat_at < :leaseCutoff)
                )
          ORDER BY partition_index
          FOR UPDATE SKIP LOCKED
          LIMIT 1
          """,
      nativeQuery = true)
  Optional<SyncPartition> claimNext(
      @Param("runId") Long runId, @Param("leaseCutoff") OffsetDateTime leaseCutoff);

  List<SyncPartition> findByRunId(Long runId);

  long countByRunIdAndStatusNot(
      Long runId, SyncStatus status);
}
