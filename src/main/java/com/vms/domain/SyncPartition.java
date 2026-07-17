package com.vms.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.OffsetDateTime;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

/**
 * One partition (disjoint slice) of a {@link SyncRun}. Claimed atomically by exactly one pod
 * via {@code SELECT ... FOR UPDATE SKIP LOCKED}. {@code partitionIndex} + the run's
 * {@code totalPartitions} define the Snowflake hash slice this partition owns.
 */
@Entity
@Table(name = "sync_partition")
@Getter
@Setter
@NoArgsConstructor
public class SyncPartition {

  @Id
  @GeneratedValue(strategy = GenerationType.IDENTITY)
  @Column(name = "id")
  private Long id;

  @Column(name = "run_id", nullable = false)
  private Long runId;

  @Column(name = "partition_index", nullable = false)
  private int partitionIndex;

  @Enumerated(EnumType.STRING)
  @Column(name = "status", nullable = false)
  private SyncStatus status = SyncStatus.PENDING;

  @Column(name = "claimed_by")
  private String claimedBy;

  @Column(name = "claimed_at")
  private OffsetDateTime claimedAt;

  @Column(name = "heartbeat_at")
  private OffsetDateTime heartbeatAt;

  @Column(name = "attempts", nullable = false)
  private int attempts;

  /** Max source_last_modified processed in this partition. */
  @Column(name = "partition_watermark")
  private OffsetDateTime partitionWatermark;

  @Column(name = "read_count")
  private Long readCount;

  @Column(name = "write_count")
  private Long writeCount;

  @Column(name = "skip_count")
  private Long skipCount;

  @Column(name = "error_message")
  private String errorMessage;

  @Column(name = "updated_at")
  private OffsetDateTime updatedAt;
}
