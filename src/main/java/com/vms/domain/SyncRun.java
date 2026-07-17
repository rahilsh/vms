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
 * A single execution of the sync, split into {@code totalPartitions} partitions that pods
 * process in parallel. The global watermark only advances once every partition COMPLETED.
 */
@Entity
@Table(name = "sync_run")
@Getter
@Setter
@NoArgsConstructor
public class SyncRun {

  @Id
  @GeneratedValue(strategy = GenerationType.IDENTITY)
  @Column(name = "id")
  private Long id;

  @Column(name = "sync_name", nullable = false)
  private String syncName;

  @Column(name = "mode", nullable = false)
  private String mode;

  @Column(name = "total_partitions", nullable = false)
  private int totalPartitions;

  /** Lower-bound watermark applied to this run's incremental delta (null for FULL). */
  @Column(name = "run_watermark")
  private OffsetDateTime runWatermark;

  @Enumerated(EnumType.STRING)
  @Column(name = "status", nullable = false)
  private SyncStatus status = SyncStatus.RUNNING;

  @Column(name = "created_at")
  private OffsetDateTime createdAt;

  @Column(name = "finished_at")
  private OffsetDateTime finishedAt;
}
