package com.vms.dto;

import com.vms.batch.SyncMode;
import java.time.OffsetDateTime;
import lombok.Builder;
import lombok.Data;

/** Result of validating a sync run. */
@Data
@Builder
public class SyncValidationReport {
  private Long runId;
  private SyncMode mode;
  private String status;
  private int totalPartitions;
  private long completedPartitions;
  private long failedPartitions;
  private long readCount;
  private long writeCount;
  private long skipCount;
  private long totalServiceRows;
  private long orphanedServiceRows;
  private OffsetDateTime watermark;
  private boolean healthy;
}
