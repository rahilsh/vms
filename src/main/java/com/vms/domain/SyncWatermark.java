package com.vms.domain;

import java.time.OffsetDateTime;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

/**
 * Tracks the high-water mark of the last successful sync run. The next incremental
 * run only pulls Snowflake records whose {@code source_last_modified} is greater than
 * {@code lastWatermark}.
 */
@jakarta.persistence.Entity
@jakarta.persistence.Table(name = "sync_watermark")
@Getter
@Setter
@NoArgsConstructor
public class SyncWatermark {

  @jakarta.persistence.Id
  @jakarta.persistence.Column(name = "sync_name")
  private String syncName;

  @jakarta.persistence.Column(name = "last_watermark", nullable = false)
  private OffsetDateTime lastWatermark;

  @jakarta.persistence.Column(name = "last_run_finished")
  private OffsetDateTime lastRunFinished;

  @jakarta.persistence.Column(name = "updated_at")
  private OffsetDateTime updatedAt;
}
