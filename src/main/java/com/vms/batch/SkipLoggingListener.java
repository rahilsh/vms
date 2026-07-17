package com.vms.batch;

import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.SkipListener;

/**
 * Logs skipped items so data-quality issues are visible and auditable. Skipped records are
 * tolerated up to the step's skip-limit; beyond that the job fails.
 */
@Slf4j
public class SkipLoggingListener implements SkipListener<Object, Object> {

  @Override
  public void onSkipInRead(Throwable t) {
    log.error("Skipped item during READ from Snowflake", t);
  }

  @Override
  public void onSkipInProcess(Object item, Throwable t) {
    log.error("Skipped item during PROCESS: {} -> {}", item, t.getMessage());
  }

  @Override
  public void onSkipInWrite(Object item, Throwable t) {
    log.error("Skipped item during WRITE: {} -> {}", item, t.getMessage());
  }
}
