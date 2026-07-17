package com.vms.web;

import com.vms.batch.SyncMode;
import com.vms.domain.SyncRun;
import com.vms.service.ServiceSyncLauncher;
import com.vms.service.SyncValidationService;
import com.vms.dto.SyncValidationReport;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Operational endpoints to trigger a sync on demand. FULL is used for the initial backfill;
 * INCREMENTAL mirrors the nightly job.
 *
 * <p>This creates a run + partitions and drains the partitions THIS pod can claim; other pods'
 * background worker loops pick up the remaining partitions in parallel. Idempotent upserts make
 * re-runs safe.
 */
@RestController
@RequestMapping("/api/v1/sync")
@RequiredArgsConstructor
public class ServiceSyncController {

  private final ServiceSyncLauncher launcher;
  private final SyncValidationService validationService;

  @PostMapping("/service")
  public ResponseEntity<SyncValidationReport> triggerSync(
      @RequestParam(defaultValue = "INCREMENTAL") SyncMode mode) {
    SyncRun run = launcher.startRunAndWork(mode);
    SyncValidationReport report = validationService.validate(run);
    return ResponseEntity.ok(report);
  }
}
