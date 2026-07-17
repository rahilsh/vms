package com.vms.batch;

import com.vms.domain.VehicleService;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import lombok.Getter;
import lombok.RequiredArgsConstructor;

/**
 * Carrier that bundles what a single Snowflake record contributes to VMS: a service-event
 * row ({@link VehicleService}) plus the current-state rollup values that must be applied to
 * the owning vehicle row.
 */
@Getter
@RequiredArgsConstructor
public class ServiceSyncItem {

  private final Long vehicleId;
  private final VehicleService service;

  // Vehicle rollup / current-state values
  private final String customerNumber;
  private final LocalDate lastServiceDate;
  private final LocalDate lastInspectionDate;

  /** Used to advance the watermark after a successful write. */
  private final OffsetDateTime sourceLastModified;
}
