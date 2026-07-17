package com.vms.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Raw service record as read from Snowflake (the query itself is abstracted behind
 * {@code SnowflakeServiceQuery}). This is the source-side model, mapped later into the
 * VMS domain ({@code VehicleService} + {@code Vehicle} rollup columns).
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class SnowflakeServiceRecord {

  @NotBlank private String serviceId;

  /** VIN links the service record to an existing vehicle. */
  @NotBlank private String vin;

  private LocalDate serviceDate;

  private String servicingDealership;

  /** Current ownership information -> maps to vehicle.customer_number. */
  private String customerNumber;

  private LocalDate lastServiceDate;

  private LocalDate lastInspectionDate;

  /** Change timestamp used for incremental watermarking. */
  @NotNull private OffsetDateTime sourceLastModified;
}
