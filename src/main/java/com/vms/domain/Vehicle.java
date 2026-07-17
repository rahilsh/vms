package com.vms.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

/**
 * Vehicle entity. Vehicles are assumed to pre-exist; the sync only UPDATES the
 * current-state / rollup columns (ownership, last service / inspection dates).
 *
 * <p>{@code vin} is the unique business key used to resolve service rows to a vehicle.
 */
@Entity
@Table(name = "vehicle")
@Getter
@Setter
@NoArgsConstructor
public class Vehicle {

  @Id
  @Column(name = "id")
  private Long id;

  @Column(name = "vin", nullable = false, unique = true)
  private String vin;

  // ---- Current-state columns updated by the service sync ----

  /** Current ownership information (Customer Number). */
  @Column(name = "customer_number")
  private String customerNumber;

  @Column(name = "last_service_date")
  private LocalDate lastServiceDate;

  @Column(name = "last_inspection_date")
  private LocalDate lastInspectionDate;

  /** source_last_modified of the record that last set the current-ownership fields. */
  @Column(name = "rollup_source_last_modified")
  private OffsetDateTime rollupSourceLastModified;

  @Column(name = "updated_at")
  private OffsetDateTime updatedAt;
}
