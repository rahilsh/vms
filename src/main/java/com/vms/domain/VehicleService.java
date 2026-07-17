package com.vms.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

/**
 * A single vehicle service event. {@code serviceId} is the unique business key from
 * Snowflake and is used for idempotent upserts (duplicate handling).
 */
@Entity
@Table(name = "vehicle_service")
@Getter
@Setter
@NoArgsConstructor
public class VehicleService {

  @Id
  @GeneratedValue(strategy = GenerationType.IDENTITY)
  @Column(name = "id")
  private Long id;

  @Column(name = "service_id", nullable = false, unique = true)
  private String serviceId;

  @Column(name = "vehicle_id", nullable = false)
  private Long vehicleId;

  @Column(name = "service_date")
  private LocalDate serviceDate;

  @Column(name = "servicing_dealership")
  private String servicingDealership;

  @Column(name = "source_last_modified")
  private OffsetDateTime sourceLastModified;

  @Column(name = "created_at")
  private OffsetDateTime createdAt;

  @Column(name = "updated_at")
  private OffsetDateTime updatedAt;
}
