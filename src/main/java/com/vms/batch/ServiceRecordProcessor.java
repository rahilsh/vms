package com.vms.batch;

import com.vms.domain.Vehicle;
import com.vms.domain.VehicleService;
import com.vms.dto.SnowflakeServiceRecord;
import com.vms.exception.VehicleNotFoundException;
import com.vms.repository.VehicleRepository;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validator;
import java.util.Set;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.item.ItemProcessor;

/**
 * Validates each Snowflake record, resolves the owning vehicle by VIN, and maps it into a
 * {@link ServiceSyncItem}. Returning {@code null} filters a record out of the chunk.
 */
@RequiredArgsConstructor
@Slf4j
public class ServiceRecordProcessor
    implements ItemProcessor<SnowflakeServiceRecord, ServiceSyncItem> {

  private final VehicleRepository vehicleRepository;
  private final Validator validator;

  @Override
  public ServiceSyncItem process(SnowflakeServiceRecord record) {
    // 1. Bean validation (mandatory fields, formats)
    Set<ConstraintViolation<SnowflakeServiceRecord>> violations = validator.validate(record);
    if (!violations.isEmpty()) {
      String msg =
          violations.stream()
              .map(v -> v.getPropertyPath() + " " + v.getMessage())
              .collect(Collectors.joining("; "));
      throw new IllegalArgumentException(
          "Invalid Snowflake service record [serviceId=" + record.getServiceId() + "]: " + msg);
    }

    // 2. Resolve vehicle by VIN (vehicles are assumed to pre-exist).
    Vehicle vehicle =
        vehicleRepository
            .findByVin(record.getVin())
            .orElseThrow(
                () ->
                    new VehicleNotFoundException(
                        "No vehicle for VIN=" + record.getVin()
                            + " (serviceId=" + record.getServiceId() + ")"));

    // 3. Map service-event columns. VIN is NOT stored on the service row; it is
    //    reachable via vehicle_id -> vehicle.vin (normalized).
    VehicleService service = new VehicleService();
    service.setServiceId(record.getServiceId());
    service.setVehicleId(vehicle.getId());
    service.setServiceDate(record.getServiceDate());
    service.setServicingDealership(record.getServicingDealership());
    service.setSourceLastModified(record.getSourceLastModified());

    return new ServiceSyncItem(
        vehicle.getId(),
        service,
        record.getCustomerNumber(),
        record.getLastServiceDate(),
        record.getLastInspectionDate(),
        record.getSourceLastModified());
  }
}
