package com.vms.batch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.when;

import com.vms.domain.Vehicle;
import com.vms.dto.SnowflakeServiceRecord;
import com.vms.exception.VehicleNotFoundException;
import com.vms.repository.VehicleRepository;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

class ServiceRecordProcessorTest {

  private VehicleRepository vehicleRepository;
  private ServiceRecordProcessor processor;

  @BeforeEach
  void setUp() {
    vehicleRepository = Mockito.mock(VehicleRepository.class);
    Validator validator = Validation.buildDefaultValidatorFactory().getValidator();
    processor = new ServiceRecordProcessor(vehicleRepository, validator);
  }

  private SnowflakeServiceRecord validRecord() {
    return SnowflakeServiceRecord.builder()
        .serviceId("SVC-1")
        .vin("1HGCM82633A004352")
        .serviceDate(LocalDate.of(2026, 1, 5))
        .servicingDealership("Downtown Motors")
        .customerNumber("CUST-99")
        .lastServiceDate(LocalDate.of(2026, 1, 5))
        .lastInspectionDate(LocalDate.of(2025, 12, 1))
        .sourceLastModified(OffsetDateTime.now())
        .build();
  }

  @Test
  void mapsRecordAndResolvesVehicle() {
    Vehicle v = new Vehicle();
    v.setId(42L);
    v.setVin("1HGCM82633A004352");
    when(vehicleRepository.findByVin("1HGCM82633A004352")).thenReturn(Optional.of(v));

    ServiceSyncItem item = processor.process(validRecord());

    assertThat(item).isNotNull();
    assertThat(item.getVehicleId()).isEqualTo(42L);
    assertThat(item.getService().getServiceId()).isEqualTo("SVC-1");
    assertThat(item.getService().getServicingDealership()).isEqualTo("Downtown Motors");
    assertThat(item.getCustomerNumber()).isEqualTo("CUST-99");
    assertThat(item.getLastInspectionDate()).isEqualTo(LocalDate.of(2025, 12, 1));
  }

  @Test
  void throwsWhenVehicleMissing() {
    when(vehicleRepository.findByVin(Mockito.anyString())).thenReturn(Optional.empty());
    assertThatThrownBy(() -> processor.process(validRecord()))
        .isInstanceOf(VehicleNotFoundException.class);
  }

  @Test
  void throwsOnInvalidRecord() {
    SnowflakeServiceRecord bad = validRecord();
    bad.setServiceId(null); // violates @NotBlank
    assertThatThrownBy(() -> processor.process(bad))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
