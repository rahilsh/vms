package com.vms.repository;

import com.vms.domain.Vehicle;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;

public interface VehicleRepository extends JpaRepository<Vehicle, Long> {
  Optional<Vehicle> findByVin(String vin);
}
