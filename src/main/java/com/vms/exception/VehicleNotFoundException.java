package com.vms.exception;

/** Thrown when a Snowflake service record references a VIN not present in the vehicle table. */
public class VehicleNotFoundException extends RuntimeException {
  public VehicleNotFoundException(String message) {
    super(message);
  }
}
