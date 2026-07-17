package com.vms;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Vehicle Management System (VMS).
 *
 * <p>Synchronizes vehicle service information from Snowflake into the VMS Postgres
 * data store using Spring Batch. Supports full/backfill and incremental modes.
 */
@SpringBootApplication
@EnableScheduling
public class VmsApplication {

  public static void main(String[] args) {
    SpringApplication.run(VmsApplication.class, args);
  }
}
