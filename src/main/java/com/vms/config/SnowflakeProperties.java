package com.vms.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

/** Snowflake connection settings. */
@Component
@ConfigurationProperties(prefix = "snowflake")
@Getter
@Setter
public class SnowflakeProperties {
  private String jdbcUrl;
  private String user;
  private String password;
  private String warehouse;
  private String database;
  private String schema;
  private String role;
}
