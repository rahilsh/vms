package com.vms.config;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.util.Properties;
import javax.sql.DataSource;
import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Defines the read-only Snowflake DataSource used by the batch reader. Kept separate
 * from the main Postgres DataSource (which backs JPA / Batch metadata / ShedLock).
 */
@Configuration
@RequiredArgsConstructor
public class SnowflakeDataSourceConfig {

  private final SnowflakeProperties props;

  @Bean(name = "snowflakeDataSource")
  public DataSource snowflakeDataSource() {
    boolean snowflake = props.getJdbcUrl() != null && props.getJdbcUrl().startsWith("jdbc:snowflake:");

    HikariConfig cfg = new HikariConfig();
    cfg.setPoolName("snowflake-pool");
    cfg.setJdbcUrl(props.getJdbcUrl());
    cfg.setMaximumPoolSize(4);
    cfg.setReadOnly(true);
    // Lazy init: don't connect to the source at startup (pods start even if source is down;
    // also lets the app context load in tests without a real driver).
    cfg.setInitializationFailTimeout(-1);

    if (snowflake) {
      Properties p = new Properties();
      p.setProperty("user", props.getUser());
      p.setProperty("password", props.getPassword());
      p.setProperty("warehouse", props.getWarehouse());
      p.setProperty("db", props.getDatabase());
      p.setProperty("schema", props.getSchema());
      if (props.getRole() != null && !props.getRole().isBlank()) {
        p.setProperty("role", props.getRole());
      }
      cfg.setDriverClassName("net.snowflake.client.jdbc.SnowflakeDriver");
      cfg.setDataSourceProperties(p);
    } else {
      // Local/dev: the "Snowflake" source is a plain JDBC DB (e.g. Postgres) that hosts a
      // VEHICLE_SERVICE_VW table mimicking the Snowflake view. Driver is auto-detected.
      cfg.setUsername(props.getUser());
      cfg.setPassword(props.getPassword());
    }
    return new HikariDataSource(cfg);
  }
}
