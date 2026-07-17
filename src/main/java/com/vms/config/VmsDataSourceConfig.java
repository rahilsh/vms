package com.vms.config;

import javax.sql.DataSource;
import org.springframework.boot.autoconfigure.jdbc.DataSourceProperties;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

/**
 * Main VMS Postgres DataSource. Declared explicitly and marked {@link Primary} so that JPA,
 * Spring Batch metadata, ShedLock, Liquibase and SQL init all bind to Postgres — never to the
 * secondary Snowflake DataSource.
 */
@Configuration
public class VmsDataSourceConfig {

  @Bean
  @Primary
  @ConfigurationProperties("spring.datasource")
  public DataSourceProperties vmsDataSourceProperties() {
    return new DataSourceProperties();
  }

  @Bean
  @Primary
  @ConfigurationProperties("spring.datasource.hikari")
  public DataSource dataSource(DataSourceProperties vmsDataSourceProperties) {
    return vmsDataSourceProperties.initializeDataSourceBuilder().build();
  }
}
