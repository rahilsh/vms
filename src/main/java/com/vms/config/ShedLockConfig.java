package com.vms.config;

import javax.sql.DataSource;
import net.javacrumbs.shedlock.core.LockProvider;
import net.javacrumbs.shedlock.provider.jdbctemplate.JdbcTemplateLockProvider;
import net.javacrumbs.shedlock.spring.annotation.EnableSchedulerLock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Enables ShedLock. Only ONE pod can hold the named lock at a time, so the scheduled sync
 * runs on exactly one pod per trigger — preventing two pods from processing the same rows.
 */
@Configuration
@EnableSchedulerLock(defaultLockAtMostFor = "PT2H")
public class ShedLockConfig {

  @Bean
  public LockProvider lockProvider(DataSource dataSource) {
    return new JdbcTemplateLockProvider(
        JdbcTemplateLockProvider.Configuration.builder()
            .withJdbcTemplate(new org.springframework.jdbc.core.JdbcTemplate(dataSource))
            .usingDbTime() // use DB clock to avoid pod clock skew
            .build());
  }
}
