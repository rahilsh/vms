package com.vms.config;

import com.vms.batch.ServiceRecordProcessor;
import com.vms.batch.ServiceSyncItem;
import com.vms.batch.ServiceUpsertWriter;
import com.vms.batch.SkipLoggingListener;
import com.vms.batch.SnowflakeServiceReaderFactory;
import com.vms.dto.SnowflakeServiceRecord;
import com.vms.exception.VehicleNotFoundException;
import com.vms.repository.VehicleRepository;
import jakarta.validation.Validator;
import java.time.OffsetDateTime;
import javax.sql.DataSource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.Step;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.item.database.JdbcCursorItemReader;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Spring Batch wiring for ONE PARTITION of the Snowflake -> VMS service sync.
 *
 * <p>Parallelism across pods: each pod claims a distinct partition and launches this job with
 * job parameters {@code runId, partitionIndex, totalPartitions, runWatermark}. The reader
 * queries only that partition's hash slice, so pods read/write DISJOINT rows concurrently.
 *
 * <p>Restartability & crash recovery: JobRepository in Postgres + saved reader state +
 * transactional chunks. A crashed partition resumes from the last committed chunk (or is
 * reclaimed by another pod after its lease expires).
 */
@Configuration
@Slf4j
public class ServiceSyncJobConfig {

  public static final String JOB_NAME = "vehicleServicePartitionJob";
  public static final String STEP_NAME = "vehicleServicePartitionStep";

  public static final String PARAM_RUN_ID = "runId";
  public static final String PARAM_PARTITION_INDEX = "partitionIndex";
  public static final String PARAM_TOTAL_PARTITIONS = "totalPartitions";
  public static final String PARAM_RUN_WATERMARK = "runWatermark"; // ISO-8601 string

  @Bean
  @StepScope
  public JdbcCursorItemReader<SnowflakeServiceRecord> snowflakeReader(
      @Qualifier("snowflakeDataSource") DataSource snowflakeDataSource,
      @Value("#{jobParameters['" + PARAM_PARTITION_INDEX + "']}") Long partitionIndex,
      @Value("#{jobParameters['" + PARAM_TOTAL_PARTITIONS + "']}") Long totalPartitions,
      @Value("#{jobParameters['" + PARAM_RUN_WATERMARK + "']}") String runWatermark,
      @Value("${vms.sync.fetch-size:1000}") int fetchSize,
      @Value("${vms.sync.partition-hash-expr:MOD(ABS(HASH(VIN)), ?)}") String hashExpr) {
    OffsetDateTime watermark = OffsetDateTime.parse(runWatermark);
    return SnowflakeServiceReaderFactory.build(
        snowflakeDataSource,
        watermark,
        partitionIndex.intValue(),
        totalPartitions.intValue(),
        fetchSize,
        hashExpr);
  }

  @Bean
  public ServiceRecordProcessor serviceRecordProcessor(
      VehicleRepository vehicleRepository, Validator validator) {
    return new ServiceRecordProcessor(vehicleRepository, validator);
  }

  @Bean
  public ServiceUpsertWriter serviceUpsertWriter(
      @Qualifier("vmsNamedParameterJdbcTemplate") NamedParameterJdbcTemplate jdbc) {
    return new ServiceUpsertWriter(jdbc);
  }

  @Bean
  public NamedParameterJdbcTemplate vmsNamedParameterJdbcTemplate(DataSource dataSource) {
    return new NamedParameterJdbcTemplate(dataSource);
  }

  @Bean
  public Step vehicleServicePartitionStep(
      JobRepository jobRepository,
      PlatformTransactionManager transactionManager,
      JdbcCursorItemReader<SnowflakeServiceRecord> snowflakeReader,
      ServiceRecordProcessor serviceRecordProcessor,
      ServiceUpsertWriter serviceUpsertWriter,
      @Value("${vms.sync.chunk-size:500}") int chunkSize,
      @Value("${vms.sync.skip-limit:100}") int skipLimit,
      @Value("${vms.sync.retry-limit:3}") int retryLimit) {

    return new StepBuilder(STEP_NAME, jobRepository)
        .<SnowflakeServiceRecord, ServiceSyncItem>chunk(chunkSize, transactionManager)
        .reader(snowflakeReader)
        .processor(serviceRecordProcessor)
        .writer(serviceUpsertWriter)
        .faultTolerant()
        .retryLimit(retryLimit)
        .retry(org.springframework.dao.TransientDataAccessException.class)
        .retry(org.springframework.dao.QueryTimeoutException.class)
        .skipLimit(skipLimit)
        .skip(IllegalArgumentException.class)
        .skip(VehicleNotFoundException.class)
        // Write-time DB integrity errors (e.g. constraint/FK violations) are isolated per row
        // by the fault-tolerant scan and skipped, so one bad row doesn't fail the whole chunk.
        .skip(org.springframework.dao.DataIntegrityViolationException.class)
        .listener(new SkipLoggingListener())
        .build();
  }

  @Bean
  public Job vehicleServicePartitionJob(
      JobRepository jobRepository, Step vehicleServicePartitionStep) {
    return new JobBuilder(JOB_NAME, jobRepository)
        .start(vehicleServicePartitionStep)
        .build();
  }
}
