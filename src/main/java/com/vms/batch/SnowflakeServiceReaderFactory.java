package com.vms.batch;

import com.vms.dto.SnowflakeServiceRecord;
import java.sql.Timestamp;
import java.time.OffsetDateTime;
import javax.sql.DataSource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.item.database.JdbcCursorItemReader;
import org.springframework.batch.item.database.builder.JdbcCursorItemReaderBuilder;

/**
 * Builds a PARTITION-SCOPED Snowflake reader. Each pod runs this against exactly one
 * partition (hash slice) of a run, so pods read disjoint subsets in parallel.
 *
 * <p>The cursor streams rows (bounded by fetchSize) and is restartable — on restart within a
 * partition, Spring Batch re-opens the cursor and skips already-read rows via the saved read
 * count, so a crashed partition resumes cleanly.
 */
@Slf4j
public final class SnowflakeServiceReaderFactory {

  private SnowflakeServiceReaderFactory() {}

  /**
   * @param watermark lower-bound change timestamp for this run (epoch for FULL/backfill)
   * @param partitionIndex this partition's index [0, totalPartitions)
   * @param totalPartitions number of partitions the run was split into
   * @param hashExpr dialect-specific hash-partition expression, e.g.
   *     {@code MOD(ABS(HASH(VIN)), ?)}
   */
  public static JdbcCursorItemReader<SnowflakeServiceRecord> build(
      DataSource snowflakeDataSource,
      OffsetDateTime watermark,
      int partitionIndex,
      int totalPartitions,
      int fetchSize,
      String hashExpr) {

    log.info(
        "Snowflake partition reader: partition {}/{}, watermark > {}",
        partitionIndex,
        totalPartitions,
        watermark);

    return new JdbcCursorItemReaderBuilder<SnowflakeServiceRecord>()
        .name("snowflakeServiceReader-p" + partitionIndex)
        .dataSource(snowflakeDataSource)
        .fetchSize(fetchSize)
        .rowMapper(new SnowflakeServiceRowMapper())
        .saveState(true)
        .verifyCursorPosition(false)
        .sql(SnowflakeServiceQuery.partitionedSql(hashExpr))
        .preparedStatementSetter(
            ps -> {
              ps.setTimestamp(1, Timestamp.from(watermark.toInstant()));
              ps.setInt(2, totalPartitions);
              ps.setInt(3, partitionIndex);
            })
        .build();
  }
}
