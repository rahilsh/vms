package com.vms.batch;

import com.vms.dto.SnowflakeServiceRecord;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import org.springframework.jdbc.core.RowMapper;

/** Maps a Snowflake result row into a {@link SnowflakeServiceRecord}. */
public class SnowflakeServiceRowMapper implements RowMapper<SnowflakeServiceRecord> {

  @Override
  public SnowflakeServiceRecord mapRow(ResultSet rs, int rowNum) throws SQLException {
    return SnowflakeServiceRecord.builder()
        .serviceId(rs.getString("SERVICE_ID"))
        .vin(rs.getString("VIN"))
        .serviceDate(toLocalDate(rs.getDate("SERVICE_DATE")))
        .servicingDealership(rs.getString("SERVICING_DEALERSHIP"))
        .customerNumber(rs.getString("CUSTOMER_NUMBER"))
        .lastServiceDate(toLocalDate(rs.getDate("LAST_SERVICE_DATE")))
        .lastInspectionDate(toLocalDate(rs.getDate("LAST_INSPECTION_DATE")))
        .sourceLastModified(toOffsetDateTime(rs.getTimestamp("SOURCE_LAST_MODIFIED")))
        .build();
  }

  private static java.time.LocalDate toLocalDate(java.sql.Date d) {
    return d == null ? null : d.toLocalDate();
  }

  private static OffsetDateTime toOffsetDateTime(Timestamp ts) {
    return ts == null ? null : ts.toInstant().atOffset(ZoneOffset.UTC);
  }
}
