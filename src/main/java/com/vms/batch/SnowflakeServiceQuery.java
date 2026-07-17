package com.vms.batch;

import com.vms.dto.SnowflakeServiceRecord;

/**
 * Abstraction over the Snowflake service query. The actual SQL is encapsulated here so the
 * batch reader only supplies the watermark + partition slice.
 *
 * <p>The projected columns map 1:1 to {@link SnowflakeServiceRecord}:
 *
 * <ul>
 *   <li>SERVICE_ID
 *   <li>VIN
 *   <li>SERVICE_DATE
 *   <li>SERVICING_DEALERSHIP
 *   <li>CUSTOMER_NUMBER (current ownership)
 *   <li>LAST_SERVICE_DATE
 *   <li>LAST_INSPECTION_DATE
 *   <li>SOURCE_LAST_MODIFIED (change timestamp for watermarking)
 * </ul>
 */
public final class SnowflakeServiceQuery {

  private SnowflakeServiceQuery() {}

  /**
   * Base projection. In a real deployment this may point at a Snowflake VIEW that already
   * abstracts joins across underlying source tables.
   */
  private static final String BASE =
      """
      SELECT
          SERVICE_ID              AS SERVICE_ID,
          VIN                     AS VIN,
          SERVICE_DATE            AS SERVICE_DATE,
          SERVICING_DEALERSHIP    AS SERVICING_DEALERSHIP,
          CUSTOMER_NUMBER         AS CUSTOMER_NUMBER,
          LAST_SERVICE_DATE       AS LAST_SERVICE_DATE,
          LAST_INSPECTION_DATE    AS LAST_INSPECTION_DATE,
          SOURCE_LAST_MODIFIED    AS SOURCE_LAST_MODIFIED
      FROM VEHICLE_SERVICE_VW
      """;

  /**
   * Partitioned slice for parallel processing across pods. Each partition owns a disjoint
   * hash bucket of VINs, so the union of all partitions == the full delta with no overlap.
   *
   * <p>The hash expression is dialect-specific and injected via {@code hashExpr}:
   *
   * <ul>
   *   <li>Snowflake: {@code MOD(ABS(HASH(VIN)), ?)}
   *   <li>Postgres (local): {@code MOD(ABS(hashtextextended(VIN, 0)), ?)}
   *   <li>H2 (test): {@code MOD(ABS(ORA_HASH(VIN)), ?)}
   * </ul>
   *
   * This keeps the same partitioning semantics while letting the flow run end-to-end against a
   * local Postgres/H2 source that mimics the Snowflake view.
   *
   * <p>Positional params (in order): {@code watermark}, {@code totalPartitions},
   * {@code partitionIndex}.
   */
  public static String partitionedSql(String hashExpr) {
    return BASE
        + " WHERE SOURCE_LAST_MODIFIED > ?"
        + "   AND " + hashExpr + " = ?"
        + " ORDER BY SOURCE_LAST_MODIFIED ASC, SERVICE_ID ASC";
  }
}
