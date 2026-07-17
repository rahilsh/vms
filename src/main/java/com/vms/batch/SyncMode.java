package com.vms.batch;

/** Processing mode for the service sync job. */
public enum SyncMode {
  /** Pull all records regardless of watermark (initial backfill / re-sync). */
  FULL,
  /** Pull only records changed since the last successful run. */
  INCREMENTAL
}
