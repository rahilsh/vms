package com.vms.domain;

/** Lifecycle status of a sync run or an individual partition. */
public enum SyncStatus {
  PENDING,
  RUNNING,
  IN_PROGRESS,
  COMPLETED,
  FAILED
}
