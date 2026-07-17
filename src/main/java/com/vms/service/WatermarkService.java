package com.vms.service;

import com.vms.domain.SyncWatermark;
import com.vms.repository.SyncWatermarkRepository;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Reads / advances the sync watermark. The watermark is the {@code source_last_modified}
 * high-water mark of the last SUCCESSFULLY processed record. Incremental runs pull only
 * records strictly greater than this value.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class WatermarkService {

  public static final String SERVICE_SYNC = "vehicle-service-sync";
  private static final OffsetDateTime EPOCH =
      OffsetDateTime.of(1970, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC);

  private final SyncWatermarkRepository repository;

  @Transactional(readOnly = true)
  public OffsetDateTime getWatermark(String syncName) {
    return repository
        .findById(syncName)
        .map(SyncWatermark::getLastWatermark)
        .orElse(EPOCH);
  }

  /**
   * Advances the watermark ONLY on successful completion. Never moves backwards.
   *
   * @param newWatermark the max source_last_modified observed in the run
   */
  @Transactional
  public void advanceWatermark(String syncName, OffsetDateTime newWatermark) {
    SyncWatermark w = getOrCreate(syncName);
    OffsetDateTime now = OffsetDateTime.now();
    if (newWatermark != null && newWatermark.isAfter(w.getLastWatermark())) {
      log.info(
          "Advancing watermark [{}] {} -> {}", syncName, w.getLastWatermark(), newWatermark);
      w.setLastWatermark(newWatermark);
    }
    w.setLastRunFinished(now);
    w.setUpdatedAt(now);
    repository.save(w);
  }

  private SyncWatermark getOrCreate(String syncName) {
    return repository
        .findById(syncName)
        .orElseGet(
            () -> {
              SyncWatermark w = new SyncWatermark();
              w.setSyncName(syncName);
              w.setLastWatermark(EPOCH);
              return w;
            });
  }
}
