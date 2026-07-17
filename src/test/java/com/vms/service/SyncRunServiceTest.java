package com.vms.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.vms.domain.SyncPartition;
import com.vms.domain.SyncRun;
import com.vms.domain.SyncStatus;
import com.vms.repository.SyncPartitionRepository;
import com.vms.repository.SyncRunRepository;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

class SyncRunServiceTest {

  private SyncRunRepository runRepository;
  private SyncPartitionRepository partitionRepository;
  private WatermarkService watermarkService;
  private SyncRunService service;

  @BeforeEach
  void setUp() {
    runRepository = Mockito.mock(SyncRunRepository.class);
    partitionRepository = Mockito.mock(SyncPartitionRepository.class);
    watermarkService = Mockito.mock(WatermarkService.class);
    service = new SyncRunService(runRepository, partitionRepository, watermarkService);
  }

  private SyncRun runningRun() {
    SyncRun run = new SyncRun();
    run.setId(1L);
    run.setTotalPartitions(2);
    run.setStatus(SyncStatus.RUNNING);
    when(runRepository.findById(1L)).thenReturn(Optional.of(run));
    return run;
  }

  private SyncPartition partition(SyncStatus status, OffsetDateTime watermark) {
    SyncPartition p = new SyncPartition();
    p.setStatus(status);
    p.setPartitionWatermark(watermark);
    return p;
  }

  @Test
  void doesNotFinalizeWhilePartitionsPending() {
    runningRun();
    when(partitionRepository.findByRunId(1L))
        .thenReturn(
            List.of(
                partition(SyncStatus.COMPLETED, OffsetDateTime.now()),
                partition(SyncStatus.IN_PROGRESS, null)));

    boolean finalized = service.tryFinalizeRun(1L);

    assertThat(finalized).isFalse();
    verify(watermarkService, never()).advanceWatermark(any(), any());
  }

  @Test
  void advancesWatermarkToMaxOfMaxWhenAllCompleted() {
    runningRun();
    OffsetDateTime earlier = OffsetDateTime.parse("2026-01-01T00:00:00Z");
    OffsetDateTime later = OffsetDateTime.parse("2026-02-01T00:00:00Z");
    when(partitionRepository.findByRunId(1L))
        .thenReturn(
            List.of(
                partition(SyncStatus.COMPLETED, later),
                partition(SyncStatus.COMPLETED, earlier)));

    boolean finalized = service.tryFinalizeRun(1L);

    assertThat(finalized).isTrue();
    // All partitions scan the same time window; safe point is the MAX of per-partition maxima.
    verify(watermarkService)
        .advanceWatermark(eq(WatermarkService.SERVICE_SYNC), eq(later));
  }

  @Test
  void failsRunAndSkipsWatermarkWhenAnyPartitionFailed() {
    runningRun();
    when(partitionRepository.findByRunId(1L))
        .thenReturn(
            List.of(
                partition(SyncStatus.COMPLETED, OffsetDateTime.now()),
                partition(SyncStatus.FAILED, null)));

    boolean finalized = service.tryFinalizeRun(1L);

    assertThat(finalized).isTrue();
    verify(watermarkService, never()).advanceWatermark(any(), any());
    ArgumentCaptor<SyncRun> captor = ArgumentCaptor.forClass(SyncRun.class);
    verify(runRepository).save(captor.capture());
    assertThat(captor.getValue().getStatus()).isEqualTo(SyncStatus.FAILED);
  }
}
