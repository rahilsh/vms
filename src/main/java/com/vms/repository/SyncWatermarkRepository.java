package com.vms.repository;

import com.vms.domain.SyncWatermark;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SyncWatermarkRepository extends JpaRepository<SyncWatermark, String> {}
