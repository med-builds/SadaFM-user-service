package com.sadafm.userservice.dm.service.impl;

import com.sadafm.userservice.dm.config.DmConfig;
import com.sadafm.userservice.dm.repository.DmRepository;

import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.ExecuteOn;
import io.micronaut.scheduling.annotation.Scheduled;
import jakarta.inject.Singleton;
import java.time.Instant;
import java.util.List;

@Singleton
class DmCleanupJob {
    private final DmRepository repo;
    private final VoiceNoteStorageClient storage;
    private final DmConfig config;

    DmCleanupJob(DmRepository repo, VoiceNoteStorageClient storage, DmConfig config) {
        this.repo = repo;
        this.storage = storage;
        this.config = config;
    }

    @Scheduled(fixedDelay = "5m")
    @ExecuteOn(TaskExecutors.BLOCKING)
    void maintainRequestsAndChanges() {
        repo.expireRequests(500);
        repo.pruneChanges(Instant.now().minus(config.tombstoneRetention()), 10000);
    }

    @Scheduled(cron = "0 30 3 * * *")
    @ExecuteOn(TaskExecutors.BLOCKING)
    void runDailyCleanup() {
        List<String> keys = repo.claimCleanupBatch(100);
        if (!keys.isEmpty() && storage.isConfigured()) {
            storage.deleteObjects(keys);
            keys.forEach(repo::deleteCleanupEntry);
        }
        Instant cutoff = Instant.now().minus(config.tombstoneRetention());
        repo.purgeOldTombstones(cutoff);
    }
}
