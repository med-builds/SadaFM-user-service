package com.sadafm.userservice.dm.service.impl;

import com.sadafm.userservice.dm.config.DmConfig;
import com.sadafm.userservice.dm.repository.DmRepository;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.ExecuteOn;
import io.micronaut.scheduling.annotation.Scheduled;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.List;

@Singleton
class DmCleanupJob {
    private static final Logger LOG = LoggerFactory.getLogger(DmCleanupJob.class);
    private static final int MEDIA_BATCH_SIZE = 100;
    private static final int MAX_MEDIA_BATCHES = 20;
    private static final int TOMBSTONE_BATCH_SIZE = 1000;
    private static final int MAX_TOMBSTONE_BATCHES = 20;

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
        drainMediaCleanupQueue();
        purgeExpiredTombstones();
    }

    private void drainMediaCleanupQueue() {
        if (!storage.isConfigured()) {
            return;
        }
        try {
            for (int batch = 0; batch < MAX_MEDIA_BATCHES; batch++) {
                List<String> keys = repo.claimCleanupBatch(MEDIA_BATCH_SIZE);
                if (keys.isEmpty()) {
                    break;
                }
                List<String> deleted = storage.deleteObjects(keys);
                if (!deleted.isEmpty()) {
                    repo.deleteCleanupEntries(deleted);
                }
                if (deleted.size() < keys.size() || keys.size() < MEDIA_BATCH_SIZE) {
                    break;
                }
            }
        } catch (RuntimeException ex) {
            LOG.warn("DM voice note media cleanup failed: {}", ex.getClass().getSimpleName());
        }
    }

    private void purgeExpiredTombstones() {
        try {
            Instant cutoff = Instant.now().minus(config.tombstoneRetention());
            for (int batch = 0; batch < MAX_TOMBSTONE_BATCHES; batch++) {
                int purged = repo.purgeOldTombstones(cutoff, TOMBSTONE_BATCH_SIZE);
                if (purged < TOMBSTONE_BATCH_SIZE) {
                    break;
                }
            }
        } catch (RuntimeException ex) {
            LOG.warn("DM tombstone purge failed: {}", ex.getClass().getSimpleName());
        }
    }
}
