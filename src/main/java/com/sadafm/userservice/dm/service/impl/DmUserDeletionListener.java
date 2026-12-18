package com.sadafm.userservice.dm.service.impl;

import com.sadafm.userservice.dm.repository.DmRepository;
import com.sadafm.userservice.profile.event.UserDeletedEvent;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.Async;
import io.micronaut.transaction.TransactionOperations;
import io.micronaut.transaction.annotation.TransactionalEventListener;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.time.Instant;
import java.util.UUID;

/**
 * Cleans up a deleted user's direct-message memberships, tombstones their messages,
 * and enqueues their non-reported voice notes for S3 deletion after account deletion commits.
 */
@Singleton
class DmUserDeletionListener {
    private static final Logger LOG = LoggerFactory.getLogger(DmUserDeletionListener.class);

    private final DmRepository repo;
    private final TransactionOperations<Connection> transactions;

    DmUserDeletionListener(DmRepository repo, TransactionOperations<Connection> transactions) {
        this.repo = repo;
        this.transactions = transactions;
    }

    @Async(TaskExecutors.BLOCKING)
    @TransactionalEventListener
    void onUserDeleted(UserDeletedEvent event) {
        UUID userId = event.userId();
        try {
            transactions.executeWrite(status -> {
                repo.enqueueVoiceNotesForDeletedUser(userId);
                repo.tombstoneMessagesByDeletedUser(userId, Instant.now());
                repo.recomputeUnreadForDeletedSender(userId);
                repo.deleteMembershipsForDeletedUser(userId);
                return null;
            });
        } catch (RuntimeException ex) {
            LOG.warn("Failed to clean up DM records for deleted user: {}", ex.getClass().getSimpleName());
        }
    }
}
