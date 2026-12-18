package com.sadafm.userservice.notification.repository;

import com.sadafm.userservice.notification.domain.NotificationDeduplication;
import com.sadafm.userservice.notification.domain.NotificationType;
import com.sadafm.userservice.profile.service.ProfileDirectory;
import com.sadafm.userservice.social.service.SocialRelationships;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import io.micronaut.transaction.annotation.Transactional;
import jakarta.inject.Singleton;
import lombok.RequiredArgsConstructor;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

@Singleton
@RequiredArgsConstructor
class NotificationBulkRepository {

    private static final String BULK_INSERT_SQL = """
            INSERT INTO notifications_schema.notifications (
                id, recipient_id, actor_id, actor_name, actor_avatar, type, reference_id, title, body, is_read, created_at
            )
            SELECT gen_random_uuid(), recipient_id, ?, ?, ?, ?, ?, ?, ?, FALSE, ?
            FROM unnest(?::uuid[]) AS t(recipient_id)
            RETURNING id, recipient_id
            """;

    private static final String CLAIM_SQL = """
            INSERT INTO notifications_schema.dispatch_claims (dedup_key, expires_at)
            SELECT dedup_key, ? FROM unnest(?::text[]) AS t(dedup_key) ORDER BY dedup_key
            ON CONFLICT (dedup_key) DO UPDATE SET expires_at = EXCLUDED.expires_at
            WHERE dispatch_claims.expires_at <= ?
            RETURNING dedup_key
            """;

    private final JdbcOperations jdbc;
    private final SocialRelationships relationships;
    private final ProfileDirectory profiles;

    @Transactional
    public NotificationStore.BatchInsertResult insertBatch(
            List<UUID> recipientIds,
            UUID actorId,
            @Nullable String actorName,
            @Nullable String actorAvatar,
            NotificationType type,
            @Nullable UUID referenceId,
            @Nullable String title,
            @Nullable String body,
            Instant createdAt,
            @Nullable Duration dedupTtl) {
        if (recipientIds.isEmpty()) {
            return new NotificationStore.BatchInsertResult(Map.of(), false);
        }
        List<UUID> preFiltered = recipientIds;
        if (type == NotificationType.HOST_WENT_LIVE) {
            Set<UUID> muted = Set.copyOf(relationships.findMutedLiveFollowers(actorId, recipientIds));
            if (!muted.isEmpty()) {
                preFiltered = recipientIds.stream().filter(id -> !muted.contains(id)).toList();
            }
            if (preFiltered.isEmpty()) {
                return new NotificationStore.BatchInsertResult(Map.of(), false);
            }
        } else if (type == NotificationType.ROOM_DIRECT_INVITE && referenceId != null) {
            Map<UUID, Boolean> existingUsers = profiles.activeStatusesFromDatabase(recipientIds);
            preFiltered = recipientIds.stream().filter(existingUsers::containsKey).toList();
            if (preFiltered.isEmpty()) {
                return new NotificationStore.BatchInsertResult(Map.of(), false);
            }
        }
        final List<UUID> candidates = preFiltered;
        return jdbc.execute(connection -> {
            List<UUID> eligible;
            if (type == NotificationType.ROOM_DIRECT_INVITE && referenceId != null) {
                eligible = claimRoomInvitations(connection, candidates, referenceId);
            } else {
                eligible = dedupTtl == null ? candidates
                        : claimRecipients(connection, candidates, actorId, type, referenceId, createdAt, dedupTtl);
            }
            if (eligible.isEmpty()) {
                return new NotificationStore.BatchInsertResult(Map.of(), true);
            }
            UUID[] recipientArray = eligible.toArray(UUID[]::new);
            Array pgArray = connection.createArrayOf("uuid", recipientArray);
            try (PreparedStatement ps = connection.prepareStatement(BULK_INSERT_SQL)) {
                ps.setObject(1, actorId);
                setNullableString(ps, 2, actorName);
                setNullableString(ps, 3, actorAvatar);
                ps.setString(4, type.name());
                if (referenceId != null) {
                    ps.setObject(5, referenceId);
                } else {
                    ps.setNull(5, Types.OTHER);
                }
                setNullableString(ps, 6, title);
                setNullableString(ps, 7, body);
                ps.setTimestamp(8, Timestamp.from(createdAt));
                ps.setArray(9, pgArray);

                Map<UUID, UUID> insertedByRecipient = new LinkedHashMap<>(eligible.size());
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        UUID notificationId = rs.getObject(1, UUID.class);
                        UUID recipientId = rs.getObject(2, UUID.class);
                        insertedByRecipient.put(recipientId, notificationId);
                    }
                }
                return new NotificationStore.BatchInsertResult(insertedByRecipient, false);
            } finally {
                pgArray.free();
            }
        });
    }

    @Transactional(readOnly = true)
    Set<UUID> findClaimedRoomInviteRecipients(UUID roomId, Collection<UUID> recipients) {
        if (recipients == null || recipients.isEmpty()) {
            return Set.of();
        }
        return jdbc.execute(connection -> {
            Array ids = connection.createArrayOf("uuid", recipients.toArray(UUID[]::new));
            try (PreparedStatement ps = connection.prepareStatement("""
                    SELECT recipient_id
                    FROM notifications_schema.room_invitation_claims
                    WHERE room_id = ? AND recipient_id = ANY(?::uuid[])
                    """)) {
                ps.setObject(1, roomId);
                ps.setArray(2, ids);
                Set<UUID> claimed = new HashSet<>();
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        claimed.add(rs.getObject(1, UUID.class));
                    }
                }
                return claimed;
            } finally {
                ids.free();
            }
        });
    }

    private static List<UUID> claimRoomInvitations(Connection connection, List<UUID> recipients, UUID room)
            throws SQLException {
        Array ids = connection.createArrayOf("uuid", recipients.toArray(UUID[]::new));
        try (PreparedStatement statement = connection.prepareStatement("""
                INSERT INTO notifications_schema.room_invitation_claims (recipient_id, room_id)
                SELECT t.id, ? FROM unnest(?::uuid[]) AS t(id)
                ORDER BY t.id
                ON CONFLICT DO NOTHING
                RETURNING recipient_id
                """)) {
            statement.setObject(1, room);
            statement.setArray(2, ids);
            var claimed = new ArrayList<UUID>();
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) claimed.add(result.getObject(1, UUID.class));
            }
            return claimed;
        } finally {
            ids.free();
        }
    }

    private static List<UUID> claimRecipients(Connection connection, List<UUID> recipients, UUID actorId,
                                              NotificationType type, @Nullable UUID referenceId,
                                              Instant now, Duration ttl) throws SQLException {
        if (type == NotificationType.HOST_WENT_LIVE) {
            String key = NotificationDeduplication.buildDedupKey(type, actorId, referenceId, null);
            return claim(connection, List.of(key), now, ttl).isEmpty() ? List.of() : recipients;
        }
        Map<String, UUID> byKey = new LinkedHashMap<>();
        for (UUID recipient : recipients) {
            byKey.put(NotificationDeduplication.buildDedupKey(type, actorId, referenceId, recipient), recipient);
        }
        var keys = List.copyOf(byKey.keySet());
        return claim(connection, keys, now, ttl).stream().map(byKey::get).toList();
    }

    private static Set<String> claim(Connection connection, List<String> keys, Instant now, Duration ttl) throws SQLException {
        Array array = connection.createArrayOf("text", keys.toArray(String[]::new));
        try (PreparedStatement statement = connection.prepareStatement(CLAIM_SQL)) {
            statement.setTimestamp(1, Timestamp.from(now.plus(ttl)));
            statement.setArray(2, array);
            statement.setTimestamp(3, Timestamp.from(now));
            Set<String> claimed = new HashSet<>();
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    claimed.add(result.getString(1));
                }
            }
            return claimed;
        } finally {
            array.free();
        }
    }

    private static void setNullableString(PreparedStatement ps, int index, @Nullable String value) throws SQLException {
        if (value != null) {
            ps.setString(index, value);
        } else {
            ps.setNull(index, Types.VARCHAR);
        }
    }
}
