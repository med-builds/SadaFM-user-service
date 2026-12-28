package com.sadafm.userservice.notification.liveactivity;

import io.micronaut.core.annotation.Nullable;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.exceptions.HttpStatusException;
import io.micronaut.transaction.annotation.Transactional;
import jakarta.inject.Singleton;
import lombok.RequiredArgsConstructor;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

@Singleton
@RequiredArgsConstructor
public class RoomLiveActivityStore {
    private final JdbcOperations jdbc;
    private static final int MAX_DEVICE_ACTIVITIES = 4;
    private static final int MAX_USER_REVOCATIONS = 128;

    /** Serializes terminal events for the room, then locks the account and exact iOS device. */
    @Transactional
    public void register(UUID owner, UUID room, String activity, String fcm, String push) {
        jdbc.execute(connection -> {
            lockRoom(connection, room);
            if (exists(connection, """
                    SELECT 1 FROM notifications_schema.room_live_activity_terminal_rooms
                    WHERE room_id = ? AND expires_at > now()
                    UNION ALL
                    SELECT 1 FROM notifications_schema.room_live_activity_terminal_members
                    WHERE room_id = ? AND user_id = ? AND expires_at > now()
                    """, room, room, owner)) throw refused();
            if (!lockOwner(connection, owner, true)) {
                throw refused();
            }
            if (exists(connection, """
                    SELECT 1 FROM notifications_schema.room_live_activity_revocations
                    WHERE user_id = ? AND room_id = ? AND activity_id = ? AND expires_at > now()
                    """, owner, room, activity)) {
                throw refused();
            }
            UUID device;
            boolean limited;
            try (var ps = prepare(connection, """
                    SELECT id, coalesce(live_activity_register_after > now(), false)
                    FROM notifications_schema.push_device_tokens
                    WHERE user_id = ? AND token = ? AND platform = 'ios' FOR UPDATE
                    """, owner, fcm); var result = ps.executeQuery()) {
                if (!result.next()) throw refused();
                device = result.getObject(1, UUID.class);
                limited = result.getBoolean(2);
            }
            execute(connection, """
                    DELETE FROM notifications_schema.room_live_activities
                    WHERE device_id = ? AND expires_at <= now()
                    """, device);
            boolean existing = false;
            try (var ps = prepare(connection, """
                    SELECT user_id, room_id, device_id, push_token_digest, end_requested_at
                    FROM notifications_schema.room_live_activities WHERE activity_id = ? FOR UPDATE
                    """, activity); var result = ps.executeQuery()) {
                if (result.next()) {
                    if (!owner.equals(result.getObject(1, UUID.class))
                            || !room.equals(result.getObject(2, UUID.class))
                            || !device.equals(result.getObject(3, UUID.class))
                            || result.getTimestamp(5) != null) {
                        throw refused();
                    }
                    existing = true;
                    if (digest(push).equals(result.getString(4))) return null; // safe idempotent retry
                }
            }
            if (limited) throw throttled();
            if (!existing && count(connection, """
                    SELECT count(*) FROM notifications_schema.room_live_activities WHERE device_id = ?
                    """, device) >= MAX_DEVICE_ACTIVITIES) throw throttled();

            // The globally unique digest prevents accidentally binding a token to
            // another activity/device. Never log the token or SQL error content.
            if (existing) {
                try {
                    execute(connection, """
                            UPDATE notifications_schema.room_live_activities
                            SET push_token = ?, push_token_digest = ? WHERE activity_id = ?
                            """, push, digest(push), activity);
                } catch (SQLException e) {
                    if ("23505".equals(e.getSQLState())) throw refused();
                    throw new IllegalStateException("Could not rotate activity token");
                }
            } else if (execute(connection, """
                    INSERT INTO notifications_schema.room_live_activities
                      (activity_id, room_id, user_id, device_id, push_token, push_token_digest)
                    VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING
                    """, activity, room, owner, device, push, digest(push)) != 1) {
                throw refused();
            }
            execute(connection, """
                    UPDATE notifications_schema.push_device_tokens
                    SET live_activity_register_after = now() + INTERVAL '5 seconds' WHERE id = ?
                    """, device);
            return null;
        });
    }

    /** DELETE is owner/room/activity scoped; the tombstone also covers a delayed PUT. */
    @Transactional
    public void revoke(UUID owner, UUID room, String activity) {
        jdbc.execute(connection -> {
            if (!lockOwner(connection, owner, false)) return null;
            execute(connection, """
                    DELETE FROM notifications_schema.room_live_activity_revocations
                    WHERE user_id = ? AND expires_at <= now()
                    """, owner);
            if (!exists(connection, """
                    SELECT 1 FROM notifications_schema.room_live_activity_revocations
                    WHERE user_id = ? AND room_id = ? AND activity_id = ?
                    """, owner, room, activity)) {
                if (count(connection, """
                        SELECT count(*) FROM notifications_schema.room_live_activity_revocations WHERE user_id = ?
                        """, owner) >= MAX_USER_REVOCATIONS) throw throttled();
                execute(connection, """
                        INSERT INTO notifications_schema.room_live_activity_revocations(user_id, room_id, activity_id)
                        VALUES (?, ?, ?)
                        """, owner, room, activity);
            }
            execute(connection, """
                    DELETE FROM notifications_schema.room_live_activities
                    WHERE user_id = ? AND room_id = ? AND activity_id = ?
                    """, owner, room, activity);
            return null;
        });
    }

    @Transactional
    public void requestEnd(UUID room, @Nullable UUID owner, @Nullable String activity) {
        jdbc.execute(connection -> {
            lockRoom(connection, room);
            if (owner == null) {
                execute(connection, """
                        INSERT INTO notifications_schema.room_live_activity_terminal_rooms(room_id) VALUES (?)
                        ON CONFLICT (room_id) DO UPDATE SET expires_at = now() + INTERVAL '8 hours'
                        """, room);
            } else if (activity == null && lockOwner(connection, owner, false)) {
                execute(connection, """
                        INSERT INTO notifications_schema.room_live_activity_terminal_members(room_id, user_id) VALUES (?, ?)
                        ON CONFLICT (room_id, user_id) DO UPDATE SET expires_at = now() + INTERVAL '8 hours'
                        """, room, owner);
            }
            execute(connection, """
                    UPDATE notifications_schema.room_live_activities
                    SET end_requested_at = now(), next_attempt_at = now()
                    WHERE room_id = ? AND (CAST(? AS uuid) IS NULL OR user_id = ?)
                      AND (CAST(? AS varchar) IS NULL OR activity_id = ?)
                      AND expires_at > now() AND end_requested_at IS NULL
                    """, room, owner, owner, activity, activity);
            return null;
        });
    }

    /** Claim one durable job. No network activity while a database lock is held. */
    @Transactional
    public Optional<Claim> claim() {
        return jdbc.execute(connection -> {
            UUID claim = UUID.randomUUID();
            try (var ps = prepare(connection, """
                    UPDATE notifications_schema.room_live_activities AS activity
                    SET attempts = attempts + 1, claim_id = ?, locked_until = now() + INTERVAL '1 minute'
                    WHERE activity_id = (
                        SELECT candidate.activity_id FROM notifications_schema.room_live_activities candidate
                        JOIN notifications_schema.push_device_tokens device ON device.id = candidate.device_id
                        JOIN user_service.users owner ON owner.id = candidate.user_id
                        WHERE candidate.end_requested_at IS NOT NULL AND candidate.next_attempt_at <= now()
                          AND candidate.expires_at > now() AND candidate.attempts < 5
                          AND (candidate.locked_until IS NULL OR candidate.locked_until <= now())
                          AND device.user_id = candidate.user_id AND device.platform = 'ios' AND owner.status = 'ACTIVE'
                        ORDER BY candidate.next_attempt_at, candidate.activity_id FOR UPDATE OF candidate SKIP LOCKED LIMIT 1
                    )
                    RETURNING activity_id, attempts
                    """, claim); var result = ps.executeQuery()) {
                return result.next() ? Optional.of(new Claim(result.getString(1), claim, result.getInt(2))) : Optional.empty();
            }
        });
    }

    /** Recheck the exact registered device/owner after claim, immediately before FCM. */
    public Optional<Delivery> delivery(Claim claim) {
        return jdbc.execute(connection -> {
            try (var ps = prepare(connection, """
                    SELECT device.token, activity.push_token FROM notifications_schema.room_live_activities activity
                    JOIN notifications_schema.push_device_tokens device ON device.id = activity.device_id
                    JOIN user_service.users owner ON owner.id = activity.user_id
                    WHERE activity.activity_id = ? AND activity.claim_id = ? AND activity.expires_at > now()
                      AND device.user_id = activity.user_id AND device.platform = 'ios' AND owner.status = 'ACTIVE'
                    """, claim.activityId, claim.claimId); var result = ps.executeQuery()) {
                return result.next() ? Optional.of(new Delivery(result.getString(1), result.getString(2))) : Optional.empty();
            }
        });
    }

    @Transactional
    public void finish(Claim claim, boolean retry) {
        jdbc.execute(connection -> {
            if (retry && claim.attempt < 5) {
                execute(connection, """
                        UPDATE notifications_schema.room_live_activities
                        SET claim_id = NULL, locked_until = NULL, next_attempt_at = now() + make_interval(secs => ?)
                        WHERE activity_id = ? AND claim_id = ?
                        """, 5 * (1 << (claim.attempt - 1)), claim.activityId, claim.claimId);
            } else {
                // Terminal room membership is checked on every PUT, including a retry.
                // Delete now-invalid credentials immediately.
                execute(connection, """
                        DELETE FROM notifications_schema.room_live_activities
                        WHERE activity_id = ? AND claim_id = ?
                        """, claim.activityId, claim.claimId);
            }
            return null;
        });
    }

    @Transactional
    public void purgeExpired() {
        jdbc.execute(connection -> {
            execute(connection, """
                    DELETE FROM notifications_schema.room_live_activities WHERE expires_at <= now()
                    OR (attempts >= 5 AND locked_until <= now())
                    """);
            execute(connection, """
                    DELETE FROM notifications_schema.room_live_activity_revocations WHERE expires_at <= now()
                    """);
            execute(connection, "DELETE FROM notifications_schema.room_live_activity_terminal_rooms WHERE expires_at <= now()");
            execute(connection, "DELETE FROM notifications_schema.room_live_activity_terminal_members WHERE expires_at <= now()");
            return null;
        });
    }

    public record Claim(String activityId, UUID claimId, int attempt) {}
    public record Delivery(String fcmToken, String pushToken) {
        @Override public String toString() { return "LiveActivityDelivery[redacted]"; }
    }

    private static void lockRoom(Connection connection, UUID room) throws SQLException {
        exists(connection, "SELECT pg_advisory_xact_lock(hashtextextended('sadafm-live-activity:' || CAST(? AS text), 0))", room);
    }

    private static boolean lockOwner(Connection connection, UUID owner, boolean active) throws SQLException {
        return exists(connection, """
                SELECT 1 FROM user_service.users
                WHERE id = ? AND (? = false OR status = 'ACTIVE') FOR UPDATE
                """, owner, active);
    }

    private static PreparedStatement prepare(Connection connection, String sql, Object... args) throws SQLException {
        var ps = connection.prepareStatement(sql);
        try {
            for (int i = 0; i < args.length; i++) {
                if (args[i] == null) ps.setNull(i + 1, Types.OTHER);
                else ps.setObject(i + 1, args[i]);
            }
            return ps;
        } catch (SQLException e) {
            ps.close();
            throw e;
        }
    }

    private static boolean exists(Connection connection, String sql, Object... args) throws SQLException {
        try (var ps = prepare(connection, sql, args); ResultSet result = ps.executeQuery()) {
            return result.next();
        }
    }
    private static int execute(Connection connection, String sql, Object... args) throws SQLException {
        try (var ps = prepare(connection, sql, args)) { return ps.executeUpdate(); }
    }
    private static int count(Connection connection, String sql, Object... args) throws SQLException {
        try (var ps = prepare(connection, sql, args); var result = ps.executeQuery()) {
            result.next();
            return result.getInt(1);
        }
    }
    private static String digest(String value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.US_ASCII)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
    private static HttpStatusException refused() {
        return new HttpStatusException(HttpStatus.FORBIDDEN, "Activity registration unavailable");
    }
    private static HttpStatusException throttled() {
        return new HttpStatusException(HttpStatus.TOO_MANY_REQUESTS, "Too many activity changes");
    }
}
