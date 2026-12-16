package com.sadafm.userservice.messaging.repository;

import com.sadafm.userservice.messaging.MessagingModels.MessageReactionSummary;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import jakarta.inject.Singleton;
import lombok.RequiredArgsConstructor;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Singleton
@RequiredArgsConstructor
public class MessageReactionStore {

    private final JdbcOperations jdbc;

    public boolean put(UUID conversationId, UUID messageId, UUID actorId, String emoji) {
        return jdbc.execute(connection -> {
            try (var stmt = connection.prepareStatement("""
                    INSERT INTO user_service.message_reaction (conversation_id, message_id, user_id, reaction)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT (message_id, user_id) DO UPDATE SET reaction = EXCLUDED.reaction
                    WHERE message_reaction.reaction IS DISTINCT FROM EXCLUDED.reaction
                    """)) {
                stmt.setObject(1, conversationId);
                stmt.setObject(2, messageId);
                stmt.setObject(3, actorId);
                stmt.setString(4, emoji);
                return stmt.executeUpdate() == 1;
            }
        });
    }

    public boolean remove(UUID conversationId, UUID messageId, UUID actorId) {
        return jdbc.execute(connection -> {
            try (var stmt = connection.prepareStatement("""
                    DELETE FROM user_service.message_reaction
                    WHERE conversation_id = ? AND message_id = ? AND user_id = ?
                    """)) {
                stmt.setObject(1, conversationId);
                stmt.setObject(2, messageId);
                stmt.setObject(3, actorId);
                return stmt.executeUpdate() == 1;
            }
        });
    }

    /** Only pass message IDs already visible to this viewer under the messaging policy. */
    public Map<UUID, List<MessageReactionSummary>> summaries(List<UUID> messageIds, UUID viewerId) {
        if (messageIds.isEmpty()) return Map.of();
        return jdbc.execute(connection -> {
            var ids = connection.createArrayOf("uuid", messageIds.toArray(UUID[]::new));
            try (var stmt = connection.prepareStatement("""
                    SELECT reaction.message_id, reaction.reaction, COUNT(*) AS reaction_count,
                           BOOL_OR(reaction.user_id = ?) AS reacted_by_me
                    FROM user_service.message_reaction reaction
                    JOIN user_service.message message ON message.id = reaction.message_id
                    WHERE reaction.message_id = ANY(?)
                      AND message.deleted_at IS NULL
                    GROUP BY reaction.message_id, reaction.reaction
                    ORDER BY reaction.message_id, reaction.reaction COLLATE "C"
                    """)) {
                stmt.setObject(1, viewerId);
                stmt.setArray(2, ids);
                try (var rows = stmt.executeQuery()) {
                    Map<UUID, List<MessageReactionSummary>> results = new HashMap<>();
                    while (rows.next()) {
                        results.computeIfAbsent(rows.getObject("message_id", UUID.class), ignored -> new ArrayList<>())
                                .add(new MessageReactionSummary(rows.getString("reaction"),
                                        rows.getLong("reaction_count"), rows.getBoolean("reacted_by_me")));
                    }
                    results.replaceAll((id, summaries) -> List.copyOf(summaries));
                    return Map.copyOf(results);
                }
            } finally {
                ids.free();
            }
        });
    }
}
