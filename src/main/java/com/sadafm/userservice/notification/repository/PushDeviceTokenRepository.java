package com.sadafm.userservice.notification.repository;

import com.sadafm.userservice.notification.domain.PushDeviceToken;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.data.annotation.Query;
import io.micronaut.data.jdbc.annotation.JdbcRepository;
import io.micronaut.data.model.query.builder.sql.Dialect;
import io.micronaut.data.repository.CrudRepository;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.UUID;

/** Firebase Cloud Messaging device tokens stored in {@code notifications_schema.push_device_tokens}. */
@JdbcRepository(dialect = Dialect.POSTGRES)
interface PushDeviceTokenRepository extends CrudRepository<PushDeviceToken, UUID> {

    @Query(value = """
            INSERT INTO notifications_schema.push_device_tokens (
                id, user_id, token, platform, created_at, updated_at
            )
            VALUES (:id, :userId, :token, :platform, :createdAt, :createdAt)
            ON CONFLICT (token) DO UPDATE
            SET user_id = EXCLUDED.user_id,
                platform = EXCLUDED.platform,
                updated_at = EXCLUDED.updated_at
            """, nativeQuery = true)
    void upsert(UUID id, UUID userId, String token,
                @Nullable String platform, Instant createdAt);

    int deleteByUserIdAndToken(UUID userId, String token);

    int deleteByTokenIn(Collection<String> tokens);

    int deleteByUserId(UUID userId);

    List<PushDeviceToken> findByUserIdIn(Collection<UUID> userIds);
}
