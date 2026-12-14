package com.sadafm.userservice.profile.repository;

import com.sadafm.userservice.profile.domain.LanguageType;
import com.sadafm.userservice.profile.domain.UserLanguage;
import io.micronaut.data.jdbc.annotation.JdbcRepository;
import io.micronaut.data.model.query.builder.sql.Dialect;
import io.micronaut.data.repository.CrudRepository;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@JdbcRepository(dialect = Dialect.POSTGRES)
interface UserLanguageRepository extends CrudRepository<UserLanguage, UUID> {

    List<UserLanguage> findByUserIdOrderByLanguageCode(UUID userId);

    List<UserLanguage> findByUserIdIn(Collection<UUID> userIds);

    Optional<UserLanguage> findByUserIdAndLanguageCode(UUID userId, String languageCode);

    long countByUserId(UUID userId);

    long countByUserIdAndLanguageType(UUID userId, LanguageType languageType);

    int deleteByUserIdAndLanguageCode(UUID userId, String languageCode);
}
