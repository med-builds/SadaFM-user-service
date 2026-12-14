package com.sadafm.userservice.profile.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.serde.annotation.Serdeable;

import java.util.Map;

/** Private, additive content returned with the viewer's own profile. No live room data. */
@Serdeable.Serializable
public record DailyDiscoveryResponse(String localDate, String primaryLanguage, String dailyKind, Map<String, LanguageCards> byLanguage) {

    @Serdeable.Serializable
    public record LanguageCards(Card conversation,
                                @JsonInclude(JsonInclude.Include.NON_NULL) @Nullable Card expression,
                                Card activity) {
    }

    public enum Kind { CONVERSATION_STARTER, CULTURAL_DISCOVERY, EXPRESSION, ACTIVITY }

    @Serdeable.Serializable
    public record Card(String id, Kind type, String category, String language,
                       @Nullable String difficulty, String title, @Nullable String description,
                       @Nullable String descriptionLanguage, String visualKey, Action action) {
    }

    @Serdeable.Serializable
    public record Action(String type, Payload payload) {
    }

    @Serdeable.Serializable
    public record Payload(String language, String title) {
    }
}
