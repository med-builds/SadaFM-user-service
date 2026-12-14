package com.sadafm.userservice.profile.service;

import com.sadafm.userservice.profile.domain.ProficiencyLevel;
import com.sadafm.userservice.profile.dto.DailyDiscoveryResponse;
import com.sadafm.userservice.profile.dto.DailyDiscoveryResponse.Action;
import com.sadafm.userservice.profile.dto.DailyDiscoveryResponse.Card;
import com.sadafm.userservice.profile.dto.DailyDiscoveryResponse.Kind;
import com.sadafm.userservice.profile.dto.DailyDiscoveryResponse.LanguageCards;
import com.sadafm.userservice.profile.dto.DailyDiscoveryResponse.Payload;
import com.sadafm.userservice.profile.dto.UserProfileResponse;
import io.micronaut.json.JsonMapper;
import io.micronaut.serde.annotation.Serdeable;
import jakarta.inject.Singleton;

import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.TreeSet;

/** The catalogue is loaded once per process. Ranking uses only an already-loaded profile. */
@Singleton
public final class DailyDiscovery {
    private static final String DEFAULT_LANGUAGE = "en";
    private static final String BEGINNER = "BEGINNER";

    private static final Map<String, String> INTEREST_CATEGORIES = Map.ofEntries(
            Map.entry("TRAVEL", "travel"), Map.entry("COOKING", "food"), Map.entry("MUSIC", "music"),
            Map.entry("FILM_TV", "entertainment"), Map.entry("BOOKS", "entertainment"),
            Map.entry("TECHNOLOGY", "technology"), Map.entry("SCIENCE", "technology"), Map.entry("EDUCATION", "education"),
            Map.entry("HISTORY", "culture"), Map.entry("RELIGION_CULTURE", "culture"), Map.entry("ART", "culture"),
            Map.entry("PHOTOGRAPHY", "hobbies"), Map.entry("GAMING", "hobbies"), Map.entry("SPORT", "hobbies"),
            Map.entry("FOOTBALL", "hobbies"), Map.entry("RUNNING", "hobbies"), Map.entry("NATURE", "travel"),
            Map.entry("CAREER", "career"), Map.entry("BUSINESS", "career"), Map.entry("FAMILY", "friendship"),
            Map.entry("HEALTH_FITNESS", "hobbies"), Map.entry("FASHION", "hobbies"), Map.entry("COMEDY", "entertainment"),
            Map.entry("NEWS_POLITICS", "culture"));
    private static final Map<String, String> OBJECTIVE_CATEGORIES = Map.of(
            "TRAVEL", "travel", "MOVING_ABROAD", "travel", "STUDY_EXAMS", "education", "CULTURE_MEDIA", "culture",
            "WORK", "career", "FAMILY_FRIENDS", "friendship", "CONFIDENCE_SPEAKING", "everyday", "JUST_FOR_FUN", "entertainment");

    private final Catalog catalog;

    public DailyDiscovery(JsonMapper json) throws IOException {
        try (InputStream source = Objects.requireNonNull(
                DailyDiscovery.class.getResourceAsStream("/discovery/rooms.json"), "Missing Rooms catalogue")) {
            catalog = json.readValue(source, Catalog.class);
        }
        if (!catalog.starters().containsKey(DEFAULT_LANGUAGE) || catalog.activities().isEmpty()
                || catalog.starters().values().stream().anyMatch(entries ->
                    entries.isEmpty() || entries.stream().noneMatch(prompt -> BEGINNER.equals(prompt.level())))) {
            throw new IllegalStateException("Rooms catalogue must include beginner prompts and activities");
        }
    }

    public DailyDiscoveryResponse forProfile(UserProfileResponse profile, Instant now, int utcOffsetMinutes) {
        LocalDate date = now.atOffset(ZoneOffset.ofTotalSeconds(utcOffsetMinutes * 60)).toLocalDate();
        long day = date.toEpochDay();
        String nativeLanguage = baseLanguage(profile.nativeLanguage());
        var proficiency = new LinkedHashMap<String, ProficiencyLevel>();
        for (var entry : profile.learningLanguages()) {
            String language = baseLanguage(entry.languageCode());
            if (!language.isEmpty()) proficiency.putIfAbsent(language, entry.proficiencyLevel());
        }
        var learn = proficiency.keySet().stream().sorted().toList();
        String primary = learn.isEmpty()
                ? (nativeLanguage.isEmpty() ? DEFAULT_LANGUAGE : nativeLanguage)
                : rotate(learn, day);
        var available = new TreeSet<>(catalog.starters().keySet());
        available.addAll(learn);
        available.add(primary);
        var affinities = new HashMap<String, Integer>();
        profile.interests().forEach(interest -> addAffinity(affinities, INTEREST_CATEGORIES.get(interest.name())));
        profile.learningObjectives().forEach(goal -> addAffinity(affinities, OBJECTIVE_CATEGORIES.get(goal.name())));

        var cards = new LinkedHashMap<String, LanguageCards>();
        for (String language : available) {
            String promptLanguage = catalog.starters().containsKey(language) ? language : DEFAULT_LANGUAGE;
            var prompts = catalog.starters().get(promptLanguage);
            if (proficiency.get(language) == ProficiencyLevel.BEGINNER) {
                prompts = prompts.stream().filter(prompt -> BEGINNER.equals(prompt.level())).toList();
            }
            int best = prompts.stream().mapToInt(prompt -> affinities.getOrDefault(prompt.category(), 0))
                    .max().orElse(0);
            var candidates = prompts.stream()
                    .filter(prompt -> affinities.getOrDefault(prompt.category(), 0) == best).toList();
            Prompt prompt = rotate(candidates, day);
            Kind kind = "culture".equals(prompt.category()) ? Kind.CULTURAL_DISCOVERY : Kind.CONVERSATION_STARTER;
            Card conversation = new Card(prompt.id(), kind, prompt.category(), promptLanguage,
                    prompt.level(), prompt.title(), null, null, prompt.category(), action(language, prompt.title()));

            Card expressionCard = null;
            var expressions = catalog.expressions().getOrDefault(language, List.of());
            if (!expressions.isEmpty()) {
                Expression expression = rotate(expressions, day);
                String glossLanguage = expression.meanings().containsKey(nativeLanguage)
                        ? nativeLanguage : DEFAULT_LANGUAGE;
                expressionCard = new Card(expression.id(), Kind.EXPRESSION, "language", language, BEGINNER,
                        expression.title(), expression.meanings().get(glossLanguage), glossLanguage, "language",
                        action(language, expression.title()));
            }

            Activity activity = rotate(catalog.activities(), day);
            Card activityCard = new Card(activity.id(), Kind.ACTIVITY, "activity", DEFAULT_LANGUAGE, null,
                    activity.title(), activity.description(), DEFAULT_LANGUAGE, "activity",
                    action(language, activity.name()));
            cards.put(language, new LanguageCards(conversation, expressionCard, activityCard));
        }
        return new DailyDiscoveryResponse(date.toString(), primary,
                rotate(List.of("starter", "language", "activity"), day), Map.copyOf(cards));
    }

    private static void addAffinity(Map<String, Integer> affinities, String category) {
        if (category != null) affinities.merge(category, 1, Integer::sum);
    }

    private static String baseLanguage(String raw) {
        return raw == null ? "" : raw.trim().toLowerCase(Locale.ROOT).split("-", 2)[0];
    }

    private static <T> T rotate(List<T> choices, long day) {
        return choices.get(Math.floorMod(day, choices.size()));
    }

    private static Action action(String roomLanguage, String title) {
        return new Action("CREATE_ROOM", new Payload(roomLanguage, title));
    }

    @Serdeable.Deserializable
    public record Catalog(Map<String, List<Prompt>> starters, Map<String, List<Expression>> expressions,
                          List<Activity> activities) {}

    @Serdeable.Deserializable
    public record Prompt(String id, String category, String level, String title) {}

    @Serdeable.Deserializable
    public record Expression(String id, String title, Map<String, String> meanings) {}

    @Serdeable.Deserializable
    public record Activity(String id, String name, String title, String description) {}
}
