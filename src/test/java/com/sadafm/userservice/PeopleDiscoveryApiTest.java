package com.sadafm.userservice;

import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.http.HttpStatus;
import org.junit.jupiter.api.Test;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PeopleDiscoveryApiTest extends ApiTestBase {

    @Test
    void exploreIsIndependentOfReciprocalMatchmakingAndReturnsPublicCardData() {
        register("viewer", "en");
        register("partner", "ar");
        post("/api/v1/users/me/languages", "partner",
                Map.of("languageCode", "es", "languageType", "NATIVE"));
        post("/api/v1/users/me/languages", "partner",
                Map.of("languageCode", "fr", "languageType", "LEARNING", "proficiencyLevel", "INTERMEDIATE"));
        post("/api/v1/users/me/languages", "partner",
                Map.of("languageCode", "en", "languageType", "LEARNING", "proficiencyLevel", "BEGINNER"));
        follow("viewer", "partner");
        follow("partner", "viewer");

        Map<String, Object> page = get("/api/v1/users/explore?spokenLang=ar&learningLang=fr", "viewer");

        assertEquals(List.of("partner"), usernames(page));
        Map<String, Object> person = content(page).getFirst();
        assertEquals(List.of("ar", "es"), person.get("nativeLanguages"));
        Map<String, Object> learning = learningLanguage(person, "fr");
        assertEquals("INTERMEDIATE", learning.get("proficiencyLevel"));
        assertTrue((Boolean) person.get("followedByMe"));
        assertTrue((Boolean) person.get("followsMe"));
        assertFalse(person.containsKey("bio"));
        assertFalse(person.containsKey("email"));
        assertFalse(person.containsKey("matchExplanation"));

        assertProblem(HttpStatus.UNPROCESSABLE_ENTITY, "no-learning-language",
                () -> get("/api/v1/users/matchmaking", "viewer"));

        post("/api/v1/users/me/languages", "viewer",
                Map.of("languageCode", "ar", "languageType", "LEARNING", "proficiencyLevel", "BEGINNER"));
        Map<String, Object> matches = get("/api/v1/users/matchmaking", "viewer");
        Map<String, Object> matchedPartner = content(matches).getFirst();
        assertEquals(List.of("ar", "es"), matchedPartner.get("nativeLanguages"));
        assertEquals("fr", learningLanguage(matchedPartner, "fr").get("languageCode"));
    }

    @Test
    void filtersApplyBeforeStableKeysetPaginationAndExcludeBlocksInBothDirections() {
        register("viewer");
        for (String name : List.of("partner1", "partner2", "partner3", "partner4", "partner5", "partner6", "other")) {
            register(name, name.equals("other") ? "fr" : "ar");
        }
        block("viewer", "partner1");
        block("partner2", "viewer");

        Map<String, Object> first = get("/api/v1/users/explore?spokenLang=ar&size=2", "viewer");
        assertTrue((Boolean) first.get("hasNext"));
        assertEquals(2, content(first).size());

        String afterCreatedAt = URLEncoder.encode(first.get("nextAfterCreatedAt").toString(), StandardCharsets.UTF_8);
        String afterId = first.get("nextAfterId").toString();
        Map<String, Object> second = get("/api/v1/users/explore?spokenLang=ar&size=2&afterCreatedAt="
                + afterCreatedAt + "&afterId=" + afterId, "viewer");

        List<String> usernames = new ArrayList<>(usernames(first));
        usernames.addAll(usernames(second));
        assertEquals(4, usernames.size());
        assertEquals(Set.of("partner3", "partner4", "partner5", "partner6"), Set.copyOf(usernames));
        assertFalse((Boolean) second.get("hasNext"));
        assertProblem(HttpStatus.BAD_REQUEST, "invalid-input",
                () -> get("/api/v1/users/explore?afterId=" + afterId, "viewer"));
    }

    private static List<Map<String, Object>> content(Map<String, Object> page) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> content = (List<Map<String, Object>>) page.get("content");
        return content;
    }

    private static List<Map<String, Object>> learningLanguages(Map<String, Object> person) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> languages = (List<Map<String, Object>>) person.get("learningLanguages");
        return languages;
    }

    private static Map<String, Object> learningLanguage(Map<String, Object> person, String languageCode) {
        return learningLanguages(person).stream()
                .filter(language -> languageCode.equals(language.get("languageCode")))
                .findFirst()
                .orElseThrow();
    }

    private static List<String> usernames(Map<String, Object> page) {
        return content(page).stream().map(person -> (String) person.get("username")).toList();
    }
}
