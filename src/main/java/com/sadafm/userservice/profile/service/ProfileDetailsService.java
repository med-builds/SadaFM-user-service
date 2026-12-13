package com.sadafm.userservice.profile.service;

import com.sadafm.userservice.profile.domain.Interest;
import com.sadafm.userservice.profile.domain.LearningObjective;
import com.sadafm.userservice.profile.domain.UserLanguage;
import com.sadafm.userservice.profile.dto.AvailabilityEntry;
import com.sadafm.userservice.profile.dto.MatchExplanationResponse;
import io.micronaut.core.annotation.Nullable;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * The richer half of a profile: interests, learning objectives and conversation availability,
 * plus the match explanations built on top of them. Writes replace a whole list when it is
 * present in the request and leave it alone when it is absent, like learningLanguages does.
 */
public interface ProfileDetailsService {

    int MAX_INTERESTS = 8;
    int MAX_OBJECTIVES = 4;
    int MAX_AVAILABILITY_ENTRIES = 28;

    /** What a profile shows about itself; empty lists, never null. */
    record Details(
            List<Interest> interests,
            List<LearningObjective> objectives,
            List<AvailabilityEntry> availability,
            @Nullable String timezone) {

        public static Details empty() {
            return new Details(List.of(), List.of(), List.of(), null);
        }
    }

    /** Match explanations and the language rows already loaded to calculate them. */
    record MatchDetails(Map<UUID, MatchExplanationResponse> explanations,
                        Map<UUID, List<UserLanguage>> languages) {
    }

    Details detailsOf(UUID userId);

    /** Details for a whole page of people in a handful of queries, keyed by user id. */
    Map<UUID, Details> detailsOf(Collection<UUID> userIds);

    /**
     * Applies the details part of a profile create/update inside the caller's transaction.
     * A null list keeps what is stored; an empty list clears it. The timezone follows the
     * bio rule: null keeps it, an empty string clears it.
     */
    void replaceDetails(UUID userId,
                        @Nullable List<Interest> interests,
                        @Nullable List<LearningObjective> objectives,
                        @Nullable List<AvailabilityEntry> availability,
                        @Nullable String timezone);

    /** Why each candidate suits the viewer, keyed by candidate id. */
    Map<UUID, MatchExplanationResponse> explainMatches(UUID viewerId, Collection<UUID> candidateIds);

    /** Why each candidate suits the viewer, with the language rows reused for discovery cards. */
    MatchDetails matchDetails(UUID viewerId, Collection<UUID> candidateIds);

    /** Why one person suits the viewer; empty when it is the viewer themselves. */
    java.util.Optional<MatchExplanationResponse> explainMatch(UUID viewerId, UUID candidateId);
}
