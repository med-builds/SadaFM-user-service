package com.sadafm.userservice.preferences.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.time.LocalTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

@Serdeable
public record UserPreferences(
        @Nullable Theme theme,
        @Nullable Language uiLanguage,
        @JsonInclude(JsonInclude.Include.ALWAYS)
        @Nullable @Size(max = 25) List<@NotNull @Pattern(regexp = "[a-z]{2,3}([_-][a-zA-Z0-9]{2,8})*") String> roomLanguages,
        @Nullable @Valid Notifications notifications,
        @Nullable @Valid Privacy privacy,
        @Nullable @Valid Engagement engagement) {

    public static final UserPreferences DEFAULT = new UserPreferences(null, null, null, null, null, null);

    public UserPreferences {
        theme = theme == null ? Theme.LIGHT : theme;
        uiLanguage = uiLanguage == null ? Language.en : uiLanguage;
        roomLanguages = roomLanguages == null ? List.of() : Collections.unmodifiableList(new ArrayList<>(roomLanguages));
        notifications = notifications == null ? new Notifications(null, null, null, null, null, null, null, null, null, null, null, null) : notifications;
        privacy = privacy == null ? new Privacy(null, null, null, null) : privacy;
        engagement = engagement == null ? new Engagement(null, null) : engagement;
    }

    @Serdeable
    public enum Theme { SYSTEM, LIGHT, DARK }

    @Serdeable
    public enum Language { en, fr, ar }

    @Serdeable
    public enum RoomInvites { EVERYONE, FOLLOWING, NOBODY }

    @Serdeable
    public record Notifications(
            @Nullable Boolean hostWentLive,
            @Nullable Boolean roomDirectInvite,
            @Nullable Boolean commentMentions,
            @Nullable Boolean commentReply,
            @Nullable Boolean newFollower,
            @Nullable Boolean stageHandRaiseSound,
            @Nullable Boolean stageHandRaiseVibration,
            @Nullable Boolean privateMessages,
            @Nullable Boolean messageRequests,
            @Nullable Boolean messagePreviews,
            @Nullable Boolean messageSounds,
            @Nullable @Valid QuietHours quietHours) {
        public Notifications {
            hostWentLive = hostWentLive == null || hostWentLive;
            roomDirectInvite = roomDirectInvite == null || roomDirectInvite;
            commentMentions = commentMentions == null || commentMentions;
            // Preferences saved before the Mentions/Replies split have no
            // commentReply: inherit the old combined toggle's value.
            commentReply = commentReply == null ? commentMentions : commentReply;
            newFollower = newFollower == null || newFollower;
            stageHandRaiseSound = stageHandRaiseSound == null || stageHandRaiseSound;
            stageHandRaiseVibration = stageHandRaiseVibration != null && stageHandRaiseVibration;
            privateMessages = privateMessages == null || privateMessages;
            messageRequests = messageRequests == null || messageRequests;
            messagePreviews = messagePreviews != null && messagePreviews;
            messageSounds = messageSounds != null && messageSounds;
        }
    }

    @Serdeable
    public record QuietHours(@NotNull LocalTime start, @NotNull LocalTime end, @NotNull String timezone) {
        public QuietHours {
            if (timezone != null && !ZoneId.getAvailableZoneIds().contains(timezone)) {
                throw new IllegalArgumentException("Expected an IANA timezone");
            }
        }
    }

    @Serdeable
    public enum MessagingContactPolicy { OFF, MUTUALS, ALLOW_REQUESTS }

    @Serdeable
    public record Privacy(@Nullable RoomInvites allowRoomInvites, @Nullable Boolean showOnlineStatus,
                          @Nullable MessagingContactPolicy messagingContactPolicy,
                          @Nullable Boolean showReadReceipts) {
        public Privacy {
            allowRoomInvites = allowRoomInvites == null ? RoomInvites.EVERYONE : allowRoomInvites;
            showOnlineStatus = showOnlineStatus == null || showOnlineStatus;
            showReadReceipts = Boolean.TRUE.equals(showReadReceipts);
            messagingContactPolicy = messagingContactPolicy == null
                    ? MessagingContactPolicy.ALLOW_REQUESTS : messagingContactPolicy;
        }
    }

    @Serdeable
    public record Engagement(
            @Nullable Boolean personalizationEnabled,
            @JsonInclude(JsonInclude.Include.ALWAYS)
            @Nullable @Size(max = 15) List<@NotNull @Pattern(
                    regexp = "science|geography|history|tech|film_tv|music|books_language|sports|animals|food|daily_life|work_study|relationships|hobbies|wellness") String> preferredCategories) {
        public Engagement {
            personalizationEnabled = personalizationEnabled != null && personalizationEnabled;
            preferredCategories = preferredCategories == null
                    ? List.of()
                    : preferredCategories.stream().distinct().toList();
        }
    }
}
