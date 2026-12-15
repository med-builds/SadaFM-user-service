package com.sadafm.userservice.preferences.service.impl;

import com.sadafm.userservice.preferences.dto.UserPreferences;
import com.sadafm.userservice.preferences.repository.PreferencesStore;
import com.sadafm.userservice.preferences.service.MessagingContactPolicy;
import com.sadafm.userservice.preferences.service.MessagingPreferences;
import com.sadafm.userservice.preferences.service.NotificationPreferences;
import com.sadafm.userservice.preferences.service.PresencePreferences;
import com.sadafm.userservice.preferences.service.UserPreferencesService;
import com.sadafm.userservice.shared.config.ProblemType;
import com.sadafm.userservice.shared.realtime.MessagingPreferenceChanged;
import io.micronaut.context.event.ApplicationEventPublisher;
import io.micronaut.json.JsonMapper;
import io.micronaut.json.tree.JsonNode;
import io.micronaut.transaction.annotation.Transactional;
import jakarta.inject.Singleton;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;
import lombok.RequiredArgsConstructor;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.UUID;

@Singleton
@RequiredArgsConstructor
class UserPreferencesServiceImpl implements UserPreferencesService, NotificationPreferences, PresencePreferences, MessagingPreferences {
    private final PreferencesStore store;
    private final JsonMapper json;
    private final Validator validator;
    private final ApplicationEventPublisher<MessagingPreferenceChanged> messagingChanges;

    @Override
    public UserPreferences get(UUID userId) {
        return store.find(userId);
    }

    @Override
    @Transactional
    public UserPreferences patch(UUID userId, JsonNode patch) {
        if (!patch.isObject()) {
            throw ProblemType.INVALID_INPUT.because("Preferences patch must be a JSON object");
        }
        var privacyPatch = patch.get("privacy");
        var explicitPolicy = privacyPatch != null && privacyPatch.isObject()
                ? privacyPatch.get("messagingContactPolicy") : null;
        return notifyPolicyChange(userId, store.change(userId, current -> {
            var updated = apply(current, patch);
            return explicitPolicy != null && !explicitPolicy.isNull()
                    ? updated : updated.withMessagingContactPolicy(current.privacy().messagingContactPolicy());
        }));
    }

    @Override
    @Transactional
    public UserPreferences reset(UUID userId) {
        return store.change(userId,
                current -> UserPreferences.DEFAULT.withMessagingContactPolicy(current.privacy().messagingContactPolicy()))
                .after();
    }

    @Override
    public MessagingContactPolicy contactPolicy(UUID userId) {
        return store.messagingContactPolicy(userId);
    }

    @Override
    public MessagingContactPolicy lockContactPolicy(UUID userId) {
        return store.lockMessagingContactPolicy(userId);
    }

    @Override
    @Transactional
    public void updateContactPolicy(UUID userId, MessagingContactPolicy policy) {
        notifyPolicyChange(userId, store.change(userId, current -> current.withMessagingContactPolicy(policy)));
    }

    private UserPreferences notifyPolicyChange(UUID userId, PreferencesStore.Change change) {
        if (change.before().privacy().messagingContactPolicy() != change.after().privacy().messagingContactPolicy()) {
            messagingChanges.publishEvent(new MessagingPreferenceChanged(userId));
        }
        return change.after();
    }

    @Override
    public List<UUID> filterAllowedRecipients(List<UUID> recipients, Kind kind, UUID actorId) {
        if (recipients.isEmpty()) {
            return recipients;
        }
        String flag = switch (kind) {
            case HOST_WENT_LIVE -> "hostWentLive";
            case ROOM_DIRECT_INVITE -> "roomDirectInvite";
            case COMMENT_MENTION -> "commentMentions";
            case NEW_FOLLOWER -> "newFollower";
            case COMMENT_REPLY -> "commentReply";
        };
        return store.allowedRecipients(recipients, flag, kind == Kind.ROOM_DIRECT_INVITE, actorId);
    }

    @Override
    public List<UUID> hostLiveRecipients(UUID actorId) {
        return store.hostLiveRecipients(actorId);
    }

    @Override
    public List<UUID> visibleUsers(List<UUID> userIds) {
        return userIds.isEmpty() ? List.of() : store.visibleUsers(userIds);
    }

    private UserPreferences apply(UserPreferences current, JsonNode patch) {
        try {
            var result = json.readValueFromTree(merge(json.writeValueToTree(current), patch), UserPreferences.class);
            var violations = validator.validate(result);
            if (!violations.isEmpty()) {
                throw new ConstraintViolationException(violations);
            }
            return result;
        } catch (IOException | IllegalArgumentException e) {
            throw ProblemType.INVALID_INPUT.because("Invalid preference value");
        }
    }

    private static JsonNode merge(JsonNode current, JsonNode patch) {
        if (!patch.isObject()) {
            return patch;
        }
        var result = new LinkedHashMap<String, JsonNode>();
        if (current != null && current.isObject()) {
            current.entries().forEach(entry -> result.put(entry.getKey(), entry.getValue()));
        }
        patch.entries().forEach(entry -> {
            String key = entry.getKey();
            JsonNode value = entry.getValue();
            if (value.isNull()) {
                result.remove(key);
            } else {
                result.put(key, merge(result.get(key), value));
            }
        });
        return JsonNode.createObjectNode(result);
    }
}
