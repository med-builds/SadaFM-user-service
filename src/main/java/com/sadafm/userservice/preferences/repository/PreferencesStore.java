package com.sadafm.userservice.preferences.repository;

import com.sadafm.userservice.preferences.dto.UserPreferences;
import com.sadafm.userservice.shared.config.ProblemType;
import jakarta.inject.Singleton;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;

import java.util.List;
import java.util.Optional;
import com.sadafm.userservice.preferences.service.NotificationPreferences.MessageAppearance;
import java.util.UUID;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

@Singleton
@RequiredArgsConstructor(access = AccessLevel.PACKAGE)
public class PreferencesStore {
    private final PreferencesRepository repository;

    public UserPreferences find(UUID userId) {
        return repository.findById(userId).map(PreferencesRow::preferences).orElse(UserPreferences.DEFAULT);
    }

    public UserPreferences change(UUID userId, UnaryOperator<UserPreferences> patch) {
        lockOwner(userId);
        var existing = repository.findById(userId);
        var current = existing.map(PreferencesRow::preferences).orElse(UserPreferences.DEFAULT);
        var updated = patch.apply(current);
        if (!updated.equals(current)) {
            var row = new PreferencesRow(userId, updated, null);
            if (existing.isPresent()) {
                repository.update(row);
            } else {
                repository.save(row);
            }
        }
        return updated;
    }

    public void reset(UUID userId) {
        lockOwner(userId);
        repository.deleteById(userId);
    }

    public List<UUID> allowedRecipients(List<UUID> recipients, String flag, boolean invite, UUID actorId) {
        return repository.allowedRecipients(uuidArray(recipients), flag, invite, actorId);
    }

    public Optional<MessageAppearance> allowedMessageAppearance(UUID recipient, String flag) {
        return repository.allowedMessageAppearance(recipient, flag);
    }

    public List<UUID> hostLiveRecipients(UUID actorId) {
        return repository.hostLiveRecipients(actorId, "hostWentLive");
    }

    public boolean allowsRoomInvitation(UUID recipientId, UUID actorId, boolean lockPreferences) {
        if (lockPreferences && repository.lockOwner(recipientId).isEmpty()) return false;
        return repository.allowsRoomInvitation(recipientId, actorId);
    }

    public List<UUID> roomInviteCandidates(UUID actorId, UUID roomId, List<UUID> recipients) {
        return recipients.isEmpty() ? List.of()
                : repository.roomInviteCandidates(actorId, roomId, uuidArray(recipients), "roomDirectInvite");
    }

    public List<UUID> visibleUsers(List<UUID> userIds) {
        return repository.visibleUsers(uuidArray(userIds));
    }

    private static String uuidArray(List<UUID> userIds) {
        return userIds.stream().map(UUID::toString).collect(Collectors.joining(",", "{", "}"));
    }

    private void lockOwner(UUID userId) {
        repository.lockOwner(userId).orElseThrow(() -> ProblemType.USER_NOT_FOUND.because("Create a profile first"));
    }
}
