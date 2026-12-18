package com.sadafm.userservice.preferences.service.impl;

import com.sadafm.userservice.dm.service.DmService.DmPushKind;
import com.sadafm.userservice.dm.service.DmService.PushDelivery;
import com.sadafm.userservice.dm.service.DmService.UserPreferencesQueryPort;
import com.sadafm.userservice.preferences.dto.UserPreferences.QuietHours;
import com.sadafm.userservice.preferences.repository.PreferencesStore;
import com.sadafm.userservice.preferences.service.NotificationPreferences;
import com.sadafm.userservice.preferences.service.UserPreferencesService;
import jakarta.inject.Singleton;

import java.time.LocalTime;
import java.time.ZoneId;
import java.util.UUID;

@Singleton
class DmPreferencesAdapter implements UserPreferencesQueryPort {
    private final UserPreferencesService preferences;
    private final NotificationPreferences notificationPreferences;
    private final PreferencesStore store;

    DmPreferencesAdapter(
            UserPreferencesService preferences,
            NotificationPreferences notificationPreferences,
            PreferencesStore store) {
        this.preferences = preferences;
        this.notificationPreferences = notificationPreferences;
        this.store = store;
    }

    @Override
    public String allowDirectMessages(UUID userId) {
        return switch (preferences.get(userId).privacy().messagingContactPolicy()) {
            case OFF -> "NOBODY";
            case MUTUALS -> "MUTUAL";
            case ALLOW_REQUESTS -> "EVERYONE";
        };
    }

    @Override
    public boolean shareReadReceipts(UUID viewer, UUID peer) {
        return store.shareReadReceipts(viewer, peer);
    }

    @Override
    public PushDelivery pushDelivery(UUID userId, DmPushKind kind) {
        var settings = preferences.get(userId).notifications();
        if (!settings.privateMessages()) return PushDelivery.OFF;
        boolean enabled = switch (kind) {
            case REQUEST -> settings.messageRequests();
            case ROOM_INVITE -> settings.roomDirectInvite();
            case MESSAGE -> true;
        };
        if (!enabled || inQuietHours(settings.quietHours())) return PushDelivery.OFF;
        return kind == DmPushKind.MESSAGE && settings.messagePreviews() ? PushDelivery.PREVIEW : PushDelivery.GENERIC;
    }

    @Override
    public boolean allowsRoomInvitation(UUID recipientId, UUID actorId, boolean lockPreferences) {
        return notificationPreferences.allowsRoomInvitation(recipientId, actorId, lockPreferences);
    }

    private static boolean inQuietHours(QuietHours quiet) {
        if (quiet == null || quiet.start() == null || quiet.end() == null || quiet.timezone() == null) return false;
        LocalTime now = LocalTime.now(ZoneId.of(quiet.timezone()));
        if (quiet.start().equals(quiet.end())) return false;
        return quiet.start().isBefore(quiet.end())
            ? !now.isBefore(quiet.start()) && now.isBefore(quiet.end())
            : !now.isBefore(quiet.start()) || now.isBefore(quiet.end());
    }
}
