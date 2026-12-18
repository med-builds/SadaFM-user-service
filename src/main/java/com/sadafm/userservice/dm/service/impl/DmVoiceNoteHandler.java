package com.sadafm.userservice.dm.service.impl;

import com.sadafm.userservice.dm.config.DmConfig;
import com.sadafm.userservice.dm.domain.DmMessageEntity;
import com.sadafm.userservice.dm.dto.SendMessageRequest;
import com.sadafm.userservice.dm.dto.VoicePlaybackGrant;
import com.sadafm.userservice.dm.dto.VoiceUploadGrant;
import com.sadafm.userservice.dm.dto.VoiceUploadRequest;
import com.sadafm.userservice.dm.repository.DmRedisStore;
import com.sadafm.userservice.dm.repository.DmRepository;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.exceptions.HttpStatusException;
import jakarta.inject.Singleton;

import java.util.List;
import java.util.UUID;
import java.util.regex.Pattern;

@Singleton
class DmVoiceNoteHandler {

    private static final Pattern VOICE_KEY_FILENAME = Pattern.compile("^[0-9a-f-]{36}\\.(ogg|m4a)$");

    private final DmRepository repo;
    private final DmRedisStore redis;
    private final VoiceNoteStorageClient storage;
    private final DmConfig config;
    private final DmMessagePresenter presenter;

    DmVoiceNoteHandler(
            DmRepository repo,
            DmRedisStore redis,
            VoiceNoteStorageClient storage,
            DmConfig config,
            DmMessagePresenter presenter) {
        this.repo = repo;
        this.redis = redis;
        this.storage = storage;
        this.config = config;
        this.presenter = presenter;
    }

    record ValidatedVoiceNote(String objectKey, int durationMs, @Nullable String waveformJson) {
    }

    VoiceUploadGrant presignUpload(UUID userId, UUID conversationId, VoiceUploadRequest req) {
        if (req.durationMs() <= 0 || req.durationMs() > config.maxVoiceDurationMs()) {
            throw new HttpStatusException(HttpStatus.BAD_REQUEST, "Voice note duration out of bounds");
        }
        if (req.sizeBytes() <= 0 || req.sizeBytes() > config.maxVoiceBytes()) {
            throw new HttpStatusException(HttpStatus.REQUEST_ENTITY_TOO_LARGE, "Voice note size out of bounds");
        }
        redis.enforceVoiceUploadLimit(userId);
        String contentType = storage.validateContentType(req.contentType());
        String key = storage.buildObjectKey(conversationId, userId, contentType);
        return new VoiceUploadGrant(conversationId, key, storage.presignUpload(key, contentType, req.sizeBytes()), storage.uploadExpiry());
    }

    VoicePlaybackGrant presignPlayback(UUID messageId, DmMessageEntity msg) {
        return new VoicePlaybackGrant(messageId, storage.presignDownload(msg.mediaObjectKey()), storage.downloadExpiry());
    }

    ValidatedVoiceNote validateMessagePayload(UUID conversationId, UUID senderId, SendMessageRequest req) {
        storage.requireConfigured();
        String mediaObjectKey = req.mediaObjectKey();
        Integer durationMs = req.voiceDurationMs();
        String expectedPrefix = "dm-voice/" + conversationId + "/" + senderId + "/";
        if (mediaObjectKey == null || !mediaObjectKey.startsWith(expectedPrefix)
                || !VOICE_KEY_FILENAME.matcher(mediaObjectKey.substring(expectedPrefix.length())).matches()) {
            throw new HttpStatusException(HttpStatus.BAD_REQUEST, "Invalid voice note object key");
        }
        if (repo.existsByMediaObjectKey(mediaObjectKey)) {
            throw new HttpStatusException(HttpStatus.CONFLICT, "Voice note object key already used");
        }
        if (durationMs == null || durationMs <= 0 || durationMs > config.maxVoiceDurationMs()) {
            throw new HttpStatusException(HttpStatus.BAD_REQUEST, "Invalid voice note duration");
        }
        String waveformJson = null;
        if (req.voiceWaveform() != null && !req.voiceWaveform().isEmpty()) {
            List<Integer> clipped = req.voiceWaveform().stream().limit(48).map(v -> Math.max(0, Math.min(100, v))).toList();
            waveformJson = presenter.serializeJson(clipped, "voice note waveform");
        }
        return new ValidatedVoiceNote(mediaObjectKey, durationMs, waveformJson);
    }
}
