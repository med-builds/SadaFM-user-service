package com.sadafm.userservice.dm.service.impl;

import com.sadafm.userservice.dm.config.DmConfig;

import io.micronaut.http.HttpStatus;
import io.micronaut.http.exceptions.HttpStatusException;
import jakarta.annotation.PreDestroy;
import jakarta.inject.Singleton;
import java.net.URI;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.GetObjectPresignRequest;
import software.amazon.awssdk.services.s3.presigner.model.PutObjectPresignRequest;

@Singleton
class VoiceNoteStorageClient {
    private static final Logger LOG = LoggerFactory.getLogger(VoiceNoteStorageClient.class);
    private static final Set<String> ALLOWED_TYPES = Set.of("audio/ogg", "audio/mp4", "audio/aac");

    private final DmConfig config;
    @io.micronaut.core.annotation.Nullable
    private final S3Presigner presigner;
    @io.micronaut.core.annotation.Nullable
    private final S3Client s3Client;

    VoiceNoteStorageClient(DmConfig config) {
        this.config = config;
        if (!isConfigured()) {
            this.presigner = null;
            this.s3Client = null;
            return;
        }
        Region region = Region.of(config.s3Region());
        URI endpoint = (config.s3Endpoint() != null && !config.s3Endpoint().isBlank())
            ? URI.create(config.s3Endpoint()) : null;

        var presignerBuilder = S3Presigner.builder().region(region);
        var clientBuilder = S3Client.builder().region(region);
        if (endpoint != null) {
            presignerBuilder.endpointOverride(endpoint);
            clientBuilder.endpointOverride(endpoint);
        }
        this.presigner = presignerBuilder.build();
        this.s3Client = clientBuilder.build();
    }

    boolean isConfigured() { return config.s3Bucket() != null && !config.s3Bucket().isBlank(); }

    void requireConfigured() {
        if (!isConfigured()) throw new HttpStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Voice notes unavailable");
    }

    String validateContentType(String contentType) {
        String normalized = contentType == null ? "" : contentType.toLowerCase().split(";")[0].trim();
        if (!ALLOWED_TYPES.contains(normalized)) {
            throw new HttpStatusException(HttpStatus.BAD_REQUEST, "Unsupported voice note codec");
        }
        return normalized;
    }

    String buildObjectKey(UUID conversationId, UUID senderId, String contentType) {
        String ext = contentType.contains("ogg") ? "ogg" : "m4a";
        return "dm-voice/" + conversationId + "/" + senderId + "/" + UUID.randomUUID() + "." + ext;
    }

    String presignUpload(String objectKey, String contentType, long sizeBytes) {
        PutObjectRequest putReq = PutObjectRequest.builder()
            .bucket(config.s3Bucket())
            .key(objectKey)
            .contentType(contentType)
            .contentLength(sizeBytes)
            .build();
        PutObjectPresignRequest signReq = PutObjectPresignRequest.builder()
            .signatureDuration(config.uploadUrlTtl())
            .putObjectRequest(putReq)
            .build();
        requireConfigured();
        return presigner.presignPutObject(signReq).url().toString();
    }

    String presignDownload(String objectKey) {
        GetObjectRequest getReq = GetObjectRequest.builder()
            .bucket(config.s3Bucket())
            .key(objectKey)
            .build();
        GetObjectPresignRequest signReq = GetObjectPresignRequest.builder()
            .signatureDuration(config.downloadUrlTtl())
            .getObjectRequest(getReq)
            .build();
        requireConfigured();
        return presigner.presignGetObject(signReq).url().toString();
    }

    List<String> deleteObjects(List<String> keys) {
        requireConfigured();
        List<String> deleted = new ArrayList<>(keys.size());
        for (String key : keys) {
            try {
                s3Client.deleteObject(DeleteObjectRequest.builder()
                    .bucket(config.s3Bucket())
                    .key(key)
                    .build());
                deleted.add(key);
            } catch (RuntimeException ex) {
                LOG.warn("Failed to delete voice note object from S3: {}", ex.getClass().getSimpleName());
            }
        }
        return deleted;
    }

    Instant uploadExpiry() { return Instant.now().plus(config.uploadUrlTtl()); }
    Instant downloadExpiry() { return Instant.now().plus(config.downloadUrlTtl()); }

    @PreDestroy
    void close() {
        if (presigner != null) presigner.close();
        if (s3Client != null) s3Client.close();
    }
}
